//! Discovery, catalog reconciliation, publication and post-scan orchestration.

use super::{IndexingService, ensure_delete_settings, planner::Planner, recovery};
use crate::runtime::RuntimeConfig;
use crate::workers::{MAX_LIBRARY_CHANGED_ITEM_IDS, broadcast_library_changed};
use emby_core::library_options::{
    effective_library_options, is_tv_collection_type, library_option_bool, physical_library_roots,
};
use emby_core::settings::EnhancementConfig;
use emby_core::state::{PathProtectionGuard, PathProtectionRegistry};
use emby_db::{
    models::LibraryRow,
    repo::{items, libraries},
};
use emby_library::ingestion::ScanIngestion;
use emby_library::mount::{
    LibraryDeletePolicy, MountProtectionState, SharedMountProtection, probe_path_exists,
    should_extract_media_info_during_scan, with_mount_protection,
};
use emby_library::reconcile::{LibraryIndexer, MountUnavailable, RemovalSink, ScanChanges};
use emby_library::targets::resolve_library_scan_targets_and_sidecars;
use emby_metadata::provider::ProviderBundle;
use emby_scanner::scanner::ScanTarget;
use emby_scraping::queue::MetadataWorkQueue;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::watch;
use tracing::{debug, info, warn};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum LibraryScanOutcome {
    Complete,
    Incomplete(String),
    Cancelled,
}

impl LibraryScanOutcome {
    pub(super) fn from_catalog(
        traversal_errors: usize,
        delete_settings_ready: bool,
        incremental: bool,
        complete: bool,
    ) -> Self {
        if traversal_errors > 0 {
            Self::Incomplete(format!("scanner traversal errors: {traversal_errors}"))
        } else if !delete_settings_ready {
            Self::Incomplete("persisted deletion protection settings unavailable".into())
        } else if !incremental && !complete {
            Self::Incomplete("full reconciliation blocked or incomplete".into())
        } else {
            Self::Complete
        }
    }
}

pub(super) fn scan_is_cancelled(cancel_rx: &Option<watch::Receiver<bool>>) -> bool {
    cancel_rx.as_ref().is_some_and(|rx| *rx.borrow())
}

pub fn existing_item_needs_metadata_refresh(
    is_incremental_scan: bool,
    not_scraped: bool,
    missing_images: bool,
    missing_tvdb_crosswalk: bool,
    has_local_nfo: bool,
    has_local_images: bool,
) -> bool {
    if is_incremental_scan {
        (not_scraped && has_local_nfo) || (missing_images && has_local_images)
    } else {
        not_scraped || missing_images || missing_tvdb_crosswalk
    }
}

#[derive(Clone, Copy)]
pub(super) struct IncrementalScan<'a> {
    pub(super) paths: &'a HashSet<PathBuf>,
    pub(super) collapsed: bool,
}

/// Settings shared by discovery, reconciliation and background enrichment for one library.
pub struct LibraryScan {
    pub(super) delete_policy: LibraryDeletePolicy,
    reconcile_dirs: Vec<PathBuf>,
    pub(super) protection: SharedMountProtection,
    delete_settings_ready: bool,
    scan_start_generation: u64,
    pub(super) state: IndexingService,
    pub(super) lib: LibraryRow,
    pub(super) library_paths: Vec<PathBuf>,
    managed_subtitles_dir: PathBuf,
    pub(super) opts: serde_json::Value,
    pub(super) cancel_rx: Option<watch::Receiver<bool>>,
    pub(super) is_incremental_scan: bool,
    pub(super) manual_metadata_refresh: bool,
    pub(super) changed_sidecars: HashSet<PathBuf>,
    skip_enrichment: bool,
    pub(super) refresh_metadata: bool,
    pub(super) extract_media_info: bool,
    pub(super) detect_markers_after_scan: bool,
    pub(super) extract_previews_after_scan: bool,
    pub(super) central_mediainfo_dir_exists: bool,
    read_series_local_metadata: bool,
    pub(super) tvdb_available: bool,
    pub(super) enhancements: EnhancementConfig,
    pub(super) provider_bundle: ProviderBundle,
    pub(super) metadata_lang: String,
    pub(super) proxy_url: Option<String>,
}

/// 扫描媒体库，把发现的文件写入数据库，并触发后续自动处理。
#[cfg(any(test, feature = "test-support"))]
pub async fn run_library_scan(
    state: &IndexingService,
    library_id: Option<i64>,
    incremental_paths: Option<&std::collections::HashSet<PathBuf>>,
    skip_enrichment: bool,
    include_active_imports: bool,
    cancel_rx: Option<watch::Receiver<bool>>,
    mount_protection: Option<&SharedMountProtection>,
) -> anyhow::Result<()> {
    run_library_scan_outcome(
        state,
        library_id,
        incremental_paths.map(|paths| IncrementalScan {
            paths,
            collapsed: false,
        }),
        None,
        incremental_paths.is_none(),
        skip_enrichment,
        include_active_imports,
        cancel_rx,
        mount_protection,
    )
    .await
    .map(|_| ())
}

async fn run_library_scan_targets<F, Fut>(
    targets: Vec<i64>,
    is_global: bool,
    cancel_rx: &Option<watch::Receiver<bool>>,
    mut scan_one: F,
) -> anyhow::Result<LibraryScanOutcome>
where
    F: FnMut(i64) -> Fut,
    Fut: Future<Output = anyhow::Result<LibraryScanOutcome>>,
{
    let mut failures = Vec::new();
    let mut hard_error = false;
    for target_id in targets {
        if scan_is_cancelled(cancel_rx) {
            return Ok(LibraryScanOutcome::Cancelled);
        }
        match scan_one(target_id).await {
            Ok(LibraryScanOutcome::Complete) => {}
            Ok(LibraryScanOutcome::Cancelled) => return Ok(LibraryScanOutcome::Cancelled),
            Ok(LibraryScanOutcome::Incomplete(reason)) => {
                failures.push(format!("Library {target_id}: {reason}"));
            }
            Err(error) if !is_global => return Err(error),
            Err(error) => {
                hard_error = true;
                warn!(library_id = target_id, %error, "Continuing global scan after library failure");
                failures.push(if error.is::<MountUnavailable>() {
                    error.to_string()
                } else {
                    format!("Library {target_id}: {error}")
                });
            }
        }
    }
    if scan_is_cancelled(cancel_rx) {
        return Ok(LibraryScanOutcome::Cancelled);
    }
    if hard_error {
        anyhow::bail!("{}", failures.join("; "));
    }
    if failures.is_empty() {
        Ok(LibraryScanOutcome::Complete)
    } else {
        Ok(LibraryScanOutcome::Incomplete(failures.join("; ")))
    }
}

async fn acquire_scan_lock_cancelable<'a>(
    lock: &'a tokio::sync::Mutex<()>,
    cancel_rx: &Option<watch::Receiver<bool>>,
) -> Option<tokio::sync::MutexGuard<'a, ()>> {
    if scan_is_cancelled(cancel_rx) {
        return None;
    }
    let Some(rx) = cancel_rx else {
        return Some(lock.lock().await);
    };
    let mut cancel = rx.clone();
    tokio::select! {
        biased;
        _ = cancel.wait_for(|&cancelled| cancelled) => None,
        guard = lock.lock() => Some(guard),
    }
}

fn scan_mount(
    state: &IndexingService,
    supplied: Option<&SharedMountProtection>,
) -> SharedMountProtection {
    supplied.cloned().unwrap_or_else(|| {
        Arc::new(std::sync::Mutex::new(MountProtectionState {
            path_protection: state.indexing.path_protection.clone(),
            ..MountProtectionState::default()
        }))
    })
}

/// Bind new mounts before the watcher publishes any handles. Keep an existing
/// caller's live registrations and all mount health and delete-budget state.
pub(super) fn bind_mount_paths(
    state: &IndexingService,
    protection: &SharedMountProtection,
) -> PathProtectionRegistry {
    with_mount_protection(protection, |mount| {
        if mount.path_protection.is_empty() {
            mount.path_protection = state.indexing.path_protection.clone();
        }
        mount.path_protection()
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_library_scan_outcome(
    state: &IndexingService,
    library_id: Option<i64>,
    incremental: Option<IncrementalScan<'_>>,
    extra_changed_sidecars: Option<&std::collections::HashSet<PathBuf>>,
    manual_metadata_refresh: bool,
    skip_enrichment: bool,
    include_active_imports: bool,
    cancel_rx: Option<watch::Receiver<bool>>,
    mount_protection: Option<&SharedMountProtection>,
) -> anyhow::Result<LibraryScanOutcome> {
    if scan_is_cancelled(&cancel_rx) {
        return Ok(LibraryScanOutcome::Cancelled);
    }

    // Collect changed `.nfo` and local artwork paths from both direct incremental
    // event paths and any sidecars preserved prior to directory-burst collapse.
    let mut changed_sidecars = extra_changed_sidecars.cloned().unwrap_or_default();
    if let Some(input) = incremental {
        for path in input.paths {
            if emby_scanner::formats::is_nfo_file(path)
                || emby_scanner::formats::is_image_file(path)
            {
                changed_sidecars.insert(path.clone());
            }
        }
    }

    let is_global = library_id.is_none();
    let targets = match library_id {
        Some(id) => vec![id],
        None => libraries::physical_ids(&state.db).await?,
    };

    // 读取运行时配置
    let rt = state.runtime_config.read().await.clone();
    let protection = scan_mount(state, mount_protection);
    run_library_scan_targets(targets, is_global, &cancel_rx, |target_id| {
        let cancel_rx = &cancel_rx;
        let changed_sidecars = &changed_sidecars;
        let protection = &protection;
        let rt = &rt;
        async move {
            let (outcome, missing) = Box::pin(scan_single_library(
                state,
                target_id,
                include_active_imports,
                incremental,
                changed_sidecars,
                manual_metadata_refresh,
                skip_enrichment,
                cancel_rx,
                protection,
                rt,
            ))
            .await?;
            if !missing.is_empty() && !scan_is_cancelled(cancel_rx) {
                Box::pin(recovery::rescan_missing(
                    state, target_id, missing, protection, cancel_rx,
                ))
                .await?;
            }
            Ok(outcome)
        }
    })
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn scan_single_library(
    state: &IndexingService,
    library_id: i64,
    include_active_imports: bool,
    incremental: Option<IncrementalScan<'_>>,
    changed_sidecars: &HashSet<PathBuf>,
    manual_metadata_refresh: bool,
    skip_enrichment: bool,
    cancel_rx: &Option<watch::Receiver<bool>>,
    protection: &SharedMountProtection,
    rt: &RuntimeConfig,
) -> anyhow::Result<(LibraryScanOutcome, HashSet<PathBuf>)> {
    let library_scan_lock = state.indexing.library_scan_lock(library_id);
    let effective_cancel = Some(
        cancel_rx
            .clone()
            .unwrap_or_else(|| state.jobs.subscribe_job_shutdown()),
    );
    let Some(library_scan_guard) =
        acquire_scan_lock_cancelable(&library_scan_lock, &effective_cancel).await
    else {
        return Ok((LibraryScanOutcome::Cancelled, HashSet::new()));
    };
    let active_scan_guard = state.indexing.begin_library_scan(library_id);
    if scan_is_cancelled(&effective_cancel) {
        return Ok((LibraryScanOutcome::Cancelled, HashSet::new()));
    }
    // Other libraries may have spent hours scanning since this request was queued.
    let Some(lib) = libraries::get_by_id(&state.db, library_id).await? else {
        return Ok((LibraryScanOutcome::Complete, HashSet::new()));
    };
    if lib.is_virtual()
        || (!include_active_imports && state.indexing.is_library_import_active(library_id))
    {
        return Ok((LibraryScanOutcome::Complete, HashSet::new()));
    }
    let is_incremental_scan = incremental.is_some();
    let incremental_paths = incremental.map(|input| input.paths);
    // Keep the entire configuration through reconciliation. Only recursive
    // discovery targets are minimized to avoid walking a nested mount twice.
    let library_paths = physical_library_roots(&lib.paths).map_err(anyhow::Error::msg)?;

    if library_paths.is_empty() {
        return Ok((
            LibraryScanOutcome::Incomplete("no library roots configured".into()),
            HashSet::new(),
        ));
    }

    let effective_options = effective_library_options(&lib.options, &lib.r#type);
    let ignore_hidden = library_option_bool(&effective_options, "IgnoreHiddenFiles", false);
    let Some((scan_targets, rebased_sidecars)) = resolve_library_scan_targets_and_sidecars(
        &lib,
        &library_paths,
        incremental_paths,
        changed_sidecars,
        ignore_hidden,
        protection,
    )
    .await
    else {
        return Ok((LibraryScanOutcome::Complete, HashSet::new()));
    };

    let mut scan = LibraryScan::new(
        state,
        lib,
        library_paths,
        effective_options,
        rt,
        skip_enrichment,
        cancel_rx.clone(),
        is_incremental_scan,
        rebased_sidecars,
        protection,
    )
    .await?;
    scan.manual_metadata_refresh = !is_incremental_scan || manual_metadata_refresh;
    if let Some(input) = incremental.filter(|input| !input.collapsed) {
        scan.reconcile_dirs =
            recovery::eligible_dirs(&scan.library_paths, input.paths, &scan_targets);
    }
    if !is_incremental_scan {
        scan.indexer().check_mounts().await?;
    }
    let result = scan
        .run(
            scan_targets,
            library_scan_guard,
            active_scan_guard,
            changed_sidecars,
        )
        .await;
    if result.is_err() {
        // A later failure cannot roll back earlier committed files.
        state.media_cache.invalidate_media_read_cache().await;
    }
    result
}

impl LibraryScan {
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        state: &IndexingService,
        lib: LibraryRow,
        library_paths: Vec<PathBuf>,
        effective_options: serde_json::Value,
        rt: &RuntimeConfig,
        skip_enrichment: bool,
        cancel_rx: Option<watch::Receiver<bool>>,
        is_incremental_scan: bool,
        changed_sidecars: HashSet<PathBuf>,
        protection: &SharedMountProtection,
    ) -> anyhow::Result<Self> {
        bind_mount_paths(state, protection);
        let scan_start_generation =
            with_mount_protection(protection, |guard| guard.delete_breaker.generation(lib.id));
        let opts = &effective_options;
        let extract_media_info = should_extract_media_info_during_scan(skip_enrichment, opts);
        let refresh_metadata = !skip_enrichment
            && library_option_bool(opts, "LinlangRefreshMetadataDuringLibraryScan", true);
        let detect_markers_after_scan = !skip_enrichment
            && library_option_bool(opts, "EnableMarkerDetection", false)
            && library_option_bool(opts, "EnableMarkerDetectionDuringLibraryScan", false);
        let extract_previews_after_scan = !skip_enrichment
            && library_option_bool(opts, "EnableChapterImageExtraction", false)
            && library_option_bool(opts, "ExtractChapterImagesDuringLibraryScan", false);
        let central_mediainfo_dir_exists =
            probe_path_exists(&state.config.data_dir.join("mediainfo"))
                .await
                .unwrap_or(false);

        let cancel_rx = cancel_rx.unwrap_or_else(|| state.jobs.subscribe_job_shutdown());
        let (metadata_lang, provider_bundle) = emby_scraping::resume::scan_providers(
            &rt.scrape_settings(&state.providers),
            opts,
            cancel_rx.clone(),
        )?;
        let read_series_local_metadata =
            emby_scraping::scraper::ScrapeOptions::from_library_options(opts, "Series")
                .read_local_metadata;
        Ok(Self {
            delete_policy: LibraryDeletePolicy::parse(&lib.options, &lib.paths)?,
            protection: Arc::clone(protection),
            delete_settings_ready: ensure_delete_settings(state).await,
            scan_start_generation,
            state: state.clone(),
            lib,
            library_paths,
            managed_subtitles_dir: state.config.data_dir.join("subtitles"),
            opts: effective_options,
            cancel_rx: Some(cancel_rx),
            is_incremental_scan,
            manual_metadata_refresh: !is_incremental_scan,
            reconcile_dirs: Vec::new(),
            changed_sidecars,
            skip_enrichment,
            refresh_metadata,
            extract_media_info,
            detect_markers_after_scan,
            extract_previews_after_scan,
            central_mediainfo_dir_exists,
            read_series_local_metadata,
            tvdb_available: crate::runtime::non_empty_config_value(rt.tvdb_api_key.clone())
                .is_some(),
            enhancements: rt.enhancements.clone().sanitized(),
            provider_bundle,
            metadata_lang,
            proxy_url: rt.http_proxy.clone(),
        })
    }

    // An independently populated mount cannot discard its own guards. Add
    // only uncovered endpoints for the duration of each catalog phase, as
    // non-sources so they cannot advance the watcher's rename handoff.
    fn protect_archive_paths(&self) -> Option<PathProtectionGuard> {
        let registry = &self.state.indexing.path_protection;
        let id = self.lib.id;
        let paths = registry.protected_paths_for_library(id);
        if paths.is_empty() {
            return None;
        }
        let mount = bind_mount_paths(&self.state, &self.protection);
        let extra: Vec<_> = paths
            .into_iter()
            .flatten()
            .filter(|path| !mount.is_protected(id, path))
            .collect();
        (!extra.is_empty()).then(|| mount.protect_rename(Some(id), [], extra))
    }

    fn indexer(&self) -> LibraryIndexer<'_> {
        LibraryIndexer {
            managed_subtitles_dir: &self.managed_subtitles_dir,
            read_series_local_metadata: self.read_series_local_metadata,
            delete_settings_ready: self.delete_settings_ready,
            skip_enrichment: self.skip_enrichment,
            refresh_metadata: self.refresh_metadata,
            db: &self.state.db,
            lib: &self.lib,
            library_paths: &self.library_paths,
            opts: &self.opts,
            delete_policy: &self.delete_policy,
            protection: &self.protection,
            reconcile_dirs: &self.reconcile_dirs,
            cancel_rx: &self.cancel_rx,
            is_incremental_scan: self.is_incremental_scan,
        }
    }
    pub async fn discover(
        &self,
        scan_targets: Vec<ScanTarget>,
    ) -> anyhow::Result<ScanIngestion<Planner<'_>>> {
        let _archive = self.protect_archive_paths();
        self.indexer()
            .discover(
                scan_targets,
                self.state.budget.io_semaphore.clone(),
                Planner {
                    scan: self,
                    queue: MetadataWorkQueue::new(self.extract_previews_after_scan),
                },
            )
            .await
    }
    async fn run(
        self,
        scan_targets: Vec<ScanTarget>,
        mutation: tokio::sync::MutexGuard<'_, ()>,
        active_scan: crate::runtime::ActiveLibraryScanGuard,
        original_sidecars: &HashSet<PathBuf>,
    ) -> anyhow::Result<(LibraryScanOutcome, HashSet<PathBuf>)> {
        let lib = &self.lib;
        let ScanIngestion {
            mut changes,
            sink: Planner {
                queue: new_items, ..
            },
            mut scanned_paths,
            errors,
            ..
        } = self.discover(scan_targets).await?;
        let discovered_count = scanned_paths.len();
        let scan_cancelled = scan_is_cancelled(&self.cancel_rx);
        let has_metadata_work = !new_items.is_empty();
        let metadata_work = new_items.finish().await?;
        info!(
            "Library {}: found {} media files, {} errors{}",
            lib.name,
            discovered_count,
            errors.len(),
            if scan_cancelled { " (cancelled)" } else { "" }
        );
        let scan_had_errors = !errors.is_empty();
        for err in &errors {
            warn!("Scan error: {err}");
        }
        scanned_paths.sort_unstable();
        scanned_paths.dedup();

        info!(
            "Library {}: inserted {} new items",
            lib.name, changes.inserted
        );
        let mut complete = self
            .finish_catalog(&scanned_paths, &mut changes, scan_had_errors)
            .await;
        drop(scanned_paths);

        // Clear the active-scan marker BEFORE dropping `mutation` and drain
        // any TV orphan prune flag set right as `finish_catalog` wrapped up
        // so realtime TV shell cleanup is never stranded.
        drop(active_scan);
        self.drain_deferred_tv_orphan_prune(&mut changes, scan_had_errors, &mut complete)
            .await;

        // A mount can fail after discovery or a committed deletion batch.
        // Publish those changes even though the scan cannot be acknowledged.
        self.broadcast_changes(&mut changes);
        // Long-running provider and preview work does not use the discovery snapshot.
        drop(mutation);
        let complete = complete?;
        if scan_is_cancelled(&self.cancel_rx) {
            return Ok((LibraryScanOutcome::Cancelled, HashSet::new()));
        }
        let outcome = LibraryScanOutcome::from_catalog(
            errors.len(),
            self.delete_settings_ready,
            self.is_incremental_scan,
            complete,
        );
        let state = self.state.clone();
        let id = lib.id;
        let cancel = self.cancel_rx.clone();
        let mut missing = self
            .enrich(changes, has_metadata_work.then_some(metadata_work))
            .await?;
        if scan_is_cancelled(&cancel) {
            return Ok((LibraryScanOutcome::Cancelled, HashSet::new()));
        }
        if complete {
            libraries::touch_scan(&state.db, id).await?;
            recovery::acknowledge_scan(&state, id, original_sidecars).await?;
        }
        if scan_had_errors {
            missing.clear();
        }
        Ok((outcome, missing))
    }

    async fn drain_deferred_tv_orphan_prune(
        &self,
        changes: &mut ScanChanges,
        scan_had_errors: bool,
        complete: &mut anyhow::Result<bool>,
    ) {
        if complete.is_err()
            || !is_tv_collection_type(&self.lib.r#type)
            || scan_had_errors
            || scan_is_cancelled(&self.cancel_rx)
            || !self.state.indexing.take_tv_orphan_prune_needed(self.lib.id)
        {
            return;
        }
        match remove_orphaned_tv_hierarchy(&self.state, self.lib.id, None, None).await {
            Ok(orphaned_ids) if !orphaned_ids.is_empty() => {
                let remaining =
                    MAX_LIBRARY_CHANGED_ITEM_IDS.saturating_sub(changes.removed_ids_list.len());
                changes
                    .removed_ids_list
                    .extend(orphaned_ids.iter().take(remaining).copied());
                changes.removed_count += orphaned_ids.len();
                self.state.media_cache.invalidate_media_read_cache().await;
            }
            Ok(_) => {}
            Err(error) => {
                *complete = Err(error);
            }
        }
    }

    async fn reconcile_catalog(
        &self,
        scanned_paths: &[String],
        changes: &mut ScanChanges,
        scan_had_errors: bool,
    ) -> anyhow::Result<bool> {
        if scan_is_cancelled(&self.cancel_rx) {
            return Ok(false);
        }
        if scan_had_errors {
            warn!(library = %self.lib.name, "Skipping reconciliation after an incomplete scan");
        } else if self.delete_settings_ready {
            if self.is_incremental_scan && self.reconcile_dirs.is_empty() {
                return Ok(true);
            }
            // A retry or an administrative update may have changed the limits.
            let limits = self.state.runtime_config.read().await.delete_limits();
            if let Some(limits) = limits {
                let _archive = self.protect_archive_paths();
                // Reconciliation checks the mounts itself. A failed absence probe
                // records backoff and returns an incomplete pass, not a second probe.
                return self
                    .indexer()
                    .reconcile(&ScanEffects(&self.state), scanned_paths, changes, limits)
                    .await;
            }
        }
        // Traversal or policy failures bypass reconciliation entirely.
        if !self.is_incremental_scan {
            self.indexer().check_mounts().await?;
        }
        Ok(false)
    }

    pub async fn finish_catalog(
        &self,
        scanned_paths: &[String],
        changes: &mut ScanChanges,
        scan_had_errors: bool,
    ) -> anyhow::Result<bool> {
        let state = &self.state;
        let lib = &self.lib;
        let reconciled = self
            .reconcile_catalog(scanned_paths, changes, scan_had_errors)
            .await?
            && !scan_is_cancelled(&self.cancel_rx);
        let deferred_orphan_prune =
            reconciled && state.indexing.take_tv_orphan_prune_needed(lib.id);
        if is_tv_collection_type(&lib.r#type)
            && reconciled
            && (!self.is_incremental_scan || deferred_orphan_prune)
        {
            let orphaned_ids = remove_orphaned_tv_hierarchy(state, lib.id, None, None).await?;
            if !orphaned_ids.is_empty() {
                info!(
                    library = %lib.name,
                    removed = orphaned_ids.len(),
                    "Removed orphaned synthetic TV hierarchy items"
                );
                let remaining =
                    MAX_LIBRARY_CHANGED_ITEM_IDS.saturating_sub(changes.removed_ids_list.len());
                changes
                    .removed_ids_list
                    .extend(orphaned_ids.iter().take(remaining).copied());
                changes.removed_count += orphaned_ids.len();
            }
        }

        if changes.has_catalog_changes() || scan_had_errors {
            state.media_cache.invalidate_media_read_cache().await;
        }
        // Watcher registration uses this timestamp to skip a full catch-up.
        // A partial scan cannot establish freshness outside its own scope.
        let complete =
            !self.is_incremental_scan && reconciled && !scan_is_cancelled(&self.cancel_rx);
        if complete && changes.removed_count == 0 {
            with_mount_protection(&self.protection, |guard| {
                guard
                    .delete_breaker
                    .reset_library_if_generation(lib.id, self.scan_start_generation);
            });
        }
        Ok(complete)
    }

    fn broadcast_changes(&self, changes: &mut ScanChanges) {
        let state = &self.state;
        let lib = &self.lib;
        let inserted = changes.inserted;
        let removed_count = changes.removed_count;
        let updated_count = changes.updated_count;
        let skip_enrichment_new_ids = std::mem::take(&mut changes.skip_enrichment_new_ids);
        // ── LibraryChanged 广播（防抖：只在有实际变化时广播一次）────────
        // 不在每个 item 插入时广播，而是整个库扫描完成后统一广播一次
        // 这样大批量入库时也只触发一次客户端刷新
        if changes.has_catalog_changes() {
            let added_ids = library_changed_item_ids(&changes.inserted_ids, inserted);
            let removed_ids = library_changed_item_ids(&changes.removed_ids_list, removed_count);
            let broadcast_updated_ids =
                library_changed_item_ids(&changes.updated_ids, updated_count);
            broadcast_library_changed(
                state,
                &added_ids,
                &removed_ids,
                &broadcast_updated_ids,
                &[lib.id.to_string()],
            );
            debug!(
                items_added = inserted,
                items_removed = removed_count,
                items_updated = updated_count,
                omitted_item_ids = inserted > added_ids.len()
                    || removed_count > removed_ids.len()
                    || updated_count > broadcast_updated_ids.len(),
                "Broadcast LibraryChanged"
            );
        }
        if !skip_enrichment_new_ids.is_empty() && !state.indexing.is_library_import_active(lib.id) {
            state
                .events
                .emit_scrobble_library_items(lib.id, skip_enrichment_new_ids.clone());
            state
                .events
                .emit_webhook(emby_core::webhook::WebhookEvent::LibraryNew {
                    library_id: lib.id,
                    item_ids: skip_enrichment_new_ids,
                });
        }
    }
}

pub fn library_changed_item_ids(ids: &[i64], change_count: usize) -> Vec<String> {
    if change_count > MAX_LIBRARY_CHANGED_ITEM_IDS {
        // `FoldersAddedTo` still identifies the library to refresh. Omitting
        // the massive detail list avoids cloning it once per WebSocket client.
        Vec::new()
    } else {
        ids.iter().map(ToString::to_string).collect()
    }
}

pub(super) async fn remove_deleted_media_cache(
    state: &IndexingService,
    cleanup: &emby_db::repo::items::DeletedMediaCleanup,
) {
    state.media_cache.invalidate_deleted_media(
        &cleanup.version_ids,
        &cleanup.affected_entity_ids,
        &cleanup.affected_parent_version_ids,
    );
    let config = &state.config;
    crate::artifacts::remove_deleted_media_artifacts(
        crate::artifacts::ArtifactDirs {
            cache_dir: &config.cache_dir,
            data_dir: &config.data_dir,
        },
        &cleanup.version_ids,
        &cleanup.media_paths,
    )
    .await;
    if let Err(error) = crate::artwork::remove_unreferenced_image_paths(
        &state.db,
        &config.cache_dir,
        &cleanup.image_paths,
    )
    .await
    {
        warn!(%error, "Cannot remove deleted media artwork");
    }
}

pub async fn remove_orphaned_tv_hierarchy(
    state: &IndexingService,
    library_id: i64,
    candidate_seasons: Option<&[i64]>,
    candidate_series: Option<&[i64]>,
) -> anyhow::Result<Vec<i64>> {
    emby_library::reconcile::remove_orphaned_tv_hierarchy(
        &state.db,
        &ScanEffects(state),
        library_id,
        candidate_seasons,
        candidate_series,
    )
    .await
}
struct ScanEffects<'a>(&'a IndexingService);
impl RemovalSink for ScanEffects<'_> {
    fn capture_deletions(&self, id: i64) -> bool {
        self.0.events.has_deleted_webhook_subscribers()
            && !self.0.indexing.is_library_import_active(id)
    }
    async fn removed(&self, cleanup: &items::DeletedMediaCleanup) {
        remove_deleted_media_cache(self.0, cleanup).await;
    }
    fn deleted(&self, library_id: i64, items: Vec<emby_core::webhook::DeletedItemSummary>) {
        self.0
            .events
            .emit_webhook(emby_core::webhook::WebhookEvent::LibraryDeleted { library_id, items });
    }
}

#[cfg(test)]
#[path = "tests/scan.rs"]
mod tests;
