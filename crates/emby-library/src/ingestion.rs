//! Bounded batch ingestion and metadata scheduling during a library scan.

use emby_db::repo::items::{self, MediaItemInsert, ScannerMediaItemRow};
use serde_json::json;
use tracing::{debug, info, warn};

use crate::{
    folders::{ResolvedTvHierarchy, TvScanHierarchyCache, resolve_tv_episode_hierarchy},
    hierarchy::*,
    mount::*,
    reconcile::{LibraryIndexer, MAX_LIBRARY_CHANGED_ITEM_IDS, ScanChanges},
    source::*,
    targets::discovery_options,
};
use emby_core::library_options::{
    enable_multi_version_by_files, is_movie_collection_type, is_tv_collection_type,
    library_option_bool,
};
use emby_scanner::{
    ScannerResult,
    naming::*,
    scanner::{
        DiscoveredItem, ScanEvent, ScanOptions, ScanResult, ScanTarget,
        scan_targets_stream_with_assets_cancelable, scan_targets_stream_with_options_cancelable,
    },
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    pin::Pin,
    sync::{Arc, LazyLock, Mutex, Weak},
    task::Poll,
};
use tokio::sync::{Semaphore, mpsc, watch};

const SCAN_PREFETCH_CONCURRENCY: usize = 8;

fn mount_prefetch_semaphore(root: &Path) -> Arc<Semaphore> {
    static MOUNT_SEMAPHORES: LazyLock<Mutex<HashMap<PathBuf, Weak<Semaphore>>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    let mut guard = MOUNT_SEMAPHORES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.retain(|_, weak| weak.strong_count() > 0);
    if let Some(existing) = guard.get(root).and_then(Weak::upgrade) {
        return existing;
    }
    let semaphore = Arc::new(Semaphore::new(SCAN_PREFETCH_CONCURRENCY));
    guard.insert(root.to_path_buf(), Arc::downgrade(&semaphore));
    semaphore
}

/// Run up to `concurrency` futures concurrently while yielding their outputs
/// strictly in input order, borrowing cleanly from the caller's stack.
pub(crate) async fn run_ordered_bounded<T, F>(
    futures: impl IntoIterator<Item = F>,
    concurrency: usize,
) -> Vec<T>
where
    F: Future<Output = T>,
{
    let limit = concurrency.max(1);
    let mut pending = futures.into_iter();
    let mut in_flight: VecDeque<Option<Pin<Box<F>>>> = VecDeque::with_capacity(limit);
    let mut completed: VecDeque<Option<T>> = VecDeque::with_capacity(limit);
    let mut results = Vec::new();

    std::future::poll_fn(|cx| {
        loop {
            while in_flight.len() < limit {
                let Some(fut) = pending.next() else {
                    break;
                };
                in_flight.push_back(Some(Box::pin(fut)));
                completed.push_back(None);
            }

            for (slot, output) in in_flight.iter_mut().zip(completed.iter_mut()) {
                if let Some(fut) = slot.as_mut()
                    && let Poll::Ready(val) = fut.as_mut().poll(cx)
                {
                    *output = Some(val);
                    *slot = None;
                }
            }

            let mut drained = false;
            while completed.front().is_some_and(Option::is_some) {
                in_flight.pop_front();
                if let Some(Some(val)) = completed.pop_front() {
                    results.push(val);
                    drained = true;
                }
            }

            if in_flight.is_empty() {
                if !drained {
                    return Poll::Ready(std::mem::take(&mut results));
                }
                continue;
            }
            if !drained {
                return Poll::Pending;
            }
        }
    })
    .await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PrefetchPlan {
    None,
    ResolveStrm,
    ProbeNewLocalSize,
    ProbeExistingLocalSize,
}

enum PrefetchedIo {
    None,
    StrmTarget(Result<Option<String>, ScanReadError>),
    LocalNewSize(Result<i64, ScanReadError>),
    LocalExistingSize(Result<Option<i64>, ScanReadError>),
}

impl PrefetchedIo {
    fn read_error(&self) -> Option<&ScanReadError> {
        match self {
            Self::StrmTarget(Err(err))
            | Self::LocalNewSize(Err(err))
            | Self::LocalExistingSize(Err(err)) => Some(err),
            _ => None,
        }
    }
}

fn prefetch_plan_for_item(
    scan: &LibraryIndexer<'_>,
    path: &Path,
    existing: Option<&ScannerMediaItemRow>,
    skipped_roots: &HashSet<PathBuf>,
) -> PrefetchPlan {
    if skipped_roots.iter().any(|root| path.starts_with(root))
        || path_backed_off(scan.protection, path)
        || existing.is_some_and(|row| is_directory_container(&row.r#type))
    {
        return PrefetchPlan::None;
    }
    if emby_scanner::formats::is_strm_file(path) {
        return PrefetchPlan::ResolveStrm;
    }
    match existing {
        None => PrefetchPlan::ProbeNewLocalSize,
        Some(row) if is_tv_collection_type(&scan.lib.r#type) && row.r#type != "Episode" => {
            if scan.delete_settings_ready {
                PrefetchPlan::ProbeNewLocalSize
            } else {
                PrefetchPlan::None
            }
        }
        Some(row)
            if local_needs_metadata_probe(
                row.strm_target.as_deref(),
                row.size,
                &row.media_streams,
                source_type_switched(&row.extra_data),
            ) =>
        {
            PrefetchPlan::ProbeExistingLocalSize
        }
        Some(_) => PrefetchPlan::None,
    }
}

async fn prefetch_item_io<S: SourceResolverPort>(
    sink: &S,
    library_paths: &[PathBuf],
    protection: &SharedMountProtection,
    cancel_rx: Option<&watch::Receiver<bool>>,
    path: &Path,
    plan: PrefetchPlan,
) -> PrefetchedIo {
    if plan == PrefetchPlan::None
        || cancel_rx.is_some_and(|rx| *rx.borrow())
        || path_backed_off(protection, path)
    {
        return PrefetchedIo::None;
    }
    let root = scan_root_for_path(library_paths, path);
    let semaphore = mount_prefetch_semaphore(root);
    let Ok(_permit) = semaphore.acquire_owned().await else {
        return PrefetchedIo::None;
    };
    if cancel_rx.is_some_and(|rx| *rx.borrow()) || path_backed_off(protection, path) {
        return PrefetchedIo::None;
    }
    let outcome = match plan {
        PrefetchPlan::None => PrefetchedIo::None,
        PrefetchPlan::ResolveStrm => PrefetchedIo::StrmTarget(sink.resolve(path).await),
        PrefetchPlan::ProbeNewLocalSize => {
            PrefetchedIo::LocalNewSize(probe_new_local_size(path).await)
        }
        PrefetchPlan::ProbeExistingLocalSize => {
            PrefetchedIo::LocalExistingSize(probe_existing_local_size(path).await)
        }
    };
    if let Some(failure) = outcome.read_error()
        && failure.error.kind() == std::io::ErrorKind::TimedOut
    {
        record_mount_failure(protection, scan_root_for_path(library_paths, &failure.path));
    }
    outcome
}
pub struct Folder<'a> {
    pub item: &'a HierarchyItem,
    pub kind: &'static str,
    pub name: &'a str,
    pub year: Option<i32>,
    pub path: Option<&'a Path>,
    pub nfo: Option<PathBuf>,
    pub images: Vec<PathBuf>,
}
pub struct Existing<'a> {
    pub existing: ScannerMediaItemRow,
    pub discovered: &'a DiscoveredItem,
    pub content_changed: bool,
    pub episode_identity_reset: bool,
    pub name: String,
    pub year: Option<i32>,
    pub item_type: String,
}
pub struct Added<'a> {
    pub id: i64,
    pub name: String,
    pub year: Option<i32>,
    pub item_type: String,
    pub discovered: &'a DiscoveredItem,
    pub observed_version_path: Option<String>,
    pub is_playable_media: bool,
}
/// Facts are delivered during the scan, without executing network enrichment.
pub trait IndexBatchSink: SourceResolverPort + Send + Sync {
    fn folder(&mut self, folder: Folder<'_>) -> impl Future<Output = anyhow::Result<()>> + Send;
    fn existing(&mut self, item: Existing<'_>)
    -> impl Future<Output = anyhow::Result<bool>> + Send;
    fn added(&mut self, item: Added<'_>) -> impl Future<Output = anyhow::Result<()>> + Send;
    fn importing(&self) -> bool;
    fn invalidated(&self, id: i64, path: &Path) -> impl Future<Output = ()> + Send;
    fn replaced(&self, cleanup: &items::DeletedMediaCleanup) -> impl Future<Output = ()> + Send;
}
enum ExistingScanOutcome {
    Deferred,
    Stale,
    Applied(items::ScanWrite),
}

struct NewFile {
    discovered: DiscoveredItem,
    row: MediaItemInsert,
    file_stem: String,
}

fn path_covered_by_pending_renames(moves: &[Arc<RenamePaths>], path: &Path) -> bool {
    moves.iter().any(|paths| paths.covers(path))
}

impl NewFile {
    // Build the stream list at the write boundary, including after a parent
    // refresh or a fallback from a partitioned insert to an individual one.
    fn prepare_for_write(
        &mut self,
        moves: &[Arc<RenamePaths>],
        replacing: Option<&serde_json::Value>,
    ) -> bool {
        if path_covered_by_pending_renames(moves, &self.discovered.media_path) {
            return false;
        }
        // A wrong-type rebuild deletes the old version and its references.
        if replacing.is_some_and(|streams| protected_subtitles(streams, moves).next().is_some()) {
            return false;
        }
        self.row.media_streams = serde_json::Value::Array(companion_subtitles(
            &self.discovered,
            &self.file_stem,
            moves,
        ));
        true
    }
}

fn retain_unprotected_pending_files(pending: &mut Vec<NewFile>, moves: &[Arc<RenamePaths>]) {
    pending.retain_mut(|file| file.prepare_for_write(moves, None));
}

fn missing_tv_parent_id(
    error: &emby_db::DbError,
    series_id: Option<i64>,
    season_id: Option<i64>,
) -> Option<i64> {
    let missing = error.missing_parent_id()?;
    (series_id == Some(missing) || season_id == Some(missing)).then_some(missing)
}

pub struct ScanIngestion<S> {
    // A sorted vector avoids retaining an additional hash table for full scans.
    pub scanned_paths: Vec<String>,
    pub changes: ScanChanges,
    pub sink: S,
    pub errors: Vec<String>,
    skipped_roots: std::collections::HashSet<std::path::PathBuf>,
    tv_cache: TvScanHierarchyCache,
    enable_multi_version_by_files: bool,
}

fn pending_batch_items<'a>(
    batch: &'a mut Vec<DiscoveredItem>,
    paths: Vec<String>,
    cancel_rx: &'a Option<watch::Receiver<bool>>,
) -> impl Iterator<Item = (DiscoveredItem, String)> + 'a {
    let keep: Vec<bool> = {
        let mut seen = HashSet::with_capacity(paths.len());
        paths
            .iter()
            .map(|path| seen.insert(path.as_str()))
            .collect()
    };
    batch
        .drain(..)
        .zip(paths)
        .zip(keep)
        .take_while(move |_| !scan_is_cancelled(cancel_rx))
        .filter_map(|((item, path), unique)| unique.then_some((item, path)))
}

impl<S: IndexBatchSink> ScanIngestion<S> {
    fn new(sink: S, enable_multi_version_by_files: bool) -> Self {
        Self {
            scanned_paths: Vec::new(),
            changes: ScanChanges::default(),
            sink,
            errors: Vec::new(),
            skipped_roots: std::collections::HashSet::new(),
            tv_cache: TvScanHierarchyCache::default(),
            enable_multi_version_by_files,
        }
    }

    async fn ingest_discovered_batch(
        &mut self,
        scan: &LibraryIndexer<'_>,
        batch: &mut Vec<DiscoveredItem>,
    ) -> anyhow::Result<()> {
        // The queued migration owns the destination and will rescan it.
        // Record it for inventory without creating a competing version.
        let moves = scan.pending_renames();
        batch.retain(|item| {
            if path_covered_by_pending_renames(&moves, &item.media_path) {
                self.scanned_paths
                    .push(item.media_path.to_string_lossy().into_owned());
                return false;
            }
            true
        });
        if !batch.is_empty() {
            Box::pin(self.ingest_batch(scan, batch)).await?;
        }
        Ok(())
    }

    async fn ingest_batch(
        &mut self,
        scan: &LibraryIndexer<'_>,
        discovered_batch: &mut Vec<DiscoveredItem>,
    ) -> anyhow::Result<()> {
        let batch_paths = discovered_batch
            .iter()
            .map(|item| item.media_path.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        let mut existing_by_path =
            items::get_scanner_items_by_paths(scan.db, scan.lib.id, &batch_paths)
                .await?
                .into_iter()
                .map(|item| (item.path.clone(), item))
                .collect::<HashMap<_, _>>();
        let work: Vec<_> = pending_batch_items(discovered_batch, batch_paths, scan.cancel_rx)
            .map(|(discovered, path_str)| {
                let existing = existing_by_path.remove(&path_str);
                let plan = prefetch_plan_for_item(
                    scan,
                    &discovered.media_path,
                    existing.as_ref(),
                    &self.skipped_roots,
                );
                (discovered, path_str, existing, plan)
            })
            .collect();
        let prefetched = if work
            .iter()
            .any(|(_, _, _, plan)| *plan != PrefetchPlan::None)
        {
            let sink = &self.sink;
            let library_paths = scan.library_paths;
            let protection = scan.protection;
            let cancel_rx = scan.cancel_rx.as_ref();
            let prefetch_futures: Vec<_> = work
                .iter()
                .map(|(discovered, _, _, plan)| {
                    prefetch_item_io(
                        sink,
                        library_paths,
                        protection,
                        cancel_rx,
                        discovered.media_path.as_path(),
                        *plan,
                    )
                })
                .collect();
            run_ordered_bounded(prefetch_futures, SCAN_PREFETCH_CONCURRENCY).await
        } else {
            std::iter::repeat_with(|| PrefetchedIo::None)
                .take(work.len())
                .collect()
        };

        let mut pending = Vec::new();
        for ((discovered, path_str, existing, _), prefetched_io) in work.into_iter().zip(prefetched)
        {
            if scan_is_cancelled(scan.cancel_rx) {
                break;
            }
            let path = &discovered.media_path;
            if self.skipped_roots.iter().any(|root| path.starts_with(root)) {
                continue;
            }
            if path_backed_off(scan.protection, path) {
                let root = scan_root_for_path(scan.library_paths, path);
                self.skipped_roots.insert(root.to_path_buf());
                if let Some(failure) = prefetched_io.read_error()
                    && failure.error.kind() == std::io::ErrorKind::TimedOut
                {
                    self.errors.push(failure.to_string());
                } else {
                    self.errors
                        .push(format!("Mount backoff during scan of {}", path.display()));
                }
                continue;
            }
            // Re-check pending renames after async prefetch before any DB write.
            if path_covered_by_pending_renames(&scan.pending_renames(), path) {
                self.scanned_paths.push(path_str);
                continue;
            }
            if existing
                .as_ref()
                .is_some_and(|row| is_directory_container(&row.r#type))
            {
                self.errors
                    .push(format!("Media path conflicts with a container: {path_str}"));
                self.scanned_paths.push(path_str);
                continue;
            }
            let new_row_path = if existing.is_some() {
                self.scanned_paths.push(path_str);
                Box::pin(self.flush_new(scan, &mut pending)).await?;
                None
            } else {
                self.scanned_paths.push(path_str.clone());
                Some(path_str)
            };
            if let Err(error) = self
                .ingest_item(
                    scan,
                    discovered,
                    new_row_path,
                    existing,
                    prefetched_io,
                    &mut pending,
                )
                .await
            {
                let Some(failure) = error.downcast_ref::<ScanReadError>() else {
                    return Err(error);
                };
                if failure.error.kind() == std::io::ErrorKind::TimedOut {
                    let root = scan_root_for_path(scan.library_paths, &failure.path);
                    record_mount_failure(scan.protection, root);
                    self.skipped_roots.insert(root.to_path_buf());
                }
                self.errors.push(failure.to_string());
            }
        }
        Box::pin(self.flush_new(scan, &mut pending)).await
    }

    fn evict_stale_tv_parent(
        &mut self,
        scan: &LibraryIndexer<'_>,
        error: &emby_db::DbError,
        series_id: Option<i64>,
        season_id: Option<i64>,
    ) -> bool {
        let Some(stale_id) = is_tv_collection_type(&scan.lib.r#type)
            .then(|| missing_tv_parent_id(error, series_id, season_id))
            .flatten()
        else {
            return false;
        };
        self.tv_cache.evict_parent(stale_id);
        true
    }

    async fn refresh_new_file_tv_hierarchy(
        &mut self,
        scan: &LibraryIndexer<'_>,
        file: &mut NewFile,
    ) -> anyhow::Result<()> {
        if !is_tv_collection_type(&scan.lib.r#type) || file.row.item_type != "Episode" {
            return Ok(());
        }
        let tv = resolve_tv_episode_hierarchy(
            scan,
            &file.file_stem,
            &file.discovered.media_path,
            !scan.skip_enrichment,
            false,
            &mut self.tv_cache,
            &mut self.sink,
        )
        .await?;
        self.changes.hierarchy_changed |= tv.series.catalog_changed || tv.season.catalog_changed;
        file.row.parent_id = Some(tv.season.id);
        file.row.series_id = Some(tv.series.id);
        file.row.season_id = Some(tv.season.id);
        file.row.extra_data = tv_display_names(&tv.series_display_name, &tv.season_display_name);
        Ok(())
    }

    async fn write_new_file_with_tv_retry(
        &mut self,
        scan: &LibraryIndexer<'_>,
        mut file: NewFile,
        replacing: Option<&ScannerMediaItemRow>,
    ) -> anyhow::Result<()> {
        let replacing_streams = replacing.map(|observed| &observed.media_streams);
        if !file.prepare_for_write(&scan.pending_renames(), replacing_streams) {
            return Ok(());
        }
        let first_attempt = match replacing {
            None => items::insert_with_status(scan.db, &file.row)
                .await
                .map(|(id, entity, created)| (id, entity, created, None)),
            Some(observed) => {
                items::replace_scanned_version(scan.db, scan.lib, observed, &file.row)
                    .await
                    .map(|(id, entity, created, cleanup)| (id, entity, created, Some(cleanup)))
            }
        };
        let (id, entity, created, cleanup) = match first_attempt {
            Ok(output) => output,
            Err(error)
                if self.evict_stale_tv_parent(
                    scan,
                    &error,
                    file.row.series_id,
                    file.row.season_id,
                ) =>
            {
                self.refresh_new_file_tv_hierarchy(scan, &mut file).await?;
                if !file.prepare_for_write(&scan.pending_renames(), replacing_streams) {
                    return Ok(());
                }
                match replacing {
                    None => items::insert_with_status(scan.db, &file.row)
                        .await
                        .map(|(id, entity, created)| (id, entity, created, None))?,
                    Some(observed) => {
                        items::replace_scanned_version(scan.db, scan.lib, observed, &file.row)
                            .await
                            .map(|(id, entity, created, cleanup)| {
                                (id, entity, created, Some(cleanup))
                            })?
                    }
                }
            }
            Err(error) => return Err(error.into()),
        };
        if let Some(ref cleanup) = cleanup {
            self.sink.replaced(cleanup).await;
        }
        self.record_insert(scan, file, (id, entity, created)).await
    }

    async fn insert_single_new_file(
        &mut self,
        scan: &LibraryIndexer<'_>,
        file: NewFile,
    ) -> anyhow::Result<()> {
        self.write_new_file_with_tv_retry(scan, file, None).await
    }

    async fn try_insert_pending_batch(
        &mut self,
        scan: &LibraryIndexer<'_>,
        pending: &mut Vec<NewFile>,
    ) -> anyhow::Result<Vec<Option<(i64, i64)>>> {
        let batch_result = {
            let rows = pending.iter().map(|file| &file.row).collect::<Vec<_>>();
            items::insert_scan_files_partitioned(scan.db, &rows).await
        };
        let error = match batch_result {
            Ok(outcomes) => return Ok(outcomes),
            Err(error) => error,
        };
        let (series_id, season_id) = pending.first().map_or((None, None), |first| {
            (first.row.series_id, first.row.season_id)
        });
        if !self.evict_stale_tv_parent(scan, &error, series_id, season_id) {
            return Err(error.into());
        }
        for file in pending.iter_mut() {
            self.refresh_new_file_tv_hierarchy(scan, file).await?;
        }
        retain_unprotected_pending_files(pending, &scan.pending_renames());
        if pending.is_empty() {
            return Ok(Vec::new());
        }
        let rows = pending.iter().map(|file| &file.row).collect::<Vec<_>>();
        Ok(items::insert_scan_files_partitioned(scan.db, &rows).await?)
    }

    async fn flush_new(
        &mut self,
        scan: &LibraryIndexer<'_>,
        pending: &mut Vec<NewFile>,
    ) -> anyhow::Result<()> {
        if pending.is_empty() || scan_is_cancelled(scan.cancel_rx) {
            pending.clear();
            return Ok(());
        }
        // Re-check pending renames right before DB commit after async I/O.
        retain_unprotected_pending_files(pending, &scan.pending_renames());
        if pending.is_empty() {
            return Ok(());
        }
        let outcomes = self.try_insert_pending_batch(scan, pending).await?;
        for (file, outcome) in pending.drain(..).zip(outcomes) {
            match outcome {
                Some((id, entity)) => {
                    self.record_insert(scan, file, (id, entity, true)).await?;
                }
                None => {
                    if scan_is_cancelled(scan.cancel_rx) {
                        continue;
                    }
                    self.insert_single_new_file(scan, file).await?;
                }
            }
        }
        Ok(())
    }

    async fn replace_existing_file(
        &mut self,
        scan: &LibraryIndexer<'_>,
        observed: &ScannerMediaItemRow,
        file: NewFile,
    ) -> anyhow::Result<()> {
        self.write_new_file_with_tv_retry(scan, file, Some(observed))
            .await
    }

    async fn resolve_hierarchy(
        &mut self,
        scan: &LibraryIndexer<'_>,
        file_stem: &str,
        path: &Path,
        existing: Option<&ScannerMediaItemRow>,
    ) -> anyhow::Result<Option<ResolvedTvHierarchy>> {
        if !is_tv_collection_type(&scan.lib.r#type) {
            return Ok(None);
        }
        let indexed = existing.is_some_and(|row| row.r#type == "Episode");
        let enqueue = if indexed {
            scan.refresh_metadata
        } else {
            !scan.skip_enrichment
        };
        let tv = resolve_tv_episode_hierarchy(
            scan,
            file_stem,
            path,
            enqueue,
            indexed,
            &mut self.tv_cache,
            &mut self.sink,
        )
        .await?;
        self.changes.hierarchy_changed |= tv.series.catalog_changed || tv.season.catalog_changed;
        Ok(Some(tv))
    }

    async fn ingest_item(
        &mut self,
        scan: &LibraryIndexer<'_>,
        discovered: DiscoveredItem,
        new_row_path: Option<String>,
        existing: Option<ScannerMediaItemRow>,
        prefetched: PrefetchedIo,
        pending: &mut Vec<NewFile>,
    ) -> anyhow::Result<()> {
        let raw_file_stem = discovered
            .media_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("Unknown");
        let is_strm = emby_scanner::formats::is_strm_file(&discovered.media_path);
        // A number of importers write URL-escaped remote filenames as the
        // `.strm` filename. Decode that *display* value before parsing it,
        // but keep the filesystem path and target URL entirely verbatim.
        let file_stem = strm_display_file_stem(raw_file_stem, is_strm);
        let (resolved_strm_target, prefetched_local_new, prefetched_local_existing) =
            match prefetched {
                PrefetchedIo::StrmTarget(res) => {
                    let Some(source) = res? else {
                        return Ok(());
                    };
                    (Some(source), None, None)
                }
                PrefetchedIo::LocalNewSize(res) => (None, Some(res), None),
                PrefetchedIo::LocalExistingSize(res) => (None, None, Some(res)),
                PrefetchedIo::None if is_strm => {
                    let Some(source) = self.sink.resolve(&discovered.media_path).await? else {
                        return Ok(());
                    };
                    (Some(source), None, None)
                }
                PrefetchedIo::None => (None, None, None),
            };
        // Finish filesystem-dependent identity checks before changing streams,
        // invalidating a source or replacing a row with the wrong type.
        let tv = self
            .resolve_hierarchy(scan, &file_stem, &discovered.media_path, existing.as_ref())
            .await?;
        let replacement = match existing {
            Some(existing) if tv.is_none() || existing.r#type == "Episode" => {
                return self
                    .update_existing(
                        scan,
                        &discovered,
                        existing,
                        &file_stem,
                        resolved_strm_target,
                        prefetched_local_existing,
                        tv,
                    )
                    .await;
            }
            Some(existing) if !scan.delete_settings_ready => {
                warn!(
                    id = existing.id,
                    "Deferring TV item replacement until settings load"
                );
                return Ok(());
            }
            Some(existing) => {
                warn!(
                    "Rebuilding TV library item with wrong type: {} was {}",
                    existing.name, existing.r#type
                );
                Some(existing)
            }
            None => None,
        };
        let row = Self::new_row(
            self.enable_multi_version_by_files,
            scan,
            &discovered,
            new_row_path,
            &file_stem,
            tv,
            resolved_strm_target,
            prefetched_local_new,
        )
        .await?;
        let file = NewFile {
            discovered,
            row,
            file_stem,
        };
        if let Some(observed) = replacement {
            return self.replace_existing_file(scan, &observed, file).await;
        }
        // Share parent validation within one season. Never span a discovery
        // page, existing-file mutation or a change of TV hierarchy.
        if pending
            .last()
            .is_some_and(|last| last.row.season_id != file.row.season_id)
        {
            self.flush_new(scan, pending).await?;
        }
        pending.push(file);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_existing_scan(
        &mut self,
        scan: &LibraryIndexer<'_>,
        discovered: &DiscoveredItem,
        existing: &mut ScannerMediaItemRow,
        file_stem: &str,
        tv: &mut Option<ResolvedTvHierarchy>,
        display_name: Option<String>,
        new_target: Option<String>,
        content_changed: bool,
        replacement_size: Option<i64>,
    ) -> anyhow::Result<ExistingScanOutcome> {
        let prepare = |existing: &ScannerMediaItemRow| {
            let moves = scan.pending_renames();
            if path_covered_by_pending_renames(&moves, &discovered.media_path) {
                return None;
            }
            Some(reconcile_companions(
                discovered,
                file_stem,
                &existing.media_streams,
                &moves,
            ))
        };
        let build_update = |current_tv: Option<&ResolvedTvHierarchy>, siblings| items::ScanUpdate {
            display_name: display_name.clone(),
            new_target: new_target.clone(),
            replace_content: content_changed,
            replacement_size,
            subtitles: Some((siblings, scan.managed_subtitles_dir)),
            episode: current_tv.map(|tv| items::ScannedEpisode {
                series_id: tv.series.id,
                season_id: tv.season.id,
                index_number: tv.episode.episode_number,
                index_number_end: tv.episode.episode_number_end,
                parent_index_number: tv.episode.season_number,
                managed_extra_patch: tv_display_names(
                    &tv.series_display_name,
                    &tv.season_display_name,
                ),
            }),
        };
        let Some(siblings) = prepare(existing) else {
            return Ok(ExistingScanOutcome::Deferred);
        };
        let applied = match existing
            .apply_scan(scan.db, build_update(tv.as_ref(), &siblings))
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                let (series_id, season_id) = tv.as_ref().map_or((None, None), |current_tv| {
                    (Some(current_tv.series.id), Some(current_tv.season.id))
                });
                if !self.evict_stale_tv_parent(scan, &error, series_id, season_id) {
                    return Err(error.into());
                }
                *tv = self
                    .resolve_hierarchy(scan, file_stem, &discovered.media_path, Some(existing))
                    .await?;
                let Some(siblings) = prepare(existing) else {
                    return Ok(ExistingScanOutcome::Deferred);
                };
                existing
                    .apply_scan(scan.db, build_update(tv.as_ref(), &siblings))
                    .await?
            }
        };
        Ok(match applied {
            Some(write) => ExistingScanOutcome::Applied(write),
            None => ExistingScanOutcome::Stale,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn update_existing(
        &mut self,
        scan: &LibraryIndexer<'_>,
        discovered: &DiscoveredItem,
        mut existing: ScannerMediaItemRow,
        file_stem: &str,
        target: Option<String>,
        prefetched_local_size: Option<Result<Option<i64>, ScanReadError>>,
        mut tv: Option<ResolvedTvHierarchy>,
    ) -> anyhow::Result<()> {
        // Finish all disk reads before reconciling this observation in the DB.
        let is_strm_target = target.is_some();
        let switched = source_type_switched(&existing.extra_data);
        let (source_change, replacement_size) = match target.as_deref() {
            Some(url) => (
                SourceChange::for_strm_existing(
                    existing.strm_target.as_deref(),
                    url,
                    existing.size,
                    &existing.media_streams,
                    switched,
                ),
                None,
            ),
            None => {
                let observed_size = match prefetched_local_size {
                    Some(result) => result?,
                    None if local_needs_metadata_probe(
                        existing.strm_target.as_deref(),
                        existing.size,
                        &existing.media_streams,
                        switched,
                    ) =>
                    {
                        probe_existing_local_size(&discovered.media_path).await?
                    }
                    None => None,
                };
                classify_local_source_change(
                    existing.strm_target.as_deref(),
                    existing.size,
                    &existing.media_streams,
                    observed_size,
                    switched,
                )
            }
        };
        let display_name = target
            .as_ref()
            .and_then(|_| decode_percent_encoded_display_text(&existing.name));
        let content_changed = source_change == SourceChange::Replaced;
        let new_target = target.filter(|_| source_change != SourceChange::Unchanged);
        let write = match self
            .apply_existing_scan(
                scan,
                discovered,
                &mut existing,
                file_stem,
                &mut tv,
                display_name,
                new_target,
                content_changed,
                replacement_size,
            )
            .await?
        {
            ExistingScanOutcome::Deferred => return Ok(()),
            ExistingScanOutcome::Stale => {
                // The file inventory is no longer authoritative for deletion.
                self.errors
                    .push(format!("File changed during discovery: {}", existing.path));
                return Ok(());
            }
            ExistingScanOutcome::Applied(write) => write,
        };
        if content_changed {
            if !is_strm_target {
                existing.strm_target = None;
            }
            if let Some(obj) = existing.extra_data.as_object_mut() {
                obj.remove("SourceTypeSwitched");
            }
            self.sink
                .invalidated(existing.id, &discovered.media_path)
                .await;
        }
        let (series_id, requeue_name, requeue_year) = if let Some(tv) = tv {
            (
                Some(tv.series.id),
                tv.episode
                    .episode_title
                    .unwrap_or_else(|| file_stem.to_owned()),
                tv.episode.year,
            )
        } else {
            (None, existing.name.clone(), existing.production_year)
        };
        let requeue_type = existing.r#type.clone();
        let episode_identity_reset = write.episode == items::EpisodeStructureUpdate::IdentityReset;
        if write.changed {
            self.changes.updated_count += 1;
            if self.changes.updated_ids.len() < MAX_LIBRARY_CHANGED_ITEM_IDS {
                self.changes.updated_ids.push(existing.id);
            }
        }

        let scheduled = self
            .sink
            .existing(Existing {
                existing,
                discovered,
                content_changed,
                episode_identity_reset,
                name: requeue_name,
                year: requeue_year,
                item_type: requeue_type,
            })
            .await?;
        if let Some(series_id) = series_id
            && (write.episode != items::EpisodeStructureUpdate::Unchanged
                || content_changed
                || scheduled)
        {
            self.changes.touched_series_ids.insert(series_id);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn new_row(
        enable_multi_version_by_files: bool,
        scan: &LibraryIndexer<'_>,
        discovered: &DiscoveredItem,
        media_path_str: Option<String>,
        file_stem: &str,
        tv: Option<ResolvedTvHierarchy>,
        resolved_strm_target: Option<String>,
        prefetched_local_size: Option<Result<i64, ScanReadError>>,
    ) -> anyhow::Result<MediaItemInsert> {
        let lib = scan.lib;
        let parsed_file_name = parse_media_name(file_stem);
        let movie_folder = is_movie_collection_type(&lib.r#type)
            .then(|| movie_folder_context(&discovered.media_path, scan.library_paths, file_stem))
            .flatten();
        // Keep the STRM file path for reconciliation and the resolved target for playback.
        let (strm_target, container, size) = if let Some(real_path) = resolved_strm_target {
            // Emby treats a .strm item as a STRM container entry. It keeps
            // the target URL/path for playback, but does not derive the
            // item's media info from the target file.
            (Some(real_path), Some("strm".into()), Some(0))
        } else {
            let container = discovered
                .media_path
                .extension()
                .and_then(|e| e.to_str())
                .map(|e| e.to_lowercase());
            let size = match prefetched_local_size {
                Some(result) => result?,
                None => probe_new_local_size(&discovered.media_path).await?,
            };
            (None, container, Some(size))
        };

        let mut parent_id = None;
        let mut series_id = None;
        let mut season_id = None;
        let mut index_number = None;
        let mut index_number_end = None;
        let mut parent_index_number = None;
        let (name, year, item_type, extra_data) = if let Some(tv) = tv {
            parent_id = Some(tv.season.id);
            series_id = Some(tv.series.id);
            season_id = Some(tv.season.id);
            index_number = tv.episode.episode_number;
            index_number_end = tv.episode.episode_number_end;
            parent_index_number = tv.episode.season_number;
            (
                tv.episode
                    .episode_title
                    .unwrap_or_else(|| file_stem.to_string()),
                tv.episode.year,
                "Episode",
                tv_display_names(&tv.series_display_name, &tv.season_display_name),
            )
        } else {
            let item_type = if is_movie_collection_type(&lib.r#type) {
                "Movie"
            } else {
                "Video"
            };
            let (name, year) = movie_folder
                .as_ref()
                .map(|context| (context.name.clone(), context.year))
                .unwrap_or(parsed_file_name);
            (name, year, item_type, json!({}))
        };

        Ok(MediaItemInsert {
            sort_name: Some(name.to_lowercase()),
            name,
            item_type: item_type.to_string(),
            library_id: lib.id,
            parent_id,
            series_id,
            season_id,
            index_number,
            index_number_end,
            parent_index_number,
            // path 始终存文件系统路径（strm 文件路径 / 普通媒体文件路径）
            // 用于去重检测和删除检测，保证与 scanned_paths 一致
            path: Some(
                media_path_str
                    .unwrap_or_else(|| discovered.media_path.to_string_lossy().into_owned()),
            ),
            production_year: year,
            date_created: chrono::Utc::now(),
            container,
            size,
            is_folder: false,
            // strm 的真实路径/URL 存入强类型 strm_target 列，播放时读取
            strm_target,
            source_group: automatic_source_group(
                enable_multi_version_by_files,
                item_type,
                &discovered.media_path,
                file_stem,
                movie_folder,
            ),
            extra_data,
            ..MediaItemInsert::default()
        })
    }

    async fn record_insert(
        &mut self,
        scan: &LibraryIndexer<'_>,
        file: NewFile,
        (id, entity_id, created_new_entity): (i64, i64, bool),
    ) -> anyhow::Result<()> {
        let NewFile {
            discovered, row, ..
        } = file;
        let MediaItemInsert {
            name,
            item_type,
            production_year: year,
            series_id,
            ..
        } = row;
        self.changes.inserted += 1;
        if let Some(sid) = series_id {
            self.changes.touched_series_ids.insert(sid);
        }
        if self.changes.inserted_ids.len() < MAX_LIBRARY_CHANGED_ITEM_IDS {
            self.changes.inserted_ids.push(id);
        }
        let is_playable_media = matches!(item_type.as_str(), "Movie" | "Episode");
        if created_new_entity && is_playable_media {
            self.changes.new_entity_ids.insert(entity_id);
        }
        debug!("Added: {} ({})", name, id);
        if scan.skip_enrichment {
            if created_new_entity && is_playable_media && !self.sink.importing() {
                self.changes.skip_enrichment_new_ids.push(id);
            }
        } else {
            self.sink
                .added(Added {
                    id,
                    name,
                    year,
                    item_type,
                    discovered: &discovered,
                    observed_version_path: row.path,
                    is_playable_media,
                })
                .await?;
        }
        Ok(())
    }
}

async fn probe_new_local_size(path: &Path) -> Result<i64, ScanReadError> {
    let meta = probe_metadata(path)
        .await
        .map_err(|error| ScanReadError::new(path, error))?;
    i64::try_from(meta.len()).map_err(|error| {
        ScanReadError::new(
            path,
            std::io::Error::new(std::io::ErrorKind::InvalidData, error),
        )
    })
}

async fn probe_existing_local_size(path: &Path) -> Result<Option<i64>, ScanReadError> {
    let meta = probe_metadata(path)
        .await
        .map_err(|error| ScanReadError::new(path, error))?;
    if !meta.is_file() || meta.len() == 0 {
        return Ok(None);
    }
    i64::try_from(meta.len()).map(Some).map_err(|error| {
        ScanReadError::new(
            path,
            std::io::Error::new(std::io::ErrorKind::InvalidData, error),
        )
    })
}

pub fn is_directory_container(item_type: &str) -> bool {
    matches!(item_type, "Series" | "Season" | "Folder" | "BoxSet")
}

fn protected_subtitles<'a>(
    existing: &'a serde_json::Value,
    moves: &'a [Arc<RenamePaths>],
) -> impl Iterator<Item = &'a serde_json::Value> {
    existing.as_array().into_iter().flatten().filter(|stream| {
        stream["Type"] == "Subtitle"
            && emby_core::media_info::subtitle_is_external(stream) == Some(true)
            && stream["Path"]
                .as_str()
                .is_some_and(|path| path_covered_by_pending_renames(moves, Path::new(path)))
    })
}

fn reconcile_companions(
    discovered: &DiscoveredItem,
    file_stem: &str,
    existing: &serde_json::Value,
    moves: &[Arc<RenamePaths>],
) -> Vec<serde_json::Value> {
    let mut desired = companion_subtitles(discovered, file_stem, moves);
    if !moves.is_empty() {
        // The scanner treats an omitted sibling as deleted. Keep the exact
        // prior track even when the protected path was absent during the walk.
        desired.extend(protected_subtitles(existing, moves).cloned());
    }
    desired
}

fn companion_subtitles(
    discovered: &DiscoveredItem,
    file_stem: &str,
    moves: &[Arc<RenamePaths>],
) -> Vec<serde_json::Value> {
    let raw = discovered
        .media_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("Unknown");
    build_external_subtitle_streams(&discovered.subtitle_paths, raw, file_stem, moves)
}

pub fn build_external_subtitle_streams(
    subtitle_paths: &[PathBuf],
    raw_video_stem: &str,
    decoded_video_stem: &str,
    moves: &[Arc<RenamePaths>],
) -> Vec<serde_json::Value> {
    if subtitle_paths.is_empty() {
        return Vec::new();
    }
    let mut streams = Vec::with_capacity(subtitle_paths.len());
    let raw_stem_lower = raw_video_stem.to_lowercase();
    let decoded_stem_lower = decoded_video_stem.to_lowercase();
    for (idx, sub_path) in subtitle_paths
        .iter()
        .filter(|path| !path_covered_by_pending_renames(moves, path))
        .enumerate()
    {
        let Some(ext) = sub_path
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase)
            .filter(|e| !e.is_empty())
        else {
            continue;
        };
        let codec = match ext.as_str() {
            "srt" => "subrip",
            "vtt" => "webvtt",
            other => other,
        };
        let is_text = matches!(ext.as_str(), "srt" | "ass" | "ssa" | "vtt");
        let stem = sub_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        let stem_lower = stem.to_lowercase();
        let suffix = stem_lower
            .strip_prefix(&raw_stem_lower)
            .or_else(|| {
                (decoded_stem_lower != raw_stem_lower)
                    .then(|| stem_lower.strip_prefix(&decoded_stem_lower))
                    .flatten()
            })
            .unwrap_or_default();
        let tokens: Vec<&str> = suffix
            .split(['.', '_', '-'])
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .collect();
        let is_forced = tokens.iter().any(|t| matches!(*t, "forced" | "force"));
        let is_default = tokens.contains(&"default");
        let is_hi = tokens.iter().any(|t| matches!(*t, "sdh" | "hi" | "cc"));
        let language = tokens
            .iter()
            .copied()
            .find(|t| !matches!(*t, "forced" | "force" | "default" | "sdh" | "hi" | "cc"))
            .map(str::to_string);
        let display_title = sub_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("Subtitle")
            .to_string();
        streams.push(serde_json::json!({
            "Index": idx as i32,
            "Type": "Subtitle",
            "Codec": codec,
            "DisplayTitle": display_title,
            "Path": sub_path.to_string_lossy(),
            "IsExternal": true,
            "IsDefault": is_default,
            "IsForced": is_forced,
            "IsHearingImpaired": is_hi,
            "IsTextSubtitleStream": is_text,
            "SupportsExternalStream": true,
            "DeliveryMethod": "External",
            "Language": language,
        }));
    }
    streams
}

fn scan_is_cancelled(cancel_rx: &Option<watch::Receiver<bool>>) -> bool {
    cancel_rx.as_ref().is_some_and(|rx| *rx.borrow())
}

impl LibraryIndexer<'_> {
    pub async fn discover<S: IndexBatchSink>(
        &self,
        scan_targets: Vec<ScanTarget>,
        scan_semaphore: Arc<Semaphore>,
        sink: S,
    ) -> anyhow::Result<ScanIngestion<S>> {
        let lib = self.lib;
        let opts = self.opts;
        if self.is_incremental_scan {
            info!(
                "Incrementally scanning library: {} ({}) across {} changed target(s)",
                lib.name,
                lib.id,
                scan_targets.len()
            );
        } else {
            info!("Scanning library: {} ({})", lib.name, lib.id);
        }

        let grouping = enable_multi_version_by_files(&lib.options).map_err(anyhow::Error::msg)?;

        // EnableRealtimeMonitor — 已在 watcher 里处理，这里只记录
        let realtime = library_option_bool(opts, "EnableRealtimeMonitor", false);
        if !realtime {
            debug!("Library {}: realtime monitor disabled", lib.name);
        }

        // Stream discovered entries into a bounded queue. This lets a large
        // library scan overlap directory traversal with database ingestion
        // without retaining every DiscoveredItem in memory.
        let mut ingestion = ScanIngestion::new(sink, grouping);
        let (mut errors, mut excluded_prefixes) = if is_tv_collection_type(&lib.r#type) {
            self.discover_stream::<ScanEvent, _>(scan_targets, scan_semaphore, &mut ingestion)
                .await?
        } else {
            self.discover_stream::<DiscoveredItem, _>(scan_targets, scan_semaphore, &mut ingestion)
                .await?
        };
        excluded_prefixes.sort_unstable();
        excluded_prefixes.dedup();
        ingestion.changes.excluded_prefixes = excluded_prefixes;
        errors.append(&mut ingestion.errors);
        ingestion.errors = errors;
        Ok(ingestion)
    }

    async fn discover_stream<E: DiscoveryEvent, S: IndexBatchSink>(
        &self,
        targets: Vec<ScanTarget>,
        semaphore: Arc<Semaphore>,
        ingestion: &mut ScanIngestion<S>,
    ) -> anyhow::Result<(Vec<String>, Vec<PathBuf>)> {
        let (tx, mut rx) = mpsc::channel::<E>(512);
        let roots = self.library_paths.to_vec();
        let protection = Arc::clone(self.protection);
        let cancel = self.cancel_rx.clone();
        let options = discovery_options(self.opts);
        let walker = tokio::spawn(async move {
            walk_scan_targets(
                targets,
                roots,
                protection,
                cancel,
                |target, cancel| E::scan(target, Arc::clone(&semaphore), &options, &tx, cancel),
                || tx.is_closed(),
            )
            .await
        });
        let mut events = Vec::with_capacity(256);
        let mut batch = Vec::with_capacity(256);
        let mut ingestion_result = Ok(());
        while rx.recv_many(&mut events, 256).await > 0 {
            if scan_is_cancelled(self.cancel_rx) {
                break;
            }
            E::collect_batch(&mut events, &mut batch, &mut ingestion.tv_cache);
            if !batch.is_empty() {
                ingestion_result = ingestion.ingest_discovered_batch(self, &mut batch).await;
                if ingestion_result.is_err() {
                    break;
                }
            }
        }
        // Always close the bounded channel before joining, including on DB errors.
        drop(rx);
        let walked = walker
            .await
            .map_err(|error| anyhow::anyhow!("Scanner task failed: {error}"))?;
        ingestion_result?;
        Ok(walked?)
    }
}

trait DiscoveryEvent: Sized + Send + 'static {
    fn scan(
        target: ScanTarget,
        semaphore: Arc<Semaphore>,
        options: &ScanOptions,
        tx: &mpsc::Sender<Self>,
        cancel: Option<watch::Receiver<bool>>,
    ) -> impl Future<Output = ScannerResult<ScanResult>> + Send;

    fn collect_batch(
        events: &mut Vec<Self>,
        batch: &mut Vec<DiscoveredItem>,
        cache: &mut TvScanHierarchyCache,
    );
}

impl DiscoveryEvent for DiscoveredItem {
    async fn scan(
        target: ScanTarget,
        semaphore: Arc<Semaphore>,
        options: &ScanOptions,
        tx: &mpsc::Sender<Self>,
        cancel: Option<watch::Receiver<bool>>,
    ) -> ScannerResult<ScanResult> {
        scan_targets_stream_with_options_cancelable(&[target], semaphore, options, tx, cancel).await
    }

    fn collect_batch(
        events: &mut Vec<Self>,
        batch: &mut Vec<DiscoveredItem>,
        _: &mut TvScanHierarchyCache,
    ) {
        std::mem::swap(events, batch);
    }
}

impl DiscoveryEvent for ScanEvent {
    async fn scan(
        target: ScanTarget,
        semaphore: Arc<Semaphore>,
        options: &ScanOptions,
        tx: &mpsc::Sender<Self>,
        cancel: Option<watch::Receiver<bool>>,
    ) -> ScannerResult<ScanResult> {
        scan_targets_stream_with_assets_cancelable(&[target], semaphore, options, tx, cancel).await
    }

    fn collect_batch(
        events: &mut Vec<Self>,
        batch: &mut Vec<DiscoveredItem>,
        cache: &mut TvScanHierarchyCache,
    ) {
        for event in events.drain(..) {
            match event {
                ScanEvent::DirAssets(assets) => cache.record_dir_assets(assets),
                ScanEvent::Item(item) => batch.push(item),
            }
        }
    }
}

async fn walk_scan_targets<F, Fut>(
    scan_targets: Vec<ScanTarget>,
    roots: Vec<PathBuf>,
    protection: SharedMountProtection,
    cancel_rx: Option<watch::Receiver<bool>>,
    scan_one: F,
    is_closed: impl Fn() -> bool,
) -> Result<(Vec<String>, Vec<PathBuf>), emby_scanner::ScannerError>
where
    F: Fn(ScanTarget, Option<watch::Receiver<bool>>) -> Fut,
    Fut: Future<Output = ScannerResult<ScanResult>>,
{
    let mut errors = Vec::new();
    let mut excluded_prefixes = Vec::new();
    let mut timed_out_roots = HashSet::new();
    for target in scan_targets {
        if is_closed() || scan_is_cancelled(&cancel_rx) {
            break;
        }
        let root = scan_root_for_path(&roots, target.path()).to_path_buf();
        if timed_out_roots.contains(&root) || path_backed_off(&protection, target.path()) {
            errors.push(format!(
                "Skipping backed-off path {}",
                target.path().display()
            ));
            continue;
        }
        let target_path = target.path().to_path_buf();
        let mut batch = scan_one(target, cancel_rx.clone()).await?;
        if !batch.timed_out_directories.is_empty() {
            record_mount_failure(&protection, &root);
            timed_out_roots.insert(root);
        }
        if batch.incomplete {
            errors.push(format!(
                "Incomplete directory discovery under {}",
                target_path.display()
            ));
        }
        excluded_prefixes.append(&mut batch.excluded_prefixes);
        errors.append(&mut batch.errors);
    }
    Ok((errors, excluded_prefixes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_stops_between_items_without_processing_duplicates() {
        let (tx, rx) = watch::channel(false);
        let cancel = Some(rx);
        let paths = ["a", "a", "b", "c"].map(str::to_owned);
        let mut batch = paths
            .iter()
            .map(|path| DiscoveredItem {
                media_path: PathBuf::from(path),
                nfo_path: None,
                subtitle_paths: vec![],
                image_paths: vec![],
                mediainfo_sidecar_path: None,
            })
            .collect();
        let mut pending = pending_batch_items(&mut batch, Vec::from(paths), &cancel);
        assert_eq!(pending.next().map(|(_, path)| path).as_deref(), Some("a"));
        assert_eq!(pending.next().map(|(_, path)| path).as_deref(), Some("b"));
        tx.send_replace(true);
        assert!(pending.next().is_none());
    }

    #[test]
    fn pre_commit_pending_rename_guard_filters_newly_protected_files() {
        let make_new_file = |path: &str| NewFile {
            discovered: DiscoveredItem {
                media_path: PathBuf::from(path),
                nfo_path: None,
                subtitle_paths: vec![],
                image_paths: vec![],
                mediainfo_sidecar_path: None,
            },
            row: MediaItemInsert::default(),
            file_stem: "ep".into(),
        };
        let mut pending = vec![
            make_new_file("/tv/Show/Season 1/S01E01.mkv"),
            make_new_file("/tv/Show/Season 10/S10E01.mkv"),
            make_new_file("/tv/Other/Season 1/S01E01.mkv"),
        ];
        let moves = vec![Arc::new(RenamePaths {
            from: PathBuf::from("/tv/Show/Season 1"),
            to: PathBuf::from("/tv/Show/Season 01"),
        })];
        retain_unprotected_pending_files(&mut pending, &moves);
        let remaining: Vec<_> = pending
            .iter()
            .map(|f| f.discovered.media_path.as_path())
            .collect();
        assert_eq!(
            remaining,
            vec![
                Path::new("/tv/Show/Season 10/S10E01.mkv"),
                Path::new("/tv/Other/Season 1/S01E01.mkv"),
            ]
        );
    }

    #[test]
    fn protected_companions_skip_arrivals_and_preserve_absent_external_tracks() {
        let incoming = PathBuf::from("/lib/Movie.en.srt");
        let absent = PathBuf::from("/lib/Movie.fr.srt");
        let ordinary = PathBuf::from("/lib/Movie.ja.srt");
        let mut file = NewFile {
            discovered: DiscoveredItem {
                media_path: "/lib/Movie.mkv".into(),
                subtitle_paths: vec![incoming.clone(), ordinary.clone()],
                nfo_path: None,
                image_paths: vec![],
                mediainfo_sidecar_path: None,
            },
            row: MediaItemInsert::default(),
            file_stem: "Movie".into(),
        };
        let existing = json!([
            {"Type":"Subtitle","IsExternal":true,"Path":absent,"Index":7,"Language":"fr","IsForced":true},
            {"Type":"Subtitle","IsExternal":true,"Path":"/lib/Movie.de.srt","Index":8},
            {"Type":"Subtitle","IsExternal":false,"Path":incoming,"Index":9}
        ]);
        let mount = MountProtectionState::new();
        let guard = mount
            .path_protection
            .protect_pair(Some(1), absent, incoming.clone());
        let moves = mount.all_pending_renames(1);
        assert!(file.prepare_for_write(&moves, None));
        let desired = reconcile_companions(&file.discovered, "Movie", &existing, &moves);
        assert_eq!(desired.len(), 2);
        assert_eq!(desired[0]["Path"], json!(ordinary));
        assert_eq!(desired[0]["Index"], 0);
        assert_eq!(desired[1], existing[0]);
        assert_eq!(file.row.media_streams, json!([desired[0]]));
        assert!(!file.prepare_for_write(&moves, Some(&existing)));

        drop(guard);
        let moves = mount.all_pending_renames(1);
        assert!(file.prepare_for_write(&moves, Some(&existing)));
        let desired = reconcile_companions(&file.discovered, "Movie", &existing, &moves);
        assert_eq!(desired.len(), 2);
        assert_eq!(desired[0]["Path"], json!(incoming));
        assert_eq!(file.row.media_streams, json!(desired));
    }

    #[test]
    fn missing_tv_parent_id_matches_only_confirmed_missing_parent_of_item() {
        let missing_series = emby_db::DbError::MissingParent(10);
        assert_eq!(
            missing_tv_parent_id(&missing_series, Some(10), Some(20)),
            Some(10)
        );
        assert_eq!(
            missing_tv_parent_id(&missing_series, Some(99), Some(20)),
            None
        );
        assert_eq!(missing_tv_parent_id(&missing_series, None, None), None);

        let generic_not_found = emby_db::DbError::NotFound("Missing parent 10".into());
        assert_eq!(
            missing_tv_parent_id(&generic_not_found, Some(10), Some(20)),
            None
        );

        let cross_library =
            emby_db::DbError::ValidationError("Parent 10 is outside library 1".into());
        assert_eq!(
            missing_tv_parent_id(&cross_library, Some(10), Some(20)),
            None
        );

        let inconsistent = emby_db::DbError::ValidationError("Inconsistent TV parents".into());
        assert_eq!(
            missing_tv_parent_id(&inconsistent, Some(10), Some(20)),
            None
        );
    }

    #[test]
    fn url_encoded_strm_external_subtitles_retain_tags_from_raw_and_decoded_stems() {
        let raw_stem = "Movie%20Name%20%282024%29";
        let decoded_stem = strm_display_file_stem(raw_stem, true);
        assert_eq!(decoded_stem, "Movie Name (2024)");

        let subs = vec![
            PathBuf::from("/lib/Movie%20Name%20%282024%29.zh.forced.srt"),
            PathBuf::from("/lib/Movie%20Name%20%282024%29.en.default.sdh.ass"),
            PathBuf::from("/lib/Movie Name (2024).ja.hi.vtt"),
        ];
        let streams = build_external_subtitle_streams(&subs, raw_stem, &decoded_stem, &[]);
        assert_eq!(streams.len(), 3);

        assert_eq!(streams[0]["Language"], "zh");
        assert_eq!(streams[0]["IsForced"], true);
        assert_eq!(streams[0]["IsDefault"], false);
        assert_eq!(streams[0]["IsHearingImpaired"], false);
        assert_eq!(streams[0]["Codec"], "subrip");

        assert_eq!(streams[1]["Language"], "en");
        assert_eq!(streams[1]["IsForced"], false);
        assert_eq!(streams[1]["IsDefault"], true);
        assert_eq!(streams[1]["IsHearingImpaired"], true);
        assert_eq!(streams[1]["Codec"], "ass");

        assert_eq!(streams[2]["Language"], "ja");
        assert_eq!(streams[2]["IsHearingImpaired"], true);
        assert_eq!(streams[2]["Codec"], "webvtt");
    }

    #[tokio::test]
    async fn ordered_bounded_prefetch_preserves_order_and_enforces_concurrency_cap() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::{Barrier, oneshot};

        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(3));
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let release_tx = Arc::new(Mutex::new(Some(release_tx)));
        let release_rx = Arc::new(tokio::sync::Mutex::new(Some(release_rx)));

        let outputs = run_ordered_bounded(
            (0..6usize).map(|idx| {
                let active = Arc::clone(&active);
                let max_active = Arc::clone(&max_active);
                let barrier = Arc::clone(&barrier);
                let release_tx = Arc::clone(&release_tx);
                let release_rx = Arc::clone(&release_rx);
                async move {
                    let current = active.fetch_add(1, Ordering::AcqRel) + 1;
                    max_active.fetch_max(current, Ordering::AcqRel);
                    if idx < 3 {
                        barrier.wait().await;
                    }
                    // Force item 0 to complete AFTER item 1 & 2 without any sleep.
                    if idx == 0 {
                        let rx = release_rx.lock().await.take().unwrap();
                        let _ = rx.await;
                    } else if idx == 2
                        && let Some(tx) = release_tx.lock().unwrap().take()
                    {
                        let _ = tx.send(());
                    }
                    active.fetch_sub(1, Ordering::AcqRel);
                    idx * 10
                }
            }),
            3,
        )
        .await;

        assert_eq!(max_active.load(Ordering::Acquire), 3);
        assert_eq!(outputs, vec![0, 10, 20, 30, 40, 50]);
    }

    #[tokio::test]
    async fn prefetch_item_io_records_timeout_backoff_and_skips_backed_off_or_cancelled_paths() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct StubResolver {
            calls: AtomicUsize,
            timeout: bool,
        }

        impl SourceResolverPort for StubResolver {
            async fn resolve(&self, path: &Path) -> Result<Option<String>, ScanReadError> {
                self.calls.fetch_add(1, Ordering::AcqRel);
                if self.timeout {
                    return Err(ScanReadError::new(
                        path,
                        std::io::Error::new(std::io::ErrorKind::TimedOut, "fuse hung"),
                    ));
                }
                Ok(Some("https://cdn.example/v.mkv".into()))
            }
        }

        let roots = vec![PathBuf::from("/mnt/fuse")];
        let path = PathBuf::from("/mnt/fuse/Movie.strm");
        let protection = Arc::new(Mutex::new(MountProtectionState::new()));
        let (cancel_tx, cancel_rx) = watch::channel(false);

        // TimedOut error triggers mount backoff on the root.
        let timing_out = StubResolver {
            calls: AtomicUsize::new(0),
            timeout: true,
        };
        let first = prefetch_item_io(
            &timing_out,
            &roots,
            &protection,
            Some(&cancel_rx),
            &path,
            PrefetchPlan::ResolveStrm,
        )
        .await;
        assert_eq!(timing_out.calls.load(Ordering::Acquire), 1);
        assert_eq!(
            first.read_error().map(|err| err.error.kind()),
            Some(std::io::ErrorKind::TimedOut)
        );
        assert!(path_backed_off(&protection, &path));

        // Subsequent prefetch on the backed-off root skips disk I/O completely.
        let healthy = StubResolver {
            calls: AtomicUsize::new(0),
            timeout: false,
        };
        let skipped = prefetch_item_io(
            &healthy,
            &roots,
            &protection,
            Some(&cancel_rx),
            &path,
            PrefetchPlan::ResolveStrm,
        )
        .await;
        assert!(matches!(skipped, PrefetchedIo::None));
        assert_eq!(healthy.calls.load(Ordering::Acquire), 0);

        // Cancelled scan skips I/O even on a healthy mount.
        let fresh_protection = Arc::new(Mutex::new(MountProtectionState::new()));
        cancel_tx.send_replace(true);
        let cancelled = prefetch_item_io(
            &healthy,
            &roots,
            &fresh_protection,
            Some(&cancel_rx),
            &path,
            PrefetchPlan::ResolveStrm,
        )
        .await;
        assert!(matches!(cancelled, PrefetchedIo::None));
        assert_eq!(healthy.calls.load(Ordering::Acquire), 0);
    }
}
