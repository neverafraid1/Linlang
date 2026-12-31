//! Recheck mount health, rename ownership and deletion budgets at each write.
use crate::ingestion::run_ordered_bounded;
use crate::mount::*;
use crate::targets::discovery_options;
use emby_db::{PgPool, models::LibraryRow, repo::items};
use emby_scanner::scanner::ScanOptions;
use std::{
    borrow::Cow,
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};
use tokio::sync::watch;
use tracing::{debug, error, info, warn};
pub const MAX_LIBRARY_CHANGED_ITEM_IDS: usize = 1000;
const SCAN_RECONCILE_DELETE_BATCH_SIZE: usize = 1_000;
const MAX_RECONCILE_REMOVED_PATH_LOGS: usize = 100;
struct ReconciliationPlan {
    candidates: Vec<(i64, String)>,
    roots: Vec<RootInventory>,
}

/// A mount failure is local to this library. The global scan can still
/// process independent libraries before reporting the failure.
#[derive(Debug)]
pub struct MountUnavailable {
    library: String,
    reason: String,
}

impl std::fmt::Display for MountUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Library '{}': {}", self.library, self.reason)
    }
}

impl std::error::Error for MountUnavailable {}

#[derive(Default)]
pub struct ScanChanges {
    pub hierarchy_changed: bool,
    pub inserted: usize,
    pub inserted_ids: Vec<i64>,
    pub updated_count: usize,
    pub updated_ids: Vec<i64>,
    pub removed_count: usize,
    pub removed_ids_list: Vec<i64>,
    pub new_entity_ids: HashSet<i64>,
    pub skip_enrichment_new_ids: Vec<i64>,
    pub touched_series_ids: HashSet<i64>,
    /// Logical path prefixes deterministically skipped during discovery
    /// (multi-stream/empty `BDMV/STREAM`, confirmed symlink cycles, dangling
    /// symlinks) that reconciliation must preserve untouched.
    pub excluded_prefixes: Vec<PathBuf>,
}

/// Match excluded prefixes strictly on whole path components (`Path::starts_with`),
/// so `/show/1` protects `/show/1` and `/show/1/ep.mkv` without matching `/show/10`.
pub(crate) fn path_excluded_by_prefix(path: &Path, excluded_prefixes: &[PathBuf]) -> bool {
    excluded_prefixes
        .iter()
        .any(|prefix| path.starts_with(prefix))
}

fn filter_eligible_deletions<'a>(
    batch: &'a [(i64, String)],
    moves: &[Arc<RenamePaths>],
    excluded_prefixes: &[PathBuf],
) -> Cow<'a, [(i64, String)]> {
    if moves.is_empty() && excluded_prefixes.is_empty() {
        return Cow::Borrowed(batch);
    }
    Cow::Owned(
        batch
            .iter()
            .filter(|(_, path)| {
                let item_path = Path::new(path);
                !path_excluded_by_prefix(item_path, excluded_prefixes)
                    && !moves.iter().any(|paths| paths.covers(item_path))
            })
            .cloned()
            .collect(),
    )
}

const ABSENCE_PROBE_CONCURRENCY: usize = 8;

#[derive(Debug, PartialEq, Eq)]
enum Confirmation {
    Delete,
    Preserve,
    Stop,
}

/// A successful directory EOF is insufficient evidence for a destructive write.
/// Do not follow a dangling symlink or infer sample size from the link itself.
async fn confirm_candidate(
    roots: &[PathBuf],
    options: &ScanOptions,
    protection: &SharedMountProtection,
    path: &Path,
    probe: impl Future<Output = std::io::Result<std::fs::Metadata>>,
) -> Confirmation {
    use std::io::ErrorKind;
    if !emby_core::library_options::valid_library_path(path) {
        warn!(path = %path.display(), "Cannot confirm malformed catalog path");
        return Confirmation::Stop;
    }
    let Some(root) = containing_library_root(roots, path) else {
        // No configured root claims this catalog row any more.
        return Confirmation::Delete;
    };
    if path_backed_off(protection, path) {
        return Confirmation::Stop;
    }
    if options.excludes_by_name(root, path) {
        return Confirmation::Delete;
    }
    match probe_with_backoff(protection, root, path, probe).await {
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            Confirmation::Delete
        }
        Ok(meta)
            if meta.file_type().is_file()
                && options.requires_sample_size(path)
                && meta.len() < options.sample_ignore_size =>
        {
            Confirmation::Delete
        }
        Ok(_) => {
            warn!(path = %path.display(), "Directory discovery missed an existing file, preserving catalog entry");
            Confirmation::Preserve
        }
        Err(error) => {
            if !path_backed_off(protection, root) {
                record_mount_failure(protection, root);
            }
            warn!(path = %path.display(), %error, "Cannot confirm file absence, stopping reconciliation");
            Confirmation::Stop
        }
    }
}

/// Finish a bounded wave before admitting any more probes. A degraded mount
/// blocks the entire write, just like the final all-root sentinel check.
async fn confirmed_deletions(
    batch: &[(i64, String)],
    roots: &[PathBuf],
    options: &ScanOptions,
    protection: &SharedMountProtection,
    cancel: &Option<watch::Receiver<bool>>,
) -> Option<Vec<(i64, String)>> {
    let mut confirmed = Vec::with_capacity(batch.len());
    for wave in batch.chunks(ABSENCE_PROBE_CONCURRENCY) {
        if cancel.as_ref().is_some_and(|rx| *rx.borrow()) {
            return None;
        }
        let probes: Vec<_> = wave
            .iter()
            .map(|(_, path)| {
                let path = Path::new(path);
                confirm_candidate(
                    roots,
                    options,
                    protection,
                    path,
                    probe_symlink_metadata(path),
                )
            })
            .collect();
        let results = run_ordered_bounded(probes, ABSENCE_PROBE_CONCURRENCY).await;
        for (candidate, result) in wave.iter().zip(results) {
            match result {
                Confirmation::Delete => confirmed.push(candidate.clone()),
                Confirmation::Preserve => {}
                Confirmation::Stop => return None,
            }
        }
    }
    Some(confirmed)
}

impl ScanChanges {
    /// Compare against the original missing set, including files whose absence
    /// could not be confirmed and rows subsequently claimed by a rename.
    fn record_deletions(&mut self, requested: usize, deleted: &[i64]) -> bool {
        self.removed_count += deleted.len();
        let remaining = MAX_LIBRARY_CHANGED_ITEM_IDS.saturating_sub(self.removed_ids_list.len());
        self.removed_ids_list
            .extend(deleted.iter().take(remaining).copied());
        deleted.len() == requested
    }

    pub fn has_catalog_changes(&self) -> bool {
        self.hierarchy_changed
            || self.inserted > 0
            || self.removed_count > 0
            || self.updated_count > 0
    }
}

pub trait RemovalSink: Sync {
    fn capture_deletions(&self, library_id: i64) -> bool;
    fn removed(&self, cleanup: &items::DeletedMediaCleanup) -> impl Future<Output = ()> + Send;
    fn deleted(&self, library_id: i64, items: Vec<emby_core::webhook::DeletedItemSummary>);
}
pub struct LibraryIndexer<'a> {
    pub db: &'a PgPool,
    pub managed_subtitles_dir: &'a Path,
    pub read_series_local_metadata: bool,
    pub delete_settings_ready: bool,
    pub skip_enrichment: bool,
    pub refresh_metadata: bool,

    pub lib: &'a LibraryRow,
    pub library_paths: &'a [PathBuf],
    pub opts: &'a serde_json::Value,
    pub delete_policy: &'a LibraryDeletePolicy,
    pub protection: &'a SharedMountProtection,
    pub reconcile_dirs: &'a [PathBuf],
    pub cancel_rx: &'a Option<watch::Receiver<bool>>,
    pub is_incremental_scan: bool,
}
impl LibraryIndexer<'_> {
    pub fn pending_renames(&self) -> Vec<Arc<RenamePaths>> {
        with_mount_protection(self.protection, |guard| {
            guard.all_pending_renames(self.lib.id)
        })
    }

    pub async fn check_mounts(&self) -> Result<(), MountUnavailable> {
        check_scan_mounts(
            self.library_paths,
            self.delete_policy.sentinel.as_deref(),
            self.protection,
        )
        .await
        .map_err(|reason| MountUnavailable {
            library: self.lib.name.clone(),
            reason,
        })
    }

    /// Returns false when a scan cannot confirm a complete reconciliation.
    pub async fn reconcile(
        &self,
        sink: &impl RemovalSink,
        scanned_paths: &[String],
        changes: &mut ScanChanges,
        limits: DeleteLimits,
    ) -> anyhow::Result<bool> {
        let Some(pending) = self
            .pending_deletions(scanned_paths, &changes.excluded_prefixes, limits)
            .await?
        else {
            if !self.is_incremental_scan && !self.cancel_rx.as_ref().is_some_and(|rx| *rx.borrow())
            {
                self.check_mounts().await?;
            }
            return Ok(false);
        };
        if self.is_incremental_scan && pending.candidates.is_empty() {
            return Ok(true);
        }
        self.check_mounts().await?;
        if self.cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
            return Ok(false);
        }
        if pending.candidates.is_empty() {
            return Ok(true);
        }

        let existing = count_library_physical_versions(self.db, self.lib.id).await?;
        let allow_mass_delete = self.delete_policy.allow_mass_delete;
        let mut budget = match DeleteBudgetGuard::reserve(
            self.protection,
            self.lib.id,
            existing,
            pending.candidates.len(),
            Some(limits),
            allow_mass_delete,
            &pending.roots,
        ) {
            Ok(budget) => budget,
            Err(reason) => {
                warn!(library = %self.lib.name, reason, "Blocking scan deletion");
                return Ok(false);
            }
        };
        self.remove_missing_items(
            sink,
            &pending.candidates,
            &mut budget,
            changes,
            allow_mass_delete,
        )
        .await
    }

    fn needs_empty_scan_check(
        &self,
        scanned_paths: &[String],
        excluded_prefixes: &[PathBuf],
    ) -> bool {
        !self.delete_policy.allow_mass_delete
            && !self.is_incremental_scan
            && scanned_paths.is_empty()
            && excluded_prefixes.is_empty()
            && self.pending_renames().is_empty()
    }

    // Validate the entire keyset walk before deleting the first batch.
    // None indicates that protection blocked the pass, even if no IDs were collected.
    async fn pending_deletions(
        &self,
        scanned_paths: &[String],
        excluded_prefixes: &[PathBuf],
        limits: DeleteLimits,
    ) -> anyhow::Result<Option<ReconciliationPlan>> {
        const PAGE_SIZE: i64 = 5_000;
        let lib = self.lib;
        let pool = self.db;
        let prefixes: Vec<_> = self
            .reconcile_dirs
            .iter()
            .filter_map(|dir| dir.to_str())
            .collect();
        if self.is_incremental_scan
            && (prefixes.is_empty() || prefixes.len() != self.reconcile_dirs.len())
        {
            return Ok(None);
        }
        let allow_mass_delete = self.delete_policy.allow_mass_delete;
        let blocked = |existing, missing| {
            self.deletion_blocked(existing, missing, scanned_paths.len(), limits)
        };
        let mut baseline = None;
        if self.needs_empty_scan_check(scanned_paths, excluded_prefixes) {
            let existing = count_library_physical_versions(pool, lib.id).await?;
            if blocked(existing, existing) {
                return Ok(None);
            }
            baseline = Some(existing);
        }
        let mut plan = ReconciliationPlan {
            candidates: Vec::new(),
            roots: RootInventory::from_discovery(self.library_paths, scanned_paths),
        };
        let options = discovery_options(self.opts);
        let mut cursor = None;
        loop {
            let page =
                items::list_scoped_physical_paths_after(pool, lib.id, &prefixes, cursor, PAGE_SIZE)
                    .await?;
            cursor = page.last().map(|(id, _)| *id);
            let page_len = page.len();
            self.collect_missing_page(&mut plan, page, scanned_paths, excluded_prefixes, &options);
            if self.cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                return Ok(None);
            }
            // A healthy directory event should not count an entire library.
            // Keep the early size guard and fresh reservation when rows vanish.
            if !allow_mass_delete && !plan.candidates.is_empty() {
                let existing = match baseline {
                    Some(value) => value,
                    None => *baseline.insert(count_library_physical_versions(pool, lib.id).await?),
                };
                if blocked(existing, plan.candidates.len()) {
                    return Ok(None);
                }
            }
            if (page_len as i64) < PAGE_SIZE {
                break;
            }
        }
        if self.is_incremental_scan {
            plan.roots.retain(|root| root.missing > 0);
            if !self
                .check_incremental_roots(&mut plan.roots, &options)
                .await?
            {
                return Ok(None);
            }
        }
        Ok(Some(plan))
    }

    fn deletion_blocked(
        &self,
        existing: usize,
        missing: usize,
        scanned_count: usize,
        limits: DeleteLimits,
    ) -> bool {
        let lib = self.lib;
        // An empty subdirectory says nothing about the rest of its mount.
        let discovered = if self.is_incremental_scan {
            existing.saturating_sub(missing)
        } else {
            scanned_count
        };
        let result = with_mount_protection(self.protection, |guard| {
            guard.delete_breaker.evaluate_full_scan_reconcile(
                lib.id,
                existing,
                discovered,
                missing,
                limits.min_items,
                limits.max_ratio_percent,
                self.delete_policy.allow_mass_delete,
                Instant::now(),
            )
        });
        if let Err(reason) = result {
            error!(
                library = %lib.name,
                library_id = lib.id,
                existing,
                discovered,
                missing,
                reason,
                "Mass-deletion protection tripped, aborting reconciliation with zero deletions"
            );
            return true;
        }
        false
    }

    fn collect_missing_page(
        &self,
        plan: &mut ReconciliationPlan,
        page: Vec<(i64, String)>,
        scanned_paths: &[String],
        excluded_prefixes: &[PathBuf],
        options: &ScanOptions,
    ) {
        let moves = self.pending_renames();
        for (id, path) in page {
            let item_path = Path::new(&path);
            let missing = scanned_paths.binary_search(&path).is_err()
                && !path_excluded_by_prefix(item_path, excluded_prefixes)
                && !moves.iter().any(|paths| paths.covers(item_path))
                && (!self.is_incremental_scan
                    || options.covers_media_path(
                        scan_root_for_path(self.library_paths, item_path),
                        item_path,
                    ));
            RootInventory::observe_indexed(&mut plan.roots, item_path, missing);
            if !missing {
                continue;
            }
            if plan.candidates.len() < MAX_RECONCILE_REMOVED_PATH_LOGS {
                debug!("Queued deleted file for removal: {path}");
            } else if plan.candidates.len() == MAX_RECONCILE_REMOVED_PATH_LOGS {
                debug!("Additional removed paths omitted from debug logging during this scan");
            }
            plan.candidates.push((id, path));
        }
    }

    async fn check_incremental_roots(
        &self,
        roots: &mut [RootInventory],
        options: &ScanOptions,
    ) -> anyhow::Result<bool> {
        for root in roots {
            let Some(prefix) = root.root.to_str() else {
                return Ok(false);
            };
            if root.discovered == 0
                && !self.delete_policy.allow_mass_delete
                && !probe_with_backoff(
                    self.protection,
                    &root.root,
                    &root.root,
                    root_contains_media(&root.root, options),
                )
                .await
                .is_ok_and(|found| found)
            {
                warn!(library = %self.lib.name, prefix, "Cannot confirm media on mount after empty directory scan");
                return Ok(false);
            }
            root.existing =
                items::count_library_paths_under_prefix(self.db, self.lib.id, prefix).await?;
            root.discovered = root.existing.saturating_sub(root.missing);
        }
        Ok(true)
    }

    // A move can register during the keyset walk or the health and webhook
    // reads. Recheck both pending renames and excluded prefixes at the write
    // boundary without copying unaffected batches.
    fn eligible_deletions<'a>(
        &self,
        batch: &'a [(i64, String)],
        excluded_prefixes: &[PathBuf],
    ) -> Cow<'a, [(i64, String)]> {
        let moves = self.pending_renames();
        filter_eligible_deletions(batch, &moves, excluded_prefixes)
    }

    async fn remove_missing_items(
        &self,
        sink: &impl RemovalSink,
        pending: &[(i64, String)],
        budget: &mut DeleteBudgetGuard,
        changes: &mut ScanChanges,
        allow_mass_delete: bool,
    ) -> anyhow::Result<bool> {
        let lib = self.lib;
        let options = discovery_options(self.opts);
        let mut complete = true;
        for batch in pending.chunks(SCAN_RECONCILE_DELETE_BATCH_SIZE) {
            let mut deleted_summaries: Vec<emby_core::webhook::DeletedItemSummary> =
                if sink.capture_deletions(lib.id) {
                    let ids: Vec<_> = batch.iter().map(|(id, _)| *id).collect();
                    match items::deletion_summaries(self.db, &ids).await {
                        Ok(summaries) => summaries,
                        Err(error) => {
                            warn!(
                                library_id = %lib.id, %error,
                                "Failed to load item snapshots for library.deleted webhook"
                            );
                            Vec::new()
                        }
                    }
                } else {
                    Vec::new()
                };
            let candidates = self.eligible_deletions(batch, &changes.excluded_prefixes);
            let Some(confirmed) = confirmed_deletions(
                &candidates,
                self.library_paths,
                &options,
                self.protection,
                self.cancel_rx,
            )
            .await
            else {
                return Ok(false);
            };
            // Recheck immediately before each write, including after webhook reads and file probes.
            self.check_mounts().await?;
            if self.cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                return Ok(false);
            }
            if !allow_mass_delete
                && with_mount_protection(self.protection, |guard| {
                    guard.delete_breaker.is_tripped(lib.id, Instant::now())
                })
            {
                warn!(
                    library_id = lib.id,
                    "Stopping reconciliation during delete cooldown"
                );
                return Ok(false);
            }
            let eligible = self.eligible_deletions(&confirmed, &changes.excluded_prefixes);
            let cleanup = items::delete_many_matching_paths(self.db, self.lib, &eligible).await?;
            budget.commit(batch.len(), &cleanup, self.library_paths);
            if !changes.record_deletions(batch.len(), &cleanup.version_ids) {
                complete = false;
                deleted_summaries.retain(|item| cleanup.version_ids.contains(&item.id));
            }
            sink.removed(&cleanup).await;
            if !deleted_summaries.is_empty() {
                sink.deleted(lib.id, deleted_summaries);
            }
        }
        info!(
            "Library {}: removed {} deleted items",
            lib.name, changes.removed_count
        );
        Ok(complete)
    }
}
pub async fn remove_orphaned_tv_hierarchy(
    db: &PgPool,
    sink: &impl RemovalSink,
    library_id: i64,
    candidate_seasons: Option<&[i64]>,
    candidate_series: Option<&[i64]>,
) -> anyhow::Result<Vec<i64>> {
    // Delete empty seasons first so they no longer keep an otherwise empty
    // series alive. Each pass atomically locks and re-verifies `NOT EXISTS`
    // inside PostgreSQL so a concurrent insert cannot be orphaned.
    let mut removed_ids = Vec::new();

    for (kind, candidates) in [("Season", candidate_seasons), ("Series", candidate_series)] {
        let cleanup =
            items::delete_orphaned_synthetic_tv_containers(db, library_id, kind, candidates)
                .await?;
        if !cleanup.version_ids.is_empty() {
            removed_ids.extend(cleanup.version_ids.iter().copied());
            sink.removed(&cleanup).await;
        }
    }

    Ok(removed_ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unlisted_files_require_absence_or_an_explicit_exclusion() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let roots = [temp.path().to_owned()];
        let protection = SharedMountProtection::default();
        let existing = temp.path().join("Film.mkv");
        let ignored = temp.path().join("Film.MP4");
        let missing = temp.path().join("gone.mkv");
        let sample = temp.path().join("Film.sample.mkv");
        for path in [&existing, &ignored, &sample] {
            tokio::fs::write(path, b"media").await?;
        }
        let batch: Vec<_> = [existing, ignored, missing, sample]
            .into_iter()
            .enumerate()
            .map(|(i, p)| (i as i64, p.to_string_lossy().into_owned()))
            .collect();
        let mut options = discovery_options(&serde_json::json!({
            "IgnoreFileExtensions": [" .mp4 "], "SampleIgnoreSize": 5
        }));
        let mut changes = ScanChanges::default();
        let mut catalog = batch.clone();
        let confirmed = confirmed_deletions(&batch, &roots, &options, &protection, &None)
            .await
            .ok_or_else(|| anyhow::anyhow!("unexpected mount backoff"))?;
        catalog.retain(|entry| !confirmed.contains(entry));
        let deleted: Vec<_> = confirmed.iter().map(|(id, _)| *id).collect();
        assert!(!changes.record_deletions(batch.len(), &deleted));
        assert_eq!(changes.removed_ids_list, [1, 2]);
        assert_eq!(catalog, [batch[0].clone(), batch[3].clone()]);
        options.sample_ignore_size = 6;
        let confirmed = confirmed_deletions(&batch[1..], &roots, &options, &protection, &None)
            .await
            .ok_or_else(|| anyhow::anyhow!("unexpected mount backoff"))?;
        let deleted: Vec<_> = confirmed.iter().map(|(id, _)| *id).collect();
        assert!(changes.record_deletions(3, &deleted));
        assert_eq!(deleted, [1, 2, 3]);
        Ok(())
    }

    #[tokio::test]
    async fn policy_and_cancellation_do_not_require_physical_absence() {
        let protection = SharedMountProtection::default();
        let roots = [PathBuf::from("/media")];
        let options = ScanOptions {
            ignore_hidden: true,
            ..Default::default()
        };
        for path in ["/media/.hidden/file.mkv", "/detached/file.mkv"] {
            let probe = std::future::ready(Err(std::io::ErrorKind::PermissionDenied.into()));
            assert_eq!(
                confirm_candidate(&roots, &options, &protection, Path::new(path), probe).await,
                Confirmation::Delete
            );
        }
        let probe = std::future::ready(Err(std::io::ErrorKind::NotADirectory.into()));
        assert_eq!(
            confirm_candidate(
                &roots,
                &options,
                &protection,
                Path::new("/media/a/b.mkv"),
                probe
            )
            .await,
            Confirmation::Delete
        );
        let (_tx, rx) = watch::channel(true);
        let candidates = [(1, "/media/file.mkv".to_owned())];
        assert!(
            confirmed_deletions(&candidates, &roots, &options, &protection, &Some(rx))
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn uncertain_absence_stops_writes_and_suppresses_further_probes() {
        use std::io::ErrorKind;
        let roots = [PathBuf::from("/media")];
        let options = ScanOptions::default();
        let path = Path::new("/media/film.mkv");
        for kind in [
            ErrorKind::TimedOut,
            ErrorKind::ConnectionReset,
            ErrorKind::PermissionDenied,
        ] {
            let protection = SharedMountProtection::default();
            let failed = std::future::ready(Err(kind.into()));
            assert_eq!(
                confirm_candidate(&roots, &options, &protection, path, failed).await,
                Confirmation::Stop
            );
            assert!(path_backed_off(&protection, path));
            let unreachable_probe = std::future::ready(Err(ErrorKind::NotFound.into()));
            assert_eq!(
                confirm_candidate(&roots, &options, &protection, path, unreachable_probe).await,
                Confirmation::Stop
            );
        }
    }

    #[test]
    fn excluded_prefixes_match_whole_path_components_and_filter_final_deletions() {
        let excluded = vec![
            PathBuf::from("/show/1"),
            PathBuf::from("/lib/Movie/BDMV/STREAM"),
            PathBuf::from("/lib/dangling.mkv"),
        ];
        assert!(path_excluded_by_prefix(Path::new("/show/1"), &excluded));
        assert!(path_excluded_by_prefix(
            Path::new("/show/1/ep01.mkv"),
            &excluded
        ));
        assert!(
            !path_excluded_by_prefix(Path::new("/show/10/ep01.mkv"), &excluded),
            "/show/1 must never match sibling component /show/10"
        );
        assert!(path_excluded_by_prefix(
            Path::new("/lib/Movie/BDMV/STREAM/00001.m2ts"),
            &excluded
        ));
        assert!(!path_excluded_by_prefix(
            Path::new("/lib/Movie/BDMV/STREAM2/00001.m2ts"),
            &excluded
        ));
        assert!(path_excluded_by_prefix(
            Path::new("/lib/dangling.mkv"),
            &excluded
        ));

        let batch = vec![
            (1, "/show/1/ep01.mkv".into()),
            (2, "/show/10/ep01.mkv".into()),
            (3, "/lib/Movie/BDMV/STREAM/00001.m2ts".into()),
            (4, "/lib/dangling.mkv".into()),
            (5, "/lib/real_deleted.mkv".into()),
        ];
        let eligible = filter_eligible_deletions(&batch, &[], &excluded);
        assert_eq!(
            eligible.as_ref(),
            &[
                (2, "/show/10/ep01.mkv".into()),
                (5, "/lib/real_deleted.mkv".into()),
            ]
        );
    }
}
