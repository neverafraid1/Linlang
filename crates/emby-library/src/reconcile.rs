//! Recheck mount health, rename ownership and deletion budgets at each write.
use crate::mount::*;
use crate::targets::discovery_options;
use emby_db::{PgPool, models::LibraryRow, repo::items};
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
}

impl ScanChanges {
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
            guard
                .pending_renames
                .get(&self.lib.id)
                .cloned()
                .unwrap_or_default()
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
        let Some(pending) = self.pending_deletions(scanned_paths, limits).await? else {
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

    // Validate the entire keyset walk before deleting the first batch.
    // None indicates that protection blocked the pass, even if no IDs were collected.
    async fn pending_deletions(
        &self,
        scanned_paths: &[String],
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
        let blocked = |existing: usize, missing: usize| {
            // An empty subdirectory says nothing about the rest of its mount.
            let discovered = if self.is_incremental_scan {
                existing.saturating_sub(missing)
            } else {
                scanned_paths.len()
            };
            let result = with_mount_protection(self.protection, |guard| {
                guard.delete_breaker.evaluate_full_scan_reconcile(
                    lib.id,
                    existing,
                    discovered,
                    missing,
                    limits.min_items,
                    limits.max_ratio_percent,
                    allow_mass_delete,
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
        };
        let mut baseline = None;
        if !allow_mass_delete
            && !self.is_incremental_scan
            && scanned_paths.is_empty()
            && self.pending_renames().is_empty()
        {
            let existing = count_library_physical_versions(pool, lib.id).await?;
            if blocked(existing, existing) {
                return Ok(None);
            }
            baseline = Some(existing);
        }
        let mut roots = RootInventory::from_discovery(self.library_paths, scanned_paths);
        let options = discovery_options(self.opts);
        let mut candidates = Vec::new();
        let mut cursor = None;
        loop {
            let page =
                items::list_scoped_physical_paths_after(pool, lib.id, &prefixes, cursor, PAGE_SIZE)
                    .await?;
            cursor = page.last().map(|(id, _)| *id);
            let page_len = page.len();
            let moves = self.pending_renames();
            for (id, path) in page {
                let missing = scanned_paths.binary_search(&path).is_err()
                    && !moves.iter().any(|paths| paths.covers(Path::new(&path)))
                    && (!self.is_incremental_scan
                        || options.covers_media_path(
                            scan_root_for_path(self.library_paths, Path::new(&path)),
                            Path::new(&path),
                        ));
                RootInventory::observe_indexed(&mut roots, Path::new(&path), missing);
                if !missing {
                    continue;
                }
                if candidates.len() < MAX_RECONCILE_REMOVED_PATH_LOGS {
                    debug!("Queued deleted file for removal: {path}");
                } else if candidates.len() == MAX_RECONCILE_REMOVED_PATH_LOGS {
                    debug!("Additional removed paths omitted from debug logging during this scan");
                }
                candidates.push((id, path));
            }
            if self.cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                return Ok(None);
            }
            // A healthy directory event should not count an entire library.
            // Keep the early size guard and fresh reservation when rows vanish.
            if !allow_mass_delete && !candidates.is_empty() {
                let existing = match baseline {
                    Some(value) => value,
                    None => *baseline.insert(count_library_physical_versions(pool, lib.id).await?),
                };
                if blocked(existing, candidates.len()) {
                    return Ok(None);
                }
            }
            if (page_len as i64) < PAGE_SIZE {
                break;
            }
        }
        if self.is_incremental_scan {
            roots.retain(|root| root.missing > 0);
            for root in &mut roots {
                let Some(prefix) = root.root.to_str() else {
                    return Ok(None);
                };
                if root.discovered == 0
                    && !allow_mass_delete
                    && !probe_with_backoff(
                        self.protection,
                        &root.root,
                        &root.root,
                        root_contains_media(&root.root, &options),
                    )
                    .await
                    .is_ok_and(|found| found)
                {
                    warn!(library = %lib.name, prefix, "Cannot confirm media on mount after empty directory scan");
                    return Ok(None);
                }
                root.existing =
                    items::count_library_paths_under_prefix(pool, lib.id, prefix).await?;
                root.discovered = root.existing.saturating_sub(root.missing);
            }
        }
        Ok(Some(ReconciliationPlan { candidates, roots }))
    }

    // A move can register during the keyset walk or the health and webhook
    // reads. Recheck at the write boundary without copying unaffected batches.
    fn eligible_deletions<'a>(&self, batch: &'a [(i64, String)]) -> Cow<'a, [(i64, String)]> {
        let moves = self.pending_renames();
        if moves.is_empty() {
            return Cow::Borrowed(batch);
        }
        Cow::Owned(
            batch
                .iter()
                .filter(|(_, path)| !moves.iter().any(|paths| paths.covers(Path::new(path))))
                .cloned()
                .collect(),
        )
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
            // Recheck immediately before each write, including after webhook reads.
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
            let eligible = self.eligible_deletions(batch);
            let cleanup = items::delete_many_matching_paths(self.db, self.lib, &eligible).await?;
            budget.commit(batch.len(), &cleanup, self.library_paths);
            changes.removed_count += cleanup.version_ids.len();
            let remaining =
                MAX_LIBRARY_CHANGED_ITEM_IDS.saturating_sub(changes.removed_ids_list.len());
            changes
                .removed_ids_list
                .extend(cleanup.version_ids.iter().take(remaining).copied());
            if cleanup.version_ids.len() != batch.len() {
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
        Ok(changes.removed_count == pending.len())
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
