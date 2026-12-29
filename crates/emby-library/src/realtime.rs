//! Library-scoped reservation and path migration for watcher events.
use crate::{
    mount::*,
    targets::{discovery_options, is_sidecar_file},
};
use emby_core::library_options::effective_library_options;
use emby_db::{PgPool, models::LibraryRow, repo::items};
use emby_scanner::scanner::ScanOptions;
use std::{
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};
use tracing::{debug, info, warn};
pub struct RealtimeDeleteProtection<'a> {
    mount_protection: &'a SharedMountProtection,
    library_id: i64,
    root: PathBuf,
    pub roots: Vec<PathBuf>,
    scan_options: ScanOptions,
    allow_mass_delete: bool,
}

impl<'a> RealtimeDeleteProtection<'a> {
    pub async fn for_path(
        mount_protection: &'a SharedMountProtection,
        library: &LibraryRow,
        path: &Path,
    ) -> Option<Self> {
        let roots = configured_library_root_paths(&library.paths);
        let Some(root) = containing_library_root(&roots, path) else {
            warn!(
                library = %library.name,
                path = %path.display(),
                "Blocking realtime deletion outside configured library roots"
            );
            return None;
        };
        let LibraryDeletePolicy {
            allow_mass_delete,
            sentinel,
        } = LibraryDeletePolicy::parse(&library.options, &library.paths)
            .inspect_err(|error| warn!(%error, library_id=library.id, "Blocking realtime deletion"))
            .ok()?;
        let blocked = with_mount_protection(mount_protection, |guard| {
            let now = Instant::now();
            if guard.probe_backoff.is_backed_off(root, now) {
                Some("mount probe backoff")
            } else if !allow_mass_delete && guard.delete_breaker.is_tripped(library.id, now) {
                Some("delete circuit breaker cooldown")
            } else {
                None
            }
        });
        if let Some(reason) = blocked {
            warn!(
                library = %library.name,
                path = %path.display(),
                reason,
                "Blocking realtime deletion"
            );
            return None;
        }

        if let Err(reason) = check_scan_mounts(&roots, sentinel.as_deref(), mount_protection).await
        {
            warn!(
                library = %library.name,
                path = %path.display(),
                reason,
                "Blocking realtime deletion because library mount health check failed"
            );
            return None;
        }
        let options = effective_library_options(&library.options, &library.r#type);
        Some(Self {
            mount_protection,
            library_id: library.id,
            root: root.to_path_buf(),
            roots,
            scan_options: discovery_options(&options),
            allow_mass_delete,
        })
    }

    // Only NotFound confirms a deletion. A stale handle or a replacement file
    // must leave the indexed item intact.
    pub async fn path_is_missing(&self, path: &Path) -> bool {
        match probe_symlink_metadata(path).await {
            Err(error) if error.kind() == ErrorKind::NotFound => true,
            Err(error) => {
                if error.kind() == ErrorKind::TimedOut {
                    record_mount_failure(self.mount_protection, &self.root);
                }
                warn!(path = %path.display(), %error, "Cannot confirm realtime deletion");
                false
            }
            Ok(_) => {
                debug!(path = %path.display(), "Skipping deletion of a path still on disk");
                false
            }
        }
    }

    async fn has_media(&self, root: &Path) -> Option<bool> {
        root_contains_media(root, &self.scan_options)
            .await
            .inspect_err(|error| {
                record_mount_failure(self.mount_protection, root);
                warn!(root = %root.display(), %error, "Cannot confirm media under library root");
            })
            .ok()
    }

    async fn root_inventory(
        &self,
        db: &PgPool,
        path: &Path,
        requested: usize,
        library_count: usize,
    ) -> emby_db::DbResult<Option<Vec<RootInventory>>> {
        if self.allow_mass_delete {
            return Ok(Some(Vec::new()));
        }
        let mut inventory = Vec::new();
        for root in &self.roots {
            let affected = path.starts_with(root);
            let Some(populated) = self.has_media(root).await else {
                return Ok(None);
            };
            if !affected && populated {
                continue;
            }
            let existing = if self.roots.len() == 1 {
                library_count
            } else {
                items::count_library_paths_under_prefix(
                    db,
                    self.library_id,
                    &root.to_string_lossy(),
                )
                .await?
            };
            if existing > 0 && !populated {
                warn!(root = %root.display(), existing, "Blocking deletion under an empty mount");
                return Ok(None);
            }
            if affected {
                inventory.push(RootInventory {
                    root: root.clone(),
                    existing,
                    discovered: existing.saturating_sub(requested),
                    missing: requested,
                });
            }
        }
        Ok(Some(inventory))
    }

    pub async fn reserve(
        &self,
        db: &PgPool,
        path: &Path,
        requested: usize,
        limits: impl Future<Output = Option<DeleteLimits>>,
    ) -> emby_db::DbResult<Option<DeleteBudgetGuard>> {
        let existing = count_library_physical_versions(db, self.library_id).await?;
        let Some(roots) = self.root_inventory(db, path, requested, existing).await? else {
            return Ok(None);
        };
        let limits = limits.await;
        match DeleteBudgetGuard::reserve(
            self.mount_protection,
            self.library_id,
            existing,
            requested,
            limits,
            self.allow_mass_delete,
            &roots,
        ) {
            Ok(budget) => Ok(Some(budget)),
            Err(reason) => {
                warn!(
                    library_id = self.library_id,
                    existing, requested, reason, "Blocking realtime deletion"
                );
                Ok(None)
            }
        }
    }

    pub async fn approve_file(
        &self,
        db: &PgPool,
        path: &Path,
        directory_budget: Option<&mut DeleteBudgetGuard>,
        limits: impl Future<Output = Option<DeleteLimits>>,
    ) -> emby_db::DbResult<Option<DeleteBudgetGuard>> {
        if !self.path_is_missing(path).await {
            return Ok(None);
        }
        let Some(batch) = directory_budget else {
            return self.reserve(db, path, 1, limits).await;
        };
        if !self.allow_mass_delete && self.has_media(&self.root).await != Some(true) {
            return Ok(None);
        }
        Ok(batch.take_one(self.library_id))
    }
}

/// Publish both endpoints before waiting on a scan. The scan holds the
/// library mutex, so these paths stay protected until it releases the lock.
pub struct PendingRename<'a> {
    protection: &'a SharedMountProtection,
    library_id: i64,
    paths: Arc<RenamePaths>,
}

impl<'a> PendingRename<'a> {
    pub fn register(
        protection: &'a SharedMountProtection,
        library_id: i64,
        from: &Path,
        to: &Path,
    ) -> Self {
        let paths = Arc::new(RenamePaths {
            from: from.to_owned(),
            to: to.to_owned(),
        });
        with_mount_protection(protection, |guard| {
            guard
                .pending_renames
                .entry(library_id)
                .or_default()
                .push(Arc::clone(&paths));
        });
        Self {
            protection,
            library_id,
            paths,
        }
    }
}

impl Drop for PendingRename<'_> {
    fn drop(&mut self) {
        with_mount_protection(self.protection, |guard| {
            let Some(moves) = guard.pending_renames.get_mut(&self.library_id) else {
                return;
            };
            moves.retain(|paths| !Arc::ptr_eq(paths, &self.paths));
            if moves.is_empty() {
                guard.pending_renames.remove(&self.library_id);
            }
        });
    }
}

pub enum RenameAction {
    RescanBoth,
    Migrated(Vec<i64>),
    Skip,
    DeleteSource,
    DeleteAndRescan,
    RescanDestination,
}

pub async fn migrate(
    db: &PgPool,
    library_id: i64,
    from: &Path,
    to: &Path,
    directory: bool,
) -> RenameAction {
    let from_str = from.to_string_lossy();
    let to_str = to.to_string_lossy();

    let migration_result = if directory {
        emby_db::repo::items::migrate_renamed_directory_paths(db, library_id, &from_str, &to_str)
            .await
    } else if emby_scanner::formats::is_media_file(to) {
        emby_db::repo::items::migrate_renamed_file_path(db, library_id, &from_str, &to_str).await
    } else if emby_scanner::formats::is_media_file(from) {
        return if is_sidecar_file(to) {
            RenameAction::DeleteAndRescan
        } else {
            RenameAction::DeleteSource
        };
    } else {
        return RenameAction::RescanBoth;
    };
    match migration_result {
        Ok(outcome) if outcome.conflicted => {
            warn!(
                library_id, from = %from_str, to = %to_str,
                "Rename conflicted with existing path, falling back to protected delete and scan"
            );
            RenameAction::DeleteAndRescan
        }
        Ok(outcome) => {
            if outcome.migrated_count > 0 {
                info!(
                    library_id, from = %from_str, to = %to_str, migrated = outcome.migrated_count,
                    "Migrated renamed media path(s) in-place, preserving user watch data"
                );
                return RenameAction::Migrated(outcome.affected_ids);
            }
            RenameAction::RescanDestination
        }
        Err(error) => {
            warn!(
                library_id, from = %from_str, to = %to_str, %error,
                "Failed to migrate renamed media path(s), preserving catalog until next scan"
            );
            RenameAction::Skip
        }
    }
}
