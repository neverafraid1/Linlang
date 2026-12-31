//! Library-scoped reservation and path migration for watcher events.
use crate::{
    mount::*,
    targets::{discovery_options, is_sidecar_file},
};
use emby_core::{
    library_options::{effective_library_options, physical_library_roots, valid_library_path},
    path_protection::PathProtectionHandle,
};
use emby_db::{PgPool, models::LibraryRow, repo::items};
use emby_scanner::scanner::ScanOptions;
use std::{
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};
use tracing::{debug, info, warn};
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenameScope {
    SameLibrary,
    MoveOut,
    MoveIn,
    Outside,
}

/// Call under the mutation gate with the freshly loaded library, before probing
/// either endpoint. A malformed path must never be interpreted as a move out.
pub fn classify_rename(
    library: &LibraryRow,
    from: &Path,
    to: &Path,
) -> anyhow::Result<RenameScope> {
    if library.kind != "physical" || library.r#type.trim().eq_ignore_ascii_case("boxsets") {
        return Ok(RenameScope::Outside);
    }
    anyhow::ensure!(
        valid_library_path(from) && valid_library_path(to),
        "Invalid rename endpoint"
    );
    let roots = physical_library_roots(&library.paths).map_err(anyhow::Error::msg)?;
    let inside = |path: &Path| roots.iter().any(|root| path.starts_with(root));
    Ok(match (inside(from), inside(to)) {
        (true, true) => RenameScope::SameLibrary,
        (true, false) => RenameScope::MoveOut,
        (false, true) => RenameScope::MoveIn,
        (false, false) => RenameScope::Outside,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathMissingOutcome {
    Present,
    Missing,
    Unconfirmed {
        root: Option<PathBuf>,
        timed_out: bool,
    },
}

pub struct RealtimeDeleteProtection<'a> {
    mount_protection: &'a SharedMountProtection,
    library_id: i64,
    root: PathBuf,
    pub roots: Vec<PathBuf>,
    sentinel: Option<String>,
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
        let Some(root) = containing_library_root(&roots, path).map(Path::to_path_buf) else {
            warn!(
                library = %library.name,
                path = %path.display(),
                "Blocking realtime deletion outside configured library roots"
            );
            return None;
        };
        Self::for_resolved_root(mount_protection, library, roots, root, path).await
    }

    /// Initialize realtime delete protection once for a batch of paths within
    /// `library`, running a single mount health and sentinel check for all
    /// configured library roots.
    pub async fn for_library_paths(
        mount_protection: &'a SharedMountProtection,
        library: &LibraryRow,
        paths: &[&Path],
    ) -> Option<Self> {
        let roots = configured_library_root_paths(&library.paths);
        let Some((sample_path, primary_root)) = paths.iter().find_map(|path| {
            containing_library_root(&roots, path).map(|root| (*path, root.to_path_buf()))
        }) else {
            warn!(
                library = %library.name,
                "Blocking realtime deletion batch outside configured library roots"
            );
            return None;
        };
        Self::for_resolved_root(mount_protection, library, roots, primary_root, sample_path).await
    }

    async fn for_resolved_root(
        mount_protection: &'a SharedMountProtection,
        library: &LibraryRow,
        roots: Vec<PathBuf>,
        root: PathBuf,
        sample_path: &Path,
    ) -> Option<Self> {
        let LibraryDeletePolicy {
            allow_mass_delete,
            sentinel,
        } = LibraryDeletePolicy::parse(&library.options, &library.paths)
            .inspect_err(|error| warn!(%error, library_id=library.id, "Blocking realtime deletion"))
            .ok()?;
        let blocked = with_mount_protection(mount_protection, |guard| {
            let now = Instant::now();
            if roots
                .iter()
                .any(|candidate| guard.probe_backoff.is_backed_off(candidate, now))
            {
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
                path = %sample_path.display(),
                reason,
                "Blocking realtime deletion"
            );
            return None;
        }

        if let Err(reason) = check_scan_mounts(&roots, sentinel.as_deref(), mount_protection).await
        {
            warn!(
                library = %library.name,
                path = %sample_path.display(),
                reason,
                "Blocking realtime deletion because library mount health check failed"
            );
            return None;
        }
        let options = effective_library_options(&library.options, &library.r#type);
        Some(Self {
            mount_protection,
            library_id: library.id,
            root,
            roots,
            sentinel,
            scan_options: discovery_options(&options),
            allow_mass_delete,
        })
    }

    /// Re-evaluate before reserving a budget and immediately before deleting.
    /// Ordinary deletes use None and an empty slice. Only the fallback for the
    /// current rename may exclude its own registrations.
    pub fn rename_blocks_deletion(
        &self,
        path: &Path,
        own: Option<&PendingRename<'_>>,
        handles: &[PathProtectionHandle],
    ) -> bool {
        with_mount_protection(self.mount_protection, |guard| {
            guard.rename_blocks_deletion(self.library_id, path, own, handles)
        })
    }

    pub fn contains_path(&self, path: &Path) -> bool {
        containing_library_root(&self.roots, path).is_some()
    }

    pub fn root_for_path(&self, path: &Path) -> Option<&Path> {
        containing_library_root(&self.roots, path)
    }

    pub fn is_root_backed_off(&self, root: &Path) -> bool {
        with_mount_protection(self.mount_protection, |guard| {
            guard.probe_backoff.is_backed_off(root, Instant::now())
        })
    }

    /// Re-verify mount health, sentinel presence, delete circuit breaker state,
    /// and a witness root media probe once per deletion chunk instead of once
    /// per individual file.
    pub async fn check_chunk_health(&self) -> bool {
        self.check_chunk_health_for_paths(&[]).await
    }

    /// Re-verify mount health, sentinel presence, delete circuit breaker state,
    /// and witness root media probes once for all roots touched by `paths`.
    pub async fn check_chunk_health_for_paths(&self, paths: &[&Path]) -> bool {
        let mut affected_roots: Vec<&Path> = Vec::new();
        for path in paths {
            if let Some(root) = containing_library_root(&self.roots, path)
                && !affected_roots.contains(&root)
            {
                affected_roots.push(root);
            }
        }
        if affected_roots.is_empty() {
            affected_roots.push(self.root.as_path());
        }
        let blocked = with_mount_protection(self.mount_protection, |guard| {
            let now = Instant::now();
            if affected_roots
                .iter()
                .any(|root| guard.probe_backoff.is_backed_off(root, now))
            {
                Some("mount probe backoff")
            } else if !self.allow_mass_delete
                && guard.delete_breaker.is_tripped(self.library_id, now)
            {
                Some("delete circuit breaker cooldown")
            } else {
                None
            }
        });
        if let Some(reason) = blocked {
            warn!(
                library_id = self.library_id,
                reason, "Stopping batched realtime deletion chunk"
            );
            return false;
        }
        if let Err(reason) =
            check_scan_mounts(&self.roots, self.sentinel.as_deref(), self.mount_protection).await
        {
            warn!(
                library_id = self.library_id,
                reason, "Stopping batched realtime deletion because mount health check failed"
            );
            return false;
        }
        if !self.allow_mass_delete {
            for root in affected_roots {
                if self.has_media(root).await != Some(true) {
                    warn!(
                        library_id = self.library_id,
                        root = %root.display(),
                        "Stopping batched realtime deletion under unconfirmed mount"
                    );
                    return false;
                }
            }
        }
        true
    }

    // Only NotFound confirms a deletion. A stale handle or a replacement file
    // must leave the indexed item intact.
    pub async fn probe_path_missing(&self, path: &Path) -> PathMissingOutcome {
        self.probe_path_missing_with(path, probe_symlink_metadata(path))
            .await
    }

    pub async fn probe_path_missing_with<T>(
        &self,
        path: &Path,
        probe: impl Future<Output = std::io::Result<T>>,
    ) -> PathMissingOutcome {
        let Some(root_path) = self.root_for_path(path) else {
            return PathMissingOutcome::Unconfirmed {
                root: None,
                timed_out: false,
            };
        };
        if self.is_root_backed_off(root_path) {
            return PathMissingOutcome::Unconfirmed {
                root: Some(root_path.to_owned()),
                timed_out: false,
            };
        }
        match probe.await {
            Err(error) if error.kind() == ErrorKind::NotFound => PathMissingOutcome::Missing,
            Err(error) => {
                let timed_out = error.kind() == ErrorKind::TimedOut;
                if timed_out {
                    record_mount_failure(self.mount_protection, root_path);
                }
                warn!(path = %path.display(), %error, "Cannot confirm realtime deletion");
                PathMissingOutcome::Unconfirmed {
                    root: Some(root_path.to_owned()),
                    timed_out,
                }
            }
            Ok(_) => {
                debug!(path = %path.display(), "Skipping deletion of a path still on disk");
                PathMissingOutcome::Present
            }
        }
    }

    // Only NotFound confirms a deletion. A stale handle or a replacement file
    // must leave the indexed item intact.
    pub async fn path_is_missing(&self, path: &Path) -> bool {
        matches!(
            self.probe_path_missing(path).await,
            PathMissingOutcome::Missing
        )
    }

    async fn has_media(&self, root: &Path) -> Option<bool> {
        if self.is_root_backed_off(root) {
            return None;
        }
        root_contains_media(root, &self.scan_options)
            .await
            .inspect_err(|error| {
                record_mount_failure(self.mount_protection, root);
                warn!(root = %root.display(), %error, "Cannot confirm media under library root");
            })
            .ok()
    }

    async fn root_inventory_for_counts(
        &self,
        db: &PgPool,
        counts_by_root: impl Fn(&Path) -> usize,
        library_count: usize,
    ) -> emby_db::DbResult<Option<Vec<RootInventory>>> {
        if self.allow_mass_delete {
            return Ok(Some(Vec::new()));
        }
        let mut inventory = Vec::new();
        for root in &self.roots {
            let requested = counts_by_root(root);
            let affected = requested > 0;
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
        let Some(roots) = self
            .root_inventory_for_counts(
                db,
                |root| if path.starts_with(root) { requested } else { 0 },
                existing,
            )
            .await?
        else {
            return Ok(None);
        };
        self.reserve_with_roots(existing, requested, &roots, limits)
            .await
    }

    /// Reserve a single delete budget covering a batch of file paths belonging
    /// to this library, computing per-root loss inventory across all roots.
    pub async fn reserve_batch(
        &self,
        db: &PgPool,
        paths: &[&Path],
        limits: impl Future<Output = Option<DeleteLimits>>,
    ) -> emby_db::DbResult<Option<DeleteBudgetGuard>> {
        if paths.is_empty() {
            return Ok(None);
        }
        let existing = count_library_physical_versions(db, self.library_id).await?;
        let Some(roots) = self
            .root_inventory_for_counts(
                db,
                |root| paths.iter().filter(|path| path.starts_with(root)).count(),
                existing,
            )
            .await?
        else {
            return Ok(None);
        };
        self.reserve_with_roots(existing, paths.len(), &roots, limits)
            .await
    }

    async fn reserve_with_roots(
        &self,
        existing: usize,
        requested: usize,
        roots: &[RootInventory],
        limits: impl Future<Output = Option<DeleteLimits>>,
    ) -> emby_db::DbResult<Option<DeleteBudgetGuard>> {
        let limits = limits.await;
        match DeleteBudgetGuard::reserve(
            self.mount_protection,
            self.library_id,
            existing,
            requested,
            limits,
            self.allow_mass_delete,
            roots,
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
        let root = self.root_for_path(path).unwrap_or(&self.root);
        if !self.allow_mass_delete && self.has_media(root).await != Some(true) {
            return Ok(None);
        }
        Ok(batch.take_one(self.library_id))
    }
}

impl MountProtectionState {
    /// Check a file or an enclosing subtree. Exclude by guard identity only,
    /// so a second move covering an identical endpoint still wins.
    pub fn rename_blocks_deletion(
        &self,
        library_id: i64,
        path: &Path,
        own: Option<&PendingRename<'_>>,
        handles: &[PathProtectionHandle],
    ) -> bool {
        // An owner's fallback may retire its own source subtree only. An
        // enclosing directory or the destination still requires protection.
        let own = own
            .filter(|owner| owner.library_id == library_id && path.starts_with(&owner.paths.from));
        let handles = if own.is_some() { handles } else { &[] };
        if self.pending_renames.get(&library_id).is_some_and(|moves| {
            moves.iter().any(|pair| {
                own.is_none_or(|owner| !Arc::ptr_eq(&owner.paths, pair))
                    && (pair.covers(path)
                        || pair.from.starts_with(path)
                        || pair.to.starts_with(path))
            })
        }) {
            return true;
        }
        let registry = &self.path_protection;
        registry
            .protected_paths_for_library(library_id)
            .iter()
            .flatten()
            .any(|endpoint| {
                (endpoint.starts_with(path) || path.starts_with(endpoint))
                    && (handles.is_empty()
                        || registry.has_other_protection_excluding(
                            Some(library_id),
                            endpoint,
                            handles,
                        ))
            })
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

#[derive(Debug, PartialEq, Eq)]
pub enum RenameAction {
    RescanBoth,
    Migrated(Vec<i64>),
    Skip,
    Conflict,
    DeleteSource,
    DeleteAndRescan,
    RescanDestination,
}

fn is_cross_type_strm_rename(from: &Path, to: &Path) -> bool {
    emby_scanner::formats::is_media_file(from)
        && emby_scanner::formats::is_media_file(to)
        && emby_scanner::formats::is_strm_file(from) != emby_scanner::formats::is_strm_file(to)
}

pub async fn migrate(
    db: &PgPool,
    library_id: i64,
    from: &Path,
    to: &Path,
    directory: bool,
) -> RenameAction {
    let (Some(from_str), Some(to_str)) = (from.to_str(), to.to_str()) else {
        warn!(library_id, "Skipping rename with a non-UTF-8 endpoint");
        return RenameAction::Skip;
    };
    let cross_type_strm_switch = !directory && is_cross_type_strm_rename(from, to);

    let migration_result = if directory {
        emby_db::repo::items::migrate_renamed_directory_paths_in_roots(
            db, library_id, from_str, to_str,
        )
        .await
    } else if emby_scanner::formats::is_media_file(to) {
        emby_db::repo::items::migrate_renamed_file_path_in_roots(db, library_id, from_str, to_str)
            .await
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
                "Rename conflicted with current roots or catalog state, preserving the source row"
            );
            RenameAction::Conflict
        }
        Ok(outcome) => {
            if outcome.migrated_count > 0 {
                if cross_type_strm_switch {
                    info!(
                        library_id, from = %from_str, to = %to_str, migrated = outcome.migrated_count,
                        "Migrated cross-type STRM/local rename in-place and reset technical media info"
                    );
                } else {
                    info!(
                        library_id, from = %from_str, to = %to_str, migrated = outcome.migrated_count,
                        "Migrated renamed media path(s) in-place, preserving user watch data"
                    );
                }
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn test_library(id: i64, roots: &[PathBuf], options: serde_json::Value) -> LibraryRow {
        LibraryRow {
            kind: "physical".into(),
            external_list_id: None,
            id,
            name: "Movies".into(),
            r#type: "movies".into(),
            paths: json!(roots),
            options,
            created_at: chrono::Utc::now(),
            last_scan_at: None,
        }
    }

    #[tokio::test]
    async fn chunk_health_verifies_sentinel_witness_media_and_backoff_once_per_chunk() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("Movies");
        tokio::fs::create_dir_all(&root).await.unwrap();
        let sentinel = root.join(".mounted");
        let witness = root.join("witness.mkv");
        let deleted = root.join("deleted.mkv");
        tokio::fs::write(&sentinel, b"ok").await.unwrap();
        tokio::fs::write(&witness, b"video").await.unwrap();

        let library = test_library(
            1,
            std::slice::from_ref(&root),
            json!({ "LinlangMountSentinelFile": ".mounted" }),
        );
        let protection_state = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let guard = RealtimeDeleteProtection::for_library_paths(
            &protection_state,
            &library,
            &[deleted.as_path()],
        )
        .await
        .expect("healthy root with sentinel must initialize protection");

        assert!(guard.contains_path(&deleted));
        assert!(!guard.contains_path(Path::new("/other/deleted.mkv")));
        let outside = root.join("../deleted.mkv");
        assert!(!guard.contains_path(&outside));
        assert!(matches!(
            guard
                .probe_path_missing_with(&outside, async {
                    Err::<(), _>(std::io::Error::from(ErrorKind::NotFound))
                })
                .await,
            PathMissingOutcome::Unconfirmed {
                root: None,
                timed_out: false
            }
        ));
        assert!(guard.check_chunk_health().await);

        // Removing the witness media blocks chunk health when allow_mass_delete is false.
        tokio::fs::remove_file(&witness).await.unwrap();
        assert!(!guard.check_chunk_health().await);

        // Restoring witness media re-enables chunk health; removing sentinel blocks it.
        tokio::fs::write(&witness, b"video").await.unwrap();
        assert!(guard.check_chunk_health().await);
        tokio::fs::remove_file(&sentinel).await.unwrap();
        assert!(!guard.check_chunk_health().await);
    }

    #[test]
    fn rename_scope_uses_current_roots_and_whole_components() -> anyhow::Result<()> {
        let a = Path::new("/media/A/Film.mkv");
        let b = Path::new("/media/B/Film.mkv");
        let mut library = test_library(1, &["/media/A".into(), "/media/B".into()], json!({}));
        assert_eq!(classify_rename(&library, a, b)?, RenameScope::SameLibrary);
        library.paths = json!(["/media/A"]);
        assert_eq!(classify_rename(&library, a, b)?, RenameScope::MoveOut);
        assert_eq!(classify_rename(&library, b, a)?, RenameScope::MoveIn);
        assert_eq!(
            classify_rename(&library, b, Path::new("/media/AB/file"))?,
            RenameScope::Outside
        );
        assert!(classify_rename(&library, a, Path::new("/media/A/../B/file")).is_err());
        library.paths = json!(["/media/A", null]);
        assert!(classify_rename(&library, a, b).is_err());
        Ok(())
    }

    #[test]
    fn enclosing_deletes_respect_peer_and_unresolved_rename_ownership() {
        let state = SharedMountProtection::default();
        let registry = with_mount_protection(&state, |guard| guard.path_protection());
        let dir = Path::new("/media/staging");
        let a = dir.join("Film.mkv");
        let b = Path::new("/media/movies/Film.mkv");
        let own = PendingRename::register(&state, 1, &a, b);
        let handle =
            PathProtectionHandle::from(registry.protect_pair(Some(1), a.clone(), b.to_owned()));
        let blocked = |path: &Path, fallback: bool| {
            with_mount_protection(&state, |guard| {
                if fallback {
                    guard.rename_blocks_deletion(1, path, Some(&own), std::slice::from_ref(&handle))
                } else {
                    guard.rename_blocks_deletion(1, path, None, &[])
                }
            })
        };
        assert!(blocked(dir, false));
        assert!(blocked(&a, false));
        assert!(!blocked(Path::new("/media/stage"), false));
        assert!(blocked(dir, true));
        assert!(blocked(b, true));
        assert!(!blocked(&a, true));
        let peer = registry.protect_path(None, a.clone());
        assert!(blocked(dir, true));
        assert!(blocked(&a, true));
        drop(peer);
        assert!(!blocked(&a, true));
        let _other = PendingRename::register(&state, 1, &a, b);
        assert!(blocked(&a, true));
    }

    #[test]
    fn cross_type_strm_rename_classifier_identifies_only_strm_local_switches() {
        assert!(is_cross_type_strm_rename(
            Path::new("/lib/Movie.strm"),
            Path::new("/lib/Movie.mkv")
        ));
        assert!(is_cross_type_strm_rename(
            Path::new("/lib/Movie.mkv"),
            Path::new("/lib/Movie.STRM")
        ));
        assert!(!is_cross_type_strm_rename(
            Path::new("/lib/Movie.mkv"),
            Path::new("/lib/Movie.mp4")
        ));
        assert!(!is_cross_type_strm_rename(
            Path::new("/lib/Movie.strm"),
            Path::new("/lib/Movie2.strm")
        ));
        assert!(!is_cross_type_strm_rename(
            Path::new("/lib/Movie.tmp"),
            Path::new("/lib/Movie.strm")
        ));
    }

    #[tokio::test]
    async fn multi_root_probe_timeout_attributes_backoff_only_to_failing_root() {
        let temp = tempfile::tempdir().unwrap();
        let root_a = temp.path().join("RootA");
        let root_b = temp.path().join("RootB");
        tokio::fs::create_dir_all(&root_a).await.unwrap();
        tokio::fs::create_dir_all(&root_b).await.unwrap();

        let path_a = root_a.join("movie_a.mkv");
        let path_b1 = root_b.join("movie_b1.mkv");
        let path_b2 = root_b.join("movie_b2.mkv");

        let library = test_library(2, &[root_a.clone(), root_b.clone()], json!({}));
        let protection_state = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        // Primary root is resolved from the first candidate (RootA).
        let guard = RealtimeDeleteProtection::for_library_paths(
            &protection_state,
            &library,
            &[path_a.as_path(), path_b1.as_path()],
        )
        .await
        .expect("healthy multi-root library must initialize protection");

        // Timeout on RootB MUST attribute backoff ONLY to RootB, NEVER to RootA.
        let timeout_outcome = guard
            .probe_path_missing_with(&path_b1, async {
                Err::<(), _>(std::io::Error::new(ErrorKind::TimedOut, "fuse stall"))
            })
            .await;
        assert_eq!(
            timeout_outcome,
            PathMissingOutcome::Unconfirmed {
                root: Some(root_b.clone()),
                timed_out: true,
            }
        );
        assert!(guard.is_root_backed_off(&root_b));
        assert!(!guard.is_root_backed_off(&root_a));

        // Subsequent probe on RootB short-circuits without executing the probe future.
        let mut probed_b2 = false;
        let skipped_outcome = guard
            .probe_path_missing_with(&path_b2, async {
                probed_b2 = true;
                Err::<(), _>(std::io::Error::new(ErrorKind::NotFound, "missing"))
            })
            .await;
        assert!(!probed_b2, "backed-off root must skip probing");
        assert_eq!(
            skipped_outcome,
            PathMissingOutcome::Unconfirmed {
                root: Some(root_b),
                timed_out: false,
            }
        );

        // RootA remains unaffected and can still confirm Missing / Present.
        assert_eq!(
            guard
                .probe_path_missing_with(&path_a, async {
                    Err::<(), _>(std::io::Error::new(ErrorKind::NotFound, "missing"))
                })
                .await,
            PathMissingOutcome::Missing
        );
        assert_eq!(
            guard
                .probe_path_missing_with(&path_a, async { Ok::<_, std::io::Error>(()) })
                .await,
            PathMissingOutcome::Present
        );
    }
}
