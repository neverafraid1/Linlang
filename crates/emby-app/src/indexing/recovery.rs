//! A recursive walk triggered by a single file is only a discovery hint.
//! Deletion requires an explicit, fully enumerated non-root directory.
use super::IndexingService;
use super::dispatcher::InterruptedScans;
use super::scan::{IncrementalScan, scan_is_cancelled, scan_single_library};
use super::scan_queue::{
    MAX_TRACKED_CHANGED_SIDECARS, PendingScanQueue, extend_changed_sidecars_bounded,
    is_trackable_changed_sidecar, queue_incremental_scan_request, queue_scan_request,
};
use emby_db::repo::libraries;
use emby_db::repo::settings;
use emby_library::mount::{
    SharedMountProtection, configured_library_root_paths, probe_metadata, probe_with_backoff,
    scan_root_for_path, with_mount_protection,
};
use emby_scanner::scanner::ScanTarget;
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{error, warn};

// A full scan alone cannot replace an existing image or refresh an edited
// NFO. Retain only the bounded sidecar hints, never replay destructive events.
const INTERRUPTED: &str = "indexing.interrupted_libraries";
type RecoveryPlan = BTreeMap<i64, HashSet<PathBuf>>;

fn recovery_plan(raw: Option<&str>) -> anyhow::Result<RecoveryPlan> {
    let Some(raw) = raw else {
        return Ok(RecoveryPlan::new());
    };
    let plan: RecoveryPlan = serde_json::from_str(raw)?;
    for (id, paths) in &plan {
        anyhow::ensure!(
            *id > 0
                && paths.len() <= MAX_TRACKED_CHANGED_SIDECARS
                && paths.iter().all(|path| is_trackable_changed_sidecar(path)
                    && !path.as_os_str().as_encoded_bytes().contains(&0)),
            "Invalid interrupted scan for library {id}"
        );
    }
    Ok(plan)
}

pub(super) async fn restore_interrupted(
    db: &emby_db::PgPool,
    pending: &tokio::sync::Mutex<PendingScanQueue>,
) {
    let plan = settings::get(db, INTERRUPTED)
        .await
        .map_err(anyhow::Error::from)
        .and_then(|raw| recovery_plan(raw.as_deref()));
    match plan {
        Ok(plan) => {
            for (id, paths) in plan {
                queue_scan_request(pending, Some(id), None).await;
                for path in paths {
                    queue_incremental_scan_request(pending, id, path).await;
                }
            }
        }
        Err(error) => error!(%error, "Cannot restore interrupted scans"),
    }
}

/// Leave one discovery checkpoint for the whole library, independent of
/// batch count. Two libraries can start their first scan concurrently.
pub(super) async fn checkpoint_batches(
    db: &emby_db::PgPool,
    id: i64,
    sidecars: &HashSet<PathBuf>,
) -> anyhow::Result<bool> {
    let initial = serde_json::to_string(&BTreeMap::from([(id, sidecars)]))?;
    if settings::insert_if_absent(db, INTERRUPTED, &initial).await? {
        return Ok(true);
    }
    settings::update_locked(db, INTERRUPTED, |raw| {
        let mut plan = recovery_plan(raw)?;
        let created = !plan.contains_key(&id);
        if plan.get(&id).is_some_and(|paths| sidecars.is_subset(paths)) {
            return Ok((None, false));
        }
        extend_changed_sidecars_bounded(plan.entry(id).or_default(), sidecars.iter().cloned());
        Ok((Some(serde_json::to_string(&plan)?), created))
    })
    .await
}

pub(super) async fn record_interrupted(
    db: &emby_db::PgPool,
    mut interrupted: InterruptedScans,
) -> anyhow::Result<()> {
    if interrupted.is_empty() {
        return Ok(());
    }
    let physical = libraries::physical_ids(db).await?;
    let global = interrupted.remove(&None);
    settings::update_locked(db, INTERRUPTED, |raw| {
        let mut previous = recovery_plan(raw)?;
        let mut plan = RecoveryPlan::new();
        for id in physical {
            if global.is_none()
                && !previous.contains_key(&id)
                && !interrupted.contains_key(&Some(id))
            {
                continue;
            }
            let mut paths = previous.remove(&id).unwrap_or_default();
            if let Some(local) = interrupted.remove(&Some(id)) {
                extend_changed_sidecars_bounded(&mut paths, local);
            }
            if let Some(global) = &global {
                extend_changed_sidecars_bounded(&mut paths, global.iter().cloned());
            }
            plan.insert(id, paths);
        }
        Ok((Some(serde_json::to_string(&plan)?), ()))
    })
    .await
}

pub(super) async fn acknowledge_scan(
    state: &IndexingService,
    id: i64,
    original_sidecars: &HashSet<PathBuf>,
) -> anyhow::Result<()> {
    let shutdown = state.jobs.subscribe_job_shutdown();
    settings::update_locked(&state.db, INTERRUPTED, |raw| {
        let mut plan = recovery_plan(raw)?;
        let update = if !*shutdown.borrow()
            && plan
                .get(&id)
                .is_some_and(|paths| paths.is_subset(original_sidecars))
        {
            plan.remove(&id);
            Some(serde_json::to_string(&plan)?)
        } else {
            None
        };
        Ok((update, ()))
    })
    .await
}

pub(super) const MAX_RECOVERY_DIRS: usize = 16;
const MAX_COOLDOWNS: usize = 1024;
const COOLDOWN: Duration = Duration::from_secs(30);

fn is_subdirectory(roots: &[PathBuf], dir: &Path) -> bool {
    dir.is_absolute()
        && dir.to_str().is_some()
        && !dir
            .components()
            .any(|c| c == std::path::Component::ParentDir)
        && roots.iter().any(|root| dir.starts_with(root))
        && !roots.iter().any(|root| root.starts_with(dir))
}

pub(super) fn eligible_dirs(
    roots: &[PathBuf],
    originals: &HashSet<PathBuf>,
    targets: &[ScanTarget],
) -> Vec<PathBuf> {
    targets
        .iter()
        .filter(|target| {
            target.is_recursive()
                && originals.contains(target.path())
                && is_subdirectory(roots, target.path())
        })
        .map(|target| target.path().to_owned())
        .collect()
}

pub(super) fn missing_parent<'a>(
    path: &'a str,
    remote: bool,
    strm: bool,
    error: Option<&emby_media::MediaError>,
) -> Option<&'a Path> {
    if remote || strm || emby_scanner::formats::is_strm_file(Path::new(path)) {
        return None;
    }
    match error {
        Some(emby_media::MediaError::NotFound(input)) if input == path => Path::new(path).parent(),
        _ => None,
    }
}

fn reserve(
    protection: &SharedMountProtection,
    library_id: i64,
    parent: &Path,
    now: Instant,
) -> bool {
    with_mount_protection(protection, |guard| {
        let recent = &mut guard.probe_recoveries;
        recent.retain(|_, at| now.saturating_duration_since(*at) < COOLDOWN);
        let key = (library_id, parent.to_owned());
        if recent.len() >= MAX_COOLDOWNS || recent.contains_key(&key) {
            return false;
        }
        recent.insert(key, now);
        true
    })
}

// Called once by the outer dispatcher after enrichment has released all scan
// and provider locks. The second pass cannot schedule another recovery.
pub(super) async fn rescan_missing(
    state: &IndexingService,
    library_id: i64,
    missing: HashSet<PathBuf>,
    protection: &SharedMountProtection,
    cancel_rx: &Option<watch::Receiver<bool>>,
) -> anyhow::Result<()> {
    let Some(lib) = libraries::get_by_id(&state.db, library_id).await? else {
        return Ok(());
    };
    if lib.is_virtual() || state.indexing.is_library_import_active(library_id) {
        return Ok(());
    }
    let roots = configured_library_root_paths(&lib.paths);
    let cloud = state.indexing.cloud.clone();
    let mut paths = HashSet::new();
    for parent in missing.into_iter().take(MAX_RECOVERY_DIRS) {
        if scan_is_cancelled(cancel_rx) {
            return Ok(());
        }
        if !is_subdirectory(&roots, &parent)
            || !reserve(protection, library_id, &parent, Instant::now())
        {
            continue;
        }
        let root = scan_root_for_path(&roots, &parent);
        match probe_with_backoff(protection, root, &parent, probe_metadata(&parent)).await {
            Ok(meta) if meta.is_dir() => {}
            _ => continue,
        }
        if let Some(client) = &cloud
            && let Some(path) = parent.to_str()
            && let Some(result) = client.refresh_mounted_folder(path).await
            && !result.refreshed
        {
            warn!(library_id, path, error = ?result.error, "Skipping recovery after failed CloudDrive refresh");
            continue;
        }
        paths.insert(parent);
    }
    if !paths.is_empty()
        && !scan_is_cancelled(cancel_rx)
        && !state.indexing.is_library_import_active(library_id)
    {
        let rt = state.runtime_config.read().await.clone();
        scan_single_library(
            state,
            library_id,
            false,
            Some(IncrementalScan {
                paths: &paths,
                collapsed: false,
            }),
            &HashSet::new(),
            false,
            false,
            cancel_rx,
            protection,
            &rt,
        )
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use emby_library::mount::MountProtectionState;
    use std::sync::Arc;

    #[test]
    fn interrupted_libraries_require_valid_ids_and_sidecars() {
        let plan = recovery_plan(Some(r#"{"2":["/a/movie.nfo","/a/poster.jpg"]}"#)).unwrap();
        assert_eq!(plan[&2].len(), 2);
        assert!(recovery_plan(None).unwrap().is_empty());
        for raw in [
            "null",
            "[]",
            r#"{"0":[]}"#,
            r#"{"-1":[]}"#,
            r#"{"1":["film.mkv"]}"#,
            r#"{"1":[true]}"#,
        ] {
            assert!(recovery_plan(Some(raw)).is_err());
        }
    }

    #[test]
    fn only_explicit_subdirectories_can_authorize_deletions() {
        let roots = [PathBuf::from("/lib"), PathBuf::from("/lib/nested/mount")];
        let originals: HashSet<_> = [
            "/lib",
            "/lib/a/video.mkv",
            "/lib/a2",
            "/lib/nested",
            "/lib/nested/mount",
            "/lib/b/../c",
            "/outside",
            "/lib/shallow",
        ]
        .into_iter()
        .map(PathBuf::from)
        .collect();
        let mut targets: Vec<_> = originals
            .iter()
            .filter(|p| *p != Path::new("/lib/shallow"))
            .cloned()
            .map(ScanTarget::RecursiveDir)
            .collect();
        targets.push(ScanTarget::RecursiveDir("/lib/a".into()));
        targets.push(ScanTarget::ShallowDir("/lib/shallow".into()));
        targets.retain(|target| target.path().extension().is_none());
        assert_eq!(
            eligible_dirs(&roots, &originals, &targets),
            [PathBuf::from("/lib/a2")]
        );
    }

    #[test]
    fn probe_recovery_requires_a_matching_local_non_strm_not_found() {
        use emby_media::MediaError;
        let path = "/lib/a/movie.mkv";
        let error = MediaError::NotFound(path.to_owned());
        assert_eq!(
            missing_parent(path, false, false, Some(&error)),
            Some(Path::new("/lib/a"))
        );
        assert_eq!(missing_parent(path, true, false, Some(&error)), None);
        assert_eq!(missing_parent(path, false, true, Some(&error)), None);
        assert_eq!(
            missing_parent("/lib/b/movie.mkv", false, false, Some(&error)),
            None
        );
        let other = MediaError::MediaProbeError {
            path: path.into(),
            reason: "No such file or directory".into(),
        };
        assert_eq!(missing_parent(path, false, false, Some(&other)), None);
        let strm = "/lib/a/movie.STRM";
        assert_eq!(
            missing_parent(strm, false, false, Some(&MediaError::NotFound(strm.into()))),
            None
        );
    }

    #[test]
    fn cooldown_is_per_library_and_parent_and_does_not_slide_on_rejection() {
        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let now = Instant::now();
        let dir = Path::new("/lib/a");
        assert!(reserve(&protection, 1, dir, now));
        assert!(!reserve(&protection, 1, dir, now + Duration::from_secs(29)));
        assert!(reserve(&protection, 2, dir, now));
        assert!(reserve(&protection, 1, Path::new("/lib/b"), now));
        assert!(reserve(&protection, 1, dir, now + COOLDOWN));
    }
}
