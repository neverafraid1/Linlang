//! Bridges CloudDrive2 `PushMessage` file-system changes into Linlang's
//! `fs_event_tx` scanner pipeline without triggering accidental cloud full scans.

use std::collections::{HashSet, VecDeque};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::runtime::IndexingState;
struct CloudEvents {
    db: emby_db::PgPool,
    indexing: IndexingState,
    shutdown: watch::Receiver<bool>,
}
use emby_clouddrive::{CloudDriveService, CloudFsChange, CloudFsChangeKind};
use emby_core::state::{FsEvent, FsEventKind};
use emby_db::models::LibraryRow;
use emby_scanner::formats::is_media_file;
use tokio::sync::{mpsc, watch};
use tracing::{debug, warn};

use emby_core::concurrency::wait_for_shutdown;
use emby_library::mount::configured_library_root_paths;

pub const DIRECTORY_DELETE_DIRECT_LIMIT: usize = 200;
const PREFETCH_SWEEP_INTERVAL: Duration = Duration::from_secs(300);
const BRIDGE_RETRY_INTERVAL: Duration = Duration::from_secs(5);
const MAX_BRIDGE_RETRY_EVENTS: usize = 128;
const MAX_BRIDGE_RETRY_ATTEMPTS: u8 = 3;

struct RetryChange {
    change: CloudFsChange,
    attempts: u8,
    retry_at: Instant,
}

pub(crate) fn should_ingest_created_file(path: &Path) -> bool {
    is_media_file(path)
        || emby_scanner::formats::is_nfo_file(path)
        || emby_scanner::formats::is_subtitle_file(path)
        || emby_scanner::formats::is_image_file(path)
}

pub(crate) fn matching_libraries<'a>(
    libraries: &'a [LibraryRow],
    server_path: &Path,
) -> Vec<&'a LibraryRow> {
    let mut matched: Vec<&LibraryRow> = libraries
        .iter()
        .filter(|library| !library.is_virtual())
        .filter(|library| {
            configured_library_root_paths(&library.paths)
                .iter()
                .any(|root| server_path.starts_with(root))
        })
        .collect();
    matched.sort_by_key(|lib| lib.id);
    matched.dedup_by_key(|lib| lib.id);
    matched
}

#[cfg(test)]
pub(crate) fn matching_library_ids(libraries: &[LibraryRow], server_path: &Path) -> Vec<i64> {
    matching_libraries(libraries, server_path)
        .into_iter()
        .map(|lib| lib.id)
        .collect()
}

// Preserve the original event path through debounce. Only the scanner
// knows whether parent-directory discovery authorizes reconciliation.
fn delete_event(library_id: i64, path: &Path, is_directory: bool) -> Option<FsEvent> {
    (is_directory || should_ingest_created_file(path)).then(|| FsEvent {
        library_id: Some(library_id),
        path: path.to_path_buf(),
        kind: FsEventKind::Deleted,
    })
}

fn create_event(
    library: &LibraryRow,
    path: &Path,
    is_directory: bool,
    is_rename_destination: bool,
) -> Option<FsEvent> {
    // An empty directory creation is followed by individual file events.
    // Moving a populated directory can emit only the directory event.
    let scan = if is_directory {
        is_rename_destination
    } else {
        should_ingest_created_file(path)
    };
    scan.then(|| FsEvent {
        library_id: Some(library.id),
        path: path.to_path_buf(),
        kind: FsEventKind::Created,
    })
}

/// Plan the `FsEvent`s emitted for a CloudDrive2 `Rename` change across libraries.
/// Same-library renames preserve atomic `FsEventKind::Renamed { from }` semantics
/// so version IDs, watch progress, favorites, playlists, and collections are
/// retained in-place; cross-library or outside-to-inside moves split cleanly.
pub(crate) fn plan_rename_events(
    libraries: &[LibraryRow],
    old_path: &Path,
    new_path: &Path,
    is_directory: bool,
) -> Vec<FsEvent> {
    let old_libs = matching_libraries(libraries, old_path);
    let new_libs = matching_libraries(libraries, new_path);
    let old_ids: HashSet<i64> = old_libs.iter().map(|lib| lib.id).collect();
    let new_ids: HashSet<i64> = new_libs.iter().map(|lib| lib.id).collect();

    let mut events = Vec::new();

    // Split media <-> non-media moves even within one library so the old
    // media row is removed or the new media file is discovered.
    let split = !is_directory && is_media_file(old_path) != is_media_file(new_path);
    for lib in &new_libs {
        if !old_ids.contains(&lib.id) {
            continue;
        }
        if split {
            events.extend(delete_event(lib.id, old_path, false));
            events.extend(create_event(lib, new_path, false, true));
        } else if is_directory
            || should_ingest_created_file(old_path)
            || should_ingest_created_file(new_path)
        {
            events.push(FsEvent {
                library_id: Some(lib.id),
                path: new_path.to_path_buf(),
                kind: FsEventKind::Renamed {
                    from: old_path.to_path_buf(),
                },
            });
        }
    }

    // Process departures before arrivals for moves across library boundaries.
    for lib in &old_libs {
        if !new_ids.contains(&lib.id) {
            events.extend(delete_event(lib.id, old_path, is_directory));
        }
    }
    for lib in &new_libs {
        if !old_ids.contains(&lib.id) {
            events.extend(create_event(lib, new_path, is_directory, true));
        }
    }

    events
}

pub fn start_clouddrive_bridge(
    db: emby_db::PgPool,
    indexing: IndexingState,
    service: Arc<CloudDriveService>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let (change_tx, mut change_rx) = mpsc::channel::<CloudFsChange>(512);
    let monitor_handle = service.start_monitor(change_tx, shutdown_rx.clone());
    let bridge = CloudEvents {
        db,
        indexing,
        shutdown: shutdown_rx.clone(),
    };

    tokio::spawn(async move {
        let mut retry_interval = tokio::time::interval(BRIDGE_RETRY_INTERVAL);
        retry_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        retry_interval.tick().await;

        let mut retries: VecDeque<RetryChange> = VecDeque::new();

        loop {
            tokio::select! {
                            _ = wait_for_shutdown(&mut shutdown_rx) => break,
                            _ = retry_interval.tick(), if !retries.is_empty() => {
                                drain_due_retries(&bridge, &mut retries).await;
                            }
                            maybe_change = change_rx.recv() => {
                                match maybe_change {
                                    Some(change) => {
                                        if let Err(error) = dispatch_cloud_change(&bridge, &change).await {
                                            if !error.is_retryable_db_error(){warn!(%error,"Cannot dispatch CloudDrive change");continue;}
            warn!(%error, "Failed dispatching CloudDrive2 change; queuing bounded retry");
                                            enqueue_retry(&mut retries, change, 1);
                                        }
                                    }
                                    None => break,
                                }
                            }
                        }
        }
        drop(change_rx);
        if let Err(error) = monitor_handle.await {
            warn!(%error,"CloudDrive monitor failed");
        }
    })
}

/// A single outstanding RPC sweep never competes with change intake.
pub async fn prefetch_worker(service: Arc<CloudDriveService>, shutdown: watch::Receiver<bool>) {
    let first = tokio::time::Instant::now() + PREFETCH_SWEEP_INTERVAL;
    sweep_loop(shutdown, first, || service.sweep_stale_prefetch_sessions()).await;
}

async fn sweep_loop<F: Future<Output = ()>>(
    mut shutdown: watch::Receiver<bool>,
    first: tokio::time::Instant,
    mut sweep: impl FnMut() -> F,
) {
    let mut interval = tokio::time::interval_at(first, PREFETCH_SWEEP_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {biased;_=wait_for_shutdown(&mut shutdown)=>return,_=interval.tick()=>{}}
        tokio::select! {biased;_=wait_for_shutdown(&mut shutdown)=>return,
        result=tokio::time::timeout(Duration::from_secs(60),sweep())=>{
        if result.is_err(){warn!("CloudDrive prefetch sweep exceeded deadline");}
        }}
    }
}

fn enqueue_retry(retries: &mut VecDeque<RetryChange>, change: CloudFsChange, attempts: u8) {
    if attempts > MAX_BRIDGE_RETRY_ATTEMPTS {
        warn!("Dropping CloudDrive2 change after {MAX_BRIDGE_RETRY_ATTEMPTS} failed DB retries");
        return;
    }
    if retries.len() >= MAX_BRIDGE_RETRY_EVENTS {
        retries.pop_front();
    }
    let delay = BRIDGE_RETRY_INTERVAL.saturating_mul(u32::from(attempts));
    retries.push_back(RetryChange {
        change,
        attempts,
        retry_at: Instant::now() + delay,
    });
}

async fn drain_due_retries(bridge: &CloudEvents, retries: &mut VecDeque<RetryChange>) {
    let now = Instant::now();
    let mut deferred = VecDeque::new();
    while let Some(item) = retries.pop_front() {
        if item.retry_at > now {
            deferred.push_back(item);
            continue;
        }
        if let Err(error) = dispatch_cloud_change(bridge, &item.change).await {
            warn!(
                attempt = item.attempts,
                %error,
                "Retrying CloudDrive2 change dispatch failed"
            );
            if error.is_retryable_db_error() {
                enqueue_retry(&mut deferred, item.change, item.attempts.saturating_add(1));
            }
        }
    }
    *retries = deferred;
}

async fn dispatch_cloud_change(
    bridge: &CloudEvents,
    change: &CloudFsChange,
) -> Result<(), emby_db::DbError> {
    let libraries: Vec<LibraryRow> = emby_db::repo::libraries::get_all(&bridge.db)
        .await?
        .into_iter()
        .filter(|library| !library.is_virtual())
        .collect();

    match change.kind {
        CloudFsChangeKind::Create => {
            for raw_path in &change.server_paths {
                handle_create(
                    bridge,
                    &libraries,
                    Path::new(raw_path),
                    change.is_directory,
                    false,
                )
                .await;
            }
        }
        CloudFsChangeKind::Delete => {
            for raw_path in &change.server_paths {
                handle_delete(bridge, &libraries, Path::new(raw_path), change.is_directory).await;
            }
        }
        CloudFsChangeKind::Rename => {
            // Use explicit per-mount `(old_server, new_server)` pairs so mounts
            // covering both endpoints preserve atomic `FsEventKind::Renamed`,
            // while mounts covering only one endpoint cleanly delete or create
            // without ever cross-pairing unrelated mounts.
            let mut paired_old: HashSet<&str> = HashSet::new();
            let mut paired_new: HashSet<&str> = HashSet::new();
            for (raw_old, raw_new) in &change.rename_pairs {
                paired_old.insert(raw_old.as_str());
                paired_new.insert(raw_new.as_str());
                let old_path = Path::new(raw_old);
                let new_path = Path::new(raw_new);
                for lib in matching_libraries(&libraries, new_path) {
                    bridge
                        .indexing
                        .unmark_recently_deleted_path(lib.id, new_path);
                }
                let events =
                    plan_rename_events(&libraries, old_path, new_path, change.is_directory);
                for event in events {
                    if matches!(event.kind, FsEventKind::Deleted)
                        && let Some(library_id) = event.library_id
                        && !change.is_directory
                        && bridge
                            .indexing
                            .was_recently_deleted_by_app(library_id, &event.path)
                    {
                        continue;
                    }
                    send_fs_event(bridge, event).await;
                }
            }
            for raw_path in &change.server_paths {
                if !paired_old.contains(raw_path.as_str()) {
                    handle_delete(bridge, &libraries, Path::new(raw_path), change.is_directory)
                        .await;
                }
            }
            for raw_path in &change.new_server_paths {
                if !paired_new.contains(raw_path.as_str()) {
                    handle_create(
                        bridge,
                        &libraries,
                        Path::new(raw_path),
                        change.is_directory,
                        true,
                    )
                    .await;
                }
            }
        }
    }
    Ok(())
}

async fn handle_create(
    bridge: &CloudEvents,
    libraries: &[LibraryRow],
    path: &Path,
    is_directory: bool,
    is_rename_destination: bool,
) {
    for lib in matching_libraries(libraries, path) {
        // Recreating a path clears any prior app-delete echo suppression for this library.
        bridge.indexing.unmark_recently_deleted_path(lib.id, path);
        if let Some(event) = create_event(lib, path, is_directory, is_rename_destination) {
            send_fs_event(bridge, event).await;
        }
    }
}

async fn handle_delete(
    bridge: &CloudEvents,
    libraries: &[LibraryRow],
    path: &Path,
    is_directory: bool,
) {
    for lib in matching_libraries(libraries, path) {
        if let Some(event) = delete_event(lib.id, path, is_directory)
            && (is_directory || !bridge.indexing.was_recently_deleted_by_app(lib.id, path))
        {
            send_fs_event(bridge, event).await;
        }
    }
}

async fn send_fs_event(bridge: &CloudEvents, event: FsEvent) {
    let mut shutdown = bridge.shutdown.clone();
    let sent = tokio::select! {biased; _=wait_for_shutdown(&mut shutdown)=>return, sent=bridge.indexing.fs_event_tx.send(event)=>sent};
    if let Err(error) = sent {
        debug!(%error, "Cannot forward CloudDrive2 change to library scanner");
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use serde_json::json;
    use std::path::PathBuf;

    use super::*;

    #[tokio::test]
    async fn blocked_prefetch_allows_exact_file_events_and_cancels_independently() {
        let (stop, shutdown) = watch::channel(false);
        let entered = Arc::new(tokio::sync::Notify::new());
        let signal = entered.clone();
        let worker = tokio::spawn(async move {
            sweep_loop(shutdown, tokio::time::Instant::now(), || {
                signal.notify_one();
                std::future::pending::<()>()
            })
            .await;
        });
        entered.notified().await;
        let mut state = crate::runtime::tests::test_state();
        let (tx, mut rx) = mpsc::channel(1);
        state.indexing.fs_event_tx = tx;
        let (_events_stop, events_shutdown) = watch::channel(false);
        let bridge = CloudEvents {
            db: state.db,
            indexing: state.indexing,
            shutdown: events_shutdown,
        };
        let library = test_library(1, json!(["/movies"]), false);
        for path in ["/movies/m.nfo", "/movies/m-poster.jpg", "/movies/m.mkv"] {
            handle_create(
                &bridge,
                std::slice::from_ref(&library),
                Path::new(path),
                false,
                false,
            )
            .await;
            let event = rx.try_recv().expect("forwarded while sweep is blocked");
            assert_eq!(event.path, Path::new(path));
            assert_eq!(event.library_id, Some(1));
        }
        stop.send_replace(true);
        worker.await.expect("sweep stopped");
    }

    fn test_library(id: i64, paths: serde_json::Value, realtime: bool) -> LibraryRow {
        LibraryRow {
            kind: "physical".into(),
            external_list_id: None,
            id,
            name: "cloud".into(),
            r#type: "movies".into(),
            paths,
            options: json!({ "EnableRealtimeMonitor": realtime }),
            created_at: Utc::now(),
            last_scan_at: None,
        }
    }

    #[test]
    fn matching_library_ids_ignores_realtime_monitor_flag_and_enforces_boundaries() {
        let movies = 10;
        let tv = 11;
        let libs = vec![
            test_library(movies, json!(["/media/115/Movies"]), false),
            test_library(tv, json!(["/media/115/TV"]), false),
        ];

        assert_eq!(
            matching_library_ids(
                &libs,
                Path::new("/media/115/Movies/Inception/Inception.mkv")
            ),
            vec![movies]
        );
        assert!(matching_library_ids(&libs, Path::new("/media/115/Movies2/a.mkv")).is_empty());
    }

    #[test]
    fn file_create_and_delete_classification_never_triggers_full_scan_for_junk() {
        assert!(should_ingest_created_file(Path::new("/m/a.mkv")));
        assert!(should_ingest_created_file(Path::new("/m/a.nfo")));
        assert!(should_ingest_created_file(Path::new("/m/a.srt")));
        assert!(should_ingest_created_file(Path::new("/m/poster.jpg")));
        assert!(!should_ingest_created_file(Path::new("/m/a.mkv.tmp")));
        assert!(!should_ingest_created_file(Path::new("/m/.DS_Store")));

        for path in [Path::new("/m/a.mkv"), Path::new("/m/sub/a.nfo")] {
            let event = delete_event(1, path, false).unwrap();
            assert_eq!(event.path, path);
            assert!(matches!(event.kind, FsEventKind::Deleted));
        }
        assert!(delete_event(1, Path::new("/m/sub/a.tmp"), false).is_none());
    }

    #[test]
    fn create_events_preserve_file_paths_and_only_scan_moved_directories() {
        let library = test_library(1, json!(["/media/Movies", "/media/TV"]), false);
        for path in [
            Path::new("/media/TV/Show/Season 01/S01E01.mkv"),
            Path::new("/media/Movies/LooseMovie.mkv"),
        ] {
            assert_eq!(
                create_event(&library, path, false, false).unwrap().path,
                path
            );
        }
        assert!(create_event(&library, Path::new("/media/TV/a.tmp"), false, false).is_none());
        let dir = Path::new("/media/Movies/Inception (2010)");
        assert!(create_event(&library, dir, true, false).is_none());
        assert_eq!(create_event(&library, dir, true, true).unwrap().path, dir);
    }

    #[test]
    fn plan_rename_events_preserves_atomic_same_library_rename_and_splits_cross_library() {
        let movies = 10;
        let archive = 11;
        let libs = vec![
            test_library(movies, json!(["/media/Movies"]), false),
            test_library(archive, json!(["/media/Archive"]), false),
        ];

        // Same-library file rename -> atomic FsEventKind::Renamed { from }
        let same_file = plan_rename_events(
            &libs,
            Path::new("/media/Movies/Inception/Old.mkv"),
            Path::new("/media/Movies/Inception/New.mkv"),
            false,
        );
        assert_eq!(same_file.len(), 1);
        assert_eq!(same_file[0].library_id, Some(movies));
        assert_eq!(
            same_file[0].path,
            PathBuf::from("/media/Movies/Inception/New.mkv")
        );
        assert!(matches!(
            &same_file[0].kind,
            FsEventKind::Renamed { from } if from == Path::new("/media/Movies/Inception/Old.mkv")
        ));

        // Same-library directory rename -> atomic FsEventKind::Renamed { from }
        let same_dir = plan_rename_events(
            &libs,
            Path::new("/media/Movies/OldDir"),
            Path::new("/media/Movies/NewDir"),
            true,
        );
        assert_eq!(same_dir.len(), 1);
        assert_eq!(same_dir[0].library_id, Some(movies));
        assert!(matches!(
            &same_dir[0].kind,
            FsEventKind::Renamed { from } if from == Path::new("/media/Movies/OldDir")
        ));

        // Cross-library move -> Delete in old library + Create in new library
        let cross = plan_rename_events(
            &libs,
            Path::new("/media/Movies/ShowA"),
            Path::new("/media/Archive/ShowA"),
            true,
        );
        assert_eq!(cross.len(), 2);
        assert!(cross.iter().any(|e| {
            e.library_id == Some(movies)
                && matches!(e.kind, FsEventKind::Deleted)
                && e.path == Path::new("/media/Movies/ShowA")
        }));
        assert!(cross.iter().any(|e| {
            e.library_id == Some(archive)
                && matches!(e.kind, FsEventKind::Created)
                && e.path == Path::new("/media/Archive/ShowA")
        }));

        // Staging outside library -> library archive -> Create only
        let staging_in = plan_rename_events(
            &libs,
            Path::new("/media/Downloads/ShowB"),
            Path::new("/media/Movies/ShowB"),
            true,
        );
        assert_eq!(staging_in.len(), 1);
        assert_eq!(staging_in[0].library_id, Some(movies));
        assert!(matches!(staging_in[0].kind, FsEventKind::Created));
    }

    #[test]
    fn sidecar_to_media_rename_orders_shared_departed_and_acquired_libraries() {
        let libs = [
            test_library(10, json!(["/media/new"]), false),
            test_library(20, json!(["/media/old"]), false),
            test_library(30, json!(["/media"]), false),
        ];
        let old = Path::new("/media/old/movie.nfo");
        let new = Path::new("/media/new/movie.mkv");
        let events = plan_rename_events(&libs, old, new, false);
        let [refresh, create, departed, acquired] = events.as_slice() else {
            panic!("unexpected rename events {events:?}");
        };
        assert_eq!(refresh.library_id, Some(30));
        assert!(matches!(refresh.kind, FsEventKind::Deleted));
        assert_eq!(refresh.path, old);
        assert_eq!(create.library_id, Some(30));
        assert!(matches!(create.kind, FsEventKind::Created));
        assert_eq!(create.path, new);
        assert_eq!(departed.library_id, Some(20));
        assert!(matches!(departed.kind, FsEventKind::Deleted));
        assert_eq!(departed.path, refresh.path);
        assert_eq!(acquired.library_id, Some(10));
        assert!(matches!(acquired.kind, FsEventKind::Created));
        assert_eq!(acquired.path, new);
    }

    #[test]
    fn plan_rename_events_deletes_old_media_when_renamed_to_non_media_in_same_library() {
        let movies = 10;
        let libs = vec![test_library(movies, json!(["/media/Movies"]), false)];

        // Media -> junk (.mkv.bak): must emit Deleted for old media, NOT Renamed.
        let to_bak = plan_rename_events(
            &libs,
            Path::new("/media/Movies/Inception/Inception.mkv"),
            Path::new("/media/Movies/Inception/Inception.mkv.bak"),
            false,
        );
        assert_eq!(to_bak.len(), 1);
        assert_eq!(
            to_bak[0].path,
            PathBuf::from("/media/Movies/Inception/Inception.mkv")
        );
        assert!(
            matches!(to_bak[0].kind, FsEventKind::Deleted),
            "renaming media to .bak must emit Deleted, got {:?}",
            to_bak[0].kind
        );

        // Media -> sidecar (.nfo): must emit Deleted for old media + Created for sidecar.
        let to_nfo = plan_rename_events(
            &libs,
            Path::new("/media/Movies/Inception/Inception.mkv"),
            Path::new("/media/Movies/Inception/Inception.nfo"),
            false,
        );
        assert!(to_nfo.iter().any(|e| {
            matches!(e.kind, FsEventKind::Deleted)
                && e.path == Path::new("/media/Movies/Inception/Inception.mkv")
        }));
        assert!(to_nfo.iter().any(|e| {
            matches!(e.kind, FsEventKind::Created)
                && e.path == Path::new("/media/Movies/Inception/Inception.nfo")
        }));
    }
}
