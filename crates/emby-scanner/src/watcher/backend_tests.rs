use super::*;
use uuid::Uuid;

async fn reconcile_library_watch(
    manager: &mut FsWatcherManager,
    library_id: i64,
    paths: Vec<PathBuf>,
) -> WatchRegistrationReport {
    let mut unique_paths = Vec::with_capacity(paths.len());
    for path in paths {
        if !unique_paths.contains(&path) {
            unique_paths.push(path);
        }
    }
    // Phase 1: prepare roots and spawn owned `'static` futures without holding `&mut manager` across `.await`.
    manager.retain_library_roots(library_id, &unique_paths);
    if unique_paths.is_empty() {
        return WatchRegistrationReport::default();
    }
    let mut report = WatchRegistrationReport::default();
    let mut pending = Vec::new();
    for path in &unique_paths {
        if manager.is_root_watched(library_id, path) {
            report.watched_roots.push(path.clone());
        } else {
            let fut = manager.start_watch_root(
                library_id,
                path.clone(),
                &unique_paths,
                Arc::new(AtomicBool::new(false)),
            );
            pending.push((path.clone(), fut));
        }
    }
    // Phase 2: await owned `'static` futures while `manager` is not borrowed.
    let mut outcomes = Vec::with_capacity(pending.len());
    for (path, fut) in pending {
        outcomes.push((path, fut.await));
    }
    // Phase 3: apply results back onto `manager`.
    for (path, outcome) in outcomes {
        match outcome {
            RootWatchOutcome::Watched(handle) => {
                report.watched_roots.push(handle.path().to_path_buf());
                manager.install_watched_root(handle);
            }
            RootWatchOutcome::Failed(failure) => {
                report.failed_roots.push(failure);
            }
            RootWatchOutcome::Cancelled | RootWatchOutcome::AlreadyInFlight => {
                report.failed_roots.push(FailedWatchRoot {
                    path,
                    kind: WatchFailureKind::Transient,
                    reason: "Watcher registration already in flight or cancelled".into(),
                });
            }
        }
    }
    report
}

#[tokio::test]
async fn raw_queue_overflow_schedules_one_full_refresh() {
    let (tx, mut rx) = mpsc::channel(1);
    let library_id = 10_i64;
    let overflowed = Arc::new(Mutex::new(HashSet::new()));
    tx.try_send(
        FsEvent {
            library_id: Some(library_id),
            path: PathBuf::from("/media/queued.mkv"),
            kind: FsEventKind::Created,
        }
        .into(),
    )
    .unwrap();
    enqueue_event_with_overflow_refresh(
        &tx,
        &overflowed,
        &tokio::runtime::Handle::current(),
        library_id,
        FsEvent {
            library_id: Some(library_id),
            path: PathBuf::from("/media/dropped.mkv"),
            kind: FsEventKind::Deleted,
        }
        .into(),
    );
    assert!(overflowed.lock().unwrap().contains(&library_id));

    let _ = rx.recv().await;
    let refresh = tokio::time::timeout(Duration::from_millis(100), rx.recv())
        .await
        .expect("overflow fallback should be queued")
        .expect("refresh event should arrive");
    assert_eq!(refresh.event.library_id, Some(library_id));
    assert!(matches!(refresh.event.kind, FsEventKind::ManualRefresh));
    assert!(!overflowed.lock().unwrap().contains(&library_id));
}

#[tokio::test]
async fn watch_library_skips_missing_paths_and_manages_existing_native_watcher() {
    let (event_tx, _event_rx) = mpsc::channel(2);
    let mut manager = FsWatcherManager::new(event_tx);
    let library_id = 10_i64;

    let missing = std::env::temp_dir().join(format!("linlang-watcher-missing-{}", Uuid::new_v4()));
    reconcile_library_watch(&mut manager, library_id, vec![missing.clone()]).await;
    assert!(!manager.watchers.contains_key(&library_id));

    let existing =
        std::env::temp_dir().join(format!("linlang-watcher-existing-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&existing).await.unwrap();
    reconcile_library_watch(&mut manager, library_id, vec![missing, existing.clone()]).await;
    assert!(manager.watchers.contains_key(&library_id));

    manager.unwatch_library(library_id);
    assert!(!manager.watchers.contains_key(&library_id));

    tokio::fs::remove_dir_all(&existing).await.unwrap();
}

#[tokio::test]
async fn watch_library_reports_partial_failures_classifies_errors_and_keeps_healthy_roots_alive() {
    let dir = tempfile::tempdir().unwrap();
    let healthy = dir.path().join("healthy");
    let missing = dir.path().join("not-mounted-yet");
    tokio::fs::create_dir_all(&healthy).await.unwrap();

    let (event_tx, _event_rx) = mpsc::channel(4);
    let mut manager = FsWatcherManager::new(event_tx);
    let library_id = 42_i64;

    let report = reconcile_library_watch(
        &mut manager,
        library_id,
        vec![healthy.clone(), missing.clone()],
    )
    .await;
    assert_eq!(report.watched_roots, vec![healthy.clone()]);
    assert_eq!(report.failed_roots.len(), 1);
    assert_eq!(report.failed_roots[0].path, missing);
    assert_eq!(report.failed_roots[0].kind, WatchFailureKind::Transient);
    assert!(manager.is_root_watched(library_id, &healthy));
    assert!(!manager.is_root_watched(library_id, &missing));

    // Reconciling again keeps `healthy` alive without tearing it down, and picks up
    // `missing` once the mount appears.
    tokio::fs::create_dir_all(&missing).await.unwrap();
    let second = reconcile_library_watch(
        &mut manager,
        library_id,
        vec![healthy.clone(), missing.clone()],
    )
    .await;
    assert!(second.failed_roots.is_empty());
    assert_eq!(second.watched_roots, vec![healthy.clone(), missing.clone()]);
    assert_eq!(manager.watched_roots(library_id), vec![healthy, missing]);

    // Verify error classification for degraded vs transient OS/notify failures.
    assert_eq!(
        classify_notify_error(&notify::Error::new(notify::ErrorKind::MaxFilesWatch)),
        WatchFailureKind::Degraded
    );
    assert_eq!(
        classify_notify_error(&notify::Error::new(notify::ErrorKind::PathNotFound)),
        WatchFailureKind::Transient
    );
    assert_eq!(
        classify_io_watch_error(&std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "denied"
        )),
        WatchFailureKind::Degraded
    );
    assert_eq!(
        classify_io_watch_error(&std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "no space"
        )),
        WatchFailureKind::Degraded
    );
    assert_eq!(
        classify_io_watch_error(&std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "missing"
        )),
        WatchFailureKind::Transient
    );
    #[cfg(unix)]
    {
        assert_eq!(
            classify_io_watch_error(&std::io::Error::from_raw_os_error(28)),
            WatchFailureKind::Degraded
        );
        assert_eq!(
            classify_io_watch_error(&std::io::Error::from_raw_os_error(24)),
            WatchFailureKind::Degraded
        );
    }
}

#[tokio::test]
async fn start_watch_root_respects_cancellation_and_deduplicates_inflight_claims() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("lib");
    tokio::fs::create_dir_all(&root).await.unwrap();

    let (event_tx, _event_rx) = mpsc::channel(4);
    let mut manager = FsWatcherManager::new(event_tx);
    let roots = std::slice::from_ref(&root);

    // Pre-cancelled registration returns Cancelled without watching.
    let cancelled = Arc::new(AtomicBool::new(true));
    let outcome = manager
        .start_watch_root(10, root.clone(), roots, cancelled)
        .await;
    assert!(matches!(outcome, RootWatchOutcome::Cancelled));
    assert!(!manager.is_root_watched(10, &root));

    // Existing in-flight claim prevents duplicate registration tasks.
    let guard = manager
        .in_flight_roots
        .try_claim((10, root.clone()))
        .expect("claim must succeed");
    let duplicate = manager
        .start_watch_root(10, root.clone(), roots, Arc::new(AtomicBool::new(false)))
        .await;
    assert!(matches!(duplicate, RootWatchOutcome::AlreadyInFlight));
    drop(guard);

    // Once released, registration succeeds and can be installed.
    let outcome = manager
        .start_watch_root(10, root.clone(), roots, Arc::new(AtomicBool::new(false)))
        .await;
    let RootWatchOutcome::Watched(handle) = outcome else {
        panic!("expected Watched outcome");
    };
    assert_eq!(handle.library_id(), 10);
    assert_eq!(handle.path(), root.as_path());
    manager.install_watched_root(handle);
    assert!(manager.is_root_watched(10, &root));
}

#[test]
fn registration_retries_only_known_transient_errors() {
    use std::io::{Error, ErrorKind};
    for kind in [
        ErrorKind::NotADirectory,
        ErrorKind::InvalidInput,
        ErrorKind::Other,
        ErrorKind::Unsupported,
    ] {
        assert_eq!(
            classify_io_watch_error(&Error::from(kind)),
            WatchFailureKind::Degraded
        );
    }
    for kind in [
        ErrorKind::NotFound,
        ErrorKind::TimedOut,
        ErrorKind::Interrupted,
        ErrorKind::WouldBlock,
        ErrorKind::ConnectionReset,
        ErrorKind::NotConnected,
        ErrorKind::BrokenPipe,
    ] {
        assert_eq!(
            classify_io_watch_error(&Error::from(kind)),
            WatchFailureKind::Transient
        );
    }
    #[cfg(target_os = "linux")]
    for errno in [5, 116, 107, 113, 101, 16, 11, 110] {
        assert_eq!(
            classify_io_watch_error(&Error::from_raw_os_error(errno)),
            WatchFailureKind::Transient
        );
    }
    let unknown = notify::Error::new(notify::ErrorKind::Generic("unknown failure".into()));
    assert_eq!(classify_notify_error(&unknown), WatchFailureKind::Degraded);
}

#[tokio::test]
async fn regular_file_root_is_not_retryable() -> std::io::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("file");
    tokio::fs::write(&path, b"video").await?;
    let (tx, _rx) = mpsc::channel(1);
    let mut manager = FsWatcherManager::new(tx);
    let report = reconcile_library_watch(&mut manager, 10, vec![path]).await;
    assert_eq!(report.failed_roots.len(), 1);
    assert_eq!(report.failed_roots[0].kind, WatchFailureKind::Degraded);
    Ok(())
}

#[tokio::test]
async fn runtime_loss_invalidates_only_its_registration_and_wakes_manager() -> std::io::Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().to_owned();
    let (tx, _rx) = mpsc::channel(4);
    let mut manager = FsWatcherManager::new(tx);
    let wake = manager.invalidation_notifier();
    let report = reconcile_library_watch(&mut manager, 1, vec![path.clone()]).await;
    assert!(report.failed_roots.is_empty());
    let status = Arc::clone(&manager.watchers[&1][&path].status);
    let lost = notify::Error::new(notify::ErrorKind::WatchNotFound);
    assert!(status.observe(1, &path, Err(lost)).is_none());
    wake.notified().await;
    assert!(!manager.is_root_watched(1, &path));
    assert_eq!(manager.take_invalidated_roots(), vec![(1, path.clone())]);
    assert!(manager.take_invalidated_roots().is_empty());
    let report = reconcile_library_watch(&mut manager, 1, vec![path.clone()]).await;
    assert!(report.failed_roots.is_empty());
    status.invalidate();
    assert!(manager.is_root_watched(1, &path));
    let removal = NotifyEvent::new(EventKind::Remove(notify::event::RemoveKind::Folder))
        .add_path(path.clone());
    let current = &manager.watchers[&1][&path].status;
    assert!(current.observe(1, &path, Ok(removal)).is_none());
    assert_eq!(manager.take_invalidated_roots(), vec![(1, path)]);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn silent_directory_replacement_invalidates_only_changed_inode() -> std::io::Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("root");
    let sibling = temp.path().join("other");
    tokio::fs::create_dir(&root).await?;
    tokio::fs::create_dir(&sibling).await?;
    let (tx, _rx) = mpsc::channel(4);
    let mut manager = FsWatcherManager::new(tx);
    let report =
        reconcile_library_watch(&mut manager, 7, vec![root.clone(), sibling.clone()]).await;
    assert!(report.failed_roots.is_empty());
    let timeout = Duration::from_secs(5);
    let original = manager.watchers[&7][&root].identity;
    assert!(manager.verify_root_identities(timeout).await.is_empty());
    // Retain the old directory so the inode cannot be reused. Exercise the
    // identity comparison independently of any native removal notification.
    tokio::fs::rename(&root, temp.path().join("old")).await?;
    tokio::fs::create_dir(&root).await?;
    assert!(!root_identity_matches(&root, original, timeout).await);
    assert_eq!(
        manager.verify_root_identities(timeout).await,
        vec![(7, root)]
    );
    assert_eq!(manager.watched_roots(7), vec![sibling]);
    Ok(())
}
