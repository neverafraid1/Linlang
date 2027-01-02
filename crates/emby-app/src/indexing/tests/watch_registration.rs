use super::*;
use emby_core::concurrency::lock_unpoisoned;
use emby_core::state::FsEventKind;
use tokio::sync::oneshot;

enum MockWatchBehavior {
    Succeed,
    Fail(WatchFailureKind, &'static str),
    Hang {
        started_tx: std::sync::Mutex<Option<oneshot::Sender<()>>>,
        captured_cancel: std::sync::Mutex<Option<Arc<AtomicBool>>>,
    },
}

struct MockWatchBackend {
    signal: Arc<tokio::sync::Notify>,
    lost: Vec<(i64, PathBuf)>,
    replaced: Vec<(i64, PathBuf)>,
    watched: HashMap<i64, HashSet<PathBuf>>,
    behaviors: HashMap<(i64, PathBuf), MockWatchBehavior>,
    attempts: HashMap<(i64, PathBuf), usize>,
    removed_roots: Vec<(i64, PathBuf)>,
    triggered_scans: Arc<std::sync::Mutex<Vec<(i64, PathBuf)>>>,
    install_tx: Option<mpsc::UnboundedSender<(i64, PathBuf)>>,
}

impl MockWatchBackend {
    fn new() -> Self {
        Self {
            signal: Arc::default(),
            lost: Vec::new(),
            replaced: Vec::new(),
            watched: HashMap::new(),
            behaviors: HashMap::new(),
            attempts: HashMap::new(),
            removed_roots: Vec::new(),
            triggered_scans: Arc::new(std::sync::Mutex::new(Vec::new())),
            install_tx: None,
        }
    }
}

impl WatchRootBackend for MockWatchBackend {
    type Handle = (i64, PathBuf);

    fn invalidation_notifier(&self) -> Arc<tokio::sync::Notify> {
        self.signal.clone()
    }

    fn take_invalidated_roots(&mut self) -> Vec<(i64, PathBuf)> {
        let lost = std::mem::take(&mut self.lost);
        for (id, path) in &lost {
            if let Some(roots) = self.watched.get_mut(id) {
                roots.remove(path);
            }
        }
        lost
    }

    async fn verify_root_identities(&mut self, timeout: Duration) -> Vec<(i64, PathBuf)> {
        assert_eq!(timeout, MOUNT_PROBE_TIMEOUT);
        if !self.replaced.is_empty() {
            self.signal.notify_one();
        }
        self.lost.append(&mut self.replaced);
        self.take_invalidated_roots()
    }

    fn unwatch_library(&mut self, library_id: i64) {
        if let Some(roots) = self.watched.remove(&library_id) {
            for root in roots {
                self.removed_roots.push((library_id, root));
            }
        }
    }

    fn retain_library_roots(&mut self, library_id: i64, desired_roots: &[PathBuf]) {
        if let Some(roots) = self.watched.get_mut(&library_id) {
            let mut removed = Vec::new();
            roots.retain(|root| {
                let keep = desired_roots.iter().any(|desired| desired == root);
                if !keep {
                    removed.push((library_id, root.clone()));
                }
                keep
            });
            self.removed_roots.extend(removed);
            if roots.is_empty() {
                self.watched.remove(&library_id);
            }
        }
    }

    fn is_root_watched(&self, library_id: i64, path: &Path) -> bool {
        self.watched
            .get(&library_id)
            .is_some_and(|roots| roots.contains(path))
    }

    fn watched_roots(&self, library_id: i64) -> Vec<PathBuf> {
        let mut roots: Vec<PathBuf> = self
            .watched
            .get(&library_id)
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default();
        roots.sort();
        roots
    }

    fn install_watched_root(&mut self, handle: Self::Handle) {
        self.watched
            .entry(handle.0)
            .or_default()
            .insert(handle.1.clone());
        if let Some(tx) = &self.install_tx {
            let _ = tx.send(handle);
        }
    }

    fn start_watch_root(
        &mut self,
        library_id: i64,
        path: PathBuf,
        _all_library_roots: &[PathBuf],
        cancelled: Arc<AtomicBool>,
    ) -> futures_util::future::BoxFuture<'static, WatchRootAttempt<Self::Handle>> {
        let key = (library_id, path.clone());
        *self.attempts.entry(key.clone()).or_default() += 1;
        match self.behaviors.get(&key) {
            Some(MockWatchBehavior::Fail(kind, reason)) => {
                let kind = *kind;
                let reason = (*reason).to_owned();
                Box::pin(
                    async move { WatchRootAttempt::Failed(FailedWatchRoot { path, kind, reason }) },
                )
            }
            Some(MockWatchBehavior::Hang {
                started_tx,
                captured_cancel,
            }) => {
                let started_tx = lock_unpoisoned(started_tx).take();
                *lock_unpoisoned(captured_cancel) = Some(cancelled);
                Box::pin(async move {
                    if let Some(tx) = started_tx {
                        let _ = tx.send(());
                    }
                    std::future::pending::<WatchRootAttempt<Self::Handle>>().await
                })
            }
            _ => Box::pin(async move { WatchRootAttempt::Watched((library_id, path)) }),
        }
    }

    fn trigger_initial_scan(
        &self,
        library_id: i64,
        path: PathBuf,
    ) -> futures_util::future::BoxFuture<'_, Result<(), String>> {
        let scans = Arc::clone(&self.triggered_scans);
        Box::pin(async move {
            lock_unpoisoned(&scans).push((library_id, path));
            Ok(())
        })
    }
}

#[tokio::test(start_paused = true)]
async fn watcher_reconcile_retries_failed_root_with_backoff_without_tearing_down_healthy_root_and_halts_degraded()
 {
    let healthy = PathBuf::from("/media/a_healthy");
    let transient = PathBuf::from("/media/b_mount_pending");
    let degraded = PathBuf::from("/media/c_enospc");

    let mut backend = MockWatchBackend::new();
    backend
        .behaviors
        .insert((1, healthy.clone()), MockWatchBehavior::Succeed);
    backend.behaviors.insert(
        (1, transient.clone()),
        MockWatchBehavior::Fail(WatchFailureKind::Transient, "NotFound"),
    );
    backend.behaviors.insert(
        (1, degraded.clone()),
        MockWatchBehavior::Fail(WatchFailureKind::Degraded, "ENOSPC"),
    );

    let mut desired = BTreeMap::new();
    desired.insert(
        1,
        DesiredLibraryWatch {
            name: "Movies".into(),
            paths: vec![healthy.clone(), transient.clone(), degraded.clone()],
            suppress_initial_scan: false,
        },
    );
    let mut state = WatcherReconcileState::default();

    // Pass 1: healthy succeeds; transient schedules 5s backoff; degraded stops retrying.
    let t0 = tokio::time::Instant::now();
    reconcile_watchers_with_backend(
        &desired,
        &mut state,
        &mut backend,
        t0,
        true,
        Duration::from_secs(5),
        std::future::pending(),
    )
    .await;
    assert_eq!(state.registered.get(&1), Some(&vec![healthy.clone()]));
    assert_eq!(state.next_retry_at(), Some(t0 + Duration::from_secs(5)));
    assert!(state.degraded_roots.contains(&(1, degraded.clone())));
    assert_eq!(backend.attempts[&(1, healthy.clone())], 1);
    assert_eq!(backend.attempts[&(1, transient.clone())], 1);
    assert_eq!(backend.attempts[&(1, degraded.clone())], 1);
    assert!(backend.removed_roots.is_empty());

    // Pass 2 after 5s: transient fails again (backoff doubles to 10s); healthy untouched;
    // degraded is NOT retried.
    tokio::time::advance(Duration::from_secs(5)).await;
    let t1 = tokio::time::Instant::now();
    reconcile_watchers_with_backend(
        &desired,
        &mut state,
        &mut backend,
        t1,
        false,
        Duration::from_secs(5),
        std::future::pending(),
    )
    .await;
    assert_eq!(state.registered.get(&1), Some(&vec![healthy.clone()]));
    assert_eq!(state.next_retry_at(), Some(t1 + Duration::from_secs(10)));
    assert_eq!(backend.attempts[&(1, healthy.clone())], 1);
    assert_eq!(backend.attempts[&(1, transient.clone())], 2);
    assert_eq!(backend.attempts[&(1, degraded.clone())], 1);
    assert!(backend.removed_roots.is_empty());

    // Pass 3 after 10s: transient mount comes online -> watched & registered;
    // next_retry_at() becomes None because degraded root does NOT spin!
    backend
        .behaviors
        .insert((1, transient.clone()), MockWatchBehavior::Succeed);
    tokio::time::advance(Duration::from_secs(10)).await;
    let t2 = tokio::time::Instant::now();
    reconcile_watchers_with_backend(
        &desired,
        &mut state,
        &mut backend,
        t2,
        false,
        Duration::from_secs(5),
        std::future::pending(),
    )
    .await;
    assert_eq!(
        state.registered.get(&1),
        Some(&vec![healthy.clone(), transient.clone()])
    );
    assert_eq!(state.next_retry_at(), None);
    assert_eq!(backend.attempts[&(1, healthy.clone())], 1);
    assert_eq!(backend.attempts[&(1, degraded.clone())], 1);
    assert!(backend.removed_roots.is_empty());

    // Explicit config reload (`reset_degraded = true`) allows degraded root to retry once.
    reconcile_watchers_with_backend(
        &desired,
        &mut state,
        &mut backend,
        tokio::time::Instant::now(),
        true,
        Duration::from_secs(5),
        std::future::pending(),
    )
    .await;
    assert_eq!(backend.attempts[&(1, degraded)], 2);
    assert_eq!(state.next_retry_at(), None);
}

#[tokio::test(start_paused = true)]
async fn watcher_reconcile_concurrent_and_cancelable_when_fuse_mount_hangs()
-> Result<(), Box<dyn std::error::Error>> {
    let hung_root = PathBuf::from("/mnt/hung_fuse");
    let healthy_root = PathBuf::from("/media/healthy_lib");
    let (hung_started_tx, hung_started_rx) = oneshot::channel();
    let (install_tx, mut install_rx) = mpsc::unbounded_channel();

    let mut backend = MockWatchBackend::new();
    backend.install_tx = Some(install_tx);
    backend.behaviors.insert(
        (1, hung_root.clone()),
        MockWatchBehavior::Hang {
            started_tx: std::sync::Mutex::new(Some(hung_started_tx)),
            captured_cancel: std::sync::Mutex::new(None),
        },
    );
    backend
        .behaviors
        .insert((2, healthy_root.clone()), MockWatchBehavior::Succeed);

    let mut desired = BTreeMap::new();
    desired.insert(
        1,
        DesiredLibraryWatch {
            name: "HungFuse".into(),
            paths: vec![hung_root.clone()],
            suppress_initial_scan: true,
        },
    );
    desired.insert(
        2,
        DesiredLibraryWatch {
            name: "Healthy".into(),
            paths: vec![healthy_root.clone()],
            suppress_initial_scan: true,
        },
    );

    let mut state = WatcherReconcileState::default();
    {
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let mut fut = std::pin::pin!(reconcile_watchers_with_backend(
            &desired,
            &mut state,
            &mut backend,
            tokio::time::Instant::now(),
            true,
            Duration::from_secs(30),
            async move { cancel_rx.await.unwrap_or(ReconcileInterrupt::Shutdown) },
        ));

        // Drive deterministically until BOTH the hung FUSE mount has started AND
        // the concurrent healthy sibling library has been installed!
        let mut started_rx = std::pin::pin!(hung_started_rx);
        let mut hung_started = false;
        let mut healthy_installed = false;
        while !hung_started || !healthy_installed {
            tokio::select! {
                biased;
                interrupt = &mut fut => {
                    panic!("reconcile unexpectedly finished early: {interrupt:?}");
                }
                res = &mut started_rx, if !hung_started => {
                    res?;
                    hung_started = true;
                }
                Some(installed) = install_rx.recv(), if !healthy_installed => {
                    assert_eq!(installed, (2, healthy_root.clone()));
                    healthy_installed = true;
                }
            }
        }

        // Shutdown interrupts immediately without waiting for the 30s timeout or hung FUSE mount.
        let _ = cancel_tx.send(ReconcileInterrupt::Shutdown);
        let interrupt = fut.await;
        assert_eq!(interrupt, ReconcileInterrupt::Shutdown);
    }
    let cancel_flag = match backend.behaviors.get(&(1, hung_root.clone())) {
        Some(MockWatchBehavior::Hang {
            captured_cancel, ..
        }) => lock_unpoisoned(captured_cancel)
            .clone()
            .ok_or("hung worker must have received a cancel flag")?,
        _ => panic!("expected Hang behavior"),
    };
    assert!(
        cancel_flag.load(Ordering::Acquire),
        "hung root worker must observe cancellation flag so watcher is dropped on unblock"
    );
    assert_eq!(
        state.registered.get(&2),
        Some(&vec![healthy_root.clone()]),
        "healthy sibling library must already be registered while hung FUSE mount stalled"
    );
    assert!(!state.registered.contains_key(&1));

    // Without external cancel, hung FUSE mount hits bounded root_timeout and schedules retry.
    let (hung_started_tx2, _rx2) = oneshot::channel();
    backend.behaviors.insert(
        (1, hung_root.clone()),
        MockWatchBehavior::Hang {
            started_tx: std::sync::Mutex::new(Some(hung_started_tx2)),
            captured_cancel: std::sync::Mutex::new(None),
        },
    );
    let before = tokio::time::Instant::now();
    let interrupt = reconcile_watchers_with_backend(
        &desired,
        &mut state,
        &mut backend,
        before,
        false,
        Duration::from_secs(5),
        std::future::pending(),
    )
    .await;
    assert_eq!(interrupt, ReconcileInterrupt::None);
    assert_eq!(before.elapsed(), Duration::from_secs(5));
    let timeout_cancel_flag = match backend.behaviors.get(&(1, hung_root)) {
        Some(MockWatchBehavior::Hang {
            captured_cancel, ..
        }) => lock_unpoisoned(captured_cancel)
            .clone()
            .ok_or("timed-out hung worker must have received a cancel flag")?,
        _ => panic!("expected Hang behavior"),
    };
    assert!(timeout_cancel_flag.load(Ordering::Acquire));
    assert!(!state.registered.contains_key(&1));
    assert!(state.next_retry_at().is_some());
    Ok(())
}

#[test]
fn automatic_refresh_initial_delay_aligns_to_last_scan_at_and_staggers_overdue_libraries()
-> Result<(), Box<dyn std::error::Error>> {
    use chrono::TimeZone;
    let now = chrono::Utc
        .with_ymd_and_hms(2026, 6, 15, 12, 0, 0)
        .single()
        .ok_or("invalid fixture date")?;
    let day = Duration::from_secs(86_400);

    // Past scan within interval -> waits exact remaining duration.
    let ten_hours_ago = now - chrono::Duration::hours(10);
    assert_eq!(
        compute_initial_automatic_refresh_delay(now, Some(ten_hours_ago), day, 0),
        Duration::from_secs(14 * 3600)
    );

    // Overdue (exact boundary and strictly overdue) -> deterministic stagger starting at 0s,
    // capped at MAX_OVERDUE_REFRESH_STAGGER.
    let exactly_due = now - chrono::Duration::hours(24);
    let overdue = now - chrono::Duration::hours(48);
    assert_eq!(
        compute_initial_automatic_refresh_delay(now, Some(exactly_due), day, 0),
        Duration::ZERO
    );
    assert_eq!(
        compute_initial_automatic_refresh_delay(now, Some(overdue), day, 1),
        Duration::from_secs(15)
    );
    assert_eq!(
        compute_initial_automatic_refresh_delay(now, Some(overdue), day, 2),
        Duration::from_secs(30)
    );
    assert_eq!(
        compute_initial_automatic_refresh_delay(now, Some(overdue), day, 100),
        MAX_OVERDUE_REFRESH_STAGGER
    );

    // Never scanned (`None`) or future clock skew -> cleanly clamped to full interval.
    assert_eq!(
        compute_initial_automatic_refresh_delay(now, None, day, 0),
        day
    );
    let future_skew = now + chrono::Duration::hours(2);
    assert_eq!(
        compute_initial_automatic_refresh_delay(now, Some(future_skew), day, 0),
        day
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn reconcile_scheduled_refreshes_fires_overdue_promptly_and_waits_remaining_for_recent()
-> Result<(), Box<dyn std::error::Error>> {
    use chrono::TimeZone;
    let now = chrono::Utc
        .with_ymd_and_hms(2026, 6, 15, 12, 0, 0)
        .single()
        .ok_or("invalid fixture date")?;
    let make_lib = |id: i64, last_scan_at| LibraryRow {
        id,
        name: format!("Lib {id}"),
        r#type: "movies".into(),
        kind: "physical".into(),
        external_list_id: None,
        paths: serde_json::json!(["/media"]),
        options: serde_json::json!({ "AutomaticRefreshIntervalDays": 1 }),
        created_at: now - chrono::Duration::days(30),
        last_scan_at,
    };
    let libs = vec![
        make_lib(1, Some(now - chrono::Duration::hours(30))),
        make_lib(2, Some(now - chrono::Duration::hours(25))),
        make_lib(3, Some(now - chrono::Duration::hours(23))),
    ];
    let (tx, mut rx) = mpsc::channel(8);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut scheduled = HashMap::new();

    reconcile_scheduled_refreshes_at(&tx, &libs, &mut scheduled, &shutdown_rx, now);

    // Library 1 (overdue slot 0) fires immediately.
    let first = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await?
        .ok_or("event delivered")?;
    assert_eq!(first.library_id, Some(1));
    assert!(matches!(first.kind, FsEventKind::ManualRefresh));

    // Library 2 (overdue slot 1) fires at +15s; Library 3 has 1h remaining.
    tokio::time::advance(Duration::from_secs(15)).await;
    let second = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await?
        .ok_or("event delivered")?;
    assert_eq!(second.library_id, Some(2));
    assert!(rx.try_recv().is_err(), "recent library 3 must still wait");

    // Advance remaining 59m45s -> Library 3 fires right on schedule.
    tokio::time::advance(Duration::from_secs(3600 - 15)).await;
    let third = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await?
        .ok_or("event delivered")?;
    assert_eq!(third.library_id, Some(3));

    shutdown_tx.send_replace(true);
    for (_, entry) in scheduled.drain() {
        let _ = entry.task.await;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn watcher_reconcile_reload_interrupt_persists_pending_initial_scans_to_next_completed_pass()
{
    let root_a = PathBuf::from("/media/lib_a");
    let root_b = PathBuf::from("/mnt/slow_lib_b");
    let root_removed = PathBuf::from("/media/lib_removed");
    let (slow_started_tx, slow_started_rx) = oneshot::channel();
    let (install_tx, mut install_rx) = mpsc::unbounded_channel();

    let mut backend = MockWatchBackend::new();
    backend.install_tx = Some(install_tx);
    backend
        .behaviors
        .insert((1, root_a.clone()), MockWatchBehavior::Succeed);
    backend
        .behaviors
        .insert((3, root_removed.clone()), MockWatchBehavior::Succeed);
    backend.behaviors.insert(
        (2, root_b.clone()),
        MockWatchBehavior::Hang {
            started_tx: std::sync::Mutex::new(Some(slow_started_tx)),
            captured_cancel: std::sync::Mutex::new(None),
        },
    );

    let mut desired = BTreeMap::new();
    desired.insert(
        1,
        DesiredLibraryWatch {
            name: "LibraryA".into(),
            paths: vec![root_a.clone()],
            suppress_initial_scan: false,
        },
    );
    desired.insert(
        2,
        DesiredLibraryWatch {
            name: "SlowB".into(),
            paths: vec![root_b.clone()],
            suppress_initial_scan: false,
        },
    );
    desired.insert(
        3,
        DesiredLibraryWatch {
            name: "RemovedC".into(),
            paths: vec![root_removed],
            suppress_initial_scan: false,
        },
    );

    let mut state = WatcherReconcileState::default();
    {
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let mut fut = std::pin::pin!(reconcile_watchers_with_backend(
            &desired,
            &mut state,
            &mut backend,
            tokio::time::Instant::now(),
            true,
            Duration::from_secs(30),
            async move { cancel_rx.await.unwrap_or(ReconcileInterrupt::Reload) },
        ));

        let mut started_rx = std::pin::pin!(slow_started_rx);
        let mut slow_started = false;
        let mut installed = HashSet::new();
        while !slow_started || !installed.contains(&1) || !installed.contains(&3) {
            tokio::select! {
                biased;
                interrupt = &mut fut => {
                    panic!("reconcile unexpectedly finished early: {interrupt:?}");
                }
                res = &mut started_rx, if !slow_started => {
                    res.expect("slow root started");
                    slow_started = true;
                }
                Some((lib_id, _)) = install_rx.recv(), if !installed.contains(&1) || !installed.contains(&3) => {
                    installed.insert(lib_id);
                }
            }
        }

        // Reload interrupts Pass 1 after Library A & C installed but before Slow B finished.
        let _ = cancel_tx.send(ReconcileInterrupt::Reload);
        assert_eq!(fut.await, ReconcileInterrupt::Reload);
    }

    // Neither scan fired during the interrupted pass, and both 1 & 3 persisted.
    assert!(lock_unpoisoned(&backend.triggered_scans).is_empty());
    assert!(state.pending_initial_scans.contains(&1));
    assert!(state.pending_initial_scans.contains(&3));

    // Before Pass 2, Library 3 is removed and Library 2 becomes healthy.
    desired.remove(&3);
    backend
        .behaviors
        .insert((2, root_b.clone()), MockWatchBehavior::Succeed);

    let interrupt = reconcile_watchers_with_backend(
        &desired,
        &mut state,
        &mut backend,
        tokio::time::Instant::now(),
        true,
        Duration::from_secs(30),
        std::future::pending(),
    )
    .await;
    assert_eq!(interrupt, ReconcileInterrupt::None);
    assert!(state.pending_initial_scans.is_empty());

    let triggered = lock_unpoisoned(&backend.triggered_scans).clone();
    assert_eq!(
        triggered,
        vec![(1, root_a), (2, root_b)],
        "Library A's initial scan must survive Reload and fire on Pass 2, while removed Library C is pruned"
    );

    // Pass 3 does NOT fire duplicate initial scans.
    let interrupt = reconcile_watchers_with_backend(
        &desired,
        &mut state,
        &mut backend,
        tokio::time::Instant::now(),
        false,
        Duration::from_secs(30),
        std::future::pending(),
    )
    .await;
    assert_eq!(interrupt, ReconcileInterrupt::None);
    assert_eq!(lock_unpoisoned(&backend.triggered_scans).len(), 2);
}

#[tokio::test(start_paused = true)]
async fn watcher_db_retry_waits_only_for_transient_errors() {
    let permanent = emby_db::DbError::test_sqlstate("42501");
    let transient = emby_db::DbError::test_sqlstate("40001");
    let mut stopped = std::pin::pin!(wait_for_db_retry(&permanent));
    let mut retry = std::pin::pin!(wait_for_db_retry(&transient));
    assert!(futures_util::poll!(&mut stopped).is_pending());
    assert!(futures_util::poll!(&mut retry).is_pending());
    tokio::time::advance(WATCH_RETRY_BASE_BACKOFF).await;
    retry.await;
    tokio::time::advance(WATCH_RETRY_MAX_BACKOFF).await;
    assert!(futures_util::poll!(&mut stopped).is_pending());
}

#[tokio::test(start_paused = true)]
async fn runtime_invalidation_and_silent_remount_force_scoped_catch_up() {
    let root = PathBuf::from("/media/a");
    let sibling = PathBuf::from("/media/b");
    let key = (1, root.clone());
    let desired = BTreeMap::from([(
        1,
        DesiredLibraryWatch {
            name: "Movies".into(),
            paths: vec![root.clone(), sibling.clone()],
            suppress_initial_scan: true,
        },
    )]);
    let mut backend = MockWatchBackend::new();
    let mut state = WatcherReconcileState::default();
    let mut timer = verification_interval();
    for pass in 0..3 {
        if pass == 1 {
            backend.lost.push(key.clone());
            backend.signal.notify_one();
        }
        if pass == 2 {
            backend.replaced.push(key.clone());
            tokio::time::advance(WATCH_VERIFY_INTERVAL).await;
        }
        if pass > 0 {
            wait_for_root_maintenance(&mut backend, &mut state, &mut timer).await;
            assert!(!backend.is_root_watched(1, &root));
            assert!(state.recovering_roots.contains(&key));
        }
        let signal = backend.invalidation_notifier();
        let interrupt = reconcile_watchers_with_backend(
            &desired,
            &mut state,
            &mut backend,
            tokio::time::Instant::now(),
            false,
            MOUNT_PROBE_TIMEOUT,
            async {
                signal.notified().await;
                ReconcileInterrupt::Invalidated
            },
        )
        .await;
        assert_eq!(interrupt, ReconcileInterrupt::None);
        assert_eq!(backend.attempts[&key], pass + 1);
        assert_eq!(backend.attempts[&(1, sibling.clone())], 1);
        assert_eq!(
            *lock_unpoisoned(&backend.triggered_scans),
            vec![key.clone(); pass]
        );
    }
}

#[tokio::test(start_paused = true)]
async fn root_maintenance_incurs_zero_verification_wakeups_when_no_roots_are_registered() {
    let mut backend = MockWatchBackend::new();
    backend.replaced.push((1, PathBuf::from("/media/a")));
    let mut state = WatcherReconcileState::default();
    let mut timer = verification_interval();

    let mut wait = std::pin::pin!(wait_for_root_maintenance(
        &mut backend,
        &mut state,
        &mut timer
    ));
    assert!(futures_util::poll!(&mut wait).is_pending());
    tokio::time::advance(WATCH_VERIFY_INTERVAL * 10).await;
    assert!(
        futures_util::poll!(&mut wait).is_pending(),
        "empty registered set must disable 30s verification wakeups"
    );
}
