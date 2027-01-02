//! Native root registration, invalidation, retries and automatic refresh schedules.

use super::IndexingService;
use emby_core::concurrency::wait_for_shutdown;
use emby_core::library_options::{library_option_bool, physical_library_roots};
use emby_core::state::FsEvent;
use emby_db::{models::LibraryRow, repo::libraries};
use emby_library::mount::MOUNT_PROBE_TIMEOUT;
use emby_scanner::watcher::{
    FailedWatchRoot, FsWatcherManager, RootWatchOutcome, WatchFailureKind, WatchedRootHandle,
};
use futures_util::FutureExt;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info, warn};

pub(super) async fn run_library_watcher_loop(
    watcher_state: IndexingService,
    watcher_tx: mpsc::Sender<emby_scanner::watcher::WatcherEvent>,
    path_protection: emby_core::state::PathProtectionRegistry,
    mut watcher_shutdown_rx: watch::Receiver<bool>,
) {
    let mut manager = FsWatcherManager::with_path_protection(watcher_tx, path_protection);
    let mut reconcile_state = WatcherReconcileState::default();
    let mut scheduled_refreshes = std::collections::HashMap::new();
    let mut initial_reconciliation = true;
    let mut reset_degraded = true;
    let mut verification = verification_interval();
    let invalidated = WatchRootBackend::invalidation_notifier(&manager);
    while !*watcher_shutdown_rx.borrow() {
        // Subscribe before reading so a concurrent config change cannot be lost.
        let notified = watcher_state.indexing.library_watchers_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let libraries = match libraries::get_all(&watcher_state.db).await {
            Ok(libraries) => libraries,
            Err(error) => {
                // While the DB is degraded, neither a pending root deadline nor
                // routine verification may cause another unauthorized DB retry.
                tokio::select! {
                    biased;
                    _ = wait_for_shutdown(&mut watcher_shutdown_rx) => break,
                    _ = &mut notified => reset_degraded = true,
                    _ = wait_for_db_retry(&error) => {}
                }
                continue;
            }
        };
        reconcile_scheduled_refreshes(
            &watcher_state,
            &libraries,
            &mut scheduled_refreshes,
            &watcher_shutdown_rx,
        );
        let desired = desired_library_watches(&watcher_state, &libraries, initial_reconciliation);
        let was_empty = reconcile_state.registered.is_empty();
        let interrupt = reconcile_watchers_with_backend(
            &desired,
            &mut reconcile_state,
            &mut manager,
            tokio::time::Instant::now(),
            reset_degraded,
            MOUNT_PROBE_TIMEOUT,
            async {
                tokio::select! {
                    biased;
                    _ = wait_for_shutdown(&mut watcher_shutdown_rx) => ReconcileInterrupt::Shutdown,
                    _ = notified.as_mut() => ReconcileInterrupt::Reload,
                    _ = invalidated.notified() => ReconcileInterrupt::Invalidated,
                }
            },
        )
        .await;
        if was_empty && !reconcile_state.registered.is_empty() {
            verification.reset();
        }
        initial_reconciliation = false;
        reset_degraded = interrupt == ReconcileInterrupt::Reload;
        match interrupt {
            ReconcileInterrupt::Shutdown => break,
            ReconcileInterrupt::Reload | ReconcileInterrupt::Invalidated => continue,
            ReconcileInterrupt::None => {}
        }

        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut watcher_shutdown_rx) => break,
            _ = &mut notified => reset_degraded = true,
            _ = wait_for_root_maintenance(&mut manager, &mut reconcile_state, &mut verification) => {}
        }
    }
    for (_, entry) in scheduled_refreshes.drain() {
        let _ = entry.task.await;
    }
}

const MAX_CONCURRENT_WATCH_REGISTRATIONS: usize = 4;
const WATCH_RETRY_BASE_BACKOFF: Duration = Duration::from_secs(5);
const WATCH_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(300);

const WATCH_VERIFY_INTERVAL: Duration = Duration::from_secs(30);

fn verification_interval() -> tokio::time::Interval {
    let mut timer = tokio::time::interval_at(
        tokio::time::Instant::now() + WATCH_VERIFY_INTERVAL,
        WATCH_VERIFY_INTERVAL,
    );
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    timer
}

async fn wait_for_db_retry(error: &emby_db::DbError) {
    let db_retry = error.is_retryable_db_error();
    if !db_retry {
        error!(%error, "Watcher reconciliation degraded until library configuration changes");
        return std::future::pending().await;
    }
    warn!(%error, "Transient error loading libraries, retrying watcher reconciliation");
    tokio::time::sleep_until(tokio::time::Instant::now() + WATCH_RETRY_BASE_BACKOFF).await;
}

async fn wait_for_root_maintenance<B: WatchRootBackend>(
    backend: &mut B,
    state: &mut WatcherReconcileState,
    verification: &mut tokio::time::Interval,
) {
    let signal = backend.invalidation_notifier();
    let deadline = state.next_retry_at();
    loop {
        let lost = tokio::select! {
            _ = async {
                if let Some(at) = deadline {
                    tokio::time::sleep_until(at).await;
                }
            }, if deadline.is_some() => return,
            _ = signal.notified() => backend.take_invalidated_roots(),
            _ = verification.tick(), if !state.registered.is_empty() => {
                backend.verify_root_identities(MOUNT_PROBE_TIMEOUT).await
            }
        };
        // Healthy verification ticks and coalesced notifications require no DB reads.
        if !lost.is_empty() {
            state.recovering_roots.extend(lost);
            return;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReconcileInterrupt {
    None,
    Reload,
    Invalidated,
    Shutdown,
}

#[derive(Debug, Clone)]
struct DesiredLibraryWatch {
    name: String,
    paths: Vec<PathBuf>,
    suppress_initial_scan: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WatchRetryState {
    attempts: u32,
    next_retry_at: tokio::time::Instant,
}

#[derive(Default)]
struct WatcherReconcileState {
    registered: HashMap<i64, Vec<PathBuf>>,
    failed_retries: HashMap<(i64, PathBuf), WatchRetryState>,
    degraded_roots: HashSet<(i64, PathBuf)>,
    recovering_roots: HashSet<(i64, PathBuf)>,
    pending_initial_scans: BTreeSet<i64>,
}

impl WatcherReconcileState {
    fn next_retry_at(&self) -> Option<tokio::time::Instant> {
        self.failed_retries
            .values()
            .map(|entry| entry.next_retry_at)
            .min()
    }
}

fn watch_retry_backoff(attempts: u32) -> Duration {
    let shift = attempts.saturating_sub(1).min(6);
    WATCH_RETRY_BASE_BACKOFF
        .saturating_mul(1_u32 << shift)
        .min(WATCH_RETRY_MAX_BACKOFF)
}

enum WatchRootAttempt<H> {
    Watched(H),
    Failed(FailedWatchRoot),
    Cancelled,
    AlreadyInFlight,
}

trait WatchRootBackend {
    type Handle: Send + 'static;

    fn invalidation_notifier(&self) -> Arc<tokio::sync::Notify>;
    fn take_invalidated_roots(&mut self) -> Vec<(i64, PathBuf)>;
    async fn verify_root_identities(&mut self, timeout: Duration) -> Vec<(i64, PathBuf)>;

    fn unwatch_library(&mut self, library_id: i64);
    fn retain_library_roots(&mut self, library_id: i64, desired_roots: &[PathBuf]);
    fn is_root_watched(&self, library_id: i64, path: &Path) -> bool;
    fn watched_roots(&self, library_id: i64) -> Vec<PathBuf>;
    fn install_watched_root(&mut self, handle: Self::Handle);
    fn start_watch_root(
        &mut self,
        library_id: i64,
        path: PathBuf,
        all_library_roots: &[PathBuf],
        cancelled: Arc<AtomicBool>,
    ) -> futures_util::future::BoxFuture<'static, WatchRootAttempt<Self::Handle>>;
    fn trigger_initial_scan(
        &self,
        library_id: i64,
        path: PathBuf,
    ) -> futures_util::future::BoxFuture<'_, Result<(), String>>;
}

impl WatchRootBackend for FsWatcherManager {
    type Handle = WatchedRootHandle;

    fn invalidation_notifier(&self) -> Arc<tokio::sync::Notify> {
        FsWatcherManager::invalidation_notifier(self)
    }

    fn take_invalidated_roots(&mut self) -> Vec<(i64, PathBuf)> {
        FsWatcherManager::take_invalidated_roots(self)
    }

    async fn verify_root_identities(&mut self, timeout: Duration) -> Vec<(i64, PathBuf)> {
        FsWatcherManager::verify_root_identities(self, timeout).await
    }

    fn unwatch_library(&mut self, library_id: i64) {
        FsWatcherManager::unwatch_library(self, library_id);
    }

    fn retain_library_roots(&mut self, library_id: i64, desired_roots: &[PathBuf]) {
        FsWatcherManager::retain_library_roots(self, library_id, desired_roots);
    }

    fn is_root_watched(&self, library_id: i64, path: &Path) -> bool {
        FsWatcherManager::is_root_watched(self, library_id, path)
    }

    fn watched_roots(&self, library_id: i64) -> Vec<PathBuf> {
        FsWatcherManager::watched_roots(self, library_id)
    }

    fn install_watched_root(&mut self, handle: Self::Handle) {
        FsWatcherManager::install_watched_root(self, handle);
    }

    fn start_watch_root(
        &mut self,
        library_id: i64,
        path: PathBuf,
        all_library_roots: &[PathBuf],
        cancelled: Arc<AtomicBool>,
    ) -> futures_util::future::BoxFuture<'static, WatchRootAttempt<Self::Handle>> {
        let fut = FsWatcherManager::start_watch_root(
            self,
            library_id,
            path,
            all_library_roots,
            cancelled,
        );
        Box::pin(async move {
            match fut.await {
                RootWatchOutcome::Watched(handle) => WatchRootAttempt::Watched(handle),
                RootWatchOutcome::Failed(failure) => WatchRootAttempt::Failed(failure),
                RootWatchOutcome::Cancelled => WatchRootAttempt::Cancelled,
                RootWatchOutcome::AlreadyInFlight => WatchRootAttempt::AlreadyInFlight,
            }
        })
    }

    fn trigger_initial_scan(
        &self,
        library_id: i64,
        path: PathBuf,
    ) -> futures_util::future::BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            self.trigger_manual_refresh(Some(library_id), path)
                .await
                .map_err(|error| error.to_string())
        })
    }
}

fn desired_library_watches(
    state: &IndexingService,
    libraries: &[LibraryRow],
    initial_reconciliation: bool,
) -> BTreeMap<i64, DesiredLibraryWatch> {
    let mut desired = BTreeMap::new();
    for library in libraries {
        if library.is_virtual() {
            continue;
        }
        if !library_option_bool(&library.options, "EnableRealtimeMonitor", false) {
            continue;
        }
        let paths = match physical_library_roots(&library.paths) {
            Ok(paths) => paths,
            Err(error) => {
                warn!(library_id = library.id, %error, "Cannot watch invalid library roots");
                continue;
            }
        };
        if paths.is_empty() {
            continue;
        }
        let recently_scanned = library.last_scan_at.is_some_and(|last_scan_at| {
            last_scan_at > chrono::Utc::now() - chrono::Duration::minutes(1)
        });
        desired.insert(
            library.id,
            DesiredLibraryWatch {
                name: library.name.clone(),
                paths,
                suppress_initial_scan: initial_reconciliation
                    || state.indexing.is_library_import_active(library.id)
                    || recently_scanned,
            },
        );
    }
    desired
}

struct DueWatchRoot {
    library_id: i64,
    path: PathBuf,
    all_roots: Vec<PathBuf>,
}

fn prune_watcher_state_and_collect_due<B: WatchRootBackend>(
    desired: &BTreeMap<i64, DesiredLibraryWatch>,
    state: &mut WatcherReconcileState,
    backend: &mut B,
    now: tokio::time::Instant,
    reset_degraded: bool,
) -> VecDeque<DueWatchRoot> {
    if reset_degraded {
        state.degraded_roots.clear();
        for retry in state.failed_retries.values_mut() {
            retry.next_retry_at = now;
        }
    }
    // Identity verification can both return lost roots and leave a notify_one
    // permit behind. Consume it before draining the sticky invalidation flags
    // so it cannot cancel replacement registrations. Later losses still wake us.
    let _ = backend.invalidation_notifier().notified().now_or_never();
    state
        .recovering_roots
        .extend(backend.take_invalidated_roots());
    state.recovering_roots.retain(|(id, path)| {
        desired
            .get(id)
            .is_some_and(|spec| spec.paths.contains(path))
    });
    let mut obsolete: HashSet<i64> = state.registered.keys().copied().collect();
    obsolete.extend(state.failed_retries.keys().map(|(id, _)| *id));
    obsolete.extend(state.degraded_roots.iter().map(|(id, _)| *id));
    obsolete.extend(state.pending_initial_scans.iter().copied());
    for library_id in obsolete {
        if !desired.contains_key(&library_id) {
            backend.unwatch_library(library_id);
            state.registered.remove(&library_id);
            state.failed_retries.retain(|(id, _), _| *id != library_id);
            state.degraded_roots.retain(|(id, _)| *id != library_id);
            state.pending_initial_scans.remove(&library_id);
        }
    }

    let mut due = VecDeque::new();
    for (&library_id, spec) in desired {
        backend.retain_library_roots(library_id, &spec.paths);
        state
            .failed_retries
            .retain(|(id, path), _| *id != library_id || spec.paths.contains(path));
        state
            .degraded_roots
            .retain(|(id, path)| *id != library_id || spec.paths.contains(path));
        sync_registered_roots(state, backend, library_id);

        for path in &spec.paths {
            let key = (library_id, path.clone());
            if backend.is_root_watched(library_id, path) || state.degraded_roots.contains(&key) {
                continue;
            }
            if state
                .failed_retries
                .get(&key)
                .is_some_and(|retry| retry.next_retry_at > now)
            {
                continue;
            }
            due.push_back(DueWatchRoot {
                library_id,
                path: path.clone(),
                all_roots: spec.paths.clone(),
            });
        }
    }
    due
}

fn sync_registered_roots<B: WatchRootBackend>(
    state: &mut WatcherReconcileState,
    backend: &B,
    library_id: i64,
) {
    let watched = backend.watched_roots(library_id);
    if watched.is_empty() {
        state.registered.remove(&library_id);
    } else {
        state.registered.insert(library_id, watched);
    }
}

fn record_transient_watch_retry(
    state: &mut WatcherReconcileState,
    library_id: i64,
    path: PathBuf,
    now: tokio::time::Instant,
) -> Duration {
    let entry = state
        .failed_retries
        .entry((library_id, path))
        .or_insert(WatchRetryState {
            attempts: 0,
            next_retry_at: now,
        });
    entry.attempts = entry.attempts.saturating_add(1);
    let backoff = watch_retry_backoff(entry.attempts);
    entry.next_retry_at = now + backoff;
    backoff
}

fn apply_watch_root_attempt<B: WatchRootBackend>(
    library_id: i64,
    path: PathBuf,
    attempt: WatchRootAttempt<B::Handle>,
    desired: &BTreeMap<i64, DesiredLibraryWatch>,
    state: &mut WatcherReconcileState,
    backend: &mut B,
) {
    let now = tokio::time::Instant::now();
    match attempt {
        WatchRootAttempt::Watched(handle) => {
            let was_unwatched = !state.registered.contains_key(&library_id);
            backend.install_watched_root(handle);
            state.failed_retries.remove(&(library_id, path.clone()));
            let key = (library_id, path);
            state.degraded_roots.remove(&key);
            let recovered = state.recovering_roots.remove(&key);
            sync_registered_roots(state, backend, library_id);
            if let Some(spec) = desired.get(&library_id) {
                if recovered || !spec.suppress_initial_scan {
                    state.pending_initial_scans.insert(library_id);
                }
                if was_unwatched {
                    info!("Realtime monitor configured for library: {}", spec.name);
                }
            }
        }
        WatchRootAttempt::Failed(failure) => match failure.kind {
            WatchFailureKind::Degraded => {
                warn!(
                    library_id,
                    path = %failure.path.display(),
                    reason = %failure.reason,
                    "Realtime watcher degraded for library root; disabling retries until configuration changes"
                );
                state.failed_retries.remove(&(library_id, path.clone()));
                state.degraded_roots.insert((library_id, path));
            }
            WatchFailureKind::Transient => {
                let backoff = record_transient_watch_retry(state, library_id, path, now);
                warn!(
                    library_id,
                    path = %failure.path.display(),
                    reason = %failure.reason,
                    retry_in_secs = backoff.as_secs(),
                    "Failed to watch library root; scheduled bounded retry"
                );
            }
        },
        WatchRootAttempt::AlreadyInFlight => {
            let backoff = record_transient_watch_retry(state, library_id, path.clone(), now);
            debug!(
                library_id,
                path = %path.display(),
                retry_in_secs = backoff.as_secs(),
                "Previous watcher registration is still in flight; deferring retry"
            );
        }
        WatchRootAttempt::Cancelled => {}
    }
}

async fn reconcile_watchers_with_backend<B, C>(
    desired: &BTreeMap<i64, DesiredLibraryWatch>,
    state: &mut WatcherReconcileState,
    backend: &mut B,
    now: tokio::time::Instant,
    reset_degraded: bool,
    root_timeout: Duration,
    cancel: C,
) -> ReconcileInterrupt
where
    B: WatchRootBackend,
    C: Future<Output = ReconcileInterrupt>,
{
    let mut pending =
        prune_watcher_state_and_collect_due(desired, state, backend, now, reset_degraded);
    let mut in_flight = tokio::task::JoinSet::new();
    let mut active_cancellations: HashMap<(i64, PathBuf), Arc<AtomicBool>> = HashMap::new();
    let mut interrupt = ReconcileInterrupt::None;

    tokio::pin!(cancel);
    while !pending.is_empty() || !in_flight.is_empty() {
        while in_flight.len() < MAX_CONCURRENT_WATCH_REGISTRATIONS {
            let Some(item) = pending.pop_front() else {
                break;
            };
            let cancel_flag = Arc::new(AtomicBool::new(false));
            active_cancellations.insert(
                (item.library_id, item.path.clone()),
                Arc::clone(&cancel_flag),
            );
            let fut = backend.start_watch_root(
                item.library_id,
                item.path.clone(),
                &item.all_roots,
                Arc::clone(&cancel_flag),
            );
            in_flight.spawn(async move {
                match tokio::time::timeout(root_timeout, fut).await {
                    Ok(attempt) => (item.library_id, item.path, attempt),
                    Err(_) => {
                        cancel_flag.store(true, Ordering::Release);
                        (
                            item.library_id,
                            item.path.clone(),
                            WatchRootAttempt::Failed(FailedWatchRoot {
                                path: item.path,
                                kind: WatchFailureKind::Transient,
                                reason: format!(
                                    "Timed out after {}s registering native watcher",
                                    root_timeout.as_secs()
                                ),
                            }),
                        )
                    }
                }
            });
        }
        if in_flight.is_empty() {
            break;
        }
        tokio::select! {
            biased;
            signal = &mut cancel => {
                interrupt = signal;
                for flag in active_cancellations.values() {
                    flag.store(true, Ordering::Release);
                }
                in_flight.abort_all();
                break;
            }
            Some(joined) = in_flight.join_next() => {
                match joined {
                    Ok((library_id, path, attempt)) => {
                        active_cancellations.remove(&(library_id, path.clone()));
                        apply_watch_root_attempt(
                            library_id,
                            path,
                            attempt,
                            desired,
                            state,
                            backend,
                        );
                    }
                    Err(error) => {
                        warn!(%error, "Watcher registration worker failed");
                    }
                }
            }
        }
    }

    if interrupt == ReconcileInterrupt::None {
        trigger_initial_scans_for_newly_watched(state, backend).await;
    }
    interrupt
}

async fn trigger_initial_scans_for_newly_watched<B: WatchRootBackend>(
    state: &mut WatcherReconcileState,
    backend: &B,
) {
    let pending = std::mem::take(&mut state.pending_initial_scans);
    for library_id in pending {
        let Some(path) = state
            .registered
            .get(&library_id)
            .and_then(|roots| roots.first())
        else {
            state.pending_initial_scans.insert(library_id);
            continue;
        };
        // Native watchers only receive changes made after registration. Queue
        // one reconciliation scan so files written during registration or
        // while a mount was offline are not permanently missed.
        if let Err(error) = backend.trigger_initial_scan(library_id, path.clone()).await {
            warn!("Cannot queue initial real-time scan for library {library_id}: {error}");
        }
    }
}

pub async fn reconcile_library_watchers(
    state: &IndexingService,
    libraries: &[LibraryRow],
    manager: &mut FsWatcherManager,
    registered: &mut std::collections::HashMap<i64, Vec<PathBuf>>,
    initial_reconciliation: bool,
) {
    let desired = desired_library_watches(state, libraries, initial_reconciliation);
    let mut reconcile_state = WatcherReconcileState {
        registered: std::mem::take(registered),
        ..WatcherReconcileState::default()
    };
    let _ = reconcile_watchers_with_backend(
        &desired,
        &mut reconcile_state,
        manager,
        tokio::time::Instant::now(),
        true,
        MOUNT_PROBE_TIMEOUT,
        std::future::pending::<ReconcileInterrupt>(),
    )
    .await;
    *registered = reconcile_state.registered;
}

const OVERDUE_REFRESH_STAGGER_STEP: Duration = Duration::from_secs(15);
const MAX_OVERDUE_REFRESH_STAGGER: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InitialRefreshDelay {
    DueIn(Duration),
    Overdue,
}

fn classify_initial_automatic_refresh(
    now: chrono::DateTime<chrono::Utc>,
    last_scan_at: Option<chrono::DateTime<chrono::Utc>>,
    interval: Duration,
) -> InitialRefreshDelay {
    let Some(last_scan_at) = last_scan_at else {
        return InitialRefreshDelay::DueIn(interval);
    };
    let Ok(elapsed) = now.signed_duration_since(last_scan_at).to_std() else {
        // Future timestamp (clock skew): clamp cleanly to a full interval.
        return InitialRefreshDelay::DueIn(interval);
    };
    match interval.checked_sub(elapsed) {
        Some(remaining) if !remaining.is_zero() => InitialRefreshDelay::DueIn(remaining),
        _ => InitialRefreshDelay::Overdue,
    }
}

fn compute_initial_automatic_refresh_delay(
    now: chrono::DateTime<chrono::Utc>,
    last_scan_at: Option<chrono::DateTime<chrono::Utc>>,
    interval: Duration,
    overdue_slot: usize,
) -> Duration {
    match classify_initial_automatic_refresh(now, last_scan_at, interval) {
        InitialRefreshDelay::DueIn(remaining) => remaining,
        InitialRefreshDelay::Overdue => OVERDUE_REFRESH_STAGGER_STEP
            .saturating_mul(u32::try_from(overdue_slot).unwrap_or(u32::MAX))
            .min(MAX_OVERDUE_REFRESH_STAGGER),
    }
}

pub struct ScheduledLibraryRefresh {
    pub interval_days: u64,
    pub task: tokio::task::JoinHandle<()>,
}

fn reconcile_scheduled_refreshes(
    state: &IndexingService,
    libraries: &[LibraryRow],
    scheduled: &mut std::collections::HashMap<i64, ScheduledLibraryRefresh>,
    shutdown_rx: &watch::Receiver<bool>,
) {
    reconcile_scheduled_refreshes_at(
        &state.indexing.fs_event_tx,
        libraries,
        scheduled,
        shutdown_rx,
        chrono::Utc::now(),
    );
}

fn reconcile_scheduled_refreshes_at(
    fs_event_tx: &mpsc::Sender<FsEvent>,
    libraries: &[LibraryRow],
    scheduled: &mut std::collections::HashMap<i64, ScheduledLibraryRefresh>,
    shutdown_rx: &watch::Receiver<bool>,
    now: chrono::DateTime<chrono::Utc>,
) {
    let desired: BTreeMap<i64, (u64, Option<chrono::DateTime<chrono::Utc>>)> = libraries
        .iter()
        .filter(|library| !library.is_virtual())
        .filter_map(|library| {
            let days = library
                .options
                .get("AutomaticRefreshIntervalDays")
                .and_then(|value| value.as_i64())?;
            let days = u64::try_from(days).ok().filter(|days| *days > 0)?;
            Some((library.id, (days, library.last_scan_at)))
        })
        .collect();

    let existing_ids: Vec<i64> = scheduled.keys().copied().collect();
    for library_id in existing_ids {
        let keep = desired.get(&library_id).is_some_and(|(days, _)| {
            scheduled
                .get(&library_id)
                .is_some_and(|entry| entry.interval_days == *days)
        });
        if !keep && let Some(entry) = scheduled.remove(&library_id) {
            entry.task.abort();
        }
    }

    let mut overdue_slot = 0usize;
    for (library_id, (interval_days, last_scan_at)) in desired {
        if scheduled.contains_key(&library_id) {
            continue;
        }
        let Some(interval_secs) = interval_days.checked_mul(86_400) else {
            warn!("Automatic refresh interval is too large for library {library_id}");
            continue;
        };
        let interval = Duration::from_secs(interval_secs);
        let initial_delay = match classify_initial_automatic_refresh(now, last_scan_at, interval) {
            InitialRefreshDelay::DueIn(remaining) => remaining,
            InitialRefreshDelay::Overdue => {
                let slot = overdue_slot;
                overdue_slot = overdue_slot.saturating_add(1);
                compute_initial_automatic_refresh_delay(now, last_scan_at, interval, slot)
            }
        };
        let event_tx = fs_event_tx.clone();
        let mut task_shutdown_rx = shutdown_rx.clone();
        let first_deadline = if initial_delay.is_zero() {
            None
        } else {
            Some(tokio::time::Instant::now() + initial_delay)
        };
        let task = tokio::spawn(async move {
            let mut next_deadline = first_deadline;
            loop {
                if let Some(deadline) = next_deadline {
                    tokio::select! {
                        _ = wait_for_shutdown(&mut task_shutdown_rx) => break,
                        _ = tokio::time::sleep_until(deadline) => {}
                    }
                } else if *task_shutdown_rx.borrow() {
                    break;
                }
                info!("AutomaticRefresh: triggering scheduled scan for library {library_id}");
                if event_tx
                    .send(FsEvent {
                        library_id: Some(library_id),
                        path: PathBuf::from("/"),
                        kind: emby_core::state::FsEventKind::ManualRefresh,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
                next_deadline = Some(tokio::time::Instant::now() + interval);
            }
        });
        scheduled.insert(
            library_id,
            ScheduledLibraryRefresh {
                interval_days,
                task,
            },
        );
    }
}

#[cfg(test)]
#[path = "tests/watch_registration.rs"]
mod tests;
