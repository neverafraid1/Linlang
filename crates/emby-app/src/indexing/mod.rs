//! Library watcher, scan queue coalescing, reconciliation, and ingestion.

pub mod cloud;
pub mod planner;
mod post_scan;
mod recovery;
pub mod source;

use emby_core::concurrency::{lock_unpoisoned, wait_for_shutdown};
use emby_library::reconcile::{LibraryIndexer, MountUnavailable, RemovalSink, ScanChanges};
use emby_scanner::watcher::{
    FailedWatchRoot, FsWatcherManager, RootWatchOutcome, WatchFailureKind, WatchedRootHandle,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::runtime::{IndexingState, JobRuntime, LibraryEvents, ResourceBudget, ServiceFactory};

/// Resources shared by the watcher, a scan and its post-scan work.
#[derive(Clone)]
pub struct IndexingService {
    pub(crate) db: emby_db::PgPool,
    pub(crate) indexing: IndexingState,
    pub(crate) media_cache: emby_catalog::MediaReadCache,
    pub(crate) ws_broadcast_tx: Arc<tokio::sync::broadcast::Sender<String>>,
    runtime_config: Arc<RuntimeConfigStore>,
    config: Arc<emby_core::config::AppConfig>,
    providers: emby_metadata::provider::ProviderResources,
    jobs: JobRuntime,
    budget: ResourceBudget,
    analysis: crate::analysis::Analysis,
    scraping: emby_scraping::execution::ScrapeService,
    events: LibraryEvents,
}
impl ServiceFactory {
    pub fn indexer(&self) -> IndexingService {
        IndexingService {
            db: self.db.clone(),
            indexing: self.indexing.clone(),
            media_cache: self.media_cache.clone(),
            ws_broadcast_tx: self.ws_broadcast_tx.clone(),
            runtime_config: self.runtime_config.clone(),
            config: self.config.clone(),
            providers: self.providers.clone(),
            jobs: self.jobs.clone(),
            budget: self.budget.clone(),
            analysis: self.analysis(),
            scraping: self.scraping(),
            events: self.library_events(),
        }
    }
}
use crate::artifacts::remove_version_caches;
use crate::runtime::RuntimeConfig;
use crate::runtime::RuntimeConfigStore;
use crate::runtime::ScanDeleteSettings;
use emby_core::library_options::effective_library_options;
use emby_core::settings::EnhancementConfig;
use emby_core::state::{DebouncedFsEvent, FsEvent, FsEventKind, PathProtectionHandle};
use emby_db::models::LibraryRow;
use emby_db::repo::{items, libraries};
use emby_library::realtime::{
    PathMissingOutcome, PendingRename, RealtimeDeleteProtection, RenameAction,
};
use emby_metadata::provider::ProviderBundle;
use emby_scanner::scanner::ScanTarget;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::workers::{
    DeletedMediaEvent, MAX_LIBRARY_CHANGED_ITEM_IDS, broadcast_library_changed,
    flush_deleted_media_events, record_deleted_media_event, start_deleted_media_refresher,
};
use emby_core::library_options::library_option_bool;
use emby_library::hierarchy::*;
use emby_library::mount::*;
use emby_library::targets::*;

use emby_scraping::queue::*;

use emby_library::ingestion::{ScanIngestion, is_directory_container};
use planner::Planner;

pub async fn ensure_delete_settings(state: &IndexingService) -> bool {
    recover_delete_settings(
        &state.runtime_config,
        emby_db::repo::settings::get_values(&state.db, &ScanDeleteSettings::KEYS),
    )
    .await
}

/// The read future is only polled after taking the same lock as administrative
/// updates. Readers of unrelated settings remain free during database I/O.
pub async fn recover_delete_settings(
    runtime: &RuntimeConfigStore,
    read: impl Future<Output = emby_db::DbResult<HashMap<String, String>>>,
) -> bool {
    if runtime.read().await.delete_settings_ready {
        return true;
    }
    let _update = runtime.lock_updates().await;
    if runtime.read().await.delete_settings_ready {
        return true;
    }
    match read
        .await
        .map_err(crate::AppError::from)
        .and_then(|settings| ScanDeleteSettings::from_settings(&settings).map_err(Into::into))
    {
        Ok(policy) => {
            let mut rt = runtime.write().await;
            policy.publish(&mut rt);
            drop(rt);
            info!("Loaded persisted scanner deletion protection");
            true
        }
        Err(error) => {
            error!(%error, "Cannot load scanner deletion protection, deletions remain suspended");
            false
        }
    }
}

pub struct ServerScanHandle {
    pending: Arc<tokio::sync::Mutex<PendingScanQueue>>,
    notify: Arc<tokio::sync::Notify>,
}

impl crate::tasks::ScanHandle for ServerScanHandle {
    fn refresh_library(
        &self,
        mut cancel_rx: watch::Receiver<bool>,
    ) -> futures_util::future::BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            if *cancel_rx.borrow() {
                return Ok(());
            }
            let (completion, mut result) = oneshot::channel();
            let token = Arc::new(());
            let refresh = ScheduledRefresh {
                cancel_rx: cancel_rx.clone(),
                completion,
            };
            queue_scan_request_with_token(&self.pending, None, Some((refresh, Arc::clone(&token))))
                .await;
            self.notify.notify_one();

            tokio::select! {
                biased;
                outcome = &mut result => {
                    outcome.map_err(|_| "Library scan worker stopped".to_string())?
                }
                changed = async { cancel_rx.wait_for(|&cancelled| cancelled).await.is_ok() } => {
                    if changed && cancel_queued_refresh(&self.pending, &token).await {
                        return Ok(());
                    }
                    result
                        .await
                        .map_err(|_| "Library scan worker stopped".to_string())?
                }
            }
        })
    }
}

/// Return the shutdown handles and a port into the shared scan queue.
pub async fn start_fs_watcher(
    fs_event_rx: mpsc::Receiver<FsEvent>,
    app_state: IndexingService,
    mount_protection: SharedMountProtection,
    shutdown_rx: watch::Receiver<bool>,
) -> ([(&'static str, JoinHandle<()>); 5], ServerScanHandle) {
    let debounce_secs = emby_core::config::DEFAULT_FS_WATCHER_DEBOUNCE_SECS;
    let fs_event_buffer = emby_core::config::DEFAULT_FS_WATCHER_CHANNEL_BUFFER;
    let (watcher_tx, watcher_rx) = mpsc::channel(fs_event_buffer.max(1));
    let (debounced_tx, debounced_rx) = mpsc::channel::<DebouncedFsEvent>(fs_event_buffer.max(1));
    let (deleted_media_tx, deleted_media_rx) =
        mpsc::channel::<DeletedMediaEvent>(fs_event_buffer.max(1));
    let deleted_media_handle = start_deleted_media_refresher(deleted_media_rx, app_state.clone());

    let path_protection = with_mount_protection(&mount_protection, |g| g.path_protection());
    let path_protection_for_debounce = path_protection.clone();
    let mut debounce_shutdown = shutdown_rx.clone();
    let mut jobs_shutdown = app_state.jobs.subscribe_job_shutdown();
    let events_jobs_shutdown = jobs_shutdown.clone();
    let debounce = tokio::spawn(async move {
        let duration = Duration::from_secs(debounce_secs);
        emby_scanner::watcher::run_debounce_loop_with_protection(
            fs_event_rx,
            watcher_rx,
            debounced_tx,
            duration,
            duration.saturating_mul(4),
            fs_event_buffer,
            path_protection_for_debounce,
            async {
                tokio::select! {
                    _ = wait_for_shutdown(&mut debounce_shutdown) => (),
                    _ = wait_for_shutdown(&mut jobs_shutdown) => (),
                }
            },
        )
        .await;
    });

    // Keep receiving while scans run. Pending requests are coalesced per library,
    // which bounds event storms and prevents concurrent scans racing in DB.
    let pending_scans = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
    let scan_notify = Arc::new(tokio::sync::Notify::new());
    let (events_done, events_drained) = oneshot::channel();
    let event_router_ctx = EventRouterContext {
        state: app_state.clone(),
        pending_scans: Arc::clone(&pending_scans),
        scan_notify: Arc::clone(&scan_notify),
        deleted_media_tx,
        mount_protection: Arc::clone(&mount_protection),
        rename_handoffs: Arc::new(std::sync::Mutex::new(RenameHandoffStore::default())),
        shutdown_rx: shutdown_rx.clone(),
        jobs_shutdown_rx: events_jobs_shutdown,
    };
    let events = tokio::spawn(run_fs_event_router(
        debounced_rx,
        event_router_ctx,
        events_done,
    ));

    let scan_handle = ServerScanHandle {
        pending: Arc::clone(&pending_scans),
        notify: Arc::clone(&scan_notify),
    };
    let state_for_scan = app_state.clone();
    let scan_dispatcher_handle = tokio::spawn(run_scan_dispatcher(
        state_for_scan,
        pending_scans,
        scan_notify,
        mount_protection,
        events_drained,
        shutdown_rx.clone(),
    ));

    // ── 注册实际的文件系统监听（事件驱动，库配置变更时立即刷新）──
    let watcher = tokio::spawn(run_library_watcher_loop(
        app_state,
        watcher_tx,
        path_protection,
        shutdown_rx,
    ));

    info!("Filesystem watcher started (debounce: {debounce_secs}s)");
    (
        [
            ("fs_watcher", watcher),
            ("fs_debounce", debounce),
            ("fs_events", events),
            ("deleted_media_refresher", deleted_media_handle),
            ("library_scan_dispatcher", scan_dispatcher_handle),
        ],
        scan_handle,
    )
}

async fn run_library_watcher_loop(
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
    loop {
        if *watcher_shutdown_rx.borrow() {
            break;
        }
        // Enable the notification listener before querying PostgreSQL so a
        // concurrent library update cannot be missed between the read and wait.
        let notified = watcher_state.indexing.library_watchers_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let (interrupt, db_retry) = match libraries::get_all(&watcher_state.db).await {
            Ok(libraries) => {
                reconcile_scheduled_refreshes(
                    &watcher_state,
                    &libraries,
                    &mut scheduled_refreshes,
                    &watcher_shutdown_rx,
                );
                let mut cancel_shutdown = watcher_shutdown_rx.clone();
                let desired =
                    desired_library_watches(&watcher_state, &libraries, initial_reconciliation);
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
                            _ = wait_for_shutdown(&mut cancel_shutdown) => ReconcileInterrupt::Shutdown,
                            _ = notified.as_mut() => ReconcileInterrupt::Reload,
                        }
                    },
                )
                .await;
                initial_reconciliation = false;
                reset_degraded = false;
                (interrupt, false)
            }
            Err(error) => {
                warn!("Cannot reconcile library watchers and refresh schedules: {error}");
                (ReconcileInterrupt::None, true)
            }
        };
        match interrupt {
            ReconcileInterrupt::Shutdown => break,
            ReconcileInterrupt::Reload => {
                reset_degraded = true;
                continue;
            }
            ReconcileInterrupt::None => {}
        }
        let retry_deadline = if db_retry {
            Some(tokio::time::Instant::now() + WATCH_RETRY_BASE_BACKOFF)
        } else {
            reconcile_state.next_retry_at()
        };
        tokio::select! {
            _ = wait_for_shutdown(&mut watcher_shutdown_rx) => break,
            _ = &mut notified => {
                reset_degraded = true;
            }
            _ = async {
                if let Some(deadline) = retry_deadline {
                    tokio::time::sleep_until(deadline).await;
                }
            }, if retry_deadline.is_some() => {}
        }
    }
    for (_, entry) in scheduled_refreshes.drain() {
        let _ = entry.task.await;
    }
}

const MAX_CONCURRENT_WATCH_REGISTRATIONS: usize = 4;
const WATCH_RETRY_BASE_BACKOFF: Duration = Duration::from_secs(5);
const WATCH_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReconcileInterrupt {
    None,
    Reload,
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
        let mut paths = Vec::new();
        for path in configured_library_root_paths(&library.paths) {
            if !paths.contains(&path) {
                paths.push(path);
            }
        }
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
            state.degraded_roots.remove(&(library_id, path));
            sync_registered_roots(state, backend, library_id);
            if let Some(spec) = desired.get(&library_id) {
                if !spec.suppress_initial_scan {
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
        trigger_initial_scans_for_newly_watched(desired, state, backend).await;
    }
    interrupt
}

async fn trigger_initial_scans_for_newly_watched<B: WatchRootBackend>(
    desired: &BTreeMap<i64, DesiredLibraryWatch>,
    state: &mut WatcherReconcileState,
    backend: &B,
) {
    let pending = std::mem::take(&mut state.pending_initial_scans);
    for library_id in pending {
        let Some(spec) = desired.get(&library_id) else {
            continue;
        };
        let Some(path) = state
            .registered
            .get(&library_id)
            .and_then(|roots| roots.first())
        else {
            if !spec.suppress_initial_scan {
                state.pending_initial_scans.insert(library_id);
            }
            continue;
        };
        // Native watchers only receive changes made after registration. Queue
        // one reconciliation scan so files written during registration or
        // while a mount was offline are not permanently missed.
        if !spec.suppress_initial_scan
            && let Err(error) = backend.trigger_initial_scan(library_id, path.clone()).await
        {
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

pub const MAX_INCREMENTAL_SCAN_PATHS: usize = 64;
pub const MAX_PENDING_INCREMENTAL_BATCHES_PER_LIBRARY: usize = 32;
pub const MAX_TOTAL_PENDING_INCREMENTAL_BATCHES: usize = 128;
const MAX_TRACKED_CHANGED_SIDECARS: usize = 16_384;

type InterruptedScans = HashMap<Option<i64>, HashSet<PathBuf>>;

fn merge_interrupted(target: &mut InterruptedScans, incoming: InterruptedScans) {
    for (id, paths) in incoming {
        extend_changed_sidecars_bounded(target.entry(id).or_default(), paths);
    }
}

const SHUTDOWN_SCAN_WORKER_STOPPED_ERR: &str = "Library scan worker stopped during server shutdown";

async fn close_scan_queue(
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
) -> InterruptedScans {
    let mut interrupted = InterruptedScans::new();
    let drained = {
        let mut queue = pending_scans.lock().await;
        queue.close();
        queue.drain_all_ordered()
    };
    for (library_id, requests) in drained {
        for unstarted in requests {
            if unstarted.has_non_scheduled_work {
                extend_changed_sidecars_bounded(
                    interrupted.entry(library_id).or_default(),
                    unstarted.changed_sidecars,
                );
            }
            let err = Err(SHUTDOWN_SCAN_WORKER_STOPPED_ERR.to_string());
            if let Some(refresh) = unstarted.refresh {
                let _ = refresh.completion.send(err);
            }
        }
    }
    interrupted
}

async fn run_scan_dispatcher(
    state: IndexingService,
    pending_scans: Arc<tokio::sync::Mutex<PendingScanQueue>>,
    scan_notify: Arc<tokio::sync::Notify>,
    mount_protection: SharedMountProtection,
    events_drained: oneshot::Receiver<InterruptedScans>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut active = HashMap::new();
    let mut jobs_shutdown = state.jobs.subscribe_job_shutdown();
    recovery::restore_interrupted(&state.db, &pending_scans).await;
    let mut active_tasks = tokio::task::JoinSet::new();
    loop {
        if *shutdown_rx.borrow() || *jobs_shutdown.borrow() {
            break;
        }
        let notified = scan_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        while let Some(mut request) = take_next_runnable_scan_request(&pending_scans, &active).await
        {
            let target = request.library_id;
            let task_state = state.clone();
            let task_protection = Arc::clone(&mount_protection);
            let task = active_tasks.spawn(async move {
                process_scan_request(&task_state, &mut request, &task_protection).await;
                request
            });
            active.insert(target, task.id());
        }

        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown_rx) => break,
            _ = wait_for_shutdown(&mut jobs_shutdown) => break,
            Some(joined) = active_tasks.join_next(), if !active_tasks.is_empty() => {
                match joined {
                    Ok(request) => { active.remove(&request.library_id); }
                    Err(error) => {
                        active.retain(|_, task| *task != error.id());
                        error!(%error, "Library scan task panicked or was cancelled");
                    }
                }
            }
            _ = &mut notified => {}
        }
    }
    finish_scan_dispatcher(&state.db, &pending_scans, events_drained, active_tasks).await;
}

// Job cancellation precedes worker shutdown. Account for both debounce
// inputs before closing the queue and settling pending scheduled work.
async fn finish_scan_dispatcher(
    db: &emby_db::PgPool,
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
    events_drained: oneshot::Receiver<InterruptedScans>,
    mut active_tasks: tokio::task::JoinSet<ScanRequest>,
) {
    let mut interrupted = close_after_events(pending_scans, events_drained).await;
    // Reclaim the original request after cooperative cancellation. The
    // discovery pass may already have finished while artwork is still pending.
    while let Some(joined) = active_tasks.join_next().await {
        match joined {
            Ok(request) if request.has_non_scheduled_work => {
                extend_changed_sidecars_bounded(
                    interrupted.entry(request.library_id).or_default(),
                    request.changed_sidecars,
                );
            }
            Ok(_) => {}
            Err(error) => {
                warn!(%error, "Active library scan task ended with error during shutdown")
            }
        }
    }
    if let Err(error) = recovery::record_interrupted(db, interrupted).await {
        error!(%error, "Cannot save interrupted scans");
    }
}

async fn close_after_events(
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
    events_drained: oneshot::Receiver<InterruptedScans>,
) -> InterruptedScans {
    let drained = events_drained.await;
    let mut interrupted = close_scan_queue(pending_scans).await;
    match drained {
        Ok(libraries) => merge_interrupted(&mut interrupted, libraries),
        Err(error) => error!(%error, "Library event worker ended before draining"),
    }
    interrupted
}

pub struct ScheduledRefresh {
    pub cancel_rx: watch::Receiver<bool>,
    pub completion: oneshot::Sender<Result<(), String>>,
}

async fn process_scan_request(
    state: &IndexingService,
    request: &mut ScanRequest,
    mount_protection: &SharedMountProtection,
) {
    let outcome = if request
        .library_id
        .is_some_and(|id| state.indexing.is_library_import_active(id))
    {
        Err("Library scan rejected because an Emby import is in progress".to_string())
    } else {
        dispatch_scan(
            request.refresh.take(),
            request.has_non_scheduled_work,
            |cancel_rx| {
                run_library_scan_with_sidecars(
                    state,
                    request.library_id,
                    request
                        .incremental_paths
                        .as_ref()
                        .map(|paths| IncrementalScan {
                            paths,
                            collapsed: request.collapsed,
                        }),
                    Some(&request.changed_sidecars),
                    request.manual_metadata_refresh,
                    false,
                    false,
                    cancel_rx,
                    Some(mount_protection),
                )
            },
        )
        .await
    };
    if let Err(error) = &outcome {
        warn!("Library scan failed: {error}");
    }
}

async fn dispatch_scan<F>(
    refresh: Option<ScheduledRefresh>,
    has_non_scheduled_work: bool,
    run: impl FnOnce(Option<watch::Receiver<bool>>) -> F,
) -> Result<(), String>
where
    F: std::future::Future<Output = anyhow::Result<()>>,
{
    // Pre-start check: if an exclusive scheduled refresh was already cancelled
    // or abandoned before polling begins, never start or poll the scan.
    if !has_non_scheduled_work
        && refresh
            .as_ref()
            .is_some_and(|r| r.completion.is_closed() || *r.cancel_rx.borrow())
    {
        if let Some(refresh) = refresh {
            let _ = refresh.completion.send(Ok(()));
        }
        return Ok(());
    }

    // Shared work must also ignore cooperative scheduled-task cancellation inside
    // the scanner so coalesced filesystem changes still finish scanning.
    let cancel_rx = refresh
        .as_ref()
        .filter(|_| !has_non_scheduled_work)
        .map(|refresh| refresh.cancel_rx.clone());

    // Once started, always run the scan to its cooperative cancellation
    // checkpoint (completing in-flight DB transactions & PostScan JoinSet drain)
    // instead of dropping mid-flight if `completion.closed()` fires.
    let outcome = run(cancel_rx).await.map_err(|error| error.to_string());
    if let Some(refresh) = refresh {
        let _ = refresh.completion.send(outcome.clone());
    }
    outcome
}

#[derive(Default)]
pub struct PendingScan {
    pub refresh: Option<ScheduledRefresh>,
    refresh_token: Option<Arc<()>>,
    has_non_scheduled_work: bool,
    collapsed: bool,
    pub manual_metadata_refresh: bool,
    pub incremental_paths: Vec<PathBuf>,
    pub changed_sidecars: std::collections::HashSet<PathBuf>,
    pub full_scan: bool,
}

impl PendingScan {
    fn merge_work(&mut self, refresh: Option<ScheduledRefresh>, token: Option<Arc<()>>) {
        self.has_non_scheduled_work |= refresh.is_none();
        if let Some(new_refresh) = refresh {
            self.refresh = Some(new_refresh);
            self.refresh_token = token;
        } else if self
            .refresh
            .as_ref()
            .is_some_and(|existing| existing.completion.is_closed())
        {
            self.refresh = None;
            self.refresh_token = None;
        }
    }
}

pub struct PendingScanQueue {
    requests: std::collections::HashMap<Option<i64>, std::collections::VecDeque<PendingScan>>,
    fifo_order: std::collections::VecDeque<i64>,
    max_batches_per_library: usize,
    max_total_batches: usize,
    dropped_overflow_paths: usize,
    closed: bool,
}

impl Default for PendingScanQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl PendingScanQueue {
    pub fn new() -> Self {
        Self::with_limits(
            MAX_PENDING_INCREMENTAL_BATCHES_PER_LIBRARY,
            MAX_TOTAL_PENDING_INCREMENTAL_BATCHES,
        )
    }

    pub(crate) fn with_limits(max_batches_per_library: usize, max_total_batches: usize) -> Self {
        let per_lib = max_batches_per_library.max(1);
        let total = max_total_batches.max(per_lib);
        Self {
            requests: HashMap::new(),
            fifo_order: std::collections::VecDeque::new(),
            max_batches_per_library: per_lib,
            max_total_batches: total,
            dropped_overflow_paths: 0,
            closed: false,
        }
    }

    fn total_incremental_batches(&self) -> usize {
        self.requests
            .values()
            .flat_map(|queue| queue.iter())
            .filter(|request| !request.full_scan)
            .count()
    }

    #[cfg(test)]
    fn dropped_overflow_paths(&self) -> usize {
        self.dropped_overflow_paths
    }

    fn queue_for(&mut self, library: Option<i64>) -> &mut std::collections::VecDeque<PendingScan> {
        if let Some(id) = library {
            self.record_library_queued(id);
        }
        self.requests.entry(library).or_default()
    }

    fn record_library_queued(&mut self, library_id: i64) {
        if !self.fifo_order.contains(&library_id) {
            self.fifo_order.push_back(library_id);
        }
    }

    fn is_closed(&self) -> bool {
        self.closed
    }

    fn close(&mut self) {
        self.closed = true;
    }

    /// Coordinate cancellation atomically under the pending queue mutex:
    /// - Queued exclusive refresh -> removes it completely and returns `true`.
    /// - Queued coalesced refresh -> detaches the waiter while keeping shared
    ///   filesystem work intact and returns `true`.
    /// - Already popped by `take_next_runnable_scan_request` -> returns `false`.
    fn cancel_queued_refresh(&mut self, token: &Arc<()>) -> bool {
        let found = self.requests.iter().find_map(|(&key, queue)| {
            queue
                .iter()
                .position(|entry| {
                    entry
                        .refresh_token
                        .as_ref()
                        .is_some_and(|existing| Arc::ptr_eq(existing, token))
                })
                .map(|idx| (key, idx))
        });
        let Some((key, idx)) = found else {
            return false;
        };
        let Some(queue) = self.requests.get_mut(&key) else {
            return false;
        };
        if queue[idx].has_non_scheduled_work {
            queue[idx].refresh = None;
            queue[idx].refresh_token = None;
        } else {
            queue.remove(idx);
            if queue.is_empty() {
                self.requests.remove(&key);
                if let Some(lib_id) = key {
                    self.fifo_order.retain(|id| *id != lib_id);
                }
            }
        }
        true
    }

    fn record_overflow_drop(&mut self, library_id: i64, count: usize) {
        let prev = self.dropped_overflow_paths;
        self.dropped_overflow_paths = self.dropped_overflow_paths.saturating_add(count);
        if prev == 0 || self.dropped_overflow_paths / 1024 > prev / 1024 {
            warn!(
                library_id,
                dropped = self.dropped_overflow_paths,
                max_per_library = self.max_batches_per_library,
                max_total = self.max_total_batches,
                "Pending incremental scan queue reached hard capacity; retaining bounded targeted batches without escalating to a full scan"
            );
        }
    }

    fn drain_all_ordered(&mut self) -> Vec<(Option<i64>, std::collections::VecDeque<PendingScan>)> {
        let mut drained = Vec::with_capacity(self.requests.len());
        if let Some(global) = self.requests.remove(&None) {
            drained.push((None, global));
        }
        while let Some(lib_id) = self.fifo_order.pop_front() {
            if let Some(queue) = self.requests.remove(&Some(lib_id)) {
                drained.push((Some(lib_id), queue));
            }
        }
        drained.extend(self.requests.drain());
        drained
    }

    fn pop_next_runnable_library(
        &mut self,
        active_libraries: &HashMap<Option<i64>, tokio::task::Id>,
    ) -> Option<i64> {
        let mut idx = 0;
        while idx < self.fifo_order.len() {
            let candidate = self.fifo_order[idx];
            if !self.requests.contains_key(&Some(candidate)) {
                self.fifo_order.remove(idx);
                continue;
            }
            if !active_libraries.contains_key(&Some(candidate)) {
                return self.fifo_order.remove(idx);
            }
            idx += 1;
        }
        None
    }
}

async fn cancel_queued_refresh(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    token: &Arc<()>,
) -> bool {
    pending.lock().await.cancel_queued_refresh(token)
}

pub struct ScanRequest {
    pub library_id: Option<i64>,
    pub refresh: Option<ScheduledRefresh>,
    has_non_scheduled_work: bool,
    collapsed: bool,
    pub manual_metadata_refresh: bool,
    pub incremental_paths: Option<std::collections::HashSet<PathBuf>>,
    pub changed_sidecars: std::collections::HashSet<PathBuf>,
}

fn is_trackable_changed_sidecar(path: &Path) -> bool {
    emby_scanner::formats::is_nfo_file(path) || emby_scanner::formats::is_image_file(path)
}

fn record_changed_sidecar_bounded(changed_sidecars: &mut HashSet<PathBuf>, path: &Path) {
    if is_trackable_changed_sidecar(path) && changed_sidecars.len() < MAX_TRACKED_CHANGED_SIDECARS {
        changed_sidecars.insert(path.to_path_buf());
    }
}

fn extend_changed_sidecars_bounded(
    target: &mut HashSet<PathBuf>,
    incoming: impl IntoIterator<Item = PathBuf>,
) {
    for sidecar in incoming {
        if target.len() >= MAX_TRACKED_CHANGED_SIDECARS {
            break;
        }
        target.insert(sidecar);
    }
}

fn collapse_exact_incremental_dirs(paths: &mut Vec<PathBuf>) -> Vec<PathBuf> {
    let mut seen = HashSet::with_capacity(paths.len());
    paths
        .drain(..)
        .map(|p| collapse_incremental_target_dir(&p))
        .filter(|dir| seen.insert(dir.clone()))
        .collect()
}

fn partition_sidecars_for_chunk(
    all_sidecars: &HashSet<PathBuf>,
    chunk_dirs: &[PathBuf],
    all_collapsed_dirs: &HashSet<PathBuf>,
) -> HashSet<PathBuf> {
    if all_sidecars.is_empty() {
        return HashSet::new();
    }
    let chunk_set: HashSet<&Path> = chunk_dirs.iter().map(PathBuf::as_path).collect();
    all_sidecars
        .iter()
        .filter(|sidecar| {
            let parent_dir = collapse_incremental_target_dir(sidecar);
            if all_collapsed_dirs.contains(&parent_dir) {
                chunk_set.contains(parent_dir.as_path())
            } else {
                chunk_dirs
                    .iter()
                    .any(|dir| sidecar.starts_with(dir) || parent_dir.starts_with(dir))
            }
        })
        .cloned()
        .collect()
}

pub async fn queue_scan_request(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: Option<i64>,
    refresh: Option<ScheduledRefresh>,
) {
    queue_scan_request_with_path(pending, library_id, refresh, None).await;
}

async fn queue_scan_request_with_token(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: Option<i64>,
    refresh: Option<(ScheduledRefresh, Arc<()>)>,
) {
    let (refresh, token) = match refresh {
        Some((refresh, token)) => (Some(refresh), Some(token)),
        None => (None, None),
    };
    queue_scan_request_inner(pending, library_id, refresh, token, None, false).await;
}

pub async fn queue_incremental_scan_request(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: i64,
    path: PathBuf,
) {
    queue_scan_request_with_path(pending, Some(library_id), None, Some(path)).await;
}

pub async fn queue_manual_directory_refresh_request(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: i64,
    dir: PathBuf,
) {
    queue_scan_request_inner(pending, Some(library_id), None, None, Some(dir), true).await;
}

fn coalesce_full_scan(
    requests: impl IntoIterator<Item = PendingScan>,
    refresh: Option<ScheduledRefresh>,
    token: Option<Arc<()>>,
) -> PendingScan {
    let mut merged = PendingScan {
        full_scan: true,
        ..PendingScan::default()
    };
    for request in requests {
        merged.has_non_scheduled_work |= request.has_non_scheduled_work;
        if merged.refresh.is_none() && request.refresh.is_some() {
            merged.refresh = request.refresh;
            merged.refresh_token = request.refresh_token;
        }
        extend_changed_sidecars_bounded(&mut merged.changed_sidecars, request.changed_sidecars);
    }
    merged.merge_work(refresh, token);
    merged
}

fn batch_covers_path(batch: &PendingScan, path: &Path, collapsed_dir: &Path) -> bool {
    batch.incremental_paths.iter().any(|existing| {
        existing == path || (batch.collapsed && existing.as_path() == collapsed_dir)
    })
}

#[allow(clippy::too_many_arguments)]
fn append_collapsed_tail_path(
    requests: &mut std::collections::VecDeque<PendingScan>,
    max_per_lib: usize,
    max_total: usize,
    total_batches: usize,
    refresh: Option<ScheduledRefresh>,
    token: Option<Arc<()>>,
    path: PathBuf,
    collapsed_dir: PathBuf,
) -> usize {
    let can_append = requests.len() < max_per_lib && total_batches < max_total;
    let Some(request) = requests.back_mut() else {
        return 0;
    };
    if request.incremental_paths.len() < MAX_INCREMENTAL_SCAN_PATHS {
        request.merge_work(refresh, token);
        record_changed_sidecar_bounded(&mut request.changed_sidecars, &path);
        request.incremental_paths.push(collapsed_dir);
        return 0;
    }
    if can_append {
        let mut next = PendingScan {
            collapsed: true,
            incremental_paths: vec![collapsed_dir],
            ..PendingScan::default()
        };
        next.merge_work(refresh, token);
        record_changed_sidecar_bounded(&mut next.changed_sidecars, &path);
        requests.push_back(next);
        return 0;
    }
    if refresh.is_some() {
        request.merge_work(refresh, token);
    }
    1
}

fn split_collapsed_incremental_batch(
    requests: &mut std::collections::VecDeque<PendingScan>,
    max_per_lib: usize,
    max_total: usize,
    total_batches: &mut usize,
) -> usize {
    let (all_sidecars, collapsed_dirs) = {
        let Some(request) = requests.back_mut() else {
            return 0;
        };
        request.collapsed = true;
        let collapsed_dirs = collapse_exact_incremental_dirs(&mut request.incremental_paths);
        if collapsed_dirs.len() <= MAX_INCREMENTAL_SCAN_PATHS {
            request.incremental_paths = collapsed_dirs;
            return 0;
        }
        (
            std::mem::take(&mut request.changed_sidecars),
            collapsed_dirs,
        )
    };

    let all_collapsed_set: HashSet<PathBuf> = collapsed_dirs.iter().cloned().collect();
    let mut chunks = collapsed_dirs.chunks(MAX_INCREMENTAL_SCAN_PATHS);
    if let (Some(first_chunk), Some(request)) = (chunks.next(), requests.back_mut()) {
        request.changed_sidecars =
            partition_sidecars_for_chunk(&all_sidecars, first_chunk, &all_collapsed_set);
        request.incremental_paths.extend_from_slice(first_chunk);
    }

    let mut dropped = 0usize;
    let mut extra_batches = Vec::new();
    let current_lib_batches = requests.len();
    for extra_chunk in chunks {
        if current_lib_batches + extra_batches.len() < max_per_lib && *total_batches < max_total {
            *total_batches += 1;
            extra_batches.push(PendingScan {
                has_non_scheduled_work: true,
                collapsed: true,
                incremental_paths: extra_chunk.to_vec(),
                changed_sidecars: partition_sidecars_for_chunk(
                    &all_sidecars,
                    extra_chunk,
                    &all_collapsed_set,
                ),
                ..PendingScan::default()
            });
        } else {
            dropped = dropped.saturating_add(extra_chunk.len());
        }
    }
    requests.extend(extra_batches);
    dropped
}

fn enqueue_library_incremental_path(
    queue: &mut PendingScanQueue,
    library_id: i64,
    refresh: Option<ScheduledRefresh>,
    token: Option<Arc<()>>,
    path: PathBuf,
) {
    let max_per_lib = queue.max_batches_per_library;
    let max_total = queue.max_total_batches;
    let mut total_batches = queue.total_incremental_batches();
    let collapsed_dir = collapse_incremental_target_dir(&path);
    let mut refresh = refresh;

    let overflow_dropped = {
        let requests = queue.queue_for(Some(library_id));
        if let Some(full) = requests.iter_mut().find(|entry| entry.full_scan) {
            full.merge_work(refresh, token);
            record_changed_sidecar_bounded(&mut full.changed_sidecars, &path);
            return;
        }
        // Cross-batch deduplication: check ALL pending batches for this library
        // (not only the tail batch) and attach sidecars to the owning batch.
        if let Some(existing_batch) = requests
            .iter_mut()
            .find(|batch| batch_covers_path(batch, &path, &collapsed_dir))
        {
            existing_batch.merge_work(refresh, token);
            record_changed_sidecar_bounded(&mut existing_batch.changed_sidecars, &path);
            return;
        }
        let tail_is_manual_dir = requests
            .back()
            .is_some_and(|request| request.manual_metadata_refresh);
        if requests.is_empty() || tail_is_manual_dir {
            if requests.len() >= max_per_lib || total_batches >= max_total {
                if let Some(refresh) = refresh.take() {
                    let _ = refresh.completion.send(Ok(()));
                }
                1
            } else {
                requests.push_back(PendingScan::default());
                total_batches += 1;
                0
            }
        } else {
            0
        }
    };

    let overflow_dropped = if overflow_dropped > 0 {
        overflow_dropped
    } else {
        let requests = queue.queue_for(Some(library_id));
        let tail_is_collapsed = requests.back().is_some_and(|request| request.collapsed);
        if tail_is_collapsed {
            append_collapsed_tail_path(
                requests,
                max_per_lib,
                max_total,
                total_batches,
                refresh,
                token,
                path,
                collapsed_dir,
            )
        } else if let Some(request) = requests.back_mut() {
            request.merge_work(refresh, token);
            record_changed_sidecar_bounded(&mut request.changed_sidecars, &path);
            request.incremental_paths.push(path);
            if request.incremental_paths.len() > MAX_INCREMENTAL_SCAN_PATHS {
                split_collapsed_incremental_batch(
                    requests,
                    max_per_lib,
                    max_total,
                    &mut total_batches,
                )
            } else {
                0
            }
        } else {
            0
        }
    };

    if overflow_dropped > 0 {
        if queue
            .requests
            .get(&Some(library_id))
            .is_some_and(std::collections::VecDeque::is_empty)
        {
            queue.requests.remove(&Some(library_id));
            queue.fifo_order.retain(|id| *id != library_id);
        }
        queue.record_overflow_drop(library_id, overflow_dropped);
    }
}

fn enqueue_library_manual_directory_refresh(
    queue: &mut PendingScanQueue,
    library_id: i64,
    refresh: Option<ScheduledRefresh>,
    token: Option<Arc<()>>,
    dir: PathBuf,
) {
    let max_per_lib = queue.max_batches_per_library;
    let max_total = queue.max_total_batches;
    let total_batches = queue.total_incremental_batches();
    let mut refresh = refresh;

    let overflow_dropped = {
        let requests = queue.queue_for(Some(library_id));
        if let Some(full) = requests.iter_mut().find(|entry| entry.full_scan) {
            full.merge_work(refresh, token);
            return;
        }
        if let Some(existing_batch) = requests.iter_mut().find(|batch| {
            batch.manual_metadata_refresh
                && !batch.collapsed
                && batch
                    .incremental_paths
                    .iter()
                    .any(|existing| existing == &dir || dir.starts_with(existing))
        }) {
            existing_batch.merge_work(refresh, token);
            return;
        }
        if let Some(tail) = requests.back_mut()
            && tail.manual_metadata_refresh
            && !tail.collapsed
            && tail.incremental_paths.len() < MAX_INCREMENTAL_SCAN_PATHS
        {
            tail.merge_work(refresh, token);
            tail.incremental_paths.push(dir);
            return;
        }
        if requests.len() < max_per_lib && total_batches < max_total {
            let mut next = PendingScan {
                manual_metadata_refresh: true,
                incremental_paths: vec![dir],
                ..PendingScan::default()
            };
            next.merge_work(refresh, token);
            requests.push_back(next);
            0
        } else {
            if let Some(refresh) = refresh.take() {
                let _ = refresh.completion.send(Ok(()));
            }
            1
        }
    };

    if overflow_dropped > 0 {
        if queue
            .requests
            .get(&Some(library_id))
            .is_some_and(std::collections::VecDeque::is_empty)
        {
            queue.requests.remove(&Some(library_id));
            queue.fifo_order.retain(|id| *id != library_id);
        }
        queue.record_overflow_drop(library_id, overflow_dropped);
    }
}

pub async fn queue_scan_request_with_path(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: Option<i64>,
    refresh: Option<ScheduledRefresh>,
    incremental_path: Option<PathBuf>,
) {
    queue_scan_request_inner(pending, library_id, refresh, None, incremental_path, false).await;
}

async fn queue_scan_request_inner(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: Option<i64>,
    refresh: Option<ScheduledRefresh>,
    token: Option<Arc<()>>,
    incremental_path: Option<PathBuf>,
    manual_metadata_refresh: bool,
) -> bool {
    let mut pending = pending.lock().await;
    if pending.is_closed() {
        if let Some(refresh) = refresh {
            let _ = refresh
                .completion
                .send(Err(SHUTDOWN_SCAN_WORKER_STOPPED_ERR.to_string()));
        }
        return false;
    }
    if refresh.as_ref().is_some_and(|r| r.completion.is_closed()) {
        return true;
    }
    let Some(lib_id) = library_id else {
        let mut merged = coalesce_full_scan(
            pending
                .drain_all_ordered()
                .into_iter()
                .flat_map(|(_, requests)| requests),
            refresh,
            token,
        );
        if let Some(path) = incremental_path.as_deref() {
            record_changed_sidecar_bounded(&mut merged.changed_sidecars, path);
        }
        pending.queue_for(None).push_back(merged);
        return true;
    };
    if let Some(global) = pending
        .requests
        .get_mut(&None)
        .and_then(|scans| scans.front_mut())
    {
        global.merge_work(refresh, token);
        if let Some(path) = incremental_path.as_deref() {
            record_changed_sidecar_bounded(&mut global.changed_sidecars, path);
        }
        return true;
    }
    match incremental_path {
        Some(path) if manual_metadata_refresh => {
            enqueue_library_manual_directory_refresh(&mut pending, lib_id, refresh, token, path);
        }
        Some(path) => enqueue_library_incremental_path(&mut pending, lib_id, refresh, token, path),
        None => {
            let requests = pending.queue_for(Some(lib_id));
            let merged = coalesce_full_scan(requests.drain(..), refresh, token);
            requests.push_back(merged);
        }
    }
    true
}

#[cfg(any(test, feature = "test-support"))]
pub async fn take_scan_request(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
) -> Option<ScanRequest> {
    take_next_runnable_scan_request(pending, &HashMap::new()).await
}

pub async fn take_next_runnable_scan_request(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    active_libraries: &HashMap<Option<i64>, tokio::task::Id>,
) -> Option<ScanRequest> {
    if active_libraries.contains_key(&None) {
        return None;
    }
    let mut pending = pending.lock().await;
    let library_id = if pending.requests.contains_key(&None) {
        if !active_libraries.is_empty() {
            return None;
        }
        None
    } else {
        Some(pending.pop_next_runnable_library(active_libraries)?)
    };
    let (request, has_more) = {
        let requests = pending.requests.get_mut(&library_id)?;
        let request = requests.pop_front()?;
        (request, !requests.is_empty())
    };
    if has_more {
        if let Some(id) = library_id {
            pending.record_library_queued(id);
        }
    } else {
        pending.requests.remove(&library_id);
    }
    let incremental_paths =
        (library_id.is_some() && !request.full_scan && !request.incremental_paths.is_empty())
            .then(|| request.incremental_paths.into_iter().collect());
    Some(ScanRequest {
        library_id,
        refresh: request.refresh,
        has_non_scheduled_work: request.has_non_scheduled_work,
        incremental_paths,
        collapsed: request.collapsed,
        manual_metadata_refresh: request.full_scan || request.manual_metadata_refresh,
        changed_sidecars: request.changed_sidecars,
    })
}

async fn back_off_event_root(
    state: &IndexingService,
    mount_protection: &SharedMountProtection,
    library_id: Option<i64>,
    path: &Path,
) {
    let Some(library_id) = library_id else {
        return;
    };
    match emby_db::repo::libraries::get_by_id(&state.db, library_id).await {
        Ok(Some(library)) if !library.is_virtual() => {
            let roots = configured_library_root_paths(&library.paths);
            if let Some(root) = containing_library_root(&roots, path) {
                record_mount_failure(mount_protection, root);
            }
        }
        Ok(Some(_) | None) => {}
        Err(error) => warn!(library_id, %error, "Cannot resolve root for mount probe backoff"),
    }
}

const DELETE_RETRY_INTERVAL: Duration = Duration::from_secs(5);
const MAX_FAILED_DELETE_RETRIES: usize = 128;
const MAX_DELETE_RETRY_ATTEMPTS: u8 = 3;
const MAX_PER_LIBRARY_MUTATION_QUEUE: usize = 512;
const MAX_UNRESOLVED_MUTATION_QUEUE: usize = 256;
const MAX_RENAME_HANDOFFS_PER_LIBRARY: usize = 256;
const RENAME_HANDOFF_TTL: Duration = Duration::from_secs(60);
const REALTIME_DELETE_CHUNK_SIZE: usize = crate::indexing::cloud::DIRECTORY_DELETE_DIRECT_LIMIT;

struct RenameHandoffEntry {
    original_from: PathBuf,
    recorded_at: Instant,
    source_protection: Option<PathProtectionHandle>,
}

#[derive(Default)]
struct LibraryRenameHandoffs {
    entries: HashMap<PathBuf, RenameHandoffEntry>,
    order: VecDeque<PathBuf>,
}

impl LibraryRenameHandoffs {
    fn prune_expired(&mut self, now: Instant, ttl: Duration) {
        self.entries
            .retain(|_, entry| now.saturating_duration_since(entry.recorded_at) < ttl);
        self.order.retain(|key| self.entries.contains_key(key));
    }

    fn record(
        &mut self,
        pending_to: PathBuf,
        original_from: PathBuf,
        source_protection: Option<PathProtectionHandle>,
        now: Instant,
        ttl: Duration,
        max_entries: usize,
    ) {
        self.prune_expired(now, ttl);
        if self.entries.contains_key(&pending_to) {
            self.order.retain(|key| key != &pending_to);
        }
        while self.entries.len() >= max_entries {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        self.order.push_back(pending_to.clone());
        self.entries.insert(
            pending_to,
            RenameHandoffEntry {
                original_from,
                recorded_at: now,
                source_protection,
            },
        );
    }

    fn take(&mut self, from: &Path, now: Instant, ttl: Duration) -> Option<RenameHandoffEntry> {
        self.prune_expired(now, ttl);
        let entry = self.entries.remove(from)?;
        self.order.retain(|key| key != from);
        Some(entry)
    }

    fn take_descendants(
        &mut self,
        dir_from: &Path,
        now: Instant,
        ttl: Duration,
    ) -> Vec<(PathBuf, RenameHandoffEntry)> {
        self.prune_expired(now, ttl);
        let mut keys: Vec<PathBuf> = self
            .entries
            .keys()
            .filter(|key| key.starts_with(dir_from) && key.as_path() != dir_from)
            .cloned()
            .collect();
        keys.sort();
        let mut taken = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(entry) = self.entries.remove(&key) {
                self.order.retain(|queued| queued != &key);
                taken.push((key, entry));
            }
        }
        taken
    }
}

#[derive(Default)]
struct RenameHandoffStore {
    per_library: HashMap<i64, LibraryRenameHandoffs>,
}

impl RenameHandoffStore {
    #[allow(clippy::too_many_arguments)]
    fn record_at(
        &mut self,
        library_id: i64,
        pending_to: PathBuf,
        original_from: PathBuf,
        source_protection: Option<PathProtectionHandle>,
        now: Instant,
        ttl: Duration,
        max_entries: usize,
    ) {
        self.per_library.entry(library_id).or_default().record(
            pending_to,
            original_from,
            source_protection,
            now,
            ttl,
            max_entries,
        );
    }

    fn take_at(
        &mut self,
        library_id: i64,
        from: &Path,
        now: Instant,
        ttl: Duration,
    ) -> Option<RenameHandoffEntry> {
        let bucket = self.per_library.get_mut(&library_id)?;
        let entry = bucket.take(from, now, ttl);
        if bucket.entries.is_empty() {
            self.per_library.remove(&library_id);
        }
        entry
    }

    fn take_descendants_at(
        &mut self,
        library_id: i64,
        dir_from: &Path,
        now: Instant,
        ttl: Duration,
    ) -> Vec<(PathBuf, RenameHandoffEntry)> {
        let Some(bucket) = self.per_library.get_mut(&library_id) else {
            return Vec::new();
        };
        let entries = bucket.take_descendants(dir_from, now, ttl);
        if bucket.entries.is_empty() {
            self.per_library.remove(&library_id);
        }
        entries
    }
}

pub struct PendingDeleteRetry {
    library_id: Option<i64>,
    path: PathBuf,
    attempts: u8,
    retry_at: std::time::Instant,
}

#[derive(Clone)]
struct EventRouterContext {
    state: IndexingService,
    pending_scans: Arc<tokio::sync::Mutex<PendingScanQueue>>,
    scan_notify: Arc<tokio::sync::Notify>,
    deleted_media_tx: mpsc::Sender<DeletedMediaEvent>,
    mount_protection: SharedMountProtection,
    rename_handoffs: Arc<std::sync::Mutex<RenameHandoffStore>>,
    shutdown_rx: watch::Receiver<bool>,
    jobs_shutdown_rx: watch::Receiver<bool>,
}

impl EventRouterContext {
    fn is_shutting_down(&self) -> bool {
        *self.shutdown_rx.borrow() || *self.jobs_shutdown_rx.borrow()
    }
}

#[derive(Debug)]
enum QueuedLibraryEvent {
    Fs(DebouncedFsEvent),
    DeleteRetry { path: PathBuf, attempt: u8 },
}

impl QueuedLibraryEvent {
    fn record_interrupted(&self, target: &mut HashSet<PathBuf>) {
        if let Self::Fs(debounced) = self {
            record_changed_sidecar_bounded(target, &debounced.event.path);
        }
    }
}

#[derive(Default)]
struct LibraryEventBucket {
    events: std::collections::VecDeque<QueuedLibraryEvent>,
    manual_refresh: bool,
    manual_refresh_dirs: Vec<PathBuf>,
    overflowed_sidecars: HashSet<PathBuf>,
    active: bool,
}

impl LibraryEventBucket {
    fn is_empty(&self) -> bool {
        self.events.is_empty()
            && !self.manual_refresh
            && self.manual_refresh_dirs.is_empty()
            && self.overflowed_sidecars.is_empty()
    }

    fn push_fs(&mut self, debounced: DebouncedFsEvent, limit: usize) {
        if matches!(debounced.event.kind, FsEventKind::ManualRefresh) {
            self.manual_refresh = true;
            self.manual_refresh_dirs.clear();
            return;
        }
        if matches!(debounced.event.kind, FsEventKind::ManualDirectoryRefresh) {
            if !self.manual_refresh
                && self.manual_refresh_dirs.len() < limit
                && !self.manual_refresh_dirs.contains(&debounced.event.path)
            {
                self.manual_refresh_dirs.push(debounced.event.path);
            }
            return;
        }
        if self.events.len() < limit {
            self.events.push_back(QueuedLibraryEvent::Fs(debounced));
        } else {
            record_changed_sidecar_bounded(&mut self.overflowed_sidecars, &debounced.event.path);
        }
    }

    fn push_retry(&mut self, path: PathBuf, attempt: u8, limit: usize) {
        if self.events.len() < limit {
            self.events
                .push_back(QueuedLibraryEvent::DeleteRetry { path, attempt });
        }
    }

    fn drain_batch(&mut self) -> DrainedLibraryBatch {
        DrainedLibraryBatch {
            events: std::mem::take(&mut self.events),
            manual_refresh: std::mem::take(&mut self.manual_refresh),
            manual_refresh_dirs: std::mem::take(&mut self.manual_refresh_dirs),
            overflowed_sidecars: std::mem::take(&mut self.overflowed_sidecars),
        }
    }
}

struct DrainedLibraryBatch {
    events: std::collections::VecDeque<QueuedLibraryEvent>,
    manual_refresh: bool,
    manual_refresh_dirs: Vec<PathBuf>,
    overflowed_sidecars: HashSet<PathBuf>,
}

impl DrainedLibraryBatch {
    fn record_interrupted(&self, library_id: Option<i64>, interrupted: &mut InterruptedScans) {
        if self.events.is_empty()
            && !self.manual_refresh
            && self.manual_refresh_dirs.is_empty()
            && self.overflowed_sidecars.is_empty()
        {
            return;
        }
        let target = interrupted.entry(library_id).or_default();
        for item in &self.events {
            item.record_interrupted(target);
        }
        extend_changed_sidecars_bounded(target, self.overflowed_sidecars.iter().cloned());
    }
}

#[derive(Default)]
struct LibraryEventQueues {
    per_library: HashMap<i64, LibraryEventBucket>,
    unresolved: LibraryEventBucket,
    closed: bool,
}

impl LibraryEventQueues {
    fn enqueue_fs(&mut self, debounced: DebouncedFsEvent) -> Option<Option<i64>> {
        if self.closed {
            return None;
        }
        let target = debounced.event.library_id;
        let (bucket, limit) = match target {
            Some(id) => (
                self.per_library.entry(id).or_default(),
                MAX_PER_LIBRARY_MUTATION_QUEUE,
            ),
            None => (&mut self.unresolved, MAX_UNRESOLVED_MUTATION_QUEUE),
        };
        bucket.push_fs(debounced, limit);
        if bucket.active {
            None
        } else {
            bucket.active = true;
            Some(target)
        }
    }

    fn enqueue_retry(
        &mut self,
        library_id: Option<i64>,
        path: PathBuf,
        attempt: u8,
    ) -> Option<Option<i64>> {
        if self.closed {
            return None;
        }
        let (bucket, limit) = match library_id {
            Some(id) => (
                self.per_library.entry(id).or_default(),
                MAX_PER_LIBRARY_MUTATION_QUEUE,
            ),
            None => (&mut self.unresolved, MAX_UNRESOLVED_MUTATION_QUEUE),
        };
        bucket.push_retry(path, attempt, limit);
        if bucket.active {
            None
        } else {
            bucket.active = true;
            Some(library_id)
        }
    }

    fn drain_bucket(&mut self, target: Option<i64>) -> Option<DrainedLibraryBatch> {
        match target {
            Some(id) => {
                let bucket = self.per_library.get_mut(&id)?;
                if self.closed || bucket.is_empty() {
                    bucket.active = false;
                    if bucket.is_empty() {
                        self.per_library.remove(&id);
                    }
                    return None;
                }
                Some(bucket.drain_batch())
            }
            None => {
                if self.closed || self.unresolved.is_empty() {
                    self.unresolved.active = false;
                    return None;
                }
                Some(self.unresolved.drain_batch())
            }
        }
    }

    fn close_and_drain_unstarted(&mut self) -> InterruptedScans {
        self.closed = true;
        let mut interrupted = InterruptedScans::new();
        for (library_id, bucket) in &mut self.per_library {
            let batch = bucket.drain_batch();
            batch.record_interrupted(Some(*library_id), &mut interrupted);
        }
        self.per_library.retain(|_, bucket| bucket.active);
        let unresolved_batch = self.unresolved.drain_batch();
        unresolved_batch.record_interrupted(None, &mut interrupted);
        interrupted
    }
}

/// Lightweight, non-blocking global router consuming `debounced_rx`.
/// Never awaits `library_scan_lock`, mount probes, or sidecar self-write checks;
/// routes every library into its own bounded sequential queue/worker so one
/// busy or stalled library never blocks sibling libraries.
async fn run_fs_event_router(
    mut debounced_rx: mpsc::Receiver<DebouncedFsEvent>,
    ctx: EventRouterContext,
    events_done: oneshot::Sender<InterruptedScans>,
) {
    let mut interrupted = InterruptedScans::new();
    let mut delete_retry_interval = tokio::time::interval(DELETE_RETRY_INTERVAL);
    delete_retry_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    delete_retry_interval.tick().await;

    let queues = Arc::new(std::sync::Mutex::new(LibraryEventQueues::default()));
    let delete_retries = Arc::new(std::sync::Mutex::new(std::collections::VecDeque::<
        PendingDeleteRetry,
    >::new()));
    let mut worker_tasks = tokio::task::JoinSet::<InterruptedScans>::new();

    loop {
        let has_retries = !lock_unpoisoned(&delete_retries).is_empty();
        tokio::select! {
            _ = delete_retry_interval.tick(), if has_retries => {
                route_due_delete_retries(&queues, &delete_retries, &ctx, &mut worker_tasks);
            }
            Some(joined) = worker_tasks.join_next(), if !worker_tasks.is_empty() => {
                match joined {
                    Ok(worker_interrupted) => merge_interrupted(&mut interrupted, worker_interrupted),
                    Err(error) => warn!(%error, "Library filesystem event worker failed"),
                }
            }
            maybe_event = debounced_rx.recv() => {
                let Some(debounced) = maybe_event else {
                    break;
                };
                if ctx.is_shutting_down() {
                    let paths = interrupted.entry(debounced.event.library_id).or_default();
                    record_changed_sidecar_bounded(paths, &debounced.event.path);
                    continue;
                }
                debug!(
                    "FS event: {:?} at {}",
                    debounced.event.kind,
                    debounced.event.path.display()
                );
                let spawn_target = lock_unpoisoned(&queues).enqueue_fs(debounced);
                if let Some(target) = spawn_target {
                    spawn_library_event_worker(
                        &mut worker_tasks,
                        target,
                        Arc::clone(&queues),
                        Arc::clone(&delete_retries),
                        ctx.clone(),
                    );
                }
            }
        }
    }

    drain_router_workers(&queues, &ctx, &mut worker_tasks, &mut interrupted).await;
    for retry in lock_unpoisoned(&delete_retries).drain(..) {
        interrupted.entry(retry.library_id).or_default();
    }
    let _ = events_done.send(interrupted);
}

async fn drain_router_workers(
    queues: &Arc<std::sync::Mutex<LibraryEventQueues>>,
    ctx: &EventRouterContext,
    worker_tasks: &mut tokio::task::JoinSet<InterruptedScans>,
    interrupted: &mut InterruptedScans,
) {
    let mut shutdown_rx = ctx.shutdown_rx.clone();
    let mut jobs_shutdown_rx = ctx.jobs_shutdown_rx.clone();
    while !worker_tasks.is_empty() {
        if ctx.is_shutting_down() {
            let unstarted = lock_unpoisoned(queues).close_and_drain_unstarted();
            merge_interrupted(interrupted, unstarted);
            while let Some(joined) = worker_tasks.join_next().await {
                record_joined_router_worker(joined, interrupted);
            }
            break;
        }
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown_rx) => {}
            _ = wait_for_shutdown(&mut jobs_shutdown_rx) => {}
            Some(joined) = worker_tasks.join_next() => {
                record_joined_router_worker(joined, interrupted);
            }
        }
    }
    let unstarted = lock_unpoisoned(queues).close_and_drain_unstarted();
    merge_interrupted(interrupted, unstarted);
}

fn record_joined_router_worker(
    joined: Result<InterruptedScans, tokio::task::JoinError>,
    interrupted: &mut InterruptedScans,
) {
    match joined {
        Ok(worker_interrupted) => merge_interrupted(interrupted, worker_interrupted),
        Err(error) => warn!(%error, "Library event worker ended with error during shutdown"),
    }
}

fn route_due_delete_retries(
    queues: &Arc<std::sync::Mutex<LibraryEventQueues>>,
    delete_retries: &Arc<std::sync::Mutex<std::collections::VecDeque<PendingDeleteRetry>>>,
    ctx: &EventRouterContext,
    worker_tasks: &mut tokio::task::JoinSet<InterruptedScans>,
) {
    if ctx.is_shutting_down() {
        return;
    }
    let now = std::time::Instant::now();
    let mut due = Vec::new();
    {
        let mut retries = lock_unpoisoned(delete_retries);
        let mut deferred = std::collections::VecDeque::with_capacity(retries.len());
        while let Some(item) = retries.pop_front() {
            if item.retry_at <= now {
                due.push(item);
            } else {
                deferred.push_back(item);
            }
        }
        *retries = deferred;
    }
    for item in due {
        let spawn_target =
            lock_unpoisoned(queues).enqueue_retry(item.library_id, item.path, item.attempts);
        if let Some(target) = spawn_target {
            spawn_library_event_worker(
                worker_tasks,
                target,
                Arc::clone(queues),
                Arc::clone(delete_retries),
                ctx.clone(),
            );
        }
    }
}

fn spawn_library_event_worker(
    worker_tasks: &mut tokio::task::JoinSet<InterruptedScans>,
    target: Option<i64>,
    queues: Arc<std::sync::Mutex<LibraryEventQueues>>,
    delete_retries: Arc<std::sync::Mutex<std::collections::VecDeque<PendingDeleteRetry>>>,
    ctx: EventRouterContext,
) {
    match target {
        Some(library_id) => {
            worker_tasks.spawn(run_library_event_worker(
                library_id,
                queues,
                delete_retries,
                ctx,
            ));
        }
        None => {
            worker_tasks.spawn(run_unresolved_event_worker(queues, delete_retries, ctx));
        }
    }
}

enum LibraryMutation {
    Rename {
        from: PathBuf,
        to: PathBuf,
        protections: Vec<PathProtectionHandle>,
    },
    Delete {
        path: PathBuf,
        attempt: u8,
    },
}

fn paths_overlap(left: &Path, right: &Path) -> bool {
    left == right || left.starts_with(right) || right.starts_with(left)
}

fn mutation_touches_path(mutation: &LibraryMutation, path: &Path) -> bool {
    match mutation {
        LibraryMutation::Delete { path: target, .. } => paths_overlap(target, path),
        LibraryMutation::Rename { from, to, .. } => {
            paths_overlap(from, path) || paths_overlap(to, path)
        }
    }
}

fn record_unexecuted_mutation(
    library_id: i64,
    mutation: &LibraryMutation,
    interrupted: &mut InterruptedScans,
) {
    let target = interrupted.entry(Some(library_id)).or_default();
    match mutation {
        LibraryMutation::Rename { to, .. } => record_changed_sidecar_bounded(target, to),
        LibraryMutation::Delete { path, .. } => record_changed_sidecar_bounded(target, path),
    }
}

#[derive(Default)]
struct ClassifiedLibraryBatch {
    mutations: Vec<LibraryMutation>,
    incremental_paths: Vec<PathBuf>,
    manual_refresh: bool,
    manual_refresh_dirs: Vec<PathBuf>,
    overflowed_sidecars: HashSet<PathBuf>,
}

impl ClassifiedLibraryBatch {
    /// Fold intra-batch linear rename chains (`A -> B` followed by `B -> C`
    /// with no intervening mutation touching `A` or `B`) into `A -> C`,
    /// preserving all protection handles until commit.
    fn fold_linear_rename_chains(&mut self) {
        let original = std::mem::take(&mut self.mutations);
        let mut folded: Vec<LibraryMutation> = Vec::with_capacity(original.len());
        for mutation in original {
            let LibraryMutation::Rename {
                from,
                to,
                mut protections,
            } = mutation
            else {
                folded.push(mutation);
                continue;
            };
            let chain_idx = find_foldable_rename_chain(&folded, &from);
            if let Some(idx) = chain_idx
                && let LibraryMutation::Rename {
                    from: chain_from,
                    protections: mut prev_protections,
                    ..
                } = folded.remove(idx)
            {
                prev_protections.append(&mut protections);
                folded.push(LibraryMutation::Rename {
                    from: chain_from,
                    to,
                    protections: prev_protections,
                });
            } else {
                folded.push(LibraryMutation::Rename {
                    from,
                    to,
                    protections,
                });
            }
        }
        self.mutations = folded;
    }

    fn record_interrupted(&self, library_id: i64, interrupted: &mut InterruptedScans) {
        let has_work = !self.mutations.is_empty()
            || !self.incremental_paths.is_empty()
            || self.manual_refresh
            || !self.manual_refresh_dirs.is_empty()
            || !self.overflowed_sidecars.is_empty();
        if !has_work {
            return;
        }
        let target = interrupted.entry(Some(library_id)).or_default();
        for mutation in &self.mutations {
            match mutation {
                LibraryMutation::Rename { to, .. } => record_changed_sidecar_bounded(target, to),
                LibraryMutation::Delete { path, .. } => {
                    record_changed_sidecar_bounded(target, path)
                }
            }
        }
        for path in &self.incremental_paths {
            record_changed_sidecar_bounded(target, path);
        }
        extend_changed_sidecars_bounded(target, self.overflowed_sidecars.iter().cloned());
    }
}

fn find_foldable_rename_chain(folded: &[LibraryMutation], from: &Path) -> Option<usize> {
    for idx in (0..folded.len()).rev() {
        if let LibraryMutation::Rename {
            from: prev_from,
            to: prev_to,
            ..
        } = &folded[idx]
            && prev_to == from
        {
            let safe_to_move = folded[idx + 1..]
                .iter()
                .all(|mid| !mutation_touches_path(mid, prev_from));
            return safe_to_move.then_some(idx);
        }
        if mutation_touches_path(&folded[idx], from) {
            break;
        }
    }
    None
}

struct FailedDeleteRetry {
    library_id: Option<i64>,
    path: PathBuf,
    next_attempt: u8,
    retryable: bool,
    error_message: String,
}

impl FailedDeleteRetry {
    fn from_db_error(
        library_id: Option<i64>,
        path: PathBuf,
        next_attempt: u8,
        error: &emby_db::DbError,
    ) -> Self {
        Self {
            library_id,
            path,
            next_attempt,
            retryable: error.is_retryable_db_error(),
            error_message: error.to_string(),
        }
    }
}

#[derive(Default)]
struct BatchMutationEffects {
    rescan_paths: Vec<PathBuf>,
    deleted_events: Vec<DeletedMediaEvent>,
    failed_retries: Vec<FailedDeleteRetry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModifiedProbeOutcome {
    Missing,
    Present,
    Skipped,
    InterruptedByShutdown,
}

async fn probe_modified_is_missing(
    ctx: &mut EventRouterContext,
    library_id: Option<i64>,
    path: &Path,
    next_backoff_warning: &mut Instant,
) -> ModifiedProbeOutcome {
    probe_modified_is_missing_with(
        ctx,
        library_id,
        path,
        next_backoff_warning,
        probe_symlink_metadata(path),
    )
    .await
}

async fn probe_modified_is_missing_with<T>(
    ctx: &mut EventRouterContext,
    library_id: Option<i64>,
    path: &Path,
    next_backoff_warning: &mut Instant,
    probe_fut: impl Future<Output = std::io::Result<T>>,
) -> ModifiedProbeOutcome {
    if ctx.is_shutting_down() {
        return ModifiedProbeOutcome::InterruptedByShutdown;
    }
    if skip_backed_off_path(&ctx.mount_protection, path, next_backoff_warning) {
        return ModifiedProbeOutcome::Skipped;
    }
    let probe = tokio::select! {
        biased;
        _ = wait_for_shutdown(&mut ctx.shutdown_rx) => {
            return ModifiedProbeOutcome::InterruptedByShutdown;
        }
        _ = wait_for_shutdown(&mut ctx.jobs_shutdown_rx) => {
            return ModifiedProbeOutcome::InterruptedByShutdown;
        }
        result = probe_fut => result,
    };
    match probe {
        Err(error) if error.kind() == ErrorKind::TimedOut => {
            warn!(path = %path.display(), %error, "Skipping timed-out Modified event");
            back_off_event_root(&ctx.state, &ctx.mount_protection, library_id, path).await;
            ModifiedProbeOutcome::Skipped
        }
        Err(error) if error.kind() == ErrorKind::NotFound => ModifiedProbeOutcome::Missing,
        Err(_) | Ok(_) => ModifiedProbeOutcome::Present,
    }
}

fn record_classify_interrupted(
    library_id: i64,
    current_path: Option<&Path>,
    events: VecDeque<QueuedLibraryEvent>,
    mut classified: ClassifiedLibraryBatch,
    interrupted: &mut InterruptedScans,
) {
    let target = interrupted.entry(Some(library_id)).or_default();
    if let Some(path) = current_path {
        record_changed_sidecar_bounded(target, path);
    }
    let remaining = DrainedLibraryBatch {
        events,
        manual_refresh: classified.manual_refresh,
        manual_refresh_dirs: std::mem::take(&mut classified.manual_refresh_dirs),
        overflowed_sidecars: std::mem::take(&mut classified.overflowed_sidecars),
    };
    remaining.record_interrupted(Some(library_id), interrupted);
    classified.record_interrupted(library_id, interrupted);
}

async fn classify_library_batch(
    library_id: i64,
    batch: DrainedLibraryBatch,
    ctx: &mut EventRouterContext,
    next_backoff_warning: &mut Instant,
    interrupted: &mut InterruptedScans,
) -> Option<ClassifiedLibraryBatch> {
    let mut classified = ClassifiedLibraryBatch {
        manual_refresh: batch.manual_refresh,
        manual_refresh_dirs: batch.manual_refresh_dirs,
        overflowed_sidecars: batch.overflowed_sidecars,
        ..ClassifiedLibraryBatch::default()
    };
    let mut events = batch.events;
    while let Some(item) = events.pop_front() {
        if ctx.is_shutting_down() {
            item.record_interrupted(interrupted.entry(Some(library_id)).or_default());
            record_classify_interrupted(library_id, None, events, classified, interrupted);
            return None;
        }
        match item {
            QueuedLibraryEvent::DeleteRetry { path, attempt } => {
                classified
                    .mutations
                    .push(LibraryMutation::Delete { path, attempt });
            }
            QueuedLibraryEvent::Fs(DebouncedFsEvent { event, protection }) => match event.kind {
                FsEventKind::Renamed { from } => {
                    classified.mutations.push(LibraryMutation::Rename {
                        from,
                        to: event.path,
                        protections: protection.into_iter().collect(),
                    });
                }
                FsEventKind::Deleted => {
                    classified.mutations.push(LibraryMutation::Delete {
                        path: event.path,
                        attempt: 0,
                    });
                }
                FsEventKind::Modified => {
                    match probe_modified_is_missing(
                        ctx,
                        Some(library_id),
                        &event.path,
                        next_backoff_warning,
                    )
                    .await
                    {
                        ModifiedProbeOutcome::InterruptedByShutdown => {
                            record_classify_interrupted(
                                library_id,
                                Some(&event.path),
                                events,
                                classified,
                                interrupted,
                            );
                            return None;
                        }
                        ModifiedProbeOutcome::Skipped => continue,
                        ModifiedProbeOutcome::Missing => {
                            classified.mutations.push(LibraryMutation::Delete {
                                path: event.path,
                                attempt: 0,
                            });
                        }
                        ModifiedProbeOutcome::Present => {
                            if !is_sidecar_file(&event.path)
                                || !emby_scanner::was_recently_written_by_linlang(&event.path).await
                            {
                                classified.incremental_paths.push(event.path);
                            } else {
                                debug!(
                                    path = %event.path.display(),
                                    "Suppressing self-written sidecar filesystem event"
                                );
                            }
                        }
                    }
                }
                FsEventKind::Created => {
                    if is_sidecar_file(&event.path)
                        && emby_scanner::was_recently_written_by_linlang(&event.path).await
                    {
                        debug!(
                            path = %event.path.display(),
                            "Suppressing self-written sidecar filesystem event"
                        );
                    } else {
                        classified.incremental_paths.push(event.path);
                    }
                }
                FsEventKind::ManualRefresh => {
                    classified.manual_refresh = true;
                    classified.manual_refresh_dirs.clear();
                }
                FsEventKind::ManualDirectoryRefresh => {
                    if !classified.manual_refresh
                        && !classified.manual_refresh_dirs.contains(&event.path)
                    {
                        classified.manual_refresh_dirs.push(event.path);
                    }
                }
            },
        }
    }
    classified.fold_linear_rename_chains();
    Some(classified)
}

async fn run_library_event_worker(
    library_id: i64,
    queues: Arc<std::sync::Mutex<LibraryEventQueues>>,
    delete_retries: Arc<std::sync::Mutex<std::collections::VecDeque<PendingDeleteRetry>>>,
    mut ctx: EventRouterContext,
) -> InterruptedScans {
    let mut interrupted = InterruptedScans::new();
    let mut next_backoff_warning = Instant::now();

    loop {
        let Some(batch) = lock_unpoisoned(&queues).drain_bucket(Some(library_id)) else {
            break;
        };
        if ctx.is_shutting_down() {
            batch.record_interrupted(Some(library_id), &mut interrupted);
            break;
        }
        let Some(mut classified) = classify_library_batch(
            library_id,
            batch,
            &mut ctx,
            &mut next_backoff_warning,
            &mut interrupted,
        )
        .await
        else {
            break;
        };

        let mut effects = BatchMutationEffects::default();
        if !classified.mutations.is_empty() {
            // Keep both early PathProtectionHandles AND PendingRename guards
            // active before awaiting library_scan_lock so any concurrent scan
            // defers every rename endpoint in the drained batch.
            let pending_renames: Vec<PendingRename<'_>> = classified
                .mutations
                .iter()
                .filter_map(|mutation| match mutation {
                    LibraryMutation::Rename { from, to, .. } => Some(PendingRename::register(
                        &ctx.mount_protection,
                        library_id,
                        from,
                        to,
                    )),
                    LibraryMutation::Delete { .. } => None,
                })
                .collect();

            let scan_lock = ctx.state.indexing.library_scan_lock(library_id);
            let mutation_guard = tokio::select! {
                biased;
                _ = wait_for_shutdown(&mut ctx.shutdown_rx) => {
                    classified.record_interrupted(library_id, &mut interrupted);
                    break;
                }
                _ = wait_for_shutdown(&mut ctx.jobs_shutdown_rx) => {
                    classified.record_interrupted(library_id, &mut interrupted);
                    break;
                }
                guard = scan_lock.lock() => guard,
            };

            let mutations = std::mem::take(&mut classified.mutations);
            let protection_handles = execute_library_mutation_batch_locked(
                &ctx.state,
                library_id,
                mutations,
                &ctx.mount_protection,
                &ctx.rename_handoffs,
                &mut next_backoff_warning,
                &mut effects,
                &ctx.shutdown_rx,
                &ctx.jobs_shutdown_rx,
                &mut interrupted,
            )
            .await;

            // Drop rename guards BEFORE releasing library_scan_lock so the
            // follow-up incremental scan sees migrated rows and never defers them.
            drop(pending_renames);
            drop(protection_handles);
            drop(mutation_guard);
        }

        // Record any transient DB delete retries after releasing the scan lock.
        if !effects.failed_retries.is_empty() {
            let mut retries = lock_unpoisoned(&delete_retries);
            for failure in effects.failed_retries {
                enqueue_delete_retry_classified(
                    failure.retryable,
                    &failure.error_message,
                    &mut retries,
                    failure.library_id,
                    failure.path,
                    failure.next_attempt,
                );
            }
        }

        // Emit DeletedMediaEvents AFTER dropping library_scan_lock (M3-P2-7).
        for removed in effects.deleted_events {
            emit_deleted_media_event(&ctx.state, &ctx.deleted_media_tx, removed).await;
        }

        // Hand off target directories to PendingScanQueue ONLY AFTER all renames
        // in this batch have committed in PostgreSQL (M3-P0-1).
        handoff_library_batch_scans(
            &ctx,
            library_id,
            classified,
            effects.rescan_paths,
            &mut interrupted,
        )
        .await;
    }

    interrupted
}

async fn try_queue_library_scan_or_record_interrupted(
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: i64,
    incremental_path: Option<PathBuf>,
    manual_metadata_refresh: bool,
    interrupted: &mut InterruptedScans,
) -> bool {
    let fallback_path = incremental_path.clone();
    let queued = queue_scan_request_inner(
        pending_scans,
        Some(library_id),
        None,
        None,
        incremental_path,
        manual_metadata_refresh,
    )
    .await;
    if !queued {
        let target = interrupted.entry(Some(library_id)).or_default();
        if let Some(path) = fallback_path.as_deref() {
            record_changed_sidecar_bounded(target, path);
        }
    }
    queued
}

async fn handoff_library_batch_scans(
    ctx: &EventRouterContext,
    library_id: i64,
    classified: ClassifiedLibraryBatch,
    rescan_paths: Vec<PathBuf>,
    interrupted: &mut InterruptedScans,
) {
    let ClassifiedLibraryBatch {
        manual_refresh,
        manual_refresh_dirs,
        overflowed_sidecars,
        incremental_paths,
        ..
    } = classified;
    let mut queued_any = false;
    if manual_refresh {
        queued_any |= try_queue_library_scan_or_record_interrupted(
            &ctx.pending_scans,
            library_id,
            None,
            false,
            interrupted,
        )
        .await;
    } else {
        for dir in manual_refresh_dirs {
            queued_any |= try_queue_library_scan_or_record_interrupted(
                &ctx.pending_scans,
                library_id,
                Some(dir),
                true,
                interrupted,
            )
            .await;
        }
    }
    for path in rescan_paths {
        queued_any |= try_queue_library_scan_or_record_interrupted(
            &ctx.pending_scans,
            library_id,
            Some(path),
            false,
            interrupted,
        )
        .await;
    }
    for path in incremental_paths {
        ctx.state
            .indexing
            .unmark_recently_deleted_path(library_id, &path);
        queued_any |= try_queue_library_scan_or_record_interrupted(
            &ctx.pending_scans,
            library_id,
            Some(path),
            false,
            interrupted,
        )
        .await;
    }
    for sidecar in overflowed_sidecars {
        queued_any |= try_queue_library_scan_or_record_interrupted(
            &ctx.pending_scans,
            library_id,
            Some(sidecar),
            false,
            interrupted,
        )
        .await;
    }
    if queued_any {
        ctx.scan_notify.notify_one();
    }
}

async fn run_unresolved_deleted_event(
    ctx: &EventRouterContext,
    delete_retries: &Arc<std::sync::Mutex<std::collections::VecDeque<PendingDeleteRetry>>>,
    path: &Path,
    attempt: u8,
) {
    let mut local_retries = std::collections::VecDeque::new();
    handle_deleted_fs_event(
        &ctx.state,
        None,
        path,
        &ctx.pending_scans,
        &ctx.scan_notify,
        &ctx.deleted_media_tx,
        &mut local_retries,
        attempt,
        &ctx.mount_protection,
    )
    .await;
    append_delete_retries(delete_retries, local_retries);
}

enum UnresolvedEventOutcome {
    Done,
    TriggerGlobalScan,
    InterruptedByShutdown(PathBuf),
}

async fn process_unresolved_event_item(
    item: QueuedLibraryEvent,
    ctx: &mut EventRouterContext,
    delete_retries: &Arc<std::sync::Mutex<std::collections::VecDeque<PendingDeleteRetry>>>,
    next_backoff_warning: &mut Instant,
) -> UnresolvedEventOutcome {
    match item {
        QueuedLibraryEvent::DeleteRetry { path, attempt } => {
            run_unresolved_deleted_event(ctx, delete_retries, &path, attempt).await;
            UnresolvedEventOutcome::Done
        }
        QueuedLibraryEvent::Fs(DebouncedFsEvent {
            event,
            protection: _protection,
        }) => match event.kind {
            FsEventKind::Deleted => {
                run_unresolved_deleted_event(ctx, delete_retries, &event.path, 0).await;
                UnresolvedEventOutcome::Done
            }
            FsEventKind::Modified => {
                match probe_modified_is_missing(ctx, None, &event.path, next_backoff_warning).await
                {
                    ModifiedProbeOutcome::InterruptedByShutdown => {
                        UnresolvedEventOutcome::InterruptedByShutdown(event.path)
                    }
                    ModifiedProbeOutcome::Skipped => UnresolvedEventOutcome::Done,
                    ModifiedProbeOutcome::Missing => {
                        run_unresolved_deleted_event(ctx, delete_retries, &event.path, 0).await;
                        UnresolvedEventOutcome::Done
                    }
                    ModifiedProbeOutcome::Present => {
                        if !is_sidecar_file(&event.path)
                            || !emby_scanner::was_recently_written_by_linlang(&event.path).await
                        {
                            UnresolvedEventOutcome::TriggerGlobalScan
                        } else {
                            UnresolvedEventOutcome::Done
                        }
                    }
                }
            }
            FsEventKind::Created => {
                if !is_sidecar_file(&event.path)
                    || !emby_scanner::was_recently_written_by_linlang(&event.path).await
                {
                    UnresolvedEventOutcome::TriggerGlobalScan
                } else {
                    UnresolvedEventOutcome::Done
                }
            }
            FsEventKind::Renamed { .. }
            | FsEventKind::ManualRefresh
            | FsEventKind::ManualDirectoryRefresh => UnresolvedEventOutcome::TriggerGlobalScan,
        },
    }
}

async fn run_unresolved_event_worker(
    queues: Arc<std::sync::Mutex<LibraryEventQueues>>,
    delete_retries: Arc<std::sync::Mutex<std::collections::VecDeque<PendingDeleteRetry>>>,
    mut ctx: EventRouterContext,
) -> InterruptedScans {
    let mut interrupted = InterruptedScans::new();
    let mut next_backoff_warning = Instant::now();

    loop {
        let Some(batch) = lock_unpoisoned(&queues).drain_bucket(None) else {
            break;
        };
        if ctx.is_shutting_down() {
            batch.record_interrupted(None, &mut interrupted);
            break;
        }
        let mut trigger_global_scan = batch.manual_refresh || !batch.manual_refresh_dirs.is_empty();
        let mut events = batch.events;
        let overflowed_sidecars = batch.overflowed_sidecars;
        while let Some(item) = events.pop_front() {
            if ctx.is_shutting_down() {
                let remaining = DrainedLibraryBatch {
                    events,
                    manual_refresh: trigger_global_scan,
                    manual_refresh_dirs: Vec::new(),
                    overflowed_sidecars,
                };
                item.record_interrupted(interrupted.entry(None).or_default());
                remaining.record_interrupted(None, &mut interrupted);
                return interrupted;
            }
            match process_unresolved_event_item(
                item,
                &mut ctx,
                &delete_retries,
                &mut next_backoff_warning,
            )
            .await
            {
                UnresolvedEventOutcome::Done => {}
                UnresolvedEventOutcome::TriggerGlobalScan => trigger_global_scan = true,
                UnresolvedEventOutcome::InterruptedByShutdown(path) => {
                    let target = interrupted.entry(None).or_default();
                    record_changed_sidecar_bounded(target, &path);
                    let remaining = DrainedLibraryBatch {
                        events,
                        manual_refresh: trigger_global_scan,
                        manual_refresh_dirs: Vec::new(),
                        overflowed_sidecars,
                    };
                    remaining.record_interrupted(None, &mut interrupted);
                    return interrupted;
                }
            }
        }
        handoff_unresolved_batch_scans(
            &ctx,
            trigger_global_scan,
            overflowed_sidecars,
            &mut interrupted,
        )
        .await;
    }

    interrupted
}

async fn handoff_unresolved_batch_scans(
    ctx: &EventRouterContext,
    trigger_global_scan: bool,
    overflowed_sidecars: HashSet<PathBuf>,
    interrupted: &mut InterruptedScans,
) {
    let mut queued_any = false;
    if trigger_global_scan {
        if queue_scan_request_inner(&ctx.pending_scans, None, None, None, None, false).await {
            queued_any = true;
        } else {
            let target = interrupted.entry(None).or_default();
            extend_changed_sidecars_bounded(target, overflowed_sidecars);
            return;
        }
    }
    for sidecar in overflowed_sidecars {
        if queue_scan_request_inner(
            &ctx.pending_scans,
            None,
            None,
            None,
            Some(sidecar.clone()),
            false,
        )
        .await
        {
            queued_any = true;
        } else {
            record_changed_sidecar_bounded(interrupted.entry(None).or_default(), &sidecar);
        }
    }
    if queued_any {
        ctx.scan_notify.notify_one();
    }
}

fn append_delete_retries(
    shared: &Arc<std::sync::Mutex<std::collections::VecDeque<PendingDeleteRetry>>>,
    local: std::collections::VecDeque<PendingDeleteRetry>,
) {
    if local.is_empty() {
        return;
    }
    let mut retries = lock_unpoisoned(shared);
    for retry in local {
        if retries.len() >= MAX_FAILED_DELETE_RETRIES {
            retries.pop_front();
        }
        retries.push_back(retry);
    }
}

fn enqueue_delete_retry(
    error: emby_db::DbError,
    retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    library_id: Option<i64>,
    path: PathBuf,
    next_attempt: u8,
) {
    enqueue_delete_retry_classified(
        error.is_retryable_db_error(),
        &error,
        retries,
        library_id,
        path,
        next_attempt,
    );
}

fn enqueue_delete_retry_classified(
    retryable: bool,
    error: &dyn std::fmt::Display,
    retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    library_id: Option<i64>,
    path: PathBuf,
    next_attempt: u8,
) {
    if !retryable {
        warn!(library_id, path=%path.display(), %error, "Realtime deletion failed permanently");
        return;
    }
    if next_attempt > MAX_DELETE_RETRY_ATTEMPTS {
        warn!(
            path = %path.display(),
            %error, "Dropping realtime deletion event after {MAX_DELETE_RETRY_ATTEMPTS} failed DB retries"
        );
        return;
    }
    warn!(library_id, path=%path.display(), next_attempt, %error, "Retrying realtime deletion after transient database error");
    if retries.len() >= MAX_FAILED_DELETE_RETRIES {
        retries.pop_front();
    }
    let delay = DELETE_RETRY_INTERVAL.saturating_mul(u32::from(next_attempt));
    retries.push_back(PendingDeleteRetry {
        library_id,
        path,
        attempts: next_attempt,
        retry_at: std::time::Instant::now() + delay,
    });
}

async fn emit_deleted_media_event(
    state: &IndexingService,
    deleted_media_tx: &mpsc::Sender<DeletedMediaEvent>,
    removed: DeletedMediaEvent,
) {
    if let Err(error) = deleted_media_tx.send(removed).await {
        warn!("Deleted-media refresh worker stopped unexpectedly");
        let mut fallback = std::collections::HashMap::new();
        record_deleted_media_event(&mut fallback, error.0);
        flush_deleted_media_events(state, &mut fallback).await;
    }
}

async fn sidecar_parent_exists(
    state: &IndexingService,
    library_id: i64,
    path: &Path,
    mount_protection: &SharedMountProtection,
) -> std::io::Result<bool> {
    let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) else {
        return Ok(false);
    };
    let result = probe_path_exists(parent).await;
    if let Err(error) = &result {
        if error.kind() == ErrorKind::TimedOut {
            back_off_event_root(state, mount_protection, Some(library_id), path).await;
        }
        warn!(library_id, path = %parent.display(), %error, "Cannot inspect sidecar parent");
    }
    result
}

async fn current_delete_limits(state: &IndexingService) -> Option<DeleteLimits> {
    if !ensure_delete_settings(state).await {
        return None;
    }
    state.runtime_config.read().await.delete_limits()
}

fn remaining_batch_covers_rename_dest(
    remaining_mutations: &[LibraryMutation],
    dest: &Path,
) -> bool {
    remaining_mutations.iter().any(|mutation| match mutation {
        LibraryMutation::Rename { from, .. } => dest.starts_with(from),
        LibraryMutation::Delete { .. } => false,
    })
}

fn resolve_rename_source(
    rename_handoffs: Option<&Arc<std::sync::Mutex<RenameHandoffStore>>>,
    library_id: i64,
    from: PathBuf,
    now: Instant,
) -> (PathBuf, Option<PathProtectionHandle>) {
    match rename_handoffs.and_then(|store| {
        lock_unpoisoned(store).take_at(library_id, &from, now, RENAME_HANDOFF_TTL)
    }) {
        Some(entry) => (entry.original_from, entry.source_protection),
        None => (from, None),
    }
}

#[allow(clippy::too_many_arguments)]
fn resolve_missing_rename_destination(
    library_id: i64,
    effective_from: &Path,
    to: &Path,
    mount_protection: &SharedMountProtection,
    excluded_protections: &[PathProtectionHandle],
    remaining_mutations: &[LibraryMutation],
    rename_handoffs: Option<&Arc<std::sync::Mutex<RenameHandoffStore>>>,
    now: Instant,
) -> RenameAction {
    let path_protection = with_mount_protection(mount_protection, |g| g.path_protection());
    let mut all_excluded =
        Vec::with_capacity(excluded_protections.len() + remaining_mutations.len());
    all_excluded.extend_from_slice(excluded_protections);
    for mutation in remaining_mutations {
        if let LibraryMutation::Rename { protections, .. } = mutation {
            all_excluded.extend(protections.iter().cloned());
        }
    }
    let covered = remaining_batch_covers_rename_dest(remaining_mutations, to)
        || path_protection.has_other_source_protection_excluding_at(
            Some(library_id),
            to,
            &all_excluded,
            now,
        );
    if !covered {
        return RenameAction::DeleteSource;
    }
    if let Some(handoffs) = rename_handoffs {
        let source_guard = PathProtectionHandle::from(path_protection.protect_path_until(
            Some(library_id),
            effective_from.to_path_buf(),
            now + RENAME_HANDOFF_TTL,
        ));
        lock_unpoisoned(handoffs).record_at(
            library_id,
            to.to_path_buf(),
            effective_from.to_path_buf(),
            Some(source_guard),
            now,
            RENAME_HANDOFF_TTL,
            MAX_RENAME_HANDOFFS_PER_LIBRARY,
        );
    }
    debug!(
        library_id,
        from = %effective_from.display(),
        to = %to.display(),
        "Deferring rename source deletion because destination is covered by a chained rename"
    );
    RenameAction::Skip
}

/// Caller ALREADY holds `library_scan_lock(library_id)` and active rename protection.
#[allow(clippy::too_many_arguments)]
async fn prepare_rename_locked(
    state: &IndexingService,
    library_id: i64,
    from: &Path,
    to: &Path,
    mount_protection: &SharedMountProtection,
    excluded_protections: &[PathProtectionHandle],
    remaining_mutations: &[LibraryMutation],
    rename_handoffs: Option<&Arc<std::sync::Mutex<RenameHandoffStore>>>,
    rescan_paths: &mut Vec<PathBuf>,
    migrated_ids: &mut Vec<i64>,
) -> RenameAction {
    let to_meta = match probe_metadata(to).await {
        Ok(meta) => meta,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return resolve_missing_rename_destination(
                library_id,
                from,
                to,
                mount_protection,
                excluded_protections,
                remaining_mutations,
                rename_handoffs,
                Instant::now(),
            );
        }
        Err(error) => {
            if error.kind() == ErrorKind::TimedOut {
                back_off_event_root(state, mount_protection, Some(library_id), to).await;
            }
            warn!(library_id, to = %to.display(), %error, "Cannot inspect rename destination");
            return RenameAction::Skip;
        }
    };
    if from == to {
        return RenameAction::RescanDestination;
    }
    match emby_library::realtime::migrate(&state.db, library_id, from, to, to_meta.is_dir()).await {
        RenameAction::Migrated(ids) => {
            migrated_ids.extend(ids);
            RenameAction::RescanDestination
        }
        RenameAction::RescanBoth => {
            match sidecar_parent_exists(state, library_id, from, mount_protection).await {
                Ok(true) => rescan_paths.push(from.to_path_buf()),
                Ok(false) => {}
                Err(_) => return RenameAction::Skip,
            }
            RenameAction::RescanDestination
        }
        action => action,
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_single_rename_locked(
    state: &IndexingService,
    library: &LibraryRow,
    from: PathBuf,
    to: PathBuf,
    mount_protection: &SharedMountProtection,
    protection_handles: &mut Vec<PathProtectionHandle>,
    remaining_mutations: &[LibraryMutation],
    rename_handoffs: Option<&Arc<std::sync::Mutex<RenameHandoffStore>>>,
    next_backoff_warning: &mut Instant,
    effects: &mut BatchMutationEffects,
    migrated_ids: &mut Vec<i64>,
    shutdown_rx: &watch::Receiver<bool>,
    jobs_shutdown_rx: &watch::Receiver<bool>,
    interrupted: Option<&mut InterruptedScans>,
) {
    if skip_backed_off_path(mount_protection, &from, next_backoff_warning)
        || skip_backed_off_path(mount_protection, &to, next_backoff_warning)
    {
        return;
    }
    let library_id = library.id;
    let raw_from = from.clone();
    let now = Instant::now();
    let (effective_from, handoff_guard) =
        resolve_rename_source(rename_handoffs, library_id, from, now);
    if let Some(guard) = handoff_guard {
        protection_handles.push(guard);
    }
    if skip_backed_off_path(mount_protection, &effective_from, next_backoff_warning) {
        return;
    }
    let mut interrupted = interrupted;
    execute_resolved_rename_locked(
        state,
        library,
        &effective_from,
        &to,
        mount_protection,
        protection_handles,
        remaining_mutations,
        rename_handoffs,
        effects,
        migrated_ids,
        shutdown_rx,
        jobs_shutdown_rx,
        interrupted.as_deref_mut(),
    )
    .await;

    // When a directory rename arrives (`ShowB -> ShowC`), also carry forward any
    // pending descendant handoffs recorded under `ShowB/...` (`ShowA/ep1 -> ShowB/ep1`).
    let descendants = rename_handoffs
        .map(|store| {
            lock_unpoisoned(store).take_descendants_at(
                library_id,
                &raw_from,
                now,
                RENAME_HANDOFF_TTL,
            )
        })
        .unwrap_or_default();
    for (pending_to, entry) in descendants {
        if let Some(guard) = entry.source_protection {
            protection_handles.push(guard);
        }
        let Ok(rel) = pending_to.strip_prefix(&raw_from) else {
            continue;
        };
        let rewritten_to = to.join(rel);
        if skip_backed_off_path(mount_protection, &entry.original_from, next_backoff_warning)
            || skip_backed_off_path(mount_protection, &rewritten_to, next_backoff_warning)
        {
            continue;
        }
        execute_resolved_rename_locked(
            state,
            library,
            &entry.original_from,
            &rewritten_to,
            mount_protection,
            protection_handles,
            remaining_mutations,
            rename_handoffs,
            effects,
            migrated_ids,
            shutdown_rx,
            jobs_shutdown_rx,
            interrupted.as_deref_mut(),
        )
        .await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_resolved_rename_locked(
    state: &IndexingService,
    library: &LibraryRow,
    effective_from: &Path,
    to: &Path,
    mount_protection: &SharedMountProtection,
    protection_handles: &[PathProtectionHandle],
    remaining_mutations: &[LibraryMutation],
    rename_handoffs: Option<&Arc<std::sync::Mutex<RenameHandoffStore>>>,
    effects: &mut BatchMutationEffects,
    migrated_ids: &mut Vec<i64>,
    shutdown_rx: &watch::Receiver<bool>,
    jobs_shutdown_rx: &watch::Receiver<bool>,
    interrupted: Option<&mut InterruptedScans>,
) {
    let library_id = library.id;
    state.indexing.unmark_recently_deleted_path(library_id, to);
    let action = prepare_rename_locked(
        state,
        library_id,
        effective_from,
        to,
        mount_protection,
        protection_handles,
        remaining_mutations,
        rename_handoffs,
        &mut effects.rescan_paths,
        migrated_ids,
    )
    .await;
    if matches!(
        action,
        RenameAction::DeleteSource | RenameAction::DeleteAndRescan
    ) {
        delete_single_path_locked(
            state,
            library,
            effective_from,
            0,
            mount_protection,
            effects,
            Some(shutdown_rx),
            Some(jobs_shutdown_rx),
            interrupted,
        )
        .await;
    }
    if matches!(
        action,
        RenameAction::RescanDestination | RenameAction::DeleteAndRescan
    ) {
        effects.rescan_paths.push(to.to_path_buf());
    }
}

fn record_unexecuted_deletes(
    library_id: i64,
    deletes: &[(PathBuf, u8)],
    interrupted: &mut InterruptedScans,
) {
    if deletes.is_empty() {
        return;
    }
    let target = interrupted.entry(Some(library_id)).or_default();
    for (path, _) in deletes {
        record_changed_sidecar_bounded(target, path);
    }
}

fn drain_interrupted_mutations(
    library_id: i64,
    remaining: impl IntoIterator<Item = LibraryMutation>,
    protection_handles: &mut Vec<PathProtectionHandle>,
    interrupted: &mut InterruptedScans,
) {
    for mutation in remaining {
        record_unexecuted_mutation(library_id, &mutation, interrupted);
        if let LibraryMutation::Rename { protections, .. } = mutation {
            protection_handles.extend(protections);
        }
    }
}

fn record_library_interrupted(interrupted: &mut Option<&mut InterruptedScans>, library_id: i64) {
    if let Some(interrupted) = interrupted.as_deref_mut() {
        interrupted.entry(Some(library_id)).or_default();
    }
}

async fn load_physical_library_for_mutations(
    state: &IndexingService,
    library_id: i64,
    mutations: &mut Vec<LibraryMutation>,
    protection_handles: &mut Vec<PathProtectionHandle>,
    effects: &mut BatchMutationEffects,
    is_cancelled: impl Fn() -> bool,
    interrupted: &mut InterruptedScans,
) -> Option<LibraryRow> {
    match libraries::get_by_id(&state.db, library_id).await {
        Ok(Some(library)) if !library.is_virtual() => Some(library),
        Ok(_) => {
            for mutation in mutations.drain(..) {
                if let LibraryMutation::Rename { protections, .. } = mutation {
                    protection_handles.extend(protections);
                }
            }
            None
        }
        Err(error) => {
            for mutation in mutations.drain(..) {
                if is_cancelled() {
                    record_unexecuted_mutation(library_id, &mutation, interrupted);
                }
                match mutation {
                    LibraryMutation::Rename { protections, .. } => {
                        protection_handles.extend(protections);
                    }
                    LibraryMutation::Delete { path, attempt } => {
                        effects
                            .failed_retries
                            .push(FailedDeleteRetry::from_db_error(
                                Some(library_id),
                                path,
                                attempt.saturating_add(1),
                                &error,
                            ));
                    }
                }
            }
            None
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_library_mutation_batch_locked(
    state: &IndexingService,
    library_id: i64,
    mut mutations: Vec<LibraryMutation>,
    mount_protection: &SharedMountProtection,
    rename_handoffs: &Arc<std::sync::Mutex<RenameHandoffStore>>,
    next_backoff_warning: &mut Instant,
    effects: &mut BatchMutationEffects,
    shutdown_rx: &watch::Receiver<bool>,
    jobs_shutdown_rx: &watch::Receiver<bool>,
    interrupted: &mut InterruptedScans,
) -> Vec<PathProtectionHandle> {
    let mut protection_handles = Vec::new();
    let is_cancelled = || *shutdown_rx.borrow() || *jobs_shutdown_rx.borrow();
    if is_cancelled() {
        drain_interrupted_mutations(library_id, mutations, &mut protection_handles, interrupted);
        return protection_handles;
    }

    let Some(library) = load_physical_library_for_mutations(
        state,
        library_id,
        &mut mutations,
        &mut protection_handles,
        effects,
        is_cancelled,
        interrupted,
    )
    .await
    else {
        return protection_handles;
    };

    let mut migrated_ids = Vec::new();
    let mut pending_deletes: Vec<(PathBuf, u8)> = Vec::new();
    let mut remaining = VecDeque::from(mutations);

    while let Some(mutation) = remaining.pop_front() {
        if is_cancelled() {
            record_unexecuted_deletes(library_id, &pending_deletes, interrupted);
            pending_deletes.clear();
            drain_interrupted_mutations(
                library_id,
                std::iter::once(mutation).chain(remaining),
                &mut protection_handles,
                interrupted,
            );
            break;
        }
        match mutation {
            LibraryMutation::Delete { path, attempt } => {
                pending_deletes.push((path, attempt));
            }
            LibraryMutation::Rename {
                from,
                to,
                protections,
            } => {
                if !pending_deletes.is_empty() {
                    let batch = std::mem::take(&mut pending_deletes);
                    delete_file_batch_locked(
                        state,
                        &library,
                        batch,
                        mount_protection,
                        effects,
                        Some(shutdown_rx),
                        Some(jobs_shutdown_rx),
                        Some(interrupted),
                    )
                    .await;
                }
                protection_handles.extend(protections);
                if is_cancelled() {
                    let target = interrupted.entry(Some(library_id)).or_default();
                    record_changed_sidecar_bounded(target, &to);
                    drain_interrupted_mutations(
                        library_id,
                        remaining,
                        &mut protection_handles,
                        interrupted,
                    );
                    break;
                }
                let remaining_slice = remaining.make_contiguous();
                handle_single_rename_locked(
                    state,
                    &library,
                    from,
                    to,
                    mount_protection,
                    &mut protection_handles,
                    remaining_slice,
                    Some(rename_handoffs),
                    next_backoff_warning,
                    effects,
                    &mut migrated_ids,
                    shutdown_rx,
                    jobs_shutdown_rx,
                    Some(interrupted),
                )
                .await;
            }
        }
    }

    if !pending_deletes.is_empty() {
        if is_cancelled() {
            record_unexecuted_deletes(library_id, &pending_deletes, interrupted);
        } else {
            delete_file_batch_locked(
                state,
                &library,
                pending_deletes,
                mount_protection,
                effects,
                Some(shutdown_rx),
                Some(jobs_shutdown_rx),
                Some(interrupted),
            )
            .await;
        }
    }

    if !migrated_ids.is_empty() {
        migrated_ids.sort_unstable();
        migrated_ids.dedup();
        notify_renamed_items(state, &migrated_ids).await;
    }

    protection_handles
}

async fn notify_renamed_items(state: &IndexingService, affected_ids: &[i64]) {
    state.media_cache.invalidate_media_read_cache().await;
    let updated_ids: Vec<String> = affected_ids
        .iter()
        .take(MAX_LIBRARY_CHANGED_ITEM_IDS)
        .map(ToString::to_string)
        .collect();
    broadcast_library_changed(state, &[], &[], &updated_ids, &[]);
}

/// Handle a same-library `Renamed { from -> to }` event atomically by updating
/// stored `path` values in PostgreSQL inside one transaction (preserving version
/// IDs, `user_item_data`, playlists, and collections), then triggering an
/// incremental scan on the destination for any sidecar/metadata updates.
#[allow(clippy::too_many_arguments)]
pub async fn handle_renamed_fs_event(
    state: &IndexingService,
    library_id: i64,
    from: &Path,
    to: &Path,
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
    scan_notify: &tokio::sync::Notify,
    deleted_media_tx: &mpsc::Sender<DeletedMediaEvent>,
    delete_retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    mount_protection: &SharedMountProtection,
    next_backoff_warning: &mut Instant,
) {
    if skip_backed_off_path(mount_protection, from, next_backoff_warning)
        || skip_backed_off_path(mount_protection, to, next_backoff_warning)
    {
        return;
    }
    state.indexing.unmark_recently_deleted_path(library_id, to);

    let mut effects = BatchMutationEffects::default();
    let mut migrated_ids = Vec::new();
    {
        // Serialize both native and CloudDrive migrations with the discovery
        // snapshot. Hold library_scan_lock ONCE across rename + fallback delete
        // using inner `_locked` helpers so DeleteAndRescan never self-deadlocks.
        let pending = PendingRename::register(mount_protection, library_id, from, to);
        let scan_lock = state.indexing.library_scan_lock(library_id);
        let _mutation = scan_lock.lock().await;
        // Drop the registration before releasing the mutex to the next scan.
        let _pending = pending;

        let action = prepare_rename_locked(
            state,
            library_id,
            from,
            to,
            mount_protection,
            &[],
            &[],
            None,
            &mut effects.rescan_paths,
            &mut migrated_ids,
        )
        .await;
        if !migrated_ids.is_empty() {
            notify_renamed_items(state, &migrated_ids).await;
        }
        if matches!(
            action,
            RenameAction::DeleteSource | RenameAction::DeleteAndRescan
        ) {
            match libraries::get_by_id(&state.db, library_id).await {
                Ok(Some(library)) if !library.is_virtual() => {
                    delete_single_path_locked(
                        state,
                        &library,
                        from,
                        0,
                        mount_protection,
                        &mut effects,
                        None,
                        None,
                        None,
                    )
                    .await;
                }
                Ok(_) => {}
                Err(error) => {
                    effects
                        .failed_retries
                        .push(FailedDeleteRetry::from_db_error(
                            Some(library_id),
                            from.to_path_buf(),
                            1,
                            &error,
                        ));
                }
            }
        }
        if matches!(
            action,
            RenameAction::RescanDestination | RenameAction::DeleteAndRescan
        ) {
            effects.rescan_paths.push(to.to_path_buf());
        }
    }

    for failure in effects.failed_retries {
        enqueue_delete_retry_classified(
            failure.retryable,
            &failure.error_message,
            delete_retries,
            failure.library_id,
            failure.path,
            failure.next_attempt,
        );
    }
    for removed in effects.deleted_events {
        emit_deleted_media_event(state, deleted_media_tx, removed).await;
    }
    if !effects.rescan_paths.is_empty() {
        for path in effects.rescan_paths {
            queue_incremental_scan_request(pending_scans, library_id, path).await;
        }
        scan_notify.notify_one();
    }
}

/// Unified realtime deletion handler shared by CloudDrive2 push events and
/// native filesystem watchers, enforcing mount health, delete-ratio safety
/// ceilings, library-scoped echo suppression, and bounded retries on DB errors.
#[allow(clippy::too_many_arguments)]
pub async fn handle_deleted_fs_event(
    state: &IndexingService,
    library_id: Option<i64>,
    path: &Path,
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
    scan_notify: &tokio::sync::Notify,
    deleted_media_tx: &mpsc::Sender<DeletedMediaEvent>,
    delete_retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    attempt: u8,
    mount_protection: &SharedMountProtection,
) {
    if let Some(lib_id) = library_id
        && state.indexing.was_recently_deleted_by_app(lib_id, path)
    {
        debug!(
            library_id = %lib_id,
            path = %path.display(),
            "Silently ignoring echoed delete for recently app-deleted path"
        );
        return;
    }

    // This also covers unindexed sidecars, whose parent would otherwise be
    // probed without going through the indexed item's mount checks.
    if path_backed_off(mount_protection, path) {
        debug!(path = %path.display(), "Skipping delete during mount probe backoff");
        return;
    }

    let mut effects = BatchMutationEffects::default();
    if let Some(lib_id) = library_id {
        {
            let scan_lock = state.indexing.library_scan_lock(lib_id);
            let _mutation = scan_lock.lock().await;
            match libraries::get_by_id(&state.db, lib_id).await {
                Ok(Some(library)) if !library.is_virtual() => {
                    delete_single_path_locked(
                        state,
                        &library,
                        path,
                        attempt,
                        mount_protection,
                        &mut effects,
                        None,
                        None,
                        None,
                    )
                    .await;
                }
                Ok(_) => {}
                Err(error) => {
                    effects
                        .failed_retries
                        .push(FailedDeleteRetry::from_db_error(
                            Some(lib_id),
                            path.to_path_buf(),
                            attempt.saturating_add(1),
                            &error,
                        ));
                }
            }
        }
        flush_single_delete_effects(
            state,
            Some(lib_id),
            pending_scans,
            scan_notify,
            deleted_media_tx,
            delete_retries,
            effects,
        )
        .await;
        return;
    }

    let outcome = remove_unresolved_deleted_media_item(state, path, mount_protection).await;
    match outcome {
        DeletedMediaRemovalOutcome::Removed(removed) => {
            emit_deleted_media_event(state, deleted_media_tx, removed).await;
        }
        DeletedMediaRemovalOutcome::Failed(error) => {
            enqueue_delete_retry(
                error,
                delete_retries,
                None,
                path.to_path_buf(),
                attempt.saturating_add(1),
            );
        }
        DeletedMediaRemovalOutcome::AmbiguousPath
        | DeletedMediaRemovalOutcome::BlockedByMountProtection
        | DeletedMediaRemovalOutcome::NotIndexed => {}
        DeletedMediaRemovalOutcome::DirectoryContainer { library_id } => {
            handle_deleted_directory_event(
                state,
                library_id,
                path,
                deleted_media_tx,
                delete_retries,
                attempt,
                mount_protection,
            )
            .await;
        }
    }
}

async fn flush_single_delete_effects(
    state: &IndexingService,
    library_id: Option<i64>,
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
    scan_notify: &tokio::sync::Notify,
    deleted_media_tx: &mpsc::Sender<DeletedMediaEvent>,
    delete_retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    effects: BatchMutationEffects,
) {
    for failure in effects.failed_retries {
        enqueue_delete_retry_classified(
            failure.retryable,
            &failure.error_message,
            delete_retries,
            failure.library_id,
            failure.path,
            failure.next_attempt,
        );
    }
    for removed in effects.deleted_events {
        emit_deleted_media_event(state, deleted_media_tx, removed).await;
    }
    if let Some(lib_id) = library_id
        && !effects.rescan_paths.is_empty()
    {
        for path in effects.rescan_paths {
            queue_incremental_scan_request(pending_scans, lib_id, path).await;
        }
        scan_notify.notify_one();
    }
}

/// Check the entire directory against the library's rolling ceiling before
/// deleting any descendants, including when the candidate list spans pages.
pub async fn handle_deleted_directory_event(
    state: &IndexingService,
    library_id: i64,
    dir_path: &Path,
    deleted_media_tx: &mpsc::Sender<DeletedMediaEvent>,
    delete_retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    attempt: u8,
    mount_protection: &SharedMountProtection,
) {
    let mut deleted_events = Vec::new();
    let result = {
        let scan_lock = state.indexing.library_scan_lock(library_id);
        let _mutation = scan_lock.lock().await;
        match libraries::get_by_id(&state.db, library_id).await {
            Ok(Some(library)) if !library.is_virtual() => delete_directory_descendants_locked(
                state,
                &library,
                dir_path,
                mount_protection,
                &mut deleted_events,
                None,
                None,
            )
            .await
            .map(|_| ()),
            Ok(_) => Ok(()),
            Err(error) => Err(error),
        }
    };
    // Emit DeletedMediaEvents for any committed chunks AFTER dropping library_scan_lock.
    for removed in deleted_events {
        emit_deleted_media_event(state, deleted_media_tx, removed).await;
    }
    if let Err(error) = result {
        enqueue_delete_retry(
            error,
            delete_retries,
            Some(library_id),
            dir_path.to_path_buf(),
            attempt.saturating_add(1),
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn delete_single_path_locked(
    state: &IndexingService,
    library: &LibraryRow,
    path: &Path,
    attempt: u8,
    mount_protection: &SharedMountProtection,
    effects: &mut BatchMutationEffects,
    shutdown_rx: Option<&watch::Receiver<bool>>,
    jobs_shutdown_rx: Option<&watch::Receiver<bool>>,
    interrupted: Option<&mut InterruptedScans>,
) {
    let library_id = library.id;
    if state.indexing.is_library_import_active(library_id)
        || state.indexing.was_recently_deleted_by_app(library_id, path)
        || path_backed_off(mount_protection, path)
    {
        return;
    }
    let path_str = path.to_string_lossy().to_string();
    let capture_webhook = state.events.has_deleted_webhook_subscribers()
        && !state.indexing.is_library_import_active(library_id);
    let row =
        match lookup_deleted_media_row(state, Some(library_id), &path_str, capture_webhook).await {
            Ok(row) => row,
            Err(DeletedMediaRemovalOutcome::Failed(error)) => {
                effects
                    .failed_retries
                    .push(FailedDeleteRetry::from_db_error(
                        Some(library_id),
                        path.to_path_buf(),
                        attempt.saturating_add(1),
                        &error,
                    ));
                return;
            }
            Err(_) => return,
        };

    let Some(row) = row else {
        if emby_scanner::formats::is_media_file(path) {
            return;
        }
        if is_sidecar_file(path) {
            if let Ok(true) = sidecar_parent_exists(state, library_id, path, mount_protection).await
            {
                effects.rescan_paths.push(path.to_path_buf());
            }
            return;
        }
        match delete_directory_descendants_locked(
            state,
            library,
            path,
            mount_protection,
            &mut effects.deleted_events,
            shutdown_rx,
            jobs_shutdown_rx,
        )
        .await
        {
            Ok(true) => {
                if let Some(interrupted) = interrupted {
                    interrupted.entry(Some(library_id)).or_default();
                }
            }
            Ok(false) => {}
            Err(error) => {
                effects
                    .failed_retries
                    .push(FailedDeleteRetry::from_db_error(
                        Some(library_id),
                        path.to_path_buf(),
                        attempt.saturating_add(1),
                        &error,
                    ));
            }
        }
        return;
    };

    if is_directory_container(&row.r#type) {
        match delete_directory_descendants_locked(
            state,
            library,
            path,
            mount_protection,
            &mut effects.deleted_events,
            shutdown_rx,
            jobs_shutdown_rx,
        )
        .await
        {
            Ok(true) => {
                if let Some(interrupted) = interrupted {
                    interrupted.entry(Some(library_id)).or_default();
                }
            }
            Ok(false) => {}
            Err(error) => {
                effects
                    .failed_retries
                    .push(FailedDeleteRetry::from_db_error(
                        Some(library_id),
                        path.to_path_buf(),
                        attempt.saturating_add(1),
                        &error,
                    ));
            }
        }
        return;
    }

    match remove_indexed_media_row_locked(
        state,
        library,
        row,
        path,
        mount_protection,
        capture_webhook,
    )
    .await
    {
        DeletedMediaRemovalOutcome::Removed(removed) => effects.deleted_events.push(removed),
        DeletedMediaRemovalOutcome::Failed(error) => {
            effects
                .failed_retries
                .push(FailedDeleteRetry::from_db_error(
                    Some(library_id),
                    path.to_path_buf(),
                    attempt.saturating_add(1),
                    &error,
                ));
        }
        _ => {}
    }
}

async fn partition_delete_batch_paths(
    state: &IndexingService,
    library_id: i64,
    unique_paths: &[(PathBuf, u8)],
    mount_protection: &SharedMountProtection,
    effects: &mut BatchMutationEffects,
) -> (Vec<(items::DeleteCandidateRow, u8)>, Vec<(PathBuf, u8)>) {
    let mut indexed_files = Vec::new();
    let mut directory_targets = Vec::new();
    for chunk in unique_paths.chunks(REALTIME_DELETE_CHUNK_SIZE) {
        let path_strings: Vec<String> = chunk
            .iter()
            .map(|(p, _)| p.to_string_lossy().into_owned())
            .collect();
        let rows =
            match items::delete_candidates_by_paths(&state.db, library_id, &path_strings).await {
                Ok(rows) => rows,
                Err(error) => {
                    for (path, attempt) in chunk {
                        effects
                            .failed_retries
                            .push(FailedDeleteRetry::from_db_error(
                                Some(library_id),
                                path.clone(),
                                attempt.saturating_add(1),
                                &error,
                            ));
                    }
                    continue;
                }
            };
        let mut by_path: HashMap<String, items::DeleteCandidateRow> = rows
            .into_iter()
            .map(|row| (row.path.clone(), row))
            .collect();
        for ((path, attempt), path_str) in chunk.iter().zip(path_strings) {
            if let Some(row) = by_path.remove(&path_str) {
                if is_directory_container(&row.item_type) {
                    directory_targets.push((path.clone(), *attempt));
                } else {
                    indexed_files.push((row, *attempt));
                }
            } else if emby_scanner::formats::is_media_file(path) {
                continue;
            } else if is_sidecar_file(path) {
                if let Ok(true) =
                    sidecar_parent_exists(state, library_id, path, mount_protection).await
                {
                    effects.rescan_paths.push(path.clone());
                }
            } else {
                directory_targets.push((path.clone(), *attempt));
            }
        }
    }
    (indexed_files, directory_targets)
}

fn is_shutdown_signaled(
    shutdown_rx: Option<&watch::Receiver<bool>>,
    jobs_shutdown_rx: Option<&watch::Receiver<bool>>,
) -> bool {
    shutdown_rx.is_some_and(|rx| *rx.borrow()) || jobs_shutdown_rx.is_some_and(|rx| *rx.borrow())
}

async fn wait_optional_shutdown(rx: Option<&mut watch::Receiver<bool>>) {
    match rx {
        Some(rx) => wait_for_shutdown(rx).await,
        None => std::future::pending().await,
    }
}

async fn probe_with_shutdown<T>(
    probe: impl Future<Output = T>,
    shutdown: Option<&mut watch::Receiver<bool>>,
    jobs_shutdown: Option<&mut watch::Receiver<bool>>,
) -> Option<T> {
    tokio::select! {
        biased;
        _ = wait_optional_shutdown(shutdown) => None,
        _ = wait_optional_shutdown(jobs_shutdown) => None,
        outcome = probe => Some(outcome),
    }
}

struct ProbedDeleteCandidates<T> {
    confirmed: Vec<T>,
    interrupted: bool,
    timed_out_roots: HashSet<PathBuf>,
}

#[allow(clippy::too_many_arguments)]
async fn probe_delete_candidates_with<T, F, Fut>(
    items: Vec<T>,
    protection: &RealtimeDeleteProtection<'_>,
    library_id: i64,
    indexing: &IndexingState,
    shutdown_rx: Option<&watch::Receiver<bool>>,
    jobs_shutdown_rx: Option<&watch::Receiver<bool>>,
    path_of: impl Fn(&T) -> (&Path, &str),
    mut probe_fn: F,
) -> ProbedDeleteCandidates<T>
where
    F: FnMut(PathBuf) -> Fut,
    Fut: Future<Output = PathMissingOutcome>,
{
    let mut confirmed: Vec<T> = Vec::with_capacity(items.len());
    let mut timed_out_roots: HashSet<PathBuf> = HashSet::new();
    let mut shutdown = shutdown_rx.cloned();
    let mut jobs_shutdown = jobs_shutdown_rx.cloned();
    let mut interrupted = false;

    for item in items {
        if is_shutdown_signaled(shutdown.as_ref(), jobs_shutdown.as_ref()) {
            interrupted = true;
            break;
        }
        let (path, item_type) = path_of(&item);
        if is_directory_container(item_type)
            || indexing.was_recently_deleted_by_app(library_id, path)
            || timed_out_roots
                .iter()
                .any(|failed| path.starts_with(failed))
        {
            continue;
        }
        let root = protection.root_for_path(path).map(Path::to_path_buf);
        if root
            .as_deref()
            .is_some_and(|r| protection.is_root_backed_off(r))
        {
            continue;
        }
        let probe_path = path.to_path_buf();
        let Some(outcome) = probe_with_shutdown(
            probe_fn(probe_path),
            shutdown.as_mut(),
            jobs_shutdown.as_mut(),
        )
        .await
        else {
            interrupted = true;
            break;
        };
        match outcome {
            PathMissingOutcome::Missing => confirmed.push(item),
            PathMissingOutcome::Present
            | PathMissingOutcome::Unconfirmed {
                timed_out: false, ..
            } => {}
            PathMissingOutcome::Unconfirmed {
                root: failed_root,
                timed_out: true,
            } => {
                if let Some(failed) = failed_root.or(root) {
                    confirmed.retain(|kept| !path_of(kept).0.starts_with(&failed));
                    timed_out_roots.insert(failed);
                }
            }
        }
    }

    ProbedDeleteCandidates {
        confirmed,
        interrupted,
        timed_out_roots,
    }
}

/// Batched realtime file deletion (`M3-OPT-1`): confirms missing files BEFORE
/// reserving delete budget so stale events never trip the circuit breaker, then
/// processes chunks of up to `REALTIME_DELETE_CHUNK_SIZE` (200) items with 1
/// mount/sentinel/witness check and 1 batched DB transaction per chunk.
#[allow(clippy::too_many_arguments)]
async fn delete_file_batch_locked(
    state: &IndexingService,
    library: &LibraryRow,
    batch: Vec<(PathBuf, u8)>,
    mount_protection: &SharedMountProtection,
    effects: &mut BatchMutationEffects,
    shutdown_rx: Option<&watch::Receiver<bool>>,
    jobs_shutdown_rx: Option<&watch::Receiver<bool>>,
    mut interrupted: Option<&mut InterruptedScans>,
) {
    if state.indexing.is_library_import_active(library.id) {
        return;
    }
    if batch.len() == 1 {
        if let Some((path, attempt)) = batch.into_iter().next() {
            delete_single_path_locked(
                state,
                library,
                &path,
                attempt,
                mount_protection,
                effects,
                shutdown_rx,
                jobs_shutdown_rx,
                interrupted,
            )
            .await;
        }
        return;
    }

    let library_id = library.id;
    let mut unique_paths: Vec<(PathBuf, u8)> = Vec::with_capacity(batch.len());
    let mut seen: HashMap<PathBuf, usize> = HashMap::with_capacity(batch.len());
    for (path, attempt) in batch {
        if state
            .indexing
            .was_recently_deleted_by_app(library_id, &path)
            || path_backed_off(mount_protection, &path)
        {
            continue;
        }
        if let Some(&idx) = seen.get(&path) {
            unique_paths[idx].1 = unique_paths[idx].1.min(attempt);
        } else {
            seen.insert(path.clone(), unique_paths.len());
            unique_paths.push((path, attempt));
        }
    }
    if unique_paths.is_empty() {
        return;
    }

    let (indexed_files, directory_targets) =
        partition_delete_batch_paths(state, library_id, &unique_paths, mount_protection, effects)
            .await;

    if !indexed_files.is_empty() {
        let stopped = execute_batched_indexed_file_deletes_locked(
            state,
            library,
            indexed_files,
            mount_protection,
            effects,
            shutdown_rx,
            jobs_shutdown_rx,
            interrupted.as_deref_mut(),
        )
        .await;
        if stopped {
            return;
        }
    }

    for (dir_path, attempt) in directory_targets {
        if is_shutdown_signaled(shutdown_rx, jobs_shutdown_rx) {
            if let Some(interrupted) = interrupted.as_deref_mut() {
                interrupted.entry(Some(library_id)).or_default();
            }
            break;
        }
        match delete_directory_descendants_locked(
            state,
            library,
            &dir_path,
            mount_protection,
            &mut effects.deleted_events,
            shutdown_rx,
            jobs_shutdown_rx,
        )
        .await
        {
            Ok(true) => {
                if let Some(interrupted) = interrupted.as_deref_mut() {
                    interrupted.entry(Some(library_id)).or_default();
                }
                break;
            }
            Ok(false) => {}
            Err(error) => {
                effects
                    .failed_retries
                    .push(FailedDeleteRetry::from_db_error(
                        Some(library_id),
                        dir_path,
                        attempt.saturating_add(1),
                        &error,
                    ));
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_batched_indexed_file_deletes_locked(
    state: &IndexingService,
    library: &LibraryRow,
    indexed_files: Vec<(items::DeleteCandidateRow, u8)>,
    mount_protection: &SharedMountProtection,
    effects: &mut BatchMutationEffects,
    shutdown_rx: Option<&watch::Receiver<bool>>,
    jobs_shutdown_rx: Option<&watch::Receiver<bool>>,
    mut interrupted: Option<&mut InterruptedScans>,
) -> bool {
    let raw_paths: Vec<&Path> = indexed_files
        .iter()
        .map(|(row, _)| Path::new(&row.path))
        .collect();
    let Some(protection) =
        RealtimeDeleteProtection::for_library_paths(mount_protection, library, &raw_paths).await
    else {
        return false;
    };
    let valid_files: Vec<(items::DeleteCandidateRow, u8)> = indexed_files
        .into_iter()
        .filter(|(row, _)| protection.contains_path(Path::new(&row.path)))
        .collect();
    if valid_files.is_empty() {
        return false;
    }

    // Confirm missing paths BEFORE reserving delete budget so stale events on
    // still-present files never trip the 10-minute circuit breaker and timed-out
    // roots are backed off and dropped before touching the database.
    let protection_ref = &protection;
    let probed = probe_delete_candidates_with(
        valid_files,
        protection_ref,
        library.id,
        &state.indexing,
        shutdown_rx,
        jobs_shutdown_rx,
        |(row, _)| (Path::new(&row.path), &row.item_type),
        |path| async move { protection_ref.probe_path_missing(&path).await },
    )
    .await;
    if probed.interrupted {
        record_library_interrupted(&mut interrupted, library.id);
        return true;
    }
    let confirmed_files = probed.confirmed;
    if confirmed_files.is_empty() {
        return false;
    }

    let confirmed_paths: Vec<&Path> = confirmed_files
        .iter()
        .map(|(row, _)| Path::new(&row.path))
        .collect();
    let mut budget = match protection
        .reserve_batch(&state.db, &confirmed_paths, current_delete_limits(state))
        .await
    {
        Ok(Some(budget)) => budget,
        Ok(None) => return false,
        Err(error) => {
            for (row, attempt) in confirmed_files {
                effects
                    .failed_retries
                    .push(FailedDeleteRetry::from_db_error(
                        Some(library.id),
                        PathBuf::from(row.path),
                        attempt.saturating_add(1),
                        &error,
                    ));
            }
            return false;
        }
    };

    for (chunk_idx, chunk) in confirmed_files
        .chunks(REALTIME_DELETE_CHUNK_SIZE)
        .enumerate()
    {
        if is_shutdown_signaled(shutdown_rx, jobs_shutdown_rx) {
            record_library_interrupted(&mut interrupted, library.id);
            return true;
        }
        if budget.exhausted() {
            break;
        }
        if chunk_idx > 0 {
            let chunk_paths: Vec<&Path> =
                chunk.iter().map(|(row, _)| Path::new(&row.path)).collect();
            if !protection.check_chunk_health_for_paths(&chunk_paths).await {
                break;
            }
        }
        let chunk_reserved = chunk.len().min(budget.remaining());
        let rows: Vec<&items::DeleteCandidateRow> =
            chunk.iter().take(chunk_reserved).map(|(r, _)| r).collect();
        match execute_deleted_media_chunk_locked(
            state,
            library,
            &protection,
            &mut budget,
            &rows,
            chunk_reserved,
            chunk_idx > 0,
            shutdown_rx,
            jobs_shutdown_rx,
        )
        .await
        {
            Ok(mut outcome) => {
                effects.deleted_events.append(&mut outcome.events);
                if outcome.interrupted {
                    record_library_interrupted(&mut interrupted, library.id);
                    return true;
                }
            }
            Err(error) => {
                // Only fail/retry the unfinished sub-scope (this failed chunk
                // and any later unstarted chunks); earlier committed chunks stay done.
                let start_offset = chunk_idx * REALTIME_DELETE_CHUNK_SIZE;
                for (row, attempt) in &confirmed_files[start_offset..] {
                    effects
                        .failed_retries
                        .push(FailedDeleteRetry::from_db_error(
                            Some(library.id),
                            PathBuf::from(&row.path),
                            attempt.saturating_add(1),
                            &error,
                        ));
                }
                break;
            }
        }
    }
    false
}

struct DeletedChunkOutcome {
    events: Vec<DeletedMediaEvent>,
    interrupted: bool,
    had_timeout: bool,
}

#[allow(clippy::too_many_arguments)]
async fn execute_deleted_media_chunk_locked(
    state: &IndexingService,
    library: &LibraryRow,
    protection: &RealtimeDeleteProtection<'_>,
    budget: &mut DeleteBudgetGuard,
    rows: &[&items::DeleteCandidateRow],
    chunk_reserved: usize,
    reprobe: bool,
    shutdown_rx: Option<&watch::Receiver<bool>>,
    jobs_shutdown_rx: Option<&watch::Receiver<bool>>,
) -> emby_db::DbResult<DeletedChunkOutcome> {
    let (confirmed_rows, had_timeout) = if reprobe {
        let probed = probe_delete_candidates_with(
            rows.to_vec(),
            protection,
            library.id,
            &state.indexing,
            shutdown_rx,
            jobs_shutdown_rx,
            |row| (Path::new(&row.path), &row.item_type),
            |path| async move { protection.probe_path_missing(&path).await },
        )
        .await;
        if probed.interrupted {
            return Ok(DeletedChunkOutcome {
                events: Vec::new(),
                interrupted: true,
                had_timeout: !probed.timed_out_roots.is_empty(),
            });
        }
        (probed.confirmed, !probed.timed_out_roots.is_empty())
    } else {
        let filtered: Vec<&items::DeleteCandidateRow> = rows
            .iter()
            .copied()
            .filter(|row| {
                let path = Path::new(&row.path);
                !is_directory_container(&row.item_type)
                    && !state.indexing.was_recently_deleted_by_app(library.id, path)
                    && !protection
                        .root_for_path(path)
                        .is_some_and(|root| protection.is_root_backed_off(root))
            })
            .collect();
        (filtered, false)
    };

    let mut candidates: Vec<(i64, String)> = Vec::with_capacity(confirmed_rows.len());
    let mut meta_by_id: HashMap<i64, (Option<i64>, Option<i64>)> =
        HashMap::with_capacity(confirmed_rows.len());
    for row in confirmed_rows {
        meta_by_id.insert(row.id, (row.season_id, row.series_id));
        candidates.push((row.id, row.path.clone()));
    }

    if candidates.is_empty() {
        budget.commit(
            chunk_reserved,
            &items::DeletedMediaCleanup::default(),
            &protection.roots,
        );
        return Ok(DeletedChunkOutcome {
            events: Vec::new(),
            interrupted: false,
            had_timeout,
        });
    }

    let capture_webhook = state.events.has_deleted_webhook_subscribers()
        && !state.indexing.is_library_import_active(library.id);
    let mut summaries = if capture_webhook {
        let candidate_ids: Vec<i64> = candidates.iter().map(|(id, _)| *id).collect();
        match items::deletion_summaries(&state.db, &candidate_ids).await {
            Ok(summaries) => summaries,
            Err(error) => {
                warn!(
                    library_id = library.id,
                    %error,
                    "Failed to load item snapshots for realtime library.deleted webhook"
                );
                Vec::new()
            }
        }
    } else {
        Vec::new()
    };

    let cleanup = items::delete_many_matching_paths(&state.db, library, &candidates).await?;
    budget.commit(chunk_reserved, &cleanup, &protection.roots);

    if cleanup.version_ids.is_empty() {
        return Ok(DeletedChunkOutcome {
            events: Vec::new(),
            interrupted: false,
            had_timeout,
        });
    }

    debug!(
        library_id = library.id,
        count = cleanup.version_ids.len(),
        "Auto-removed batched deleted media files"
    );
    remove_deleted_media_cache(state, &cleanup).await;

    let deleted_set: HashSet<i64> = cleanup.version_ids.iter().copied().collect();
    if capture_webhook && !state.indexing.is_library_import_active(library.id) {
        summaries.retain(|item| {
            deleted_set.contains(&item.id) && matches!(item.item_type.as_str(), "Movie" | "Episode")
        });
        if !summaries.is_empty() {
            state
                .events
                .emit_webhook(emby_core::webhook::WebhookEvent::LibraryDeleted {
                    library_id: library.id,
                    items: summaries,
                });
        }
    }

    let deleted_events = cleanup
        .version_ids
        .iter()
        .map(|&item_id| {
            let (season_id, series_id) = meta_by_id.get(&item_id).copied().unwrap_or((None, None));
            DeletedMediaEvent {
                library_id: library.id,
                item_id,
                season_id,
                series_id,
            }
        })
        .collect();
    Ok(DeletedChunkOutcome {
        events: deleted_events,
        interrupted: false,
        had_timeout,
    })
}

async fn fetch_directory_delete_page(
    state: &IndexingService,
    library_id: i64,
    prefix: &str,
    cursor: Option<i64>,
    chunk_size: usize,
) -> emby_db::DbResult<(Vec<(i64, String)>, Option<i64>, bool)> {
    let mut page = items::list_scoped_physical_paths_after(
        &state.db,
        library_id,
        &[prefix],
        cursor,
        (chunk_size + 1) as i64,
    )
    .await?;
    // Determine truncation before filtering app-deleted paths.
    let has_more = page.len() > chunk_size;
    if has_more {
        page.truncate(chunk_size);
    }
    let next_cursor = page.last().map(|(id, _)| *id);
    page.retain(|(_, child)| {
        !state
            .indexing
            .was_recently_deleted_by_app(library_id, Path::new(child))
    });
    Ok((page, next_cursor, has_more))
}

/// Chunked directory descendant deletion (`M3-OPT-1`): caller ALREADY holds
/// `library_scan_lock(library.id)`. Reserves overall delete budget once, then
/// processes keyset chunks of `REALTIME_DELETE_CHUNK_SIZE` (200) items with 1
/// mount/sentinel/witness check and 1 batched DB transaction per chunk.
/// Returns `Ok(true)` when stopped early by shutdown.
async fn delete_directory_descendants_locked(
    state: &IndexingService,
    library: &LibraryRow,
    dir_path: &Path,
    mount_protection: &SharedMountProtection,
    deleted_events: &mut Vec<DeletedMediaEvent>,
    shutdown_rx: Option<&watch::Receiver<bool>>,
    jobs_shutdown_rx: Option<&watch::Receiver<bool>>,
) -> emby_db::DbResult<bool> {
    let library_id = library.id;
    if state.indexing.is_library_import_active(library_id) {
        return Ok(false);
    }
    let prefix = dir_path.to_string_lossy();
    let chunk_size = REALTIME_DELETE_CHUNK_SIZE;
    let (mut page, mut cursor, mut has_more) =
        fetch_directory_delete_page(state, library_id, &prefix, None, chunk_size).await?;
    if page.is_empty() && !has_more {
        return Ok(false);
    }
    let Some(protection) =
        RealtimeDeleteProtection::for_path(mount_protection, library, dir_path).await
    else {
        return Ok(false);
    };
    if !protection.path_is_missing(dir_path).await {
        return Ok(false);
    }
    let missing_count = if has_more {
        items::count_library_paths_under_prefix(&state.db, library_id, &prefix).await?
    } else {
        page.len()
    };
    if missing_count == 0 {
        return Ok(false);
    }
    let Some(mut budget) = protection
        .reserve(
            &state.db,
            dir_path,
            missing_count,
            current_delete_limits(state),
        )
        .await?
    else {
        return Ok(false);
    };

    // New rows can appear between page reads. Never exceed the original approval.
    let max_pages = (missing_count / chunk_size.max(1)).saturating_add(4);
    for page_idx in 0..max_pages {
        if is_shutdown_signaled(shutdown_rx, jobs_shutdown_rx) {
            return Ok(true);
        }
        if budget.exhausted() {
            break;
        }
        if page_idx > 0 && !protection.check_chunk_health().await {
            break;
        }
        let mut current = std::mem::take(&mut page);
        if current.len() > budget.remaining() {
            current.truncate(budget.remaining());
        }
        let chunk_reserved = current.len();
        if chunk_reserved > 0 {
            let chunk_paths: Vec<String> = current.into_iter().map(|(_, path)| path).collect();
            let rows =
                items::delete_candidates_by_paths(&state.db, library_id, &chunk_paths).await?;
            let row_refs: Vec<&items::DeleteCandidateRow> = rows.iter().collect();
            let mut outcome = execute_deleted_media_chunk_locked(
                state,
                library,
                &protection,
                &mut budget,
                &row_refs,
                chunk_reserved,
                true,
                shutdown_rx,
                jobs_shutdown_rx,
            )
            .await?;
            deleted_events.append(&mut outcome.events);
            if outcome.interrupted {
                return Ok(true);
            }
            if outcome.had_timeout {
                break;
            }
        }
        if !has_more || budget.exhausted() {
            break;
        }
        (page, cursor, has_more) =
            fetch_directory_delete_page(state, library_id, &prefix, cursor, chunk_size).await?;
        if page.is_empty() && !has_more {
            break;
        }
    }
    Ok(false)
}

pub enum DeletedMediaRemovalOutcome {
    Removed(DeletedMediaEvent),
    DirectoryContainer { library_id: i64 },
    NotIndexed,
    AmbiguousPath,
    BlockedByMountProtection,
    Failed(emby_db::DbError),
}

async fn lookup_deleted_media_row(
    state: &IndexingService,
    library_id: Option<i64>,
    path_str: &str,
    capture_webhook: bool,
) -> Result<Option<emby_db::models::MediaItemRow>, DeletedMediaRemovalOutcome> {
    let fields = items::MediaItemFields {
        images: false,
        provider_ids: capture_webhook,
        ..items::MediaItemFields::BASIC
    };
    items::get_by_path_projected(&state.db, library_id, path_str, fields)
        .await
        .map_err(|error| {
            if matches!(error, emby_db::DbError::Conflict(_)) {
                warn!(path_str, %error, "Ambiguous deleted media path");
                DeletedMediaRemovalOutcome::AmbiguousPath
            } else {
                DeletedMediaRemovalOutcome::Failed(error)
            }
        })
}

async fn remove_unresolved_deleted_media_item(
    state: &IndexingService,
    path: &Path,
    mount_protection: &SharedMountProtection,
) -> DeletedMediaRemovalOutcome {
    let path_str = path.to_string_lossy().to_string();
    let capture_webhook = state.events.has_deleted_webhook_subscribers();
    let Some(row) = (match lookup_deleted_media_row(state, None, &path_str, capture_webhook).await {
        Ok(row) => row,
        Err(outcome) => return outcome,
    }) else {
        return DeletedMediaRemovalOutcome::NotIndexed;
    };
    if is_directory_container(&row.r#type) {
        return DeletedMediaRemovalOutcome::DirectoryContainer {
            library_id: row.library_id,
        };
    }
    // Retain the handle through the path-checked delete, so import admission
    // sees this in-flight removal even after the short gate is released.
    let gate = state.indexing.library_scan_lock(row.library_id);
    {
        let _mutation = gate.lock().await;
        if state.indexing.is_library_import_active(row.library_id) {
            return DeletedMediaRemovalOutcome::BlockedByMountProtection;
        }
    }
    let library = match libraries::get_by_id(&state.db, row.library_id).await {
        Ok(Some(library)) if !library.is_virtual() => library,
        Ok(_) => return DeletedMediaRemovalOutcome::BlockedByMountProtection,
        Err(error) => return DeletedMediaRemovalOutcome::Failed(error),
    };
    remove_indexed_media_row_locked(
        state,
        &library,
        row,
        path,
        mount_protection,
        capture_webhook,
    )
    .await
}

async fn remove_indexed_media_row_locked(
    state: &IndexingService,
    library: &LibraryRow,
    row: emby_db::models::MediaItemRow,
    path: &Path,
    mount_protection: &SharedMountProtection,
    capture_webhook: bool,
) -> DeletedMediaRemovalOutcome {
    let path_str = path.to_string_lossy().to_string();
    let Some(protection) =
        RealtimeDeleteProtection::for_path(mount_protection, library, path).await
    else {
        return DeletedMediaRemovalOutcome::BlockedByMountProtection;
    };
    let mut budget = match protection
        .approve_file(&state.db, path, None, current_delete_limits(state))
        .await
    {
        Ok(Some(budget)) => budget,
        Ok(None) => return DeletedMediaRemovalOutcome::BlockedByMountProtection,
        Err(error) => return DeletedMediaRemovalOutcome::Failed(error),
    };

    let candidate = [(row.id, path_str.clone())];
    let cleanup = match items::delete_many_matching_paths(&state.db, library, &candidate).await {
        Ok(cleanup) => cleanup,
        Err(error) => {
            return DeletedMediaRemovalOutcome::Failed(error);
        }
    };

    // A concurrent removal or rename consumes no budget and owns no cleanup.
    if cleanup.version_ids.is_empty() {
        return DeletedMediaRemovalOutcome::NotIndexed;
    }
    budget.commit(1, &cleanup, &protection.roots);

    debug!("Auto-removed deleted file: {path_str}");
    remove_deleted_media_cache(state, &cleanup).await;
    if capture_webhook
        && !state.indexing.is_library_import_active(row.library_id)
        && matches!(row.r#type.as_str(), "Movie" | "Episode")
    {
        state
            .events
            .emit_webhook(emby_core::webhook::WebhookEvent::LibraryDeleted {
                library_id: row.library_id,
                items: vec![row.to_deleted_webhook_summary()],
            });
    }
    DeletedMediaRemovalOutcome::Removed(DeletedMediaEvent {
        library_id: row.library_id,
        item_id: row.id,
        season_id: row.season_id,
        series_id: row.series_id,
    })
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

fn scan_is_cancelled(cancel_rx: &Option<watch::Receiver<bool>>) -> bool {
    cancel_rx.as_ref().is_some_and(|rx| *rx.borrow())
}

pub fn existing_item_needs_metadata_refresh(
    is_incremental_scan: bool,
    not_scraped: bool,
    missing_images: bool,
    missing_tvdb_crosswalk: bool,
    has_local_nfo: bool,
    has_local_images: bool,
) -> bool {
    if is_incremental_scan {
        (not_scraped && has_local_nfo) || (missing_images && has_local_images)
    } else {
        not_scraped || missing_images || missing_tvdb_crosswalk
    }
}

#[derive(Clone, Copy)]
struct IncrementalScan<'a> {
    paths: &'a HashSet<PathBuf>,
    collapsed: bool,
}

/// Settings shared by discovery, reconciliation and background enrichment for one library.
pub struct LibraryScan {
    delete_policy: LibraryDeletePolicy,
    reconcile_dirs: Vec<PathBuf>,
    protection: SharedMountProtection,
    delete_settings_ready: bool,
    scan_start_generation: u64,
    state: IndexingService,
    lib: LibraryRow,
    library_paths: Vec<PathBuf>,
    managed_subtitles_dir: PathBuf,
    opts: serde_json::Value,
    cancel_rx: Option<watch::Receiver<bool>>,
    is_incremental_scan: bool,
    manual_metadata_refresh: bool,
    changed_sidecars: HashSet<PathBuf>,
    skip_enrichment: bool,
    refresh_metadata: bool,
    extract_media_info: bool,
    detect_markers_after_scan: bool,
    extract_previews_after_scan: bool,
    central_mediainfo_dir_exists: bool,
    read_series_local_metadata: bool,
    tvdb_available: bool,
    enhancements: EnhancementConfig,
    provider_bundle: ProviderBundle,
    metadata_lang: String,
    proxy_url: Option<String>,
}

/// 扫描媒体库，把发现的文件写入数据库，并触发后续自动处理。
#[cfg(any(test, feature = "test-support"))]
pub async fn run_library_scan(
    state: &IndexingService,
    library_id: Option<i64>,
    incremental_paths: Option<&std::collections::HashSet<PathBuf>>,
    skip_enrichment: bool,
    include_active_imports: bool,
    cancel_rx: Option<watch::Receiver<bool>>,
    mount_protection: Option<&SharedMountProtection>,
) -> anyhow::Result<()> {
    run_library_scan_with_sidecars(
        state,
        library_id,
        incremental_paths.map(|paths| IncrementalScan {
            paths,
            collapsed: false,
        }),
        None,
        incremental_paths.is_none(),
        skip_enrichment,
        include_active_imports,
        cancel_rx,
        mount_protection,
    )
    .await
}

async fn run_library_scan_targets<F, Fut>(
    targets: Vec<i64>,
    is_global: bool,
    cancel_rx: &Option<watch::Receiver<bool>>,
    mut scan_one: F,
) -> anyhow::Result<()>
where
    F: FnMut(i64) -> Fut,
    Fut: Future<Output = anyhow::Result<()>>,
{
    let mut failures = Vec::new();
    for target_id in targets {
        if scan_is_cancelled(cancel_rx) {
            info!(
                library_id = target_id,
                "Library scan cancelled before starting library"
            );
            break;
        }
        if let Err(error) = scan_one(target_id).await {
            if !is_global {
                return Err(error);
            }
            warn!(
                library_id = target_id,
                %error,
                "Library scan failed during global scan; continuing remaining libraries"
            );
            if error.is::<MountUnavailable>() {
                failures.push(error.to_string());
            } else {
                failures.push(format!("Library {target_id}: {error}"));
            }
        }
    }
    if !failures.is_empty() && !scan_is_cancelled(cancel_rx) {
        anyhow::bail!("{}", failures.join("; "));
    }
    Ok(())
}

async fn acquire_scan_lock_cancelable<'a>(
    lock: &'a tokio::sync::Mutex<()>,
    cancel_rx: &Option<watch::Receiver<bool>>,
) -> Option<tokio::sync::MutexGuard<'a, ()>> {
    if scan_is_cancelled(cancel_rx) {
        return None;
    }
    let Some(rx) = cancel_rx else {
        return Some(lock.lock().await);
    };
    let mut cancel = rx.clone();
    tokio::select! {
        biased;
        _ = cancel.wait_for(|&cancelled| cancelled) => None,
        guard = lock.lock() => Some(guard),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_library_scan_with_sidecars(
    state: &IndexingService,
    library_id: Option<i64>,
    incremental: Option<IncrementalScan<'_>>,
    extra_changed_sidecars: Option<&std::collections::HashSet<PathBuf>>,
    manual_metadata_refresh: bool,
    skip_enrichment: bool,
    include_active_imports: bool,
    cancel_rx: Option<watch::Receiver<bool>>,
    mount_protection: Option<&SharedMountProtection>,
) -> anyhow::Result<()> {
    if scan_is_cancelled(&cancel_rx) {
        return Ok(());
    }

    // Collect changed `.nfo` and local artwork paths from both direct incremental
    // event paths and any sidecars preserved prior to directory-burst collapse.
    let mut changed_sidecars = extra_changed_sidecars.cloned().unwrap_or_default();
    if let Some(input) = incremental {
        for path in input.paths {
            if emby_scanner::formats::is_nfo_file(path)
                || emby_scanner::formats::is_image_file(path)
            {
                changed_sidecars.insert(path.clone());
            }
        }
    }

    let is_global = library_id.is_none();
    let targets = match library_id {
        Some(id) => vec![id],
        None => libraries::physical_ids(&state.db).await?,
    };

    // 读取运行时配置
    let rt = state.runtime_config.read().await.clone();
    let protection = mount_protection
        .cloned()
        .unwrap_or_else(|| Arc::new(std::sync::Mutex::new(MountProtectionState::new())));
    run_library_scan_targets(targets, is_global, &cancel_rx, |target_id| {
        let cancel_rx = &cancel_rx;
        let changed_sidecars = &changed_sidecars;
        let protection = &protection;
        let rt = &rt;
        async move {
            let missing = Box::pin(scan_single_library_inner(
                state,
                target_id,
                include_active_imports,
                incremental,
                changed_sidecars,
                manual_metadata_refresh,
                skip_enrichment,
                cancel_rx,
                protection,
                rt,
            ))
            .await?;
            if !missing.is_empty() && !scan_is_cancelled(cancel_rx) {
                Box::pin(recovery::rescan_missing(
                    state, target_id, missing, protection, cancel_rx,
                ))
                .await?;
            }
            Ok(())
        }
    })
    .await
}

#[allow(clippy::too_many_arguments)]
async fn scan_single_library(
    state: &IndexingService,
    library_id: i64,
    include_active_imports: bool,
    incremental: Option<IncrementalScan<'_>>,
    changed_sidecars: &HashSet<PathBuf>,
    skip_enrichment: bool,
    cancel_rx: &Option<watch::Receiver<bool>>,
    protection: &SharedMountProtection,
    rt: &RuntimeConfig,
) -> anyhow::Result<HashSet<PathBuf>> {
    Box::pin(scan_single_library_inner(
        state,
        library_id,
        include_active_imports,
        incremental,
        changed_sidecars,
        incremental.is_none(),
        skip_enrichment,
        cancel_rx,
        protection,
        rt,
    ))
    .await
}

#[allow(clippy::too_many_arguments)]
async fn scan_single_library_inner(
    state: &IndexingService,
    library_id: i64,
    include_active_imports: bool,
    incremental: Option<IncrementalScan<'_>>,
    changed_sidecars: &HashSet<PathBuf>,
    manual_metadata_refresh: bool,
    skip_enrichment: bool,
    cancel_rx: &Option<watch::Receiver<bool>>,
    protection: &SharedMountProtection,
    rt: &RuntimeConfig,
) -> anyhow::Result<HashSet<PathBuf>> {
    let library_scan_lock = state.indexing.library_scan_lock(library_id);
    let effective_cancel = Some(
        cancel_rx
            .clone()
            .unwrap_or_else(|| state.jobs.subscribe_job_shutdown()),
    );
    let Some(library_scan_guard) =
        acquire_scan_lock_cancelable(&library_scan_lock, &effective_cancel).await
    else {
        return Ok(HashSet::new());
    };
    let active_scan_guard = state.indexing.begin_library_scan(library_id);
    if scan_is_cancelled(&effective_cancel) {
        return Ok(HashSet::new());
    }
    // Other libraries may have spent hours scanning since this request was queued.
    let Some(lib) = libraries::get_by_id(&state.db, library_id).await? else {
        return Ok(HashSet::new());
    };
    if lib.is_virtual()
        || (!include_active_imports && state.indexing.is_library_import_active(library_id))
    {
        return Ok(HashSet::new());
    }
    let is_incremental_scan = incremental.is_some();
    let incremental_paths = incremental.map(|input| input.paths);
    // Keep the entire configuration through reconciliation. Only recursive
    // discovery targets are minimized to avoid walking a nested mount twice.
    let library_paths = configured_library_root_paths(&lib.paths);

    if library_paths.is_empty() {
        warn!("Library {} has no paths configured", lib.name);
        return Ok(HashSet::new());
    }

    let effective_options = effective_library_options(&lib.options, &lib.r#type);
    let ignore_hidden = library_option_bool(&effective_options, "IgnoreHiddenFiles", false);
    let Some((scan_targets, rebased_sidecars)) = resolve_library_scan_targets_and_sidecars(
        &lib,
        &library_paths,
        incremental_paths,
        changed_sidecars,
        ignore_hidden,
        protection,
    )
    .await
    else {
        return Ok(HashSet::new());
    };

    let mut scan = LibraryScan::new(
        state,
        lib,
        library_paths,
        effective_options,
        rt,
        skip_enrichment,
        cancel_rx.clone(),
        is_incremental_scan,
        rebased_sidecars,
        protection,
    )
    .await?;
    scan.manual_metadata_refresh = !is_incremental_scan || manual_metadata_refresh;
    if let Some(input) = incremental.filter(|input| !input.collapsed) {
        scan.reconcile_dirs =
            recovery::eligible_dirs(&scan.library_paths, input.paths, &scan_targets);
    }
    if !is_incremental_scan {
        scan.indexer().check_mounts().await?;
    }
    let result = scan
        .run(
            scan_targets,
            library_scan_guard,
            active_scan_guard,
            changed_sidecars,
        )
        .await;
    if result.is_err() {
        // A later failure cannot roll back earlier committed files.
        state.media_cache.invalidate_media_read_cache().await;
    }
    result
}

impl LibraryScan {
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        state: &IndexingService,
        lib: LibraryRow,
        library_paths: Vec<PathBuf>,
        effective_options: serde_json::Value,
        rt: &RuntimeConfig,
        skip_enrichment: bool,
        cancel_rx: Option<watch::Receiver<bool>>,
        is_incremental_scan: bool,
        changed_sidecars: HashSet<PathBuf>,
        protection: &SharedMountProtection,
    ) -> anyhow::Result<Self> {
        let scan_start_generation =
            with_mount_protection(protection, |guard| guard.delete_breaker.generation(lib.id));
        let opts = &effective_options;
        let extract_media_info = should_extract_media_info_during_scan(skip_enrichment, opts);
        let refresh_metadata = !skip_enrichment
            && library_option_bool(opts, "LinlangRefreshMetadataDuringLibraryScan", true);
        let detect_markers_after_scan = !skip_enrichment
            && library_option_bool(opts, "EnableMarkerDetection", false)
            && library_option_bool(opts, "EnableMarkerDetectionDuringLibraryScan", false);
        let extract_previews_after_scan = !skip_enrichment
            && library_option_bool(opts, "EnableChapterImageExtraction", false)
            && library_option_bool(opts, "ExtractChapterImagesDuringLibraryScan", false);
        let central_mediainfo_dir_exists =
            probe_path_exists(&state.config.data_dir.join("mediainfo"))
                .await
                .unwrap_or(false);

        let cancel_rx = cancel_rx.unwrap_or_else(|| state.jobs.subscribe_job_shutdown());
        let (metadata_lang, provider_bundle) = emby_scraping::resume::scan_providers(
            &rt.scrape_settings(&state.providers),
            opts,
            cancel_rx.clone(),
        )?;
        let read_series_local_metadata =
            emby_scraping::scraper::ScrapeOptions::from_library_options(opts, "Series")
                .read_local_metadata;
        Ok(Self {
            delete_policy: LibraryDeletePolicy::parse(&lib.options, &lib.paths)?,
            protection: Arc::clone(protection),
            delete_settings_ready: ensure_delete_settings(state).await,
            scan_start_generation,
            state: state.clone(),
            lib,
            library_paths,
            managed_subtitles_dir: state.config.data_dir.join("subtitles"),
            opts: effective_options,
            cancel_rx: Some(cancel_rx),
            is_incremental_scan,
            manual_metadata_refresh: !is_incremental_scan,
            reconcile_dirs: Vec::new(),
            changed_sidecars,
            skip_enrichment,
            refresh_metadata,
            extract_media_info,
            detect_markers_after_scan,
            extract_previews_after_scan,
            central_mediainfo_dir_exists,
            read_series_local_metadata,
            tvdb_available: crate::runtime::non_empty_config_value(rt.tvdb_api_key.clone())
                .is_some(),
            enhancements: rt.enhancements.clone().sanitized(),
            provider_bundle,
            metadata_lang,
            proxy_url: rt.http_proxy.clone(),
        })
    }

    fn indexer(&self) -> LibraryIndexer<'_> {
        LibraryIndexer {
            managed_subtitles_dir: &self.managed_subtitles_dir,
            read_series_local_metadata: self.read_series_local_metadata,
            delete_settings_ready: self.delete_settings_ready,
            skip_enrichment: self.skip_enrichment,
            refresh_metadata: self.refresh_metadata,
            db: &self.state.db,
            lib: &self.lib,
            library_paths: &self.library_paths,
            opts: &self.opts,
            delete_policy: &self.delete_policy,
            protection: &self.protection,
            reconcile_dirs: &self.reconcile_dirs,
            cancel_rx: &self.cancel_rx,
            is_incremental_scan: self.is_incremental_scan,
        }
    }
    pub async fn discover(
        &self,
        scan_targets: Vec<ScanTarget>,
    ) -> anyhow::Result<ScanIngestion<Planner<'_>>> {
        self.indexer()
            .discover(
                scan_targets,
                self.state.budget.io_semaphore.clone(),
                Planner {
                    scan: self,
                    queue: MetadataWorkQueue::new(self.extract_previews_after_scan),
                },
            )
            .await
    }
    async fn run(
        self,
        scan_targets: Vec<ScanTarget>,
        mutation: tokio::sync::MutexGuard<'_, ()>,
        active_scan: crate::runtime::ActiveLibraryScanGuard,
        original_sidecars: &HashSet<PathBuf>,
    ) -> anyhow::Result<HashSet<PathBuf>> {
        let lib = &self.lib;
        let ScanIngestion {
            mut changes,
            sink: Planner {
                queue: new_items, ..
            },
            mut scanned_paths,
            errors,
            ..
        } = self.discover(scan_targets).await?;
        let discovered_count = scanned_paths.len();
        let scan_cancelled = scan_is_cancelled(&self.cancel_rx);
        let has_metadata_work = !new_items.is_empty();
        let metadata_work = new_items.finish().await?;
        info!(
            "Library {}: found {} media files, {} errors{}",
            lib.name,
            discovered_count,
            errors.len(),
            if scan_cancelled { " (cancelled)" } else { "" }
        );
        let scan_had_errors = !errors.is_empty();
        for err in &errors {
            warn!("Scan error: {err}");
        }
        scanned_paths.sort_unstable();
        scanned_paths.dedup();

        info!(
            "Library {}: inserted {} new items",
            lib.name, changes.inserted
        );
        let mut complete = self
            .finish_catalog(&scanned_paths, &mut changes, scan_had_errors)
            .await;
        drop(scanned_paths);

        // Clear the active-scan marker BEFORE dropping `mutation` and drain
        // any TV orphan prune flag set right as `finish_catalog` wrapped up
        // so realtime TV shell cleanup is never stranded.
        drop(active_scan);
        self.drain_deferred_tv_orphan_prune(&mut changes, scan_had_errors, &mut complete)
            .await;

        // A mount can fail after discovery or a committed deletion batch.
        // Publish those changes even though the scan cannot be acknowledged.
        self.broadcast_changes(&mut changes);
        // Long-running provider and preview work does not use the discovery snapshot.
        drop(mutation);
        let complete = complete?;
        if !scan_is_cancelled(&self.cancel_rx) {
            let state = self.state.clone();
            let id = lib.id;
            let cancel = self.cancel_rx.clone();
            let missing = self
                .enrich(changes, has_metadata_work.then_some(metadata_work))
                .await?;
            if complete && !scan_is_cancelled(&cancel) {
                libraries::touch_scan(&state.db, id).await?;
                recovery::acknowledge_scan(&state, id, original_sidecars).await?;
            }
            if !scan_had_errors {
                return Ok(missing);
            }
        }
        Ok(HashSet::new())
    }

    async fn drain_deferred_tv_orphan_prune(
        &self,
        changes: &mut ScanChanges,
        scan_had_errors: bool,
        complete: &mut anyhow::Result<bool>,
    ) {
        if complete.is_err()
            || self.lib.r#type != "tvshows"
            || scan_had_errors
            || scan_is_cancelled(&self.cancel_rx)
            || !self.state.indexing.take_tv_orphan_prune_needed(self.lib.id)
        {
            return;
        }
        match remove_orphaned_tv_hierarchy(&self.state, self.lib.id, None, None).await {
            Ok(orphaned_ids) if !orphaned_ids.is_empty() => {
                let remaining =
                    MAX_LIBRARY_CHANGED_ITEM_IDS.saturating_sub(changes.removed_ids_list.len());
                changes
                    .removed_ids_list
                    .extend(orphaned_ids.iter().take(remaining).copied());
                changes.removed_count += orphaned_ids.len();
                self.state.media_cache.invalidate_media_read_cache().await;
            }
            Ok(_) => {}
            Err(error) => {
                *complete = Err(error);
            }
        }
    }

    pub async fn finish_catalog(
        &self,
        scanned_paths: &[String],
        changes: &mut ScanChanges,
        scan_had_errors: bool,
    ) -> anyhow::Result<bool> {
        let state = &self.state;
        let lib = &self.lib;
        let reconciliation_blocked = if scan_is_cancelled(&self.cancel_rx) || scan_had_errors {
            warn!(library = %lib.name, "Skipping reconciliation after an incomplete scan");
            true
        } else if !self.delete_settings_ready {
            true
        } else if self.is_incremental_scan && self.reconcile_dirs.is_empty() {
            false
        } else {
            // A retry or an administrative update may have changed the limits
            // since discovery began. Use the current settings for this decision.
            let limits = state.runtime_config.read().await.delete_limits();
            match limits {
                Some(limits) => {
                    !self
                        .indexer()
                        .reconcile(&ScanEffects(state), scanned_paths, changes, limits)
                        .await?
                }
                None => true,
            }
        };

        // A failed traversal or deletion safeguard can bypass reconciliation's
        // mount probe. Distinguish an offline root from a normal safety stop.
        if reconciliation_blocked
            && !self.is_incremental_scan
            && !scan_is_cancelled(&self.cancel_rx)
        {
            self.indexer().check_mounts().await?;
        }
        let reconciled = !reconciliation_blocked && !scan_is_cancelled(&self.cancel_rx);
        let deferred_orphan_prune =
            reconciled && state.indexing.take_tv_orphan_prune_needed(lib.id);
        if lib.r#type == "tvshows"
            && reconciled
            && (!self.is_incremental_scan || deferred_orphan_prune)
        {
            let orphaned_ids = remove_orphaned_tv_hierarchy(state, lib.id, None, None).await?;
            if !orphaned_ids.is_empty() {
                info!(
                    library = %lib.name,
                    removed = orphaned_ids.len(),
                    "Removed orphaned synthetic TV hierarchy items"
                );
                let remaining =
                    MAX_LIBRARY_CHANGED_ITEM_IDS.saturating_sub(changes.removed_ids_list.len());
                changes
                    .removed_ids_list
                    .extend(orphaned_ids.iter().take(remaining).copied());
                changes.removed_count += orphaned_ids.len();
            }
        }

        if changes.has_catalog_changes() || scan_had_errors {
            state.media_cache.invalidate_media_read_cache().await;
        }
        // Watcher registration uses this timestamp to skip a full catch-up.
        // A partial scan cannot establish freshness outside its own scope.
        let complete =
            !self.is_incremental_scan && reconciled && !scan_is_cancelled(&self.cancel_rx);
        if complete && changes.removed_count == 0 {
            with_mount_protection(&self.protection, |guard| {
                guard
                    .delete_breaker
                    .reset_library_if_generation(lib.id, self.scan_start_generation);
            });
        }
        Ok(complete)
    }

    fn broadcast_changes(&self, changes: &mut ScanChanges) {
        let state = &self.state;
        let lib = &self.lib;
        let inserted = changes.inserted;
        let removed_count = changes.removed_count;
        let updated_count = changes.updated_count;
        let skip_enrichment_new_ids = std::mem::take(&mut changes.skip_enrichment_new_ids);
        // ── LibraryChanged 广播（防抖：只在有实际变化时广播一次）────────
        // 不在每个 item 插入时广播，而是整个库扫描完成后统一广播一次
        // 这样大批量入库时也只触发一次客户端刷新
        if changes.has_catalog_changes() {
            let added_ids = library_changed_item_ids(&changes.inserted_ids, inserted);
            let removed_ids = library_changed_item_ids(&changes.removed_ids_list, removed_count);
            let broadcast_updated_ids =
                library_changed_item_ids(&changes.updated_ids, updated_count);
            broadcast_library_changed(
                state,
                &added_ids,
                &removed_ids,
                &broadcast_updated_ids,
                &[lib.id.to_string()],
            );
            debug!(
                items_added = inserted,
                items_removed = removed_count,
                items_updated = updated_count,
                omitted_item_ids = inserted > added_ids.len()
                    || removed_count > removed_ids.len()
                    || updated_count > broadcast_updated_ids.len(),
                "Broadcast LibraryChanged"
            );
        }
        if !skip_enrichment_new_ids.is_empty() && !state.indexing.is_library_import_active(lib.id) {
            state
                .events
                .emit_scrobble_library_items(lib.id, skip_enrichment_new_ids.clone());
            state
                .events
                .emit_webhook(emby_core::webhook::WebhookEvent::LibraryNew {
                    library_id: lib.id,
                    item_ids: skip_enrichment_new_ids,
                });
        }
    }
}

pub fn library_changed_item_ids(ids: &[i64], change_count: usize) -> Vec<String> {
    if change_count > MAX_LIBRARY_CHANGED_ITEM_IDS {
        // `FoldersAddedTo` still identifies the library to refresh. Omitting
        // the massive detail list avoids cloning it once per WebSocket client.
        Vec::new()
    } else {
        ids.iter().map(ToString::to_string).collect()
    }
}

async fn remove_deleted_media_cache(
    state: &IndexingService,
    cleanup: &emby_db::repo::items::DeletedMediaCleanup,
) {
    state.media_cache.invalidate_deleted_media(
        &cleanup.version_ids,
        &cleanup.affected_entity_ids,
        &cleanup.affected_parent_version_ids,
    );
    let config = &state.config;
    crate::artifacts::remove_deleted_media_artifacts(
        crate::artifacts::ArtifactDirs {
            cache_dir: &config.cache_dir,
            data_dir: &config.data_dir,
        },
        &cleanup.version_ids,
        &cleanup.media_paths,
    )
    .await;
    if let Err(error) = crate::artwork::remove_unreferenced_image_paths(
        &state.db,
        &config.cache_dir,
        &cleanup.image_paths,
    )
    .await
    {
        warn!(%error, "Cannot remove deleted media artwork");
    }
}

pub async fn remove_orphaned_tv_hierarchy(
    state: &IndexingService,
    library_id: i64,
    candidate_seasons: Option<&[i64]>,
    candidate_series: Option<&[i64]>,
) -> anyhow::Result<Vec<i64>> {
    emby_library::reconcile::remove_orphaned_tv_hierarchy(
        &state.db,
        &ScanEffects(state),
        library_id,
        candidate_seasons,
        candidate_series,
    )
    .await
}
struct ScanEffects<'a>(&'a IndexingService);
impl RemovalSink for ScanEffects<'_> {
    fn capture_deletions(&self, id: i64) -> bool {
        self.0.events.has_deleted_webhook_subscribers()
            && !self.0.indexing.is_library_import_active(id)
    }
    async fn removed(&self, cleanup: &items::DeletedMediaCleanup) {
        remove_deleted_media_cache(self.0, cleanup).await;
    }
    fn deleted(&self, library_id: i64, items: Vec<emby_core::webhook::DeletedItemSummary>) {
        self.0
            .events
            .emit_webhook(emby_core::webhook::WebhookEvent::LibraryDeleted { library_id, items });
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn realtime_deletion_retries_only_transient_failures() {
        let mut retries = std::collections::VecDeque::new();
        let path = Path::new("/lib/gone.mkv");
        for code in ["23505", "42501", "57014", "08P01"] {
            enqueue_delete_retry(
                emby_db::DbError::test_sqlstate(code),
                &mut retries,
                Some(1),
                path.into(),
                1,
            );
        }
        enqueue_delete_retry(
            emby_db::DbError::Conflict("stale permission".into()),
            &mut retries,
            Some(1),
            path.into(),
            1,
        );
        assert!(retries.is_empty());
        enqueue_delete_retry(
            emby_db::DbError::test_sqlstate("40001"),
            &mut retries,
            Some(1),
            path.into(),
            1,
        );
        enqueue_delete_retry(
            emby_db::DbError::test_sqlstate("40001"),
            &mut retries,
            Some(1),
            path.into(),
            MAX_DELETE_RETRY_ATTEMPTS + 1,
        );
        assert_eq!(retries.len(), 1);
        assert_eq!(retries[0].path, path);
    }

    #[test]
    fn dropping_a_pending_rename_removes_only_its_own_registration() {
        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let from = Path::new("/media/old");
        let to = Path::new("/media/new");
        let first = PendingRename::register(&protection, 1, from, to);
        let second = PendingRename::register(&protection, 1, from, to);
        let other = PendingRename::register(&protection, 2, from, to);
        drop(first);
        with_mount_protection(&protection, |guard| {
            let moves = &guard.pending_renames[&1];
            assert_eq!(moves.len(), 1);
            assert!(moves[0].covers(&from.join("movie.mkv")));
            assert!(moves[0].covers(&to.join("movie.mkv")));
            assert!(!moves[0].covers(Path::new("/media/older/movie.mkv")));
        });
        drop(second);
        with_mount_protection(&protection, |guard| {
            assert!(!guard.pending_renames.contains_key(&1));
            assert_eq!(guard.pending_renames[&2].len(), 1);
        });
        drop(other);
        with_mount_protection(&protection, |guard| {
            assert!(guard.pending_renames.is_empty())
        });
    }

    #[tokio::test]
    async fn scheduled_refresh_waits_for_actual_scan_completion() -> anyhow::Result<()> {
        use crate::tasks::ScanHandle;
        use anyhow::Context;

        let handle = ServerScanHandle {
            pending: Arc::default(),
            notify: Arc::default(),
        };
        for outcome in [Some(Ok(())), Some(Err("scan failed".to_string())), None] {
            let (cancel, cancel_rx) = watch::channel(false);
            let mut refresh = handle.refresh_library(cancel_rx);
            assert!(futures_util::poll!(&mut refresh).is_pending());
            tokio::time::timeout(Duration::from_secs(1), handle.notify.notified()).await?;
            let request = take_scan_request(&handle.pending)
                .await
                .context("refresh was not queued")?;
            assert_eq!(request.library_id, None);
            let scheduled = request.refresh.context("missing scheduled scan")?;
            cancel.send_replace(true);
            assert!(*scheduled.cancel_rx.borrow());
            assert!(futures_util::poll!(&mut refresh).is_pending());

            let expected = match outcome {
                Some(result) => {
                    assert!(scheduled.completion.send(result.clone()).is_ok());
                    result
                }
                None => {
                    drop(scheduled.completion);
                    Err("Library scan worker stopped".to_string())
                }
            };
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(1), refresh).await?,
                expected
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_global_refresh_still_scans_coalesced_filesystem_work()
    -> Result<(), Box<dyn std::error::Error>> {
        for cancel_first in [true, false] {
            let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
            let (cancel, cancel_rx) = watch::channel(false);
            let (completion, receiver) = oneshot::channel();
            let mut receiver = Some(receiver);
            let refresh = ScheduledRefresh {
                cancel_rx,
                completion,
            };
            queue_scan_request(&pending, None, Some(refresh)).await;
            if cancel_first {
                cancel.send_replace(true);
                drop(receiver.take());
            }
            let path = PathBuf::from("/media/new.mkv");
            queue_incremental_scan_request(&pending, 7, path).await;
            cancel.send_replace(true);
            drop(receiver);

            let request = take_scan_request(&pending)
                .await
                .ok_or("missing scan request")?;
            assert_eq!(request.refresh.is_none(), cancel_first);
            assert!(request.library_id.is_none() && request.incremental_paths.is_none());
            let mut scanned = false;
            let flag = &mut scanned;
            let result = dispatch_scan(
                request.refresh,
                request.has_non_scheduled_work,
                |rx| async move {
                    assert!(rx.is_none());
                    *flag = true;
                    Ok(())
                },
            )
            .await;
            assert!(result.is_ok() && scanned);
            assert!(take_scan_request(&pending).await.is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_exclusive_refresh_never_polls_the_scan() {
        let (completion, receiver) = oneshot::channel();
        let refresh = ScheduledRefresh {
            cancel_rx: watch::channel(false).1,
            completion,
        };
        drop(receiver);
        let result = dispatch_scan(Some(refresh), false, |_| async {
            panic!("exclusive refresh was already cancelled")
        })
        .await;
        assert!(result.is_ok());
    }

    #[test]
    fn failed_settings_read_blocks_even_an_override_but_absent_rows_use_defaults()
    -> anyhow::Result<()> {
        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let mut rt = RuntimeConfig::default();
        for allow in [false, true] {
            assert!(
                DeleteBudgetGuard::reserve(&protection, 1, 100, 1, rt.delete_limits(), allow, &[])
                    .is_err()
            );
        }
        rt.scan_delete_protect_min_items = 1;
        rt.scan_delete_protect_max_ratio_percent = 0;
        rt.load_settings(&Default::default())?;
        assert!(rt.delete_settings_ready);
        assert_eq!(rt.scan_delete_protect_min_items, 50);
        assert_eq!(rt.scan_delete_protect_max_ratio_percent, 20);
        Ok(())
    }

    #[tokio::test]
    async fn recovery_allows_readers_and_waiting_retries_recheck_readiness() -> anyhow::Result<()> {
        let state = crate::runtime::tests::test_state();
        let runtime = &state.runtime_config;
        let (release, pending) = oneshot::channel();
        let recovery = recover_delete_settings(runtime, async {
            pending
                .await
                .map_err(|_| emby_db::DbError::InternalError("read cancelled".into()))?;
            Ok(HashMap::from([
                ("scan_delete_protect_min_items".to_owned(), "7".to_owned()),
                (
                    "scan_delete_protect_max_ratio_percent".to_owned(),
                    "0".to_owned(),
                ),
            ]))
        });
        tokio::pin!(recovery);
        assert!(futures_util::poll!(&mut recovery).is_pending());
        assert!(
            futures_util::poll!(std::pin::pin!(state.runtime_config.lock_updates())).is_pending()
        );
        assert!(!runtime.try_read()?.delete_settings_ready);
        let retry = recover_delete_settings(runtime, async { panic!("duplicate settings read") });
        tokio::pin!(retry);
        assert!(futures_util::poll!(&mut retry).is_pending());
        assert!(release.send(()).is_ok());
        assert!(recovery.await);
        assert!(retry.await);
        // A ready policy must not need the update mutex or a database connection.
        let _admin = state.runtime_config.lock_updates().await;
        let indexer = state.indexer();
        let fast_path = ensure_delete_settings(&indexer);
        tokio::pin!(fast_path);
        assert!(matches!(
            futures_util::poll!(&mut fast_path),
            std::task::Poll::Ready(true)
        ));
        let rt = runtime.read().await;
        assert!(rt.delete_settings_ready);
        assert_eq!(rt.scan_delete_protect_min_items, 7);
        assert_eq!(rt.scan_delete_protect_max_ratio_percent, 0);
        Ok(())
    }

    #[test]
    fn root_budget_survives_a_partial_commit_below_the_size_threshold()
    -> Result<(), Box<dyn std::error::Error>> {
        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let rt = RuntimeConfig {
            delete_settings_ready: true,
            ..RuntimeConfig::default()
        };
        let root = PathBuf::from("/cloud");
        let inventory = |existing, missing| RootInventory {
            root: root.clone(),
            existing,
            discovered: existing - missing,
            missing,
        };
        let reserve = |local: usize, missing| {
            DeleteBudgetGuard::reserve(
                &protection,
                1,
                local + 50,
                missing,
                rt.delete_limits(),
                false,
                &[inventory(local, missing)],
            )
        };
        let mut budget = reserve(50, 10)?;
        let cleanup = items::DeletedMediaCleanup {
            version_ids: (1..=9).collect(),
            media_paths: (1..=9).map(|i| format!("/cloud/{i}.mkv")).collect(),
            ..Default::default()
        };
        budget.commit(10, &cleanup, std::slice::from_ref(&root));
        assert!(reserve(41, 1).is_ok());
        assert!(reserve(41, 2).is_err());
        Ok(())
    }

    #[test]
    fn dropped_budget_releases_unwritten_slots_and_keeps_actual_deletions()
    -> Result<(), Box<dyn std::error::Error>> {
        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let rt = RuntimeConfig {
            delete_settings_ready: true,
            scan_delete_protect_min_items: 50,
            scan_delete_protect_max_ratio_percent: 20,
            ..RuntimeConfig::default()
        };
        let mut budget =
            DeleteBudgetGuard::reserve(&protection, 1, 100, 20, rt.delete_limits(), false, &[])?;
        // Three IDs vanished concurrently and twelve slots were never used.
        let cleanup = items::DeletedMediaCleanup {
            version_ids: vec![1, 2, 3, 4, 5],
            ..Default::default()
        };
        budget.commit(8, &cleanup, &[]);
        drop(budget);
        assert!(
            DeleteBudgetGuard::reserve(&protection, 1, 95, 15, rt.delete_limits(), false, &[])
                .is_ok()
        );
        assert!(
            DeleteBudgetGuard::reserve(&protection, 1, 95, 16, rt.delete_limits(), false, &[])
                .is_err()
        );
        assert!(
            DeleteBudgetGuard::reserve(&protection, 2, 100, 20, rt.delete_limits(), false, &[])
                .is_ok()
        );
        Ok(())
    }

    #[tokio::test]
    async fn file_timeout_only_backs_off_a_failed_mount() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().to_owned();
        let file = root.join("bad.mkv");
        let sibling = root.join("healthy.mkv");
        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let roots = std::slice::from_ref(&root);
        check_probe_mount(roots, &file, None, &protection).await;
        assert!(!path_backed_off(&protection, &sibling));
        check_probe_mount(roots, &file, Some("offline"), &protection).await;
        assert!(path_backed_off(&protection, &sibling));
        Ok(())
    }

    #[tokio::test]
    async fn pending_scan_queue_preserves_fifo_fairness_and_concurrent_per_library_dispatch()
    -> Result<(), Box<dyn std::error::Error>> {
        let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
        for lib_id in [30_i64, 10, 50, 20, 40] {
            queue_scan_request(&pending, Some(lib_id), None).await;
        }

        // Library 30 is first in FIFO order. Mark 30 active and enqueue a follow-up event on 30.
        let mut active = HashMap::new();
        let first = take_next_runnable_scan_request(&pending, &active)
            .await
            .ok_or("missing scan request")?;
        assert_eq!(first.library_id, Some(30));
        active.insert(Some(30), tokio::spawn(async {}).id());

        queue_incremental_scan_request(&pending, 30, PathBuf::from("/media/lib30/new.mkv")).await;

        // While library 30 is active, libraries 10, 50, 20, 40 dequeue in exact FIFO order
        // without blocking behind library 30!
        let mut concurrent_order = Vec::new();
        while let Some(req) = take_next_runnable_scan_request(&pending, &active).await {
            let id = req.library_id.ok_or("missing library id")?;
            concurrent_order.push(id);
            active.insert(Some(id), tokio::spawn(async {}).id());
        }
        assert_eq!(concurrent_order, vec![10, 50, 20, 40]);

        // Once library 30 finishes, its queued follow-up incremental scan becomes runnable.
        assert!(
            take_next_runnable_scan_request(&pending, &active)
                .await
                .is_none()
        );
        active.remove(&Some(30));
        let follow_up = take_next_runnable_scan_request(&pending, &active)
            .await
            .ok_or("follow-up scan for library 30 must run after initial scan completes")?;
        assert_eq!(follow_up.library_id, Some(30));
        assert!(follow_up.incremental_paths.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn bulk_sidecar_edits_over_64_are_preserved_and_partitioned_across_split_chunks()
    -> Result<(), Box<dyn std::error::Error>> {
        let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
        let library_id = 77_i64;

        // 1. >64 sidecars inside a SINGLE season directory (collapses to 1 dir, keeps all 90 sidecars).
        for ep in 1..=90 {
            queue_incremental_scan_request(
                &pending,
                library_id,
                PathBuf::from(format!("/media/TV/Show/Season 01/S01E{ep:03}.nfo")),
            )
            .await;
        }
        let single_dir_req = take_scan_request(&pending)
            .await
            .ok_or("missing scan request")?;
        assert_eq!(single_dir_req.changed_sidecars.len(), 90);

        // 2. 100 sidecars across 100 distinct movie folders -> splits into 2 chunks,
        //    each chunk carrying its own matching `changed_sidecars` with 0 dropped!
        let mut expected_sidecars = HashSet::new();
        for idx in 0..100 {
            let nfo = PathBuf::from(format!("/media/Movies/Film{idx:03}/movie.nfo"));
            expected_sidecars.insert(nfo.clone());
            queue_incremental_scan_request(&pending, library_id, nfo).await;
        }

        let mut observed_sidecars = HashSet::new();
        let mut chunk_count = 0usize;
        while let Some(req) = take_scan_request(&pending).await {
            assert!(req.collapsed);
            let chunk_dirs = req.incremental_paths.ok_or("must stay incremental")?;
            assert!(chunk_dirs.len() <= MAX_INCREMENTAL_SCAN_PATHS);
            assert_eq!(
                req.changed_sidecars.len(),
                chunk_dirs.len(),
                "every split chunk must carry its own partitioned sidecars"
            );
            for sidecar in &req.changed_sidecars {
                assert!(
                    chunk_dirs.iter().any(|dir| sidecar.starts_with(dir)),
                    "sidecar {} was placed in wrong chunk {:?}",
                    sidecar.display(),
                    chunk_dirs
                );
            }
            observed_sidecars.extend(req.changed_sidecars);
            chunk_count += 1;
        }
        assert_eq!(chunk_count, 2);
        assert_eq!(observed_sidecars, expected_sidecars);
        Ok(())
    }

    #[tokio::test]
    async fn root_file_plus_over_64_subdirs_preserves_all_nested_targets_across_chunks()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("Movies");
        std::fs::create_dir_all(&root)?;
        let root_file = root.join("LooseRoot.mkv");
        let root_poster = root.join("poster.jpg");
        std::fs::write(&root_file, b"video")?;
        std::fs::write(&root_poster, b"poster")?;

        let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
        let library_id = 88_i64;
        queue_incremental_scan_request(&pending, library_id, root_file).await;
        queue_incremental_scan_request(&pending, library_id, root_poster.clone()).await;

        let mut expected_recursive = HashSet::new();
        let mut expected_sidecars = HashSet::from([root_poster]);
        for idx in 0..70 {
            let sub = root.join(format!("Film{idx:03}"));
            std::fs::create_dir_all(&sub)?;
            let mkv = sub.join(format!("Film{idx:03}.mkv"));
            std::fs::write(&mkv, b"video")?;
            queue_incremental_scan_request(&pending, library_id, mkv).await;
            if idx == 68 {
                let nfo = sub.join("movie.nfo");
                std::fs::write(&nfo, b"<movie/>")?;
                expected_sidecars.insert(nfo.clone());
                queue_incremental_scan_request(&pending, library_id, nfo).await;
            }
            expected_recursive.insert(ScanTarget::RecursiveDir(sub));
        }

        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let mut observed_targets = HashSet::new();
        let mut observed_sidecars = HashSet::new();
        let mut chunks = 0usize;
        while let Some(req) = take_scan_request(&pending).await {
            let paths = req.incremental_paths.ok_or("must stay incremental")?;
            assert!(paths.len() <= MAX_INCREMENTAL_SCAN_PATHS);
            let targets =
                incremental_scan_targets_async(std::slice::from_ref(&root), &paths, &protection)
                    .await;
            observed_targets.extend(targets);
            observed_sidecars.extend(req.changed_sidecars);
            chunks += 1;
        }
        assert_eq!(chunks, 2);
        assert!(observed_targets.contains(&ScanTarget::ShallowDir(root.clone())));
        for expected in &expected_recursive {
            assert!(
                observed_targets.contains(expected),
                "missing nested recursive target {expected:?} after root-file collapse"
            );
        }
        assert_eq!(observed_sidecars, expected_sidecars);
        Ok(())
    }

    #[tokio::test]
    async fn full_scan_coalescing_preserves_and_rebases_changed_sidecars_and_closed_queue_fails_late_callers()
    -> Result<(), Box<dyn std::error::Error>> {
        let pending = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
        let library_id = 42_i64;
        let nfo_before = PathBuf::from("/real/Movies/FilmA/movie.nfo");
        let poster_before = PathBuf::from("/real/Movies/FilmB/poster.jpg");
        let nfo_after = PathBuf::from("/real/Movies/FilmC/movie.nfo");

        queue_incremental_scan_request(&pending, library_id, nfo_before.clone()).await;
        queue_incremental_scan_request(&pending, library_id, poster_before.clone()).await;
        // Coalesce pending incremental requests into a per-library full scan.
        queue_scan_request(&pending, Some(library_id), None).await;
        // An incremental sidecar arriving while the full scan is queued must also be retained.
        queue_incremental_scan_request(&pending, library_id, nfo_after.clone()).await;

        let full_req = take_next_runnable_scan_request(&pending, &HashMap::new())
            .await
            .ok_or("full scan request must be runnable")?;
        assert_eq!(full_req.library_id, Some(library_id));
        assert!(full_req.incremental_paths.is_none());
        assert_eq!(
            full_req.changed_sidecars,
            HashSet::from([nfo_before, poster_before, nfo_after])
        );

        #[cfg(unix)]
        {
            let temp = tempfile::tempdir()?;
            let real_root = temp.path().join("real_movies");
            let symlink_root = temp.path().join("configured_link");
            let film_dir = real_root.join("FilmA");
            std::fs::create_dir_all(&film_dir)?;
            std::os::unix::fs::symlink(&real_root, &symlink_root)?;
            let watcher_nfo = film_dir.join("movie.nfo");
            std::fs::write(&watcher_nfo, b"<movie/>")?;

            let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
            let configured = [symlink_root.clone()];
            let roots = collect_incremental_roots(&configured, &protection).await;
            let rebased = rebase_changed_sidecars_for_roots(
                &roots,
                &HashSet::from([watcher_nfo]),
                &protection,
            )
            .await;
            assert_eq!(
                rebased,
                HashSet::from([symlink_root.join("FilmA/movie.nfo")])
            );
        }

        // Shutdown closes the queue and fails both queued and late completion requests.
        let (queued_tx, queued_rx) = oneshot::channel();
        queue_scan_request(
            &pending,
            Some(library_id),
            Some(ScheduledRefresh {
                cancel_rx: watch::channel(false).1,
                completion: queued_tx,
            }),
        )
        .await;
        queue_scan_request(&pending, Some(library_id + 1), None).await;
        assert_eq!(
            close_scan_queue(&pending).await,
            HashMap::from([(Some(library_id + 1), HashSet::new())])
        );
        assert_eq!(
            queued_rx.await?,
            Err(SHUTDOWN_SCAN_WORKER_STOPPED_ERR.to_string())
        );

        let (late_refresh_tx, late_refresh_rx) = oneshot::channel();
        queue_scan_request(
            &pending,
            Some(library_id),
            Some(ScheduledRefresh {
                cancel_rx: watch::channel(false).1,
                completion: late_refresh_tx,
            }),
        )
        .await;
        assert_eq!(
            late_refresh_rx.await?,
            Err(SHUTDOWN_SCAN_WORKER_STOPPED_ERR.to_string())
        );
        assert!(take_scan_request(&pending).await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn incremental_ignore_hidden_filters_hidden_ancestors_strictly_below_library_root()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp = tempfile::tempdir()?;
        // Ancestor above library root AND library root name itself start with `.` —
        // neither must ever cause visible library content below root to be rejected!
        let library_root = temp.path().join(".dot_mount").join(".movies_root");
        let visible_film_dir = library_root.join("Inception (2010)");
        let visible_film = visible_film_dir.join("Inception.mkv");
        let root_loose_film = library_root.join("Loose.mkv");
        let root_hidden_file = library_root.join(".DS_Store");
        let nested_hidden_file = visible_film_dir.join(".smbdelete123");
        let hidden_leaf_dir = library_root.join(".SynologyWorkingDirectory");
        let hidden_ancestor_film_dir = library_root.join(".Trash-1000").join("Avatar (2009)");
        let hidden_ancestor_film = hidden_ancestor_film_dir.join("Avatar.mkv");

        std::fs::create_dir_all(&visible_film_dir)?;
        std::fs::create_dir_all(&hidden_leaf_dir)?;
        std::fs::create_dir_all(&hidden_ancestor_film_dir)?;
        std::fs::write(&visible_film, b"video")?;
        std::fs::write(&root_loose_film, b"video")?;
        std::fs::write(&root_hidden_file, b"meta")?;
        std::fs::write(&nested_hidden_file, b"temp")?;
        std::fs::write(&hidden_ancestor_film, b"video")?;

        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let hidden_changes = HashSet::from([
            root_hidden_file,
            nested_hidden_file,
            hidden_leaf_dir.clone(),
            hidden_ancestor_film,
        ]);

        // With IgnoreHiddenFiles = true, every hidden leaf or hidden intermediate
        // ancestor strictly below `library_root` is rejected.
        let filtered = incremental_scan_targets_with_options_async(
            std::slice::from_ref(&library_root),
            &hidden_changes,
            true,
            &protection,
        )
        .await;
        assert!(
            filtered.is_empty(),
            "hidden relative paths under library root must be ignored: {filtered:?}"
        );

        // Visible items inside `.dot_mount/.movies_root` are preserved even though
        // ancestors at/above the library root start with `.`.
        let visible_changes = HashSet::from([visible_film, root_loose_film]);
        let allowed = incremental_scan_targets_with_options_async(
            std::slice::from_ref(&library_root),
            &visible_changes,
            true,
            &protection,
        )
        .await;
        assert_eq!(
            allowed,
            vec![
                ScanTarget::ShallowDir(library_root.clone()),
                ScanTarget::RecursiveDir(visible_film_dir),
            ]
        );

        // With IgnoreHiddenFiles = false, hidden directories below root remain scannable.
        let unfiltered = incremental_scan_targets_with_options_async(
            std::slice::from_ref(&library_root),
            &hidden_changes,
            false,
            &protection,
        )
        .await;
        assert!(unfiltered.contains(&ScanTarget::RecursiveDir(hidden_leaf_dir)));
        assert!(unfiltered.contains(&ScanTarget::RecursiveDir(hidden_ancestor_film_dir)));
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_queued_refresh_handles_exclusive_coalesced_and_pre_cancelled_contracts()
    -> anyhow::Result<()> {
        use crate::tasks::ScanHandle;

        let handle = ServerScanHandle {
            pending: Arc::default(),
            notify: Arc::default(),
        };

        // 1. Pre-cancelled before calling refresh_library returns Ok(()) without queuing.
        let (_cancel_tx, pre_cancelled) = watch::channel(true);
        assert_eq!(handle.refresh_library(pre_cancelled).await, Ok(()));
        assert!(take_scan_request(&handle.pending).await.is_none());

        // 2. Queued exclusive RefreshLibrary (not yet taken): cancelling atomically
        //    removes it from the queue and returns Ok(()) promptly.
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let mut refresh = handle.refresh_library(cancel_rx);
        assert!(futures_util::poll!(&mut refresh).is_pending());
        cancel_tx.send_replace(true);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), refresh).await?,
            Ok(())
        );
        assert!(
            take_scan_request(&handle.pending).await.is_none(),
            "cancelled exclusive queued refresh must be removed from PendingScanQueue"
        );

        // 3. Queued RefreshLibrary coalesced with non-scheduled FS work: cancelling
        //    detaches the scheduled waiter and returns Ok(()) promptly while keeping
        //    the shared scan intact.
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let mut refresh = handle.refresh_library(cancel_rx);
        assert!(futures_util::poll!(&mut refresh).is_pending());
        queue_incremental_scan_request(&handle.pending, 7, PathBuf::from("/media/a.nfo")).await;
        cancel_tx.send_replace(true);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), refresh).await?,
            Ok(())
        );
        let shared = take_scan_request(&handle.pending).await.ok_or_else(|| {
            anyhow::anyhow!(
                "coalesced non-scheduled FS work must remain queued after refresh cancel"
            )
        })?;
        assert!(shared.refresh.is_none());
        assert!(shared.has_non_scheduled_work);
        assert!(shared.changed_sidecars.contains(Path::new("/media/a.nfo")));
        Ok(())
    }

    #[tokio::test]
    async fn dispatch_scan_never_drops_in_flight_scan_when_completion_closes_mid_execution()
    -> anyhow::Result<()> {
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let (completion, receiver) = oneshot::channel();
        let (started_tx, started_rx) = oneshot::channel();
        let (allow_finish_tx, allow_finish_rx) = oneshot::channel();
        let (finished_tx, finished_rx) = oneshot::channel();

        let refresh = ScheduledRefresh {
            cancel_rx,
            completion,
        };
        let mut task = std::pin::pin!(dispatch_scan(Some(refresh), false, |_| async move {
            let _ = started_tx.send(());
            let _ = allow_finish_rx.await;
            let _ = finished_tx.send(());
            Ok(())
        }));

        // Poll once to start executing `run`, then drop the caller's completion receiver.
        assert!(futures_util::poll!(&mut task).is_pending());
        started_rx.await?;
        drop(receiver);

        // Even after completion.closed() fires, dispatch_scan MUST stay Pending and
        // finish driving the in-flight scan to completion instead of dropping it.
        assert!(futures_util::poll!(&mut task).is_pending());
        assert!(allow_finish_tx.send(()).is_ok());
        assert_eq!(task.await, Ok(()));
        assert!(finished_rx.await.is_ok());
        Ok(())
    }

    #[tokio::test]
    async fn acquire_scan_lock_cancelable_unblocks_promptly_when_cancelled() -> anyhow::Result<()> {
        let lock = tokio::sync::Mutex::new(());
        let _held = lock.lock().await;
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let cancel_opt = Some(cancel_rx);

        let mut waiter = std::pin::pin!(acquire_scan_lock_cancelable(&lock, &cancel_opt));
        assert!(futures_util::poll!(&mut waiter).is_pending());

        cancel_tx.send_replace(true);
        assert!(
            tokio::time::timeout(Duration::from_secs(1), waiter)
                .await?
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn pending_scan_queue_deduplicates_across_batches_and_bounds_backlog_without_full_scan()
    -> Result<(), Box<dyn std::error::Error>> {
        let pending = tokio::sync::Mutex::new(PendingScanQueue::with_limits(2, 3));
        let lib1 = 10_i64;
        let lib2 = 20_i64;

        // Fill 2 batches (128 distinct dirs) for lib1.
        for idx in 0..128 {
            queue_incremental_scan_request(
                &pending,
                lib1,
                PathBuf::from(format!("/media/lib1/Film{idx:03}/Film{idx:03}.mkv")),
            )
            .await;
        }
        // Duplicate events targeting directories in Batch 0 (NOT the tail Batch 1!)
        // must deduplicate into Batch 0 and attach their sidecars to Batch 0.
        let batch0_nfo = PathBuf::from("/media/lib1/Film000/movie.nfo");
        queue_incremental_scan_request(&pending, lib1, batch0_nfo.clone()).await;
        queue_incremental_scan_request(
            &pending,
            lib1,
            PathBuf::from("/media/lib1/Film005/Film005.mkv"),
        )
        .await;
        assert_eq!(pending.lock().await.dropped_overflow_paths(), 0);

        // Additional distinct dirs beyond per-library cap (2 batches = 128 dirs)
        // must be bounded WITHOUT escalating to full_scan!
        for idx in 128..140 {
            queue_incremental_scan_request(
                &pending,
                lib1,
                PathBuf::from(format!("/media/lib1/Film{idx:03}/Film{idx:03}.mkv")),
            )
            .await;
        }
        assert_eq!(pending.lock().await.dropped_overflow_paths(), 12);

        // Total cap is 3 batches (lib1 holds 2 -> lib2 gets 1 batch, then bounded).
        for idx in 0..80 {
            queue_incremental_scan_request(
                &pending,
                lib2,
                PathBuf::from(format!("/media/lib2/Show{idx:03}/S01E01.mkv")),
            )
            .await;
        }
        assert!(pending.lock().await.total_incremental_batches() <= 3);

        let mut lib1_batches = Vec::new();
        let mut lib2_batches = Vec::new();
        while let Some(req) = take_scan_request(&pending).await {
            let paths = req
                .incremental_paths
                .ok_or("backlog saturation must NEVER escalate to a full cloud scan")?;
            assert!(paths.len() <= MAX_INCREMENTAL_SCAN_PATHS);
            assert!(req.collapsed);
            match req.library_id {
                Some(id) if id == lib1 => lib1_batches.push((paths, req.changed_sidecars)),
                Some(id) if id == lib2 => lib2_batches.push((paths, req.changed_sidecars)),
                other => panic!("unexpected library_id {other:?}"),
            }
        }
        assert_eq!(lib1_batches.len(), 2);
        assert_eq!(lib2_batches.len(), 1);
        assert!(lib1_batches[0].1.contains(&batch0_nfo));
        assert!(lib1_batches[1].1.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn per_library_event_router_never_blocks_library_b_when_library_a_holds_scan_lock()
    -> anyhow::Result<()> {
        let state = crate::runtime::tests::test_state();
        let indexer = state.indexer();
        let pending_scans = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
        let scan_notify = Arc::new(tokio::sync::Notify::new());
        let (deleted_tx, _deleted_rx) = mpsc::channel(16);
        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_jobs_tx, jobs_shutdown_rx) = watch::channel(false);
        let (debounced_tx, debounced_rx) = mpsc::channel(16);
        let (events_done, events_drained) = oneshot::channel();

        let lib_a = 101_i64;
        let lib_b = 202_i64;

        // Hold Library A's scan lock to simulate an active scan stalling A's mutation worker.
        let lock_a = state.indexing.library_scan_lock(lib_a);
        let _held_a = lock_a.lock().await;

        let ctx = EventRouterContext {
            state: indexer,
            pending_scans: Arc::clone(&pending_scans),
            scan_notify: Arc::clone(&scan_notify),
            deleted_media_tx: deleted_tx,
            mount_protection: Arc::clone(&protection),
            rename_handoffs: Arc::new(std::sync::Mutex::new(RenameHandoffStore::default())),
            shutdown_rx,
            jobs_shutdown_rx,
        };
        let router = tokio::spawn(run_fs_event_router(debounced_rx, ctx, events_done));

        // Send a Rename for blocked Library A (acquires lock_a -> parks Library A's worker),
        // followed by a Created event for healthy Library B!
        let path_protection = with_mount_protection(&protection, |g| g.path_protection());
        let a_guard = PathProtectionHandle::from(path_protection.protect_pair(
            Some(lib_a),
            PathBuf::from("/media/a/old.mkv"),
            PathBuf::from("/media/a/new.mkv"),
        ));
        debounced_tx
            .send(DebouncedFsEvent {
                event: FsEvent {
                    library_id: Some(lib_a),
                    path: PathBuf::from("/media/a/new.mkv"),
                    kind: FsEventKind::Renamed {
                        from: PathBuf::from("/media/a/old.mkv"),
                    },
                },
                protection: Some(a_guard),
            })
            .await?;
        let lib_b_path = PathBuf::from("/media/b/fresh.mkv");
        debounced_tx
            .send(DebouncedFsEvent::from(FsEvent {
                library_id: Some(lib_b),
                path: lib_b_path.clone(),
                kind: FsEventKind::Created,
            }))
            .await?;

        // Library B MUST wake `scan_notify` and enqueue its scan promptly while Library A
        // is STILL holding `lock_a`!
        let req = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let notified = scan_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if let Some(req) = take_scan_request(&pending_scans).await {
                    return req;
                }
                notified.await;
            }
        })
        .await?;
        assert_eq!(req.library_id, Some(lib_b));
        assert_eq!(req.incremental_paths, Some(HashSet::from([lib_b_path])));

        // Shut down cleanly while Library A's worker is still parked on `lock_a`:
        // shutdown wakes Library A's lock wait, releases protection, and records interrupted work.
        shutdown_tx.send_replace(true);
        drop(debounced_tx);
        tokio::time::timeout(Duration::from_secs(2), router).await??;
        let interrupted = tokio::time::timeout(Duration::from_secs(2), events_drained).await??;
        assert!(interrupted.contains_key(&Some(lib_a)));
        assert!(path_protection.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn global_scan_isolates_per_library_policy_and_mount_errors_while_single_library_fails_fast()
     {
        let mut visited = Vec::new();
        let global_err = run_library_scan_targets(vec![1, 2, 3], true, &None, |id| {
            visited.push(id);
            async move {
                match id {
                    1 => anyhow::bail!("Invalid LinlangMountSentinelFile"),
                    2 => anyhow::bail!("Library 'Cloud': mount offline"),
                    _ => Ok(()),
                }
            }
        })
        .await
        .expect_err("global scan must report aggregated per-library failures at the end");
        assert_eq!(
            visited,
            vec![1, 2, 3],
            "global scan must continue scanning healthy library 3 after policy/mount errors on 1 and 2"
        );
        let msg = global_err.to_string();
        assert!(msg.contains("Invalid LinlangMountSentinelFile"), "{msg}");
        assert!(msg.contains("mount offline"), "{msg}");

        // Single-library scan returns the error immediately without continuing.
        let mut single_visited = Vec::new();
        let single_err = run_library_scan_targets(vec![1, 2], false, &None, |id| {
            single_visited.push(id);
            async move { anyhow::bail!("Invalid LinlangAllowMassDelete") }
        })
        .await
        .expect_err("single-library scan must fail immediately");
        assert_eq!(single_visited, vec![1]);
        assert!(
            single_err
                .to_string()
                .contains("Invalid LinlangAllowMassDelete")
        );
    }

    enum MockWatchBehavior {
        Succeed,
        Fail(WatchFailureKind, &'static str),
        Hang {
            started_tx: std::sync::Mutex<Option<oneshot::Sender<()>>>,
            captured_cancel: std::sync::Mutex<Option<Arc<AtomicBool>>>,
        },
    }

    struct MockWatchBackend {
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
                    Box::pin(async move {
                        WatchRootAttempt::Failed(FailedWatchRoot { path, kind, reason })
                    })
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
                assert!(futures_util::poll!(&mut fut).is_pending());
                if !hung_started && futures_util::poll!(&mut started_rx).is_ready() {
                    hung_started = true;
                }
                if !healthy_installed && let Ok(installed) = install_rx.try_recv() {
                    assert_eq!(installed, (2, healthy_root.clone()));
                    healthy_installed = true;
                }
                tokio::task::yield_now().await;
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

    #[tokio::test]
    async fn manual_directory_refresh_preserves_scoped_metadata_refresh_without_full_scan_or_mixing()
    -> anyhow::Result<()> {
        let state = crate::runtime::tests::test_state();
        let indexer = state.indexer();
        let pending_scans = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
        let scan_notify = Arc::new(tokio::sync::Notify::new());
        let (deleted_tx, _deleted_rx) = mpsc::channel(16);
        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_jobs_tx, jobs_shutdown_rx) = watch::channel(false);
        let (debounced_tx, debounced_rx) = mpsc::channel(16);
        let (events_done, _events_drained) = oneshot::channel();

        let ctx = EventRouterContext {
            state: indexer,
            pending_scans: Arc::clone(&pending_scans),
            scan_notify: Arc::clone(&scan_notify),
            deleted_media_tx: deleted_tx,
            mount_protection: protection,
            rename_handoffs: Arc::new(std::sync::Mutex::new(RenameHandoffStore::default())),
            shutdown_rx,
            jobs_shutdown_rx,
        };
        let router = tokio::spawn(run_fs_event_router(debounced_rx, ctx, events_done));

        let lib_id = 77_i64;
        let scoped_dir = PathBuf::from("/media/movies/Action");
        let unrelated_file = PathBuf::from("/media/movies/Drama/film.mkv");

        debounced_tx
            .send(DebouncedFsEvent::from(FsEvent {
                library_id: Some(lib_id),
                path: scoped_dir.clone(),
                kind: FsEventKind::ManualDirectoryRefresh,
            }))
            .await?;
        debounced_tx
            .send(DebouncedFsEvent::from(FsEvent {
                library_id: Some(lib_id),
                path: unrelated_file.clone(),
                kind: FsEventKind::Created,
            }))
            .await?;
        drop(debounced_tx);
        tokio::time::timeout(Duration::from_secs(2), router).await??;
        shutdown_tx.send_replace(true);

        let mut drained = Vec::new();
        while let Some(req) = take_scan_request(&pending_scans).await {
            drained.push(req);
        }
        assert_eq!(
            drained.len(),
            2,
            "scoped manual directory refresh must stay separate from unrelated normal incremental events"
        );

        let manual_req = drained
            .iter()
            .find(|req| req.manual_metadata_refresh)
            .ok_or_else(|| anyhow::anyhow!("expected scoped manual directory refresh request"))?;
        assert_eq!(manual_req.library_id, Some(lib_id));
        assert!(!manual_req.collapsed);
        assert_eq!(
            manual_req.incremental_paths,
            Some(HashSet::from([scoped_dir]))
        );

        let normal_req = drained
            .iter()
            .find(|req| !req.manual_metadata_refresh)
            .ok_or_else(|| {
                anyhow::anyhow!("expected normal incremental request for unrelated file")
            })?;
        assert_eq!(normal_req.library_id, Some(lib_id));
        assert_eq!(
            normal_req.incremental_paths,
            Some(HashSet::from([unrelated_file]))
        );

        // Verify planner metadata policy: scoped manual refresh passes
        // `is_incremental_scan && !manual_metadata_refresh == false`, preserving full
        // remote scrape, missing art backfill, and TVDB crosswalk backfill without
        // requiring local sidecars.
        let is_incremental = true;
        let scoped_incremental_flag = is_incremental && !manual_req.manual_metadata_refresh;
        let normal_incremental_flag = is_incremental && !normal_req.manual_metadata_refresh;
        assert!(!scoped_incremental_flag);
        assert!(normal_incremental_flag);
        assert!(existing_item_needs_metadata_refresh(
            scoped_incremental_flag,
            true,
            false,
            false,
            false,
            false
        ));
        assert!(existing_item_needs_metadata_refresh(
            scoped_incremental_flag,
            false,
            true,
            false,
            false,
            false
        ));
        assert!(existing_item_needs_metadata_refresh(
            scoped_incremental_flag,
            false,
            false,
            true,
            false,
            false
        ));
        assert!(!existing_item_needs_metadata_refresh(
            normal_incremental_flag,
            true,
            true,
            true,
            false,
            false
        ));
        let folder_missing_art = HierarchyItem {
            id: 1,
            version_path: None,
            catalog_changed: false,
            needs_scrape: false,
            force_title_search: false,
            display_name: None,
            image_tags: serde_json::json!({}),
            backdrop_image_tags: serde_json::json!([]),
            has_provider_ids: true,
        };
        let opts = effective_library_options(&serde_json::json!({}), "tvshows");
        assert!(planner::needs_metadata_or_artwork(
            &folder_missing_art,
            "Series",
            &opts,
            &[],
            scoped_incremental_flag,
        ));
        assert!(!planner::needs_metadata_or_artwork(
            &folder_missing_art,
            "Series",
            &opts,
            &[],
            normal_incremental_flag,
        ));
        Ok(())
    }

    #[tokio::test]
    async fn multi_root_batch_delete_probe_isolates_root_timeout_drops_uncommitted_and_spares_breaker_on_present_files()
    -> anyhow::Result<()> {
        let state = crate::runtime::tests::test_state();
        let temp = tempfile::tempdir()?;
        let root_a = temp.path().join("RootA");
        let root_b = temp.path().join("RootB");
        tokio::fs::create_dir_all(&root_a).await?;
        tokio::fs::create_dir_all(&root_b).await?;
        tokio::fs::write(root_a.join("witness_a.mkv"), b"a").await?;
        tokio::fs::write(root_b.join("witness_b.mkv"), b"b").await?;

        let library = LibraryRow {
            id: 401,
            name: "MultiRoot".into(),
            r#type: "movies".into(),
            kind: "physical".into(),
            external_list_id: None,
            paths: serde_json::json!([root_a, root_b]),
            options: serde_json::json!({}),
            created_at: chrono::Utc::now(),
            last_scan_at: None,
        };
        let protection_state = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let make_row = |id: i64, path: PathBuf| items::DeleteCandidateRow {
            id,
            path: path.to_string_lossy().into_owned(),
            item_type: "Movie".into(),
            season_id: None,
            series_id: None,
        };

        // 1. Stale delete events on still-present files: probe confirms 0 missing, so
        //    reserve_batch is never called and the 10-minute circuit breaker is never tripped.
        let present_rows: Vec<items::DeleteCandidateRow> = (0..60)
            .map(|idx| make_row(idx + 1, root_a.join(format!("present_{idx}.mkv"))))
            .collect();
        let present_refs: Vec<&Path> = present_rows.iter().map(|r| Path::new(&r.path)).collect();
        let guard =
            RealtimeDeleteProtection::for_library_paths(&protection_state, &library, &present_refs)
                .await
                .ok_or_else(|| anyhow::anyhow!("healthy roots initialize protection"))?;
        let guard_ref = &guard;
        let stale_probed = probe_delete_candidates_with(
            present_rows,
            guard_ref,
            library.id,
            &state.indexing,
            None,
            None,
            |row| (Path::new(&row.path), &row.item_type),
            |path| async move {
                guard_ref
                    .probe_path_missing_with(&path, async { Ok::<_, std::io::Error>(()) })
                    .await
            },
        )
        .await;
        assert!(stale_probed.confirmed.is_empty());
        assert!(!stale_probed.interrupted);
        assert!(
            with_mount_protection(&protection_state, |g| {
                !g.delete_breaker.is_tripped(library.id, Instant::now())
            }),
            "stale delete events on still-present files must never trip the circuit breaker"
        );

        // 2. Multi-root batch where Root B times out mid-way:
        //    - Root B backoff is recorded ONLY on Root B (NOT Root A)
        //    - Remaining Root B candidates after timeout are NOT probed
        //    - Already-collected uncommitted Root B candidates are DROPPED
        //    - Root A candidates remain intact
        let a_missing_1 = root_a.join("a_missing_1.mkv");
        let b_missing_before_timeout = root_b.join("b_missing_1.mkv");
        let b_timeout = root_b.join("b_timeout_2.mkv");
        let b_unprobed_after_timeout = root_b.join("b_after_3.mkv");
        let a_present = root_a.join("a_present.mkv");
        let a_missing_2 = root_a.join("a_missing_2.mkv");
        let mixed_rows = vec![
            make_row(1, a_missing_1.clone()),
            make_row(2, b_missing_before_timeout),
            make_row(3, b_timeout.clone()),
            make_row(4, b_unprobed_after_timeout.clone()),
            make_row(5, a_present.clone()),
            make_row(6, a_missing_2),
        ];
        let probed_paths = Arc::new(std::sync::Mutex::new(Vec::<PathBuf>::new()));
        let probed_log = Arc::clone(&probed_paths);
        let probed = probe_delete_candidates_with(
            mixed_rows,
            guard_ref,
            library.id,
            &state.indexing,
            None,
            None,
            |row| (Path::new(&row.path), &row.item_type),
            |path_buf| {
                let probed_log = Arc::clone(&probed_log);
                let b_timeout_ref = b_timeout.clone();
                let a_present_ref = a_present.clone();
                async move {
                    guard_ref
                        .probe_path_missing_with(&path_buf, async {
                            lock_unpoisoned(&probed_log).push(path_buf.clone());
                            if path_buf == b_timeout_ref {
                                Err::<(), _>(std::io::Error::new(ErrorKind::TimedOut, "fuse stall"))
                            } else if path_buf == a_present_ref {
                                Ok(())
                            } else {
                                Err(std::io::Error::new(ErrorKind::NotFound, "gone"))
                            }
                        })
                        .await
                }
            },
        )
        .await;

        assert!(guard.is_root_backed_off(&root_b));
        assert!(!guard.is_root_backed_off(&root_a));
        assert_eq!(probed.timed_out_roots, HashSet::from([root_b]));
        let probed_list = lock_unpoisoned(&probed_paths).clone();
        assert!(
            !probed_list.contains(&b_unprobed_after_timeout),
            "candidates on Root B after a timeout must not be probed"
        );
        let confirmed_ids: Vec<i64> = probed.confirmed.iter().map(|r| r.id).collect();
        assert_eq!(
            confirmed_ids,
            vec![1, 6],
            "uncommitted Root B candidate (id 2) must be dropped while Root A candidates survive"
        );

        // 3. Shutdown firing mid-probe aborts immediately and marks interrupted.
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (started_tx, started_rx) = oneshot::channel();
        let started_slot = Arc::new(std::sync::Mutex::new(Some(started_tx)));
        let rows_for_cancel = vec![make_row(10, a_missing_1)];
        let mut cancel_fut = std::pin::pin!(probe_delete_candidates_with(
            rows_for_cancel,
            &guard,
            library.id,
            &state.indexing,
            Some(&shutdown_rx),
            None,
            |row| (Path::new(&row.path), &row.item_type),
            |_| {
                let started_slot = Arc::clone(&started_slot);
                async move {
                    if let Some(tx) = lock_unpoisoned(&started_slot).take() {
                        let _ = tx.send(());
                    }
                    std::future::pending::<PathMissingOutcome>().await
                }
            },
        ));
        assert!(futures_util::poll!(&mut cancel_fut).is_pending());
        started_rx.await?;
        shutdown_tx.send_replace(true);
        let cancelled = cancel_fut.await;
        assert!(cancelled.interrupted);
        assert!(cancelled.confirmed.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn pending_scan_queue_shallow_root_does_not_swallow_new_subdirectory_creation()
    -> Result<(), Box<dyn std::error::Error>> {
        let pending = tokio::sync::Mutex::new(PendingScanQueue::with_limits(4, 8));
        let lib_id = 402_i64;
        let root_dir = PathBuf::from("/movies");
        let new_subdir = PathBuf::from("/movies/NewFilm");

        // 1. Uncollapsed batch containing library root `/movies` MUST NOT swallow `/movies/NewFilm`.
        queue_incremental_scan_request(&pending, lib_id, root_dir.clone()).await;
        queue_incremental_scan_request(&pending, lib_id, new_subdir.clone()).await;
        let req = take_scan_request(&pending)
            .await
            .ok_or("expected incremental scan request")?;
        let paths = req.incremental_paths.ok_or("expected incremental paths")?;
        assert!(paths.contains(&root_dir));
        assert!(
            paths.contains(&new_subdir),
            "uncollapsed library root must not swallow newly moved-in populated subdirectory"
        );

        // 2. Collapsed batch containing library root `/movies` MUST ALSO NOT swallow `/movies/NewFilm`.
        let pending_collapsed = tokio::sync::Mutex::new(PendingScanQueue::with_limits(4, 8));
        queue_incremental_scan_request(
            &pending_collapsed,
            lib_id,
            PathBuf::from("/movies/root_file.mkv"),
        )
        .await;
        for idx in 0..MAX_INCREMENTAL_SCAN_PATHS {
            queue_incremental_scan_request(
                &pending_collapsed,
                lib_id,
                PathBuf::from(format!("/movies/Existing{idx:03}/movie.mkv")),
            )
            .await;
        }
        // Now Batch 0 is collapsed and contains `/movies` as one of its collapsed dirs.
        queue_incremental_scan_request(&pending_collapsed, lib_id, new_subdir.clone()).await;
        let mut collected = HashSet::new();
        while let Some(batch) = take_scan_request(&pending_collapsed).await {
            if let Some(batch_paths) = batch.incremental_paths {
                collected.extend(batch_paths);
            }
        }
        assert!(collected.contains(&root_dir));
        assert!(
            collected.contains(&new_subdir),
            "collapsed library root must not swallow newly moved-in populated subdirectory"
        );
        Ok(())
    }

    #[tokio::test]
    async fn shutdown_recovery_closes_mutation_batch_modified_probe_and_closed_handoff_gaps()
    -> anyhow::Result<()> {
        let state = crate::runtime::tests::test_state();
        let indexer = state.indexer();
        let pending_scans = Arc::new(tokio::sync::Mutex::new(PendingScanQueue::new()));
        let scan_notify = Arc::new(tokio::sync::Notify::new());
        let (deleted_tx, _deleted_rx) = mpsc::channel(16);
        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let rename_handoffs = Arc::new(std::sync::Mutex::new(RenameHandoffStore::default()));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_jobs_tx, jobs_shutdown_rx) = watch::channel(false);

        let lib_id = 403_i64;
        let path_protection = with_mount_protection(&protection, |g| g.path_protection());

        // Gap 1: execute_library_mutation_batch_locked stops on shutdown and records every
        // unexecuted mutation (including sidecar paths) in InterruptedScans while preserving handles.
        let rename_sidecar = PathBuf::from("/media/movies/renamed.nfo");
        let deleted_sidecar = PathBuf::from("/media/movies/deleted.nfo");
        let handle = PathProtectionHandle::from(path_protection.protect_pair(
            Some(lib_id),
            PathBuf::from("/media/movies/old.nfo"),
            rename_sidecar.clone(),
        ));
        shutdown_tx.send_replace(true);
        let mut effects = BatchMutationEffects::default();
        let mut interrupted_gap1 = InterruptedScans::new();
        let mut next_warn = Instant::now();
        let returned_handles = execute_library_mutation_batch_locked(
            &indexer,
            lib_id,
            vec![
                LibraryMutation::Delete {
                    path: deleted_sidecar.clone(),
                    attempt: 0,
                },
                LibraryMutation::Rename {
                    from: PathBuf::from("/media/movies/old.nfo"),
                    to: rename_sidecar.clone(),
                    protections: vec![handle],
                },
            ],
            &protection,
            &rename_handoffs,
            &mut next_warn,
            &mut effects,
            &shutdown_rx,
            &jobs_shutdown_rx,
            &mut interrupted_gap1,
        )
        .await;
        assert_eq!(returned_handles.len(), 1);
        drop(returned_handles);
        assert!(path_protection.is_empty());
        let recorded_gap1 = interrupted_gap1.get(&Some(lib_id)).ok_or_else(|| {
            anyhow::anyhow!("unexecuted mutations must record library in InterruptedScans")
        })?;
        assert!(recorded_gap1.contains(&rename_sidecar));
        assert!(recorded_gap1.contains(&deleted_sidecar));

        // Gap 2: probe_modified_is_missing_with interrupted by shutdown returns
        // InterruptedByShutdown, and classify_library_batch records the Modified sidecar.
        let (shutdown2_tx, shutdown2_rx) = watch::channel(false);
        let (_jobs2_tx, jobs2_rx) = watch::channel(false);
        let mut ctx = EventRouterContext {
            state: indexer,
            pending_scans: Arc::clone(&pending_scans),
            scan_notify: Arc::clone(&scan_notify),
            deleted_media_tx: deleted_tx,
            mount_protection: Arc::clone(&protection),
            rename_handoffs: Arc::clone(&rename_handoffs),
            shutdown_rx: shutdown2_rx,
            jobs_shutdown_rx: jobs2_rx,
        };
        let modified_nfo = PathBuf::from("/media/movies/edited.nfo");
        let (probe_started_tx, probe_started_rx) = oneshot::channel();
        {
            let mut probe_fut = std::pin::pin!(probe_modified_is_missing_with(
                &mut ctx,
                Some(lib_id),
                &modified_nfo,
                &mut next_warn,
                async move {
                    let _ = probe_started_tx.send(());
                    std::future::pending::<std::io::Result<()>>().await
                },
            ));
            assert!(futures_util::poll!(&mut probe_fut).is_pending());
            probe_started_rx.await?;
            shutdown2_tx.send_replace(true);
            assert_eq!(probe_fut.await, ModifiedProbeOutcome::InterruptedByShutdown);
        }

        // Verify classify interruption helper records the current Modified sidecar,
        // remaining queued events, and previously classified mutations together.
        let remaining_nfo = PathBuf::from("/media/movies/remaining.nfo");
        let prev_classified_poster = PathBuf::from("/media/movies/prev.jpg");
        let mut interrupted_gap2 = InterruptedScans::new();
        record_classify_interrupted(
            lib_id,
            Some(&modified_nfo),
            VecDeque::from([QueuedLibraryEvent::Fs(DebouncedFsEvent::from(FsEvent {
                library_id: Some(lib_id),
                path: remaining_nfo.clone(),
                kind: FsEventKind::Created,
            }))]),
            ClassifiedLibraryBatch {
                incremental_paths: vec![prev_classified_poster.clone()],
                ..ClassifiedLibraryBatch::default()
            },
            &mut interrupted_gap2,
        );
        let recorded_gap2 = interrupted_gap2.get(&Some(lib_id)).ok_or_else(|| {
            anyhow::anyhow!("interrupted Modified probe must record library in InterruptedScans")
        })?;
        assert!(recorded_gap2.contains(&modified_nfo));
        assert!(recorded_gap2.contains(&remaining_nfo));
        assert!(recorded_gap2.contains(&prev_classified_poster));

        let batch = DrainedLibraryBatch {
            events: VecDeque::from([QueuedLibraryEvent::Fs(DebouncedFsEvent::from(FsEvent {
                library_id: Some(lib_id),
                path: modified_nfo.clone(),
                kind: FsEventKind::Modified,
            }))]),
            manual_refresh: false,
            manual_refresh_dirs: Vec::new(),
            overflowed_sidecars: HashSet::new(),
        };
        let mut interrupted_classify = InterruptedScans::new();
        assert!(
            classify_library_batch(
                lib_id,
                batch,
                &mut ctx,
                &mut next_warn,
                &mut interrupted_classify,
            )
            .await
            .is_none()
        );
        assert!(
            interrupted_classify
                .get(&Some(lib_id))
                .is_some_and(|paths| paths.contains(&modified_nfo)),
            "interrupted Modified batch must preserve sidecar in InterruptedScans"
        );

        // Gap 3: handoff_library_batch_scans against a closed PendingScanQueue records
        // manual_refresh, manual_refresh_dirs, rescan_paths, incremental_paths, and overflowed_sidecars.
        let _ = close_scan_queue(&pending_scans).await;
        let rescan_nfo = PathBuf::from("/media/movies/rescan.nfo");
        let inc_poster = PathBuf::from("/media/movies/poster.jpg");
        let overflow_nfo = PathBuf::from("/media/movies/overflow.nfo");
        let mut interrupted_gap3 = InterruptedScans::new();
        handoff_library_batch_scans(
            &ctx,
            lib_id,
            ClassifiedLibraryBatch {
                mutations: Vec::new(),
                incremental_paths: vec![inc_poster.clone(), PathBuf::from("/media/movies/a.mkv")],
                manual_refresh: false,
                manual_refresh_dirs: vec![PathBuf::from("/media/movies/Action")],
                overflowed_sidecars: HashSet::from([overflow_nfo.clone()]),
            },
            vec![rescan_nfo.clone()],
            &mut interrupted_gap3,
        )
        .await;
        let recorded_gap3 = interrupted_gap3.get(&Some(lib_id)).ok_or_else(|| {
            anyhow::anyhow!("closed scan queue handoff must record library in InterruptedScans")
        })?;
        assert!(recorded_gap3.contains(&rescan_nfo));
        assert!(recorded_gap3.contains(&inc_poster));
        assert!(recorded_gap3.contains(&overflow_nfo));

        let mut interrupted_manual = InterruptedScans::new();
        handoff_library_batch_scans(
            &ctx,
            lib_id + 1,
            ClassifiedLibraryBatch {
                manual_refresh: true,
                ..ClassifiedLibraryBatch::default()
            },
            Vec::new(),
            &mut interrupted_manual,
        )
        .await;
        assert!(interrupted_manual.contains_key(&Some(lib_id + 1)));
        Ok(())
    }

    #[test]
    fn chained_rename_folds_intra_batch_and_hands_off_cross_window_without_breaking_rename_delete()
    {
        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let path_protection = with_mount_protection(&protection, |g| g.path_protection());
        let handoffs = Arc::new(std::sync::Mutex::new(RenameHandoffStore::default()));
        let lib_id = 404_i64;

        let a = PathBuf::from("/media/movies/a.mkv");
        let b = PathBuf::from("/media/movies/b.mkv");
        let c = PathBuf::from("/media/movies/c.mkv");
        let d = PathBuf::from("/media/movies/d.mkv");

        // 1. Intra-batch folding: A -> B, Delete(C), B -> C, C -> D folds into
        //    Delete(C), Rename(A -> D) carrying all 3 handles until commit.
        let h1 = PathProtectionHandle::from(path_protection.protect_pair(
            Some(lib_id),
            a.clone(),
            b.clone(),
        ));
        let h2 = PathProtectionHandle::from(path_protection.protect_pair(
            Some(lib_id),
            b.clone(),
            c.clone(),
        ));
        let h3 = PathProtectionHandle::from(path_protection.protect_pair(
            Some(lib_id),
            c.clone(),
            d.clone(),
        ));
        let mut batch = ClassifiedLibraryBatch {
            mutations: vec![
                LibraryMutation::Rename {
                    from: a.clone(),
                    to: b.clone(),
                    protections: vec![h1],
                },
                LibraryMutation::Delete {
                    path: c.clone(),
                    attempt: 0,
                },
                LibraryMutation::Rename {
                    from: b.clone(),
                    to: c.clone(),
                    protections: vec![h2],
                },
                LibraryMutation::Rename {
                    from: c.clone(),
                    to: d.clone(),
                    protections: vec![h3],
                },
            ],
            ..ClassifiedLibraryBatch::default()
        };
        batch.fold_linear_rename_chains();
        assert_eq!(batch.mutations.len(), 2);
        assert!(matches!(
            &batch.mutations[0],
            LibraryMutation::Delete { path, .. } if path == &c
        ));
        match &batch.mutations[1] {
            LibraryMutation::Rename {
                from,
                to,
                protections,
            } => {
                assert_eq!(from, &a);
                assert_eq!(to, &d);
                assert_eq!(protections.len(), 3);
            }
            LibraryMutation::Delete { .. } => panic!("expected folded Rename(A -> D)"),
        }
        // Intervening Delete(B) breaks folding.
        let mut blocked_batch = ClassifiedLibraryBatch {
            mutations: vec![
                LibraryMutation::Rename {
                    from: a.clone(),
                    to: b.clone(),
                    protections: Vec::new(),
                },
                LibraryMutation::Delete {
                    path: b.clone(),
                    attempt: 0,
                },
                LibraryMutation::Rename {
                    from: b.clone(),
                    to: c.clone(),
                    protections: Vec::new(),
                },
            ],
            ..ClassifiedLibraryBatch::default()
        };
        blocked_batch.fold_linear_rename_chains();
        assert_eq!(blocked_batch.mutations.len(), 3);
        drop(batch);
        assert!(path_protection.is_empty());

        // 2. Cross-window chained rename: Window 1 processes A -> B while Window 2's
        //    B -> C holds h2 in PathProtectionRegistry. B is NotFound on disk.
        let now = Instant::now();
        let w1_handle = PathProtectionHandle::from(path_protection.protect_pair(
            Some(lib_id),
            a.clone(),
            b.clone(),
        ));
        let w2_handle =
            PathProtectionHandle::from(path_protection.protect_pair(Some(lib_id), b.clone(), c));
        let action_w1 = resolve_missing_rename_destination(
            lib_id,
            &a,
            &b,
            &protection,
            std::slice::from_ref(&w1_handle),
            &[],
            Some(&handoffs),
            now,
        );
        assert_eq!(
            action_w1,
            RenameAction::Skip,
            "A -> B must NOT delete A while B -> C holds another protection handle"
        );
        // Dropping Window 1's handle still keeps A protected via the handoff guard!
        drop(w1_handle);
        assert!(path_protection.is_protected(lib_id, &a));

        // Window 2 arrives with B -> C: resolves handoff B -> A so it migrates A -> C directly.
        let (effective_from, handoff_guard) =
            resolve_rename_source(Some(&handoffs), lib_id, b.clone(), now);
        assert_eq!(effective_from, a);
        assert!(handoff_guard.is_some());
        drop(handoff_guard);
        drop(w2_handle);
        assert!(path_protection.is_empty());

        // 3. Genuine Rename(A -> B) followed by Delete(B) where NO other rename protects B:
        //    MUST still return RenameAction::DeleteSource so A is cleaned up!
        let solo_handle = PathProtectionHandle::from(path_protection.protect_pair(
            Some(lib_id),
            a.clone(),
            b.clone(),
        ));
        let genuine_delete_action = resolve_missing_rename_destination(
            lib_id,
            &a,
            &b,
            &protection,
            std::slice::from_ref(&solo_handle),
            &[LibraryMutation::Delete {
                path: b.clone(),
                attempt: 0,
            }],
            Some(&handoffs),
            now,
        );
        assert_eq!(
            genuine_delete_action,
            RenameAction::DeleteSource,
            "genuine Rename(A -> B) + Delete(B) must still delete source A"
        );
        drop(solo_handle);
        assert!(path_protection.is_empty());

        // 4. Handoff store enforces per-library bound (256) and TTL expiration cleanly.
        let mut bounded = RenameHandoffStore::default();
        for idx in 0..(MAX_RENAME_HANDOFFS_PER_LIBRARY + 10) {
            let guard = PathProtectionHandle::from(path_protection.protect_path(
                Some(lib_id),
                PathBuf::from(format!("/media/movies/src_{idx}.mkv")),
            ));
            bounded.record_at(
                lib_id,
                PathBuf::from(format!("/media/movies/dst_{idx}.mkv")),
                PathBuf::from(format!("/media/movies/src_{idx}.mkv")),
                Some(guard),
                now,
                RENAME_HANDOFF_TTL,
                MAX_RENAME_HANDOFFS_PER_LIBRARY,
            );
        }
        assert_eq!(
            path_protection.active_count(),
            MAX_RENAME_HANDOFFS_PER_LIBRARY
        );
        assert!(
            bounded
                .take_at(
                    lib_id,
                    Path::new("/media/movies/dst_0.mkv"),
                    now,
                    RENAME_HANDOFF_TTL
                )
                .is_none(),
            "oldest entry beyond 256 cap must be evicted"
        );
        // After TTL expires, entries are pruned and all source protections released.
        assert!(
            bounded
                .take_at(
                    lib_id,
                    Path::new("/media/movies/dst_260.mkv"),
                    now + RENAME_HANDOFF_TTL + Duration::from_secs(1),
                    RENAME_HANDOFF_TTL
                )
                .is_none()
        );
        assert!(path_protection.is_empty());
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
                assert!(futures_util::poll!(&mut fut).is_pending());
                if !slow_started && futures_util::poll!(&mut started_rx).is_ready() {
                    slow_started = true;
                }
                while let Ok((lib_id, _)) = install_rx.try_recv() {
                    installed.insert(lib_id);
                }
                tokio::task::yield_now().await;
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

    #[test]
    fn rename_handoff_ttl_descendant_dir_rewrite_and_destination_only_isolation()
    -> Result<(), Box<dyn std::error::Error>> {
        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let registry = with_mount_protection(&protection, |g| g.path_protection());
        let handoffs = Arc::new(std::sync::Mutex::new(RenameHandoffStore::default()));
        let now = Instant::now();

        // 1. Destination-only collision (`A -> B`, `C -> B` in remaining batch or next window):
        //    neither remaining's `h_cb` nor `C -> B`'s target B may suppress DeleteSource(A).
        let a = PathBuf::from("/media/a.mkv");
        let b = PathBuf::from("/media/b.mkv");
        let c = PathBuf::from("/media/c.mkv");
        let h_ab = PathProtectionHandle::from(registry.protect_pair(Some(1), a.clone(), b.clone()));
        let h_cb = PathProtectionHandle::from(registry.protect_pair(Some(1), c.clone(), b.clone()));
        let remaining_cb = vec![LibraryMutation::Rename {
            from: c.clone(),
            to: b.clone(),
            protections: vec![h_cb.clone()],
        }];
        assert!(
            matches!(
                resolve_missing_rename_destination(
                    1,
                    &a,
                    &b,
                    &protection,
                    std::slice::from_ref(&h_ab),
                    &remaining_cb,
                    Some(&handoffs),
                    now,
                ),
                RenameAction::DeleteSource
            ),
            "Rename(C->B) in remaining batch must not masquerade as downstream B->?"
        );
        // Same across debounce windows (remaining empty, h_cb live in registry):
        assert!(
            matches!(
                resolve_missing_rename_destination(
                    1,
                    &a,
                    &b,
                    &protection,
                    std::slice::from_ref(&h_ab),
                    &[],
                    Some(&handoffs),
                    now,
                ),
                RenameAction::DeleteSource
            ),
            "Cross-window Rename(C->B) target B must not suppress DeleteSource(A)"
        );
        drop(h_ab);
        drop(h_cb);

        // 2. Child moved into dir (`ShowA/ep1 -> ShowB/ep1`) followed by parent dir rename
        //    (`ShowB -> ShowC`): descendant handoff is extracted & rewritten to `ShowC/ep1`,
        //    and its TTL-bounded source guard expires cleanly without leaking after 60s.
        let src_ep = PathBuf::from("/media/ShowA/ep1.mkv");
        let mid_ep = PathBuf::from("/media/ShowB/ep1.mkv");
        let dir_b = PathBuf::from("/media/ShowB");
        let dir_c = PathBuf::from("/media/ShowC");
        let h_ep = PathProtectionHandle::from(registry.protect_pair(
            Some(1),
            src_ep.clone(),
            mid_ep.clone(),
        ));
        let h_dir = PathProtectionHandle::from(registry.protect_pair(
            Some(1),
            dir_b.clone(),
            dir_c.clone(),
        ));
        assert!(matches!(
            resolve_missing_rename_destination(
                1,
                &src_ep,
                &mid_ep,
                &protection,
                std::slice::from_ref(&h_ep),
                &[],
                Some(&handoffs),
                now,
            ),
            RenameAction::Skip
        ));
        drop(h_ep);
        drop(h_dir);

        // Before TTL expires, source_ep is protected; after TTL expires (even with NO further
        // renames to trigger prune_expired!), registry stops treating source_ep as protected.
        assert!(registry.is_protected_at(1, &src_ep, now + Duration::from_secs(30)));
        assert!(!registry.is_protected_at(1, &src_ep, now + RENAME_HANDOFF_TTL));

        // Directory rename `ShowB -> ShowC` before TTL extracts descendant handoff and rewrites dest.
        let descendants = lock_unpoisoned(&handoffs).take_descendants_at(
            1,
            &dir_b,
            now + Duration::from_secs(1),
            RENAME_HANDOFF_TTL,
        );
        assert_eq!(descendants.len(), 1);
        let (pending_to, entry) = &descendants[0];
        assert_eq!(pending_to, &mid_ep);
        assert_eq!(entry.original_from, src_ep);
        let rewritten = dir_c.join(pending_to.strip_prefix(&dir_b)?);
        assert_eq!(rewritten, PathBuf::from("/media/ShowC/ep1.mkv"));
        Ok(())
    }
}
