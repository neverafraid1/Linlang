//! Library watcher, scan queue coalescing, reconciliation, and ingestion.

pub mod cloud;
pub mod planner;
mod post_scan;
mod recovery;
pub mod source;

use emby_core::concurrency::wait_for_shutdown;
use emby_library::reconcile::{LibraryIndexer, MountUnavailable, RemovalSink, ScanChanges};
use std::collections::{HashMap, HashSet};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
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
use emby_core::{state::FsEvent, state::FsEventKind};
use emby_db::models::LibraryRow;
use emby_db::repo::{items, libraries};
use emby_library::realtime::{PendingRename, RealtimeDeleteProtection, RenameAction};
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
        cancel_rx: watch::Receiver<bool>,
    ) -> futures_util::future::BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            let (completion, result) = oneshot::channel();
            let refresh = ScheduledRefresh {
                cancel_rx,
                completion,
            };
            queue_scan_request(&self.pending, None, Some(refresh)).await;
            self.notify.notify_one();
            result
                .await
                .map_err(|_| "Library scan worker stopped".to_string())?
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
    let (debounced_tx, mut debounced_rx) = mpsc::channel::<FsEvent>(fs_event_buffer.max(1));
    let (deleted_media_tx, deleted_media_rx) =
        mpsc::channel::<DeletedMediaEvent>(fs_event_buffer.max(1));
    let deleted_media_handle = start_deleted_media_refresher(deleted_media_rx, app_state.clone());

    let mut debounce_shutdown = shutdown_rx.clone();
    let mut jobs_shutdown = app_state.jobs.subscribe_job_shutdown();
    let events_jobs_shutdown = jobs_shutdown.clone();
    let debounce = tokio::spawn(async move {
        let duration = Duration::from_secs(debounce_secs);
        emby_scanner::watcher::run_debounce_loop_until(
            fs_event_rx,
            watcher_rx,
            debounced_tx,
            duration,
            duration.saturating_mul(4),
            fs_event_buffer,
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
    let protection_for_events = Arc::clone(&mount_protection);
    let pending_for_events = Arc::clone(&pending_scans);
    let notify_for_events = Arc::clone(&scan_notify);
    let state_for_events = app_state.clone();
    let (events_done, events_drained) = oneshot::channel();
    let events_shutdown = shutdown_rx.clone();
    let events = tokio::spawn(async move {
        let mut interrupted = InterruptedScans::new();
        let mut delete_retry_interval = tokio::time::interval(DELETE_RETRY_INTERVAL);
        delete_retry_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        delete_retry_interval.tick().await;
        let mut delete_retries = std::collections::VecDeque::<PendingDeleteRetry>::new();
        let mut next_backoff_warning = Instant::now();

        loop {
            let maybe_event = tokio::select! {
                _ = delete_retry_interval.tick(), if !delete_retries.is_empty() => {
                    drain_due_delete_retries(
                        &state_for_events,
                        &pending_for_events,
                        &notify_for_events,
                        &deleted_media_tx,
                        &mut delete_retries,
                        &protection_for_events,
                    )
                    .await;
                    continue;
                }
                ev = debounced_rx.recv() => ev,
            };
            let Some(event) = maybe_event else {
                break;
            };
            // A shutdown scan cannot start. Drain accepted events by library
            // instead of doing filesystem I/O or racing a closed scan queue.
            if *events_shutdown.borrow() || *events_jobs_shutdown.borrow() {
                let paths = interrupted.entry(event.library_id).or_default();
                record_changed_sidecar_bounded(paths, &event.path);
                continue;
            }
            debug!("FS event: {:?} at {}", event.kind, event.path.display());

            if let FsEventKind::Renamed { from } = &event.kind
                && let Some(library_id) = event.library_id
            {
                handle_renamed_fs_event(
                    &state_for_events,
                    library_id,
                    from,
                    &event.path,
                    &pending_for_events,
                    &notify_for_events,
                    &deleted_media_tx,
                    &mut delete_retries,
                    &protection_for_events,
                    &mut next_backoff_warning,
                )
                .await;
                continue;
            }

            // 文件删除事件（或平台在重命名源路径上发出的已不存在路径 Modified 事件）：
            // 统一经过防误删比例保护与失败重试处理，不盲目触发全量扫描
            let treat_as_deleted = match &event.kind {
                FsEventKind::Deleted => true,
                FsEventKind::Modified => {
                    if skip_backed_off_path(
                        &protection_for_events,
                        &event.path,
                        &mut next_backoff_warning,
                    ) {
                        continue;
                    }
                    match probe_symlink_metadata(&event.path).await {
                        Err(error) if error.kind() == ErrorKind::TimedOut => {
                            warn!(
                                path = %event.path.display(),
                                %error,
                                "Skipping timed-out Modified event"
                            );
                            back_off_event_root(
                                &state_for_events,
                                &protection_for_events,
                                event.library_id,
                                &event.path,
                            )
                            .await;
                            continue;
                        }
                        Err(error) => error.kind() == ErrorKind::NotFound,
                        Ok(_) => false,
                    }
                }
                _ => false,
            };
            if treat_as_deleted {
                handle_deleted_fs_event(
                    &state_for_events,
                    event.library_id,
                    &event.path,
                    &pending_for_events,
                    &notify_for_events,
                    &deleted_media_tx,
                    &mut delete_retries,
                    0,
                    &protection_for_events,
                )
                .await;
                continue;
            }

            match &event.kind {
                // Native watcher and third-party "media updated" events should
                // only rescan the changed directory. Manual and scheduled
                // refreshes remain complete-library operations.
                FsEventKind::Created | FsEventKind::Modified => {
                    if is_sidecar_file(&event.path)
                        && emby_scanner::was_recently_written_by_linlang(&event.path).await
                    {
                        debug!(
                            path = %event.path.display(),
                            "Suppressing self-written sidecar filesystem event"
                        );
                        continue;
                    }
                    if let Some(library_id) = event.library_id {
                        state_for_events
                            .indexing
                            .unmark_recently_deleted_path(library_id, &event.path);
                        queue_incremental_scan_request(&pending_for_events, library_id, event.path)
                            .await;
                    } else {
                        queue_scan_request(&pending_for_events, None, None).await;
                    }
                }
                _ => queue_scan_request(&pending_for_events, event.library_id, None).await,
            }
            notify_for_events.notify_one();
        }
        for retry in delete_retries {
            interrupted.entry(retry.library_id).or_default();
        }
        let _ = events_done.send(interrupted);
    });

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
    let watcher_state = app_state;
    let mut watcher_shutdown_rx = shutdown_rx;
    let watcher = tokio::spawn(async move {
        let mut manager = emby_scanner::watcher::FsWatcherManager::new(watcher_tx);
        let mut registered = std::collections::HashMap::<i64, Vec<PathBuf>>::new();
        let mut scheduled_refreshes = std::collections::HashMap::new();
        let mut initial_reconciliation = true;
        loop {
            if *watcher_shutdown_rx.borrow() {
                break;
            }
            // Enable the notification listener before querying PostgreSQL so a
            // concurrent library update cannot be missed between the read and wait.
            let notified = watcher_state.indexing.library_watchers_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let retry = match libraries::get_all(&watcher_state.db).await {
                Ok(libraries) => {
                    reconcile_library_watchers(
                        &watcher_state,
                        &libraries,
                        &mut manager,
                        &mut registered,
                        initial_reconciliation,
                    )
                    .await;
                    reconcile_scheduled_refreshes(
                        &watcher_state,
                        &libraries,
                        &mut scheduled_refreshes,
                        &watcher_shutdown_rx,
                    );
                    initial_reconciliation = false;
                    false
                }
                Err(error) => {
                    warn!("Cannot reconcile library watchers and refresh schedules: {error}");
                    true
                }
            };
            tokio::select! {
                _ = wait_for_shutdown(&mut watcher_shutdown_rx) => break,
                _ = notified => {}
                _ = tokio::time::sleep(Duration::from_secs(5)), if retry => {}
            }
        }
        for (_, entry) in scheduled_refreshes.drain() {
            let _ = entry.task.await;
        }
    });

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

pub async fn reconcile_library_watchers(
    state: &IndexingService,
    libraries: &[LibraryRow],
    manager: &mut emby_scanner::watcher::FsWatcherManager,
    registered: &mut std::collections::HashMap<i64, Vec<PathBuf>>,
    initial_reconciliation: bool,
) {
    let mut desired = std::collections::HashMap::<i64, (String, Vec<PathBuf>, bool)>::new();
    for library in libraries {
        if library.is_virtual() {
            continue;
        }
        let realtime = library_option_bool(&library.options, "EnableRealtimeMonitor", false);
        if !realtime {
            continue;
        }
        let paths = configured_library_root_paths(&library.paths);
        if !paths.is_empty() {
            let recently_scanned = library.last_scan_at.is_some_and(|last_scan_at| {
                last_scan_at > chrono::Utc::now() - chrono::Duration::minutes(1)
            });
            desired.insert(
                library.id,
                (
                    library.name.clone(),
                    paths,
                    initial_reconciliation
                        || state.indexing.is_library_import_active(library.id)
                        || recently_scanned,
                ),
            );
        }
    }

    let obsolete: Vec<i64> = registered
        .keys()
        .filter(|library_id| !desired.contains_key(library_id))
        .copied()
        .collect();
    for library_id in obsolete {
        manager.unwatch_library(library_id);
        registered.remove(&library_id);
    }

    for (library_id, (name, paths, suppress_initial_scan)) in desired {
        if registered.get(&library_id) == Some(&paths) {
            continue;
        }
        manager.watch_library_async(library_id, paths.clone()).await;
        // Native watchers only receive changes made after registration. Queue
        // one reconciliation scan so files written in the registration window
        // are not permanently missed.
        if !suppress_initial_scan
            && let Some(path) = paths.first()
            && let Err(error) = manager
                .trigger_manual_refresh(Some(library_id), path.clone())
                .await
        {
            warn!("Cannot queue initial real-time scan for library {library_id}: {error}");
            continue;
        }
        registered.insert(library_id, paths);
        info!("Realtime monitor configured for library: {name}");
    }
}

pub const MAX_INCREMENTAL_SCAN_PATHS: usize = 64;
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
    // Shared work must also ignore cooperative cancellation inside the scanner.
    let cancel_rx = refresh
        .as_ref()
        .filter(|_| !has_non_scheduled_work)
        .map(|refresh| refresh.cancel_rx.clone());
    let scan = run(cancel_rx);
    tokio::pin!(scan);
    if let Some(mut refresh) = refresh {
        tokio::select! {
            biased;
            _ = refresh.completion.closed() => {
                if !has_non_scheduled_work {
                    return Ok(());
                }
            }
            result = &mut scan => {
                let outcome = result.map_err(|error| error.to_string());
                let _ = refresh.completion.send(outcome.clone());
                return outcome;
            }
        }
    }
    scan.await.map_err(|error| error.to_string())
}

#[derive(Default)]
pub struct PendingScan {
    pub refresh: Option<ScheduledRefresh>,
    has_non_scheduled_work: bool,
    collapsed: bool,
    pub incremental_paths: Vec<PathBuf>,
    pub changed_sidecars: std::collections::HashSet<PathBuf>,
    pub full_scan: bool,
}

impl PendingScan {
    fn merge_work(&mut self, refresh: Option<ScheduledRefresh>) {
        self.has_non_scheduled_work |= refresh.is_none();
        self.refresh = refresh.or_else(|| {
            self.refresh
                .take()
                .filter(|refresh| !refresh.completion.is_closed())
        });
    }
}

#[derive(Default)]
pub struct PendingScanQueue {
    requests: std::collections::HashMap<Option<i64>, std::collections::VecDeque<PendingScan>>,
    fifo_order: std::collections::VecDeque<i64>,
    closed: bool,
}

impl PendingScanQueue {
    pub fn new() -> Self {
        Self::default()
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

pub struct ScanRequest {
    pub library_id: Option<i64>,
    pub refresh: Option<ScheduledRefresh>,
    has_non_scheduled_work: bool,
    collapsed: bool,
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

pub async fn queue_incremental_scan_request(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: i64,
    path: PathBuf,
) {
    queue_scan_request_with_path(pending, Some(library_id), None, Some(path)).await;
}

fn coalesce_full_scan(
    requests: impl IntoIterator<Item = PendingScan>,
    refresh: Option<ScheduledRefresh>,
) -> PendingScan {
    let mut merged = PendingScan {
        full_scan: true,
        ..PendingScan::default()
    };
    for request in requests {
        merged.has_non_scheduled_work |= request.has_non_scheduled_work;
        merged.refresh = merged.refresh.or(request.refresh);
        extend_changed_sidecars_bounded(&mut merged.changed_sidecars, request.changed_sidecars);
    }
    merged.merge_work(refresh);
    merged
}

fn enqueue_library_incremental_path(
    requests: &mut std::collections::VecDeque<PendingScan>,
    refresh: Option<ScheduledRefresh>,
    path: PathBuf,
) {
    if requests.is_empty() {
        requests.push_back(PendingScan::default());
    }
    let Some(request) = requests.back_mut() else {
        return;
    };
    request.merge_work(refresh);
    record_changed_sidecar_bounded(&mut request.changed_sidecars, &path);
    if request.full_scan {
        return;
    }
    let already_covered = request.incremental_paths.iter().any(|existing| {
        existing == &path
            || path
                .parent()
                .is_some_and(|parent| parent == existing.as_path())
    });
    if !already_covered {
        request.incremental_paths.push(path);
    }
    if request.incremental_paths.len() <= MAX_INCREMENTAL_SCAN_PATHS {
        return;
    }

    // Collapse file paths to parent directories and deduplicate exact PathBufs
    // (preserving order) WITHOUT ancestor elimination before library roots are
    // known, so a root-level file cannot wipe out nested subdirectory targets.
    // Coalescing a burst of file updates never grants deletion authority
    // over its containing directory.
    request.collapsed = true;
    let collapsed_dirs = collapse_exact_incremental_dirs(&mut request.incremental_paths);
    if collapsed_dirs.len() <= MAX_INCREMENTAL_SCAN_PATHS {
        request.incremental_paths = collapsed_dirs;
        return;
    }

    // Split large bursts into bounded targeted incremental batches instead of
    // degrading into a full recursive cloud-drive scan, partitioning
    // `changed_sidecars` alongside each directory chunk.
    let all_sidecars = std::mem::take(&mut request.changed_sidecars);
    let all_collapsed_set: HashSet<PathBuf> = collapsed_dirs.iter().cloned().collect();
    let mut chunks = collapsed_dirs.chunks(MAX_INCREMENTAL_SCAN_PATHS);
    if let Some(first_chunk) = chunks.next() {
        request.changed_sidecars =
            partition_sidecars_for_chunk(&all_sidecars, first_chunk, &all_collapsed_set);
        request.incremental_paths.extend_from_slice(first_chunk);
    }
    let extra_batches: Vec<PendingScan> = chunks
        .map(|extra_chunk| PendingScan {
            has_non_scheduled_work: true,
            collapsed: true,
            incremental_paths: extra_chunk.to_vec(),
            changed_sidecars: partition_sidecars_for_chunk(
                &all_sidecars,
                extra_chunk,
                &all_collapsed_set,
            ),
            ..PendingScan::default()
        })
        .collect();
    requests.extend(extra_batches);
}

pub async fn queue_scan_request_with_path(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: Option<i64>,
    refresh: Option<ScheduledRefresh>,
    incremental_path: Option<PathBuf>,
) {
    let mut pending = pending.lock().await;
    if pending.is_closed() {
        if let Some(refresh) = refresh {
            let _ = refresh
                .completion
                .send(Err(SHUTDOWN_SCAN_WORKER_STOPPED_ERR.to_string()));
        }
        return;
    }
    if refresh.as_ref().is_some_and(|r| r.completion.is_closed()) {
        return;
    }
    if library_id.is_none() {
        let mut merged = coalesce_full_scan(
            pending
                .drain_all_ordered()
                .into_iter()
                .flat_map(|(_, requests)| requests),
            refresh,
        );
        if let Some(path) = incremental_path.as_deref() {
            record_changed_sidecar_bounded(&mut merged.changed_sidecars, path);
        }
        pending.queue_for(None).push_back(merged);
        return;
    }
    if let Some(global) = pending
        .requests
        .get_mut(&None)
        .and_then(|scans| scans.front_mut())
    {
        global.merge_work(refresh);
        if let Some(path) = incremental_path.as_deref() {
            record_changed_sidecar_bounded(&mut global.changed_sidecars, path);
        }
        return;
    }
    let requests = pending.queue_for(library_id);
    match incremental_path {
        Some(path) => enqueue_library_incremental_path(requests, refresh, path),
        None => {
            let merged = coalesce_full_scan(requests.drain(..), refresh);
            requests.push_back(merged);
        }
    }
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

pub struct PendingDeleteRetry {
    library_id: Option<i64>,
    path: PathBuf,
    attempts: u8,
    retry_at: std::time::Instant,
}

fn enqueue_delete_retry(
    error: emby_db::DbError,
    retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    library_id: Option<i64>,
    path: PathBuf,
    next_attempt: u8,
) {
    if !error.is_retryable_db_error() {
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

async fn drain_due_delete_retries(
    state: &IndexingService,
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
    scan_notify: &tokio::sync::Notify,
    deleted_media_tx: &mpsc::Sender<DeletedMediaEvent>,
    retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    mount_protection: &SharedMountProtection,
) {
    let now = std::time::Instant::now();
    let mut deferred = std::collections::VecDeque::new();
    while let Some(item) = retries.pop_front() {
        if item.retry_at > now {
            deferred.push_back(item);
            continue;
        }
        handle_deleted_fs_event(
            state,
            item.library_id,
            &item.path,
            pending_scans,
            scan_notify,
            deleted_media_tx,
            &mut deferred,
            item.attempts,
            mount_protection,
        )
        .await;
    }
    *retries = deferred;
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
async fn prepare_rename(
    state: &IndexingService,
    library_id: i64,
    from: &Path,
    to: &Path,
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
    mount_protection: &SharedMountProtection,
) -> RenameAction {
    // Serialize both native and CloudDrive migrations with the discovery
    // snapshot. Return the action before a fallback delete takes this lock.
    let pending = PendingRename::register(mount_protection, library_id, from, to);
    let scan_lock = state.indexing.library_scan_lock(library_id);
    let _mutation = scan_lock.lock().await;
    // Drop the registration before releasing the mutex to the next scan.
    let _pending = pending;
    let to_meta = match probe_metadata(to).await {
        Ok(meta) => meta,
        Err(error) if error.kind() == ErrorKind::NotFound => return RenameAction::DeleteSource,
        Err(error) => {
            if error.kind() == ErrorKind::TimedOut {
                back_off_event_root(state, mount_protection, Some(library_id), to).await;
            }
            warn!(library_id, to = %to.display(), %error, "Cannot inspect rename destination");
            return RenameAction::Skip;
        }
    };
    match emby_library::realtime::migrate(&state.db, library_id, from, to, to_meta.is_dir()).await {
        RenameAction::Migrated(ids) => {
            notify_renamed_items(state, &ids).await;
            RenameAction::RescanDestination
        }
        RenameAction::RescanBoth => {
            match sidecar_parent_exists(state, library_id, from, mount_protection).await {
                Ok(true) => {
                    queue_incremental_scan_request(pending_scans, library_id, from.to_path_buf())
                        .await;
                }
                Ok(false) => {}
                Err(_) => return RenameAction::Skip,
            }
            RenameAction::RescanDestination
        }
        action => action,
    }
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
    let action = prepare_rename(state, library_id, from, to, pending_scans, mount_protection).await;
    if matches!(
        action,
        RenameAction::DeleteSource | RenameAction::DeleteAndRescan
    ) {
        handle_deleted_fs_event(
            state,
            Some(library_id),
            from,
            pending_scans,
            scan_notify,
            deleted_media_tx,
            delete_retries,
            0,
            mount_protection,
        )
        .await;
    }
    if matches!(
        action,
        RenameAction::RescanDestination | RenameAction::DeleteAndRescan
    ) {
        queue_incremental_scan_request(pending_scans, library_id, to.to_path_buf()).await;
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

    let outcome = remove_deleted_media_item(state, library_id, path, mount_protection, None).await;
    let directory_library = match outcome {
        DeletedMediaRemovalOutcome::Removed(removed) => {
            emit_deleted_media_event(state, deleted_media_tx, removed).await;
            return;
        }
        DeletedMediaRemovalOutcome::Failed(error) => {
            enqueue_delete_retry(
                error,
                delete_retries,
                library_id,
                path.to_path_buf(),
                attempt.saturating_add(1),
            );
            return;
        }
        DeletedMediaRemovalOutcome::AmbiguousPath
        | DeletedMediaRemovalOutcome::BlockedByMountProtection => return,
        DeletedMediaRemovalOutcome::DirectoryContainer { library_id } => library_id,
        DeletedMediaRemovalOutcome::NotIndexed => {
            let Some(lib_id) = library_id else {
                return;
            };
            if emby_scanner::formats::is_media_file(path) {
                return;
            }
            if is_sidecar_file(path) {
                if let Ok(true) = sidecar_parent_exists(state, lib_id, path, mount_protection).await
                {
                    queue_incremental_scan_request(pending_scans, lib_id, path.to_path_buf()).await;
                    scan_notify.notify_one();
                }
                return;
            }
            lib_id
        }
    };
    handle_deleted_directory_event(
        state,
        directory_library,
        path,
        deleted_media_tx,
        delete_retries,
        attempt,
        mount_protection,
    )
    .await;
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
    if let Err(error) = delete_directory_descendants(
        state,
        library_id,
        dir_path,
        deleted_media_tx,
        mount_protection,
    )
    .await
    {
        enqueue_delete_retry(
            error,
            delete_retries,
            Some(library_id),
            dir_path.to_path_buf(),
            attempt.saturating_add(1),
        );
    }
}

async fn delete_directory_descendants(
    state: &IndexingService,
    library_id: i64,
    dir_path: &Path,
    deleted_media_tx: &mpsc::Sender<DeletedMediaEvent>,
    mount_protection: &SharedMountProtection,
) -> emby_db::DbResult<()> {
    // Descendants borrow this approval and must not reacquire the scan lock.
    let scan_lock = state.indexing.library_scan_lock(library_id);
    let _mutation = scan_lock.lock().await;
    let prefix = dir_path.to_string_lossy();
    let direct_limit = crate::indexing::cloud::DIRECTORY_DELETE_DIRECT_LIMIT;
    let mut batch = items::list_library_paths_under_prefix(
        &state.db,
        library_id,
        &prefix,
        (direct_limit + 1) as i64,
    )
    .await?;
    // Determine truncation before filtering app-deleted paths.
    let truncated = batch.len() > direct_limit;
    batch.retain(|child| {
        !state
            .indexing
            .was_recently_deleted_by_app(library_id, Path::new(child))
    });
    if batch.is_empty() && !truncated {
        return Ok(());
    }
    let Some(library) = libraries::get_by_id(&state.db, library_id).await? else {
        return Ok(());
    };
    if library.is_virtual() {
        return Ok(());
    }
    let Some(protection) =
        RealtimeDeleteProtection::for_path(mount_protection, &library, dir_path).await
    else {
        return Ok(());
    };
    if !protection.path_is_missing(dir_path).await {
        return Ok(());
    }
    let missing_count = if truncated {
        items::count_library_paths_under_prefix(&state.db, library_id, &prefix).await?
    } else {
        batch.len()
    };
    let Some(mut budget) = protection
        .reserve(
            &state.db,
            dir_path,
            missing_count,
            current_delete_limits(state),
        )
        .await?
    else {
        return Ok(());
    };

    // New rows can appear between page reads. Never exceed the original approval.
    let max_pages = (missing_count / direct_limit.max(1)).saturating_add(4);
    for _ in 0..max_pages {
        let mut made_progress = false;
        for child in batch {
            if budget.exhausted() {
                return Ok(());
            }
            let path = Path::new(&child);
            if state.indexing.was_recently_deleted_by_app(library_id, path) {
                continue;
            }
            match remove_deleted_media_item(
                state,
                Some(library_id),
                path,
                mount_protection,
                Some((&library, &mut budget)),
            )
            .await
            {
                DeletedMediaRemovalOutcome::Removed(removed) => {
                    made_progress = true;
                    emit_deleted_media_event(state, deleted_media_tx, removed).await;
                }
                DeletedMediaRemovalOutcome::Failed(error) => return Err(error),
                DeletedMediaRemovalOutcome::AmbiguousPath
                | DeletedMediaRemovalOutcome::BlockedByMountProtection => return Ok(()),
                DeletedMediaRemovalOutcome::NotIndexed
                | DeletedMediaRemovalOutcome::DirectoryContainer { .. } => {}
            }
        }
        if !truncated || !made_progress || budget.exhausted() {
            break;
        }
        batch = items::list_library_paths_under_prefix(
            &state.db,
            library_id,
            &prefix,
            direct_limit as i64,
        )
        .await?;
    }
    Ok(())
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

async fn remove_deleted_media_item(
    state: &IndexingService,
    library_id: Option<i64>,
    path: &Path,
    mount_protection: &SharedMountProtection,
    directory_budget: Option<(&LibraryRow, &mut DeleteBudgetGuard)>,
) -> DeletedMediaRemovalOutcome {
    let path_str = path.to_string_lossy().to_string();
    let capture_webhook = state.events.has_deleted_webhook_subscribers()
        && !library_id.is_some_and(|id| state.indexing.is_library_import_active(id));
    let Some(row) =
        (match lookup_deleted_media_row(state, library_id, &path_str, capture_webhook).await {
            Ok(row) => row,
            Err(outcome) => return outcome,
        })
    else {
        return DeletedMediaRemovalOutcome::NotIndexed;
    };

    if is_directory_container(&row.r#type) {
        return DeletedMediaRemovalOutcome::DirectoryContainer {
            library_id: row.library_id,
        };
    }
    // Directory children already run inside their parent's mutation lock.
    // The path predicate also guards a lookup that predates lock acquisition.
    let _mutation = match &directory_budget {
        None => Some(
            state
                .indexing
                .library_scan_lock(row.library_id)
                .lock_owned()
                .await,
        ),
        Some(_) => None,
    };
    // Directory children must use the policy snapshot that authorized the
    // original reservation. A fresh snapshot would make an old budget appear
    // valid even after a tighter policy was saved between two children.
    let owned;
    let (library, directory_budget) = match directory_budget {
        Some((library, budget)) => (library, Some(budget)),
        None => {
            owned = match libraries::get_by_id(&state.db, row.library_id).await {
                Ok(Some(library)) if !library.is_virtual() => library,
                Ok(_) => return DeletedMediaRemovalOutcome::BlockedByMountProtection,
                Err(error) => return DeletedMediaRemovalOutcome::Failed(error),
            };
            (&owned, None)
        }
    };
    let Some(protection) =
        RealtimeDeleteProtection::for_path(mount_protection, library, path).await
    else {
        return DeletedMediaRemovalOutcome::BlockedByMountProtection;
    };
    let mut budget = match protection
        .approve_file(
            &state.db,
            path,
            directory_budget,
            current_delete_limits(state),
        )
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
    let desired: std::collections::HashMap<i64, u64> = libraries
        .iter()
        .filter(|library| !library.is_virtual())
        .filter_map(|library| {
            let days = library
                .options
                .get("AutomaticRefreshIntervalDays")
                .and_then(|value| value.as_i64())?;
            let days = u64::try_from(days).ok().filter(|days| *days > 0)?;
            Some((library.id, days))
        })
        .collect();

    let existing_ids: Vec<i64> = scheduled.keys().copied().collect();
    for library_id in existing_ids {
        let keep = desired.get(&library_id).is_some_and(|days| {
            scheduled
                .get(&library_id)
                .is_some_and(|entry| entry.interval_days == *days)
        });
        if !keep && let Some(entry) = scheduled.remove(&library_id) {
            entry.task.abort();
        }
    }

    for (library_id, interval_days) in desired {
        if scheduled.contains_key(&library_id) {
            continue;
        }
        let Some(interval_secs) = interval_days.checked_mul(86_400) else {
            warn!("Automatic refresh interval is too large for library {library_id}");
            continue;
        };
        let event_tx = state.indexing.fs_event_tx.clone();
        let mut task_shutdown_rx = shutdown_rx.clone();
        let task = tokio::spawn(async move {
            let interval = Duration::from_secs(interval_secs);
            loop {
                tokio::select! {
                    _ = wait_for_shutdown(&mut task_shutdown_rx) => break,
                    _ = tokio::time::sleep(interval) => {}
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
        skip_enrichment,
        include_active_imports,
        cancel_rx,
        mount_protection,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_library_scan_with_sidecars(
    state: &IndexingService,
    library_id: Option<i64>,
    incremental: Option<IncrementalScan<'_>>,
    extra_changed_sidecars: Option<&std::collections::HashSet<PathBuf>>,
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

    let targets = match library_id {
        Some(id) => vec![id],
        None => libraries::physical_ids(&state.db).await?,
    };

    // 读取运行时配置
    let rt = state.runtime_config.read().await.clone();
    let protection = mount_protection
        .cloned()
        .unwrap_or_else(|| Arc::new(std::sync::Mutex::new(MountProtectionState::new())));
    let mut mount_failures = Vec::new();
    for library_id in targets {
        if scan_is_cancelled(&cancel_rx) {
            info!(library_id, "Library scan cancelled before starting library");
            break;
        }
        let result = scan_single_library(
            state,
            library_id,
            include_active_imports,
            incremental,
            &changed_sidecars,
            skip_enrichment,
            &cancel_rx,
            &protection,
            &rt,
        )
        .await;
        let result = match result {
            Ok(missing) if !missing.is_empty() && !scan_is_cancelled(&cancel_rx) => {
                recovery::rescan_missing(state, library_id, missing, &protection, &cancel_rx).await
            }
            Ok(_) => continue,
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            if !error.is::<MountUnavailable>() {
                return Err(error);
            }
            mount_failures.push(error.to_string());
        }
    }
    if !mount_failures.is_empty() && !scan_is_cancelled(&cancel_rx) {
        anyhow::bail!("{}", mount_failures.join("; "));
    }
    Ok(())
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
    let library_scan_lock = state.indexing.library_scan_lock(library_id);
    let library_scan_guard = library_scan_lock.lock().await;
    if scan_is_cancelled(cancel_rx) {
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
    if let Some(input) = incremental.filter(|input| !input.collapsed) {
        scan.reconcile_dirs =
            recovery::eligible_dirs(&scan.library_paths, input.paths, &scan_targets);
    }
    if !is_incremental_scan {
        scan.indexer().check_mounts().await?;
    }
    let result = scan
        .run(scan_targets, library_scan_guard, changed_sidecars)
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
        let complete = self
            .finish_catalog(&scanned_paths, &mut changes, scan_had_errors)
            .await;
        drop(scanned_paths);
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
    async fn cancelled_global_refresh_still_scans_coalesced_filesystem_work() {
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

            let request = take_scan_request(&pending).await.unwrap();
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
    fn root_budget_survives_a_partial_commit_below_the_size_threshold() {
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
        let mut budget = reserve(50, 10).unwrap();
        let cleanup = items::DeletedMediaCleanup {
            version_ids: (1..=9).collect(),
            media_paths: (1..=9).map(|i| format!("/cloud/{i}.mkv")).collect(),
            ..Default::default()
        };
        budget.commit(10, &cleanup, std::slice::from_ref(&root));
        assert!(reserve(41, 1).is_ok());
        assert!(reserve(41, 2).is_err());
    }

    #[test]
    fn dropped_budget_releases_unwritten_slots_and_keeps_actual_deletions() {
        let protection = Arc::new(std::sync::Mutex::new(MountProtectionState::new()));
        let rt = RuntimeConfig {
            delete_settings_ready: true,
            scan_delete_protect_min_items: 50,
            scan_delete_protect_max_ratio_percent: 20,
            ..RuntimeConfig::default()
        };
        let mut budget =
            DeleteBudgetGuard::reserve(&protection, 1, 100, 20, rt.delete_limits(), false, &[])
                .unwrap();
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
    async fn pending_scan_queue_preserves_fifo_fairness_and_concurrent_per_library_dispatch() {
        let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
        for lib_id in [30_i64, 10, 50, 20, 40] {
            queue_scan_request(&pending, Some(lib_id), None).await;
        }

        // Library 30 is first in FIFO order. Mark 30 active and enqueue a follow-up event on 30.
        let mut active = HashMap::new();
        let first = take_next_runnable_scan_request(&pending, &active)
            .await
            .unwrap();
        assert_eq!(first.library_id, Some(30));
        active.insert(Some(30), tokio::spawn(async {}).id());

        queue_incremental_scan_request(&pending, 30, PathBuf::from("/media/lib30/new.mkv")).await;

        // While library 30 is active, libraries 10, 50, 20, 40 dequeue in exact FIFO order
        // without blocking behind library 30!
        let mut concurrent_order = Vec::new();
        while let Some(req) = take_next_runnable_scan_request(&pending, &active).await {
            let id = req.library_id.unwrap();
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
            .expect("follow-up scan for library 30 must run after initial scan completes");
        assert_eq!(follow_up.library_id, Some(30));
        assert!(follow_up.incremental_paths.is_some());
    }

    #[tokio::test]
    async fn bulk_sidecar_edits_over_64_are_preserved_and_partitioned_across_split_chunks() {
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
        let single_dir_req = take_scan_request(&pending).await.unwrap();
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
            let chunk_dirs = req.incremental_paths.expect("must stay incremental");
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
    }

    #[tokio::test]
    async fn root_file_plus_over_64_subdirs_preserves_all_nested_targets_across_chunks() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("Movies");
        std::fs::create_dir_all(&root).unwrap();
        let root_file = root.join("LooseRoot.mkv");
        let root_poster = root.join("poster.jpg");
        std::fs::write(&root_file, b"video").unwrap();
        std::fs::write(&root_poster, b"poster").unwrap();

        let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
        let library_id = 88_i64;
        queue_incremental_scan_request(&pending, library_id, root_file).await;
        queue_incremental_scan_request(&pending, library_id, root_poster.clone()).await;

        let mut expected_recursive = HashSet::new();
        let mut expected_sidecars = HashSet::from([root_poster]);
        for idx in 0..70 {
            let sub = root.join(format!("Film{idx:03}"));
            std::fs::create_dir_all(&sub).unwrap();
            let mkv = sub.join(format!("Film{idx:03}.mkv"));
            std::fs::write(&mkv, b"video").unwrap();
            queue_incremental_scan_request(&pending, library_id, mkv).await;
            if idx == 68 {
                let nfo = sub.join("movie.nfo");
                std::fs::write(&nfo, b"<movie/>").unwrap();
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
            let paths = req.incremental_paths.expect("must stay incremental");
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
    }

    #[tokio::test]
    async fn full_scan_coalescing_preserves_and_rebases_changed_sidecars_and_closed_queue_fails_late_callers()
     {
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
            .expect("full scan request must be runnable");
        assert_eq!(full_req.library_id, Some(library_id));
        assert!(full_req.incremental_paths.is_none());
        assert_eq!(
            full_req.changed_sidecars,
            HashSet::from([nfo_before, poster_before, nfo_after])
        );

        #[cfg(unix)]
        {
            let temp = tempfile::tempdir().unwrap();
            let real_root = temp.path().join("real_movies");
            let symlink_root = temp.path().join("configured_link");
            let film_dir = real_root.join("FilmA");
            std::fs::create_dir_all(&film_dir).unwrap();
            std::os::unix::fs::symlink(&real_root, &symlink_root).unwrap();
            let watcher_nfo = film_dir.join("movie.nfo");
            std::fs::write(&watcher_nfo, b"<movie/>").unwrap();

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
            queued_rx.await.unwrap(),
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
            late_refresh_rx.await.unwrap(),
            Err(SHUTDOWN_SCAN_WORKER_STOPPED_ERR.to_string())
        );
        assert!(take_scan_request(&pending).await.is_none());
    }

    #[tokio::test]
    async fn incremental_ignore_hidden_filters_hidden_ancestors_strictly_below_library_root() {
        let temp = tempfile::tempdir().unwrap();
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

        std::fs::create_dir_all(&visible_film_dir).unwrap();
        std::fs::create_dir_all(&hidden_leaf_dir).unwrap();
        std::fs::create_dir_all(&hidden_ancestor_film_dir).unwrap();
        std::fs::write(&visible_film, b"video").unwrap();
        std::fs::write(&root_loose_film, b"video").unwrap();
        std::fs::write(&root_hidden_file, b"meta").unwrap();
        std::fs::write(&nested_hidden_file, b"temp").unwrap();
        std::fs::write(&hidden_ancestor_film, b"video").unwrap();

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
    }
}
