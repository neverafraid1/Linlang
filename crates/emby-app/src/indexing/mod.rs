//! Library watcher, scan queue coalescing, reconciliation, and ingestion.

pub mod cloud;
pub mod planner;
mod post_scan;
mod recovery;
pub mod source;

mod deletion;
mod dispatcher;
mod event_router;
mod rename;
mod scan;
mod scan_queue;
mod watch_registration;

pub use deletion::{
    DeletedMediaRemovalOutcome, PendingDeleteRetry, handle_deleted_directory_event,
    handle_deleted_fs_event,
};
pub use rename::handle_renamed_fs_event;
#[cfg(any(test, feature = "test-support"))]
pub use scan::run_library_scan;
pub use scan::{
    LibraryScan, existing_item_needs_metadata_refresh, library_changed_item_ids,
    remove_orphaned_tv_hierarchy,
};
#[cfg(any(test, feature = "test-support"))]
pub use scan_queue::take_scan_request;
pub use scan_queue::{
    MAX_INCREMENTAL_SCAN_PATHS, MAX_PENDING_INCREMENTAL_BATCHES_PER_LIBRARY,
    MAX_TOTAL_PENDING_INCREMENTAL_BATCHES, PendingScan, PendingScanQueue, ScanRequest,
    ScheduledRefresh, queue_incremental_scan_request, queue_manual_directory_refresh_request,
    queue_scan_request, queue_scan_request_with_path, take_next_runnable_scan_request,
};
pub use watch_registration::{ScheduledLibraryRefresh, reconcile_library_watchers};

use dispatcher::run_scan_dispatcher;
use event_router::{EventRouterContext, run_fs_event_router};
use rename::RenameHandoffStore;
use scan_queue::{cancel_queued_refresh, queue_scan_request_with_token};
use watch_registration::run_library_watcher_loop;

use crate::runtime::{
    IndexingState, JobRuntime, LibraryEvents, ResourceBudget, RuntimeConfigStore,
    ScanDeleteSettings, ServiceFactory,
};
use crate::workers::{DeletedMediaEvent, start_deleted_media_refresher};
use emby_core::concurrency::wait_for_shutdown;
use emby_core::state::{DebouncedFsEvent, FsEvent};
use emby_library::mount::SharedMountProtection;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{error, info};

/// Resources shared by the watcher, a scan and its post-scan work.
#[derive(Clone)]
pub struct IndexingService {
    pub(crate) db: emby_db::PgPool,
    pub(crate) indexing: IndexingState,
    pub(crate) media_cache: emby_catalog::MediaReadCache,
    pub(crate) ws_broadcast_tx: Arc<tokio::sync::broadcast::Sender<String>>,
    pub(crate) direct_link: Option<Arc<emby_playback::direct_link::DirectLinkService>>,
    streams: crate::streaming::StreamSlots,
    runtime_config: Arc<RuntimeConfigStore>,
    config: Arc<emby_core::config::AppConfig>,
    providers: emby_metadata::provider::ProviderResources,
    jobs: JobRuntime,
    budget: ResourceBudget,
    analysis: crate::analysis::Analysis,
    scraping: emby_scraping::execution::ScrapeService,
    events: LibraryEvents,
}
impl IndexingService {
    pub fn with_direct_link(
        mut self,
        direct_link: Arc<emby_playback::direct_link::DirectLinkService>,
    ) -> Self {
        self.direct_link = Some(direct_link);
        self
    }

    pub(crate) fn effective_direct_link(
        &self,
    ) -> Option<Arc<emby_playback::direct_link::DirectLinkService>> {
        self.direct_link
            .clone()
            .or_else(|| self.streams.direct_link())
    }
}
impl ServiceFactory {
    pub fn indexer(&self) -> IndexingService {
        IndexingService {
            db: self.db.clone(),
            indexing: self.indexing.clone(),
            media_cache: self.media_cache.clone(),
            ws_broadcast_tx: self.ws_broadcast_tx.clone(),
            direct_link: None,
            streams: self.session_cache.streams.clone(),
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

    let path_protection = scan::bind_mount_paths(&app_state, &mount_protection);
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
