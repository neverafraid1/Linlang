use super::*;
use crate::AppError;

/// Marks a library whose catalogue is being populated by a synchronous
/// migration. Dropping the HTTP response drops this guard as well, so normal
/// scans are never suppressed permanently after a client disconnect.
pub struct LibraryImportGuard {
    library_id: i64,
    active: Arc<DashMap<i64, ()>>,
}

impl Drop for LibraryImportGuard {
    fn drop(&mut self) {
        self.active.remove(&self.library_id);
    }
}

/// Marks a library as executing an active full or incremental scan (distinct
/// from brief realtime rename/delete mutations holding `library_scan_lock`).
pub struct ActiveLibraryScanGuard {
    library_id: i64,
    active: Arc<DashMap<i64, usize>>,
}

impl Drop for ActiveLibraryScanGuard {
    fn drop(&mut self) {
        if let dashmap::mapref::entry::Entry::Occupied(mut entry) =
            self.active.entry(self.library_id)
        {
            let count = entry.get_mut();
            *count = count.saturating_sub(1);
            if *count == 0 {
                entry.remove();
            }
        }
    }
}

/// Keeps the boolean cancellation adapter alive for existing media workers.
pub struct TaskCancellationGuard {
    _registration: Option<JobCancelGuard>,
    reason: watch::Receiver<Option<CancelReason>>,
    forwarder: tokio::task::JoinHandle<()>,
}

impl TaskCancellationGuard {
    /// The reason on this worker's channel, even if its task key is reused.
    pub fn reason(&self) -> Option<CancelReason> {
        *self.reason.borrow()
    }
}

impl Drop for TaskCancellationGuard {
    fn drop(&mut self) {
        self.forwarder.abort();
    }
}

impl IndexingState {
    pub fn begin_library_import(&self, library_id: i64) -> LibraryImportGuard {
        self.active_library_imports.insert(library_id, ());
        LibraryImportGuard {
            library_id,
            active: Arc::clone(&self.active_library_imports),
        }
    }

    pub fn is_library_import_active(&self, library_id: i64) -> bool {
        self.active_library_imports.contains_key(&library_id)
    }

    /// Record a `(library_id, path)` right before Linlang deletes it on disk so
    /// echoed `Deleted` events from CloudDrive2 or local FS watchers are ignored
    /// only for the library whose catalog row is being removed.
    pub fn mark_recently_deleted_path(&self, library_id: i64, path: &std::path::Path) {
        record_recently_deleted_path_at(
            &self.recently_deleted_paths,
            library_id,
            path,
            Instant::now(),
            RECENTLY_DELETED_PATH_TTL,
        );
    }

    /// Clear a previously recorded delete suppression (used when deletion fails
    /// or when a new file is created at the same path within the TTL window).
    pub fn unmark_recently_deleted_path(&self, library_id: i64, path: &std::path::Path) {
        let key = canonical_delete_suppression_key(path);
        if !key.is_empty() {
            self.recently_deleted_paths.remove(&(library_id, key));
        }
    }

    /// Returns `true` if `(library_id, path)` was deleted by Linlang within the
    /// suppression TTL window.
    pub fn was_recently_deleted_by_app(&self, library_id: i64, path: &std::path::Path) -> bool {
        check_recently_deleted_path_at(
            &self.recently_deleted_paths,
            library_id,
            path,
            Instant::now(),
            RECENTLY_DELETED_PATH_TTL,
        )
    }

    /// Per-library mutex coordinating library scans with realtime TV orphan pruning.
    pub fn library_scan_lock(&self, library_id: i64) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(
            &*self
                .library_scan_locks
                .entry(library_id)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    /// Mark an active full/incremental scan on `library_id` and notify any
    /// TV orphan pruner waiting on a transient mutation lock so it defers
    /// promptly to the scan's completion pass.
    pub fn begin_library_scan(&self, library_id: i64) -> ActiveLibraryScanGuard {
        *self.active_library_scans.entry(library_id).or_insert(0) += 1;
        self.library_scan_started_notify.notify_waiters();
        ActiveLibraryScanGuard {
            library_id,
            active: Arc::clone(&self.active_library_scans),
        }
    }

    pub fn is_library_scan_active(&self, library_id: i64) -> bool {
        self.active_library_scans
            .get(&library_id)
            .is_some_and(|count| *count > 0)
    }

    pub fn mark_tv_orphan_prune_needed(&self, library_id: i64) {
        self.pending_tv_orphan_prunes.insert(library_id, ());
    }

    pub fn take_tv_orphan_prune_needed(&self, library_id: i64) -> bool {
        self.pending_tv_orphan_prunes.remove(&library_id).is_some()
    }

    pub fn invalidate_cloud_roots(&self) {
        self.cloud_roots_tx
            .send_modify(|seq| *seq = seq.wrapping_add(1));
    }

    pub fn subscribe_cloud_roots(&self) -> watch::Receiver<u64> {
        self.cloud_roots_tx.subscribe()
    }

    pub fn notify_library_watchers(&self) {
        self.invalidate_cloud_roots();
        self.library_watchers_notify.notify_one();
    }

    pub fn notify_scrape_queue(&self) {
        self.scrape_queue_notify.notify_one();
    }
}
impl ResourceBudget {
    /// Apply runtime [`EnhancementConfig`] concurrency limits live to all
    /// process-wide dynamic background gates.
    pub fn sync_enhancement_gates(&self, enhancements: &EnhancementConfig) {
        let sanitized = enhancements.clone().sanitized();
        self.background_probe_gate
            .set_limit(sanitized.media_info_concurrency);
        self.metadata_scrape_gate
            .set_limit(sanitized.metadata_scrape_concurrency);
        self.analysis_gate
            .set_limit(sanitized.marker_detection_concurrency);
    }
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum AdmissionPhase {
    #[default]
    Open,
    ShuttingDown,
    Quiescing,
    ExclusiveRestore,
    RestartRequired,
    RecoveryRequired,
}

#[derive(Default)]
struct AdmissionState {
    phase: AdmissionPhase,
    critical_closed: bool,
}

type QuiesceHook = Box<dyn FnOnce() -> std::pin::Pin<Box<dyn Future<Output = bool> + Send>> + Send>;

#[derive(Default)]
struct RestoreQuiesceHooks {
    before_lease_drain: Option<QuiesceHook>,
    after_jobs_drained: Option<QuiesceHook>,
}

/// The phase lock only covers admission. Receiver lifetime covers the actual
/// work, including off-thread I/O and dedicated (non-pool) PG connections.
pub struct MaintenanceAdmission {
    state: std::sync::Mutex<AdmissionState>,
    quiesce_hooks: std::sync::Mutex<RestoreQuiesceHooks>,
    leases: watch::Sender<()>,
    ordinary_jobs: ActiveJobTracker,
    stop: watch::Sender<bool>,
    critical: ActiveJobTracker,
    failed: AtomicBool,
}

impl Default for MaintenanceAdmission {
    fn default() -> Self {
        Self {
            state: Default::default(),
            quiesce_hooks: Default::default(),
            leases: watch::channel(()).0,
            ordinary_jobs: ActiveJobTracker::default(),
            stop: watch::channel(false).0,
            critical: ActiveJobTracker::default(),
            failed: AtomicBool::new(false),
        }
    }
}

pub type WorkerGroup<const N: usize> = [(&'static str, tokio::task::JoinHandle<()>); N];

pub struct MaintenanceLease {
    _active: watch::Receiver<()>,
}

#[must_use = "retain until the job settles"]
pub struct TrackedJobGuard {
    _job: ActiveJobGuard,
    _lease: MaintenanceLease,
}

#[must_use = "retain through credential persistence and publication"]
pub struct CriticalExchangeGuard {
    _exchange: ActiveJobGuard,
}

impl MaintenanceAdmission {
    fn state(&self) -> std::sync::MutexGuard<'_, AdmissionState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn admit(&self) -> crate::AppResult<MaintenanceLease> {
        let state = self.state();
        if state.phase != AdmissionPhase::Open {
            return Err(AppError::ServiceUnavailable(
                "Restore maintenance in progress".into(),
            ));
        }
        Ok(MaintenanceLease {
            _active: self.leases.subscribe(),
        })
    }

    /// Start only during assembly. The supervisor retains the lease through
    /// the worker's join, even if the public shutdown waiter is dropped.
    pub fn start_worker(
        self: &Arc<Self>,
        start: impl FnOnce(watch::Receiver<bool>) -> tokio::task::JoinHandle<()>,
    ) -> crate::AppResult<tokio::task::JoinHandle<()>> {
        let lease = self.admit()?;
        let worker = start(self.stop.subscribe());
        Ok(self.supervise_worker(lease, worker))
    }

    /// The filesystem watcher creates a group of related workers and an
    /// application handle together. Admit the group before starting any of it.
    pub async fn start_worker_group<T, F, const N: usize>(
        self: &Arc<Self>,
        start: impl FnOnce(watch::Receiver<bool>) -> F,
    ) -> crate::AppResult<(WorkerGroup<N>, T)>
    where
        F: Future<Output = (WorkerGroup<N>, T)>,
    {
        let lease = self.admit()?;
        let (workers, handle) = start(self.stop.subscribe()).await;
        let supervised = workers.map(|(name, worker)| {
            let member = MaintenanceLease {
                _active: lease._active.clone(),
            };
            (name, self.supervise_worker(member, worker))
        });
        Ok((supervised, handle))
    }

    fn supervise_worker(
        self: &Arc<Self>,
        lease: MaintenanceLease,
        worker: tokio::task::JoinHandle<()>,
    ) -> tokio::task::JoinHandle<()> {
        let admission = self.clone();
        let (finished, waiter) = tokio::sync::oneshot::channel();
        // Cancelling a shutdown waiter cannot cancel this owner or release
        // its lease while a worker is still awaiting a blocking operation.
        tokio::spawn(async move {
            if let Err(error) = worker.await {
                admission.failed.store(true, Ordering::Release);
                tracing::error!(%error, "Maintenance worker failed");
            }
            drop(lease);
            let _ = finished.send(());
        });
        tokio::spawn(async move {
            let _ = waiter.await;
        })
    }

    /// Both shutdown and restore quiescence must release read-only transfers
    /// before waiting for request leases. Job cancellation is a later phase.
    pub fn subscribe_transfer_shutdown(&self) -> watch::Receiver<bool> {
        self.stop.subscribe()
    }

    pub fn stop_workers(&self) {
        {
            let mut state = self.state();
            if state.phase == AdmissionPhase::Open {
                state.phase = AdmissionPhase::ShuttingDown;
            }
        }
        self.stop.send_replace(true);
    }

    /// Only a worker holding its original lease may finish queued work on
    /// server shutdown. Restore permits only already-running operations.
    pub(crate) fn worker_drain_allowed(&self) -> bool {
        matches!(
            self.state().phase,
            AdmissionPhase::Open | AdmissionPhase::ShuttingDown
        )
    }

    pub async fn drain_leases(&self) {
        self.leases.closed().await;
    }

    async fn drain_critical_exchanges(&self) {
        while !self.critical.wait_for_drain(Duration::from_secs(30)).await {
            tracing::warn!(
                active = self.critical.active_count(),
                "Waiting for OAuth exchanges to settle"
            );
        }
    }

    /// Register server-level quiesce hooks executed once when entering restore
    /// maintenance:
    /// - `before_lease_drain`: stops independent schedulers, upgraded WebSockets,
    ///   and active FFmpeg child processes before waiting for request/worker leases;
    /// - `after_jobs_drained`: flushes in-memory batch consumers to PostgreSQL
    ///   before closing `PgPool` and creating the rollback dump.
    pub fn install_restore_quiesce_hooks<Pre, PreFut, Post, PostFut>(
        &self,
        before_lease_drain: Pre,
        after_jobs_drained: Post,
    ) where
        Pre: FnOnce() -> PreFut + Send + 'static,
        PreFut: Future<Output = bool> + Send + 'static,
        Post: FnOnce() -> PostFut + Send + 'static,
        PostFut: Future<Output = bool> + Send + 'static,
    {
        let mut hooks = self.quiesce_hooks.lock().unwrap_or_else(|e| e.into_inner());
        hooks.before_lease_drain = Some(Box::new(move || Box::pin(before_lease_drain())));
        hooks.after_jobs_drained = Some(Box::new(move || Box::pin(after_jobs_drained())));
    }

    fn take_quiesce_hooks(&self) -> RestoreQuiesceHooks {
        let mut hooks = self.quiesce_hooks.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *hooks)
    }

    /// All fallible preflight work precedes this one-way transition. Workers
    /// must never restart with stale state after the pool has been closed.
    #[cfg(test)]
    pub(crate) async fn quiesce(&self) -> crate::AppResult<()> {
        self.quiesce_with(async {}, async {}).await
    }

    pub(crate) async fn quiesce_with(
        &self,
        extra_before_lease_drain: impl Future<Output = ()>,
        extra_after_jobs_drained: impl Future<Output = ()>,
    ) -> crate::AppResult<()> {
        {
            let mut state = self.state();
            if state.phase != AdmissionPhase::Open {
                return Err(AppError::ServiceUnavailable(
                    "Restore already in progress".into(),
                ));
            }
            state.phase = AdmissionPhase::Quiescing;
        }
        let hooks = self.take_quiesce_hooks();
        self.stop_workers();
        let pre_ok = match hooks.before_lease_drain {
            Some(pre) => {
                let (ok, ()) = tokio::join!(pre(), extra_before_lease_drain);
                ok
            }
            None => {
                extra_before_lease_drain.await;
                true
            }
        };
        if !pre_ok {
            self.failed.store(true, Ordering::Release);
        }
        self.drain_critical_exchanges().await;
        self.drain_leases().await;
        // Claim producers have now stopped and handed off their final runs.
        // Waiting on the tracker never abandons a job or its SQL operation.
        while !self
            .ordinary_jobs
            .wait_for_drain(Duration::from_secs(60))
            .await
        {
            tracing::warn!(
                active = self.ordinary_jobs.active_count(),
                "Waiting for pre-restore jobs"
            );
        }
        let post_ok = match hooks.after_jobs_drained {
            Some(post) => {
                let (ok, ()) = tokio::join!(post(), extra_after_jobs_drained);
                ok
            }
            None => {
                extra_after_jobs_drained.await;
                true
            }
        };
        if !post_ok {
            self.failed.store(true, Ordering::Release);
        }
        if self.failed.load(Ordering::Acquire) {
            // The pool and live files are untouched. Workers cannot be resumed,
            // but a clean process restart can still rebuild all of them.
            self.state().phase = AdmissionPhase::RestartRequired;
            return Err(AppError::ServiceUnavailable(
                "Maintenance worker failed before restore, restarting server".into(),
            ));
        }
        self.state().phase = AdmissionPhase::ExclusiveRestore;
        Ok(())
    }

    pub(crate) fn complete(&self, restart: bool) {
        self.state().phase = if restart {
            AdmissionPhase::RestartRequired
        } else {
            AdmissionPhase::RecoveryRequired
        };
    }

    pub(crate) fn restart_required(&self) -> bool {
        self.state().phase == AdmissionPhase::RestartRequired
    }

    pub(crate) fn restart_safe(&self) -> bool {
        matches!(
            self.state().phase,
            AdmissionPhase::Open | AdmissionPhase::ShuttingDown | AdmissionPhase::RestartRequired
        )
    }
}

/// Separate from maintenance leases: restore must never drain itself.
pub(crate) struct BackupOwners {
    pub(crate) operations: watch::Sender<()>,
    pub(crate) restore: watch::Sender<()>,
    pub(crate) dirty: AtomicBool,
}

impl Default for BackupOwners {
    fn default() -> Self {
        Self {
            operations: watch::channel(()).0,
            restore: watch::channel(()).0,
            dirty: AtomicBool::new(false),
        }
    }
}

impl JobRuntime {
    pub fn try_acquire_maintenance_lease(&self) -> Option<MaintenanceLease> {
        self.maintenance.admit().ok()
    }

    pub fn try_track_job(&self) -> Option<TrackedJobGuard> {
        let admission = &self.maintenance;
        let state = admission.state();
        if state.phase != AdmissionPhase::Open {
            return None;
        }
        Some(TrackedJobGuard {
            _job: admission.ordinary_jobs.track(),
            _lease: MaintenanceLease {
                _active: admission.leases.subscribe(),
            },
        })
    }

    pub fn try_begin_critical_exchange(&self) -> Option<CriticalExchangeGuard> {
        let admission = &self.maintenance;
        let state = admission.state();
        if state.phase != AdmissionPhase::Open || state.critical_closed {
            return None;
        }
        Some(CriticalExchangeGuard {
            _exchange: admission.critical.track(),
        })
    }

    pub fn close_critical_exchanges(&self) {
        self.maintenance.state().critical_closed = true;
    }

    pub async fn drain_critical_exchanges(&self) {
        self.maintenance.drain_critical_exchanges().await;
    }

    pub(crate) fn spawn_owned<T: Send + 'static>(
        &self,
        work: impl Future<Output = T> + Send + 'static,
    ) -> crate::AppResult<tokio::task::JoinHandle<T>> {
        let lease = self.maintenance.admit()?;
        self.spawn_tracked(self.track_active_job(), async move {
            let _lease = lease;
            work.await
        })
    }

    pub(crate) fn spawn_restore_coordinator(
        &self,
        work: impl Future<Output = ()> + Send + 'static,
    ) -> crate::AppResult<tokio::task::JoinHandle<()>> {
        let admission = self.maintenance.admit()?;
        self.spawn_tracked(self.restore_coordinators.track(), async move {
            drop(admission);
            work.await
        })
    }

    fn spawn_tracked<T: Send + 'static>(
        &self,
        guard: ActiveJobGuard,
        work: impl Future<Output = T> + Send + 'static,
    ) -> crate::AppResult<tokio::task::JoinHandle<T>> {
        if *self.subscribe_job_shutdown().borrow() {
            return Err(AppError::ServiceUnavailable(
                "Server is shutting down".into(),
            ));
        }
        Ok(spawn_job(async move {
            let _guard = guard;
            work.await
        }))
    }
    /// Keep the owner through commit and publication when the client disconnects.
    pub async fn run_owned<T: Send + 'static, E: From<AppError> + Send + 'static>(
        &self,
        work: impl Future<Output = Result<T, E>> + Send + 'static,
    ) -> Result<T, E> {
        self.spawn_owned(work)?
            .await
            .map_err(|error| AppError::InternalError(format!("Mutation worker failed: {error}")))?
    }

    pub fn register_job_cancellation(
        &self,
        key: impl Into<String>,
    ) -> (watch::Receiver<Option<CancelReason>>, JobCancelGuard) {
        self.job_cancellations.register(key)
    }

    pub fn register_job_cancellation_with_reason(
        &self,
        key: impl Into<String>,
        initial: Option<CancelReason>,
    ) -> (watch::Receiver<Option<CancelReason>>, JobCancelGuard) {
        self.job_cancellations.register_with_reason(key, initial)
    }

    pub fn cancel_job(&self, key: &str, reason: CancelReason) -> bool {
        self.job_cancellations.cancel(key, reason)
    }

    pub fn cancel_all_jobs(&self, reason: CancelReason) -> usize {
        if reason == CancelReason::ServerShutdown {
            self.maintenance.stop_workers();
        }
        self.job_cancellations.cancel_all(reason)
    }

    pub fn subscribe_job_shutdown(&self) -> watch::Receiver<bool> {
        self.job_cancellations.subscribe_shutdown()
    }

    pub fn track_active_job(&self) -> ActiveJobGuard {
        self.maintenance.ordinary_jobs.track()
    }

    pub async fn wait_for_active_jobs(&self, timeout: Duration) -> bool {
        let started = tokio::time::Instant::now();
        self.restore_coordinators.wait_for_drain(timeout).await
            && self
                .maintenance
                .ordinary_jobs
                .wait_for_drain(timeout.saturating_sub(started.elapsed()))
                .await
    }

    /// Subscribe to the supervisor's registration without replacing it. A worker
    /// running independently owns its registration instead. Check the database
    /// once after registering to cover cancellation before task startup.
    pub fn register_task_cancellation(
        &self,
        key: impl Into<String>,
    ) -> (watch::Receiver<bool>, TaskCancellationGuard) {
        let key = key.into();
        let key = format!("task:{key}");
        let (reason, registration) = match self.job_cancellations.subscribe(&key) {
            Some(rx) => (rx, None),
            None => {
                let (rx, guard) = self.register_job_cancellation(key);
                (rx, Some(guard))
            }
        };
        let (tx, rx) = watch::channel(reason.borrow().is_some());
        let mut updates = reason.clone();
        let forwarder = tokio::spawn(async move {
            if updates.wait_for(Option::is_some).await.is_ok() {
                tx.send_replace(true);
            }
        });
        (
            rx,
            TaskCancellationGuard {
                _registration: registration,
                reason,
                forwarder,
            },
        )
    }

    pub fn cancel_running_task(&self, key: &str) -> bool {
        self.cancel_job(&format!("task:{key}"), CancelReason::UserRequested)
    }
}

fn canonical_delete_suppression_key(path: &std::path::Path) -> String {
    let raw = path.to_string_lossy().replace('\\', "/");
    let mut out = String::with_capacity(raw.len());
    let mut prev_slash = false;
    for ch in raw.chars() {
        if ch == '/' {
            if prev_slash {
                continue;
            }
            prev_slash = true;
        } else {
            prev_slash = false;
        }
        out.push(ch);
    }
    while out.len() > 1 && out.ends_with('/') {
        out.pop();
    }
    out
}

pub(super) fn record_recently_deleted_path_at(
    map: &DashMap<(i64, String), Instant>,
    library_id: i64,
    path: &std::path::Path,
    now: Instant,
    ttl: Duration,
) {
    let key = canonical_delete_suppression_key(path);
    if key.is_empty() {
        return;
    }
    if map.len() >= RECENTLY_DELETED_PATH_LIMIT {
        map.retain(|_, recorded_at| now.saturating_duration_since(*recorded_at) <= ttl);
        if map.len() >= RECENTLY_DELETED_PATH_LIMIT {
            map.clear();
        }
    }
    map.insert((library_id, key), now);
}

pub(super) fn check_recently_deleted_path_at(
    map: &DashMap<(i64, String), Instant>,
    library_id: i64,
    path: &std::path::Path,
    now: Instant,
    ttl: Duration,
) -> bool {
    let key = canonical_delete_suppression_key(path);
    if key.is_empty() {
        return false;
    }
    let full_key = (library_id, key);
    let Some(entry) = map.get(&full_key) else {
        return false;
    };
    let recorded_at = *entry.value();
    drop(entry);
    if now.saturating_duration_since(recorded_at) <= ttl {
        true
    } else {
        map.remove_if(&full_key, |_, ts| *ts == recorded_at);
        false
    }
}
