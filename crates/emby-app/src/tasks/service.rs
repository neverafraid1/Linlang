//! Reserve queue capacity before claiming a persistent run.

#[cfg(test)]
use std::collections::VecDeque;
#[cfg(test)]
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering, fence};
use std::sync::{Arc, Weak};
use std::time::Duration;

use chrono::{DateTime, Utc};
use dashmap::DashMap;
use emby_core::error::{AppError, AppResult};
use emby_core::jobs::{ActiveJobGuard, ActiveJobTracker, CancelReason, JobCancelGuard};
use emby_core::state::AppState;
use emby_db::repo::tasks::{self, ClaimedTaskRun, StartTaskRunResult};
use futures_util::FutureExt;
use serde_json::Value;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{Notify, mpsc, oneshot, watch};

pub const DEFAULT_TASK_QUEUE_CAPACITY: usize = 11;

pub(super) const SERVER_SHUTDOWN_SETTLEMENT: &str =
    "SERVER_SHUTDOWN: Server shut down before this task completed.";
const WORKER_UNAVAILABLE_SETTLEMENT: &str = "Scheduled task worker is unavailable";
const SETTLEMENT_RETRY_INITIAL_DELAY: Duration = Duration::from_millis(50);
const SETTLEMENT_RETRY_MAX_DELAY: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskCommand {
    pub task_key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartTaskResult {
    Started,
    NotFound,
    NotIdle,
}

#[derive(Clone)]
pub struct TaskService {
    inner: Arc<TaskServiceInner>,
}

struct TaskServiceInner {
    state: AppState,
    tx: mpsc::Sender<TaskCommand>,
    notify: Notify,
    claimed: DashMap<String, ClaimedTask>,
    pending_settlement: DashMap<PendingRunKey, PendingSettlement>,
    pending_settlement_tracker: ActiveJobTracker,
    settlement_retry_running: AtomicBool,
    settlement_notify: Arc<Notify>,
    claiming: ActiveJobTracker,
    stopping_flag: AtomicBool,
    stopping: watch::Sender<bool>,
}

#[cfg(test)]
type TestGate = (oneshot::Sender<()>, oneshot::Receiver<()>);

#[cfg(test)]
static BEFORE_START_GATES: LazyLock<DashMap<usize, TestGate>> = LazyLock::new(DashMap::new);

#[cfg(test)]
static AFTER_PERSIST_GATES: LazyLock<DashMap<usize, TestGate>> = LazyLock::new(DashMap::new);

#[cfg(test)]
static LOST_ACK_GATES: LazyLock<DashMap<usize, TestGate>> = LazyLock::new(DashMap::new);

#[cfg(test)]
static RETRY_WORKER_GATES: LazyLock<DashMap<usize, TestGate>> = LazyLock::new(DashMap::new);

#[cfg(test)]
static FAIL_NEXT_SETTLEMENTS: LazyLock<DashMap<usize, VecDeque<String>>> =
    LazyLock::new(DashMap::new);

impl Drop for TaskServiceInner {
    fn drop(&mut self) {
        self.settlement_notify.notify_waiters();
        #[cfg(test)]
        {
            let id = self as *const Self as usize;
            BEFORE_START_GATES.remove(&id);
            AFTER_PERSIST_GATES.remove(&id);
            LOST_ACK_GATES.remove(&id);
            FAIL_NEXT_SETTLEMENTS.remove(&id);
            RETRY_WORKER_GATES.remove(&id);
        }
    }
}

pub(crate) struct ClaimedTask {
    pub(crate) started_at: DateTime<Utc>,
    pub(crate) cancel_rx: watch::Receiver<Option<CancelReason>>,
    _registration: JobCancelGuard,
    _active: ActiveJobGuard,
}

// A cancellation can commit and let the next run start before its acknowledgement arrives.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct PendingRunKey {
    task_key: String,
    started_at: DateTime<Utc>,
}

struct PendingSettlement {
    claim: ClaimedTask,
    error_message: Option<&'static str>,
    _pending_guard: ActiveJobGuard,
}

// Publish the entry before waking the worker, including on a dropped write.
struct PendingSettlementGuard<'a> {
    service: &'a TaskService,
    key: PendingRunKey,
    pending: Option<PendingSettlement>,
}

impl Drop for PendingSettlementGuard<'_> {
    fn drop(&mut self) {
        if let Some(pending) = self.pending.take() {
            self.service
                .inner
                .pending_settlement
                .insert(self.key.clone(), pending);
            self.service.ensure_settlement_retry_worker();
        }
    }
}

type TaskPermit = mpsc::OwnedPermit<TaskCommand>;

fn stopping_error() -> AppError {
    AppError::ServiceUnavailable("Server is shutting down".into())
}

fn worker_unavailable() -> AppError {
    AppError::InternalError(WORKER_UNAVAILABLE_SETTLEMENT.into())
}

pub(super) async fn wait_for_stop(
    shutdown: &mut watch::Receiver<bool>,
    stopping: &mut watch::Receiver<bool>,
) {
    tokio::select! {
        biased;
        _ = shutdown.wait_for(|&stop| stop) => {}
        _ = stopping.wait_for(|&stop| stop) => {}
    }
}

impl TaskService {
    pub fn channel(state: AppState, capacity: usize) -> (Self, mpsc::Receiver<TaskCommand>) {
        assert!(
            capacity > 0,
            "TaskService channel capacity must be greater than zero"
        );
        let (tx, commands) = mpsc::channel(capacity);
        let (stopping, _) = watch::channel(false);
        let inner = Arc::new(TaskServiceInner {
            state,
            tx,
            notify: Notify::new(),
            claimed: DashMap::new(),
            pending_settlement: DashMap::new(),
            pending_settlement_tracker: ActiveJobTracker::new(),
            settlement_retry_running: AtomicBool::new(false),
            settlement_notify: Arc::new(Notify::new()),
            claiming: ActiveJobTracker::new(),
            stopping_flag: AtomicBool::new(false),
            stopping,
        });
        (Self { inner }, commands)
    }

    pub(crate) fn app_state(&self) -> &AppState {
        &self.inner.state
    }

    pub(crate) fn db(&self) -> &emby_db::PgPool {
        &self.inner.state.db
    }

    pub(crate) fn notifier(&self) -> &Notify {
        &self.inner.notify
    }

    pub(crate) fn subscribe_stop(&self) -> watch::Receiver<bool> {
        self.inner.stopping.subscribe()
    }

    pub(crate) fn subscribe_job_shutdown(&self) -> watch::Receiver<bool> {
        self.inner.state.subscribe_job_shutdown()
    }

    pub(crate) fn is_stopping(&self) -> bool {
        self.inner.stopping_flag.load(Ordering::SeqCst)
            || *self.inner.stopping.borrow()
            || *self.inner.state.subscribe_job_shutdown().borrow()
    }

    fn ensure_accepting_claims(&self) -> AppResult<()> {
        if self.is_stopping() {
            Err(stopping_error())
        } else if self.inner.tx.is_closed() {
            Err(worker_unavailable())
        } else {
            Ok(())
        }
    }

    fn closed_channel_error(&self) -> AppError {
        if self.is_stopping() {
            stopping_error()
        } else {
            worker_unavailable()
        }
    }

    pub fn notify(&self) {
        self.inner.notify.notify_one();
    }

    pub fn stop_accepting(&self) {
        self.inner.stopping_flag.store(true, Ordering::SeqCst);
        self.inner.stopping.send_replace(true);
        fence(Ordering::SeqCst);
        self.inner.notify.notify_waiters();
        self.inner.settlement_notify.notify_waiters();
    }

    pub async fn wait_for_claims(&self, timeout: Duration) -> bool {
        fence(Ordering::SeqCst);
        self.inner.claiming.wait_for_drain(timeout).await
    }

    /// Count undelivered runs, including writes in progress outside the retry map.
    pub fn pending_undelivered_count(&self) -> usize {
        self.inner.pending_settlement_tracker.active_count()
    }

    pub async fn wait_for_pending_settlements(&self, timeout: Duration) -> bool {
        self.inner
            .pending_settlement_tracker
            .wait_for_drain(timeout)
            .await
    }

    /// Retry each pending cancellation once. Count only rows updated by this
    /// pass and return the last error if any writes still need a retry.
    pub async fn settle_pending_undelivered(&self) -> AppResult<usize> {
        // Release all map references before removing entries or awaiting the database.
        let mut keys: Vec<_> = self
            .inner
            .pending_settlement
            .iter()
            .map(|entry| entry.key().clone())
            .collect();
        keys.sort_unstable();
        let mut settled = 0;
        let mut last_error = None;
        for key in keys {
            let Some((key, pending)) = self.inner.pending_settlement.remove(&key) else {
                continue;
            };
            let guard = self.guard_settlement(key, pending);
            match self.try_settle_guarded(guard).await {
                Ok(updated) => settled += usize::from(updated),
                Err(error) => last_error = Some(error),
            }
        }
        match last_error {
            Some(error) => Err(error),
            None => Ok(settled),
        }
    }

    fn claim_retry_worker(&self) -> bool {
        self.inner
            .settlement_retry_running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    fn ensure_settlement_retry_worker(&self) {
        if !self.claim_retry_worker() {
            self.inner.settlement_notify.notify_one();
            return;
        }
        tokio::spawn(Self::run_settlement_retry_loop(Arc::downgrade(&self.inner)));
    }

    fn release_retry_worker_if_idle(&self) -> bool {
        if self.pending_undelivered_count() != 0 || !self.inner.pending_settlement.is_empty() {
            return false;
        }
        self.inner
            .settlement_retry_running
            .store(false, Ordering::Release);
        fence(Ordering::SeqCst);
        // A producer that saw the old flag may have notified this worker
        // instead of spawning a replacement. Reclaim the loop in that case.
        self.inner.pending_settlement.is_empty() || !self.claim_retry_worker()
    }

    async fn run_settlement_retry_loop(weak: Weak<TaskServiceInner>) {
        let mut delay = SETTLEMENT_RETRY_INITIAL_DELAY;
        let mut retried_on_stop = false;
        while let Some(inner) = weak.upgrade() {
            let service = Self { inner };
            if service.release_retry_worker_if_idle() {
                return;
            }
            let notify = Arc::clone(&service.inner.settlement_notify);
            {
                // Register before dropping the strong reference so the last
                // owner's drop always wakes a sleeping worker.
                let notified = notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let retry_now = service.is_stopping() && !retried_on_stop;
                drop(service);
                if !retry_now {
                    tokio::select! {
                        _ = notified => {}
                        _ = tokio::time::sleep(delay) => {}
                    }
                }
            }

            #[cfg(test)]
            Self::wait_at_gate(&RETRY_WORKER_GATES, weak.as_ptr() as usize).await;
            let Some(inner) = weak.upgrade() else {
                return;
            };
            let service = Self { inner };
            retried_on_stop = service.is_stopping();
            if service.settle_pending_undelivered().await.is_err() {
                // Reinsertions during this pass also notify the worker. Consume
                // their coalesced permit so an outage cannot cause a busy loop.
                let _ = notify.notified().now_or_never();
                delay = (delay * 2).min(SETTLEMENT_RETRY_MAX_DELAY);
            } else {
                delay = SETTLEMENT_RETRY_INITIAL_DELAY;
            }
        }
    }

    fn new_claimed_task(&self, run: &ClaimedTaskRun) -> ClaimedTask {
        let active = self.inner.state.track_active_job();
        let (cancel_rx, registration) = self
            .inner
            .state
            .register_job_cancellation(format!("task:{}", run.key));
        ClaimedTask {
            started_at: run.started_at,
            cancel_rx,
            _registration: registration,
            _active: active,
        }
    }

    fn register_claimed_task(&self, run: &ClaimedTaskRun) {
        let claim = self.new_claimed_task(run);
        self.inner.claimed.insert(run.key.clone(), claim);
    }

    fn enqueue_claimed(&self, run: &ClaimedTaskRun, permit: TaskPermit) {
        self.register_claimed_task(run);
        permit.send(TaskCommand {
            task_key: run.key.clone(),
        });
    }

    // Removing the entry transfers ownership to the worker or the producer
    // recovering an undelivered command. Only that owner can settle the run.
    pub(crate) fn take_claimed(&self, key: &str) -> Option<ClaimedTask> {
        self.inner.claimed.remove(key).map(|(_, claim)| claim)
    }

    async fn try_finish_cancelled(
        &self,
        key: &PendingRunKey,
        error_message: Option<&str>,
    ) -> AppResult<Option<tasks::TaskCompletion>> {
        #[cfg(test)]
        if let Some(error) = self.take_injected_settlement_error() {
            return Err(error);
        }
        let completion = tasks::finish_cancelled_by_key_for_run(
            self.db(),
            &key.task_key,
            key.started_at,
            error_message,
        )
        .await?;
        #[cfg(test)]
        if completion.is_some()
            && Self::wait_at_gate(&LOST_ACK_GATES, Arc::as_ptr(&self.inner) as usize).await
        {
            return Err(AppError::InternalError(
                "lost cancellation acknowledgement".into(),
            ));
        }
        Ok(completion)
    }

    fn guard_settlement(
        &self,
        key: PendingRunKey,
        pending: PendingSettlement,
    ) -> PendingSettlementGuard<'_> {
        PendingSettlementGuard {
            service: self,
            key,
            pending: Some(pending),
        }
    }

    async fn try_settle_guarded(&self, mut guard: PendingSettlementGuard<'_>) -> AppResult<bool> {
        let Some(entry) = guard.pending.as_ref() else {
            return Ok(false);
        };
        let reason = *entry.claim.cancel_rx.borrow();
        let error_message = match reason {
            Some(CancelReason::ServerShutdown) => Some(SERVER_SHUTDOWN_SETTLEMENT),
            Some(CancelReason::UserRequested) => None,
            None if self.is_stopping() => Some(SERVER_SHUTDOWN_SETTLEMENT),
            None => entry.error_message,
        };
        match self.try_finish_cancelled(&guard.key, error_message).await {
            Ok(completion) => {
                // A stale retry owns no notification, even after a lost acknowledgement.
                let updated = completion.is_some();
                if let Some(completion) = completion {
                    if reason == Some(CancelReason::UserRequested) {
                        super::supervisor::emit_task_completion_webhook(
                            self.app_state(),
                            completion,
                        );
                    }
                    self.notify();
                }
                drop(guard.pending.take());
                Ok(updated)
            }
            Err(error) => {
                tracing::error!(
                    task_key = %guard.key.task_key,
                    started_at = %guard.key.started_at,
                    %error,
                    "Cannot record cancellation of undelivered scheduled task; retaining ownership"
                );
                Err(error)
            }
        }
    }

    async fn settle_or_retain_undelivered(
        &self,
        task_key: String,
        claim: ClaimedTask,
        default_message: Option<&'static str>,
    ) {
        let key = PendingRunKey {
            task_key,
            started_at: claim.started_at,
        };
        let pending = PendingSettlement {
            claim,
            error_message: default_message,
            _pending_guard: self.inner.pending_settlement_tracker.track(),
        };
        let guard = self.guard_settlement(key, pending);
        // Dispatch reports the closed channel even when cancellation needs a retry.
        let _ = self.try_settle_guarded(guard).await;
    }

    async fn settle_unregistered_run(&self, run: ClaimedTaskRun) {
        let claim = self.new_claimed_task(&run);
        let default_message = if self.is_stopping() {
            Some(SERVER_SHUTDOWN_SETTLEMENT)
        } else {
            Some(WORKER_UNAVAILABLE_SETTLEMENT)
        };
        self.settle_or_retain_undelivered(run.key, claim, default_message)
            .await;
    }

    async fn settle_undelivered_claim(&self, key: String, claim: ClaimedTask) {
        self.settle_or_retain_undelivered(key, claim, Some(WORKER_UNAVAILABLE_SETTLEMENT))
            .await;
    }

    pub(super) async fn enqueue_or_settle(
        &self,
        run: ClaimedTaskRun,
        permit: TaskPermit,
    ) -> AppResult<()> {
        if self.inner.tx.is_closed() {
            drop(permit);
            self.settle_unregistered_run(run).await;
            return Err(self.closed_channel_error());
        }

        // An owned permit can send even after the receiver has gone away.
        self.enqueue_claimed(&run, permit);
        if self.inner.tx.is_closed()
            && let Some(claim) = self.take_claimed(&run.key)
        {
            self.settle_undelivered_claim(run.key, claim).await;
            return Err(self.closed_channel_error());
        }
        Ok(())
    }

    async fn enqueue_or_settle_batch(
        &self,
        runs: Vec<ClaimedTaskRun>,
        permits: Vec<TaskPermit>,
    ) -> AppResult<()> {
        if self.inner.tx.is_closed() {
            drop(permits);
            for run in runs {
                self.settle_unregistered_run(run).await;
            }
            return Err(self.closed_channel_error());
        }

        // Hand off the entire committed batch before awaiting any cancellation.
        for (run, permit) in runs.iter().zip(permits) {
            self.enqueue_claimed(run, permit);
        }
        if self.inner.tx.is_closed() {
            let mut settled_any = false;
            for run in runs {
                if let Some(claim) = self.take_claimed(&run.key) {
                    self.settle_undelivered_claim(run.key, claim).await;
                    settled_any = true;
                }
            }
            if settled_any {
                return Err(self.closed_channel_error());
            }
        }
        Ok(())
    }

    pub(crate) fn claimed_keys(&self) -> Vec<String> {
        self.inner
            .claimed
            .iter()
            .map(|entry| entry.key().clone())
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn sender(&self) -> &mpsc::Sender<TaskCommand> {
        &self.inner.tx
    }

    #[cfg(test)]
    pub(crate) fn has_pending_run(&self, task_key: &str, started_at: DateTime<Utc>) -> bool {
        self.inner.pending_settlement.contains_key(&PendingRunKey {
            task_key: task_key.to_owned(),
            started_at,
        })
    }

    #[cfg(test)]
    pub(crate) fn arm_before_start_gate(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        self.arm_gate(&BEFORE_START_GATES)
    }

    #[cfg(test)]
    pub(crate) fn arm_lost_ack_gate(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        self.arm_gate(&LOST_ACK_GATES)
    }

    #[cfg(test)]
    pub(crate) fn arm_after_persist_gate(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        self.arm_gate(&AFTER_PERSIST_GATES)
    }

    #[cfg(test)]
    pub(crate) fn arm_retry_worker_gate(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        self.arm_gate(&RETRY_WORKER_GATES)
    }

    #[cfg(test)]
    fn arm_gate(
        &self,
        gates: &DashMap<usize, TestGate>,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (ready_tx, ready_rx) = oneshot::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        let id = Arc::as_ptr(&self.inner) as usize;
        gates.insert(id, (ready_tx, resume_rx));
        (ready_rx, resume_tx)
    }

    #[cfg(test)]
    async fn wait_after_persist_gate(&self) {
        Self::wait_at_gate(&AFTER_PERSIST_GATES, Arc::as_ptr(&self.inner) as usize).await;
    }

    #[cfg(test)]
    async fn wait_at_gate(gates: &DashMap<usize, TestGate>, id: usize) -> bool {
        let Some((_, (ready_tx, resume_rx))) = gates.remove(&id) else {
            return false;
        };
        let _ = ready_tx.send(());
        let _ = resume_rx.await;
        true
    }

    #[cfg(test)]
    pub(crate) fn fail_next_settlement(&self, message: impl Into<String>) {
        let id = Arc::as_ptr(&self.inner) as usize;
        FAIL_NEXT_SETTLEMENTS
            .entry(id)
            .or_default()
            .push_back(message.into());
    }

    #[cfg(test)]
    fn take_injected_settlement_error(&self) -> Option<AppError> {
        let id = Arc::as_ptr(&self.inner) as usize;
        FAIL_NEXT_SETTLEMENTS
            .get_mut(&id)?
            .pop_front()
            .map(AppError::InternalError)
    }

    pub async fn list(
        &self,
        hidden: Option<bool>,
        enabled: Option<bool>,
    ) -> AppResult<Vec<tasks::ScheduledTaskRow>> {
        tasks::ensure_builtin_tasks(self.db()).await?;
        tasks::list(self.db(), hidden, enabled).await
    }

    pub async fn get(&self, id: &str) -> AppResult<Option<tasks::ScheduledTaskRow>> {
        tasks::ensure_builtin_tasks(self.db()).await?;
        tasks::get_by_id(self.db(), id).await
    }

    pub async fn update_triggers(&self, id: &str, body: Value) -> AppResult<bool> {
        if self.get(id).await?.is_none() {
            return Ok(false);
        }
        tasks::validate_triggers(&body).map_err(AppError::ValidationError)?;
        let updated = tasks::set_triggers(self.db(), id, body).await?;
        if updated {
            self.notify();
        }
        Ok(updated)
    }

    pub async fn request_cancel(&self, id: &str) -> AppResult<tasks::CancelTaskResult> {
        tasks::ensure_builtin_tasks(self.db()).await?;
        let result = tasks::request_cancel(self.db(), id).await?;
        if let tasks::CancelTaskResult::CancelRequested(key) = &result {
            self.inner.state.cancel_running_task(key);
        }
        Ok(result)
    }

    pub async fn dispatch_by_id(&self, id: &str) -> AppResult<StartTaskResult> {
        let mut stopping = self.subscribe_stop();
        let mut jobs = self.subscribe_job_shutdown();
        let permit = tokio::select! {
            biased;
            _ = wait_for_stop(&mut jobs, &mut stopping) => return Err(stopping_error()),
            slot = self.inner.tx.clone().reserve_owned() => slot.map_err(|_| worker_unavailable())?,
        };

        // Publish the claim before rechecking the stop flag so shutdown can drain it.
        let claiming = self.inner.claiming.track();
        fence(Ordering::SeqCst);
        self.ensure_accepting_claims()?;

        // A disconnected caller can drop its reply, but the owner of the permit
        // must finish the database update and synchronous handoff together.
        let service = self.clone();
        let id = id.to_owned();
        let (result_tx, result_rx) = oneshot::channel();
        tokio::spawn(async move {
            let result = service.claim_manual(&id, permit).await;
            drop(claiming);
            let _ = result_tx.send(result);
        });
        result_rx.await.map_err(|_| worker_unavailable())?
    }

    async fn claim_manual(&self, id: &str, permit: TaskPermit) -> AppResult<StartTaskResult> {
        self.ensure_accepting_claims()?;
        tasks::ensure_builtin_tasks(self.db()).await?;
        self.ensure_accepting_claims()?;
        #[cfg(test)]
        Self::wait_at_gate(&BEFORE_START_GATES, Arc::as_ptr(&self.inner) as usize).await;
        match tasks::start_returning_run(self.db(), id).await? {
            StartTaskRunResult::Started(run) => {
                #[cfg(test)]
                self.wait_after_persist_gate().await;
                self.enqueue_or_settle(run, permit).await?;
                Ok(StartTaskResult::Started)
            }
            StartTaskRunResult::NotFound => Ok(StartTaskResult::NotFound),
            StartTaskRunResult::NotIdle => Ok(StartTaskResult::NotIdle),
        }
    }

    fn reserve_batch(&self, first: TaskPermit) -> AppResult<Vec<TaskPermit>> {
        let mut permits = vec![first];
        while permits.len() < DEFAULT_TASK_QUEUE_CAPACITY {
            match self.inner.tx.clone().try_reserve_owned() {
                Ok(permit) => permits.push(permit),
                Err(TrySendError::Full(_)) => break,
                Err(TrySendError::Closed(_)) => return Err(worker_unavailable()),
            }
        }
        Ok(permits)
    }

    pub async fn dispatch_due_tasks(&self, shutdown: &mut watch::Receiver<bool>) -> AppResult<()> {
        if *shutdown.borrow() || self.is_stopping() {
            return Ok(());
        }
        if self.inner.tx.is_closed() {
            return Err(worker_unavailable());
        }
        let mut stopping = self.subscribe_stop();
        let mut jobs = self.subscribe_job_shutdown();
        let first = tokio::select! {
            biased;
            _ = wait_for_stop(shutdown, &mut stopping) => return Ok(()),
            _ = jobs.wait_for(|&stop| stop) => return Ok(()),
            slot = self.inner.tx.clone().reserve_owned() => slot.map_err(|_| worker_unavailable())?,
        };
        let permits = self.reserve_batch(first)?;
        let claiming = self.inner.claiming.track();
        fence(Ordering::SeqCst);
        if *shutdown.borrow() || self.is_stopping() {
            return Ok(());
        }
        if self.inner.tx.is_closed() {
            return Err(worker_unavailable());
        }

        // Dropping the transaction rolls back any rows locked or updated so far.
        let (tx, runs) = tokio::select! {
            biased;
            _ = wait_for_stop(shutdown, &mut stopping) => return Ok(()),
            _ = jobs.wait_for(|&stop| stop) => return Ok(()),
            result = async {
                let tx = emby_db::begin_tx(self.db()).await?;
                let runs = tasks::claim_due_task_runs_tx(&tx, permits.len()).await?;
                Ok::<_, AppError>((tx, runs))
            } => result?,
        };
        if *shutdown.borrow() || self.is_stopping() {
            let _ = tx.rollback().await;
            return Ok(());
        }
        if self.inner.tx.is_closed() {
            let _ = tx.rollback().await;
            return Err(worker_unavailable());
        }
        if runs.is_empty() {
            tx.rollback().await?;
            return Ok(());
        }

        // Once commit starts, even a cancelled scheduler must leave a producer
        // responsible for all committed runs and their reserved slots.
        let service = self.clone();
        let (done_tx, done_rx) = oneshot::channel();
        tokio::spawn(async move {
            let result: AppResult<()> = async {
                tx.commit().await?;
                #[cfg(test)]
                service.wait_after_persist_gate().await;
                service.enqueue_or_settle_batch(runs, permits).await
            }
            .await;
            drop(claiming);
            let _ = done_tx.send(result);
        });
        done_rx.await.map_err(|_| worker_unavailable())?
    }
}
