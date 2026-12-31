//! Reserve queue capacity before claiming a persistent run.

#[cfg(test)]
use std::collections::VecDeque;
#[cfg(test)]
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering, fence};
use std::sync::{Arc, Weak};
use std::time::Duration;

use super::TaskContext;
use crate::error::{AppError, AppResult};
#[cfg(test)]
use chrono::DateTime;
use chrono::Utc;
use dashmap::DashMap;
use emby_core::jobs::{
    ActiveJobGuard, ActiveJobTracker, CancelReason, JobCancelGuard, JobCancelHandle,
};
use emby_db::repo::tasks::{
    self, CancelTaskRunResult, ClaimedTaskRun, StartTaskRunResult, TaskFinish,
};
use futures_util::FutureExt;
use serde_json::Value;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{Notify, mpsc, oneshot, watch};

pub const DEFAULT_TASK_QUEUE_CAPACITY: usize = 11;

pub(super) const SERVER_SHUTDOWN_SETTLEMENT: &str =
    "SERVER_SHUTDOWN: Server shut down before this task completed.";
pub(super) const CLAIM_COMMIT_ACK_LOST_SETTLEMENT: &str =
    "Scheduled task claim commit acknowledgement was lost";
const WORKER_UNAVAILABLE_SETTLEMENT: &str = "Scheduled task worker is unavailable";
const SETTLEMENT_RETRY_INITIAL_DELAY: Duration = Duration::from_millis(50);
const SETTLEMENT_RETRY_MAX_DELAY: Duration = Duration::from_secs(5);

pub(super) fn is_enabled_filter_includes_builtin_tasks(is_enabled: Option<bool>) -> bool {
    is_enabled != Some(false)
}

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
    state: TaskContext,
    tx: mpsc::Sender<TaskCommand>,
    schedule_changed: Notify,
    task_settled: Notify,
    scheduler_failed: AtomicBool,
    claimed: DashMap<String, ClaimedTask>,
    run_cancellations: DashMap<ClaimedTaskRun, RunCancellationState>,
    pending_settlement: DashMap<ClaimedTaskRun, PendingSettlement>,
    pending_settlement_tracker: ActiveJobTracker,
    permanent_settlement_failures: AtomicUsize,
    settlement_retry_running: AtomicBool,
    settlement_notify: Arc<Notify>,
    claiming: ActiveJobTracker,
    cancelling: ActiveJobTracker,
    db_cancels_in_flight: AtomicUsize,
    cancel_db_closed: AtomicBool,
    pre_shutdown_cancel_unresolved: AtomicBool,
    stopping_flag: AtomicBool,
    stopping: watch::Sender<bool>,
}

pub(super) struct ShutdownSnapshot {
    pub(super) stopping: bool,
    pub(super) preserve_user_stop: bool,
}

#[cfg(test)]
type TestGate = (oneshot::Sender<()>, oneshot::Receiver<()>);

#[cfg(test)]
static BEFORE_START_GATES: LazyLock<DashMap<usize, TestGate>> = LazyLock::new(DashMap::new);

#[cfg(test)]
static AFTER_PERSIST_GATES: LazyLock<DashMap<usize, TestGate>> = LazyLock::new(DashMap::new);

#[cfg(test)]
static AFTER_ROLLBACK_GATES: LazyLock<DashMap<usize, TestGate>> = LazyLock::new(DashMap::new);

#[cfg(test)]
static BEFORE_CANCEL_DB_GATES: LazyLock<DashMap<usize, TestGate>> = LazyLock::new(DashMap::new);

#[cfg(test)]
static AFTER_CANCEL_PERSIST_GATES: LazyLock<DashMap<usize, TestGate>> = LazyLock::new(DashMap::new);

#[cfg(test)]
static LOST_ACK_GATES: LazyLock<DashMap<usize, TestGate>> = LazyLock::new(DashMap::new);

#[cfg(test)]
static RETRY_WORKER_GATES: LazyLock<DashMap<usize, TestGate>> = LazyLock::new(DashMap::new);

#[cfg(test)]
#[derive(Default)]
struct SettlementFaults {
    attempts: usize,
    errors: VecDeque<AppError>,
}

#[cfg(test)]
static SETTLEMENT_FAULTS: LazyLock<DashMap<usize, SettlementFaults>> = LazyLock::new(DashMap::new);

#[cfg(test)]
fn settlement_connection_reset(message: String) -> AppError {
    let error = std::io::Error::new(std::io::ErrorKind::ConnectionReset, message);
    emby_db::DbError::test_transport(error).into()
}

#[cfg(test)]
enum ClaimCommitFault {
    LostAck,
    Rollback,
}

#[cfg(test)]
static CLAIM_COMMIT_FAULTS: LazyLock<DashMap<usize, VecDeque<ClaimCommitFault>>> =
    LazyLock::new(DashMap::new);

impl Drop for TaskServiceInner {
    fn drop(&mut self) {
        self.settlement_notify.notify_waiters();
        #[cfg(test)]
        {
            let id = self as *const Self as usize;
            BEFORE_START_GATES.remove(&id);
            AFTER_PERSIST_GATES.remove(&id);
            AFTER_ROLLBACK_GATES.remove(&id);
            BEFORE_CANCEL_DB_GATES.remove(&id);
            AFTER_CANCEL_PERSIST_GATES.remove(&id);
            LOST_ACK_GATES.remove(&id);
            SETTLEMENT_FAULTS.remove(&id);
            RETRY_WORKER_GATES.remove(&id);
            CLAIM_COMMIT_FAULTS.remove(&id);
        }
    }
}

pub(crate) struct ClaimedTask {
    pub(crate) cancel_rx: watch::Receiver<Option<CancelReason>>,
    pub(super) registration: JobCancelGuard,
    pub(super) run_cancel: RunCancellationGuard,
    _active: ActiveJobGuard,
}

impl ClaimedTask {
    pub(super) fn run(&self) -> &ClaimedTaskRun {
        &self.run_cancel.run
    }
}

enum RunCancellationState {
    AwaitingRegistration,
    UserCancelledBeforeRegistration,
    Registered(JobCancelHandle),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelDelivery {
    UserWon,
    ShutdownWon,
    Retired,
}

struct DbCancelGuard<'a> {
    count: &'a AtomicUsize,
}

impl<'a> DbCancelGuard<'a> {
    fn enter(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self { count }
    }
}

impl Drop for DbCancelGuard<'_> {
    fn drop(&mut self) {
        self.count.fetch_sub(1, Ordering::SeqCst);
    }
}

// Track only live identities. Install the slot before commit can make a run
// visible and keep it through registration, execution and deferred settlement.
// A late acknowledgement can never create a slot or retire a different run.
#[must_use = "keep the run tracked until terminal settlement"]
pub(super) struct RunCancellationGuard {
    service: Weak<TaskServiceInner>,
    run: ClaimedTaskRun,
    pub(super) runtime_budget: Option<Duration>,
}

impl Drop for RunCancellationGuard {
    fn drop(&mut self) {
        if let Some(service) = self.service.upgrade() {
            service.run_cancellations.remove(&self.run);
        }
    }
}

struct PendingSettlement {
    claim: ClaimedTask,
    kind: SettlementKind,
    _pending_guard: ActiveJobGuard,
}

#[derive(Clone, Copy)]
pub(super) enum Undelivered {
    UnconfirmedClaim,
    WorkerUnavailable,
}

pub(super) enum SettlementKind {
    Undelivered(Undelivered),
    Supervised {
        outcome: Result<(), String>,
        reason: Option<CancelReason>,
        preserve_user_stop: bool,
    },
}

fn cancelled_write(reason: CancelReason, preserve_user_stop: bool) -> TaskFinish<'static> {
    match reason {
        CancelReason::UserRequested => TaskFinish::CancelPreservingUserStop(None),
        CancelReason::ServerShutdown if preserve_user_stop => {
            TaskFinish::CancelPreservingUserStop(Some(SERVER_SHUTDOWN_SETTLEMENT))
        }
        CancelReason::ServerShutdown => {
            TaskFinish::CancelOverridingUserStop(Some(SERVER_SHUTDOWN_SETTLEMENT))
        }
    }
}

pub(super) fn supervised_write(
    outcome: &Result<(), String>,
    reason: Option<CancelReason>,
    preserve_user_stop: bool,
) -> TaskFinish<'_> {
    match reason {
        Some(reason) => cancelled_write(reason, preserve_user_stop),
        None => TaskFinish::WorkerExit(outcome.as_ref().err().map(String::as_str)),
    }
}

pub(super) fn should_emit_webhook(
    write: TaskFinish<'_>,
    completion: &tasks::TaskCompletion,
) -> bool {
    match write {
        TaskFinish::WorkerExit(_) | TaskFinish::CancelPreservingUserStop(None) => true,
        // The locked row decides whether a user stop beat the fallback error.
        TaskFinish::CancelPreservingUserStop(Some(_)) => completion.error_message.is_none(),
        TaskFinish::CancelOverridingUserStop(_) => false,
    }
}

// Publish the entry before waking the worker, including on a dropped write.
struct PendingSettlementGuard<'a> {
    service: &'a TaskService,
    run: ClaimedTaskRun,
    pending: Option<PendingSettlement>,
}

impl Drop for PendingSettlementGuard<'_> {
    fn drop(&mut self) {
        if let Some(pending) = self.pending.take() {
            self.service.defer_settlement(pending);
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

pub(super) fn deadline_after(delay: Duration) -> impl Future<Output = ()> {
    tokio::time::sleep_until(tokio::time::Instant::now() + delay)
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
    pub fn channel(state: TaskContext, capacity: usize) -> (Self, mpsc::Receiver<TaskCommand>) {
        assert!(
            capacity > 0,
            "TaskService channel capacity must be greater than zero"
        );
        let (tx, commands) = mpsc::channel(capacity);
        let (stopping, _) = watch::channel(false);
        let inner = Arc::new(TaskServiceInner {
            state,
            tx,
            schedule_changed: Notify::new(),
            task_settled: Notify::new(),
            scheduler_failed: AtomicBool::new(false),
            claimed: DashMap::new(),
            run_cancellations: DashMap::new(),
            pending_settlement: DashMap::new(),
            pending_settlement_tracker: ActiveJobTracker::new(),
            permanent_settlement_failures: AtomicUsize::new(0),
            settlement_retry_running: AtomicBool::new(false),
            settlement_notify: Arc::new(Notify::new()),
            claiming: ActiveJobTracker::new(),
            cancelling: ActiveJobTracker::new(),
            db_cancels_in_flight: AtomicUsize::new(0),
            cancel_db_closed: AtomicBool::new(false),
            pre_shutdown_cancel_unresolved: AtomicBool::new(false),
            stopping_flag: AtomicBool::new(false),
            stopping,
        });
        (Self { inner }, commands)
    }

    pub(super) fn context(&self) -> &TaskContext {
        &self.inner.state
    }

    pub(crate) fn db(&self) -> &emby_db::PgPool {
        &self.inner.state.db
    }

    pub(super) fn schedule_changes(&self) -> &Notify {
        &self.inner.schedule_changed
    }

    pub(super) fn settlements(&self) -> &Notify {
        &self.inner.task_settled
    }

    pub(super) fn notify_settled(&self, kind: &SettlementKind, updated: bool) {
        // An unconfirmed claim with no matching running row never changed
        // the schedule. A supervised completion may instead have lost its ACK.
        if updated
            || !matches!(
                kind,
                SettlementKind::Undelivered(Undelivered::UnconfirmedClaim)
            )
        {
            self.inner.task_settled.notify_one();
        }
    }

    pub(crate) fn subscribe_stop(&self) -> watch::Receiver<bool> {
        self.inner.stopping.subscribe()
    }

    pub(crate) fn subscribe_job_shutdown(&self) -> watch::Receiver<bool> {
        self.inner.state.jobs.subscribe_job_shutdown()
    }

    /// Whether shutdown has closed admission for new claims and cancellation requests.
    pub fn is_stopping(&self) -> bool {
        self.inner.stopping_flag.load(Ordering::SeqCst)
            || *self.inner.stopping.borrow()
            || *self.inner.state.jobs.subscribe_job_shutdown().borrow()
    }

    pub(super) fn shutdown_snapshot(&self) -> ShutdownSnapshot {
        // Read the broadcast first. A timeout is published before that signal.
        let shutdown_broadcast = *self.inner.state.jobs.subscribe_job_shutdown().borrow();
        let unresolved = self
            .inner
            .pre_shutdown_cancel_unresolved
            .load(Ordering::SeqCst);
        let stopping = self.is_stopping();
        ShutdownSnapshot {
            stopping,
            preserve_user_stop: !shutdown_broadcast || unresolved,
        }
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

    pub fn scheduler_failed(&self) -> bool {
        self.inner.scheduler_failed.load(Ordering::Acquire)
    }

    pub(super) fn scheduler_health(&self) -> &AtomicBool {
        &self.inner.scheduler_failed
    }

    pub fn notify(&self) {
        self.inner.schedule_changed.notify_one();
    }

    pub fn stop_accepting(&self) {
        self.inner.stopping_flag.store(true, Ordering::SeqCst);
        self.inner.stopping.send_replace(true);
        fence(Ordering::SeqCst);
        self.inner.schedule_changed.notify_waiters();
        self.inner.settlement_notify.notify_waiters();
    }

    /// Give accepted stops a bounded chance to deliver their reason before the broadcast.
    pub async fn begin_shutdown(&self, cancel_drain_timeout: Duration) -> usize {
        self.stop_accepting();
        let drained = self.wait_for_cancels(cancel_drain_timeout).await;
        if !drained {
            // Close the pre-broadcast DB window before checking who already entered it.
            self.inner.cancel_db_closed.store(true, Ordering::SeqCst);
            if self.inner.db_cancels_in_flight.load(Ordering::SeqCst) > 0 {
                // A later successful drain cannot rule out a stop committed before this broadcast.
                self.inner
                    .pre_shutdown_cancel_unresolved
                    .store(true, Ordering::SeqCst);
            }
        }
        self.inner
            .state
            .jobs
            .cancel_all_jobs(CancelReason::ServerShutdown)
    }

    pub async fn wait_for_claims(&self, timeout: Duration) -> bool {
        fence(Ordering::SeqCst);
        self.inner.claiming.wait_for_drain(timeout).await
    }

    pub async fn wait_for_cancels(&self, timeout: Duration) -> bool {
        fence(Ordering::SeqCst);
        self.inner.cancelling.wait_for_drain(timeout).await
    }

    /// Count pending terminal writes, including those in progress outside the retry map.
    pub fn pending_undelivered_count(&self) -> usize {
        self.inner.pending_settlement_tracker.active_count()
    }

    pub fn permanent_settlement_failure_count(&self) -> usize {
        self.inner
            .permanent_settlement_failures
            .load(Ordering::Relaxed)
    }

    pub(super) fn record_permanent_settlement_failure(&self) {
        self.inner
            .permanent_settlement_failures
            .fetch_add(1, Ordering::Relaxed);
    }

    pub async fn wait_for_pending_settlements(&self, timeout: Duration) -> bool {
        self.inner
            .pending_settlement_tracker
            .wait_for_drain(timeout)
            .await
    }

    /// Retry each pending terminal write once. Count only rows updated by this
    /// pass and return the last error, including permanent failures.
    pub async fn settle_pending_undelivered(&self) -> AppResult<usize> {
        // Release all map references before removing entries or awaiting the database.
        let mut keys: Vec<_> = self
            .inner
            .pending_settlement
            .iter()
            .map(|entry| entry.key().clone())
            .collect();
        keys.sort_unstable();
        let guards = keys
            .into_iter()
            .filter_map(|run| self.inner.pending_settlement.remove(&run))
            .map(|(run, pending)| self.guard_settlement(run, pending))
            .collect();
        let (settled, last_error) = self.settle_guarded_batch(guards).await;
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
                // owner's drop always wakes a waiting worker.
                let notified = notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let retry_now = service.is_stopping() && !retried_on_stop;
                drop(service);
                if !retry_now {
                    tokio::select! {
                        _ = notified => {}
                        _ = deadline_after(delay) => {}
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

    pub(super) fn track_run(&self, run: ClaimedTaskRun) -> RunCancellationGuard {
        self.inner
            .run_cancellations
            .insert(run.clone(), RunCancellationState::AwaitingRegistration);
        RunCancellationGuard {
            service: Arc::downgrade(&self.inner),
            run,
            runtime_budget: None,
        }
    }

    fn new_claimed_task(&self, run_cancel: RunCancellationGuard) -> ClaimedTask {
        let key = format!("task:{}", run_cancel.run.key);
        self.register_run(run_cancel, key)
    }

    fn new_settlement_only_task(&self, run_cancel: RunCancellationGuard) -> ClaimedTask {
        // A rollback can release the row long before its acknowledgement arrives.
        // Keep shutdown delivery without replacing a newer worker's registration.
        let run = &run_cancel.run;
        let key = format!(
            "task-settlement:{}:{}",
            run.key,
            run.started_at.timestamp_micros()
        );
        self.register_run(run_cancel, key)
    }

    fn register_run(&self, run_cancel: RunCancellationGuard, key: String) -> ClaimedTask {
        let active = self.inner.state.jobs.track_active_job();
        // Serialize the handoff with delivery of a stop for this exact run.
        let run = &run_cancel.run;
        let mut slot = self
            .inner
            .run_cancellations
            .entry(run.clone())
            .or_insert(RunCancellationState::AwaitingRegistration);
        let initial = matches!(*slot, RunCancellationState::UserCancelledBeforeRegistration)
            .then_some(CancelReason::UserRequested);
        let (cancel_rx, registration) = self
            .inner
            .state
            .jobs
            .register_job_cancellation_with_reason(key, initial);
        *slot = RunCancellationState::Registered(registration.handle());
        ClaimedTask {
            cancel_rx,
            registration,
            run_cancel,
            _active: active,
        }
    }

    fn record_user_cancel(&self, run: &ClaimedTaskRun) -> CancelDelivery {
        let Some(mut slot) = self.inner.run_cancellations.get_mut(run) else {
            return CancelDelivery::Retired;
        };
        match &*slot {
            RunCancellationState::Registered(handle) => {
                handle.cancel(CancelReason::UserRequested);
                if handle.reason() == Some(CancelReason::UserRequested) {
                    CancelDelivery::UserWon
                } else {
                    CancelDelivery::ShutdownWon
                }
            }
            RunCancellationState::UserCancelledBeforeRegistration => CancelDelivery::UserWon,
            RunCancellationState::AwaitingRegistration => {
                // While accepted stops drain, only the actual broadcast wins this race.
                if *self.inner.state.jobs.subscribe_job_shutdown().borrow() {
                    return CancelDelivery::ShutdownWon;
                }
                *slot = RunCancellationState::UserCancelledBeforeRegistration;
                CancelDelivery::UserWon
            }
        }
    }

    fn enqueue_claimed(&self, guard: RunCancellationGuard, permit: TaskPermit) {
        let key = guard.run.key.clone();
        let claim = self.new_claimed_task(guard);
        self.inner.claimed.insert(key.clone(), claim);
        permit.send(TaskCommand { task_key: key });
    }

    // Removing the entry transfers ownership to the worker or the producer
    // recovering an undelivered command. Only that owner can settle the run.
    pub(crate) fn take_claimed(&self, key: &str) -> Option<ClaimedTask> {
        self.inner.claimed.remove(key).map(|(_, claim)| claim)
    }

    // Initial attempts and deferred retries must use identical run checks and acknowledgements.
    pub(super) async fn try_persist_terminal_write(
        &self,
        run: &ClaimedTaskRun,
        write: TaskFinish<'_>,
        lock_mode: tasks::RowLockMode,
    ) -> AppResult<Option<tasks::TaskCompletion>> {
        #[cfg(test)]
        if let Some(error) = self.take_injected_settlement_error() {
            return Err(error);
        }
        let completion = tasks::finish_run(
            self.db(),
            run,
            write,
            lock_mode,
            super::triggers::next_occurrence,
        )
        .await?;
        #[cfg(test)]
        if completion.is_some()
            && Self::wait_at_gate(&LOST_ACK_GATES, Arc::as_ptr(&self.inner) as usize).await
        {
            return Err(settlement_connection_reset(
                "lost terminal write acknowledgement".into(),
            ));
        }
        Ok(completion)
    }

    fn defer_settlement(&self, pending: PendingSettlement) {
        let run = pending.claim.run().clone();
        self.inner.pending_settlement.insert(run, pending);
        self.ensure_settlement_retry_worker();
    }

    pub(super) fn retain_failed_supervised_settlement(
        &self,
        claim: ClaimedTask,
        outcome: Result<(), String>,
        reason: Option<CancelReason>,
        preserve_user_stop: bool,
    ) {
        let pending = PendingSettlement {
            claim,
            kind: SettlementKind::Supervised {
                outcome,
                reason,
                preserve_user_stop,
            },
            _pending_guard: self.inner.pending_settlement_tracker.track(),
        };
        self.defer_settlement(pending);
    }

    fn guard_settlement(
        &self,
        run: ClaimedTaskRun,
        pending: PendingSettlement,
    ) -> PendingSettlementGuard<'_> {
        PendingSettlementGuard {
            service: self,
            run,
            pending: Some(pending),
        }
    }

    async fn try_settle_guarded(&self, mut guard: PendingSettlementGuard<'_>) -> AppResult<bool> {
        let Some(entry) = guard.pending.as_ref() else {
            return Ok(false);
        };
        // Use the same cancellation snapshot for the write and its webhook decision.
        let write = match &entry.kind {
            SettlementKind::Undelivered(reason) => {
                let default_error = match reason {
                    Undelivered::UnconfirmedClaim => CLAIM_COMMIT_ACK_LOST_SETTLEMENT,
                    Undelivered::WorkerUnavailable => WORKER_UNAVAILABLE_SETTLEMENT,
                };
                // A clean broadcast guarantees that accepted stops have been
                // delivered. Read the reason after observing that guarantee.
                let snapshot = self.shutdown_snapshot();
                let cancel_reason = *entry.claim.cancel_rx.borrow();
                let effective_reason = cancel_reason
                    .or_else(|| snapshot.stopping.then_some(CancelReason::ServerShutdown));
                match effective_reason {
                    Some(reason) => cancelled_write(reason, snapshot.preserve_user_stop),
                    None => TaskFinish::CancelPreservingUserStop(Some(default_error)),
                }
            }
            SettlementKind::Supervised {
                outcome,
                reason,
                preserve_user_stop,
            } => supervised_write(outcome, *reason, *preserve_user_stop),
        };
        let completion = match self
            .try_persist_terminal_write(&guard.run, write, tasks::RowLockMode::Nowait)
            .await
        {
            Ok(completion) => completion,
            Err(error) => {
                self.handle_settlement_error(&mut guard, &error);
                return Err(error);
            }
        };
        let updated = completion.is_some();
        if let Some(completion) = completion
            && should_emit_webhook(write, &completion)
        {
            super::supervisor::emit_task_completion_webhook(self.context(), completion);
        }
        self.notify_settled(&entry.kind, updated);
        drop(guard.pending.take());
        Ok(updated)
    }

    fn handle_settlement_error(&self, guard: &mut PendingSettlementGuard<'_>, error: &AppError) {
        let task_key = &guard.run.key;
        let started_at = guard.run.started_at;
        if !error.is_retryable_db_error() {
            tracing::error!(
                %task_key,
                %started_at,
                sqlstate = error.sqlstate_code().as_deref(),
                %error,
                "Permanent failure recording scheduled task completion"
            );
            self.record_permanent_settlement_failure();
            drop(guard.pending.take());
        } else if error.sqlstate_code().as_deref() == Some("55P03") {
            tracing::warn!(
                %task_key,
                %started_at,
                %error,
                "Scheduled task row is locked, deferring completion"
            );
        } else {
            tracing::error!(
                %task_key,
                %started_at,
                %error,
                "Cannot record scheduled task completion, retaining ownership"
            );
        }
    }

    fn guard_pending_claim(
        &self,
        claim: ClaimedTask,
        reason: Undelivered,
    ) -> PendingSettlementGuard<'_> {
        let run = claim.run().clone();
        let pending = PendingSettlement {
            claim,
            kind: SettlementKind::Undelivered(reason),
            _pending_guard: self.inner.pending_settlement_tracker.track(),
        };
        self.guard_settlement(run, pending)
    }

    async fn settle_guarded_batch(
        &self,
        guards: Vec<PendingSettlementGuard<'_>>,
    ) -> (usize, Option<AppError>) {
        let mut settled = 0;
        let mut last_error = None;
        for guard in guards {
            match self.try_settle_guarded(guard).await {
                Ok(updated) => settled += usize::from(updated),
                Err(error) => last_error = Some(error),
            }
        }
        (settled, last_error)
    }

    async fn settle_unregistered_batch(
        &self,
        runs: Vec<RunCancellationGuard>,
        reason: Undelivered,
    ) {
        let guards = runs
            .into_iter()
            .map(|run| self.guard_pending_claim(self.new_settlement_only_task(run), reason))
            .collect();
        // Dispatch reports the original error even when settlement needs a retry.
        self.settle_guarded_batch(guards).await;
    }

    pub(super) async fn enqueue_or_settle(
        &self,
        run: RunCancellationGuard,
        permit: TaskPermit,
    ) -> AppResult<()> {
        self.enqueue_or_settle_batch(vec![run], vec![permit]).await
    }

    pub(super) async fn enqueue_or_settle_batch(
        &self,
        runs: Vec<RunCancellationGuard>,
        permits: Vec<TaskPermit>,
    ) -> AppResult<()> {
        if self.inner.tx.is_closed() {
            drop(permits);
            self.settle_unregistered_batch(runs, Undelivered::WorkerUnavailable)
                .await;
            return Err(self.closed_channel_error());
        }

        // Hand off the entire committed batch before awaiting any cancellation.
        let mut sent = Vec::with_capacity(runs.len());
        for (guard, permit) in runs.into_iter().zip(permits) {
            sent.push(guard.run.clone());
            self.enqueue_claimed(guard, permit);
        }
        // An owned permit can send even after the receiver has gone away.
        if self.inner.tx.is_closed() {
            let guards: Vec<_> = sent
                .into_iter()
                .filter_map(|run| {
                    self.inner
                        .claimed
                        .remove_if(&run.key, |_, claim| claim.run() == &run)
                })
                .map(|(_, claim)| self.guard_pending_claim(claim, Undelivered::WorkerUnavailable))
                .collect();
            if !guards.is_empty() {
                self.settle_guarded_batch(guards).await;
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
        self.inner.pending_settlement.contains_key(&ClaimedTaskRun {
            key: task_key.to_owned(),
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
    pub(super) fn arm_after_rollback_gate(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        self.arm_gate(&AFTER_ROLLBACK_GATES)
    }

    #[cfg(test)]
    pub(crate) fn arm_before_cancel_db_gate(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        self.arm_gate(&BEFORE_CANCEL_DB_GATES)
    }

    #[cfg(test)]
    pub(crate) fn arm_after_cancel_persist_gate(
        &self,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        self.arm_gate(&AFTER_CANCEL_PERSIST_GATES)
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
    pub(crate) fn fail_next_claim_commit_lost_ack(&self) {
        CLAIM_COMMIT_FAULTS
            .entry(Arc::as_ptr(&self.inner) as usize)
            .or_default()
            .push_back(ClaimCommitFault::LostAck);
    }

    #[cfg(test)]
    pub(crate) fn fail_next_claim_commit_rollback(&self) {
        CLAIM_COMMIT_FAULTS
            .entry(Arc::as_ptr(&self.inner) as usize)
            .or_default()
            .push_back(ClaimCommitFault::Rollback);
    }

    #[cfg(test)]
    pub(crate) fn settlement_attempt_count(&self) -> usize {
        SETTLEMENT_FAULTS
            .get(&(Arc::as_ptr(&self.inner) as usize))
            .map_or(0, |faults| faults.attempts)
    }

    #[cfg(test)]
    pub(crate) fn fail_next_settlement(&self, message: impl Into<String>) {
        self.fail_next_settlement_error(settlement_connection_reset(message.into()));
    }

    #[cfg(test)]
    pub(crate) fn fail_next_settlement_error(&self, error: AppError) {
        let id = Arc::as_ptr(&self.inner) as usize;
        SETTLEMENT_FAULTS
            .entry(id)
            .or_default()
            .errors
            .push_back(error);
    }

    #[cfg(test)]
    fn take_injected_settlement_error(&self) -> Option<AppError> {
        let id = Arc::as_ptr(&self.inner) as usize;
        let mut faults = SETTLEMENT_FAULTS.entry(id).or_default();
        faults.attempts += 1;
        faults.errors.pop_front()
    }

    pub async fn list(
        &self,
        hidden: Option<bool>,
        enabled: Option<bool>,
    ) -> AppResult<Vec<tasks::ScheduledTaskRow>> {
        if !is_enabled_filter_includes_builtin_tasks(enabled) {
            return Ok(Vec::new());
        }
        super::list_scheduled_tasks(self.db(), hidden).await
    }

    pub async fn get(&self, id: &str) -> AppResult<Option<tasks::ScheduledTaskRow>> {
        let row = tasks::get_by_id(self.db(), id).await?;
        if let Some(task) = &row {
            super::validate_triggers(&task.triggers).map_err(AppError::InternalError)?;
        }
        Ok(row)
    }

    pub async fn update_triggers(&self, id: &str, body: Value) -> AppResult<bool> {
        let service = self.clone();
        let id = id.to_string();
        self.inner
            .state
            .jobs
            .run_owned(async move {
                let tx = emby_db::begin_tx(service.db()).await?;
                let Some(current) = tasks::locked_triggers(&tx, &id).await? else {
                    tx.rollback().await?;
                    return Ok(false);
                };
                let next = super::triggers::next_occurrence(&body, Utc::now())
                    .map_err(AppError::ValidationError)?;
                if current == body {
                    tx.rollback().await?;
                    service.notify();
                    return Ok(true);
                }
                let updated = tasks::set_occurrence_tx(&tx, &id, body, next).await?;
                service
                    .commit_schedule(async { tx.commit().await.map_err(Into::into) })
                    .await?;
                Ok(updated)
            })
            .await
    }

    // The owner must wake an idle scheduler even if COMMIT lost its acknowledgement.
    pub(super) async fn commit_schedule(
        &self,
        commit: impl Future<Output = AppResult<()>>,
    ) -> AppResult<()> {
        let result = commit.await;
        self.notify();
        result
    }

    pub async fn request_cancel(&self, id: &str) -> AppResult<tasks::CancelTaskResult> {
        // Publish the stop before checking admission so shutdown can drain it.
        let cancelling = self.inner.cancelling.track();
        fence(Ordering::SeqCst);
        if self.is_stopping() {
            return Err(stopping_error());
        }
        // The request may disconnect between committing the stop and signalling its worker.
        let service = self.clone();
        let id = id.to_owned();
        let (result_tx, result_rx) = oneshot::channel();
        crate::runtime::spawn_job(async move {
            let result = service.cancel_by_id(&id).await;
            drop(cancelling);
            let _ = result_tx.send(result);
        });
        result_rx.await.map_err(|_| worker_unavailable())?
    }

    fn enter_db_cancel(&self) -> AppResult<DbCancelGuard<'_>> {
        let guard = DbCancelGuard::enter(&self.inner.db_cancels_in_flight);
        if self.inner.cancel_db_closed.load(Ordering::SeqCst)
            || *self.inner.state.jobs.subscribe_job_shutdown().borrow()
        {
            return Err(stopping_error());
        }
        Ok(guard)
    }

    async fn cancel_by_id(&self, id: &str) -> AppResult<tasks::CancelTaskResult> {
        if self.is_stopping() {
            return Err(stopping_error());
        }
        #[cfg(test)]
        Self::wait_at_gate(&BEFORE_CANCEL_DB_GATES, Arc::as_ptr(&self.inner) as usize).await;
        let _db_cancel = self.enter_db_cancel()?;
        let (run, first_request) = match tasks::request_cancel_returning_run(self.db(), id).await? {
            CancelTaskRunResult::CancelRequested(run) => (run, true),
            CancelTaskRunResult::AlreadyCancelling(run) => (run, false),
            CancelTaskRunResult::NotFound => return Ok(tasks::CancelTaskResult::NotFound),
            CancelTaskRunResult::NotRunning => return Ok(tasks::CancelTaskResult::NotRunning),
        };
        #[cfg(test)]
        Self::wait_at_gate(
            &AFTER_CANCEL_PERSIST_GATES,
            Arc::as_ptr(&self.inner) as usize,
        )
        .await;
        if self.record_user_cancel(&run) == CancelDelivery::ShutdownWon
            && !self
                .inner
                .pre_shutdown_cancel_unresolved
                .load(Ordering::SeqCst)
        {
            return Err(stopping_error());
        }
        Ok(if first_request {
            tasks::CancelTaskResult::CancelRequested(run.key)
        } else {
            tasks::CancelTaskResult::NotRunning
        })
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
        crate::runtime::spawn_job(async move {
            let result = service.claim_manual(&id, permit).await;
            drop(claiming);
            let _ = result_tx.send(result);
        });
        result_rx.await.map_err(|_| worker_unavailable())?
    }

    async fn commit_claim_tx(&self, tx: emby_db::DbTransaction) -> AppResult<()> {
        #[cfg(test)]
        {
            let id = Arc::as_ptr(&self.inner) as usize;
            let fault = CLAIM_COMMIT_FAULTS
                .get_mut(&id)
                .and_then(|mut faults| faults.pop_front());
            match fault {
                Some(ClaimCommitFault::LostAck) => {
                    tx.commit().await?;
                    return Err(AppError::InternalError(
                        "lost claim commit acknowledgement".into(),
                    ));
                }
                Some(ClaimCommitFault::Rollback) => {
                    tx.rollback().await?;
                    Self::wait_at_gate(&AFTER_ROLLBACK_GATES, id).await;
                    return Err(AppError::InternalError(
                        "claim commit failed before commit".into(),
                    ));
                }
                None => {}
            }
        }
        tx.commit().await.map_err(Into::into)
    }

    async fn claim_manual(&self, id: &str, permit: TaskPermit) -> AppResult<StartTaskResult> {
        self.ensure_accepting_claims()?;
        #[cfg(test)]
        Self::wait_at_gate(&BEFORE_START_GATES, Arc::as_ptr(&self.inner) as usize).await;
        let tx = emby_db::begin_tx(self.db()).await?;
        match tasks::start_returning_run_tx(&tx, id).await? {
            StartTaskRunResult::Started(run) => {
                let run = self.track_run(run);
                if let Err(error) = self.commit_claim_tx(tx).await {
                    drop(permit);
                    self.settle_unregistered_batch(vec![run], Undelivered::UnconfirmedClaim)
                        .await;
                    return Err(error);
                }
                #[cfg(test)]
                self.wait_after_persist_gate().await;
                self.enqueue_or_settle(run, permit).await?;
                Ok(StartTaskResult::Started)
            }
            StartTaskRunResult::NotFound => {
                tx.rollback().await?;
                Ok(StartTaskResult::NotFound)
            }
            StartTaskRunResult::NotIdle => {
                tx.rollback().await?;
                Ok(StartTaskResult::NotIdle)
            }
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

        // Once admitted, await each database operation. SKIP LOCKED handles
        // contention. Shutdown rolls back the claim before publication.
        let tx = emby_db::begin_tx(self.db()).await?;
        if *shutdown.borrow() || self.is_stopping() {
            tx.rollback().await?;
            return Ok(());
        }
        let claims = tasks::claim_scheduled_runs_tx(&tx, permits.len()).await?;
        let mut runs = Vec::with_capacity(claims.len());
        for claim in claims {
            let budget = super::triggers::runtime_budget(&claim.triggers, claim.occurrence)
                .map_err(AppError::InternalError)?;
            runs.push((claim.run, budget));
        }
        if *shutdown.borrow() || self.is_stopping() {
            tx.rollback().await?;
            return Ok(());
        }
        if self.inner.tx.is_closed() {
            tx.rollback().await?;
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
            let runs = runs
                .into_iter()
                .map(|(run, budget)| {
                    let mut guard = service.track_run(run);
                    guard.runtime_budget = budget;
                    guard
                })
                .collect();
            let result = match service.commit_claim_tx(tx).await {
                Ok(()) => {
                    #[cfg(test)]
                    service.wait_after_persist_gate().await;
                    service.enqueue_or_settle_batch(runs, permits).await
                }
                Err(error) => {
                    drop(permits);
                    service
                        .settle_unregistered_batch(runs, Undelivered::UnconfirmedClaim)
                        .await;
                    Err(error)
                }
            };
            drop(claiming);
            let _ = done_tx.send(result);
        });
        done_rx.await.map_err(|_| worker_unavailable())?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn settlement_only_runs_receive_exact_stops_and_shutdown() -> anyhow::Result<()> {
        let (state, service, _commands) = super::super::tests::closed_lazy_task_service(1).await?;
        let first = ClaimedTaskRun {
            key: "pending".into(),
            started_at: Utc::now(),
        };
        let second = ClaimedTaskRun {
            started_at: first.started_at + chrono::Duration::microseconds(1),
            ..first.clone()
        };
        let a = service.new_settlement_only_task(service.track_run(first));
        let b = service.new_settlement_only_task(service.track_run(second.clone()));
        assert!(!state.jobs.cancel_running_task(&second.key));
        assert_eq!(service.record_user_cancel(&second), CancelDelivery::UserWon);
        assert_eq!(*a.cancel_rx.borrow(), None);
        assert_eq!(*b.cancel_rx.borrow(), Some(CancelReason::UserRequested));
        assert_eq!(state.jobs.cancel_all_jobs(CancelReason::ServerShutdown), 1);
        assert_eq!(*a.cancel_rx.borrow(), Some(CancelReason::ServerShutdown));
        assert_eq!(*b.cancel_rx.borrow(), Some(CancelReason::UserRequested));
        Ok(())
    }

    #[tokio::test]
    async fn retiring_a_later_rollback_preserves_an_earlier_runs_stop() -> anyhow::Result<()> {
        let (_, service, _commands) = super::super::tests::closed_lazy_task_service(1).await?;
        let start = Utc::now();
        let run = |offset| ClaimedTaskRun {
            key: "reverse-order".into(),
            started_at: start + chrono::Duration::microseconds(offset),
        };
        let registered = service.new_claimed_task(service.track_run(run(1)));
        let early = service.track_run(run(2));
        assert_eq!(service.record_user_cancel(&run(2)), CancelDelivery::UserWon);
        drop(service.new_settlement_only_task(service.track_run(run(3))));
        assert_eq!(service.record_user_cancel(&run(3)), CancelDelivery::Retired);
        assert_eq!(service.record_user_cancel(&run(1)), CancelDelivery::UserWon);
        assert_eq!(
            *registered.cancel_rx.borrow(),
            Some(CancelReason::UserRequested)
        );
        let pending = service.new_settlement_only_task(early);
        assert_eq!(
            *pending.cancel_rx.borrow(),
            Some(CancelReason::UserRequested)
        );
        drop((registered, pending));
        assert_eq!(service.record_user_cancel(&run(1)), CancelDelivery::Retired);
        assert!(service.inner.run_cancellations.is_empty());
        Ok(())
    }
}
