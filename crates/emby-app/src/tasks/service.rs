//! Reserve queue capacity before claiming a persistent run.

use std::sync::Arc;
#[cfg(test)]
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering, fence};
use std::time::Duration;

use dashmap::DashMap;
use emby_core::error::{AppError, AppResult};
use emby_core::jobs::{ActiveJobGuard, ActiveJobTracker, CancelReason, JobCancelGuard};
use emby_core::state::AppState;
use emby_db::repo::tasks::{self, StartTaskKeyResult};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{Notify, mpsc, oneshot, watch};

pub const DEFAULT_TASK_QUEUE_CAPACITY: usize = 11;

const SERVER_SHUTDOWN_SETTLEMENT: &str =
    "SERVER_SHUTDOWN: Server shut down before this task completed.";
const WORKER_UNAVAILABLE_SETTLEMENT: &str = "Scheduled task worker is unavailable";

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
    claiming: ActiveJobTracker,
    stopping_flag: AtomicBool,
    stopping: watch::Sender<bool>,
}

#[cfg(test)]
type AfterPersistGate = (oneshot::Sender<()>, oneshot::Receiver<()>);

#[cfg(test)]
static AFTER_PERSIST_GATES: LazyLock<DashMap<usize, AfterPersistGate>> =
    LazyLock::new(DashMap::new);

#[cfg(test)]
impl Drop for TaskServiceInner {
    fn drop(&mut self) {
        AFTER_PERSIST_GATES.remove(&(self as *const Self as usize));
    }
}

pub(crate) struct ClaimedTask {
    pub(crate) cancel_rx: watch::Receiver<Option<CancelReason>>,
    _registration: JobCancelGuard,
    _active: ActiveJobGuard,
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
            claiming: ActiveJobTracker::new(),
            stopping_flag: AtomicBool::new(false),
            stopping,
        });
        (Self { inner }, commands)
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
    }

    pub async fn wait_for_claims(&self, timeout: Duration) -> bool {
        fence(Ordering::SeqCst);
        self.inner.claiming.wait_for_drain(timeout).await
    }

    fn register_claimed_task(&self, key: &str) {
        let active = self.inner.state.track_active_job();
        let (cancel_rx, registration) = self
            .inner
            .state
            .register_job_cancellation(format!("task:{key}"));
        self.inner.claimed.insert(
            key.to_owned(),
            ClaimedTask {
                cancel_rx,
                _registration: registration,
                _active: active,
            },
        );
    }

    fn enqueue_claimed(&self, key: String, permit: TaskPermit) {
        self.register_claimed_task(&key);
        permit.send(TaskCommand { task_key: key });
    }

    // Removing the entry transfers ownership to the worker or the producer
    // recovering an undelivered command. Only that owner can settle the run.
    pub(crate) fn take_claimed(&self, key: &str) -> Option<ClaimedTask> {
        self.inner.claimed.remove(key).map(|(_, claim)| claim)
    }

    async fn record_undelivered_run(&self, key: &str, error_message: Option<&str>) {
        if let Err(error) = tasks::finish_cancelled_by_key(self.db(), key, error_message).await {
            tracing::error!(
                task_key = %key,
                %error,
                "Cannot record cancellation of undelivered scheduled task"
            );
        }
        self.notify();
    }

    async fn settle_unregistered_key(&self, key: &str) {
        let message = if self.is_stopping() {
            SERVER_SHUTDOWN_SETTLEMENT
        } else {
            WORKER_UNAVAILABLE_SETTLEMENT
        };
        self.record_undelivered_run(key, Some(message)).await;
    }

    async fn settle_undelivered_claim(&self, key: &str, claim: ClaimedTask) {
        let reason = *claim.cancel_rx.borrow();
        let error_message = match reason {
            Some(CancelReason::ServerShutdown) => Some(SERVER_SHUTDOWN_SETTLEMENT),
            Some(CancelReason::UserRequested) => None,
            None if self.is_stopping() => Some(SERVER_SHUTDOWN_SETTLEMENT),
            None => Some(WORKER_UNAVAILABLE_SETTLEMENT),
        };
        self.record_undelivered_run(key, error_message).await;
        drop(claim);
    }

    async fn enqueue_or_settle(&self, key: String, permit: TaskPermit) -> AppResult<()> {
        if self.inner.tx.is_closed() {
            drop(permit);
            self.settle_unregistered_key(&key).await;
            return Err(self.closed_channel_error());
        }

        // An owned permit can send even after the receiver has gone away.
        self.enqueue_claimed(key.clone(), permit);
        if self.inner.tx.is_closed()
            && let Some(claim) = self.take_claimed(&key)
        {
            self.settle_undelivered_claim(&key, claim).await;
            return Err(self.closed_channel_error());
        }
        Ok(())
    }

    async fn enqueue_or_settle_batch(
        &self,
        keys: Vec<String>,
        permits: Vec<TaskPermit>,
    ) -> AppResult<()> {
        if self.inner.tx.is_closed() {
            drop(permits);
            for key in keys {
                self.settle_unregistered_key(&key).await;
            }
            return Err(self.closed_channel_error());
        }

        // Hand off the entire committed batch before awaiting any cancellation.
        let mut sent_keys = Vec::with_capacity(keys.len());
        for (key, permit) in keys.into_iter().zip(permits) {
            self.enqueue_claimed(key.clone(), permit);
            sent_keys.push(key);
        }
        if self.inner.tx.is_closed() {
            let mut settled_any = false;
            for key in sent_keys {
                if let Some(claim) = self.take_claimed(&key) {
                    self.settle_undelivered_claim(&key, claim).await;
                    settled_any = true;
                }
            }
            if settled_any {
                return Err(self.closed_channel_error());
            }
        }
        Ok(())
    }

    #[cfg(test)]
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
    pub(crate) fn arm_after_persist_gate(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (persisted_tx, persisted_rx) = oneshot::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        let id = Arc::as_ptr(&self.inner) as usize;
        AFTER_PERSIST_GATES.insert(id, (persisted_tx, resume_rx));
        (persisted_rx, resume_tx)
    }

    #[cfg(test)]
    async fn wait_after_persist_gate(&self) {
        let id = Arc::as_ptr(&self.inner) as usize;
        if let Some((_, (persisted_tx, resume_rx))) = AFTER_PERSIST_GATES.remove(&id) {
            let _ = persisted_tx.send(());
            let _ = resume_rx.await;
        }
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
        match tasks::start_returning_key(self.db(), id).await? {
            StartTaskKeyResult::Started(key) => {
                #[cfg(test)]
                self.wait_after_persist_gate().await;
                self.enqueue_or_settle(key, permit).await?;
                Ok(StartTaskResult::Started)
            }
            StartTaskKeyResult::NotFound => Ok(StartTaskResult::NotFound),
            StartTaskKeyResult::NotIdle => Ok(StartTaskResult::NotIdle),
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
        let (tx, keys) = tokio::select! {
            biased;
            _ = wait_for_stop(shutdown, &mut stopping) => return Ok(()),
            _ = jobs.wait_for(|&stop| stop) => return Ok(()),
            result = async {
                let tx = emby_db::begin_tx(self.db()).await?;
                let keys = tasks::claim_due_tasks_tx(&tx, permits.len()).await?;
                Ok::<_, AppError>((tx, keys))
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
        if keys.is_empty() {
            tx.rollback().await?;
            return Ok(());
        }

        // Once commit starts, even a cancelled scheduler must leave a producer
        // responsible for all committed keys and their reserved slots.
        let service = self.clone();
        let (done_tx, done_rx) = oneshot::channel();
        tokio::spawn(async move {
            let result: AppResult<()> = async {
                tx.commit().await?;
                #[cfg(test)]
                service.wait_after_persist_gate().await;
                service.enqueue_or_settle_batch(keys, permits).await
            }
            .await;
            drop(claiming);
            let _ = done_tx.send(result);
        });
        done_rx.await.map_err(|_| worker_unavailable())?
    }
}
