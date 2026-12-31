//! Supervise persistent runs from queue handoff through terminal commit.

use std::sync::Arc;
use std::time::Duration;

use super::TaskContext;
use crate::error::AppError;
use emby_core::jobs::{CancelReason, JobCancelHandle};
use emby_core::webhook::{TaskWebhookKind, WebhookEvent};
use emby_db::repo::tasks::RowLockMode;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{error, warn};

use super::execution::TaskExecution;
use super::service::{ClaimedTask, deadline_after, should_emit_webhook, supervised_write};
use super::{
    BackgroundTaskHooks, ScanHandle, TaskCommand, TaskCompletion, TaskCompletionStatus, TaskService,
};
use crate::scrobble::ScrobbleState;

pub struct TaskSupervisor;

impl TaskSupervisor {
    pub fn spawn(
        service: TaskService,
        mut rx: mpsc::Receiver<TaskCommand>,
        scan: Arc<dyn ScanHandle>,
        hooks: Arc<dyn BackgroundTaskHooks>,
        scrobble: Arc<ScrobbleState>,
        mut shutdown: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            let execution = TaskExecution {
                scan,
                hooks,
                scrobble,
            };
            let mut stopping = service.subscribe_stop();
            let mut jobs = service.subscribe_job_shutdown();
            loop {
                let cmd = tokio::select! {
                    biased;
                    _ = shutdown.wait_for(|&stop| stop) => break,
                    _ = stopping.wait_for(|&stop| stop) => break,
                    _ = jobs.wait_for(|&stop| stop) => break,
                    cmd = rx.recv() => cmd,
                };
                let Some(cmd) = cmd else {
                    break;
                };
                let Some(claim) = service.take_claimed(&cmd.task_key) else {
                    // Shutdown already took ownership while the command was queued.
                    continue;
                };
                let service = service.clone();
                let key = cmd.task_key;
                let worker = execution
                    .clone()
                    .run(service.context().clone(), key.clone());
                tokio::spawn(async move {
                    let worker = run_scheduled_worker(&key, worker, &claim.cancel_rx);
                    let outcome = enforce_runtime(
                        worker,
                        claim.run_cancel.runtime_budget,
                        claim.registration.handle(),
                    )
                    .await;
                    finish_scheduled_task(&service, claim, outcome, None, RowLockMode::Wait).await;
                });
            }
        })
    }

    pub fn settle_queued(service: &TaskService) {
        for key in service.claimed_keys() {
            let Some(claim) = service.take_claimed(&key) else {
                continue;
            };
            let service = service.clone();
            tokio::spawn(async move {
                finish_scheduled_task(
                    &service,
                    claim,
                    Ok(()),
                    Some(CancelReason::ServerShutdown),
                    RowLockMode::Nowait,
                )
                .await;
            });
        }
    }
}

pub(super) fn emit_task_completion_webhook(state: &TaskContext, completion: TaskCompletion) {
    let kind = match completion.status {
        TaskCompletionStatus::Completed => TaskWebhookKind::Completed,
        TaskCompletionStatus::Failed => TaskWebhookKind::Failed,
        TaskCompletionStatus::Cancelled => TaskWebhookKind::Cancelled,
    };
    state.events.emit_webhook(WebhookEvent::ScheduledTask {
        kind,
        task_id: completion.id,
        task_name: completion.name,
        task_key: completion.key,
        error_message: completion.error_message,
    });
}

// Pin the owner across the deadline. Only signal the exact registration,
// then await the worker and its cleanup before starting terminal settlement.
pub(super) async fn enforce_runtime<T>(
    worker: impl std::future::Future<Output = T>,
    budget: Option<Duration>,
    handle: JobCancelHandle,
) -> T {
    let Some(budget) = budget else {
        return worker.await;
    };
    tokio::pin!(worker);
    tokio::select! {
        biased;
        result = &mut worker => return result,
        _ = deadline_after(budget) => {
            if handle.cancel(CancelReason::UserRequested) {
                warn!(?budget,"Scheduled task reached MaxRuntimeTicks");
            }
        }
    }
    worker.await
}

pub(super) async fn run_scheduled_worker<F>(
    key: &str,
    task_fut: F,
    cancel_rx: &watch::Receiver<Option<CancelReason>>,
) -> Result<(), String>
where
    F: std::future::Future<Output = Result<(), String>> + Send + 'static,
{
    if cancel_rx.borrow().is_some() {
        return Ok(());
    }
    let handle = tokio::spawn(task_fut);
    handle.await.map_err(|join_err| {
        let msg = if join_err.is_panic() {
            "Scheduled background task panicked"
        } else {
            "Scheduled background task was cancelled"
        };
        error!(task_key = %key, %join_err, "{msg}");
        msg.to_string()
    })?
}

pub(super) const TASK_COMPLETION_RETRY_DELAYS: [Duration; 3] = [
    Duration::from_millis(150),
    Duration::from_millis(400),
    Duration::from_millis(1000),
];

pub(super) async fn retry_task_completion_write<T, E, F, Fut, S, DelayFut>(
    key: &str,
    delays: &[Duration],
    is_retryable: impl Fn(&E) -> bool,
    mut write_op: F,
    mut backoff: S,
) -> Result<T, E>
where
    E: std::fmt::Display,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
    S: FnMut(Duration) -> DelayFut,
    DelayFut: std::future::Future<Output = ()>,
{
    let mut attempt = 0usize;
    loop {
        match write_op().await {
            Ok(value) => return Ok(value),
            Err(error) if !is_retryable(&error) => return Err(error),
            Err(error) => {
                let Some(&delay) = delays.get(attempt) else {
                    return Err(error);
                };
                attempt += 1;
                warn!(
                    task_key = %key,
                    attempt,
                    ?delay,
                    "Transient failure recording scheduled task completion; retrying: {error}"
                );
                backoff(delay).await;
            }
        }
    }
}

async fn finish_scheduled_task(
    service: &TaskService,
    claim: ClaimedTask,
    outcome: Result<(), String>,
    fallback_reason: Option<CancelReason>,
    lock_mode: RowLockMode,
) {
    let run = claim.run();
    let key = &run.key;
    let snapshot = service.shutdown_snapshot();
    let reason = (*claim.cancel_rx.borrow()).or(fallback_reason);
    if reason.is_none()
        && let Err(error) = &outcome
    {
        warn!(task_key = %key, "Scheduled task failed: {error}");
    }
    let started_at = run.started_at;
    let write = supervised_write(&outcome, reason, snapshot.preserve_user_stop);
    let completion = retry_task_completion_write(
        key,
        &TASK_COMPLETION_RETRY_DELAYS,
        AppError::is_retryable_db_error,
        || service.try_persist_terminal_write(run, write, lock_mode),
        deadline_after,
    )
    .await;
    match completion {
        Ok(completion) => {
            if let Some(completion) = completion
                && should_emit_webhook(write, &completion)
            {
                emit_task_completion_webhook(service.context(), completion);
            }
            // A retry can observe an idle row after an earlier commit lost its acknowledgement.
            service.settlements().notify_one();
            drop(claim);
        }
        Err(error) if error.is_retryable_db_error() => {
            error!(task_key = %key, %started_at, %error, "Deferring scheduled task completion");
            service.retain_failed_supervised_settlement(
                claim,
                outcome,
                reason,
                snapshot.preserve_user_stop,
            );
        }
        Err(error) => {
            error!(
                task_key = %key,
                %started_at,
                sqlstate = error.sqlstate_code().as_deref(),
                %error,
                "Permanent failure recording scheduled task completion"
            );
            service.record_permanent_settlement_failure();
            drop(claim);
        }
    }
}
