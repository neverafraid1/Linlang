//! Supervise persistent runs from queue handoff through terminal commit.

use std::sync::Arc;
use std::time::Duration;

use emby_core::error::AppError;
use emby_core::jobs::CancelReason;
use emby_core::state::AppState;
use emby_core::webhook::{TaskWebhookKind, WebhookEvent};
use emby_db::repo::tasks::RowLockMode;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{error, warn};

use super::execution::TaskExecution;
use super::service::{ClaimedTask, deadline_after, should_emit_supervised_webhook};
use super::{
    ScanHandle, ServerTaskHooks, TaskCommand, TaskCompletion, TaskCompletionStatus, TaskService,
};
use crate::scrobble::ScrobbleState;

pub struct TaskSupervisor;

impl TaskSupervisor {
    pub fn spawn(
        service: TaskService,
        mut rx: mpsc::Receiver<TaskCommand>,
        scan: Arc<dyn ScanHandle>,
        hooks: Arc<dyn ServerTaskHooks>,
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
                let Some(mut claim) = service.take_claimed(&cmd.task_key) else {
                    // Shutdown already took ownership while the command was queued.
                    continue;
                };
                let service = service.clone();
                let key = cmd.task_key;
                let worker = execution
                    .clone()
                    .run(service.app_state().clone(), key.clone());
                tokio::spawn(async move {
                    let mut shutdown_rx = service.subscribe_job_shutdown();
                    let outcome = run_scheduled_worker(
                        &key,
                        worker,
                        &mut claim.cancel_rx,
                        &mut shutdown_rx,
                        deadline_after,
                    )
                    .await;
                    finish_scheduled_task(&service, &key, claim, outcome, None, RowLockMode::Wait)
                        .await;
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
                    &key,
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

pub(super) fn emit_task_completion_webhook(state: &AppState, completion: TaskCompletion) {
    let kind = match completion.status {
        TaskCompletionStatus::Completed => TaskWebhookKind::Completed,
        TaskCompletionStatus::Failed => TaskWebhookKind::Failed,
        TaskCompletionStatus::Cancelled => TaskWebhookKind::Cancelled,
    };
    state.emit_webhook(WebhookEvent::ScheduledTask {
        kind,
        task_id: completion.id,
        task_name: completion.name,
        task_key: completion.key,
        error_message: completion.error_message,
    });
}

const SCHEDULED_TASK_SHUTDOWN_GRACE: Duration = Duration::from_secs(1);

pub(super) async fn run_scheduled_worker<F, S>(
    key: &str,
    task_fut: F,
    cancel_rx: &mut watch::Receiver<Option<CancelReason>>,
    shutdown_rx: &mut watch::Receiver<bool>,
    grace_timer: impl FnOnce(Duration) -> S,
) -> Result<(), String>
where
    F: std::future::Future<Output = Result<(), String>> + Send + 'static,
    S: std::future::Future<Output = ()>,
{
    if cancel_rx.borrow().is_some() {
        return Ok(());
    }
    let mut handle = tokio::spawn(task_fut);
    let force_abort = async {
        let _ = cancel_rx.changed().await;
        // A manual cancellation still needs to refresh counts and invalidate
        // caches. Only shutdown puts a deadline on that cooperative cleanup.
        if *cancel_rx.borrow() == Some(CancelReason::UserRequested) {
            let _ = shutdown_rx.wait_for(|&stopping| stopping).await;
        }
        grace_timer(SCHEDULED_TASK_SHUTDOWN_GRACE).await;
    };
    let result = tokio::select! {
        biased;
        result = &mut handle => result,
        _ = force_abort => {
            handle.abort();
            let _ = handle.await;
            return Ok(());
        }
    };
    result.map_err(|join_err| {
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
    key: &str,
    claim: ClaimedTask,
    outcome: Result<(), String>,
    fallback_reason: Option<CancelReason>,
    lock_mode: RowLockMode,
) {
    let snapshot = service.shutdown_snapshot();
    let reason = (*claim.cancel_rx.borrow()).or(fallback_reason);
    if reason.is_none()
        && let Err(error) = &outcome
    {
        warn!(task_key = %key, "Scheduled task failed: {error}");
    }
    let started_at = claim.started_at;
    let completion = retry_task_completion_write(
        key,
        &TASK_COMPLETION_RETRY_DELAYS,
        AppError::is_retryable_db_error,
        || {
            service.try_persist_supervised_completion(
                key,
                started_at,
                &outcome,
                reason,
                snapshot.preserve_user_stop,
                lock_mode,
            )
        },
        deadline_after,
    )
    .await;
    match completion {
        Ok(completion) => {
            if let Some(completion) = completion
                && should_emit_supervised_webhook(reason, snapshot.preserve_user_stop, &completion)
            {
                emit_task_completion_webhook(service.app_state(), completion);
            }
            // A retry can observe an idle row after an earlier commit lost its acknowledgement.
            service.notify();
            drop(claim);
        }
        Err(error) if error.is_retryable_db_error() => {
            error!(task_key = %key, %started_at, %error, "Deferring scheduled task completion");
            service.retain_failed_supervised_settlement(
                key.to_owned(),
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
