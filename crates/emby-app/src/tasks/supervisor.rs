//! Supervise persistent runs from queue handoff through terminal commit.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use emby_core::jobs::CancelReason;
use emby_core::state::AppState;
use emby_core::webhook::{TaskWebhookKind, WebhookEvent};
use emby_db::repo::tasks;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{error, warn};

use super::execution::TaskExecution;
use super::service::SERVER_SHUTDOWN_SETTLEMENT;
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
                        tokio::time::sleep,
                    )
                    .await;
                    let reason = *claim.cancel_rx.borrow();
                    finish_scheduled_task(&service, &key, claim.started_at, outcome, reason).await;
                    drop(claim);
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
                let reason = claim
                    .cancel_rx
                    .borrow()
                    .unwrap_or(CancelReason::ServerShutdown);
                finish_scheduled_task(&service, &key, claim.started_at, Ok(()), Some(reason)).await;
                drop(claim);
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
    sleep: impl FnOnce(Duration) -> S,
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
        sleep(SCHEDULED_TASK_SHUTDOWN_GRACE).await;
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

pub(super) async fn retry_task_completion_write<T, E, F, Fut, S, SleepFut>(
    key: &str,
    delays: &[Duration],
    mut write_op: F,
    mut sleep_fn: S,
) -> Result<T, E>
where
    E: std::fmt::Display,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
    S: FnMut(Duration) -> SleepFut,
    SleepFut: std::future::Future<Output = ()>,
{
    let mut attempt = 0usize;
    loop {
        match write_op().await {
            Ok(value) => return Ok(value),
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
                sleep_fn(delay).await;
            }
        }
    }
}

async fn finish_scheduled_task(
    service: &TaskService,
    key: &str,
    started_at: DateTime<Utc>,
    outcome: Result<(), String>,
    reason: Option<CancelReason>,
) {
    if reason.is_none()
        && let Err(error) = &outcome
    {
        warn!(task_key = %key, "Scheduled task failed: {error}");
    }
    let error_msg = outcome.as_ref().err().map(String::as_str);
    let completion = retry_task_completion_write(
        key,
        &TASK_COMPLETION_RETRY_DELAYS,
        || async {
            match reason {
                Some(reason) => {
                    let message = match reason {
                        CancelReason::ServerShutdown => Some(SERVER_SHUTDOWN_SETTLEMENT),
                        CancelReason::UserRequested => None,
                    };
                    tasks::finish_cancelled_by_key_for_run(service.db(), key, started_at, message)
                        .await
                }
                None => {
                    tasks::finish_by_key_for_run(service.db(), key, started_at, error_msg).await
                }
            }
        },
        tokio::time::sleep,
    )
    .await;
    match completion {
        Ok(Some(completion)) if reason != Some(CancelReason::ServerShutdown) => {
            emit_task_completion_webhook(service.app_state(), completion);
        }
        Ok(_) => {}
        Err(error) => {
            error!(task_key = %key, "Cannot record scheduled task completion: {error}");
        }
    }
    service.notify();
}
