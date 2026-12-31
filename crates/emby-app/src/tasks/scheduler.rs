//! Drive due-task dispatch from the database clock and schedule change notifications.

use std::future::{Future, pending};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::error::AppResult;
use emby_db::repo::tasks;
use futures_util::FutureExt;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tracing::warn;

use super::TaskService;
use super::service::wait_for_stop;

const MAX_SCHEDULE_SLEEP: Duration = Duration::from_secs(3_600);
const ERROR_RETRY_DELAY: Duration = Duration::from_secs(15);
const OVERDUE_RETRY_DELAY: Duration = Duration::from_millis(100);

pub(crate) fn bounded_schedule_delay(delay_secs: f64) -> Duration {
    if !delay_secs.is_finite() || delay_secs <= 0.0 {
        OVERDUE_RETRY_DELAY
    } else if delay_secs >= MAX_SCHEDULE_SLEEP.as_secs_f64() {
        MAX_SCHEDULE_SLEEP
    } else {
        Duration::from_secs_f64(delay_secs)
    }
}

pub struct TaskScheduler;

impl TaskScheduler {
    pub fn spawn(service: TaskService, shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        tokio::spawn(async move {
            if *shutdown.borrow() || service.is_stopping() {
                return;
            }
            let dispatch_shutdown = shutdown.clone();
            let dispatch_due = || {
                let service = &service;
                let mut shutdown = dispatch_shutdown.clone();
                async move { service.dispatch_due_tasks(&mut shutdown).await }
            };
            run_scheduler_loop_with_jobs(
                (
                    service.schedule_changes(),
                    service.settlements(),
                    service.scheduler_health(),
                ),
                shutdown,
                service.subscribe_stop(),
                service.subscribe_job_shutdown(),
                dispatch_due,
                || async {
                    tasks::next_due_delay_secs(service.db(), super::triggers::runtime_budget)
                        .await
                        .map_err(Into::into)
                },
                tokio::time::sleep,
            )
            .await;
        })
    }
}

fn is_stopped(
    shutdown: &watch::Receiver<bool>,
    stopping: &watch::Receiver<bool>,
    jobs: &watch::Receiver<bool>,
) -> bool {
    *shutdown.borrow() || *stopping.borrow() || *jobs.borrow()
}

fn schedule_delay(result: AppResult<Option<f64>>, failed: &AtomicBool) -> Option<Duration> {
    match result {
        Ok(delay) => {
            failed.store(false, Ordering::Release);
            delay.map(bounded_schedule_delay)
        }
        Err(error) if error.is_retryable_db_error() => {
            warn!(%error, "Transient scheduler database failure");
            Some(ERROR_RETRY_DELAY)
        }
        Err(error) => {
            failed.store(true, Ordering::Release);
            tracing::error!(%error, "Scheduler paused until an explicit schedule notification");
            None
        }
    }
}

#[cfg(test)]
pub(crate) async fn run_scheduler_loop<DFut, NFut, SFut>(
    notify: &Notify,
    shutdown: watch::Receiver<bool>,
    stopping: watch::Receiver<bool>,
    dispatch_due: impl FnMut() -> DFut,
    next_due_delay: impl FnMut() -> NFut,
    sleep: impl FnMut(Duration) -> SFut,
) where
    DFut: Future<Output = AppResult<()>>,
    NFut: Future<Output = AppResult<Option<f64>>>,
    SFut: Future<Output = ()>,
{
    let (_stop_jobs, jobs) = watch::channel(false);
    run_scheduler_loop_with_jobs(
        (notify, &Notify::new(), &AtomicBool::new(false)),
        shutdown,
        stopping,
        jobs,
        dispatch_due,
        next_due_delay,
        sleep,
    )
    .await;
}

pub(super) async fn run_scheduler_loop_with_jobs<DFut, NFut, SFut>(
    (notify, settled, failed): (&Notify, &Notify, &AtomicBool),
    mut shutdown: watch::Receiver<bool>,
    mut stopping: watch::Receiver<bool>,
    mut jobs: watch::Receiver<bool>,
    mut dispatch_due: impl FnMut() -> DFut,
    mut next_due_delay: impl FnMut() -> NFut,
    mut sleep: impl FnMut(Duration) -> SFut,
) where
    DFut: Future<Output = AppResult<()>>,
    NFut: Future<Output = AppResult<Option<f64>>>,
    SFut: Future<Output = ()>,
{
    loop {
        // This pass already accounts for earlier edits and completions. A
        // stored permit must not release a new permanent-error pause.
        let _ = notify.notified().now_or_never();
        let _ = settled.notified().now_or_never();
        // A trigger change during either query invalidates this pass's delay.
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let completion = settled.notified();
        tokio::pin!(completion);
        completion.as_mut().enable();

        // Dispatch handles shutdown before commit. Once commit starts, the
        // scheduler must wait for the producer to hand off every claimed key.
        if is_stopped(&shutdown, &stopping, &jobs) {
            break;
        }
        let dispatched = dispatch_due().await;
        if is_stopped(&shutdown, &stopping, &jobs) {
            break;
        }
        // Do not abandon a running database query when shutdown is signalled.
        let result = match dispatched {
            Ok(()) => next_due_delay().await,
            Err(error) => Err(error),
        };
        let delay = schedule_delay(result, failed);

        tokio::select! {
            biased;
            _ = wait_for_stop(&mut shutdown, &mut stopping) => break,
            _ = jobs.wait_for(|&stop| stop) => break,
            _ = notified => {}
            _ = completion, if !failed.load(Ordering::Acquire) => {}
            _ = async {
                match delay {
                    Some(duration) => sleep(duration).await,
                    None => pending::<()>().await,
                }
            } => {}
        }
    }
}
