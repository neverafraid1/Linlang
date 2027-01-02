use std::sync::Arc;
use std::time::Duration;

use crate::error::AppError;
use crate::runtime::ServiceFactory;
use anyhow::Context;
use emby_core::config::AppConfig;
use emby_core::jobs::{CancelReason, JobCancellationRegistry};
use emby_db::repo::tasks::ClaimedTaskRun;
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::time::timeout;

use super::execution::TaskExecution;
use super::scheduler::{bounded_schedule_delay, run_scheduler_loop};
use super::supervisor::{
    TASK_COMPLETION_RETRY_DELAYS, retry_task_completion_write, run_scheduled_worker,
};
use super::{
    BackgroundTaskHooks, REFRESH_LIBRARY_TASK_KEY, ScanHandle, TaskCommand, TaskScheduler,
    TaskService,
};
use crate::scrobble::ScrobbleState;

#[test]
fn enabled_filter_does_not_treat_missing_triggers_as_disabled() {
    use super::service::is_enabled_filter_includes_builtin_tasks;

    assert!(is_enabled_filter_includes_builtin_tasks(None));
    assert!(is_enabled_filter_includes_builtin_tasks(Some(true)));
    assert!(!is_enabled_filter_includes_builtin_tasks(Some(false)));
}

pub(super) fn task_test_config(database_url: String) -> AppConfig {
    AppConfig {
        database_url,
        database_max_connections: 1,
        server_host: "127.0.0.1".into(),
        server_port: 0,
        ffmpeg_path: "ffmpeg".into(),
        ffprobe_path: "ffprobe".into(),
        transcode_dir: std::env::temp_dir(),
        cache_dir: std::env::temp_dir(),
        config_dir: std::env::temp_dir(),
        data_dir: std::env::temp_dir(),
        server_id: "scheduled-task-test".into(),
        web_dir: None,
    }
}

pub(super) async fn closed_lazy_task_service(
    capacity: usize,
) -> anyhow::Result<(ServiceFactory, TaskService, mpsc::Receiver<TaskCommand>)> {
    let url = "postgres://localhost:1/unused";
    let pool = emby_db::PgPool::connect_lazy(url)?;
    pool.close().await;
    let config = task_test_config(url.into());
    let (fs_tx, _fs_events) = mpsc::channel(1);
    let (state, _, _) = ServiceFactory::new(pool, config, fs_tx);
    let (service, commands) = TaskService::channel(state.task_context(), capacity);
    Ok((state, service, commands))
}

#[tokio::test]
async fn failed_cancellation_check_never_starts_library_scan() -> anyhow::Result<()> {
    struct UnexpectedWorker;

    impl ScanHandle for UnexpectedWorker {
        fn refresh_library(&self, _: watch::Receiver<bool>) -> BoxFuture<'_, Result<(), String>> {
            panic!("scan started without a cancellation decision")
        }
    }

    impl BackgroundTaskHooks for UnexpectedWorker {
        fn detect_markers<'a>(
            &'a self,
            _: &'a ClaimedTaskRun,
        ) -> BoxFuture<'a, Result<(), String>> {
            panic!("unexpected marker detection")
        }

        fn refresh_chapter_images<'a>(
            &'a self,
            _: &'a ClaimedTaskRun,
        ) -> BoxFuture<'a, Result<(), String>> {
            panic!("unexpected chapter refresh")
        }

        fn refresh_recent_episodes<'a>(
            &'a self,
            _: &'a ClaimedTaskRun,
        ) -> BoxFuture<'a, Result<(), String>> {
            panic!("unexpected episode refresh")
        }
    }

    let (state, _service, _commands) = closed_lazy_task_service(1).await?;
    let execution = TaskExecution {
        scan: Arc::new(UnexpectedWorker),
        hooks: Arc::new(UnexpectedWorker),
        scrobble: Arc::new(ScrobbleState::new()),
    };
    let run = ClaimedTaskRun {
        key: REFRESH_LIBRARY_TASK_KEY.into(),
        started_at: chrono::Utc::now(),
    };
    let result = execution.run(state.task_context(), run).await;
    assert!(matches!(
        result,
        Err(message) if message.contains("Failed to check scheduled task cancellation state")
    ));
    assert!(!state.jobs.cancel_running_task(REFRESH_LIBRARY_TASK_KEY));
    Ok(())
}

#[tokio::test]
#[should_panic(expected = "greater than zero")]
async fn task_service_rejects_zero_capacity() {
    let (state, _, _) = match closed_lazy_task_service(1).await {
        Ok(fixture) => fixture,
        Err(error) => panic!("failed to create task test state: {error}"),
    };
    let _ = TaskService::channel(state.task_context(), 0);
}

#[test]
fn scheduler_delay_bounds_non_finite_overdue_and_distant_times() {
    let retry = Duration::from_millis(100);
    let max_sleep = Duration::from_secs(3_600);
    for (seconds, expected) in [
        (f64::NAN, retry),
        (f64::INFINITY, retry),
        (f64::NEG_INFINITY, retry),
        (-1.0, retry),
        (0.0, retry),
        (0.25, Duration::from_millis(250)),
        (12.5, Duration::from_millis(12_500)),
        (3_600.0, max_sleep),
        (7_200.0, max_sleep),
        (f64::MAX, max_sleep),
    ] {
        assert_eq!(bounded_schedule_delay(seconds), expected, "delay {seconds}");
    }
}

#[tokio::test]
async fn scheduler_notification_during_query_forces_immediate_recheck() -> anyhow::Result<()> {
    for delay in [Some(3_600.0), None] {
        let notify = Notify::new();
        let (stop, shutdown) = watch::channel(false);
        let (_stop_accepting, stopping) = watch::channel(false);
        let (started_tx, started_rx) = oneshot::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        let mut first_query = Some((started_tx, resume_rx));
        let mut passes = 0;
        let next_due_delay = || {
            passes += 1;
            assert!(passes <= 2, "scheduler kept querying after shutdown");
            let gate = first_query.take();
            let stop = stop.clone();
            async move {
                if let Some((started, resume)) = gate {
                    assert!(started.send(()).is_ok());
                    assert!(resume.await.is_ok());
                } else {
                    stop.send_replace(true);
                }
                Ok::<_, AppError>(delay)
            }
        };
        let scheduler = run_scheduler_loop(
            &notify,
            shutdown,
            stopping,
            || async { Ok::<_, AppError>(()) },
            next_due_delay,
            |_: Duration| std::future::pending::<()>(),
        );
        let update = async {
            assert!(started_rx.await.is_ok());
            notify.notify_one();
            // An enabled waiter gets the notification directly, leaving no spare permit.
            assert!(
                notify.notified().now_or_never().is_none(),
                "scheduler did not enable its listener before the query"
            );
            assert!(resume_tx.send(()).is_ok());
        };
        timeout(Duration::from_secs(1), async {
            tokio::join!(scheduler, update);
        })
        .await
        .with_context(|| format!("scheduler stalled after notification with delay {delay:?}"))?;
        assert_eq!(passes, 2);
        assert!(*stop.borrow(), "second query never signalled shutdown");
    }
    Ok(())
}

#[tokio::test]
async fn scheduler_shutdown_waits_for_dispatch_handoff() -> anyhow::Result<()> {
    let notify = Notify::new();
    let handoff = Notify::new();
    let (stop, shutdown) = watch::channel(false);
    let (_stop_accepting, stopping) = watch::channel(false);
    let mut queried = false;
    let mut scheduler = Box::pin(run_scheduler_loop(
        &notify,
        shutdown,
        stopping,
        || async {
            handoff.notified().await;
            Ok(())
        },
        || {
            queried = true;
            std::future::ready(Ok(None))
        },
        |_| std::future::pending::<()>(),
    ));

    assert!(futures_util::poll!(&mut scheduler).is_pending());
    stop.send_replace(true);
    assert!(futures_util::poll!(&mut scheduler).is_pending());
    handoff.notify_one();
    timeout(Duration::from_secs(1), scheduler).await?;
    assert!(!queried);
    Ok(())
}

#[tokio::test]
async fn manual_dispatch_cancelled_before_capacity_never_opens_claim() -> anyhow::Result<()> {
    let (state, service, mut commands) = closed_lazy_task_service(1).await?;
    let (_stop, mut shutdown) = watch::channel(true);
    service.dispatch_due_tasks(&mut shutdown).await?;

    service.sender().try_send(TaskCommand {
        task_key: "occupied".into(),
    })?;
    assert_eq!(service.sender().capacity(), 0);
    let mut dispatch = Box::pin(service.dispatch_by_id("any"));
    assert!(futures_util::poll!(&mut dispatch).is_pending());
    assert!(service.wait_for_claims(Duration::ZERO).await);
    assert!(state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    drop(dispatch);
    assert_eq!(commands.try_recv()?.task_key, "occupied");
    assert_eq!(service.sender().capacity(), 1);
    assert!(service.claimed_keys().is_empty());
    assert!(service.wait_for_claims(Duration::ZERO).await);
    assert!(state.jobs.wait_for_active_jobs(Duration::ZERO).await);

    service.sender().try_send(TaskCommand {
        task_key: "occupied".into(),
    })?;
    assert_eq!(service.sender().capacity(), 0);
    let mut dispatch = Box::pin(service.dispatch_by_id("any"));
    assert!(futures_util::poll!(&mut dispatch).is_pending());
    service.stop_accepting();
    assert!(matches!(
        timeout(Duration::from_secs(1), dispatch).await?,
        Err(AppError::ServiceUnavailable(msg)) if msg == "Server is shutting down"
    ));
    assert_eq!(commands.try_recv()?.task_key, "occupied");
    assert_eq!(service.sender().capacity(), 1);

    let (_stop, mut shutdown) = watch::channel(false);
    service.dispatch_due_tasks(&mut shutdown).await?;
    assert!(service.claimed_keys().is_empty());
    assert!(service.wait_for_claims(Duration::ZERO).await);
    assert!(state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    Ok(())
}

#[tokio::test]
async fn closed_pool_stops_settlement_and_releases_undelivered_claim() -> anyhow::Result<()> {
    for deferred in [false, true] {
        let (state, service, commands) = closed_lazy_task_service(1).await?;
        let key = "undelivered";
        let run = ClaimedTaskRun {
            key: key.into(),
            started_at: chrono::Utc::now(),
        };
        if deferred {
            service.fail_next_settlement("connection reset");
        }
        let permit = service.sender().clone().try_reserve_owned()?;
        drop(commands);
        assert!(matches!(
            service
                .enqueue_or_settle(service.track_run(run), permit)
                .await,
            Err(AppError::InternalError(_))
        ));
        assert!(
            service
                .wait_for_pending_settlements(Duration::from_secs(2))
                .await
        );
        assert!(state.jobs.wait_for_active_jobs(Duration::ZERO).await);
        assert_eq!(
            service.settlement_attempt_count(),
            if deferred { 2 } else { 1 }
        );
        assert_eq!(service.permanent_settlement_failure_count(), 1);
        assert_eq!(service.pending_undelivered_count(), 0);
        assert_eq!(service.settle_pending_undelivered().await?, 0);
        assert!(service.claimed_keys().is_empty());
        assert!(!state.jobs.cancel_running_task(key));
    }
    Ok(())
}

#[tokio::test]
async fn stopped_scheduler_spawn_exits_without_querying_closed_pool() -> anyhow::Result<()> {
    for shutdown_requested in [true, false] {
        let (_state, service, _commands) = closed_lazy_task_service(1).await?;
        let (_stop, shutdown) = watch::channel(shutdown_requested);
        if !shutdown_requested {
            service.stop_accepting();
        }
        let scheduler = TaskScheduler::spawn(service, shutdown);
        timeout(Duration::from_secs(1), scheduler).await??;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn scheduled_worker_waits_for_cooperative_cleanup_without_force_abort() -> anyhow::Result<()>
{
    let key = REFRESH_LIBRARY_TASK_KEY;
    for (reason, follow_with_shutdown) in [
        (CancelReason::UserRequested, false),
        (CancelReason::ServerShutdown, false),
        (CancelReason::UserRequested, true),
    ] {
        let jobs = JobCancellationRegistry::new();
        let (cancel_rx, _guard) = jobs.register(key);
        let first_reason = cancel_rx.clone();
        let mut worker_cancel = cancel_rx.clone();
        let (cleaning, started) = oneshot::channel();
        let (finish_cleanup, allow_cleanup) = oneshot::channel();
        let (cleaned, completed) = oneshot::channel();
        let worker = async move {
            let _ = worker_cancel.wait_for(Option::is_some).await;
            let _ = cleaning.send(());
            let _ = allow_cleanup.await;
            let _ = cleaned.send(());
            Ok(())
        };
        let supervisor = run_scheduled_worker(key, worker, &cancel_rx);
        tokio::pin!(supervisor);
        assert!(futures_util::poll!(&mut supervisor).is_pending());

        if reason == CancelReason::ServerShutdown {
            jobs.cancel_all(CancelReason::ServerShutdown);
        } else {
            assert!(jobs.cancel(key, reason));
        }
        assert!(futures_util::poll!(&mut supervisor).is_pending());
        timeout(Duration::from_secs(1), started).await??;

        if follow_with_shutdown {
            jobs.cancel_all(CancelReason::ServerShutdown);
        }
        // Advance virtual time well past the former 1s shutdown grace period:
        // pure cooperative cancellation must NEVER force-abort mid-cleanup.
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(futures_util::poll!(&mut supervisor).is_pending());

        assert!(finish_cleanup.send(()).is_ok());
        let outcome = timeout(Duration::from_secs(1), supervisor).await?;
        assert_eq!(outcome, Ok(()));
        assert!(timeout(Duration::from_secs(1), completed).await?.is_ok());
        assert_eq!(*first_reason.borrow(), Some(reason));
    }

    // Pre-cancelled worker returns Ok(()) immediately without spawning or polling task_fut.
    let jobs = JobCancellationRegistry::new();
    let (cancel_rx, _guard) = jobs.register(key);
    assert!(jobs.cancel(key, CancelReason::UserRequested));
    let outcome = run_scheduled_worker(
        key,
        async { panic!("pre-cancelled worker must never run") },
        &cancel_rx,
    )
    .await;
    assert_eq!(outcome, Ok(()));

    // Panicking worker is mapped to a clean error string.
    let jobs = JobCancellationRegistry::new();
    let (cancel_rx, _guard) = jobs.register(key);
    let outcome = run_scheduled_worker(key, async { panic!("boom") }, &cancel_rx).await;
    assert_eq!(
        outcome,
        Err("Scheduled background task panicked".to_string())
    );
    Ok(())
}

pub(super) fn settlement_sqlstate(code: &str) -> AppError {
    emby_db::DbError::test_sqlstate(code).into()
}

#[tokio::test]
async fn scheduled_task_completion_retries_transient_db_failures_with_backoff() -> anyhow::Result<()>
{
    let backoff = [150, 400, 1000].map(Duration::from_millis);
    assert_eq!(TASK_COMPLETION_RETRY_DELAYS, backoff);
    for (failures, attempts) in [(2, 3usize), (4, 4)] {
        let mut writes = 0usize;
        let mut delays = Vec::new();
        let outcome = retry_task_completion_write(
            REFRESH_LIBRARY_TASK_KEY,
            &TASK_COMPLETION_RETRY_DELAYS,
            AppError::is_retryable_db_error,
            || {
                writes += 1;
                std::future::ready(if writes <= failures {
                    Err(settlement_sqlstate("40001"))
                } else {
                    Ok("recorded")
                })
            },
            |delay| {
                delays.push(delay);
                std::future::ready(())
            },
        );
        let result = timeout(Duration::from_secs(1), outcome).await?;
        if failures < attempts {
            assert_eq!(result?, "recorded");
        } else {
            assert!(matches!(
                result,
                Err(error) if error.sqlstate_code().as_deref() == Some("40001")
            ));
        }
        assert_eq!(writes, attempts);
        assert_eq!(delays, backoff[..attempts - 1]);
    }
    Ok(())
}

#[tokio::test]
async fn permanent_completion_failure_stops_after_one_write_without_backoff() {
    let mut attempts = 0;
    let mut delays = Vec::new();
    let outcome = retry_task_completion_write(
        REFRESH_LIBRARY_TASK_KEY,
        &TASK_COMPLETION_RETRY_DELAYS,
        AppError::is_retryable_db_error,
        || {
            attempts += 1;
            std::future::ready(Err::<(), _>(settlement_sqlstate("22P02")))
        },
        |delay| {
            delays.push(delay);
            std::future::ready(())
        },
    )
    .await;
    assert!(matches!(outcome, Err(error) if error.sqlstate_code().as_deref() == Some("22P02")));
    assert_eq!(attempts, 1);
    assert!(delays.is_empty());
}

#[tokio::test]
async fn claimed_task_stays_registered_and_active_across_queue_handoff() -> anyhow::Result<()> {
    let (state, service, mut commands) = closed_lazy_task_service(1).await?;
    let key = REFRESH_LIBRARY_TASK_KEY;
    let run = ClaimedTaskRun {
        key: key.into(),
        started_at: chrono::Utc::now(),
    };
    let permit = service.sender().clone().try_reserve_owned()?;
    service
        .enqueue_or_settle(service.track_run(run), permit)
        .await?;
    assert_eq!(service.claimed_keys(), [key]);
    assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    assert!(state.jobs.cancel_running_task(key));

    let command = commands.try_recv()?;
    assert_eq!(command.task_key, key);
    let claim = service
        .take_claimed(&command.task_key)
        .context("missing queued claim")?;
    assert!(service.take_claimed(key).is_none());
    assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    assert_eq!(*claim.cancel_rx.borrow(), Some(CancelReason::UserRequested));
    assert!(state.jobs.cancel_running_task(key));

    drop(claim);
    assert!(!state.jobs.cancel_running_task(key));
    assert!(state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn rolled_back_claim_cannot_wake_its_own_permanent_pause() -> anyhow::Result<()> {
    use super::service::{SettlementKind, Undelivered};
    let claim = SettlementKind::Undelivered(Undelivered::UnconfirmedClaim);
    let (_, service, _commands) = closed_lazy_task_service(1).await?;
    let (stop, shutdown) = watch::channel(false);
    let (_close, stopping) = watch::channel(false);
    let (_job_stop, jobs) = watch::channel(false);
    let passes = std::cell::Cell::new(0);
    service.notify_settled(&claim, false);
    assert!(service.settlements().notified().now_or_never().is_none());
    service.notify(); // This change predates the failed dispatch.
    let scheduler = super::scheduler::run_scheduler_loop_with_jobs(
        (
            service.schedule_changes(),
            service.settlements(),
            service.scheduler_health(),
        ),
        shutdown,
        stopping,
        jobs,
        || {
            passes.set(passes.get() + 1);
            service.notify_settled(&claim, false);
            std::future::ready(Err(settlement_sqlstate("23514")))
        },
        || async { panic!("failed claim must not query the schedule") },
        |_| async { panic!("permanent failure armed retry") },
    );
    tokio::pin!(scheduler);
    assert!(futures_util::poll!(&mut scheduler).is_pending());
    assert!(service.scheduler_failed());
    // Even a real completion cannot release a permanent-error pause.
    service.notify_settled(&claim, true);
    assert!(futures_util::poll!(&mut scheduler).is_pending());
    assert_eq!(passes.get(), 1);
    service.commit_schedule(async { Ok(()) }).await?;
    assert!(futures_util::poll!(&mut scheduler).is_pending());
    assert_eq!(passes.get(), 2);
    stop.send_replace(true);
    scheduler.await;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn scheduler_pauses_on_permanent_errors_until_notified() {
    for dispatch_failure in [true, false] {
        let notify = Notify::new();
        let (stop, shutdown) = watch::channel(false);
        let (_close, stopping) = watch::channel(false);
        let passes = std::cell::Cell::new(0);
        let scheduler = run_scheduler_loop(
            &notify,
            shutdown,
            stopping,
            || {
                passes.set(passes.get() + 1);
                std::future::ready(if dispatch_failure {
                    Err(settlement_sqlstate("23514"))
                } else {
                    Ok(())
                })
            },
            || async { Err(settlement_sqlstate("08P01")) },
            |_| async { panic!("permanent failure armed retry") },
        );
        tokio::pin!(scheduler);
        assert!(futures_util::poll!(&mut scheduler).is_pending());
        tokio::time::advance(Duration::from_secs(3600)).await;
        assert!(futures_util::poll!(&mut scheduler).is_pending());
        assert_eq!(passes.get(), 1);
        notify.notify_one();
        assert!(futures_util::poll!(&mut scheduler).is_pending());
        assert_eq!(passes.get(), 2);
        stop.send_replace(true);
        scheduler.await;
    }
}

#[tokio::test(start_paused = true)]
async fn runtime_limit_signals_only_the_claim_and_keeps_cleanup_owned() -> anyhow::Result<()> {
    for budget in [None, Some(Duration::from_secs(2))] {
        let registry = JobCancellationRegistry::new();
        let (rx, registration) = registry.register("same");
        let (done, cleanup) = oneshot::channel::<()>();
        let worker = super::supervisor::enforce_runtime(cleanup, budget, registration.handle());
        tokio::pin!(worker);
        assert!(futures_util::poll!(&mut worker).is_pending());
        let (newer, _other) = registry.register("same");
        tokio::time::advance(Duration::from_secs(3)).await;
        assert!(futures_util::poll!(&mut worker).is_pending());
        assert_eq!(*rx.borrow(), budget.map(|_| CancelReason::UserRequested));
        assert_eq!(*newer.borrow(), None);
        assert!(done.send(()).is_ok());
        worker.await?;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn lost_schedule_commit_ack_wakes_scheduler_without_a_deadline() -> anyhow::Result<()> {
    let (_, service, _commands) = closed_lazy_task_service(1).await?;
    let (stop, shutdown) = watch::channel(false);
    let (_close, stopping) = watch::channel(false);
    let passes = std::cell::Cell::new(0);
    let scheduler = run_scheduler_loop(
        service.schedule_changes(),
        shutdown,
        stopping,
        || std::future::ready(Ok(())),
        || {
            passes.set(passes.get() + 1);
            std::future::ready(Ok(None))
        },
        |_| async { panic!("unexpected timer") },
    );
    tokio::pin!(scheduler);
    assert!(futures_util::poll!(&mut scheduler).is_pending());
    assert_eq!(passes.get(), 1);
    let committed = std::cell::Cell::new(false);
    let result = service
        .commit_schedule(async {
            committed.set(true);
            Err(settlement_sqlstate("08006"))
        })
        .await;
    assert!(result.is_err() && committed.get());
    assert!(futures_util::poll!(&mut scheduler).is_pending());
    assert_eq!(passes.get(), 2);
    stop.send_replace(true);
    scheduler.await;
    Ok(())
}

pub(crate) fn timed_schedule() -> emby_db::repo::tasks::TaskSchedule {
    let triggers =
        serde_json::json!([{"Type":"IntervalTrigger","IntervalTicks":10,"MaxRuntimeTicks":20}]);
    let stored = serde_json::json!({"due_micros":0,"trigger_index":0,"triggers":triggers});
    emby_db::repo::tasks::TaskSchedule {
        task: super::ScheduledTaskRow {
            id: "timed".into(),
            key: "TimedTask".into(),
            name: "Timed task".into(),
            description: None,
            category: None,
            state: "Idle".into(),
            current_progress: None,
            last_execution_result: None,
            triggers,
            is_hidden: false,
            started_at: None,
            next_run_at: Some(chrono::DateTime::UNIX_EPOCH),
        },
        stored: Some(stored.to_string()),
    }
}

#[test]
fn restore_and_startup_detect_damage_and_identical_save_recomputes_the_deadline()
-> anyhow::Result<()> {
    use super::triggers::{needs_reschedule, next_occurrence};
    let mut schedule = timed_schedule();
    let body = schedule.task.triggers.clone();
    super::validate_restored_schedule(&schedule)?;
    assert!(!needs_reschedule(&schedule, &body));
    for damaged in [
        "bad".to_owned(),
        serde_json::json!({"due_micros":1,"trigger_index":0,"triggers":body}).to_string(),
        serde_json::json!({"due_micros":0,"trigger_index":1,"triggers":body}).to_string(),
        serde_json::json!({"due_micros":0,"trigger_index":0,"triggers":[]}).to_string(),
    ] {
        schedule.stored = Some(damaged);
        assert!(super::validate_restored_schedule(&schedule).is_err());
        assert!(schedule.validate_occurrence().is_err());
        assert!(needs_reschedule(&schedule, &body));
        let next = next_occurrence(&body, chrono::DateTime::UNIX_EPOCH)
            .map_err(anyhow::Error::msg)?
            .context("missing replacement")?;
        assert_eq!(next.trigger_index, Some(0));
        assert_eq!(next.due_at.timestamp_micros(), 1);
    }
    schedule.stored = None;
    assert!(!needs_reschedule(&schedule, &body));
    super::validate_restored_schedule(&schedule).map_err(Into::into)
}

#[test]
fn consumed_occurrence_without_a_deadline_is_valid_only_while_active() -> anyhow::Result<()> {
    let mut schedule = timed_schedule();
    schedule.task.next_run_at = None;
    assert!(super::validate_restored_schedule(&schedule).is_err());
    schedule.task.state = "Running".into();
    schedule.task.started_at = Some(chrono::DateTime::UNIX_EPOCH);
    super::validate_restored_schedule(&schedule)?;
    Ok(())
}
