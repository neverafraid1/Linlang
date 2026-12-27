use std::time::Duration;

use anyhow::Context;
use emby_core::config::AppConfig;
use emby_core::error::AppError;
use emby_core::state::AppState;
use emby_db::repo::tasks::ClaimedTaskRun;
use futures_util::FutureExt;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::time::timeout;

use super::scheduler::{bounded_schedule_delay, run_scheduler_loop};
use super::{TaskCommand, TaskScheduler, TaskService};

pub(super) fn task_test_config(database_url: String) -> AppConfig {
    AppConfig {
        database_url,
        database_max_connections: 1,
        redis_url: None,
        redis_key_prefix: "test".into(),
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

async fn closed_lazy_task_service(
    capacity: usize,
) -> anyhow::Result<(AppState, TaskService, mpsc::Receiver<TaskCommand>)> {
    let url = "postgres://localhost:1/unused";
    let pool = emby_db::PgPool::connect_lazy(url)?;
    pool.close().await;
    let config = task_test_config(url.into());
    let (fs_tx, _fs_events) = mpsc::channel(1);
    let (state, _, _) = AppState::new(pool, config, fs_tx, None);
    let (service, commands) = TaskService::channel(state.clone(), capacity);
    Ok((state, service, commands))
}

#[tokio::test]
#[should_panic(expected = "greater than zero")]
async fn task_service_rejects_zero_capacity() {
    let (state, _, _) = match closed_lazy_task_service(1).await {
        Ok(fixture) => fixture,
        Err(error) => panic!("failed to create task test state: {error}"),
    };
    let _ = TaskService::channel(state, 0);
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
    assert!(state.wait_for_active_jobs(Duration::ZERO).await);
    drop(dispatch);
    assert_eq!(commands.try_recv()?.task_key, "occupied");
    assert_eq!(service.sender().capacity(), 1);
    assert!(service.claimed_keys().is_empty());
    assert!(service.wait_for_claims(Duration::ZERO).await);
    assert!(state.wait_for_active_jobs(Duration::ZERO).await);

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
    assert!(state.wait_for_active_jobs(Duration::ZERO).await);
    Ok(())
}

#[tokio::test]
async fn closed_pool_retains_undelivered_claim_after_failed_retry() -> anyhow::Result<()> {
    let (state, service, commands) = closed_lazy_task_service(1).await?;
    let key = "undelivered";
    let run = ClaimedTaskRun {
        key: key.into(),
        started_at: chrono::Utc::now(),
    };
    let (retry_ready, resume_retry) = service.arm_retry_worker_gate();
    let permit = service.sender().clone().try_reserve_owned()?;
    drop(commands);

    assert!(matches!(
        service.enqueue_or_settle(run, permit).await,
        Err(AppError::InternalError(_))
    ));
    assert_eq!(service.pending_undelivered_count(), 1);
    assert!(service.claimed_keys().is_empty());
    assert!(!state.wait_for_active_jobs(Duration::ZERO).await);

    timeout(Duration::from_secs(1), retry_ready).await??;
    assert!(service.settle_pending_undelivered().await.is_err());
    assert_eq!(service.pending_undelivered_count(), 1);
    assert!(!service.wait_for_pending_settlements(Duration::ZERO).await);
    assert!(!state.wait_for_active_jobs(Duration::ZERO).await);
    assert!(state.cancel_running_task(key));
    assert!(resume_retry.send(()).is_ok());
    drop(service);
    assert!(state.wait_for_active_jobs(Duration::from_secs(1)).await);
    assert!(!state.cancel_running_task(key));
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
