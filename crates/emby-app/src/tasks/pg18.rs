use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context;
use chrono::{DateTime, Utc};
use emby_core::error::{AppError, AppResult};
use emby_core::jobs::CancelReason;
use emby_core::state::{AppState, FsEvent, FsEventKind};
use emby_db::repo::tasks;
use futures_util::FutureExt;
use serde_json::json;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;

use super::tests::task_test_config;
use super::{StartTaskResult, TaskCommand, TaskService};

async fn task_test_state(
    task_capacity: usize,
) -> anyhow::Result<(
    AppState,
    TaskService,
    mpsc::Receiver<TaskCommand>,
    mpsc::Receiver<FsEvent>,
)> {
    let url = std::env::var("TEST_DATABASE_URL")?;
    let pool = emby_db::pool::scheduled_task_test_pool(&url).await?;
    let config = task_test_config(url);
    let (fs_tx, fs_events) = mpsc::channel(1);
    let (state, _, _) = AppState::new(pool, config, fs_tx, None);
    let (service, commands) = TaskService::channel(state.clone(), task_capacity);
    Ok((state, service, commands, fs_events))
}

async fn insert_startup_tasks(pool: &emby_db::PgPool, keys: &[&'static str]) -> anyhow::Result<()> {
    let definitions: Vec<_> = keys
        .iter()
        .map(|&key| tasks::TaskDefinition {
            id: key,
            key,
            name: key,
            description: "Run at startup",
            category: "Test",
            triggers: json!([{"Type": "StartupTrigger"}]),
        })
        .collect();
    let tx = emby_db::begin_tx(pool).await?;
    tasks::upsert_definitions_tx(&tx, &definitions).await?;
    tx.commit().await?;
    Ok(())
}

async fn idle_task(service: &TaskService, id: &str) -> anyhow::Result<tasks::ScheduledTaskRow> {
    let row = tasks::get_by_id(service.db(), id)
        .await?
        .with_context(|| format!("missing task {id}"))?;
    assert_eq!(row.state, "Idle", "task {id}");
    assert!(row.started_at.is_none(), "task {id}");
    Ok(row)
}

async fn assert_no_claims(state: &AppState, service: &TaskService) {
    assert!(service.claimed_keys().is_empty());
    assert!(service.wait_for_claims(Duration::ZERO).await);
    assert!(state.wait_for_active_jobs(Duration::ZERO).await);
}

async fn assert_running_task(service: &TaskService, id: &str) -> anyhow::Result<DateTime<Utc>> {
    let row = tasks::get_by_id(service.db(), id)
        .await?
        .with_context(|| format!("missing task {id}"))?;
    assert_eq!(row.state, "Running", "task {id}");
    row.started_at
        .with_context(|| format!("missing start time for task {id}"))
}

#[track_caller]
fn assert_worker_unavailable(manual: AppResult<StartTaskResult>, scheduled: AppResult<()>) {
    assert!(
        matches!(manual, Err(AppError::InternalError(_)))
            && matches!(scheduled, Err(AppError::InternalError(_))),
        "expected worker errors, got manual {manual:?} and scheduled {scheduled:?}"
    );
}

async fn assert_cancelled_run(
    state: &AppState,
    service: &TaskService,
    id: &str,
) -> anyhow::Result<()> {
    let row = idle_task(service, id).await?;
    let result = row
        .last_execution_result
        .with_context(|| format!("missing cancellation result for task {id}"))?;
    assert_eq!(result["Status"], "Cancelled", "task {id}");
    assert!(
        result["ErrorMessage"]
            .as_str()
            .is_some_and(|message| !message.trim().is_empty()),
        "missing cancellation reason for task {id}"
    );
    assert!(!state.cancel_running_task(&row.key));
    assert_no_claims(state, service).await;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL 18 linlang_ci_app_test database"]
async fn dropped_manual_dispatch_on_full_task_queue_leaves_task_idle() -> anyhow::Result<()> {
    let (state, service, mut commands, _fs_events) = task_test_state(1).await?;
    tasks::ensure_builtin_tasks(service.db()).await?;
    let id = tasks::REFRESH_RECENT_EPISODES_TASK_ID;

    for release_slot in [false, true] {
        service.sender().try_send(TaskCommand {
            task_key: "occupied".into(),
        })?;
        assert_eq!(service.sender().capacity(), 0);
        let mut dispatch = Box::pin(service.dispatch_by_id(id));
        assert!(futures_util::poll!(&mut dispatch).is_pending());
        if release_slot {
            // The waiter owns the released slot before its next poll.
            assert_eq!(commands.try_recv()?.task_key, "occupied");
            assert_eq!(service.sender().capacity(), 0);
        }
        drop(dispatch);
        if !release_slot {
            assert_eq!(commands.try_recv()?.task_key, "occupied");
        }
        assert_eq!(service.sender().capacity(), 1);
        let row = idle_task(&service, id).await?;
        assert!(!state.cancel_running_task(&row.key));
        assert_no_claims(&state, &service).await;
    }

    assert!(matches!(
        service.dispatch_by_id("missing").await?,
        StartTaskResult::NotFound
    ));
    assert_eq!(service.sender().capacity(), 1);
    assert_no_claims(&state, &service).await;

    // Start directly in the repository so the service owns no existing claim.
    assert_eq!(
        tasks::start_returning_key(service.db(), id).await?,
        tasks::StartTaskKeyResult::Started(tasks::REFRESH_RECENT_EPISODES_TASK_KEY.into())
    );
    assert!(matches!(
        service.dispatch_by_id(id).await?,
        StartTaskResult::NotIdle
    ));
    assert_eq!(service.sender().capacity(), 1);
    assert!(!state.cancel_running_task(tasks::REFRESH_RECENT_EPISODES_TASK_KEY));
    assert_no_claims(&state, &service).await;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL 18 linlang_ci_app_test database"]
async fn full_fs_queue_does_not_block_non_scan_task_dispatch() -> anyhow::Result<()> {
    let (state, service, mut commands, mut fs_events) = task_test_state(1).await?;
    state.fs_event_tx.try_send(FsEvent {
        library_id: None,
        path: PathBuf::from("/"),
        kind: FsEventKind::ManualRefresh,
    })?;
    assert_eq!(state.fs_event_tx.capacity(), 0);

    let result = timeout(
        Duration::from_secs(3),
        service.dispatch_by_id(tasks::REFRESH_RECENT_EPISODES_TASK_ID),
    )
    .await??;
    assert!(matches!(result, StartTaskResult::Started));
    assert_eq!(
        commands.try_recv()?.task_key,
        tasks::REFRESH_RECENT_EPISODES_TASK_KEY
    );
    assert_eq!(state.fs_event_tx.capacity(), 0);
    assert!(fs_events.try_recv().is_ok());
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL 18 linlang_ci_app_test database"]
async fn startup_recovers_interrupted_tasks_and_scheduler_claims_only_reserved_slots()
-> anyhow::Result<()> {
    let (_state, service, mut commands, _fs_events) = task_test_state(1).await?;
    insert_startup_tasks(service.db(), &["a", "b"]).await?;
    for id in ["a", "b"] {
        assert_eq!(
            tasks::start_returning_key(service.db(), id).await?,
            tasks::StartTaskKeyResult::Started(id.into())
        );
    }
    assert!(matches!(
        tasks::request_cancel(service.db(), "b").await?,
        tasks::CancelTaskResult::CancelRequested(key) if key == "b"
    ));

    tasks::ensure_builtin_tasks(service.db()).await?;
    tasks::recover_interrupted_tasks(service.db()).await?;
    tasks::initialize_next_runs(service.db()).await?;
    assert!(
        tasks::get_by_key(service.db(), tasks::REFRESH_LIBRARY_TASK_KEY)
            .await?
            .is_some()
    );
    for id in ["a", "b"] {
        let row = idle_task(&service, id).await?;
        assert!(row.next_run_at.is_some());
        let result = row
            .last_execution_result
            .context("missing recovery result")?;
        assert_eq!(result["Status"], "Cancelled");
    }

    let (_stop, mut shutdown) = watch::channel(false);
    timeout(
        Duration::from_secs(3),
        service.dispatch_due_tasks(&mut shutdown),
    )
    .await??;
    let claimed_key = commands.try_recv()?.task_key;
    assert!(matches!(claimed_key.as_str(), "a" | "b"));
    assert_eq!(commands.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(service.claimed_keys(), vec![claimed_key.clone()]);
    for id in ["a", "b"] {
        let row = tasks::get_by_id(service.db(), id)
            .await?
            .context("missing startup task")?;
        assert_eq!(
            row.state,
            if id == claimed_key { "Running" } else { "Idle" }
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL 18 linlang_ci_app_test database"]
async fn closed_task_receiver_prevents_database_claim() -> anyhow::Result<()> {
    let (state, service, commands, _fs_events) = task_test_state(1).await?;
    insert_startup_tasks(service.db(), &["due"]).await?;
    tasks::ensure_builtin_tasks(service.db()).await?;
    tasks::initialize_next_runs(service.db()).await?;
    drop(commands);

    let id = tasks::REFRESH_RECENT_EPISODES_TASK_ID;
    assert!(matches!(
        service.dispatch_by_id(id).await,
        Err(AppError::InternalError(_))
    ));
    idle_task(&service, id).await?;
    assert_no_claims(&state, &service).await;

    let (_stop, mut shutdown) = watch::channel(false);
    assert!(matches!(
        service.dispatch_due_tasks(&mut shutdown).await,
        Err(AppError::InternalError(_))
    ));
    assert!(idle_task(&service, "due").await?.next_run_at.is_some());
    assert_no_claims(&state, &service).await;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "Requires a disposable PostgreSQL 18 linlang_ci_app_test database"]
async fn receiver_dropped_after_reservation_prevents_claim_before_persistence() -> anyhow::Result<()>
{
    let (manual_state, manual_service, commands, _fs_events) = task_test_state(1).await?;
    tasks::ensure_builtin_tasks(manual_service.db()).await?;
    let id = tasks::REFRESH_RECENT_EPISODES_TASK_ID;
    let mut dispatch = Box::pin(manual_service.dispatch_by_id(id));
    assert!(futures_util::poll!(&mut dispatch).is_pending());
    assert_eq!(manual_service.sender().capacity(), 0);
    // An empty tracker drains on its first poll. Awaiting the zero-duration
    // timer could yield to the producer before we drop the receiver.
    assert_ne!(
        manual_service
            .wait_for_claims(Duration::ZERO)
            .now_or_never(),
        Some(true)
    );
    drop(commands);
    let manual = timeout(Duration::from_secs(3), dispatch).await?;

    let (state, service, commands, _fs_events) = task_test_state(1).await?;
    insert_startup_tasks(service.db(), &["due"]).await?;
    tasks::initialize_next_runs(service.db()).await?;
    let blocker = emby_db::begin_tx(service.db()).await?;
    let (_stop, mut shutdown) = watch::channel(false);
    let mut dispatch = Box::pin(service.dispatch_due_tasks(&mut shutdown));
    assert!(futures_util::poll!(&mut dispatch).is_pending());
    assert_eq!(service.sender().capacity(), 0);
    assert!(!service.wait_for_claims(Duration::ZERO).await);
    drop(commands);
    blocker.rollback().await?;
    let scheduled = timeout(Duration::from_secs(3), dispatch).await?;

    assert_worker_unavailable(manual, scheduled);
    let row = idle_task(&manual_service, id).await?;
    assert!(row.last_execution_result.is_none());
    assert!(!manual_state.cancel_running_task(&row.key));
    assert_no_claims(&manual_state, &manual_service).await;
    let row = idle_task(&service, "due").await?;
    assert!(row.next_run_at.is_some());
    assert!(row.last_execution_result.is_none());
    assert!(!state.cancel_running_task("due"));
    assert_no_claims(&state, &service).await;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL 18 linlang_ci_app_test database"]
async fn receiver_dropped_during_persistence_settles_committed_run() -> anyhow::Result<()> {
    let (manual_state, manual_service, commands, _fs_events) = task_test_state(1).await?;
    tasks::ensure_builtin_tasks(manual_service.db()).await?;
    let id = tasks::REFRESH_RECENT_EPISODES_TASK_ID;
    let (persisted_rx, resume_tx) = manual_service.arm_after_persist_gate();
    let producer = manual_service.clone();
    let dispatch = tokio::spawn(async move { producer.dispatch_by_id(id).await });
    timeout(Duration::from_secs(3), persisted_rx).await??;
    assert_running_task(&manual_service, id).await?;
    drop(commands);
    let _ = resume_tx.send(());
    let manual = timeout(Duration::from_secs(3), dispatch).await??;

    let (state, service, commands, _fs_events) = task_test_state(1).await?;
    insert_startup_tasks(service.db(), &["due"]).await?;
    tasks::initialize_next_runs(service.db()).await?;
    let (persisted_rx, resume_tx) = service.arm_after_persist_gate();
    let (_stop, mut shutdown) = watch::channel(false);
    let producer = service.clone();
    let dispatch = tokio::spawn(async move { producer.dispatch_due_tasks(&mut shutdown).await });
    timeout(Duration::from_secs(3), persisted_rx).await??;
    assert_running_task(&service, "due").await?;
    drop(commands);
    let _ = resume_tx.send(());
    let scheduled = timeout(Duration::from_secs(3), dispatch).await??;

    assert_worker_unavailable(manual, scheduled);
    assert_cancelled_run(&manual_state, &manual_service, id).await?;
    assert_cancelled_run(&state, &service, "due").await?;

    let (fresh_service, mut fresh_commands) = TaskService::channel(manual_state.clone(), 1);
    assert!(matches!(
        fresh_service.dispatch_by_id(id).await?,
        StartTaskResult::Started
    ));
    assert_eq!(
        fresh_commands.try_recv()?.task_key,
        tasks::REFRESH_RECENT_EPISODES_TASK_KEY
    );
    assert_running_task(&fresh_service, id).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL 18 linlang_ci_app_test database"]
async fn failed_undelivered_settlement_retains_ownership_until_recovery() -> anyhow::Result<()> {
    let (manual_state, manual_service, commands, _fs_events) = task_test_state(1).await?;
    tasks::ensure_builtin_tasks(manual_service.db()).await?;
    let id = tasks::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = tasks::REFRESH_RECENT_EPISODES_TASK_KEY;
    let (manual_ready, resume_manual) = manual_service.arm_retry_worker_gate();
    dispatch_with_failed_settlement(
        &manual_service,
        commands,
        id,
        Dispatch::Manual,
        &["transient settlement failure 1"],
    )
    .await?;

    let (state, service, commands, _fs_events) = task_test_state(1).await?;
    insert_startup_tasks(service.db(), &["due"]).await?;
    tasks::initialize_next_runs(service.db()).await?;
    let (scheduled_ready, resume_scheduled) = service.arm_retry_worker_gate();
    dispatch_with_failed_settlement(
        &service,
        commands,
        "due",
        Dispatch::Scheduled,
        &["transient scheduled settlement failure"],
    )
    .await?;

    timeout(Duration::from_secs(3), manual_ready).await??;
    timeout(Duration::from_secs(3), scheduled_ready).await??;
    for (state, service, id) in [
        (&manual_state, &manual_service, id),
        (&state, &service, "due"),
    ] {
        assert!(service.claimed_keys().is_empty());
        assert!(service.wait_for_claims(Duration::ZERO).await);
        assert!(!state.wait_for_active_jobs(Duration::ZERO).await);

        service.fail_next_settlement("transient settlement failure 2");
        assert!(matches!(
            service.settle_pending_undelivered().await,
            Err(AppError::InternalError(_))
        ));
        assert_eq!(service.pending_undelivered_count(), 1);
        assert!(!state.wait_for_active_jobs(Duration::ZERO).await);
        assert_running_task(service, id).await?;
    }

    // Hold the only connection so the retry owns the claim when it is dropped.
    let blocker = emby_db::begin_tx(manual_service.db()).await?;
    let mut retry = Box::pin(manual_service.settle_pending_undelivered());
    assert!(futures_util::poll!(&mut retry).is_pending());
    assert_eq!(manual_service.settle_pending_undelivered().await?, 0);
    assert_eq!(manual_service.pending_undelivered_count(), 1);
    assert!(
        !manual_service
            .wait_for_pending_settlements(Duration::ZERO)
            .await
    );
    drop(retry);
    assert_eq!(manual_service.pending_undelivered_count(), 1);
    assert!(!manual_state.wait_for_active_jobs(Duration::ZERO).await);
    blocker.rollback().await?;
    assert_running_task(&manual_service, id).await?;

    assert_eq!(manual_service.settle_pending_undelivered().await?, 1);
    assert!(resume_manual.send(()).is_ok());
    let row = idle_task(&manual_service, id).await?;
    let result = row
        .last_execution_result
        .context("missing manual cancellation")?;
    assert_eq!(result["Status"], "Cancelled");
    assert_eq!(
        result["ErrorMessage"],
        "Scheduled task worker is unavailable"
    );
    assert_eq!(manual_service.pending_undelivered_count(), 0);
    assert!(!manual_state.cancel_running_task(key));
    assert_no_claims(&manual_state, &manual_service).await;
    let (fresh_service, mut fresh_commands) = TaskService::channel(manual_state.clone(), 1);
    assert!(matches!(
        fresh_service.dispatch_by_id(id).await?,
        StartTaskResult::Started
    ));
    assert_eq!(fresh_commands.try_recv()?.task_key, key);
    assert_running_task(&fresh_service, id).await?;

    // A user cancellation received while recovery is pending takes precedence.
    assert!(state.cancel_running_task("due"));
    assert_eq!(service.settle_pending_undelivered().await?, 1);
    assert!(resume_scheduled.send(()).is_ok());
    let row = idle_task(&service, "due").await?;
    let result = row
        .last_execution_result
        .context("missing scheduled cancellation")?;
    assert_eq!(result["Status"], "Cancelled");
    assert!(result.get("ErrorMessage").is_none());
    assert_eq!(service.pending_undelivered_count(), 0);
    assert!(!state.cancel_running_task("due"));
    assert_no_claims(&state, &service).await;

    let (fresh_service, mut fresh_commands) = TaskService::channel(state.clone(), 1);
    tasks::initialize_next_runs(fresh_service.db()).await?;
    let (_stop, mut shutdown) = watch::channel(false);
    fresh_service.dispatch_due_tasks(&mut shutdown).await?;
    assert_eq!(fresh_commands.try_recv()?.task_key, "due");
    assert_running_task(&fresh_service, "due").await?;
    Ok(())
}

enum Dispatch {
    Manual,
    Scheduled,
}

async fn dispatch_with_failed_settlement(
    service: &TaskService,
    commands: mpsc::Receiver<TaskCommand>,
    id: &'static str,
    path: Dispatch,
    failures: &[&str],
) -> anyhow::Result<()> {
    let (persisted_rx, resume_tx) = service.arm_after_persist_gate();
    for &message in failures {
        service.fail_next_settlement(message);
    }
    let producer = service.clone();
    let dispatch = tokio::spawn(async move {
        match path {
            Dispatch::Manual => producer.dispatch_by_id(id).await.map(|_| ()),
            Dispatch::Scheduled => {
                let (_stop, mut shutdown) = watch::channel(false);
                producer.dispatch_due_tasks(&mut shutdown).await
            }
        }
    });
    timeout(Duration::from_secs(3), persisted_rx).await??;
    assert_running_task(service, id).await?;
    drop(commands);
    let _ = resume_tx.send(());
    let result = timeout(Duration::from_secs(3), dispatch).await??;
    assert!(matches!(result, Err(AppError::InternalError(_))));
    assert_running_task(service, id).await?;
    assert_eq!(service.pending_undelivered_count(), 1);
    Ok(())
}

async fn assert_automatic_recovery(
    state: &AppState,
    service: &TaskService,
    id: &str,
) -> anyhow::Result<()> {
    assert!(
        state.wait_for_active_jobs(Duration::from_millis(600)).await,
        "operational background retry did not recover undelivered run automatically for {id}"
    );
    assert!(service.wait_for_pending_settlements(Duration::ZERO).await);
    assert_eq!(service.pending_undelivered_count(), 0);
    let row = idle_task(service, id).await?;
    let result = row
        .last_execution_result
        .context("missing automatic cancellation result")?;
    assert_eq!(result["Status"], "Cancelled");
    assert_eq!(
        result["ErrorMessage"],
        "Scheduled task worker is unavailable"
    );
    assert!(!state.cancel_running_task(&row.key));
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL 18 linlang_ci_app_test database"]
async fn operational_retry_recovers_undelivered_run_without_manual_call() -> anyhow::Result<()> {
    let failures = ["transient db outage 1", "transient db outage 2"];
    let (state, service, commands, _fs_events) = task_test_state(1).await?;
    tasks::ensure_builtin_tasks(service.db()).await?;
    let id = tasks::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = tasks::REFRESH_RECENT_EPISODES_TASK_KEY;
    dispatch_with_failed_settlement(&service, commands, id, Dispatch::Manual, &failures).await?;
    assert_automatic_recovery(&state, &service, id).await?;
    let (fresh_service, mut fresh_commands) = TaskService::channel(state.clone(), 1);
    assert!(matches!(
        fresh_service.dispatch_by_id(id).await?,
        StartTaskResult::Started
    ));
    assert_eq!(fresh_commands.try_recv()?.task_key, key);
    assert_running_task(&fresh_service, id).await?;

    let (state, service, commands, _fs_events) = task_test_state(1).await?;
    insert_startup_tasks(service.db(), &["due"]).await?;
    tasks::initialize_next_runs(service.db()).await?;
    dispatch_with_failed_settlement(&service, commands, "due", Dispatch::Scheduled, &failures)
        .await?;
    assert_automatic_recovery(&state, &service, "due").await?;
    let (fresh_service, mut fresh_commands) = TaskService::channel(state.clone(), 1);
    tasks::initialize_next_runs(fresh_service.db()).await?;
    let (_stop, mut shutdown) = watch::channel(false);
    fresh_service.dispatch_due_tasks(&mut shutdown).await?;
    assert_eq!(fresh_commands.try_recv()?.task_key, "due");
    assert_running_task(&fresh_service, "due").await?;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL 18 linlang_ci_app_test database"]
async fn stale_settlement_retry_does_not_cancel_newer_run() -> anyhow::Result<()> {
    let (state, stale_service, commands, _fs_events) = task_test_state(1).await?;
    tasks::ensure_builtin_tasks(stale_service.db()).await?;
    let id = tasks::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = tasks::REFRESH_RECENT_EPISODES_TASK_KEY;
    let (retry_ready, resume_retry) = stale_service.arm_retry_worker_gate();
    dispatch_with_failed_settlement(
        &stale_service,
        commands,
        id,
        Dispatch::Manual,
        &["ack lost after commit"],
    )
    .await?;
    timeout(Duration::from_secs(3), retry_ready).await??;

    // Simulate a committed cancellation whose acknowledgement never reached the service.
    tasks::finish_cancelled_by_key(stale_service.db(), key, Some("committed before ack lost"))
        .await?
        .context("missing run 1 cancellation")?;
    idle_task(&stale_service, id).await?;

    let (fresh_service, mut fresh_commands) = TaskService::channel(state.clone(), 1);
    assert!(matches!(
        fresh_service.dispatch_by_id(id).await?,
        StartTaskResult::Started
    ));
    assert_eq!(fresh_commands.try_recv()?.task_key, key);
    let row = tasks::get_by_id(fresh_service.db(), id)
        .await?
        .context("missing run 2")?;
    assert_eq!(row.state, "Running");
    let run2_started_at = row.started_at.context("missing run 2 started_at")?;

    assert_eq!(stale_service.pending_undelivered_count(), 1);
    assert!(resume_retry.send(()).is_ok());
    assert!(
        stale_service
            .wait_for_pending_settlements(Duration::from_secs(3))
            .await
    );
    assert_eq!(stale_service.pending_undelivered_count(), 0);
    let row = tasks::get_by_id(fresh_service.db(), id)
        .await?
        .context("missing run 2 after stale retry")?;
    assert_eq!(row.state, "Running", "stale retry cancelled run 2");
    assert_eq!(row.started_at, Some(run2_started_at));
    assert_eq!(fresh_service.claimed_keys(), vec![key.to_owned()]);
    assert!(!state.wait_for_active_jobs(Duration::ZERO).await);
    assert!(state.cancel_running_task(key));
    let claim = fresh_service
        .take_claimed(key)
        .context("missing run 2 claim")?;
    assert_eq!(*claim.cancel_rx.borrow(), Some(CancelReason::UserRequested));
    drop(claim);
    assert!(state.wait_for_active_jobs(Duration::ZERO).await);
    assert!(!state.cancel_running_task(key));
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL 18 linlang_ci_app_test database"]
async fn late_failed_settlement_does_not_overwrite_newer_pending_run() -> anyhow::Result<()> {
    let (state, service, commands, _fs_events) = task_test_state(2).await?;
    let id = tasks::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = tasks::REFRESH_RECENT_EPISODES_TASK_KEY;
    let limit = Duration::from_secs(3);
    let (persisted, resume_first) = service.arm_after_persist_gate();
    let first = service.clone();
    let first = tokio::spawn(async move { first.dispatch_by_id(id).await });
    timeout(limit, persisted).await??;
    let t1 = assert_running_task(&service, id).await?;

    // Both permits and final acceptance checks must precede receiver closure.
    let (accepted, resume_second) = service.arm_before_start_gate();
    let second = service.clone();
    let second = tokio::spawn(async move { second.dispatch_by_id(id).await });
    timeout(limit, accepted).await??;
    assert_eq!(service.sender().capacity(), 0);
    drop(commands);

    let (committed, lose_ack) = service.arm_lost_ack_gate();
    let (retry_ready, resume_retry) = service.arm_retry_worker_gate();
    assert!(resume_first.send(()).is_ok());
    timeout(limit, committed).await??;
    let result = idle_task(&service, id)
        .await?
        .last_execution_result
        .context("missing run 1 cancellation")?;
    assert_eq!(result["Status"], "Cancelled");
    assert_eq!(result["StartTimeUtc"], json!(t1));

    service.fail_next_settlement("run 2 cancellation failed before commit");
    assert!(resume_second.send(()).is_ok());
    let second = timeout(limit, second).await??;
    assert!(matches!(second, Err(AppError::InternalError(_))));
    timeout(limit, retry_ready).await??;
    let t2 = assert_running_task(&service, id).await?;
    assert!(t2 > t1);
    assert!(service.has_pending_run(key, t2));

    assert!(lose_ack.send(()).is_ok());
    let first = timeout(limit, first).await??;
    assert!(matches!(first, Err(AppError::InternalError(_))));
    assert_eq!(assert_running_task(&service, id).await?, t2);
    assert!(service.has_pending_run(key, t1));
    assert_eq!(
        service.pending_undelivered_count(),
        2,
        "run 1's late error displaced run 2's pending settlement"
    );
    assert!(service.has_pending_run(key, t2));
    assert!(!state.wait_for_active_jobs(Duration::ZERO).await);
    assert!(state.cancel_running_task(key));

    assert!(resume_retry.send(()).is_ok());
    assert!(service.wait_for_pending_settlements(limit).await);
    assert_eq!(service.pending_undelivered_count(), 0);
    let result = idle_task(&service, id)
        .await?
        .last_execution_result
        .context("missing run 2 cancellation")?;
    assert_eq!(result["StartTimeUtc"], json!(t2));
    assert_eq!(result["Status"], "Cancelled");
    assert!(result.get("ErrorMessage").is_none());
    assert!(!state.cancel_running_task(key));
    assert_no_claims(&state, &service).await;

    let (fresh_service, mut fresh_commands) = TaskService::channel(state, 1);
    assert!(matches!(
        fresh_service.dispatch_by_id(id).await?,
        StartTaskResult::Started
    ));
    assert_eq!(fresh_commands.try_recv()?.task_key, key);
    assert!(assert_running_task(&fresh_service, id).await? > t2);
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL 18 linlang_ci_app_test database"]
async fn dropped_manual_dispatch_after_reservation_completes_claim_and_handoff()
-> anyhow::Result<()> {
    let (state, service, mut commands, _fs_events) = task_test_state(1).await?;
    tasks::ensure_builtin_tasks(service.db()).await?;
    let id = tasks::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = tasks::REFRESH_RECENT_EPISODES_TASK_KEY;
    let blocker = emby_db::begin_tx(service.db()).await?;
    let mut dispatch = Box::pin(service.dispatch_by_id(id));
    assert!(futures_util::poll!(&mut dispatch).is_pending());
    assert_eq!(service.sender().capacity(), 0);
    assert!(!service.wait_for_claims(Duration::ZERO).await);
    assert_eq!(commands.try_recv(), Err(TryRecvError::Empty));

    tokio::task::yield_now().await;
    assert!(futures_util::poll!(&mut dispatch).is_pending());
    assert!(!service.wait_for_claims(Duration::ZERO).await);
    drop(dispatch);
    assert!(!service.wait_for_claims(Duration::ZERO).await);
    assert_eq!(service.sender().capacity(), 0);
    blocker.rollback().await?;
    assert!(service.wait_for_claims(Duration::from_secs(3)).await);

    assert_eq!(commands.try_recv()?.task_key, key);
    assert_eq!(commands.try_recv(), Err(TryRecvError::Empty));
    assert_running_task(&service, id).await?;
    assert_eq!(service.claimed_keys(), vec![key.to_owned()]);
    assert!(!state.wait_for_active_jobs(Duration::ZERO).await);
    assert!(state.cancel_running_task(key));
    let claim = service.take_claimed(key).context("missing claim")?;
    assert_eq!(*claim.cancel_rx.borrow(), Some(CancelReason::UserRequested));
    drop(claim);
    assert!(!state.cancel_running_task(key));
    assert_no_claims(&state, &service).await;
    assert_eq!(service.sender().capacity(), 1);
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL 18 linlang_ci_app_test database"]
async fn stopped_scheduler_skips_the_claim_query() -> anyhow::Result<()> {
    let (state, service, mut commands, _fs_events) = task_test_state(1).await?;
    insert_startup_tasks(service.db(), &["due"]).await?;
    tasks::initialize_next_runs(service.db()).await?;

    for shutdown_requested in [true, false] {
        if !shutdown_requested {
            service.stop_accepting();
        }
        let (_stop, mut shutdown) = watch::channel(shutdown_requested);
        service.dispatch_due_tasks(&mut shutdown).await?;
        assert!(idle_task(&service, "due").await?.next_run_at.is_some());
        assert_eq!(commands.try_recv(), Err(TryRecvError::Empty));
        assert_no_claims(&state, &service).await;
    }

    assert!(matches!(
        service.dispatch_by_id("due").await,
        Err(AppError::ServiceUnavailable(msg)) if msg == "Server is shutting down"
    ));
    assert!(idle_task(&service, "due").await?.next_run_at.is_some());
    assert_eq!(commands.try_recv(), Err(TryRecvError::Empty));
    assert_no_claims(&state, &service).await;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL 18 linlang_ci_app_test database"]
async fn claim_handoff_keeps_cancellation_and_active_registration_alive() -> anyhow::Result<()> {
    let (state, service, mut commands, _fs_events) = task_test_state(1).await?;
    assert!(matches!(
        service
            .dispatch_by_id(tasks::REFRESH_RECENT_EPISODES_TASK_ID)
            .await?,
        StartTaskResult::Started
    ));
    assert_eq!(service.settle_pending_undelivered().await?, 0);
    let key = commands.try_recv()?.task_key;
    assert_eq!(key, tasks::REFRESH_RECENT_EPISODES_TASK_KEY);
    assert!(!state.wait_for_active_jobs(Duration::ZERO).await);
    assert!(service.wait_for_claims(Duration::ZERO).await);
    assert!(state.cancel_running_task(&key));

    let claim = service.take_claimed(&key).context("missing claim")?;
    assert!(service.take_claimed(&key).is_none());
    assert!(!state.wait_for_active_jobs(Duration::ZERO).await);
    assert_eq!(*claim.cancel_rx.borrow(), Some(CancelReason::UserRequested));
    assert!(state.cancel_running_task(&key));

    drop(claim);
    assert!(!state.cancel_running_task(&key));
    assert!(state.wait_for_active_jobs(Duration::ZERO).await);
    Ok(())
}
