use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context;
use emby_core::error::AppError;
use emby_core::jobs::CancelReason;
use emby_core::state::{AppState, FsEvent, FsEventKind};
use emby_db::repo::tasks;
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
