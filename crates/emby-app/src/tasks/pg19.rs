use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::error::{AppError, AppResult};
use crate::runtime::ServiceFactory;
use anyhow::Context;
use chrono::{DateTime, SubsecRound, Utc};
use emby_core::concurrency::lock_unpoisoned;
use emby_core::jobs::CancelReason;
use emby_core::webhook::{TaskWebhookKind, WebhookEvent};
use emby_core::{state::FsEvent, state::FsEventKind};
use emby_db::repo::tasks;
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, coop};
use tokio::time::timeout;

use super::tests::{settlement_sqlstate, task_test_config};
use super::{
    BackgroundTaskHooks, ScanHandle, StartTaskResult, TaskCommand, TaskService, TaskSupervisor,
};
use crate::scrobble::ScrobbleState;

async fn task_app_state() -> anyhow::Result<(ServiceFactory, mpsc::Receiver<FsEvent>)> {
    let url = std::env::var("TEST_DATABASE_URL")?;
    let pool = emby_db::pool::scheduled_task_test_pool(&url).await?;
    super::ensure_builtin_tasks(&pool).await?;
    let config = task_test_config(url);
    let (fs_tx, fs_events) = mpsc::channel(1);
    let (state, _, _) = ServiceFactory::new(pool, config, fs_tx);
    Ok((state, fs_events))
}

async fn task_test_state(
    task_capacity: usize,
) -> anyhow::Result<(
    ServiceFactory,
    TaskService,
    mpsc::Receiver<TaskCommand>,
    mpsc::Receiver<FsEvent>,
)> {
    let (state, fs_events) = task_app_state().await?;
    let (service, commands) = TaskService::channel(state.task_context(), task_capacity);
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

// Exercise the same private session and public pool constructors as the task
// tests. Both require the exact, disposable app database.
#[tokio::test]
#[ignore = "requires disposable linlang_ci_app_test PostgreSQL"]
async fn scheduled_task_test_pool_creates_isolated_session_temp_table() -> anyhow::Result<()> {
    let url = std::env::var("TEST_DATABASE_URL")?;
    let first = emby_db::pool::scheduled_task_test_pool(&url).await?;
    let second = emby_db::pool::scheduled_task_test_pool(&url).await?;
    let public = emby_db::pool::scheduled_task_multi_conn_test_pool(&url, 1).await?;
    const KEY: &str = "private-session-startup-task";
    insert_startup_tasks(&first, &[KEY]).await?;
    let task = tasks::get_by_id(&first, KEY)
        .await?
        .context("missing private task")?;
    assert_eq!(task.key, KEY);
    assert!(tasks::get_by_id(&second, KEY).await?.is_none());
    assert!(tasks::get_by_id(&public, KEY).await?.is_none());
    first.close().await;
    second.close().await;
    public.close().await;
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

fn daily_at_two() -> Value {
    json!([{"Type": "DailyTrigger", "TimeOfDayTicks": 72_000_000_000_i64}])
}

fn limited_twelve_hour_interval() -> Value {
    json!([{
        "Type": "IntervalTrigger",
        "IntervalTicks": 432_000_000_000_i64,
        "MaxRuntimeTicks": 36_000_000_000_i64
    }])
}

async fn commit_catch_up_toggle(
    service: &TaskService,
    enabled: bool,
) -> anyhow::Result<tasks::ScheduledTaskRow> {
    let tx = emby_db::begin_tx(service.db()).await?;
    super::sync_catch_up_default_trigger_tx(&tx, enabled).await?;
    tx.commit().await?;
    tasks::get_by_id(service.db(), super::REFRESH_RECENT_EPISODES_TASK_ID)
        .await?
        .context("missing catch-up task after toggle")
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn prune_fails_on_corrupt_retention_and_skips_disabled_retention() -> anyhow::Result<()> {
    use super::{CLEAN_PLAYBACK_REPORTING_TASK_KEY, execution::prune_playback_history};
    use emby_core::playback_reporting::PLAYBACK_REPORTING_SETTING_KEY;
    use emby_db::repo::{playback_reporting as history, settings};

    let (state, _events) = task_app_state().await?;
    let started_at = Utc::now() - chrono::Duration::days(120);
    let old_play = history::NewPlaybackActivity {
        started_at,
        updated_at: started_at,
        user_id: None,
        user_id_raw: "user".into(),
        user_name_snapshot: "User".into(),
        item_id: None,
        entity_id: None,
        series_id: None,
        series_name: None,
        item_type: "Movie".into(),
        item_name: "Keep".into(),
        playback_method: "DirectPlay".into(),
        transcode_reasons: String::new(),
        client_name: String::new(),
        device_id: String::new(),
        device_name: String::new(),
        remote_address: String::new(),
        play_duration_secs: 120,
        pause_duration_secs: 0,
    };
    let id = history::insert_activity(&state.db, &old_play).await?;
    let task_row = tasks::get_by_key(&state.db, CLEAN_PLAYBACK_REPORTING_TASK_KEY)
        .await?
        .context("missing clean playback reporting task")?;
    let tasks::StartTaskRunResult::Started(run) =
        tasks::start_returning_run(&state.db, &task_row.id).await?
    else {
        anyhow::bail!("expected clean playback reporting task to start");
    };
    let key = PLAYBACK_REPORTING_SETTING_KEY;
    for raw in [
        r#"{"RetentionDays":0,"Enabled":"#,
        "{}",
        r#"{"retention_days":0}"#,
        r#"{"RetentionDay":0}"#,
        r#"{"RetentionDays":90,"Unknown":0}"#,
    ] {
        settings::set(&state.db, key, raw).await?;
        let result = prune_playback_history(&state.task_context(), &run).await;
        assert!(matches!(result, Err(error) if error.contains("Malformed persisted playback")));
        assert_eq!(settings::get(&state.db, key).await?.as_deref(), Some(raw));
    }
    settings::set(&state.db, key, r#"{"RetentionDays":0}"#).await?;
    assert!(
        prune_playback_history(&state.task_context(), &run)
            .await
            .is_ok()
    );
    // The same old play survived both failed and disabled pruning.
    assert!(history::delete_activity(&state.db, id).await?);

    settings::apply_batch(&state.db, &[(key, None)]).await?;
    let expired = history::insert_activity(&state.db, &old_play).await?;
    prune_playback_history(&state.task_context(), &run)
        .await
        .map_err(anyhow::Error::msg)?;
    assert!(!history::delete_activity(&state.db, expired).await?);
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn corrupt_cover_settings_block_patches_and_rendered_tag_writeback() -> anyhow::Result<()> {
    use crate::cover_generator::{
        COVER_GENERATOR_SETTING_KEY, CoverAction, CoverGeneratorConfig, CoverTargetKind,
        TargetDescriptor, TargetSource, apply_rendered_cover, load_config, update_config,
    };
    use emby_cover_render::RenderedCover;
    use emby_db::{models::LibraryRow, repo::settings};
    use emby_dto::admin::UpdateCoverGeneratorConfigRequest;

    let (state, _events) = task_app_state().await?;
    let state = state.image_store();
    let key = COVER_GENERATOR_SETTING_KEY;
    assert_eq!(load_config(&state).await?, CoverGeneratorConfig::default());
    let patch = UpdateCoverGeneratorConfigRequest {
        respect_manual_covers: Some(false),
        ..Default::default()
    };
    let descriptor = TargetDescriptor {
        target_key: "library:7".into(),
        kind: CoverTargetKind::Library,
        target_id: 7,
        name: "Movies".into(),
        collection_type: Some("movies".into()),
        is_virtual: false,
        source: TargetSource::PhysicalLibrary(LibraryRow {
            kind: "physical".into(),
            external_list_id: None,
            id: 7,
            name: "Movies".into(),
            r#type: "movies".into(),
            paths: serde_json::json!([]),
            options: serde_json::json!({}),
            created_at: Utc::now(),
            last_scan_at: None,
        }),
    };
    for raw in [
        r#"{"ExcludedTargetKeys":["library:7"],"Targets":"#,
        r#"{"ExcludedTargetKeys":["library:7","library:broken"]}"#,
        r#"{"Targets":{"library:broken":{"Title":"Keep"}}}"#,
        r#"{"ExcludedTargetKey":["library:7"]}"#,
        r#"{"Targets":{"library:7":{"Unknown":"Keep"}}}"#,
        r#"{"Targets":{"library:7":{"PinnedItemIds":[-1]}}}"#,
    ] {
        settings::set(&state.db, key, raw).await?;
        assert!(matches!(
            update_config(&state, patch.clone()).await,
            Err(AppError::InternalError(_))
        ));
        assert_eq!(settings::get(&state.db, key).await?.as_deref(), Some(raw));
        // Image validation would reject these bytes. Persisted settings must fail first.
        let rendered = RenderedCover {
            bytes: vec![],
            content_type: "image/jpeg",
            width: 1,
            height: 1,
            palette_hex: String::new(),
            decoded_poster_indices: vec![],
        };
        let result =
            apply_rendered_cover(&state, &descriptor, rendered, CoverAction::Generate(None)).await;
        assert!(
            matches!(result, Err(AppError::InternalError(msg)) if msg.contains("cover generator"))
        );
        assert_eq!(settings::get(&state.db, key).await?.as_deref(), Some(raw));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn corrupt_enhancements_preserve_managed_schedule_and_runtime() -> anyhow::Result<()> {
    use crate::enhancements::apply_enhancements_update;
    use crate::runtime::ENHANCEMENTS_SETTING_KEY;
    use emby_db::repo::settings;

    let (state, service, _commands, _events) = task_test_state(1).await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = ENHANCEMENTS_SETTING_KEY;
    assert!(settings::get(&state.db, key).await?.is_none());
    let enable = json!({"EnableEpisodeCatchUp": true});
    apply_enhancements_update(&state.enhancements(), &service, Some(enable), vec![]).await?;
    let patch = json!({"MediaInfoConcurrency": 8});
    let saved =
        apply_enhancements_update(&state.enhancements(), &service, Some(patch.clone()), vec![])
            .await?;
    assert!(saved.global.enable_episode_catch_up);
    assert_eq!(saved.global.media_info_concurrency, 8);
    let before = idle_task(&service, id).await?;
    assert_eq!(
        before.triggers,
        super::triggers::managed_catch_up_triggers()
    );

    for raw in [
        r#"{"EnableEpisodeCatchUp":true,"#,
        r#"{"enableEpisodeCatchUp":true}"#,
        r#"{"EnableEpisodeCatchup":true}"#,
        r#"{"EnableEpisodeCatchUp":true,"Unexpected":false}"#,
        r#"{"MarkerDetectionConcurrency":5}"#,
    ] {
        settings::set(&state.db, key, raw).await?;
        let result =
            apply_enhancements_update(&state.enhancements(), &service, Some(patch.clone()), vec![])
                .await;
        assert!(matches!(result, Err(AppError::InternalError(_))));
        assert_eq!(settings::get(&state.db, key).await?.as_deref(), Some(raw));
        let live = state.runtime_config.read().await.enhancements.clone();
        assert_eq!(
            serde_json::to_value(live)?,
            serde_json::to_value(&saved.global)?
        );
        let after = idle_task(&service, id).await?;
        assert_eq!(after.triggers, before.triggers);
        assert_eq!(after.next_run_at, before.next_run_at);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn enhancement_save_rolls_back_when_catch_up_definition_is_missing() -> anyhow::Result<()> {
    use crate::enhancements::apply_enhancements_update;
    use crate::runtime::ENHANCEMENTS_SETTING_KEY;
    use emby_db::repo::settings;

    let (state, service, _commands, _events) = task_test_state(1).await?;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    tasks::delete_by_keys(&state.db, &[key]).await?;
    let patch = json!({"EnableEpisodeCatchUp": true});
    let result =
        apply_enhancements_update(&state.enhancements(), &service, Some(patch), vec![]).await;
    assert!(matches!(result, Err(AppError::InternalError(msg)) if msg.contains(key)));
    assert!(tasks::get_by_key(&state.db, key).await?.is_none());
    assert!(
        settings::get(&state.db, ENHANCEMENTS_SETTING_KEY)
            .await?
            .is_none()
    );
    assert!(
        !state
            .runtime_config
            .read()
            .await
            .enhancements
            .enable_episode_catch_up
    );
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn managed_catch_up_toggle_preserves_custom_daily_and_interval_triggers() -> anyhow::Result<()>
{
    let (_state, service, _commands, _fs_events) = task_test_state(1).await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let initial = idle_task(&service, id).await?;
    assert_eq!(initial.triggers, json!([]));
    assert_eq!(initial.next_run_at, None);

    let interval = chrono::Duration::hours(12);
    let earliest = (Utc::now() + interval).trunc_subsecs(6);
    let enabled = commit_catch_up_toggle(&service, true).await?;
    assert_eq!(
        enabled.triggers,
        super::triggers::managed_catch_up_triggers()
    );
    let next = enabled.next_run_at.context("missing managed next run")?;
    assert!((earliest..=Utc::now() + interval).contains(&next));

    let tx = emby_db::begin_tx(service.db()).await?;
    super::sync_catch_up_default_trigger_tx(&tx, false).await?;
    tx.rollback().await?;
    let restored = idle_task(&service, id).await?;
    assert_eq!(restored.triggers, enabled.triggers);
    assert_eq!(restored.next_run_at, enabled.next_run_at);

    let disabled = commit_catch_up_toggle(&service, false).await?;
    assert_eq!(disabled.triggers, json!([]));
    assert_eq!(disabled.next_run_at, None);

    // A distinct deadline detects a rewrite even if the trigger JSON stays the same.
    let custom_next = Some("2099-07-29T02:00:00Z".parse::<DateTime<Utc>>()?);
    for custom in [daily_at_two(), limited_twelve_hour_interval()] {
        assert!(tasks::set_schedule(service.db(), id, custom.clone(), custom_next).await?);
        for enabled in [true, false] {
            let row = commit_catch_up_toggle(&service, enabled).await?;
            assert_eq!(row.triggers, custom);
            assert_eq!(row.next_run_at, custom_next);
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn managed_catch_up_toggle_does_not_reschedule_running_task() -> anyhow::Result<()> {
    let (_state, service, _commands, _fs_events) = task_test_state(1).await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    assert_eq!(
        tasks::start_returning_key(service.db(), id).await?,
        tasks::StartTaskKeyResult::Started(key.into())
    );
    let started = assert_running_task(&service, id).await?;
    let managed = super::triggers::managed_catch_up_triggers();
    for (enabled, expected) in [(true, managed.clone()), (false, json!([])), (true, managed)] {
        let row = commit_catch_up_toggle(&service, enabled).await?;
        assert_eq!(row.state, "Running");
        assert_eq!(row.started_at, Some(started));
        assert_eq!(row.triggers, expected);
        assert_eq!(row.next_run_at, None);
    }

    let completion = super::finish_by_key(service.db(), key, None)
        .await?
        .context("missing catch-up completion")?;
    assert_eq!(completion.status, super::TaskCompletionStatus::Completed);
    let row = idle_task(&service, id).await?;
    let result = row
        .last_execution_result
        .context("missing catch-up result")?;
    let end: DateTime<Utc> = serde_json::from_value(result["EndTimeUtc"].clone())?;
    assert_eq!(
        row.next_run_at,
        Some((end + chrono::Duration::hours(12)).trunc_subsecs(6))
    );
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn builtin_reinitialization_never_overwrites_custom_schedule() -> anyhow::Result<()> {
    let (_state, service, _commands, _fs_events) = task_test_state(1).await?;
    super::initialize_scheduled_tasks(service.db()).await?;
    let builtins = service.list(None, None).await?;
    assert_eq!(builtins.len(), 11);
    assert!(service.list(None, Some(false)).await?.is_empty());

    let daily_next = "2099-07-29T02:00:00Z".parse::<DateTime<Utc>>()?;
    let custom = [
        (
            super::REFRESH_LIBRARY_TASK_KEY,
            daily_at_two(),
            Some(daily_next),
        ),
        (
            super::REFRESH_EXTERNAL_LISTS_TASK_KEY,
            limited_twelve_hour_interval(),
            Some(daily_next + chrono::Duration::hours(12)),
        ),
        (super::CLEAN_PLAYBACK_REPORTING_TASK_KEY, json!([]), None),
    ];
    for (key, triggers, next) in &custom {
        let task = builtins
            .iter()
            .find(|task| task.key == *key)
            .with_context(|| format!("missing built-in task {key}"))?;
        assert!(tasks::set_schedule(service.db(), &task.id, triggers.clone(), *next).await?);
        let wake = service.schedule_changes().notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        assert!(service.update_triggers(&task.id, triggers.clone()).await?);
        assert!(
            wake.now_or_never().is_some(),
            "explicit replay must resume a paused scheduler"
        );
        assert_eq!(
            service
                .get(&task.id)
                .await?
                .context("missing replayed task")?
                .next_run_at,
            *next
        );
    }

    super::ensure_builtin_tasks(service.db()).await?;
    super::initialize_scheduled_tasks(service.db()).await?;
    let reloaded = service.list(None, None).await?;
    assert_eq!(reloaded.len(), 11);
    for (key, triggers, next) in custom {
        let task = reloaded
            .iter()
            .find(|task| task.key == key)
            .with_context(|| format!("missing reinitialized task {key}"))?;
        assert_eq!(task.triggers, triggers, "{key}");
        assert_eq!(task.next_run_at, next, "{key}");
    }
    assert_corrupt_schedule_rejected_and_repairable(&service, &reloaded[0].id).await?;
    Ok(())
}

async fn assert_invalid_trigger_edit_is_atomic(
    service: &TaskService,
    id: &str,
    broken: &Value,
) -> anyhow::Result<()> {
    let previous = service.get(id).await?.context("missing task")?;
    assert!(matches!(
        service.update_triggers(id, broken.clone()).await,
        Err(AppError::ValidationError(_))
    ));
    assert!(
        !service
            .update_triggers("missing-task", broken.clone())
            .await?
    );
    let row = service
        .get(id)
        .await?
        .context("missing task after invalid update")?;
    assert_eq!(row.triggers, previous.triggers);
    assert_eq!(row.next_run_at, previous.next_run_at);

    Ok(())
}

async fn assert_corrupt_schedule_rejected_and_repairable(
    service: &TaskService,
    id: &str,
) -> anyhow::Result<()> {
    let broken =
        json!([{"Type": "StartupTrigger"}, {"Type": "IntervalTrigger", "IntervalTicks": -10}]);
    assert_invalid_trigger_edit_is_atomic(service, id, &broken).await?;

    let due = Utc::now().trunc_subsecs(6);
    assert!(tasks::set_schedule(service.db(), id, broken.clone(), Some(due)).await?);
    assert!(service.get(id).await.is_err());
    assert!(service.list(None, None).await.is_err());
    assert!(
        super::initialize_scheduled_tasks(service.db())
            .await
            .is_err()
    );
    let stored = tasks::get_by_id(service.db(), id)
        .await?
        .context("missing corrupted task")?;
    assert_eq!(stored.triggers, broken);
    assert_eq!(stored.next_run_at, Some(due));
    assert!(service.update_triggers(id, json!([])).await?);
    let repaired = service.get(id).await?.context("missing repaired task")?;
    assert_eq!(repaired.triggers, json!([]));
    assert_eq!(repaired.next_run_at, None);

    assert_active_schedule_can_be_repaired(service, id, broken).await
}

async fn assert_active_schedule_can_be_repaired(
    service: &TaskService,
    id: &str,
    broken: serde_json::Value,
) -> anyhow::Result<()> {
    let previous = service.get(id).await?.context("missing repaired task")?;
    let tasks::StartTaskRunResult::Started(run) =
        tasks::start_returning_run(service.db(), id).await?
    else {
        anyhow::bail!("repaired task did not start");
    };
    assert!(tasks::set_schedule(service.db(), id, broken, None).await?);
    assert!(
        super::finish_by_key(service.db(), &run.key, None)
            .await
            .is_err()
    );
    assert!(
        super::initialize_scheduled_tasks(service.db())
            .await
            .is_err()
    );
    let active = tasks::get_by_id(service.db(), id)
        .await?
        .context("missing active task")?;
    assert_eq!(active.state, "Running");
    assert_eq!(active.started_at, Some(run.started_at));
    assert_eq!(active.last_execution_result, previous.last_execution_result);
    assert!(service.update_triggers(id, json!([])).await?);
    super::finish_by_key(service.db(), &run.key, None)
        .await?
        .context("repaired run did not finish")?;
    Ok(())
}

async fn assert_no_claims(state: &ServiceFactory, service: &TaskService) {
    assert!(service.claimed_keys().is_empty());
    assert!(service.wait_for_claims(Duration::ZERO).await);
    assert!(state.jobs.wait_for_active_jobs(Duration::ZERO).await);
}

async fn assert_running_task(service: &TaskService, id: &str) -> anyhow::Result<DateTime<Utc>> {
    let row = tasks::get_by_id(service.db(), id)
        .await?
        .with_context(|| format!("missing task {id}"))?;
    assert_eq!(row.state, "Running", "task {id}");
    row.started_at
        .with_context(|| format!("missing start time for task {id}"))
}

async fn is_run_cancelling(
    service: &TaskService,
    key: &str,
    started_at: DateTime<Utc>,
) -> anyhow::Result<bool> {
    Ok(tasks::is_run_cancelling_or_superseded(
        service.db(),
        &tasks::ClaimedTaskRun {
            key: key.to_owned(),
            started_at,
        },
    )
    .await?)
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
    state: &ServiceFactory,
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
    assert!(!state.jobs.cancel_running_task(&row.key));
    assert_no_claims(state, service).await;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn dropped_manual_dispatch_on_full_task_queue_leaves_task_idle() -> anyhow::Result<()> {
    let (state, service, mut commands, _fs_events) = task_test_state(1).await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;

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
        assert!(!state.jobs.cancel_running_task(&row.key));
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
        tasks::StartTaskKeyResult::Started(super::REFRESH_RECENT_EPISODES_TASK_KEY.into())
    );
    assert!(matches!(
        service.dispatch_by_id(id).await?,
        StartTaskResult::NotIdle
    ));
    assert_eq!(service.sender().capacity(), 1);
    assert!(
        !state
            .jobs
            .cancel_running_task(super::REFRESH_RECENT_EPISODES_TASK_KEY)
    );
    assert_no_claims(&state, &service).await;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn full_fs_queue_does_not_block_non_scan_task_dispatch() -> anyhow::Result<()> {
    let (state, service, mut commands, mut fs_events) = task_test_state(1).await?;
    state.indexing.fs_event_tx.try_send(FsEvent {
        library_id: None,
        path: PathBuf::from("/"),
        kind: FsEventKind::ManualRefresh,
    })?;
    assert_eq!(state.indexing.fs_event_tx.capacity(), 0);

    let result = timeout(
        Duration::from_secs(3),
        service.dispatch_by_id(super::REFRESH_RECENT_EPISODES_TASK_ID),
    )
    .await??;
    assert!(matches!(result, StartTaskResult::Started));
    assert_eq!(
        commands.try_recv()?.task_key,
        super::REFRESH_RECENT_EPISODES_TASK_KEY
    );
    assert_eq!(state.indexing.fs_event_tx.capacity(), 0);
    assert!(fs_events.try_recv().is_ok());
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn startup_recovers_interrupted_tasks_and_scheduler_claims_only_reserved_slots()
-> anyhow::Result<()> {
    let (_state, service, mut commands, _fs_events) = task_test_state(1).await?;
    insert_startup_tasks(service.db(), &["a", "b", "damaged"]).await?;
    let triggers = limited_twelve_hour_interval();
    assert!(
        tasks::set_schedule(
            service.db(),
            "damaged",
            triggers.clone(),
            Some(DateTime::UNIX_EPOCH)
        )
        .await?
    );
    let occurrence_key = "scheduled_task_occurrence:damaged";
    emby_db::repo::settings::set(service.db(), occurrence_key, "bad").await?;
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

    super::initialize_scheduled_tasks(service.db()).await?;
    assert!(
        tasks::get_by_key(service.db(), super::REFRESH_LIBRARY_TASK_KEY)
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

    // Corruption must survive startup for diagnosis, but an older damaged
    // deadline must neither consume the only permit nor drive the timer.
    assert_eq!(
        idle_task(&service, "damaged").await?.next_run_at,
        Some(DateTime::UNIX_EPOCH)
    );
    assert_eq!(
        emby_db::repo::settings::get(service.db(), occurrence_key)
            .await?
            .as_deref(),
        Some("bad")
    );
    let delay = tasks::next_due_delay_secs(service.db(), super::triggers::runtime_budget)
        .await?
        .context("healthy startup trigger omitted")?;
    assert!(delay > -86_400.0 && delay <= 0.0);
    let (_stop, mut shutdown) = watch::channel(false);
    service.dispatch_due_tasks(&mut shutdown).await?;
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
    assert!(service.update_triggers("damaged", triggers).await?);
    let repaired = tasks::list_schedules(service.db())
        .await?
        .into_iter()
        .find(|schedule| schedule.task.id == "damaged")
        .context("missing repaired task")?;
    assert!(repaired.stored.is_some());
    assert!(
        repaired
            .task
            .next_run_at
            .is_some_and(|at| at > DateTime::UNIX_EPOCH)
    );
    super::validate_restored_schedule(&repaired)?;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn closed_task_receiver_prevents_database_claim() -> anyhow::Result<()> {
    let (state, service, commands, _fs_events) = task_test_state(1).await?;
    insert_startup_tasks(service.db(), &["due"]).await?;
    tasks::initialize_next_runs_with(service.db(), super::triggers::initial_run).await?;
    drop(commands);

    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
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
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn receiver_dropped_after_reservation_prevents_claim_before_persistence() -> anyhow::Result<()>
{
    let (manual_state, manual_service, commands, _fs_events) = task_test_state(1).await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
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
    tasks::initialize_next_runs_with(service.db(), super::triggers::initial_run).await?;
    let blocker = emby_db::begin_tx(service.db()).await?;
    let (_stop, mut shutdown) = watch::channel(false);
    let mut dispatch = Box::pin(service.dispatch_due_tasks(&mut shutdown));
    assert!(futures_util::poll!(&mut dispatch).is_pending());
    assert_eq!(service.sender().capacity(), 0);
    assert!(!service.wait_for_claims(Duration::ZERO).await);
    drop(commands);
    blocker.rollback().await?;
    let scheduled = dispatch.await;

    assert_worker_unavailable(manual, scheduled);
    let row = idle_task(&manual_service, id).await?;
    assert!(row.last_execution_result.is_none());
    assert!(!manual_state.jobs.cancel_running_task(&row.key));
    assert_no_claims(&manual_state, &manual_service).await;
    let row = idle_task(&service, "due").await?;
    assert!(row.next_run_at.is_some());
    assert!(row.last_execution_result.is_none());
    assert!(!state.jobs.cancel_running_task("due"));
    assert_no_claims(&state, &service).await;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn receiver_dropped_during_persistence_settles_committed_run() -> anyhow::Result<()> {
    let (manual_state, manual_service, commands, _fs_events) = task_test_state(1).await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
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
    tasks::initialize_next_runs_with(service.db(), super::triggers::initial_run).await?;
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

    let (fresh_service, mut fresh_commands) = TaskService::channel(manual_state.task_context(), 1);
    assert!(matches!(
        fresh_service.dispatch_by_id(id).await?,
        StartTaskResult::Started
    ));
    assert_eq!(
        fresh_commands.try_recv()?.task_key,
        super::REFRESH_RECENT_EPISODES_TASK_KEY
    );
    assert_running_task(&fresh_service, id).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn failed_undelivered_settlement_retains_ownership_until_recovery() -> anyhow::Result<()> {
    let (manual_state, manual_service, commands, _fs_events) = task_test_state(1).await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    let (manual_ready, resume_manual) = manual_service.arm_retry_worker_gate();
    dispatch_with_failed_settlement(
        &manual_service,
        commands,
        id,
        Dispatch::Manual,
        &["transient settlement failure 1"],
    )
    .await?;

    let (state, service, commands, mut events) = supervisor_test_state().await?;
    insert_startup_tasks(service.db(), &["due"]).await?;
    tasks::initialize_next_runs_with(service.db(), super::triggers::initial_run).await?;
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
        assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);

        service.fail_next_settlement("transient settlement failure 2");
        assert!(matches!(
            service.settle_pending_undelivered().await,
            Err(AppError::Db(emby_db::DbError::Driver(_)))
        ));
        assert_eq!(service.pending_undelivered_count(), 1);
        assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
        assert_running_task(service, id).await?;
    }

    let started_at = assert_running_task(&manual_service, id).await?;
    assert_transient_sqlstates_retained(&manual_state, &manual_service, key, started_at).await?;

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
    assert!(!manual_state.jobs.wait_for_active_jobs(Duration::ZERO).await);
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
    assert!(!manual_state.jobs.cancel_running_task(key));
    assert_no_claims(&manual_state, &manual_service).await;
    let (fresh_service, mut fresh_commands) = TaskService::channel(manual_state.task_context(), 1);
    assert!(matches!(
        fresh_service.dispatch_by_id(id).await?,
        StartTaskResult::Started
    ));
    assert_eq!(fresh_commands.try_recv()?.task_key, key);
    assert_running_task(&fresh_service, id).await?;

    // A user cancellation received while recovery is pending takes precedence.
    assert!(matches!(
        service.request_cancel("due").await?,
        tasks::CancelTaskResult::CancelRequested(key) if key == "due"
    ));
    assert!(events.is_empty());
    assert_eq!(service.settle_pending_undelivered().await?, 1);
    assert!(matches!(
        events.try_recv()?,
        WebhookEvent::ScheduledTask {
            kind: TaskWebhookKind::Cancelled,
            task_key,
            error_message: None,
            ..
        } if task_key == "due"
    ));
    assert!(events.is_empty());
    assert!(resume_scheduled.send(()).is_ok());
    let row = idle_task(&service, "due").await?;
    let result = row
        .last_execution_result
        .context("missing scheduled cancellation")?;
    assert_eq!(result["Status"], "Cancelled");
    assert!(result.get("ErrorMessage").is_none());
    assert_eq!(service.pending_undelivered_count(), 0);
    assert!(!state.jobs.cancel_running_task("due"));
    assert_no_claims(&state, &service).await;

    let (fresh_service, mut fresh_commands) = TaskService::channel(state.task_context(), 1);
    tasks::initialize_next_runs_with(fresh_service.db(), super::triggers::initial_run).await?;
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
    state: &ServiceFactory,
    service: &TaskService,
    id: &str,
) -> anyhow::Result<()> {
    assert!(
        state
            .jobs
            .wait_for_active_jobs(Duration::from_millis(600))
            .await,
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
    assert!(!state.jobs.cancel_running_task(&row.key));
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn operational_retry_recovers_undelivered_run_without_manual_call() -> anyhow::Result<()> {
    let failures = ["transient db outage 1", "transient db outage 2"];
    let (state, service, commands, _fs_events) = task_test_state(1).await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    dispatch_with_failed_settlement(&service, commands, id, Dispatch::Manual, &failures).await?;
    assert_automatic_recovery(&state, &service, id).await?;
    let (fresh_service, mut fresh_commands) = TaskService::channel(state.task_context(), 1);
    assert!(matches!(
        fresh_service.dispatch_by_id(id).await?,
        StartTaskResult::Started
    ));
    assert_eq!(fresh_commands.try_recv()?.task_key, key);
    assert_running_task(&fresh_service, id).await?;

    let (state, service, commands, _fs_events) = task_test_state(1).await?;
    insert_startup_tasks(service.db(), &["due"]).await?;
    tasks::initialize_next_runs_with(service.db(), super::triggers::initial_run).await?;
    dispatch_with_failed_settlement(&service, commands, "due", Dispatch::Scheduled, &failures)
        .await?;
    assert_automatic_recovery(&state, &service, "due").await?;
    let (fresh_service, mut fresh_commands) = TaskService::channel(state.task_context(), 1);
    tasks::initialize_next_runs_with(fresh_service.db(), super::triggers::initial_run).await?;
    let (_stop, mut shutdown) = watch::channel(false);
    fresh_service.dispatch_due_tasks(&mut shutdown).await?;
    assert_eq!(fresh_commands.try_recv()?.task_key, "due");
    assert_running_task(&fresh_service, "due").await?;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn stale_settlement_retry_does_not_cancel_newer_run() -> anyhow::Result<()> {
    let (state, stale_service, commands, _fs_events) = task_test_state(1).await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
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
    tasks::finish_task(
        stale_service.db(),
        key,
        tasks::TaskFinish::CancelOverridingUserStop(Some("committed before ack lost")),
        super::next_run_after,
    )
    .await?
    .context("missing run 1 cancellation")?;
    idle_task(&stale_service, id).await?;

    let (fresh_service, mut fresh_commands) = TaskService::channel(state.task_context(), 1);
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
    assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    assert!(state.jobs.cancel_running_task(key));
    let claim = fresh_service
        .take_claimed(key)
        .context("missing run 2 claim")?;
    assert_eq!(*claim.cancel_rx.borrow(), Some(CancelReason::UserRequested));
    drop(claim);
    assert!(state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    assert!(!state.jobs.cancel_running_task(key));
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn late_failed_settlement_does_not_overwrite_newer_pending_run() -> anyhow::Result<()> {
    let (state, service, commands, _fs_events) = task_test_state(2).await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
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
    assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    assert!(!state.jobs.cancel_running_task(key));
    assert!(matches!(
        service.request_cancel(id).await?,
        tasks::CancelTaskResult::CancelRequested(cancelled) if cancelled == key
    ));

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
    assert!(!state.jobs.cancel_running_task(key));
    assert_no_claims(&state, &service).await;

    let (fresh_service, mut fresh_commands) = TaskService::channel(state.task_context(), 1);
    assert!(matches!(
        fresh_service.dispatch_by_id(id).await?,
        StartTaskResult::Started
    ));
    assert_eq!(fresh_commands.try_recv()?.task_key, key);
    assert!(assert_running_task(&fresh_service, id).await? > t2);
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn dropped_manual_dispatch_after_reservation_completes_claim_and_handoff()
-> anyhow::Result<()> {
    let (state, service, mut commands, _fs_events) = task_test_state(1).await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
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
    assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    assert!(state.jobs.cancel_running_task(key));
    let claim = service.take_claimed(key).context("missing claim")?;
    assert_eq!(*claim.cancel_rx.borrow(), Some(CancelReason::UserRequested));
    drop(claim);
    assert!(!state.jobs.cancel_running_task(key));
    assert_no_claims(&state, &service).await;
    assert_eq!(service.sender().capacity(), 1);
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn stopped_scheduler_skips_the_claim_query() -> anyhow::Result<()> {
    let (state, service, mut commands, _fs_events) = task_test_state(1).await?;
    insert_startup_tasks(service.db(), &["due"]).await?;
    tasks::initialize_next_runs_with(service.db(), super::triggers::initial_run).await?;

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
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn claim_handoff_keeps_cancellation_and_active_registration_alive() -> anyhow::Result<()> {
    let (state, service, mut commands, _fs_events) = task_test_state(1).await?;
    assert!(matches!(
        service
            .dispatch_by_id(super::REFRESH_RECENT_EPISODES_TASK_ID)
            .await?,
        StartTaskResult::Started
    ));
    assert_eq!(service.settle_pending_undelivered().await?, 0);
    let key = commands.try_recv()?.task_key;
    assert_eq!(key, super::REFRESH_RECENT_EPISODES_TASK_KEY);
    assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    assert!(service.wait_for_claims(Duration::ZERO).await);
    assert!(state.jobs.cancel_running_task(&key));

    let claim = service.take_claimed(&key).context("missing claim")?;
    assert!(service.take_claimed(&key).is_none());
    assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    assert_eq!(*claim.cancel_rx.borrow(), Some(CancelReason::UserRequested));
    assert!(state.jobs.cancel_running_task(&key));

    drop(claim);
    assert!(!state.jobs.cancel_running_task(&key));
    assert!(state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    Ok(())
}

const SUPERVISOR_TIMEOUT: Duration = Duration::from_secs(5);

type SupervisorTestState = (
    ServiceFactory,
    TaskService,
    mpsc::Receiver<TaskCommand>,
    mpsc::Receiver<WebhookEvent>,
);

async fn supervisor_test_state() -> anyhow::Result<SupervisorTestState> {
    supervisor_state_with_capacity(1).await
}

async fn supervisor_state_with_capacity(capacity: usize) -> anyhow::Result<SupervisorTestState> {
    let (state, _fs_events) = task_app_state().await?;
    Ok(supervisor_channels(state, capacity))
}

fn supervisor_channels(state: ServiceFactory, capacity: usize) -> SupervisorTestState {
    let (webhooks, events) = mpsc::channel(8);
    let state = state.with_webhook_sender(webhooks);
    let (service, commands) = TaskService::channel(state.task_context(), capacity);
    (state, service, commands, events)
}

#[derive(Default)]
struct FakeServer {
    calls: Mutex<Vec<&'static str>>,
    scan_started: Notify,
    scan_cancelled: Notify,
    finish_scan: Notify,
}

impl FakeServer {
    fn spawn(
        self: &Arc<Self>,
        service: &TaskService,
        commands: mpsc::Receiver<TaskCommand>,
        shutdown: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        TaskSupervisor::spawn(
            service.clone(),
            commands,
            self.clone(),
            self.clone(),
            Arc::new(ScrobbleState::new()),
            shutdown,
        )
    }

    fn complete(&self, key: &'static str) -> BoxFuture<'_, Result<(), String>> {
        lock_unpoisoned(&self.calls).push(key);
        Box::pin(std::future::ready(Ok(())))
    }
}

impl BackgroundTaskHooks for FakeServer {
    fn detect_markers<'a>(
        &'a self,
        run: &'a tasks::ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        assert_eq!(run.key, super::INTRO_MARKERS_TASK_KEY);
        self.complete(super::INTRO_MARKERS_TASK_KEY)
    }

    fn refresh_chapter_images<'a>(
        &'a self,
        run: &'a tasks::ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        assert_eq!(run.key, super::REFRESH_CHAPTER_IMAGES_TASK_KEY);
        self.complete(super::REFRESH_CHAPTER_IMAGES_TASK_KEY)
    }

    fn refresh_recent_episodes<'a>(
        &'a self,
        run: &'a tasks::ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        assert_eq!(run.key, super::REFRESH_RECENT_EPISODES_TASK_KEY);
        self.complete(super::REFRESH_RECENT_EPISODES_TASK_KEY)
    }
}

impl ScanHandle for FakeServer {
    fn refresh_library(
        &self,
        mut cancel_rx: watch::Receiver<bool>,
    ) -> BoxFuture<'_, Result<(), String>> {
        lock_unpoisoned(&self.calls).push(super::REFRESH_LIBRARY_TASK_KEY);
        Box::pin(async move {
            self.scan_started.notify_one();
            tokio::select! {
                biased;
                result = cancel_rx.wait_for(|&cancelled| cancelled) => {
                    if result.is_err() {
                        return Err("scan cancellation channel closed".into());
                    }
                }
                _ = self.finish_scan.notified() => return Ok(()),
            }
            self.scan_cancelled.notify_one();
            // Keep the worker registered until the test has sent any later shutdown.
            self.finish_scan.notified().await;
            Err("worker interrupted".into())
        })
    }
}

async fn dispatch_started(service: &TaskService, id: &str) -> anyhow::Result<()> {
    assert_eq!(
        timeout(SUPERVISOR_TIMEOUT, service.dispatch_by_id(id)).await??,
        StartTaskResult::Started
    );
    Ok(())
}

async fn terminal_result(
    state: &ServiceFactory,
    service: &TaskService,
    id: &str,
) -> anyhow::Result<Value> {
    // A producer can still own the permit before the active guard exists.
    assert!(service.wait_for_claims(SUPERVISOR_TIMEOUT).await);
    assert!(state.jobs.wait_for_active_jobs(SUPERVISOR_TIMEOUT).await);
    assert_no_claims(state, service).await;
    assert_eq!(service.pending_undelivered_count(), 0);
    let row = idle_task(service, id).await?;
    assert!(!state.jobs.cancel_running_task(&row.key));
    row.last_execution_result
        .with_context(|| format!("missing terminal result for {id}"))
}

fn assert_shutdown_result(result: &Value) {
    assert_eq!(result["Status"], "Cancelled");
    assert_eq!(
        result["ErrorMessage"],
        "SERVER_SHUTDOWN: Server shut down before this task completed."
    );
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn smart_collection_failure_reaches_scheduled_task_result() -> anyhow::Result<()> {
    use emby_db::repo::{collections, smart_collections};
    let (state, service, commands, _events) = supervisor_test_state().await?;
    let pool = service.db();
    let task = tasks::get_by_key(pool, super::REFRESH_EXTERNAL_LISTS_TASK_KEY)
        .await?
        .context("missing refresh task")?;
    let id = collections::insert(pool, "Unparseable scheduled rule", None, true).await?;
    let damaged = json!({"Mode":"rules","SourceLibraryIds":"bad"});
    smart_collections::upsert(pool, id, "movies", &damaged, 0, None).await?;
    let (stop, shutdown) = watch::channel(false);
    let supervisor = Arc::new(FakeServer::default()).spawn(&service, commands, shutdown);
    dispatch_started(&service, &task.id).await?;
    let result = terminal_result(&state, &service, &task.id).await?;
    stop.send_replace(true);
    supervisor.await?;
    let rule = smart_collections::get_by_collection_id(pool, id)
        .await?
        .context("missing smart rule")?;
    smart_collections::delete(pool, &rule).await?;
    assert_eq!(rule.last_synced_at, None);
    assert_eq!(result["Status"], "Failed");
    assert!(
        result["ErrorMessage"]
            .as_str()
            .is_some_and(|message| message.contains("smart collections"))
    );
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn shutdown_settles_claims_still_in_the_task_queue() -> anyhow::Result<()> {
    let (state, service, mut commands, events) = supervisor_test_state().await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    dispatch_started(&service, id).await?;
    assert_eq!(service.claimed_keys(), [key]);
    assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    service.stop_accepting();
    assert_eq!(state.jobs.cancel_all_jobs(CancelReason::ServerShutdown), 1);
    TaskSupervisor::settle_queued(&service);

    assert_shutdown_result(&terminal_result(&state, &service, id).await?);
    assert_eq!(commands.try_recv()?.task_key, key);
    assert_eq!(commands.try_recv(), Err(TryRecvError::Empty));
    assert!(service.take_claimed(key).is_none());
    assert!(events.is_empty());
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn server_shutdown_cancels_tasks_without_webhook_and_preserves_user_cancel_webhook()
-> anyhow::Result<()> {
    for (reason, shutdown_after_cancel) in [
        (CancelReason::UserRequested, false),
        (CancelReason::UserRequested, true),
        (CancelReason::ServerShutdown, false),
    ] {
        let (state, service, commands, mut events) = supervisor_test_state().await?;
        let server = Arc::new(FakeServer::default());
        let (stop, shutdown) = watch::channel(false);
        let supervisor = server.spawn(&service, commands, shutdown);
        let key = super::REFRESH_LIBRARY_TASK_KEY;
        let id = tasks::get_by_key(service.db(), key)
            .await?
            .context("missing library refresh task")?
            .id;
        dispatch_started(&service, &id).await?;
        timeout(SUPERVISOR_TIMEOUT, server.scan_started.notified()).await?;
        let started_at = assert_running_task(&service, &id).await?;
        assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
        let shutdown_jobs = || {
            service.stop_accepting();
            stop.send_replace(true);
            state.jobs.cancel_all_jobs(CancelReason::ServerShutdown)
        };
        if reason == CancelReason::UserRequested {
            let cancellation = timeout(SUPERVISOR_TIMEOUT, service.request_cancel(&id)).await??;
            assert!(matches!(
                cancellation,
                tasks::CancelTaskResult::CancelRequested(cancelled) if cancelled == key
            ));
            assert!(is_run_cancelling(&service, key, started_at).await?);
        } else {
            assert_eq!(shutdown_jobs(), 1);
        }
        timeout(SUPERVISOR_TIMEOUT, server.scan_cancelled.notified()).await?;
        if shutdown_after_cancel {
            assert_eq!(shutdown_jobs(), 0);
        }
        server.finish_scan.notify_one();
        let result = terminal_result(&state, &service, &id).await?;
        stop.send_replace(true);
        timeout(SUPERVISOR_TIMEOUT, supervisor).await??;
        assert_eq!(*lock_unpoisoned(&server.calls), [key]);
        match reason {
            CancelReason::ServerShutdown => assert_shutdown_result(&result),
            CancelReason::UserRequested => {
                assert_eq!(result["Status"], "Cancelled");
                assert!(result.get("ErrorMessage").is_none());
                assert!(matches!(
                    events.try_recv()?,
                    WebhookEvent::ScheduledTask {
                        kind: TaskWebhookKind::Cancelled,
                        task_key,
                        task_id,
                        error_message: None,
                        ..
                    } if task_key == key && task_id == id
                ));
            }
        }
        assert!(events.is_empty(), "unexpected webhook for {reason:?}");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn shutdown_during_claim_settles_late_registration_exactly_once() -> anyhow::Result<()> {
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    for path in [Dispatch::Manual, Dispatch::Scheduled] {
        let (state, service, commands, events) = supervisor_test_state().await?;
        let server = Arc::new(FakeServer::default());
        let (stop, mut shutdown) = watch::channel(false);
        let begin_shutdown = || {
            service.stop_accepting();
            stop.send_replace(true);
            assert_eq!(state.jobs.cancel_all_jobs(CancelReason::ServerShutdown), 0);
            TaskSupervisor::settle_queued(&service);
        };
        let (persisted, resume) = service.arm_after_persist_gate();
        let producer = service.clone();
        let (id, dispatch, queued) = match path {
            Dispatch::Manual => {
                // The last acceptance check passed, but the write has not started yet.
                let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
                let (accepted, start) = service.arm_before_start_gate();
                let dispatch =
                    tokio::spawn(async move { producer.dispatch_by_id(id).await.map(|_| ()) });
                timeout(SUPERVISOR_TIMEOUT, accepted).await??;
                idle_task(&service, id).await?;
                begin_shutdown();
                assert!(start.send(()).is_ok());
                timeout(SUPERVISOR_TIMEOUT, persisted).await??;
                (id, dispatch, Some(commands))
            }
            Dispatch::Scheduled => {
                // The batch has committed. Let the supervisor exit before registration.
                let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
                let triggers = json!([{"Type": "StartupTrigger"}]);
                assert!(tasks::set_schedule(service.db(), id, triggers, None).await?);
                tasks::initialize_next_runs_with(service.db(), super::triggers::initial_run)
                    .await?;
                let supervisor = server.spawn(&service, commands, shutdown.clone());
                let dispatch =
                    tokio::spawn(async move { producer.dispatch_due_tasks(&mut shutdown).await });
                timeout(SUPERVISOR_TIMEOUT, persisted).await??;
                assert!(!supervisor.is_finished());
                begin_shutdown();
                timeout(SUPERVISOR_TIMEOUT, supervisor).await??;
                assert!(service.sender().is_closed());
                (id, dispatch, None)
            }
        };
        let started_at = assert_running_task(&service, id).await?;
        assert!(!service.wait_for_claims(Duration::ZERO).await);
        assert!(service.claimed_keys().is_empty());
        assert!(state.jobs.wait_for_active_jobs(Duration::ZERO).await);

        // Enable a waiter before release so a second notification would leave a spare permit.
        let settled = service.settlements().notified();
        tokio::pin!(settled);
        assert!(!settled.as_mut().enable());
        assert!(resume.send(()).is_ok());
        let outcome = timeout(SUPERVISOR_TIMEOUT, dispatch).await??;
        assert!(service.wait_for_claims(SUPERVISOR_TIMEOUT).await);
        if queued.is_some() {
            outcome?;
            assert_eq!(service.claimed_keys(), [key]);
            assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
        } else {
            // The producer owns settlement once the supervisor has dropped its receiver.
            assert!(matches!(outcome, Err(AppError::ServiceUnavailable(_))));
        }
        TaskSupervisor::settle_queued(&service);
        if let Some(mut commands) = queued {
            assert_eq!(commands.try_recv()?.task_key, key);
        }
        let result = terminal_result(&state, &service, id).await?;
        assert_shutdown_result(&result);
        assert_eq!(result["StartTimeUtc"], json!(started_at));
        assert!(settled.now_or_never().is_some());
        TaskSupervisor::settle_queued(&service);
        assert_eq!(terminal_result(&state, &service, id).await?, result);
        assert!(service.settlements().notified().now_or_never().is_none());
        assert!(lock_unpoisoned(&server.calls).is_empty());
        assert!(events.is_empty());
    }
    Ok(())
}

fn assert_completed_webhook(
    events: &mut mpsc::Receiver<WebhookEvent>,
    key: &str,
) -> anyhow::Result<()> {
    assert!(matches!(
        events.try_recv()?,
        WebhookEvent::ScheduledTask {
            kind: TaskWebhookKind::Completed,
            task_key,
            error_message: None,
            ..
        } if task_key == key
    ));
    assert!(events.is_empty());
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn dropped_http_waiter_after_claim_does_not_orphan_running_task() -> anyhow::Result<()> {
    let (state, service, commands, mut events) = supervisor_test_state().await?;
    let server = Arc::new(FakeServer::default());
    let (stop, shutdown) = watch::channel(false);
    let supervisor = server.spawn(&service, commands, shutdown);
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    let (persisted, resume) = service.arm_after_persist_gate();
    let mut dispatch = Box::pin(service.dispatch_by_id(id));
    assert!(futures_util::poll!(&mut dispatch).is_pending());
    timeout(SUPERVISOR_TIMEOUT, persisted).await??;
    let started_at = assert_running_task(&service, id).await?;
    assert!(service.claimed_keys().is_empty());
    drop(dispatch);
    assert!(!service.wait_for_claims(Duration::ZERO).await);
    assert!(resume.send(()).is_ok());

    let first = terminal_result(&state, &service, id).await?;
    assert_eq!(first["StartTimeUtc"], json!(started_at));
    assert_eq!(first["Status"], "Completed");
    assert_eq!(*lock_unpoisoned(&server.calls), [key]);
    assert_completed_webhook(&mut events, key)?;

    dispatch_started(&service, id).await?;
    let second = terminal_result(&state, &service, id).await?;
    assert_ne!(second["StartTimeUtc"], first["StartTimeUtc"]);
    assert_eq!(second["Status"], "Completed");
    assert_eq!(*lock_unpoisoned(&server.calls), [key, key]);
    assert_completed_webhook(&mut events, key)?;
    stop.send_replace(true);
    timeout(SUPERVISOR_TIMEOUT, supervisor).await??;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn task_supervisor_ignores_command_already_settled_by_shutdown() -> anyhow::Result<()> {
    let (state, service, commands, mut events) = supervisor_test_state().await?;
    let first_id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    dispatch_started(&service, first_id).await?;
    TaskSupervisor::settle_queued(&service);
    let first = terminal_result(&state, &service, first_id).await?;
    assert_shutdown_result(&first);
    assert!(events.is_empty());
    assert_eq!(commands.len(), 1);

    // A one-slot FIFO requires the supervisor to dequeue the stale command first.
    let key = super::INTRO_MARKERS_TASK_KEY;
    let second_id = tasks::get_by_key(service.db(), key)
        .await?
        .context("missing markers task")?
        .id;
    let server = Arc::new(FakeServer::default());
    let (stop, shutdown) = watch::channel(false);
    let supervisor = server.spawn(&service, commands, shutdown);
    dispatch_started(&service, &second_id).await?;
    let second = terminal_result(&state, &service, &second_id).await?;
    assert_eq!(second["Status"], "Completed");
    assert!(!supervisor.is_finished());
    stop.send(true)?;
    timeout(Duration::from_secs(1), supervisor).await??;
    assert!(service.sender().is_closed());
    assert_eq!(*lock_unpoisoned(&server.calls), [key]);
    assert_completed_webhook(&mut events, key)?;
    assert_eq!(terminal_result(&state, &service, first_id).await?, first);
    Ok(())
}

fn assert_user_cancelled_result(result: &Value, started_at: DateTime<Utc>) {
    assert_eq!(result["StartTimeUtc"], json!(started_at));
    assert_eq!(result["Status"], "Cancelled");
    assert!(result.get("ErrorMessage").is_none());
}

fn assert_user_cancelled(
    result: &Value,
    events: &mut mpsc::Receiver<WebhookEvent>,
    id: &str,
    key: &str,
    started_at: DateTime<Utc>,
) -> anyhow::Result<()> {
    assert_user_cancelled_result(result, started_at);
    assert!(matches!(
        events.try_recv()?,
        WebhookEvent::ScheduledTask {
            kind: TaskWebhookKind::Cancelled,
            task_id,
            task_key,
            error_message: None,
            ..
        } if task_id == id && task_key == key
    ));
    assert!(events.is_empty());
    Ok(())
}

async fn assert_lost_claim_recovered(
    state: &ServiceFactory,
    service: &TaskService,
    events: &mpsc::Receiver<WebhookEvent>,
    ids: &[&str],
) -> anyhow::Result<()> {
    for id in ids {
        let result = idle_task(service, id)
            .await?
            .last_execution_result
            .with_context(|| format!("missing claim recovery result for {id}"))?;
        assert_eq!(result["Status"], "Cancelled");
        assert_eq!(
            result["ErrorMessage"],
            super::service::CLAIM_COMMIT_ACK_LOST_SETTLEMENT
        );
    }
    assert!(events.is_empty());
    assert_eq!(service.pending_undelivered_count(), 0);
    assert_no_claims(state, service).await;
    assert_eq!(service.sender().capacity(), ids.len());
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn manual_lost_claim_commit_ack_recovers_without_orphaning_running_task() -> anyhow::Result<()>
{
    let (state, service, _commands, events) = supervisor_test_state().await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    service.fail_next_claim_commit_lost_ack();
    assert!(matches!(
        service.dispatch_by_id(id).await,
        Err(AppError::InternalError(_))
    ));
    assert_lost_claim_recovered(&state, &service, &events, &[id]).await?;
    dispatch_started(&service, id).await
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn scheduled_lost_claim_commit_ack_recovers_batch_without_orphaning_running_tasks()
-> anyhow::Result<()> {
    let (state, service, mut commands, events) = supervisor_state_with_capacity(2).await?;
    let ids = ["a", "b"];
    insert_startup_tasks(service.db(), &ids).await?;
    tasks::initialize_next_runs_with(service.db(), super::triggers::initial_run).await?;
    let (_stop, mut shutdown) = watch::channel(false);
    service.fail_next_claim_commit_lost_ack();
    assert!(matches!(
        service.dispatch_due_tasks(&mut shutdown).await,
        Err(AppError::InternalError(_))
    ));
    assert_lost_claim_recovered(&state, &service, &events, &ids).await?;

    tasks::initialize_next_runs_with(service.db(), super::triggers::initial_run).await?;
    service.dispatch_due_tasks(&mut shutdown).await?;
    for id in ids {
        assert_running_task(&service, id).await?;
    }
    let mut started = [commands.try_recv()?.task_key, commands.try_recv()?.task_key];
    started.sort_unstable();
    assert_eq!(started, ids);
    Ok(())
}

async fn defer_claim_recovery(
    service: &TaskService,
    id: &str,
    failure: &str,
) -> anyhow::Result<oneshot::Sender<()>> {
    let (ready, resume) = service.arm_retry_worker_gate();
    service.fail_next_settlement(failure);
    assert!(matches!(
        service.dispatch_by_id(id).await,
        Err(AppError::InternalError(_))
    ));
    assert_eq!(service.pending_undelivered_count(), 1);
    timeout(SUPERVISOR_TIMEOUT, ready).await??;
    Ok(resume)
}

async fn resume_and_drain_settlements(service: &TaskService, resume: oneshot::Sender<()>) {
    assert!(resume.send(()).is_ok());
    assert!(
        service
            .wait_for_pending_settlements(SUPERVISOR_TIMEOUT)
            .await
    );
    assert_eq!(service.pending_undelivered_count(), 0);
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn ambiguous_claim_commit_rollback_and_deferred_retry_never_affect_newer_run()
-> anyhow::Result<()> {
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    let (state, service, _commands, events) = supervisor_test_state().await?;
    service.fail_next_claim_commit_rollback();
    assert!(matches!(
        service.dispatch_by_id(id).await,
        Err(AppError::InternalError(_))
    ));
    let row = idle_task(&service, id).await?;
    assert!(row.last_execution_result.is_none());
    assert!(events.is_empty());
    assert_eq!(service.pending_undelivered_count(), 0);
    assert_no_claims(&state, &service).await;

    service.fail_next_claim_commit_rollback();
    let resume = defer_claim_recovery(&service, id, "defer rollback recovery").await?;
    dispatch_started(&service, id).await?;
    let t2 = assert_running_task(&service, id).await?;
    resume_and_drain_settlements(&service, resume).await;
    assert_eq!(assert_running_task(&service, id).await?, t2);
    assert!(events.is_empty());

    // Start with a fresh queue and task so the newer run above stays untouched.
    let (state, service, _commands, mut events) = supervisor_test_state().await?;
    service.fail_next_claim_commit_lost_ack();
    let resume = defer_claim_recovery(&service, id, "defer lost-ack recovery").await?;
    let t3 = assert_running_task(&service, id).await?;
    assert!(service.has_pending_run(key, t3));
    assert!(matches!(
        tasks::request_cancel(service.db(), id).await?,
        tasks::CancelTaskResult::CancelRequested(cancelled) if cancelled == key
    ));
    assert!(is_run_cancelling(&service, key, t3).await?);
    resume_and_drain_settlements(&service, resume).await;
    let result = terminal_result(&state, &service, id).await?;
    assert_user_cancelled(&result, &mut events, id, key, t3)
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn delayed_rollback_ack_preserves_newer_worker_cancellation() -> anyhow::Result<()> {
    let (state, service, mut commands, events) = supervisor_state_with_capacity(2).await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;

    // A has released the row but still owns its queue permit and run guard.
    service.fail_next_claim_commit_rollback();
    let (rolled_back, resume) = service.arm_after_rollback_gate();
    let producer = service.clone();
    let claim_a = tokio::spawn(async move { producer.dispatch_by_id(id).await });
    timeout(SUPERVISOR_TIMEOUT, rolled_back).await??;
    idle_task(&service, id).await?;

    // B commits and registers before A can attempt its stale terminal write.
    dispatch_started(&service, id).await?;
    let started_b = assert_running_task(&service, id).await?;
    assert!(resume.send(()).is_ok());
    assert!(matches!(
        timeout(SUPERVISOR_TIMEOUT, claim_a).await??,
        Err(AppError::InternalError(message)) if message == "claim commit failed before commit"
    ));
    assert_eq!(service.settlement_attempt_count(), 1);
    assert_eq!(service.pending_undelivered_count(), 0);
    assert_eq!(assert_running_task(&service, id).await?, started_b);
    assert!(events.is_empty());

    // Start the cooperative worker only after A's settlement guard has dropped.
    assert_eq!(commands.try_recv()?.task_key, key);
    let claim_b = service.take_claimed(key).context("missing newer claim")?;
    assert_eq!(claim_b.run().started_at, started_b);
    let (mut worker, worker_guard) = state.jobs.register_task_cancellation(key);
    assert!(!tasks::is_run_cancelling_or_superseded(service.db(), claim_b.run()).await?);
    assert_eq!(worker_guard.reason(), None);
    assert!(!*worker.borrow());

    assert!(matches!(
        service.request_cancel(id).await?,
        tasks::CancelTaskResult::CancelRequested(cancelled) if cancelled == key
    ));
    assert_eq!(
        *claim_b.cancel_rx.borrow(),
        Some(CancelReason::UserRequested)
    );
    assert_eq!(worker_guard.reason(), Some(CancelReason::UserRequested));
    timeout(SUPERVISOR_TIMEOUT, worker.changed()).await??;
    assert!(*worker.borrow());
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn rolled_back_future_claim_never_cancels_subsequent_claim() -> anyhow::Result<()> {
    let (_state, service, _commands, events) = supervisor_test_state().await?;
    let id = "rolled-back-future";
    let key = id;
    insert_startup_tasks(service.db(), &[id]).await?;
    let future = (Utc::now() + chrono::Duration::hours(1)).trunc_subsecs(6);
    tasks::set_last_execution_result_for_test(service.db(), id, json!({ "StartTimeUtc": future }))
        .await?;

    service.fail_next_claim_commit_rollback();
    let resume = defer_claim_recovery(&service, id, "defer future rollback recovery").await?;
    dispatch_started(&service, id).await?;
    let run2_started_at = assert_running_task(&service, id).await?;
    assert!(
        run2_started_at > future + chrono::Duration::microseconds(1),
        "{key} attempt 1 received future + 1us, so attempt 2 must advance strictly past it \
         (future = {future}, attempt 2 = {run2_started_at})"
    );

    resume_and_drain_settlements(&service, resume).await;
    assert_eq!(assert_running_task(&service, id).await?, run2_started_at);
    assert!(events.is_empty());
    Ok(())
}

async fn with_lock_test_tasks(
    max_connections: u32,
    check: impl AsyncFnOnce(ServiceFactory, &str, &str) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let url = std::env::var("TEST_DATABASE_URL")?;
    let pool = emby_db::pool::scheduled_task_multi_conn_test_pool(&url, max_connections).await?;
    let (fs_tx, _fs_events) = mpsc::channel(1);
    let (state, _, _) = ServiceFactory::new(pool.clone(), task_test_config(url), fs_tx);
    // TaskDefinition requires static IDs and keys. The prefix fixes the retry order.
    let suffix = uuid::Uuid::new_v4();
    let key_a: &'static str = format!("a-{suffix}").leak();
    let key_b: &'static str = format!("b-{suffix}").leak();
    let keys = [key_a, key_b];
    // Unwind the test's transactions before deleting its public rows, even on assertion failure.
    let outcome = std::panic::AssertUnwindSafe(async {
        insert_startup_tasks(&pool, &keys).await?;
        check(state, key_a, key_b).await
    })
    .catch_unwind()
    .await;
    tasks::delete_by_keys(&pool, &keys).await?;
    match outcome {
        Ok(result) => result,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

async fn wait_for_blocked_claim(
    pool: &emby_db::PgPool,
    blocker_pid: i32,
    dispatch: &mut (impl Future<Output = AppResult<StartTaskResult>> + Unpin),
) -> anyhow::Result<i32> {
    let deadline = tokio::time::Instant::now() + SUPERVISOR_TIMEOUT;
    loop {
        if let std::task::Poll::Ready(result) = futures_util::poll!(&mut *dispatch) {
            anyhow::bail!("claim returned before lock release: {result:?}");
        }
        if let Some(pid) = tasks::blocked_lock_waiter_pid(pool, blocker_pid).await? {
            return Ok(pid);
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "no PostgreSQL waiter behind backend {blocker_pid}"
        );
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn overlapping_future_claims_rollback_never_cancels_winner_or_pollutes_other_task()
-> anyhow::Result<()> {
    with_lock_test_tasks(4, async |state, key_a, key_b| {
        let (state, service, _commands, events) = supervisor_channels(state, 2);
        let pool = service.db();
        let future = (Utc::now() + chrono::Duration::hours(1)).trunc_subsecs(6);
        tasks::set_last_execution_result_for_test(pool, key_a, json!({"StartTimeUtc": future}))
            .await?;
        let first_due = Utc::now() - chrono::Duration::hours(2);
        assert!(tasks::set_schedule(pool, key_a, json!([]), Some(first_due)).await?);
        let blocker = emby_db::begin_tx(pool).await?;
        assert!(tasks::lock_task_by_key_tx(&blocker, key_a).await?);
        let blocker_pid = blocker.backend_pid().await?;
        let (retry_ready, resume_retry) = service.arm_retry_worker_gate();
        service.fail_next_claim_commit_rollback();
        service.fail_next_settlement("defer recovery until the winner commits");

        // C holds the process lock while PostgreSQL waits on the row. An
        // unrelated due task must still be claimable before we let C proceed.
        let mut claim_c = Box::pin(service.dispatch_by_id(key_a));
        wait_for_blocked_claim(pool, blocker_pid, &mut claim_c).await?;
        let due = Utc::now() - chrono::Duration::hours(1);
        assert!(tasks::set_schedule(pool, key_b, json!([]), Some(due)).await?);
        let batch = emby_db::begin_tx(pool).await?;
        let unrelated = tasks::claim_due_task_runs_tx(&batch, 1).await?;
        assert_eq!(unrelated.len(), 1);
        assert_eq!(unrelated[0].key, key_b);
        assert!(unrelated[0].started_at < future - chrono::Duration::minutes(30));
        let unrelated = service.track_run(unrelated[0].clone());
        batch.commit().await?;

        // Both transactions exist before C rolls back. Poll A and B into
        // the FIFO mutex queue, then withhold B's next poll until A finishes.
        let tx_a = emby_db::begin_tx(pool).await?;
        let tx_b = emby_db::begin_tx(pool).await?;
        let mut claim_a = Box::pin(claim_batch_run(&tx_a, key_a));
        let mut claim_b = Box::pin(claim_batch_run(&tx_b, key_a));
        assert!(futures_util::poll!(&mut claim_a).is_pending());
        assert!(futures_util::poll!(&mut claim_b).is_pending());
        blocker.rollback().await?;
        assert!(matches!(
            timeout(SUPERVISOR_TIMEOUT, claim_c).await?,
            Err(AppError::InternalError(message)) if message == "claim commit failed before commit"
        ));
        timeout(SUPERVISOR_TIMEOUT, retry_ready).await??;
        let stale = future + chrono::Duration::microseconds(1);
        assert!(service.has_pending_run(key_a, stale));

        let a = claim_a.await?;
        tx_a.commit().await?;
        assert_eq!(a.started_at, stale + chrono::Duration::microseconds(1));
        tasks::finish_run(
            pool,
            &a,
            tasks::TaskFinish::WorkerExit(None),
            tasks::RowLockMode::Wait,
            super::next_run_after,
        )
        .await?
        .context("A did not complete")?;
        let b = claim_b.await?;
        assert_eq!(
            b.started_at,
            a.started_at + chrono::Duration::microseconds(1)
        );
        let winner = b.started_at;
        let b = service.track_run(b);
        tx_b.commit().await?;
        let permit = service.sender().clone().try_reserve_owned()?;
        service.enqueue_or_settle(b, permit).await?;
        assert_eq!(service.settle_pending_undelivered().await?, 0);
        assert!(!service.has_pending_run(key_a, stale));
        resume_and_drain_settlements(&service, resume_retry).await;
        assert_eq!(assert_running_task(&service, key_a).await?, winner);
        assert!(events.is_empty());

        let permit = service.sender().clone().try_reserve_owned()?;
        service.enqueue_or_settle(unrelated, permit).await?;
        TaskSupervisor::settle_queued(&service);
        assert!(state.jobs.wait_for_active_jobs(SUPERVISOR_TIMEOUT).await);
        idle_task(&service, key_a).await?;
        idle_task(&service, key_b).await?;
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn locked_task_row_does_not_block_unrelated_task_controls() -> anyhow::Result<()> {
    with_lock_test_tasks(2, async |state, _, key_b| {
        let (state, service, _commands, _events) = supervisor_channels(state, 1);
        let tx_lock = emby_db::begin_tx(service.db()).await?;
        // Roll back the catalogue seed so no built-in rows are left in the shared table.
        super::catalog::ensure_builtin_tasks_tx(&tx_lock).await?;
        assert!(tasks::lock_task_by_key_tx(&tx_lock, super::REFRESH_LIBRARY_TASK_KEY).await?);
        let rows = service.list(None, None).await?;
        assert!(rows.iter().any(|row| row.id == key_b));
        let task = service
            .get(key_b)
            .await?
            .context("missing unrelated task")?;
        assert_eq!(task.state, "Idle");
        assert_eq!(
            service.dispatch_by_id(key_b).await?,
            StartTaskResult::Started
        );
        assert!(matches!(
            service.request_cancel(key_b).await?,
            tasks::CancelTaskResult::CancelRequested(key) if key == key_b
        ));
        tx_lock.rollback().await?;
        TaskSupervisor::settle_queued(&service);
        let result = terminal_result(&state, &service, key_b).await?;
        assert_eq!(result["Status"], "Cancelled");
        Ok(())
    })
    .await
}

async fn wait_for_unblocked_run(
    service: &TaskService,
    key: &str,
    started_at: DateTime<Utc>,
) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let row = loop {
        let row = tasks::get_by_key(service.db(), key)
            .await?
            .context("missing unblocked task")?;
        if row.state == "Idle"
            && !service.has_pending_run(key, started_at)
            && service.pending_undelivered_count() == 1
        {
            break row;
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "settlement for {key} starved behind a locked task"
        );
        tokio::task::yield_now().await;
    };
    assert!(row.started_at.is_none());
    let result = row.last_execution_result.context("missing settlement")?;
    assert_eq!(result["StartTimeUtc"], json!(started_at));
    assert_eq!(result["Status"], "Cancelled");
    Ok(())
}

async fn defer_queued_cancellation(
    service: &TaskService,
    key: &str,
    expected_pending: usize,
) -> anyhow::Result<DateTime<Utc>> {
    dispatch_started(service, key).await?;
    let started_at = assert_running_task(service, key).await?;
    assert!(matches!(
        tasks::request_cancel(service.db(), key).await?,
        tasks::CancelTaskResult::CancelRequested(cancelled) if cancelled == key
    ));
    assert!(is_run_cancelling(service, key, started_at).await?);

    for _ in 0..=super::supervisor::TASK_COMPLETION_RETRY_DELAYS.len() {
        service.fail_next_settlement("defer queued completion");
    }
    TaskSupervisor::settle_queued(service);
    timeout(SUPERVISOR_TIMEOUT, async {
        while service.pending_undelivered_count() != expected_pending
            || !service.has_pending_run(key, started_at)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .with_context(|| format!("queued cancellation for {key} did not reach the retry worker"))?;
    Ok(started_at)
}

async fn assert_locked_retry(
    service: &TaskService,
    blocker_pid: i32,
    key: &str,
    started_at: DateTime<Utc>,
    round: usize,
) -> anyhow::Result<()> {
    let outcome = service.settle_pending_undelivered().await;
    match outcome {
        Err(err) if err.sqlstate_code().as_deref() == Some("55P03") => {}
        other => anyhow::bail!("round {round} expected SQLSTATE 55P03 for {key}, got {other:?}"),
    }
    assert!(!tasks::has_blocked_lock_waiter(service.db(), blocker_pid).await?);
    let row = tasks::get_by_key(service.db(), key)
        .await?
        .context("missing blocked task")?;
    assert_eq!(row.state, "Cancelling");
    assert_eq!(row.started_at, Some(started_at));
    assert_eq!(service.pending_undelivered_count(), 1);
    assert!(service.has_pending_run(key, started_at));
    Ok(())
}

fn assert_cancelled_pair(
    events: &mut mpsc::Receiver<WebhookEvent>,
    key_a: &str,
    key_b: &str,
) -> anyhow::Result<()> {
    let mut keys = Vec::new();
    while let Ok(event) = events.try_recv() {
        let WebhookEvent::ScheduledTask {
            kind: TaskWebhookKind::Cancelled,
            task_key,
            error_message: None,
            ..
        } = event
        else {
            anyhow::bail!("expected only user cancellation webhooks");
        };
        keys.push(task_key);
    }
    keys.sort_unstable();
    assert_eq!(keys, [key_a, key_b]);
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn blocked_settlement_does_not_starve_unrelated_pending_run() -> anyhow::Result<()> {
    with_lock_test_tasks(2, async |state, key_a, key_b| {
        let (state, service, _commands, mut events) = supervisor_channels(state, 2);
        let (retry_ready, resume_retry) = service.arm_retry_worker_gate();
        let started_a = defer_queued_cancellation(&service, key_a, 1).await?;
        timeout(SUPERVISOR_TIMEOUT, retry_ready).await??;

        // Hold one connection throughout all six rounds, leaving just one for retries and probes.
        let blocker = emby_db::begin_tx(service.db()).await?;
        assert!(tasks::lock_task_by_key_tx(&blocker, key_a).await?);
        let blocker_pid = blocker.backend_pid().await?;
        for round in 1..=5 {
            assert_locked_retry(&service, blocker_pid, key_a, started_a, round).await?;
        }

        let started_b = defer_queued_cancellation(&service, key_b, 2).await?;
        assert_locked_retry(&service, blocker_pid, key_a, started_a, 6).await?;
        let result = idle_task(&service, key_b)
            .await?
            .last_execution_result
            .context("missing cancellation result for the unblocked task")?;
        assert_user_cancelled_result(&result, started_b);
        assert!(!service.has_pending_run(key_b, started_b));

        blocker.rollback().await?;
        resume_and_drain_settlements(&service, resume_retry).await;
        let result = terminal_result(&state, &service, key_a).await?;
        assert_user_cancelled_result(&result, started_a);
        assert_cancelled_pair(&mut events, key_a, key_b)
    })
    .await
}

async fn claim_batch_run(
    tx: &emby_db::DbTransaction,
    key: &str,
) -> anyhow::Result<tasks::ClaimedTaskRun> {
    let claim = tasks::start_returning_run_tx(tx, key).await?;
    let tasks::StartTaskRunResult::Started(run) = claim else {
        anyhow::bail!("could not claim task {key}");
    };
    assert_eq!(run.key, key);
    Ok(run)
}

async fn arrange_receiver_drop(mut commands: mpsc::Receiver<TaskCommand>, close_on_send: bool) {
    if !close_on_send {
        drop(commands);
        return;
    }

    // There is no await between the two receiver checks. Drop the waiting
    // receiver synchronously when the first permit sends its command.
    struct DropOnSend(Mutex<Option<mpsc::Receiver<TaskCommand>>>);

    impl std::task::Wake for DropOnSend {
        fn wake(self: Arc<Self>) {
            drop(lock_unpoisoned(&self.0).take());
        }
    }

    // Reproduce a depleted budget at registration. Bound the loop by
    // Tokio's u8 budget so an unconstrained test fails instead of spinning.
    for _ in 0..u8::MAX {
        if !coop::has_budget_remaining() {
            break;
        }
        coop::consume_budget().await;
    }
    assert!(!coop::has_budget_remaining());

    let receiver = Arc::new(DropOnSend(Mutex::new(None)));
    let waker = std::task::Waker::from(receiver.clone());
    let mut cx = std::task::Context::from_waker(&waker);
    // With no cooperative budget, recv can yield before installing our waker.
    // Exempt just the one poll that registers it on the empty channel.
    let recv = coop::unconstrained(commands.recv());
    assert!(std::pin::pin!(recv).poll(&mut cx).is_pending());
    *lock_unpoisoned(&receiver.0) = Some(commands);
}

async fn pause_before_locked_retry(
    service: &TaskService,
    blocker_pid: i32,
    key: &str,
    started_at: DateTime<Utc>,
) -> anyhow::Result<oneshot::Sender<()>> {
    // A retry temporarily removes its guard from the map. Pause the next pass
    // so the pending-run check observes the retained entry between attempts.
    let (retry_ready, resume) = service.arm_retry_worker_gate();
    timeout(SUPERVISOR_TIMEOUT, retry_ready).await??;
    assert!(!tasks::has_blocked_lock_waiter(service.db(), blocker_pid).await?);
    assert_eq!(assert_running_task(service, key).await?, started_at);
    assert_eq!(service.pending_undelivered_count(), 1);
    assert!(service.has_pending_run(key, started_at));
    Ok(resume)
}

async fn claim_run_pair(
    service: &TaskService,
    key_a: &str,
    key_b: &str,
) -> anyhow::Result<(
    Vec<super::service::RunCancellationGuard>,
    [DateTime<Utc>; 2],
)> {
    let tx = emby_db::begin_tx(service.db()).await?;
    let run_a = claim_batch_run(&tx, key_a).await?;
    let run_b = claim_batch_run(&tx, key_b).await?;
    let started_a = run_a.started_at;
    let started_b = run_b.started_at;
    let run_a = service.track_run(run_a);
    let run_b = service.track_run(run_b);
    tx.commit().await?;
    Ok((vec![run_a, run_b], [started_a, started_b]))
}

async fn assert_batch_retained_on_drop(
    state: &ServiceFactory,
    service: &TaskService,
    runs: Vec<super::service::RunCancellationGuard>,
    permits: Vec<mpsc::OwnedPermit<TaskCommand>>,
) {
    let mut batch = Box::pin(service.enqueue_or_settle_batch(runs, permits));
    assert!(futures_util::poll!(&mut batch).is_pending());
    assert!(service.sender().is_closed());
    assert_eq!(service.settlement_attempt_count(), 1);
    assert_eq!(service.pending_undelivered_count(), 2);
    assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    drop(batch);
    assert_eq!(service.pending_undelivered_count(), 2);
}

async fn check_closed_receiver_batch(
    state: ServiceFactory,
    key_a: &str,
    key_b: &str,
    close_on_send: bool,
) -> anyhow::Result<()> {
    let (state, service, commands, events) = supervisor_channels(state, 2);
    let (runs, [started_a, started_b]) = claim_run_pair(&service, key_a, key_b).await?;
    let permits = vec![
        service.sender().clone().try_reserve_owned()?,
        service.sender().clone().try_reserve_owned()?,
    ];
    let blocker = emby_db::begin_tx(service.db()).await?;
    assert!(tasks::lock_task_by_key_tx(&blocker, key_a).await?);
    let blocker_pid = blocker.backend_pid().await?;
    // Hold the pool's other connection until the batch is dropped. The row lock
    // alone cannot suspend a NOWAIT settlement.
    let spare = emby_db::begin_tx(service.db()).await?;
    arrange_receiver_drop(commands, close_on_send).await;
    assert_eq!(service.sender().is_closed(), !close_on_send);

    assert_batch_retained_on_drop(&state, &service, runs, permits).await;
    assert!(service.has_pending_run(key_a, started_a));
    assert!(service.has_pending_run(key_b, started_b));
    spare.rollback().await?;

    wait_for_unblocked_run(&service, key_b, started_b).await?;
    let resume_retry = pause_before_locked_retry(&service, blocker_pid, key_a, started_a).await?;
    blocker.rollback().await?;
    resume_and_drain_settlements(&service, resume_retry).await;
    let result = terminal_result(&state, &service, key_a).await?;
    assert_eq!(result["StartTimeUtc"], json!(started_a));
    assert_eq!(result["Status"], "Cancelled");
    assert!(events.is_empty());
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn closed_receiver_batch_registers_all_runs_before_first_settlement_await()
-> anyhow::Result<()> {
    with_lock_test_tasks(2, async |state, key_a, key_b| {
        check_closed_receiver_batch(state.clone(), key_a, key_b, false).await?;
        check_closed_receiver_batch(state, key_a, key_b, true).await
    })
    .await
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn user_cancel_before_registration_beats_later_shutdown() -> anyhow::Result<()> {
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    for close_receiver in [false, true] {
        let (state, service, commands, mut events) = supervisor_test_state().await?;
        let server = Arc::new(FakeServer::default());
        let (stop, shutdown) = watch::channel(false);
        let (supervisor, queued) = if close_receiver {
            (Some(server.spawn(&service, commands, shutdown)), None)
        } else {
            (None, Some(commands))
        };
        let (persisted, resume) = service.arm_after_persist_gate();
        let producer = service.clone();
        let dispatch = tokio::spawn(async move { producer.dispatch_by_id(id).await });
        timeout(SUPERVISOR_TIMEOUT, persisted).await??;
        let started_at = assert_running_task(&service, id).await?;
        assert!(!service.wait_for_claims(Duration::ZERO).await);
        assert!(service.claimed_keys().is_empty());
        assert!(state.jobs.wait_for_active_jobs(Duration::ZERO).await);

        assert!(matches!(
            timeout(SUPERVISOR_TIMEOUT, service.request_cancel(id)).await??,
            tasks::CancelTaskResult::CancelRequested(cancelled) if cancelled == key
        ));
        assert!(is_run_cancelling(&service, key, started_at).await?);
        service.stop_accepting();
        stop.send_replace(true);
        if let Some(supervisor) = supervisor {
            timeout(SUPERVISOR_TIMEOUT, supervisor).await??;
        }
        assert_eq!(service.sender().is_closed(), close_receiver);
        state.jobs.cancel_all_jobs(CancelReason::ServerShutdown);
        TaskSupervisor::settle_queued(&service);

        assert!(resume.send(()).is_ok());
        let outcome = timeout(SUPERVISOR_TIMEOUT, dispatch).await??;
        assert!(service.wait_for_claims(SUPERVISOR_TIMEOUT).await);
        if queued.is_some() {
            assert_eq!(outcome?, StartTaskResult::Started);
            assert_eq!(service.claimed_keys(), [key]);
        } else {
            assert!(matches!(outcome, Err(AppError::ServiceUnavailable(_))));
        }
        TaskSupervisor::settle_queued(&service);
        if let Some(mut commands) = queued {
            assert_eq!(commands.try_recv()?.task_key, key);
        }
        let result = terminal_result(&state, &service, id).await?;
        assert_user_cancelled(&result, &mut events, id, key, started_at)?;
        assert!(lock_unpoisoned(&server.calls).is_empty());
    }
    Ok(())
}

async fn library_refresh_id(service: &TaskService) -> anyhow::Result<String> {
    let task = tasks::get_by_key(service.db(), super::REFRESH_LIBRARY_TASK_KEY)
        .await?
        .context("missing library refresh task")?;
    Ok(task.id)
}

async fn start_scan(
    service: &TaskService,
    server: &FakeServer,
    id: &str,
) -> anyhow::Result<DateTime<Utc>> {
    dispatch_started(service, id).await?;
    timeout(SUPERVISOR_TIMEOUT, server.scan_started.notified()).await?;
    assert_running_task(service, id).await
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn completion_recomputes_next_run_from_trigger_changed_while_running() -> anyhow::Result<()> {
    let (state, service, commands, _events) = supervisor_test_state().await?;
    let id = library_refresh_id(&service).await?;
    let server = Arc::new(FakeServer::default());
    let (stop, shutdown) = watch::channel(false);
    let supervisor = server.spawn(&service, commands, shutdown);
    let hourly = super::triggers::hourly_triggers();
    let four_hours = super::triggers::interval_triggers(4 * super::triggers::TICKS_PER_HOUR);

    for updated in [daily_at_two(), four_hours.clone()] {
        assert!(service.update_triggers(&id, hourly.clone()).await?);
        let started = start_scan(&service, &server, &id).await?;
        assert!(service.update_triggers(&id, updated.clone()).await?);
        assert_eq!(assert_running_task(&service, &id).await?, started);
        server.finish_scan.notify_one();

        let result = terminal_result(&state, &service, &id).await?;
        assert_eq!(result["Status"], "Completed");
        assert_eq!(result["StartTimeUtc"], json!(started));
        let end: DateTime<Utc> = serde_json::from_value(result["EndTimeUtc"].clone())?;
        let expected = super::next_run_after(&updated, end)
            .map_err(anyhow::Error::msg)?
            .context("missing next run for the updated schedule")?
            .trunc_subsecs(6);
        let row = idle_task(&service, &id).await?;
        assert_eq!(row.triggers, updated);
        assert_eq!(row.next_run_at, Some(expected));
        if updated == four_hours {
            let old_next = (end + chrono::Duration::hours(1)).trunc_subsecs(6);
            assert_ne!(row.next_run_at, Some(old_next));
        }
    }
    stop.send_replace(true);
    timeout(SUPERVISOR_TIMEOUT, supervisor).await??;
    Ok(())
}

async fn wait_for_scan_stop_commit(
    service: &TaskService,
    started_at: DateTime<Utc>,
    stop: impl Future<Output = AppResult<tasks::CancelTaskResult>>,
    persisted: oneshot::Receiver<()>,
) -> anyhow::Result<()> {
    // Drive the HTTP future through the write, then leave it suspended at the gate.
    tokio::select! {
        _ = stop => anyhow::bail!("stop returned before the cancellation gate"),
        ready = timeout(SUPERVISOR_TIMEOUT, persisted) => ready??,
    }
    assert!(is_run_cancelling(service, super::REFRESH_LIBRARY_TASK_KEY, started_at).await?);
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn delayed_cancel_ack_does_not_cancel_restarted_run() -> anyhow::Result<()> {
    let (state, service, commands, mut events) = supervisor_test_state().await?;
    let server = Arc::new(FakeServer::default());
    let (shutdown_tx, shutdown) = watch::channel(false);
    let supervisor = server.spawn(&service, commands, shutdown);
    let key = super::REFRESH_LIBRARY_TASK_KEY;
    let id = library_refresh_id(&service).await?;
    let first = start_scan(&service, &server, &id).await?;
    let (persisted, resume) = service.arm_after_cancel_persist_gate();
    let mut stop = Box::pin(service.request_cancel(&id));
    wait_for_scan_stop_commit(&service, first, &mut stop, persisted).await?;

    // Run A finishes naturally while only PostgreSQL knows about its cancellation.
    server.finish_scan.notify_one();
    let result = terminal_result(&state, &service, &id).await?;
    assert_user_cancelled(&result, &mut events, &id, key, first)?;
    assert!(server.scan_cancelled.notified().now_or_never().is_none());

    let second = start_scan(&service, &server, &id).await?;
    assert!(second > first);
    assert!(resume.send(()).is_ok());
    assert!(matches!(
        timeout(SUPERVISOR_TIMEOUT, stop).await??,
        tasks::CancelTaskResult::CancelRequested(cancelled) if cancelled == key
    ));
    assert_eq!(assert_running_task(&service, &id).await?, second);
    assert!(server.scan_cancelled.notified().now_or_never().is_none());
    server.finish_scan.notify_one();
    let result = terminal_result(&state, &service, &id).await?;
    assert_eq!(result["StartTimeUtc"], json!(second));
    assert_eq!(result["Status"], "Completed");
    assert!(server.scan_cancelled.notified().now_or_never().is_none());
    assert_completed_webhook(&mut events, key)?;
    shutdown_tx.send_replace(true);
    timeout(SUPERVISOR_TIMEOUT, supervisor).await??;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn dropped_http_stop_request_still_signals_and_repeated_stop_resignals() -> anyhow::Result<()>
{
    let (state, service, commands, mut events) = supervisor_test_state().await?;
    let server = Arc::new(FakeServer::default());
    let (shutdown_tx, shutdown) = watch::channel(false);
    let supervisor = server.spawn(&service, commands, shutdown);
    let key = super::REFRESH_LIBRARY_TASK_KEY;
    let id = library_refresh_id(&service).await?;
    let first = start_scan(&service, &server, &id).await?;
    let (persisted, resume) = service.arm_after_cancel_persist_gate();
    let mut stop = Box::pin(service.request_cancel(&id));
    wait_for_scan_stop_commit(&service, first, &mut stop, persisted).await?;
    assert!(server.scan_cancelled.notified().now_or_never().is_none());
    drop(stop);
    assert!(resume.send(()).is_ok());
    timeout(SUPERVISOR_TIMEOUT, server.scan_cancelled.notified()).await?;
    server.finish_scan.notify_one();
    let result = terminal_result(&state, &service, &id).await?;
    assert_user_cancelled(&result, &mut events, &id, key, first)?;

    // Persist the second stop without notifying the worker, then repeat it via the service.
    let second = start_scan(&service, &server, &id).await?;
    assert!(second > first);
    assert!(matches!(
        tasks::request_cancel(service.db(), &id).await?,
        tasks::CancelTaskResult::CancelRequested(cancelled) if cancelled == key
    ));
    assert!(is_run_cancelling(&service, key, second).await?);
    assert!(server.scan_cancelled.notified().now_or_never().is_none());
    assert!(matches!(
        timeout(SUPERVISOR_TIMEOUT, service.request_cancel(&id)).await??,
        tasks::CancelTaskResult::NotRunning
    ));
    timeout(SUPERVISOR_TIMEOUT, server.scan_cancelled.notified()).await?;
    server.finish_scan.notify_one();
    let result = terminal_result(&state, &service, &id).await?;
    assert_user_cancelled(&result, &mut events, &id, key, second)?;
    shutdown_tx.send_replace(true);
    timeout(SUPERVISOR_TIMEOUT, supervisor).await??;
    Ok(())
}

fn restart_after_shutdown(
    state: &ServiceFactory,
) -> anyhow::Result<(ServiceFactory, TaskService, mpsc::Receiver<TaskCommand>)> {
    // Shutdown is sticky. Reuse the same session's temporary table with fresh job tracking.
    let (restarted, _, _) = ServiceFactory::new(
        state.db.clone(),
        (*state.config).clone(),
        state.indexing.fs_event_tx.clone(),
    );
    let restarted = restarted.with_webhook_sender(
        state
            .library_events()
            .webhook_tx
            .clone()
            .context("missing webhook sender")?,
    );
    let (service, commands) = TaskService::channel(restarted.task_context(), 1);
    Ok((restarted, service, commands))
}

async fn assert_retained_terminal_write(
    state: &ServiceFactory,
    service: &TaskService,
    events: &mpsc::Receiver<WebhookEvent>,
    started_at: DateTime<Utc>,
    shutting_down: bool,
) -> anyhow::Result<()> {
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    assert_eq!(assert_running_task(service, id).await?, started_at);
    assert_eq!(service.pending_undelivered_count(), 1);
    assert!(service.has_pending_run(key, started_at));
    assert!(!service.wait_for_pending_settlements(Duration::ZERO).await);
    assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    assert!(events.is_empty());
    if !shutting_down {
        assert_eq!(
            timeout(SUPERVISOR_TIMEOUT, service.dispatch_by_id(id)).await??,
            StartTaskResult::NotIdle
        );
    }
    Ok(())
}

async fn assert_transient_sqlstates_retained(
    state: &ServiceFactory,
    service: &TaskService,
    key: &str,
    started_at: DateTime<Utc>,
) -> anyhow::Result<()> {
    // The initial I/O fault and all retryable SQLSTATEs must retain the same run.
    for transient in ["55P03", "40001", "40003"] {
        assert!(service.has_pending_run(key, started_at));
        service.fail_next_settlement_error(settlement_sqlstate(transient));
        assert!(matches!(
            service.settle_pending_undelivered().await,
            Err(error) if error.sqlstate_code().as_deref() == Some(transient)
        ));
        assert_eq!(service.pending_undelivered_count(), 1);
        assert!(!state.jobs.wait_for_active_jobs(Duration::ZERO).await);
    }
    assert!(service.has_pending_run(key, started_at));
    Ok(())
}

async fn assert_permanent_settlement_released(
    state: &ServiceFactory,
    service: &TaskService,
    id: &str,
    key: &str,
    started_at: DateTime<Utc>,
    events: &mpsc::Receiver<WebhookEvent>,
) -> anyhow::Result<()> {
    assert_eq!(service.permanent_settlement_failure_count(), 1);
    assert_eq!(service.pending_undelivered_count(), 0);
    assert!(!service.has_pending_run(key, started_at));
    assert_no_claims(state, service).await;
    assert!(!state.jobs.cancel_running_task(key));
    assert_eq!(service.settle_pending_undelivered().await?, 0);
    // A failed write leaves the row for startup recovery and must not emit success.
    assert_eq!(assert_running_task(service, id).await?, started_at);
    assert!(events.is_empty());
    Ok(())
}

async fn check_permanent_settlement(code: &str, deferred: bool) -> anyhow::Result<()> {
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    let (state, service, _commands, events) = supervisor_test_state().await?;
    let resume = if deferred {
        service.fail_next_claim_commit_lost_ack();
        Some(defer_claim_recovery(&service, id, "connection reset").await?)
    } else {
        dispatch_started(&service, id).await?;
        None
    };
    let started_at = assert_running_task(&service, id).await?;
    assert_eq!(service.permanent_settlement_failure_count(), 0);
    let before = service.settlement_attempt_count();
    service.fail_next_settlement_error(settlement_sqlstate(code));
    if let Some(resume) = resume {
        assert!(matches!(
            service.settle_pending_undelivered().await,
            Err(error) if error.sqlstate_code().as_deref() == Some(code)
        ));
        assert!(resume.send(()).is_ok());
    } else {
        TaskSupervisor::settle_queued(&service);
        assert!(state.jobs.wait_for_active_jobs(SUPERVISOR_TIMEOUT).await);
    }
    assert_eq!(service.settlement_attempt_count(), before + 1);
    assert_permanent_settlement_released(&state, &service, id, key, started_at, &events).await
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn permanent_settlement_error_stops_retry_and_releases_ownership() -> anyhow::Result<()> {
    for code in [
        "22P02", "42P01", "23514", "08P01", "53400", "57014", "57P04",
    ] {
        check_permanent_settlement(code, false).await?;
        check_permanent_settlement(code, true).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn exhausted_terminal_write_retries_retain_ownership_until_recovery() -> anyhow::Result<()> {
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    for shutting_down in [false, true] {
        let (state, service, commands, mut events) = supervisor_test_state().await?;
        let server = Arc::new(FakeServer::default());
        let (stop, shutdown) = watch::channel(false);
        let (retry_ready, resume_retry) = service.arm_retry_worker_gate();
        for attempt in 1..=4 {
            service.fail_next_settlement(format!("terminal write failure {attempt}"));
        }

        // Capture the run identity before either consumer can take the claim.
        dispatch_started(&service, id).await?;
        let first = assert_running_task(&service, id).await?;
        let supervisor = if shutting_down {
            service.stop_accepting();
            assert_eq!(state.jobs.cancel_all_jobs(CancelReason::ServerShutdown), 1);
            TaskSupervisor::settle_queued(&service);
            drop(commands);
            None
        } else {
            Some(server.spawn(&service, commands, shutdown.clone()))
        };
        timeout(Duration::from_secs(10), retry_ready)
            .await
            .context("terminal write never reached the recovery worker")??;
        assert_retained_terminal_write(&state, &service, &events, first, shutting_down).await?;
        assert!(resume_retry.send(()).is_ok());
        assert!(
            service
                .wait_for_pending_settlements(SUPERVISOR_TIMEOUT)
                .await
        );
        let result = terminal_result(&state, &service, id).await?;
        assert!(!service.has_pending_run(key, first));
        assert_eq!(result["StartTimeUtc"], json!(first));

        let (state, service, supervisor) = if let Some(supervisor) = supervisor {
            assert_eq!(result["Status"], "Completed");
            assert_completed_webhook(&mut events, key)?;
            assert_eq!(*lock_unpoisoned(&server.calls), [key]);
            (state, service, supervisor)
        } else {
            assert_shutdown_result(&result);
            assert!(events.is_empty());
            assert!(lock_unpoisoned(&server.calls).is_empty());
            let (state, service, commands) = restart_after_shutdown(&state)?;
            let supervisor = server.spawn(&service, commands, shutdown);
            (state, service, supervisor)
        };

        dispatch_started(&service, id).await?;
        let result = terminal_result(&state, &service, id).await?;
        let second: DateTime<Utc> = serde_json::from_value(result["StartTimeUtc"].clone())?;
        assert!(second > first);
        assert_eq!(result["Status"], "Completed");
        assert_completed_webhook(&mut events, key)?;
        stop.send_replace(true);
        timeout(SUPERVISOR_TIMEOUT, supervisor).await??;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn shutdown_first_cancellation_beats_later_user_stop() -> anyhow::Result<()> {
    let (state, service, commands, events) = supervisor_test_state().await?;
    let server = Arc::new(FakeServer::default());
    let (stop, shutdown) = watch::channel(false);
    let supervisor = server.spawn(&service, commands, shutdown);
    let id = library_refresh_id(&service).await?;
    let started_at = start_scan(&service, &server, &id).await?;

    service.stop_accepting();
    stop.send_replace(true);
    assert_eq!(state.jobs.cancel_all_jobs(CancelReason::ServerShutdown), 1);
    timeout(SUPERVISOR_TIMEOUT, server.scan_cancelled.notified()).await?;
    assert!(matches!(
        timeout(SUPERVISOR_TIMEOUT, service.request_cancel(&id)).await?,
        Err(AppError::ServiceUnavailable(_))
    ));
    assert_eq!(assert_running_task(&service, &id).await?, started_at);

    // A stop already in flight can still commit while the scan cleans up.
    let key = super::REFRESH_LIBRARY_TASK_KEY;
    assert!(matches!(
        tasks::request_cancel_returning_run(service.db(), &id).await?,
        tasks::CancelTaskRunResult::CancelRequested(run)
            if run.key == key && run.started_at == started_at
    ));
    assert!(is_run_cancelling(&service, key, started_at).await?);
    server.finish_scan.notify_one();
    let result = terminal_result(&state, &service, &id).await?;
    timeout(SUPERVISOR_TIMEOUT, supervisor).await??;
    assert_eq!(result["StartTimeUtc"], json!(started_at));
    assert_shutdown_result(&result);
    assert!(events.is_empty());
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn lost_terminal_commit_ack_still_wakes_scheduler_without_duplicate_webhook()
-> anyhow::Result<()> {
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let mut wakeups = Vec::new();
    for exhaust_immediate in [false, true] {
        let (state, service, commands, events) = supervisor_test_state().await?;
        let hourly = json!([{"Type": "IntervalTrigger", "IntervalTicks": 36_000_000_000_i64}]);
        let next = super::next_run_after(&hourly, Utc::now()).map_err(anyhow::Error::msg)?;
        assert!(tasks::set_schedule(service.db(), id, hourly, next).await?);

        let retry_gate = if exhaust_immediate {
            for attempt in 1..=3 {
                service.fail_next_settlement(format!("terminal write failure {attempt}"));
            }
            Some(service.arm_retry_worker_gate())
        } else {
            None
        };
        let (committed, lose_ack) = service.arm_lost_ack_gate();
        let server = Arc::new(FakeServer::default());
        let (stop, shutdown) = watch::channel(false);
        let supervisor = server.spawn(&service, commands, shutdown);
        dispatch_started(&service, id).await?;
        timeout(SUPERVISOR_TIMEOUT, committed).await??;
        let row = idle_task(&service, id).await?;
        assert!(row.next_run_at.is_some());
        let committed_result = row
            .last_execution_result
            .context("missing committed result")?;
        assert_eq!(committed_result["Status"], "Completed");
        assert!(events.is_empty());

        // Enable the scheduler waiter just before the retry that observes the idle row.
        let resume = if let Some((retry_ready, resume_retry)) = retry_gate {
            assert!(lose_ack.send(()).is_ok());
            timeout(SUPERVISOR_TIMEOUT, retry_ready).await??;
            assert_eq!(service.pending_undelivered_count(), 1);
            resume_retry
        } else {
            lose_ack
        };
        let woke = service.settlements().notified();
        tokio::pin!(woke);
        assert!(!woke.as_mut().enable());
        assert!(resume.send(()).is_ok());
        if exhaust_immediate {
            assert!(
                service
                    .wait_for_pending_settlements(SUPERVISOR_TIMEOUT)
                    .await
            );
        }
        assert_eq!(
            terminal_result(&state, &service, id).await?,
            committed_result
        );
        wakeups.push(woke.now_or_never().is_some());
        assert!(events.is_empty());
        stop.send_replace(true);
        timeout(SUPERVISOR_TIMEOUT, supervisor).await??;
    }
    assert_eq!(
        wakeups,
        [true, true],
        "scheduler wakeups [immediate, deferred]"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn late_in_flight_stop_after_shutdown_cannot_override_pre_registration_shutdown()
-> anyhow::Result<()> {
    let (state, service, mut commands, events) = supervisor_test_state().await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    let (persisted, resume_claim) = service.arm_after_persist_gate();
    let producer = service.clone();
    let dispatch = tokio::spawn(async move { producer.dispatch_by_id(id).await });
    timeout(SUPERVISOR_TIMEOUT, persisted).await??;
    let started_at = assert_running_task(&service, id).await?;
    assert!(service.claimed_keys().is_empty());
    assert!(!service.wait_for_claims(Duration::ZERO).await);

    // The stop passed admission, but its database write is still pending.
    let (before_db, resume_stop) = service.arm_before_cancel_db_gate();
    let canceller = service.clone();
    let stop = tokio::spawn(async move { canceller.request_cancel(id).await });
    timeout(SUPERVISOR_TIMEOUT, before_db).await??;
    assert_eq!(assert_running_task(&service, id).await?, started_at);
    service.stop_accepting();
    assert_eq!(state.jobs.cancel_all_jobs(CancelReason::ServerShutdown), 0);

    assert!(resume_stop.send(()).is_ok());
    assert!(matches!(
        timeout(SUPERVISOR_TIMEOUT, stop).await??,
        Err(AppError::ServiceUnavailable(_))
    ));
    assert!(!is_run_cancelling(&service, key, started_at).await?);
    assert!(service.claimed_keys().is_empty());
    assert!(resume_claim.send(()).is_ok());
    let outcome = timeout(SUPERVISOR_TIMEOUT, dispatch).await??;
    assert_eq!(outcome?, StartTaskResult::Started);
    assert!(service.wait_for_claims(SUPERVISOR_TIMEOUT).await);
    TaskSupervisor::settle_queued(&service);
    assert_eq!(commands.try_recv()?.task_key, key);
    let result = terminal_result(&state, &service, id).await?;
    assert_eq!(result["StartTimeUtc"], json!(started_at));
    assert_shutdown_result(&result);
    assert!(events.is_empty());
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn pre_db_stop_pending_past_shutdown_timeout_cannot_override_shutdown() -> anyhow::Result<()>
{
    for registered in [true, false] {
        let (state, service, mut commands, events) = supervisor_test_state().await?;
        let (id, started_at) = if registered {
            let server = Arc::new(FakeServer::default());
            let id = library_refresh_id(&service).await?;
            let key = super::REFRESH_LIBRARY_TASK_KEY;
            let (_shutdown_tx, shutdown) = watch::channel(false);
            let supervisor = server.spawn(&service, commands, shutdown);
            let started_at = start_scan(&service, &server, &id).await?;
            check_pre_db_stop_timeout(&service, &id, key, started_at, Some(&server)).await?;
            server.finish_scan.notify_one();
            timeout(SUPERVISOR_TIMEOUT, supervisor).await??;
            (id, started_at)
        } else {
            let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
            let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
            let (persisted, resume_claim) = service.arm_after_persist_gate();
            let producer = service.clone();
            let dispatch = tokio::spawn(async move { producer.dispatch_by_id(id).await });
            timeout(SUPERVISOR_TIMEOUT, persisted).await??;
            let started_at = assert_running_task(&service, id).await?;
            assert!(service.claimed_keys().is_empty());
            assert!(!service.wait_for_claims(Duration::ZERO).await);
            check_pre_db_stop_timeout(&service, id, key, started_at, None).await?;
            assert!(resume_claim.send(()).is_ok());
            let outcome = timeout(SUPERVISOR_TIMEOUT, dispatch).await??;
            assert_eq!(outcome?, StartTaskResult::Started);
            assert!(service.wait_for_claims(SUPERVISOR_TIMEOUT).await);
            TaskSupervisor::settle_queued(&service);
            assert_eq!(commands.try_recv()?.task_key, key);
            (id.to_owned(), started_at)
        };

        let result = terminal_result(&state, &service, &id).await?;
        assert_eq!(result["StartTimeUtc"], json!(started_at));
        assert_shutdown_result(&result);
        assert!(events.is_empty());
    }
    Ok(())
}

async fn check_pre_db_stop_timeout(
    service: &TaskService,
    id: &str,
    key: &str,
    started_at: DateTime<Utc>,
    server: Option<&FakeServer>,
) -> anyhow::Result<()> {
    let state = service.context();
    let (before_db, resume_stop) = service.arm_before_cancel_db_gate();
    let canceller = service.clone();
    let task_id = id.to_owned();
    let stop = tokio::spawn(async move { canceller.request_cancel(&task_id).await });
    timeout(SUPERVISOR_TIMEOUT, before_db).await??;
    assert_eq!(assert_running_task(service, id).await?, started_at);

    service.begin_shutdown(Duration::ZERO).await;
    assert!(*state.jobs.subscribe_job_shutdown().borrow());
    assert!(!service.wait_for_cancels(Duration::ZERO).await);
    if let Some(server) = server {
        timeout(SUPERVISOR_TIMEOUT, server.scan_cancelled.notified()).await?;
    }
    assert!(resume_stop.send(()).is_ok());
    assert!(matches!(
        timeout(SUPERVISOR_TIMEOUT, stop).await??,
        Err(AppError::ServiceUnavailable(_))
    ));
    assert!(!is_run_cancelling(service, key, started_at).await?);

    // A write after the broadcast must not count as an unresolved pre-shutdown stop.
    assert!(matches!(
        tasks::request_cancel_returning_run(service.db(), id).await?,
        tasks::CancelTaskRunResult::CancelRequested(run)
            if run.key == key && run.started_at == started_at
    ));
    assert!(is_run_cancelling(service, key, started_at).await?);
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn committed_user_stop_pending_delivery_beats_later_shutdown() -> anyhow::Result<()> {
    let key = super::REFRESH_LIBRARY_TASK_KEY;
    for registered in [true, false] {
        let (state, service, commands, mut events) = supervisor_test_state().await?;
        let server = Arc::new(FakeServer::default());
        let id = library_refresh_id(&service).await?;
        let (_shutdown_tx, shutdown) = watch::channel(false);
        let (started_at, supervisor, pending) = if registered {
            let supervisor = server.spawn(&service, commands, shutdown);
            let started_at = start_scan(&service, &server, &id).await?;
            (started_at, Some(supervisor), None)
        } else {
            let (persisted, resume_claim) = service.arm_after_persist_gate();
            let producer = service.clone();
            let task_id = id.clone();
            let dispatch = tokio::spawn(async move { producer.dispatch_by_id(&task_id).await });
            timeout(SUPERVISOR_TIMEOUT, persisted).await??;
            let started_at = assert_running_task(&service, &id).await?;
            assert!(service.claimed_keys().is_empty());
            assert!(!service.wait_for_claims(Duration::ZERO).await);
            (started_at, None, Some((resume_claim, dispatch, commands)))
        };

        let (committed, resume_stop) = service.arm_after_cancel_persist_gate();
        let mut stop = Box::pin(service.request_cancel(&id));
        wait_for_scan_stop_commit(&service, started_at, &mut stop, committed).await?;
        assert!(!service.wait_for_cancels(Duration::ZERO).await);

        // Observe shutdown starting before checking that the broadcast is still blocked.
        let (entered, shutdown_started) = oneshot::channel();
        let shutdown_service = service.clone();
        let shutdown_handle = tokio::spawn(async move {
            let _ = entered.send(());
            shutdown_service.begin_shutdown(SUPERVISOR_TIMEOUT).await
        });
        timeout(SUPERVISOR_TIMEOUT, shutdown_started).await??;
        tokio::task::yield_now().await;
        assert!(!shutdown_handle.is_finished());
        assert!(!*state.jobs.subscribe_job_shutdown().borrow());
        assert!(server.scan_cancelled.notified().now_or_never().is_none());

        assert!(resume_stop.send(()).is_ok());
        assert!(matches!(
            timeout(SUPERVISOR_TIMEOUT, stop).await??,
            tasks::CancelTaskResult::CancelRequested(cancelled) if cancelled == key
        ));
        assert_eq!(timeout(SUPERVISOR_TIMEOUT, shutdown_handle).await??, 0);
        assert!(*state.jobs.subscribe_job_shutdown().borrow());
        if let Some(supervisor) = supervisor {
            timeout(SUPERVISOR_TIMEOUT, server.scan_cancelled.notified()).await?;
            server.finish_scan.notify_one();
            timeout(SUPERVISOR_TIMEOUT, supervisor).await??;
        }
        if let Some((resume_claim, dispatch, mut commands)) = pending {
            assert!(resume_claim.send(()).is_ok());
            let outcome = timeout(SUPERVISOR_TIMEOUT, dispatch).await??;
            assert_eq!(outcome?, StartTaskResult::Started);
            assert!(service.wait_for_claims(SUPERVISOR_TIMEOUT).await);
            TaskSupervisor::settle_queued(&service);
            assert_eq!(commands.try_recv()?.task_key, key);
        }
        let result = terminal_result(&state, &service, &id).await?;
        assert_user_cancelled(&result, &mut events, &id, key, started_at)?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn non_shutdown_undelivered_settlement_preserves_committed_user_cancel() -> anyhow::Result<()>
{
    let (state, service, commands, mut events) = supervisor_test_state().await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    let (persisted, resume_claim) = service.arm_after_persist_gate();
    let producer = service.clone();
    let dispatch = tokio::spawn(async move { producer.dispatch_by_id(id).await });
    timeout(SUPERVISOR_TIMEOUT, persisted).await??;
    let started_at = assert_running_task(&service, id).await?;
    assert!(service.claimed_keys().is_empty());
    drop(commands);
    assert!(service.sender().is_closed());
    assert!(!service.is_stopping());

    // Only the database knows about this stop when the producer discovers the closed queue.
    assert!(matches!(
        tasks::request_cancel_returning_run(service.db(), id).await?,
        tasks::CancelTaskRunResult::CancelRequested(run)
            if run.key == key && run.started_at == started_at
    ));
    assert!(is_run_cancelling(&service, key, started_at).await?);
    assert!(events.is_empty());
    assert!(resume_claim.send(()).is_ok());
    assert!(matches!(
        timeout(SUPERVISOR_TIMEOUT, dispatch).await??,
        Err(AppError::InternalError(_))
    ));
    let result = terminal_result(&state, &service, id).await?;
    assert_user_cancelled(&result, &mut events, id, key, started_at)?;
    Ok(())
}

enum CancelDrain {
    Pending,
    TimedOut,
}

type PendingDispatch = (
    oneshot::Sender<()>,
    tokio::task::JoinHandle<AppResult<StartTaskResult>>,
);

async fn start_pending_stop_pair(
    service: &TaskService,
    task_ids: [&str; 2],
    registered: bool,
) -> anyhow::Result<Vec<PendingDispatch>> {
    let mut pending = Vec::new();
    for task_id in task_ids {
        if registered {
            dispatch_started(service, task_id).await?;
            continue;
        }
        let (persisted, resume) = service.arm_after_persist_gate();
        let producer = service.clone();
        let task_id = task_id.to_owned();
        let dispatch = tokio::spawn(async move { producer.dispatch_by_id(&task_id).await });
        timeout(SUPERVISOR_TIMEOUT, persisted).await??;
        pending.push((resume, dispatch));
    }
    assert_eq!(service.claimed_keys().len(), if registered { 2 } else { 0 });
    Ok(pending)
}

async fn assert_stop_pair_results(
    state: &ServiceFactory,
    service: &TaskService,
    events: &mut mpsc::Receiver<WebhookEvent>,
    id: &str,
    started_at: DateTime<Utc>,
    sibling_start: DateTime<Utc>,
) -> anyhow::Result<()> {
    let result = terminal_result(state, service, id).await?;
    let other = terminal_result(state, service, super::REFRESH_RECENT_EPISODES_TASK_ID).await?;
    assert_eq!(other["StartTimeUtc"], json!(sibling_start));
    assert_shutdown_result(&other);
    assert_user_cancelled(
        &result,
        events,
        id,
        super::REFRESH_LIBRARY_TASK_KEY,
        started_at,
    )
}

async fn begin_cancel_drain(
    state: &ServiceFactory,
    service: &TaskService,
    drain: CancelDrain,
) -> bool {
    match drain {
        CancelDrain::Pending => service.stop_accepting(),
        CancelDrain::TimedOut => {
            service.begin_shutdown(Duration::from_millis(50)).await;
        }
    }
    assert!(service.is_stopping());
    assert!(!service.wait_for_cancels(Duration::ZERO).await);
    let broadcast = matches!(drain, CancelDrain::TimedOut);
    assert_eq!(*state.jobs.subscribe_job_shutdown().borrow(), broadcast);

    broadcast
}

async fn check_pending_stop_settlement(registered: bool, drain: CancelDrain) -> anyhow::Result<()> {
    let (state, service, commands, mut events) = supervisor_state_with_capacity(2).await?;
    let id = library_refresh_id(&service).await?;
    let key = super::REFRESH_LIBRARY_TASK_KEY;
    let sibling = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let pending = start_pending_stop_pair(&service, [id.as_str(), sibling], registered).await?;
    let started_at = assert_running_task(&service, &id).await?;
    let sibling_start = assert_running_task(&service, sibling).await?;
    let (committed, resume_stop) = service.arm_after_cancel_persist_gate();
    let mut stop = Box::pin(service.request_cancel(&id));
    wait_for_scan_stop_commit(&service, started_at, &mut stop, committed).await?;

    let broadcast = begin_cancel_drain(&state, &service, drain).await;

    // Settle both runs while delivery is still paused, through either queue owner.
    drop(commands);
    for (resume, dispatch) in pending {
        assert!(resume.send(()).is_ok());
        assert!(matches!(
            timeout(SUPERVISOR_TIMEOUT, dispatch).await??,
            Err(AppError::ServiceUnavailable(_))
        ));
    }
    TaskSupervisor::settle_queued(&service);
    assert_stop_pair_results(
        &state,
        &service,
        &mut events,
        &id,
        started_at,
        sibling_start,
    )
    .await?;
    assert_eq!(*state.jobs.subscribe_job_shutdown().borrow(), broadcast);
    assert!(resume_stop.send(()).is_ok());
    assert!(matches!(
        timeout(SUPERVISOR_TIMEOUT, stop).await??,
        tasks::CancelTaskResult::CancelRequested(cancelled) if cancelled == key
    ));
    assert!(service.wait_for_cancels(Duration::ZERO).await);
    assert!(events.is_empty());
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn committed_user_stop_pending_past_shutdown_timeout_is_preserved() -> anyhow::Result<()> {
    for registered in [true, false] {
        check_pending_stop_settlement(registered, CancelDrain::TimedOut).await?;
    }

    // Also deliver to a live registration that has already received shutdown.
    let (state, service, commands, mut events) = supervisor_test_state().await?;
    let server = Arc::new(FakeServer::default());
    let (_shutdown_tx, shutdown) = watch::channel(false);
    let supervisor = server.spawn(&service, commands, shutdown);
    let id = library_refresh_id(&service).await?;
    let key = super::REFRESH_LIBRARY_TASK_KEY;
    let started_at = start_scan(&service, &server, &id).await?;
    let (committed, resume_stop) = service.arm_after_cancel_persist_gate();
    let mut stop = Box::pin(service.request_cancel(&id));
    wait_for_scan_stop_commit(&service, started_at, &mut stop, committed).await?;
    assert_eq!(service.begin_shutdown(Duration::from_millis(50)).await, 1);
    timeout(SUPERVISOR_TIMEOUT, server.scan_cancelled.notified()).await?;
    assert!(resume_stop.send(()).is_ok());
    assert!(matches!(
        timeout(SUPERVISOR_TIMEOUT, stop).await??,
        tasks::CancelTaskResult::CancelRequested(cancelled) if cancelled == key
    ));
    // A second, clean drain must not clear the original timeout.
    assert_eq!(service.begin_shutdown(SUPERVISOR_TIMEOUT).await, 0);
    server.finish_scan.notify_one();
    timeout(SUPERVISOR_TIMEOUT, supervisor).await??;
    let result = terminal_result(&state, &service, &id).await?;
    assert_user_cancelled(&result, &mut events, &id, key, started_at)?;
    Ok(())
}

#[tokio::test]
#[ignore = "Requires a disposable PostgreSQL linlang_ci_app_test database"]
async fn undelivered_settlement_during_pre_broadcast_cancel_drain_preserves_user_cancel()
-> anyhow::Result<()> {
    for registered in [false, true] {
        check_pending_stop_settlement(registered, CancelDrain::Pending).await?;
    }

    // A pre-broadcast queued write must keep its decision even if recovery runs
    // after a clean drain, when a fresh shutdown snapshot would override the stop.
    let (state, service, _commands, mut events) = supervisor_test_state().await?;
    let id = super::REFRESH_RECENT_EPISODES_TASK_ID;
    let key = super::REFRESH_RECENT_EPISODES_TASK_KEY;
    dispatch_started(&service, id).await?;
    let started_at = assert_running_task(&service, id).await?;
    assert!(matches!(
        tasks::request_cancel(service.db(), id).await?,
        tasks::CancelTaskResult::CancelRequested(cancelled) if cancelled == key
    ));
    let (retry_ready, resume_retry) = service.arm_retry_worker_gate();
    for _ in 0..=super::supervisor::TASK_COMPLETION_RETRY_DELAYS.len() {
        service.fail_next_settlement("terminal write failure");
    }
    service.stop_accepting();
    TaskSupervisor::settle_queued(&service);
    timeout(SUPERVISOR_TIMEOUT, retry_ready).await??;
    assert!(!*state.jobs.subscribe_job_shutdown().borrow());
    assert_eq!(service.begin_shutdown(SUPERVISOR_TIMEOUT).await, 1);
    assert!(resume_retry.send(()).is_ok());
    let result = terminal_result(&state, &service, id).await?;
    assert_user_cancelled(&result, &mut events, id, key, started_at)?;
    Ok(())
}
