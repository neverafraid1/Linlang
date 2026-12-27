//! Persistent scheduled-task definitions and execution state.

use std::collections::HashMap;

use chrono::{DateTime, Datelike, Duration, Utc};
use emby_core::error::{AppError, AppResult};
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    prelude::DateTimeWithTimeZone,
    sea_query::{Expr, LockBehavior, LockType, OnConflict, Query, UpdateStatement},
};
use serde_json::{Value, json};
use sqlx::PgPool;

use crate::{
    DbTransaction,
    entities::scheduled_tasks::{ActiveModel, Column, Entity as ScheduledTasks, Model},
    orm::{col_eq_any, fetch_optional_value, orm_db, orm_err},
};

pub const REFRESH_LIBRARY_TASK_KEY: &str = "RefreshLibrary";
pub const INTRO_MARKERS_TASK_KEY: &str = "markers";
pub const REFRESH_CHAPTER_IMAGES_TASK_KEY: &str = "RefreshChapterImages";
pub const REFRESH_RECENT_EPISODES_TASK_KEY: &str = "RefreshRecentEpisodes";
pub const DUCKLOG_IMPORT_TASK_KEY: &str = "DuckLogImportPlaystates";
pub const DUCKLOG_EXPORT_TASK_KEY: &str = "DuckLogExportPlaystates";
pub const TRAKT_IMPORT_TASK_KEY: &str = "TraktImportPlaystates";
pub const TRAKT_EXPORT_TASK_KEY: &str = "TraktExportPlaystates";
pub const CLEAN_PLAYBACK_REPORTING_TASK_KEY: &str = "CleanPlaybackReportingHistory";
pub const REFRESH_EXTERNAL_LISTS_TASK_KEY: &str = "RefreshExternalLists";
pub const REFRESH_LIBRARY_COVERS_TASK_KEY: &str = "RefreshLibraryCovers";

const REFRESH_LIBRARY_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770001";
const INTRO_MARKERS_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770002";
const REFRESH_CHAPTER_IMAGES_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770003";
pub const REFRESH_RECENT_EPISODES_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770004";
const DUCKLOG_IMPORT_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770005";
const DUCKLOG_EXPORT_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770006";
const TRAKT_IMPORT_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770007";
const TRAKT_EXPORT_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770008";
const CLEAN_PLAYBACK_REPORTING_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770009";
const REFRESH_EXTERNAL_LISTS_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770010";
const REFRESH_LIBRARY_COVERS_TASK_ID: &str = "e5f76bba9f97427ebaa36e0467770011";
const CATCH_UP_DEFAULT_INTERVAL_TICKS: i64 = 432_000_000_000; // 12 hours
const TICKS_PER_HOUR: i64 = 36_000_000_000;
const TICKS_PER_DAY: i64 = 864_000_000_000;

#[derive(Debug, Clone)]
pub struct TaskDefinition {
    pub id: &'static str,
    pub key: &'static str,
    pub name: &'static str,
    pub description: &'static str,
    pub category: &'static str,
    pub triggers: Value,
}

#[derive(Debug, Clone)]
pub struct ScheduledTaskRow {
    pub id: String,
    pub key: String,
    pub name: String,
    pub description: Option<String>,
    pub category: Option<String>,
    pub state: String,
    pub current_progress: Option<f32>,
    pub last_execution_result: Option<Value>,
    pub triggers: Value,
    pub is_hidden: bool,
    pub started_at: Option<DateTime<Utc>>,
    pub next_run_at: Option<DateTime<Utc>>,
}

/// Compute the next run from the stored triggers and execution end time.
pub type NextRun = fn(&Value, DateTime<Utc>) -> Option<DateTime<Utc>>;

/// Return a startup schedule for an idle task, or leave it unchanged with `None`.
pub type InitialRun = fn(&ScheduledTaskRow, DateTime<Utc>) -> Option<DateTime<Utc>>;

fn model_to_row(m: Model) -> ScheduledTaskRow {
    ScheduledTaskRow {
        id: m.id,
        key: m.key,
        name: m.name,
        description: m.description,
        category: m.category,
        state: m.state,
        current_progress: m.current_progress,
        last_execution_result: m.last_execution_result,
        triggers: m.triggers,
        is_hidden: m.is_hidden,
        started_at: m.started_at.map(|dt| dt.with_timezone(&Utc)),
        next_run_at: m.next_run_at.map(|dt| dt.with_timezone(&Utc)),
    }
}

struct BuiltinTask {
    id: &'static str,
    key: &'static str,
    name: &'static str,
    description: &'static str,
    category: &'static str,
    default_triggers: fn() -> Value,
}

const BUILTIN_TASKS: [BuiltinTask; 11] = [
    BuiltinTask {
        id: REFRESH_LIBRARY_TASK_ID,
        key: REFRESH_LIBRARY_TASK_KEY,
        name: "扫描媒体库",
        description: "扫描媒体库中的新增和已更新文件。",
        category: "媒体库",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: INTRO_MARKERS_TASK_ID,
        key: INTRO_MARKERS_TASK_KEY,
        name: "检测剧集片头片尾",
        description: "为已启用的剧集检测片头和片尾的起止时间。",
        category: "媒体库",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: REFRESH_CHAPTER_IMAGES_TASK_ID,
        key: REFRESH_CHAPTER_IMAGES_TASK_KEY,
        name: "提取视频预览缩略图",
        description: "为视频生成预览缩略图。",
        category: "媒体库",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: REFRESH_RECENT_EPISODES_TASK_ID,
        key: REFRESH_RECENT_EPISODES_TASK_KEY,
        name: "追更元数据刷新",
        description: "为近期入库或播出的连载剧集自动补全缺失标题、简介与单集封面。",
        category: "媒体库",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: DUCKLOG_IMPORT_TASK_ID,
        key: DUCKLOG_IMPORT_TASK_KEY,
        name: "从 DuckLog 导入观看状态",
        description: "从已连接的 DuckLog 账号增量导入已看记录与续播进度。",
        category: "DuckLog",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: DUCKLOG_EXPORT_TASK_ID,
        key: DUCKLOG_EXPORT_TASK_KEY,
        name: "导出观看状态到 DuckLog",
        description: "将本地新增已看记录差异同步到已连接的 DuckLog 账号。",
        category: "DuckLog",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: TRAKT_IMPORT_TASK_ID,
        key: TRAKT_IMPORT_TASK_KEY,
        name: "从 Trakt 导入观看状态",
        description: "从已连接的 Trakt 账号增量导入已看记录与续播进度。",
        category: "Trakt",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: TRAKT_EXPORT_TASK_ID,
        key: TRAKT_EXPORT_TASK_KEY,
        name: "导出观看状态到 Trakt",
        description: "将本地新增已看记录与片库 Collection 差异同步到已连接的 Trakt 账号。",
        category: "Trakt",
        default_triggers: no_triggers,
    },
    BuiltinTask {
        id: CLEAN_PLAYBACK_REPORTING_TASK_ID,
        key: CLEAN_PLAYBACK_REPORTING_TASK_KEY,
        name: "清理过期播放统计记录",
        description: "按配置的保留天数自动清理过期的播放统计明细记录。",
        category: "播放统计",
        default_triggers: daily_triggers,
    },
    BuiltinTask {
        id: REFRESH_EXTERNAL_LISTS_TASK_ID,
        key: REFRESH_EXTERNAL_LISTS_TASK_KEY,
        name: "同步外部榜单",
        description: "按配置周期自动拉取 MDBList 与 TMDB 外部榜单并同步关联虚拟库或合集。",
        category: "媒体库",
        default_triggers: hourly_triggers,
    },
    BuiltinTask {
        id: REFRESH_LIBRARY_COVERS_TASK_ID,
        key: REFRESH_LIBRARY_COVERS_TASK_KEY,
        name: "刷新媒体库与合集封面",
        description: "为未排除的媒体库和合集重新生成静态艺术封面（自动跳过手动上传的封面）。",
        category: "媒体库",
        default_triggers: no_triggers,
    },
];

fn hourly_triggers() -> Value {
    interval_triggers(TICKS_PER_HOUR)
}

fn daily_triggers() -> Value {
    interval_triggers(TICKS_PER_DAY)
}

fn interval_triggers(interval_ticks: i64) -> Value {
    json!([{
        "Type": "IntervalTrigger",
        "IntervalTicks": interval_ticks,
    }])
}

fn no_triggers() -> Value {
    json!([])
}

fn builtin_task_triggers(task: &BuiltinTask) -> Value {
    (task.default_triggers)()
}

fn builtin_task_definitions() -> Vec<TaskDefinition> {
    BUILTIN_TASKS
        .iter()
        .map(|task| TaskDefinition {
            id: task.id,
            key: task.key,
            name: task.name,
            description: task.description,
            category: task.category,
            triggers: builtin_task_triggers(task),
        })
        .collect()
}

/// Use default triggers only on insert. Existing schedules and execution state are user data.
pub async fn upsert_definitions_tx(
    tx: &DbTransaction,
    definitions: &[TaskDefinition],
) -> AppResult<()> {
    if definitions.is_empty() {
        return Ok(());
    }
    let models: Vec<ActiveModel> = definitions
        .iter()
        .map(|task| ActiveModel {
            id: Set(task.id.to_owned()),
            key: Set(task.key.to_owned()),
            name: Set(task.name.to_owned()),
            description: Set(Some(task.description.to_owned())),
            category: Set(Some(task.category.to_owned())),
            triggers: Set(task.triggers.clone()),
            is_hidden: Set(false),
            ..Default::default()
        })
        .collect();

    ScheduledTasks::insert_many(models)
        .on_conflict(
            OnConflict::column(Column::Id)
                .update_columns([
                    Column::Key,
                    Column::Name,
                    Column::Description,
                    Column::Category,
                ])
                .to_owned(),
        )
        .exec(tx.conn())
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn ensure_builtin_tasks(pool: &PgPool) -> AppResult<()> {
    let tx = crate::begin_tx(pool).await?;
    ensure_builtin_tasks_tx(&tx).await?;
    tx.commit().await
}

pub async fn ensure_builtin_tasks_tx(tx: &DbTransaction) -> AppResult<()> {
    upsert_definitions_tx(tx, &builtin_task_definitions()).await
}

/// Synchronize the managed 12-hour interval trigger for `RefreshRecentEpisodes`
/// when toggled from Media Enhancements, without overwriting user-defined
/// custom schedules configured in Scheduled Tasks.
pub async fn sync_catch_up_default_trigger_tx(tx: &DbTransaction, enabled: bool) -> AppResult<()> {
    ensure_builtin_tasks_tx(tx).await?;
    let managed_default = interval_triggers(CATCH_UP_DEFAULT_INTERVAL_TICKS);
    let (expected, replacement) = if enabled {
        (no_triggers(), managed_default)
    } else {
        (managed_default, no_triggers())
    };
    let next_run_at = next_run_after(&replacement, Utc::now());
    replace_matching_schedule_tx(
        tx,
        REFRESH_RECENT_EPISODES_TASK_ID,
        &expected,
        &replacement,
        next_run_at,
        enabled,
    )
    .await?;
    Ok(())
}

pub async fn list(
    pool: &PgPool,
    is_hidden: Option<bool>,
    is_enabled: Option<bool>,
) -> AppResult<Vec<ScheduledTaskRow>> {
    if !is_enabled_filter_includes_builtin_tasks(is_enabled) {
        return Ok(Vec::new());
    }
    let mut query = ScheduledTasks::find();
    if let Some(hidden) = is_hidden {
        query = query.filter(Column::IsHidden.eq(hidden));
    }
    let rows = query
        .order_by_asc(Column::Name)
        .order_by_asc(Column::Id)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

fn is_enabled_filter_includes_builtin_tasks(is_enabled: Option<bool>) -> bool {
    is_enabled != Some(false)
}

pub async fn get_by_id(pool: &PgPool, id: &str) -> AppResult<Option<ScheduledTaskRow>> {
    let row = ScheduledTasks::find_by_id(id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

pub async fn get_by_key(pool: &PgPool, key: &str) -> AppResult<Option<ScheduledTaskRow>> {
    let row = ScheduledTasks::find()
        .filter(Column::Key.eq(key))
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartTaskKeyResult {
    Started(String),
    NotFound,
    NotIdle,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedTaskRun {
    pub key: String,
    pub started_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartTaskRunResult {
    Started(ClaimedTaskRun),
    NotFound,
    NotIdle,
}

// A generic plan must be able to prove idx_scheduled_tasks_due's predicate.
fn idle_task() -> Expr {
    Expr::cust("state = 'Idle'")
}

// Finishing a run moves its timestamp into the result and clears started_at.
// Advance by at least one PostgreSQL timestamp tick even if the clock steps back.
fn monotonic_started_at_expr() -> Expr {
    Expr::cust(
        r"GREATEST(
            clock_timestamp(),
            COALESCE(started_at + INTERVAL '1 microsecond', '-infinity'::timestamptz),
            CASE
                WHEN jsonb_typeof(last_execution_result->'StartTimeUtc') = 'string'
                     AND (last_execution_result->>'StartTimeUtc') ~ '^\d{4}-\d{2}-\d{2}T'
                THEN (last_execution_result->>'StartTimeUtc')::timestamptz
                     + INTERVAL '1 microsecond'
                ELSE '-infinity'::timestamptz
            END
        )",
    )
}

fn start_task_update() -> UpdateStatement {
    Query::update()
        .table(ScheduledTasks)
        .value(Column::State, "Running")
        .value(Column::CurrentProgress, 0.0_f32)
        .value(Column::StartedAt, monotonic_started_at_expr())
        .value(Column::NextRunAt, Option::<DateTime<Utc>>::None)
        .take()
}

async fn task_exists(db: &impl ConnectionTrait, id: &str) -> AppResult<bool> {
    let select = Query::select()
        .column(Column::Id)
        .from(ScheduledTasks)
        .and_where(Column::Id.eq(id))
        .take();
    Ok(db.query_one(&select).await.map_err(orm_err)?.is_some())
}

pub async fn start_returning_key(pool: &PgPool, id: &str) -> AppResult<StartTaskKeyResult> {
    Ok(match start_returning_run(pool, id).await? {
        StartTaskRunResult::Started(run) => StartTaskKeyResult::Started(run.key),
        StartTaskRunResult::NotFound => StartTaskKeyResult::NotFound,
        StartTaskRunResult::NotIdle => StartTaskKeyResult::NotIdle,
    })
}

pub async fn start_returning_run(pool: &PgPool, id: &str) -> AppResult<StartTaskRunResult> {
    let db = orm_db(pool);
    let update = start_task_update()
        .and_where(Column::Id.eq(id))
        .and_where(idle_task())
        .returning(Query::returning().columns([Column::Key, Column::StartedAt]))
        .take();
    if let Some(row) = db.query_one(&update).await.map_err(orm_err)? {
        let (key, started_at): (String, DateTimeWithTimeZone) =
            row.try_get_many_by_index().map_err(orm_err)?;
        return Ok(StartTaskRunResult::Started(ClaimedTaskRun {
            key,
            started_at: started_at.with_timezone(&Utc),
        }));
    }
    Ok(if task_exists(&db, id).await? {
        StartTaskRunResult::NotIdle
    } else {
        StartTaskRunResult::NotFound
    })
}

pub enum CancelTaskResult {
    CancelRequested(String),
    NotFound,
    NotRunning,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelTaskRunResult {
    CancelRequested(ClaimedTaskRun),
    AlreadyCancelling(ClaimedTaskRun),
    NotFound,
    NotRunning,
}

pub async fn request_cancel(pool: &PgPool, id: &str) -> AppResult<CancelTaskResult> {
    Ok(match request_cancel_returning_run(pool, id).await? {
        CancelTaskRunResult::CancelRequested(run) => CancelTaskResult::CancelRequested(run.key),
        CancelTaskRunResult::AlreadyCancelling(_) | CancelTaskRunResult::NotRunning => {
            CancelTaskResult::NotRunning
        }
        CancelTaskRunResult::NotFound => CancelTaskResult::NotFound,
    })
}

pub async fn request_cancel_returning_run(
    pool: &PgPool,
    id: &str,
) -> AppResult<CancelTaskRunResult> {
    let db = orm_db(pool);
    let update = Query::update()
        .table(ScheduledTasks)
        .value(Column::State, "Cancelling")
        .and_where(Column::Id.eq(id))
        .and_where(Column::State.eq("Running"))
        .returning(Query::returning().columns([Column::Key, Column::StartedAt]))
        .take();
    if let Some(row) = db.query_one(&update).await.map_err(orm_err)? {
        let (key, started_at): (String, Option<DateTimeWithTimeZone>) =
            row.try_get_many_by_index().map_err(orm_err)?;
        let Some(started_at) = started_at else {
            // Without a run identity it is unsafe to signal a worker by key.
            return Ok(CancelTaskRunResult::NotRunning);
        };
        return Ok(CancelTaskRunResult::CancelRequested(ClaimedTaskRun {
            key,
            started_at: started_at.with_timezone(&Utc),
        }));
    }

    let select = Query::select()
        .columns([Column::Key, Column::State, Column::StartedAt])
        .from(ScheduledTasks)
        .and_where(Column::Id.eq(id))
        .take();
    let Some(row) = db.query_one(&select).await.map_err(orm_err)? else {
        return Ok(CancelTaskRunResult::NotFound);
    };
    let (key, state, started_at): (String, String, Option<DateTimeWithTimeZone>) =
        row.try_get_many_by_index().map_err(orm_err)?;
    if state == "Cancelling"
        && let Some(started_at) = started_at
    {
        return Ok(CancelTaskRunResult::AlreadyCancelling(ClaimedTaskRun {
            key,
            started_at: started_at.with_timezone(&Utc),
        }));
    }
    Ok(CancelTaskRunResult::NotRunning)
}

pub fn validate_triggers(triggers: &Value) -> Result<(), String> {
    let Some(entries) = triggers.as_array() else {
        return Err("Task triggers must be a JSON array.".into());
    };
    for trigger in entries {
        let Some(kind) = trigger.get("Type").and_then(Value::as_str) else {
            return Err("Each task trigger must provide Type.".into());
        };
        validate_max_runtime(trigger)?;
        match kind {
            "IntervalTrigger" => {
                let Some(ticks) = trigger.get("IntervalTicks").and_then(Value::as_i64) else {
                    return Err("IntervalTrigger requires a positive IntervalTicks value.".into());
                };
                if ticks <= 0 || ticks.checked_mul(100).is_none() {
                    return Err("IntervalTicks is outside Linlang's supported range.".into());
                }
            }
            "DailyTrigger" => validate_time_of_day(trigger)?,
            "WeeklyTrigger" => {
                validate_time_of_day(trigger)?;
                if trigger
                    .get("DayOfWeek")
                    .and_then(Value::as_str)
                    .and_then(day_of_week)
                    .is_none()
                {
                    return Err("WeeklyTrigger requires a valid DayOfWeek value.".into());
                }
            }
            "StartupTrigger" => {}
            _ => {
                return Err(format!(
                    "Task trigger type {kind} is not supported by Linlang."
                ));
            }
        }
    }
    Ok(())
}

fn validate_max_runtime(trigger: &Value) -> Result<(), String> {
    let Some(value) = trigger.get("MaxRuntimeTicks") else {
        return Ok(());
    };
    if value.is_null() {
        return Ok(());
    }
    let Some(ticks) = value.as_i64() else {
        return Err("MaxRuntimeTicks must be a positive integer or null.".into());
    };
    if ticks <= 0 || ticks.checked_mul(100).is_none() {
        return Err("MaxRuntimeTicks is outside Linlang's supported range.".into());
    }
    Ok(())
}

fn validate_time_of_day(trigger: &Value) -> Result<(), String> {
    let Some(ticks) = trigger.get("TimeOfDayTicks").and_then(Value::as_i64) else {
        return Err("DailyTrigger requires a TimeOfDayTicks value.".into());
    };
    if !(0..TICKS_PER_DAY).contains(&ticks) {
        return Err("TimeOfDayTicks must be within a single day.".into());
    }
    Ok(())
}

fn day_of_week(value: &str) -> Option<u32> {
    match value {
        "Sunday" => Some(0),
        "Monday" => Some(1),
        "Tuesday" => Some(2),
        "Wednesday" => Some(3),
        "Thursday" => Some(4),
        "Friday" => Some(5),
        "Saturday" => Some(6),
        _ => None,
    }
}

fn ticks_to_duration(ticks: i64) -> Option<Duration> {
    ticks.checked_mul(100).map(Duration::nanoseconds)
}

fn next_time_of_day(from: DateTime<Utc>, ticks: i64) -> Option<DateTime<Utc>> {
    let time = ticks_to_duration(ticks)?;
    let midnight = from.date_naive().and_hms_opt(0, 0, 0)?;
    let candidate = DateTime::from_naive_utc_and_offset(midnight.checked_add_signed(time)?, Utc);
    if candidate > from {
        Some(candidate)
    } else {
        Some(candidate + Duration::days(1))
    }
}

fn next_weekly_time(from: DateTime<Utc>, ticks: i64, target_day: u32) -> Option<DateTime<Utc>> {
    let current_day = from.weekday().num_days_from_sunday();
    let days_until = (target_day + 7 - current_day) % 7;
    let date = from
        .date_naive()
        .checked_add_signed(Duration::days(i64::from(days_until)))?;
    let time = ticks_to_duration(ticks)?;
    let midnight = date.and_hms_opt(0, 0, 0)?;
    let candidate = DateTime::from_naive_utc_and_offset(midnight.checked_add_signed(time)?, Utc);
    if candidate > from {
        Some(candidate)
    } else {
        Some(candidate + Duration::days(7))
    }
}

fn has_startup_trigger(triggers: &Value) -> bool {
    triggers.as_array().is_some_and(|entries| {
        entries
            .iter()
            .any(|trigger| trigger.get("Type").and_then(Value::as_str) == Some("StartupTrigger"))
    })
}

fn next_run_after(triggers: &Value, from: DateTime<Utc>) -> Option<DateTime<Utc>> {
    triggers
        .as_array()?
        .iter()
        .filter_map(
            |trigger| match trigger.get("Type").and_then(Value::as_str) {
                Some("IntervalTrigger") => trigger
                    .get("IntervalTicks")
                    .and_then(Value::as_i64)
                    .and_then(ticks_to_duration)
                    .and_then(|duration| from.checked_add_signed(duration)),
                Some("DailyTrigger") => trigger
                    .get("TimeOfDayTicks")
                    .and_then(Value::as_i64)
                    .and_then(|ticks| next_time_of_day(from, ticks)),
                Some("WeeklyTrigger") => trigger
                    .get("TimeOfDayTicks")
                    .and_then(Value::as_i64)
                    .zip(
                        trigger
                            .get("DayOfWeek")
                            .and_then(Value::as_str)
                            .and_then(day_of_week),
                    )
                    .and_then(|(ticks, day)| next_weekly_time(from, ticks, day)),
                _ => None,
            },
        )
        .min()
}

pub async fn set_triggers(pool: &PgPool, id: &str, triggers: Value) -> AppResult<bool> {
    let next_run_at = next_run_after(&triggers, Utc::now());
    set_schedule(pool, id, triggers, next_run_at).await
}

pub async fn set_schedule(
    pool: &PgPool,
    id: &str,
    triggers: Value,
    next_run_at: Option<DateTime<Utc>>,
) -> AppResult<bool> {
    let next_run_at = next_run_at.map(|dt| dt.fixed_offset());
    let updated = ScheduledTasks::update_many()
        .col_expr(Column::Triggers, Expr::val(triggers))
        .col_expr(Column::NextRunAt, Expr::val(next_run_at))
        .filter(Column::Id.eq(id))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(updated.rows_affected == 1)
}

/// Replace a managed schedule only while its triggers still match the expected value.
pub async fn replace_matching_schedule_tx(
    tx: &DbTransaction,
    id: &str,
    expected: &Value,
    replacement: &Value,
    next_run_at: Option<DateTime<Utc>>,
    preserve_running_next: bool,
) -> AppResult<bool> {
    let next_run_at = next_run_at.map(|dt| dt.fixed_offset());
    let next_expr = if preserve_running_next {
        Expr::cust_with_values(
            "CASE WHEN state = 'Idle' THEN $1 ELSE next_run_at END",
            [next_run_at],
        )
    } else {
        Expr::val(next_run_at)
    };
    let updated = ScheduledTasks::update_many()
        .col_expr(Column::Triggers, Expr::val(replacement.clone()))
        .col_expr(Column::NextRunAt, next_expr)
        .filter(Column::Id.eq(id))
        .filter(Column::Triggers.eq(expected.clone()))
        .exec(tx.conn())
        .await
        .map_err(orm_err)?;
    Ok(updated.rows_affected == 1)
}

fn default_initial_run(task: &ScheduledTaskRow, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    if has_startup_trigger(&task.triggers) {
        Some(now)
    } else if task.next_run_at.is_none() {
        next_run_after(&task.triggers, now)
    } else {
        None
    }
}

pub async fn initialize_next_runs(pool: &PgPool) -> AppResult<()> {
    initialize_next_runs_with(pool, default_initial_run).await
}

pub async fn initialize_next_runs_with(pool: &PgPool, initial: InitialRun) -> AppResult<()> {
    let db = orm_db(pool);
    for task in list(pool, None, None).await? {
        if task.state != "Idle" {
            continue;
        }
        let Some(next_run_at) = initial(&task, Utc::now()) else {
            continue;
        };
        ScheduledTasks::update_many()
            .col_expr(
                Column::NextRunAt,
                Expr::val(Some(next_run_at.fixed_offset())),
            )
            .filter(Column::Id.eq(task.id))
            .filter(idle_task())
            .exec(&db)
            .await
            .map_err(orm_err)?;
    }
    Ok(())
}

/// A process restart cannot resume an in-memory scanner or marker detector.
pub async fn recover_interrupted_tasks(pool: &PgPool) -> AppResult<()> {
    recover_interrupted_tasks_with(pool, next_run_after).await
}

pub async fn recover_interrupted_tasks_with(pool: &PgPool, next: NextRun) -> AppResult<()> {
    let db = orm_db(pool);
    for task in list(pool, None, None).await? {
        if task.state != "Running" && task.state != "Cancelling" {
            continue;
        }
        let end_time = Utc::now();
        let result = json!({
            "StartTimeUtc": task.started_at.unwrap_or(end_time),
            "EndTimeUtc": end_time,
            "Status": "Cancelled",
            "Name": task.name,
            "Key": task.key,
            "Id": task.id,
            "ErrorMessage": "SERVER_SHUTDOWN: The server restarted before this task completed.",
        });
        let next_run_at = next(&task.triggers, end_time).map(|dt| dt.fixed_offset());
        ScheduledTasks::update_many()
            .col_expr(Column::State, Expr::val("Idle"))
            .col_expr(Column::CurrentProgress, Expr::val(Option::<f32>::None))
            .col_expr(
                Column::StartedAt,
                Expr::val(Option::<DateTimeWithTimeZone>::None),
            )
            .col_expr(Column::LastExecutionResult, Expr::val(Some(result)))
            .col_expr(Column::NextRunAt, Expr::val(next_run_at))
            .filter(Column::Id.eq(task.id))
            .filter(Column::State.is_in(["Running", "Cancelling"]))
            .exec(&db)
            .await
            .map_err(orm_err)?;
    }
    Ok(())
}

/// Claim in due order up to the reserved capacity. The caller's transaction holds the locks.
pub async fn claim_due_tasks_tx(tx: &DbTransaction, limit: usize) -> AppResult<Vec<String>> {
    Ok(claim_due_task_runs_tx(tx, limit)
        .await?
        .into_iter()
        .map(|run| run.key)
        .collect())
}

/// Return the exact start timestamps assigned by the update, in due order.
pub async fn claim_due_task_runs_tx(
    tx: &DbTransaction,
    limit: usize,
) -> AppResult<Vec<ClaimedTaskRun>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let conn = tx.conn();
    let claimed = ScheduledTasks::find()
        .select_only()
        .columns([Column::Id, Column::Key])
        .filter(idle_task())
        .filter(Column::NextRunAt.is_not_null())
        .filter(Expr::cust("next_run_at <= NOW()"))
        .order_by_asc(Column::NextRunAt)
        .order_by_asc(Column::Id)
        .limit(Some(limit as u64))
        .lock_with_behavior(LockType::Update, LockBehavior::SkipLocked)
        .into_tuple::<(String, String)>()
        .all(conn)
        .await
        .map_err(orm_err)?;

    if claimed.is_empty() {
        return Ok(Vec::new());
    }
    // UPDATE RETURNING has no ordering guarantee. Match each timestamp back
    // to the locked row before handing the batch to the queue.
    let ids: Vec<_> = claimed.iter().map(|(id, _)| id.clone()).collect();
    let update = start_task_update()
        .and_where(col_eq_any(Column::Id, ids))
        .returning(Query::returning().columns([Column::Id, Column::StartedAt]))
        .take();
    let mut starts = HashMap::with_capacity(claimed.len());
    for row in conn.query_all(&update).await.map_err(orm_err)? {
        let (id, started_at): (String, DateTimeWithTimeZone) =
            row.try_get_many_by_index().map_err(orm_err)?;
        starts.insert(id, started_at.with_timezone(&Utc));
    }
    claimed
        .into_iter()
        .map(|(id, key)| {
            let started_at = starts.remove(&id).ok_or_else(|| {
                AppError::InternalError(format!("Missing start timestamp for locked task {id}"))
            })?;
            Ok(ClaimedTaskRun { key, started_at })
        })
        .collect()
}

/// Returns seconds until the earliest idle scheduled task becomes due according
/// to PostgreSQL's own clock, avoiding host/database clock-skew spin loops.
pub async fn next_due_delay_secs(pool: &PgPool) -> AppResult<Option<f64>> {
    let select = Query::select()
        .expr(Expr::cust(
            "EXTRACT(EPOCH FROM (MIN(next_run_at) - NOW()))::double precision",
        ))
        .from(ScheduledTasks)
        .and_where(idle_task())
        .and_where(Column::NextRunAt.is_not_null())
        .take();
    Ok(fetch_optional_value::<Option<f64>>(&orm_db(pool), &select)
        .await?
        .flatten())
}

pub async fn is_cancelling(pool: &PgPool, key: &str) -> AppResult<bool> {
    Ok(get_by_key(pool, key)
        .await?
        .is_some_and(|task| task.state == "Cancelling"))
}

pub async fn set_progress_by_key(pool: &PgPool, key: &str, progress: f32) -> AppResult<()> {
    ScheduledTasks::update_many()
        .col_expr(
            Column::CurrentProgress,
            Expr::val(Some(progress.clamp(0.0, 100.0))),
        )
        .filter(Column::Key.eq(key))
        .filter(Column::State.is_in(["Running", "Cancelling"]))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskCompletionStatus {
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone)]
pub struct TaskCompletion {
    pub id: String,
    pub key: String,
    pub name: String,
    pub status: TaskCompletionStatus,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FinishMode {
    WorkerExit,
    CancelPreservingUserStop,
    CancelOverridingUserStop,
}

pub async fn finish_by_key(
    pool: &PgPool,
    key: &str,
    error: Option<&str>,
) -> AppResult<Option<TaskCompletion>> {
    finish_task(pool, key, error, false, next_run_after).await
}

/// Ignore late completion attempts from a previous run of the same task.
pub async fn finish_by_key_for_run(
    pool: &PgPool,
    key: &str,
    expected_started_at: DateTime<Utc>,
    error: Option<&str>,
) -> AppResult<Option<TaskCompletion>> {
    finish_task_for_run(
        pool,
        key,
        Some(expected_started_at),
        error,
        FinishMode::WorkerExit,
        next_run_after,
    )
    .await
}

pub async fn finish_cancelled_by_key(
    pool: &PgPool,
    key: &str,
    error_message: Option<&str>,
) -> AppResult<Option<TaskCompletion>> {
    finish_task(pool, key, error_message, true, next_run_after).await
}

/// A retry after a lost commit acknowledgement may encounter a newer run.
pub async fn finish_cancelled_by_key_for_run(
    pool: &PgPool,
    key: &str,
    expected_started_at: DateTime<Utc>,
    error_message: Option<&str>,
) -> AppResult<Option<TaskCompletion>> {
    finish_task_for_run(
        pool,
        key,
        Some(expected_started_at),
        error_message,
        FinishMode::CancelOverridingUserStop,
        next_run_after,
    )
    .await
}

/// A committed user stop takes precedence over a fallback cancellation error.
pub async fn finish_cancelled_preserving_user_stop_for_run(
    pool: &PgPool,
    key: &str,
    expected_started_at: DateTime<Utc>,
    error_message: Option<&str>,
) -> AppResult<Option<TaskCompletion>> {
    finish_task_for_run(
        pool,
        key,
        Some(expected_started_at),
        error_message,
        FinishMode::CancelPreservingUserStop,
        next_run_after,
    )
    .await
}

/// Compute the next run while holding the task row lock. The callback must be pure.
pub async fn finish_task(
    pool: &PgPool,
    key: &str,
    error: Option<&str>,
    force_cancel: bool,
    next: NextRun,
) -> AppResult<Option<TaskCompletion>> {
    let mode = if force_cancel {
        FinishMode::CancelOverridingUserStop
    } else {
        FinishMode::WorkerExit
    };
    finish_task_for_run(pool, key, None, error, mode, next).await
}

async fn finish_task_for_run(
    pool: &PgPool,
    key: &str,
    expected_started_at: Option<DateTime<Utc>>,
    error: Option<&str>,
    mode: FinishMode,
    next: NextRun,
) -> AppResult<Option<TaskCompletion>> {
    let tx = crate::begin_tx(pool).await?;
    let Some(model) = ScheduledTasks::find()
        .filter(Column::Key.eq(key))
        .lock_exclusive()
        .one(tx.conn())
        .await
        .map_err(orm_err)?
    else {
        tx.rollback().await?;
        return Ok(None);
    };
    let task = model_to_row(model);
    if task.state != "Running" && task.state != "Cancelling" {
        tx.rollback().await?;
        return Ok(None);
    }
    if let Some(expected) = expected_started_at
        && task.started_at != Some(expected)
    {
        tx.rollback().await?;
        return Ok(None);
    }

    let end_time = Utc::now();
    let user_cancelling = task.state == "Cancelling";
    let cancelled = mode != FinishMode::WorkerExit || user_cancelling;
    let (status, status_enum) = if cancelled {
        ("Cancelled", TaskCompletionStatus::Cancelled)
    } else if error.is_some() {
        ("Failed", TaskCompletionStatus::Failed)
    } else {
        ("Completed", TaskCompletionStatus::Completed)
    };
    let effective_error = match mode {
        FinishMode::WorkerExit => error.filter(|_| !cancelled),
        FinishMode::CancelPreservingUserStop => error.filter(|_| !user_cancelling),
        FinishMode::CancelOverridingUserStop => error,
    }
    .map(str::to_string);
    let mut result = json!({
        "StartTimeUtc": task.started_at.unwrap_or(end_time),
        "EndTimeUtc": end_time,
        "Status": status,
        "Name": task.name,
        "Key": task.key,
        "Id": task.id,
    });
    if let Some(error_message) = effective_error.as_deref() {
        result["ErrorMessage"] = json!(error_message);
    }
    let next_run_at = next(&task.triggers, end_time).map(|dt| dt.fixed_offset());
    ScheduledTasks::update_many()
        .col_expr(Column::State, Expr::val("Idle"))
        .col_expr(Column::CurrentProgress, Expr::val(Option::<f32>::None))
        .col_expr(
            Column::StartedAt,
            Expr::val(Option::<DateTimeWithTimeZone>::None),
        )
        .col_expr(Column::LastExecutionResult, Expr::val(Some(result)))
        .col_expr(Column::NextRunAt, Expr::val(next_run_at))
        .filter(Column::Id.eq(&task.id))
        .exec(tx.conn())
        .await
        .map_err(orm_err)?;
    tx.commit().await?;
    Ok(Some(TaskCompletion {
        id: task.id,
        key: task.key,
        name: task.name,
        status: status_enum,
        error_message: effective_error,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orm::truncate_to_micros;
    use tokio::sync::RwLock;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    // Startup recovery and initialization scan the whole table.
    static TASK_TESTS: RwLock<()> = RwLock::const_new(());

    fn unique(prefix: &str) -> &'static str {
        Box::leak(format!("{prefix}-{}", uuid::Uuid::new_v4()).into_boxed_str())
    }

    async fn insert_task(
        pool: &PgPool,
        triggers: Value,
        next_run_at: Option<DateTime<Utc>>,
    ) -> TestResult<(&'static str, &'static str)> {
        let id = unique("task");
        let key = unique("key");
        ScheduledTasks::insert(ActiveModel {
            id: Set(id.into()),
            key: Set(key.into()),
            name: Set("Synthetic task".into()),
            triggers: Set(triggers),
            next_run_at: Set(next_run_at.map(|dt| dt.fixed_offset())),
            ..Default::default()
        })
        .exec(&orm_db(pool))
        .await?;
        Ok((id, key))
    }

    async fn delete_tasks(pool: &PgPool, ids: &[&str]) -> TestResult {
        let db = orm_db(pool);
        for &id in ids {
            ScheduledTasks::delete_by_id(id).exec(&db).await?;
        }
        Ok(())
    }

    async fn task_row(pool: &PgPool, id: &str) -> TestResult<ScheduledTaskRow> {
        get_by_id(pool, id)
            .await?
            .ok_or_else(|| format!("missing task {id}").into())
    }

    async fn task_in_tx(tx: &DbTransaction, id: &str) -> TestResult<ScheduledTaskRow> {
        ScheduledTasks::find_by_id(id)
            .one(tx.conn())
            .await?
            .map(model_to_row)
            .ok_or_else(|| format!("missing task {id} in transaction").into())
    }

    async fn assert_started(pool: &PgPool, id: &str, key: &str) -> AppResult<()> {
        assert!(matches!(
            start_returning_key(pool, id).await?,
            StartTaskKeyResult::Started(k) if k == key
        ));
        Ok(())
    }

    fn assert_idle(row: &ScheduledTaskRow) {
        assert_eq!(row.state, "Idle");
        assert_eq!(row.started_at, None);
        assert_eq!(row.current_progress, None);
    }

    fn assert_finished<'a>(
        row: &'a ScheduledTaskRow,
        status: &str,
        next: NextRun,
    ) -> TestResult<&'a Value> {
        assert_idle(row);
        let result = row.last_execution_result.as_ref().ok_or("missing result")?;
        assert_eq!(result["Status"], status);
        let end_time: DateTime<Utc> = serde_json::from_value(result["EndTimeUtc"].clone())?;
        let expected = next(&row.triggers, end_time).ok_or("missing next run")?;
        assert_eq!(row.next_run_at, Some(truncate_to_micros(expected)));
        Ok(result)
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL 18"]
    async fn task_definition_upsert_preserves_user_trigger_and_runtime_state() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let tx = crate::begin_tx(&pool).await?;
        upsert_definitions_tx(&tx, &[]).await?;
        let id = unique("task");
        let original = TaskDefinition {
            id,
            key: unique("key"),
            name: "Original task",
            description: "Original description",
            category: "Original category",
            triggers: hourly_triggers(),
        };
        upsert_definitions_tx(&tx, &[original]).await?;

        let custom = interval_triggers(3 * TICKS_PER_HOUR);
        let started = truncate_to_micros(Utc::now());
        let future = started + Duration::hours(3);
        ScheduledTasks::update_many()
            .col_expr(Column::Triggers, Expr::val(custom.clone()))
            .col_expr(Column::State, Expr::val("Running"))
            .col_expr(Column::StartedAt, Expr::val(started.fixed_offset()))
            .col_expr(Column::CurrentProgress, Expr::val(42.5_f32))
            .col_expr(Column::NextRunAt, Expr::val(future.fixed_offset()))
            .filter(Column::Id.eq(id))
            .exec(tx.conn())
            .await?;

        let updated = TaskDefinition {
            id,
            key: unique("updated-key"),
            name: "Updated task",
            description: "Updated description",
            category: "Updated category",
            triggers: daily_triggers(),
        };
        upsert_definitions_tx(&tx, std::slice::from_ref(&updated)).await?;
        tx.commit().await?;

        let row = task_row(&pool, id).await?;
        assert_eq!(row.key, updated.key);
        assert_eq!(row.name, updated.name);
        assert_eq!(row.description.as_deref(), Some(updated.description));
        assert_eq!(row.category.as_deref(), Some(updated.category));
        assert_eq!(row.triggers, custom);
        assert_eq!(row.state, "Running");
        assert_eq!(row.started_at, Some(started));
        assert_eq!(row.current_progress, Some(42.5));
        assert_eq!(row.next_run_at, Some(future));
        delete_tasks(&pool, &[id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL 18"]
    async fn task_claim_transaction_rollback_leaves_due_rows_idle() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let earlier = "2000-01-01T00:00:00Z".parse::<DateTime<Utc>>()?;
        let middle = earlier + Duration::minutes(1);
        let later = earlier + Duration::minutes(2);
        let future = truncate_to_micros(Utc::now() + Duration::hours(2));
        let (later_id, later_key) = insert_task(&pool, no_triggers(), Some(later)).await?;
        let (middle_id, middle_key) = insert_task(&pool, no_triggers(), Some(middle)).await?;
        let (earlier_id, earlier_key) = insert_task(&pool, no_triggers(), Some(earlier)).await?;
        let (future_id, future_key) = insert_task(&pool, no_triggers(), Some(future)).await?;

        let tx1 = crate::begin_tx(&pool).await?;
        assert!(claim_due_tasks_tx(&tx1, 0).await?.is_empty());
        assert_eq!(
            claim_due_tasks_tx(&tx1, 2).await?,
            [earlier_key, middle_key]
        );
        for id in [earlier_id, middle_id] {
            let claimed = task_in_tx(&tx1, id).await?;
            assert_eq!(claimed.state, "Running");
            assert!(claimed.started_at.is_some());
            assert_eq!(claimed.current_progress, Some(0.0));
            assert_eq!(claimed.next_run_at, None);
        }

        let tx2 = crate::begin_tx(&pool).await?;
        let keys = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            claim_due_tasks_tx(&tx2, 1),
        )
        .await??;
        assert_eq!(keys, [later_key]);
        let remaining = claim_due_tasks_tx(&tx2, 10).await?;
        assert!(!remaining.iter().any(|key| key == future_key));
        assert_idle(&task_in_tx(&tx2, future_id).await?);
        tx2.rollback().await?;
        tx1.rollback().await?;

        for (id, due) in [
            (earlier_id, earlier),
            (middle_id, middle),
            (later_id, later),
            (future_id, future),
        ] {
            let row = task_row(&pool, id).await?;
            assert_idle(&row);
            assert_eq!(row.next_run_at, Some(due));
        }
        delete_tasks(&pool, &[earlier_id, middle_id, later_id, future_id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL 18"]
    async fn task_finish_for_run_rejects_stale_run_identity_after_restart() -> TestResult {
        let _guard = TASK_TESTS.write().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let (id, key) = insert_task(&pool, no_triggers(), None).await?;
        let StartTaskRunResult::Started(run1) = start_returning_run(&pool, id).await? else {
            return Err("first run did not start".into());
        };
        assert_eq!(run1.key, key);
        assert_eq!(task_row(&pool, id).await?.started_at, Some(run1.started_at));
        finish_by_key_for_run(&pool, key, run1.started_at, None)
            .await?
            .ok_or("missing run 1")?;
        let StartTaskRunResult::Started(run2) = start_returning_run(&pool, id).await? else {
            return Err("second run did not start".into());
        };
        assert_eq!(run2.key, key);
        assert!(run2.started_at > run1.started_at);
        assert!(
            finish_by_key_for_run(&pool, key, run1.started_at, None)
                .await?
                .is_none()
        );
        assert!(
            finish_cancelled_by_key_for_run(&pool, key, run1.started_at, Some("stale"))
                .await?
                .is_none()
        );
        let row = task_row(&pool, id).await?;
        assert_eq!(row.state, "Running");
        assert_eq!(row.started_at, Some(run2.started_at));
        let completion =
            finish_cancelled_by_key_for_run(&pool, key, run2.started_at, Some("current"))
                .await?
                .ok_or("missing run 2 cancellation")?;
        assert_eq!(completion.status, TaskCompletionStatus::Cancelled);
        assert_eq!(completion.error_message.as_deref(), Some("current"));
        assert_idle(&task_row(&pool, id).await?);

        // Simulate a clock step backwards between the previous run and this one.
        let future = truncate_to_micros(Utc::now() + Duration::hours(1));
        ScheduledTasks::update_many()
            .col_expr(
                Column::LastExecutionResult,
                Expr::val(json!({"StartTimeUtc": future})),
            )
            .filter(Column::Id.eq(id))
            .exec(&orm_db(&pool))
            .await?;
        let StartTaskRunResult::Started(run3) = start_returning_run(&pool, id).await? else {
            return Err("third run did not start".into());
        };
        assert_eq!(run3.started_at, future + Duration::microseconds(1));
        finish_by_key(&pool, key, None)
            .await?
            .ok_or("missing run 3")?;

        // The last row inserted is due first. Equal deadlines use the task ID.
        let due = "2000-01-01T00:00:00Z".parse::<DateTime<Utc>>()?;
        assert!(set_schedule(&pool, id, no_triggers(), Some(due)).await?);
        let other = insert_task(&pool, no_triggers(), Some(due)).await?;
        let first = insert_task(&pool, no_triggers(), Some(due - Duration::minutes(1))).await?;
        let mut tied = [(id, key), other];
        tied.sort_by_key(|&(id, _)| id);
        let tx = crate::begin_tx(&pool).await?;
        let runs = claim_due_task_runs_tx(&tx, 3).await?;
        tx.commit().await?;
        assert_eq!(runs.len(), 3);
        for ((row_id, row_key), run) in [first, tied[0], tied[1]].into_iter().zip(runs) {
            let row = task_row(&pool, row_id).await?;
            assert_eq!(run.key, row_key);
            assert_eq!(row.state, "Running");
            assert_eq!(row.started_at, Some(run.started_at));
            if row_id == id {
                assert!(run.started_at > run3.started_at);
            }
        }
        delete_tasks(&pool, &[id, other.0, first.0]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL 18"]
    async fn task_finish_uses_latest_locked_trigger_and_clears_runtime_fields() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let future = truncate_to_micros(Utc::now() + Duration::hours(1));
        let (id, key) = insert_task(&pool, hourly_triggers(), Some(future)).await?;
        assert_started(&pool, id, key).await?;
        assert!(matches!(
            start_returning_key(&pool, id).await?,
            StartTaskKeyResult::NotIdle
        ));
        assert!(matches!(
            start_returning_key(&pool, unique("missing")).await?,
            StartTaskKeyResult::NotFound
        ));
        set_progress_by_key(&pool, key, 65.0).await?;
        let running = task_row(&pool, id).await?;
        assert_eq!(running.current_progress, Some(65.0));
        assert!(running.started_at.is_some());

        let tx_lock = crate::begin_tx(&pool).await?;
        let updated_triggers = interval_triggers(4 * TICKS_PER_HOUR);
        ScheduledTasks::update_many()
            .col_expr(Column::Triggers, Expr::val(updated_triggers.clone()))
            .filter(Column::Id.eq(id))
            .exec(tx_lock.conn())
            .await?;
        let pool_clone = pool.clone();
        let mut handle = tokio::spawn(async move {
            finish_task(&pool_clone, key, None, false, next_run_after).await
        });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(80), &mut handle)
                .await
                .is_err(),
            "finish_task returned before the trigger update committed"
        );
        tx_lock.commit().await?;
        assert!(matches!(
            handle.await??,
            Some(TaskCompletion {
                status: TaskCompletionStatus::Completed,
                error_message: None,
                ..
            })
        ));

        let row = task_row(&pool, id).await?;
        assert_eq!(row.triggers, updated_triggers);
        let result = assert_finished(&row, "Completed", next_run_after)?;
        assert!(result.get("ErrorMessage").is_none());
        delete_tasks(&pool, &[id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL 18"]
    async fn request_cancel_returning_run_identifies_first_and_repeated_stops() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let (id, key) = insert_task(&pool, no_triggers(), None).await?;
        assert_eq!(
            request_cancel_returning_run(&pool, unique("missing")).await?,
            CancelTaskRunResult::NotFound
        );
        assert_eq!(
            request_cancel_returning_run(&pool, id).await?,
            CancelTaskRunResult::NotRunning
        );
        let StartTaskRunResult::Started(run) = start_returning_run(&pool, id).await? else {
            return Err("task did not start".into());
        };
        assert_eq!(run.key, key);
        assert_eq!(
            request_cancel_returning_run(&pool, id).await?,
            CancelTaskRunResult::CancelRequested(run.clone())
        );
        assert_eq!(task_row(&pool, id).await?.state, "Cancelling");
        assert_eq!(
            request_cancel_returning_run(&pool, id).await?,
            CancelTaskRunResult::AlreadyCancelling(run)
        );
        assert!(matches!(
            request_cancel(&pool, id).await?,
            CancelTaskResult::NotRunning
        ));
        delete_tasks(&pool, &[id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL 18"]
    async fn forced_shutdown_settlement_preserves_error_over_late_cancelling_state() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let (id, key) = insert_task(&pool, hourly_triggers(), None).await?;
        for error in [Some("SERVER_SHUTDOWN: stopping"), None] {
            assert_started(&pool, id, key).await?;
            let CancelTaskRunResult::CancelRequested(run) =
                request_cancel_returning_run(&pool, id).await?
            else {
                return Err("task cancellation was not recorded".into());
            };
            assert_eq!(task_row(&pool, id).await?.state, "Cancelling");
            let completion = finish_cancelled_by_key_for_run(&pool, key, run.started_at, error)
                .await?
                .ok_or("missing cancellation")?;
            assert_eq!(completion.status, TaskCompletionStatus::Cancelled);
            assert_eq!(completion.error_message.as_deref(), error);
            let row = task_row(&pool, id).await?;
            let result = assert_finished(&row, "Cancelled", next_run_after)?;
            assert_eq!(result["StartTimeUtc"], json!(run.started_at));
            match error {
                Some(message) => assert_eq!(result["ErrorMessage"], message),
                None => assert!(result.get("ErrorMessage").is_none()),
            }
        }
        delete_tasks(&pool, &[id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL 18"]
    async fn worker_unavailable_settlement_preserves_a_committed_user_stop() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let (id, key) = insert_task(&pool, hourly_triggers(), None).await?;
        let unavailable = "Scheduled task worker is unavailable";
        for (state, expected) in [("Running", Some(unavailable)), ("Cancelling", None)] {
            let StartTaskRunResult::Started(run) = start_returning_run(&pool, id).await? else {
                return Err("task did not start".into());
            };
            if state == "Cancelling" {
                assert!(matches!(
                    request_cancel(&pool, id).await?,
                    CancelTaskResult::CancelRequested(k) if k == key
                ));
            }
            assert_eq!(task_row(&pool, id).await?.state, state);
            let completion = finish_cancelled_preserving_user_stop_for_run(
                &pool,
                key,
                run.started_at,
                Some(unavailable),
            )
            .await?
            .ok_or("missing cancellation")?;
            assert_eq!(completion.status, TaskCompletionStatus::Cancelled);
            assert_eq!(completion.error_message.as_deref(), expected);
            let row = task_row(&pool, id).await?;
            let result = assert_finished(&row, "Cancelled", next_run_after)?;
            assert_eq!(result["StartTimeUtc"], json!(run.started_at));
            match expected {
                Some(message) => assert_eq!(result["ErrorMessage"], message),
                None => assert!(result.get("ErrorMessage").is_none()),
            }
        }
        delete_tasks(&pool, &[id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL 18"]
    async fn task_finish_observes_cancelling_before_worker_error() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let triggers = interval_triggers(2 * TICKS_PER_HOUR);
        let (id, key) = insert_task(&pool, triggers.clone(), None).await?;
        assert_started(&pool, id, key).await?;
        assert!(matches!(
            request_cancel(&pool, id).await?,
            CancelTaskResult::CancelRequested(k) if k == key
        ));
        let completion = finish_task(
            &pool,
            key,
            Some("worker failed unexpectedly"),
            false,
            next_run_after,
        )
        .await?
        .ok_or("missing user cancellation")?;
        assert_eq!(completion.status, TaskCompletionStatus::Cancelled);
        assert_eq!(completion.error_message, None);
        let row = task_row(&pool, id).await?;
        assert_eq!(row.triggers, triggers);
        let result = assert_finished(&row, "Cancelled", next_run_after)?;
        assert!(result.get("ErrorMessage").is_none());

        assert_started(&pool, id, key).await?;
        let shutdown = "SERVER_SHUTDOWN: stopping";
        let completion = finish_task(&pool, key, Some(shutdown), true, next_run_after)
            .await?
            .ok_or("missing shutdown cancellation")?;
        assert_eq!(completion.status, TaskCompletionStatus::Cancelled);
        assert_eq!(completion.error_message.as_deref(), Some(shutdown));
        let row = task_row(&pool, id).await?;
        let result = assert_finished(&row, "Cancelled", next_run_after)?;
        assert_eq!(result["ErrorMessage"], shutdown);
        delete_tasks(&pool, &[id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL 18"]
    async fn task_replace_matching_schedule_preserves_custom_and_running_next() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let (id, _) = insert_task(&pool, no_triggers(), None).await?;
        let custom = interval_triggers(3 * TICKS_PER_HOUR);
        let hourly = hourly_triggers();
        let daily = daily_triggers();
        let now = truncate_to_micros(Utc::now());
        let custom_next = Some(now + Duration::hours(3));
        let daily_next = Some(now + Duration::days(1));
        assert!(set_schedule(&pool, id, custom.clone(), custom_next).await?);
        assert!(!set_schedule(&pool, unique("missing"), hourly.clone(), None).await?);

        let tx = crate::begin_tx(&pool).await?;
        let check_schedule = async |triggers: &Value, next: Option<DateTime<Utc>>| -> TestResult {
            let row = task_in_tx(&tx, id).await?;
            assert_eq!(&row.triggers, triggers);
            assert_eq!(row.next_run_at, next);
            Ok(())
        };
        check_schedule(&custom, custom_next).await?;
        assert!(!replace_matching_schedule_tx(&tx, id, &hourly, &daily, daily_next, true).await?);
        check_schedule(&custom, custom_next).await?;

        assert!(replace_matching_schedule_tx(&tx, id, &custom, &daily, daily_next, true).await?);
        check_schedule(&daily, daily_next).await?;

        ScheduledTasks::update_many()
            .col_expr(Column::State, Expr::val("Running"))
            .filter(Column::Id.eq(id))
            .exec(tx.conn())
            .await?;
        let hourly_next = Some(now + Duration::hours(1));
        assert!(replace_matching_schedule_tx(&tx, id, &daily, &hourly, hourly_next, true).await?);
        check_schedule(&hourly, daily_next).await?;
        let disabled = no_triggers();
        assert!(replace_matching_schedule_tx(&tx, id, &hourly, &disabled, None, false).await?);
        check_schedule(&disabled, None).await?;
        tx.commit().await?;
        delete_tasks(&pool, &[id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL 18"]
    async fn task_startup_recovery_and_initial_run_callbacks() -> TestResult {
        fn custom_next(triggers: &Value, end: DateTime<Utc>) -> Option<DateTime<Utc>> {
            next_run_after(triggers, end + Duration::minutes(17))
        }

        fn custom_initial(task: &ScheduledTaskRow, _now: DateTime<Utc>) -> Option<DateTime<Utc>> {
            task.triggers[0]["TestInitialRunUtc"].as_str()?.parse().ok()
        }

        let _guard = TASK_TESTS.write().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let initial = truncate_to_micros(Utc::now() + Duration::hours(7));
        let mut triggers = hourly_triggers();
        triggers[0]["TestInitialRunUtc"] = json!(initial);
        let (running, running_key) = insert_task(&pool, triggers.clone(), None).await?;
        let (cancelling, cancelling_key) = insert_task(&pool, daily_triggers(), None).await?;
        assert_started(&pool, running, running_key).await?;
        assert_started(&pool, cancelling, cancelling_key).await?;
        assert!(matches!(
            request_cancel(&pool, cancelling).await?,
            CancelTaskResult::CancelRequested(k) if k == cancelling_key
        ));

        recover_interrupted_tasks_with(&pool, custom_next).await?;
        for id in [running, cancelling] {
            let row = task_row(&pool, id).await?;
            let result = assert_finished(&row, "Cancelled", custom_next)?;
            assert!(
                result["ErrorMessage"]
                    .as_str()
                    .is_some_and(|error| error.starts_with("SERVER_SHUTDOWN: "))
            );
        }

        // Give both rows the same initial-run hint so only state distinguishes them.
        let (idle, _) = insert_task(&pool, triggers, None).await?;
        assert_started(&pool, running, running_key).await?;
        let before = task_row(&pool, running).await?;
        initialize_next_runs_with(&pool, custom_initial).await?;
        let initialized = task_row(&pool, idle).await?;
        assert_idle(&initialized);
        assert_eq!(initialized.next_run_at, Some(initial));
        let after = task_row(&pool, running).await?;
        assert_eq!(after.state, "Running");
        assert_eq!(after.next_run_at, before.next_run_at);
        assert_eq!(after.started_at, before.started_at);
        assert_eq!(after.current_progress, before.current_progress);
        assert_eq!(after.last_execution_result, before.last_execution_result);
        delete_tasks(&pool, &[running, cancelling, idle]).await
    }

    #[test]
    fn accepts_empty_or_interval_triggers() {
        assert!(validate_triggers(&json!([])).is_ok());
        assert!(validate_triggers(&interval_triggers(100)).is_ok());
    }

    #[test]
    fn accepts_the_schedulable_trigger_shapes_used_by_emby() {
        assert!(validate_triggers(&json!([{"Type": "StartupTrigger"}])).is_ok());
        assert!(
            validate_triggers(&json!([
                {"Type": "DailyTrigger", "TimeOfDayTicks": 72_000_000_000i64}
            ]))
            .is_ok()
        );
        assert!(
            validate_triggers(&json!([
                {
                    "Type": "WeeklyTrigger",
                    "TimeOfDayTicks": 108_000_000_000i64,
                    "DayOfWeek": "Sunday"
                }
            ]))
            .is_ok()
        );
    }

    #[test]
    fn rejects_invalid_trigger_shapes() {
        assert!(validate_triggers(&json!({})).is_err());
        assert!(validate_triggers(&json!([{"Type": "DailyTrigger"}])).is_err());
        assert!(
            validate_triggers(&json!([{"Type": "IntervalTrigger", "IntervalTicks": 0}])).is_err()
        );
        assert!(
            validate_triggers(&json!([
                {"Type": "DailyTrigger", "TimeOfDayTicks": 0, "MaxRuntimeTicks": 0}
            ]))
            .is_err()
        );
        assert!(
            validate_triggers(&json!([
                {"Type": "DailyTrigger", "TimeOfDayTicks": 0, "MaxRuntimeTicks": "one hour"}
            ]))
            .is_err()
        );
    }

    #[test]
    fn accepts_emby_task_time_limits() {
        assert!(
            validate_triggers(&json!([{
                "Type": "DailyTrigger",
                "TimeOfDayTicks": 72_000_000_000i64,
                "MaxRuntimeTicks": 144_000_000_000i64,
            }]))
            .is_ok()
        );
        assert!(
            validate_triggers(&json!([
                {"Type": "DailyTrigger", "TimeOfDayTicks": 0, "MaxRuntimeTicks": null}
            ]))
            .is_ok()
        );
    }

    #[test]
    fn builtin_media_tasks_are_disabled_by_default_and_localized() {
        let marker = BUILTIN_TASKS
            .iter()
            .find(|task| task.key == INTRO_MARKERS_TASK_KEY)
            .expect("marker task exists");
        let refresh = BUILTIN_TASKS
            .iter()
            .find(|task| task.key == REFRESH_LIBRARY_TASK_KEY)
            .expect("library refresh task exists");
        let previews = BUILTIN_TASKS
            .iter()
            .find(|task| task.key == REFRESH_CHAPTER_IMAGES_TASK_KEY)
            .expect("preview task exists");

        assert_eq!(marker.name, "检测剧集片头片尾");
        assert_eq!(refresh.name, "扫描媒体库");
        assert_eq!(previews.name, "提取视频预览缩略图");
        assert_eq!(builtin_task_triggers(marker), json!([]));
        assert_eq!(builtin_task_triggers(refresh), json!([]));
        assert_eq!(builtin_task_triggers(previews), json!([]));

        let external_lists = BUILTIN_TASKS
            .iter()
            .find(|task| task.key == REFRESH_EXTERNAL_LISTS_TASK_KEY)
            .expect("external list sync task exists");
        assert_eq!(external_lists.name, "同步外部榜单");
        assert_eq!(external_lists.category, "媒体库");
        assert_eq!(
            builtin_task_triggers(external_lists),
            interval_triggers(TICKS_PER_HOUR)
        );

        let library_covers = BUILTIN_TASKS
            .iter()
            .find(|task| task.key == REFRESH_LIBRARY_COVERS_TASK_KEY)
            .expect("library covers refresh task exists");
        assert_eq!(library_covers.name, "刷新媒体库与合集封面");
        assert_eq!(library_covers.category, "媒体库");
        assert_eq!(builtin_task_triggers(library_covers), json!([]));
    }

    #[test]
    fn enabled_filter_does_not_treat_missing_triggers_as_disabled() {
        assert!(is_enabled_filter_includes_builtin_tasks(None));
        assert!(is_enabled_filter_includes_builtin_tasks(Some(true)));
        assert!(!is_enabled_filter_includes_builtin_tasks(Some(false)));
    }

    #[test]
    fn computes_daily_weekly_and_interval_next_runs() {
        let from = "2026-07-29T01:30:00Z"
            .parse::<DateTime<Utc>>()
            .expect("valid test timestamp");
        let daily = next_run_after(
            &json!([{"Type": "DailyTrigger", "TimeOfDayTicks": 72_000_000_000i64}]),
            from,
        )
        .expect("daily trigger has a next run");
        assert_eq!(daily.to_rfc3339(), "2026-07-29T02:00:00+00:00");

        let weekly = next_run_after(
            &json!([
                {
                    "Type": "WeeklyTrigger",
                    "TimeOfDayTicks": 108_000_000_000i64,
                    "DayOfWeek": "Sunday"
                }
            ]),
            from,
        )
        .expect("weekly trigger has a next run");
        assert_eq!(weekly.to_rfc3339(), "2026-08-02T03:00:00+00:00");

        let startup_only = json!([{"Type": "StartupTrigger"}]);
        assert!(has_startup_trigger(&startup_only));
        assert_eq!(next_run_after(&startup_only, from), None);
    }
}
