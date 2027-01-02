//! Persistent scheduled-task definitions and execution state.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use crate::error::{DbError, DbResult};
use chrono::{DateTime, Utc};
use emby_core::concurrency::{KeyedAsyncLocks, lock_unpoisoned};
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, ConnectionTrait, DbBackend, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    SelectExt, Statement,
    prelude::DateTimeWithTimeZone,
    sea_query::{Expr, LockBehavior, LockType, OnConflict, Query, UpdateStatement},
};
use serde_json::{Value, json};
use sqlx::PgPool;

use crate::{
    DbTransaction,
    entities::scheduled_tasks::{ActiveModel, Column, Entity as ScheduledTasks, Model},
    orm::{orm_db, orm_err},
};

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

impl ScheduledTaskRow {
    fn run_start(&self) -> DbResult<DateTime<Utc>> {
        self.started_at
            .ok_or_else(|| missing_run_identity(&self.id, &self.key, &self.state))
    }

    fn invalid_schedule(&self, message: String) -> DbError {
        DbError::InternalError(format!(
            "Invalid triggers for scheduled task {} ({}): {message}",
            self.id, self.key
        ))
    }
}

/// A selected trigger is part of the occurrence, never part of the run identity.
/// Keep it alongside the task in the existing transactional settings store so
/// neither the public trigger array nor the task's execution history changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScheduledOccurrence {
    pub due_at: DateTime<Utc>,
    pub trigger_index: Option<usize>,
}

impl From<DateTime<Utc>> for ScheduledOccurrence {
    fn from(due_at: DateTime<Utc>) -> Self {
        Self {
            due_at,
            trigger_index: None,
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredOccurrence {
    due_micros: i64,
    trigger_index: usize,
    triggers: Value,
}

fn occurrence_key(id: &str) -> String {
    format!("scheduled_task_occurrence:{id}")
}

async fn save_occurrence(
    tx: &DbTransaction,
    id: &str,
    triggers: &Value,
    next: Option<ScheduledOccurrence>,
) -> DbResult<()> {
    let key = occurrence_key(id);
    let Some(ScheduledOccurrence {
        due_at,
        trigger_index: Some(trigger_index),
    }) = next
    else {
        return super::settings::delete_on(tx.conn(), &key).await;
    };
    let stored = StoredOccurrence {
        due_micros: due_at.timestamp_micros(),
        trigger_index,
        triggers: triggers.clone(),
    };
    let raw = serde_json::to_string(&stored)
        .map_err(|error| DbError::InternalError(error.to_string()))?;
    super::settings::set_tx(tx, &key, &raw).await
}

/// The settings row and task must come from the same statement snapshot.
pub struct TaskSchedule {
    pub task: ScheduledTaskRow,
    pub stored: Option<String>,
}

impl TaskSchedule {
    pub fn validate_occurrence(&self) -> DbResult<()> {
        let task = &self.task;
        // A claim consumes next_run_at. Older and in-flight runs retain
        // the selected trigger until settlement computes their next run.
        if self.stored.is_some() && task.next_run_at.is_none() && task.state == "Idle" {
            return Err(invalid_occurrence(&task.id));
        }
        decode_occurrence(
            &task.id,
            task.next_run_at,
            &task.triggers,
            self.stored.as_deref(),
        )?;
        Ok(())
    }
}

#[derive(sea_orm::FromQueryResult)]
struct ScheduleRecord {
    #[sea_orm(nested)]
    task: Model,
    stored: Option<String>,
}

fn stored_occurrence() -> Expr {
    Expr::cust(
        "(SELECT value FROM server_settings WHERE key = 'scheduled_task_occurrence:' || scheduled_tasks.id)",
    )
}

pub async fn list_schedules(pool: &PgPool) -> DbResult<Vec<TaskSchedule>> {
    let rows = ScheduledTasks::find()
        .column_as(stored_occurrence(), "stored")
        .order_by_asc(Column::Name)
        .order_by_asc(Column::Id)
        .into_model::<ScheduleRecord>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows
        .into_iter()
        .map(|row| TaskSchedule {
            task: model_to_row(row.task),
            stored: row.stored,
        })
        .collect())
}

/// Compute the next run from the stored triggers and execution end time.
pub type NextRun = fn(&Value, DateTime<Utc>) -> Result<Option<DateTime<Utc>>, String>;

/// Return a startup schedule for an idle task, or leave it unchanged with `None`.
pub type InitialRun = fn(&ScheduledTaskRow, DateTime<Utc>) -> Result<Option<DateTime<Utc>>, String>;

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

/// Use default triggers only on insert. Existing schedules and execution state are user data.
pub async fn upsert_definitions_tx(
    tx: &DbTransaction,
    definitions: &[TaskDefinition],
) -> DbResult<()> {
    if definitions.is_empty() {
        return Ok(());
    }
    let model = |task: &TaskDefinition| ActiveModel {
        id: Set(task.id.to_owned()),
        key: Set(task.key.to_owned()),
        name: Set(task.name.to_owned()),
        description: Set(Some(task.description.to_owned())),
        category: Set(Some(task.category.to_owned())),
        triggers: Set(task.triggers.clone()),
        is_hidden: Set(false),
        ..Default::default()
    };

    // Concurrent first starts can race on either unique index (id or key).
    // Let PostgreSQL arbitrate both, then use a fresh statement snapshot to
    // distinguish an identical seed from a rename or a key owned by another id.
    let inserted = ScheduledTasks::insert_many(definitions.iter().map(model))
        .on_conflict(OnConflict::new().do_nothing().to_owned())
        .exec_without_returning(tx.conn())
        .await
        .map_err(orm_err)?;
    if inserted == definitions.len() as u64 {
        return Ok(());
    }
    let ids: Vec<_> = definitions.iter().map(|task| task.id.to_owned()).collect();
    let current = ScheduledTasks::find()
        .select_only()
        .columns([
            Column::Id,
            Column::Key,
            Column::Name,
            Column::Description,
            Column::Category,
        ])
        .filter(crate::orm::col_eq_any(Column::Id, ids))
        .into_tuple::<(String, String, String, Option<String>, Option<String>)>()
        .all(tx.conn())
        .await
        .map_err(orm_err)?;
    let changes: Vec<_> = definitions
        .iter()
        .filter(|task| {
            !current
                .iter()
                .any(|(id, key, name, description, category)| {
                    id == task.id
                        && key == task.key
                        && name == task.name
                        && description.as_deref() == Some(task.description)
                        && category.as_deref() == Some(task.category)
                })
        })
        .map(model)
        .collect();
    if changes.is_empty() {
        return Ok(());
    }
    // Only id identifies the row to update. A key collision with another id
    // must still raise the original unique-constraint error.
    ScheduledTasks::insert_many(changes)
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
        .exec_without_returning(tx.conn())
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn list(pool: &PgPool, is_hidden: Option<bool>) -> DbResult<Vec<ScheduledTaskRow>> {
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

pub async fn get_by_id(pool: &PgPool, id: &str) -> DbResult<Option<ScheduledTaskRow>> {
    let row = ScheduledTasks::find_by_id(id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

pub async fn get_by_key(pool: &PgPool, key: &str) -> DbResult<Option<ScheduledTaskRow>> {
    let row = ScheduledTasks::find()
        .filter(Column::Key.eq(key))
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

#[cfg(any(test, feature = "test-support"))]
pub async fn set_last_execution_result_for_test(
    pool: &PgPool,
    id: &str,
    result: Value,
) -> DbResult<()> {
    ScheduledTasks::update_many()
        .col_expr(Column::LastExecutionResult, Expr::val(Some(result)))
        .filter(Column::Id.eq(id))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
pub async fn lock_task_by_key_tx(tx: &DbTransaction, key: &str) -> DbResult<bool> {
    Ok(ScheduledTasks::find()
        .filter(Column::Key.eq(key))
        .lock_exclusive()
        .one(tx.conn())
        .await
        .map_err(orm_err)?
        .is_some())
}

#[cfg(feature = "test-support")]
pub async fn delete_by_keys(pool: &PgPool, keys: &[&str]) -> DbResult<()> {
    if keys.is_empty() {
        return Ok(());
    }
    let keys: Vec<String> = keys.iter().map(|&key| key.to_owned()).collect();
    ScheduledTasks::delete_many()
        .filter(crate::orm::col_eq_any(Column::Key, keys))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
pub async fn has_blocked_lock_waiter(pool: &PgPool, blocker_pid: i32) -> DbResult<bool> {
    Ok(blocked_lock_waiter_pid(pool, blocker_pid).await?.is_some())
}

/// Identify the next backend in a row-lock queue without relying on timing.
#[cfg(any(test, feature = "test-support"))]
pub async fn blocked_lock_waiter_pid(pool: &PgPool, blocker_pid: i32) -> DbResult<Option<i32>> {
    use sea_orm::sea_query::Alias;

    let select = Query::select()
        .column(Alias::new("pid"))
        .from(Alias::new("pg_stat_activity"))
        .and_where(Expr::cust_with_values(
            "wait_event_type = 'Lock' AND $1 = ANY(pg_blocking_pids(pid))",
            [blocker_pid],
        ))
        .limit(1)
        .take();
    crate::orm::fetch_optional_value(&orm_db(pool), &select).await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartTaskKeyResult {
    Started(String),
    NotFound,
    NotIdle,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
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

// Serialize minting per ID until the database timestamp is recorded. A failed
// commit can still have a deferred settlement, so retain the floor across
// rollback. Unknown IDs never create a persistent floor.
static CLAIM_LOCKS: LazyLock<KeyedAsyncLocks<String>> = LazyLock::new(KeyedAsyncLocks::default);
static CLAIM_FLOORS: LazyLock<Mutex<HashMap<String, i64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn min_started_at(id: &str) -> DbResult<DateTime<Utc>> {
    let floor = lock_unpoisoned(&CLAIM_FLOORS)
        .get(id)
        .copied()
        .unwrap_or_default();
    let micros = floor.saturating_add(1).max(Utc::now().timestamp_micros());
    DateTime::from_timestamp_micros(micros).ok_or_else(|| {
        DbError::InternalError(format!("Claim timestamp out of range for task {id}"))
    })
}

fn advance_claim_floor(id: String, started_at: DateTime<Utc>) {
    let mut floors = lock_unpoisoned(&CLAIM_FLOORS);
    let floor = floors.entry(id).or_default();
    *floor = (*floor).max(started_at.timestamp_micros());
}

// Both claim paths use the same expression. Only fixed SQL references are interpolated.
fn monotonic_started_at_sql(floor: &'static str) -> String {
    format!(
        r"GREATEST(
            clock_timestamp(),
            {floor},
            COALESCE(started_at + INTERVAL '1 microsecond', '-infinity'::timestamptz),
            CASE
                WHEN jsonb_typeof(last_execution_result->'StartTimeUtc') = 'string'
                     AND (last_execution_result->>'StartTimeUtc') ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}T'
                THEN (last_execution_result->>'StartTimeUtc')::timestamptz + INTERVAL '1 microsecond'
                ELSE '-infinity'::timestamptz
            END
        )"
    )
}

fn start_task_update(floor: DateTime<Utc>) -> UpdateStatement {
    let started_at = Expr::cust_with_values(monotonic_started_at_sql("$1::timestamptz"), [floor]);
    Query::update()
        .table(ScheduledTasks)
        .value(Column::State, "Running")
        .value(Column::CurrentProgress, 0.0_f32)
        .value(Column::StartedAt, started_at)
        .value(Column::NextRunAt, Option::<DateTime<Utc>>::None)
        .take()
}

async fn task_exists(db: &impl ConnectionTrait, id: &str) -> DbResult<bool> {
    let select = Query::select()
        .column(Column::Id)
        .from(ScheduledTasks)
        .and_where(Column::Id.eq(id))
        .take();
    Ok(db.query_one(&select).await.map_err(orm_err)?.is_some())
}

pub async fn start_returning_key(pool: &PgPool, id: &str) -> DbResult<StartTaskKeyResult> {
    Ok(match start_returning_run(pool, id).await? {
        StartTaskRunResult::Started(run) => StartTaskKeyResult::Started(run.key),
        StartTaskRunResult::NotFound => StartTaskKeyResult::NotFound,
        StartTaskRunResult::NotIdle => StartTaskKeyResult::NotIdle,
    })
}

pub async fn start_returning_run(pool: &PgPool, id: &str) -> DbResult<StartTaskRunResult> {
    start_returning_run_conn(&orm_db(pool), id).await
}

pub async fn start_returning_run_tx(tx: &DbTransaction, id: &str) -> DbResult<StartTaskRunResult> {
    start_returning_run_conn(tx.conn(), id).await
}

async fn start_returning_run_conn(
    conn: &impl ConnectionTrait,
    id: &str,
) -> DbResult<StartTaskRunResult> {
    let _guard = CLAIM_LOCKS.lock_owned(id.to_owned()).await;
    let update = start_task_update(min_started_at(id)?)
        .and_where(Column::Id.eq(id))
        .and_where(idle_task())
        .returning(Query::returning().columns([Column::Key, Column::StartedAt]))
        .take();
    if let Some(row) = conn.query_one(&update).await.map_err(orm_err)? {
        let (key, started_at): (String, DateTimeWithTimeZone) =
            row.try_get_many_by_index().map_err(orm_err)?;
        let started_at = started_at.with_timezone(&Utc);
        advance_claim_floor(id.to_owned(), started_at);
        return Ok(StartTaskRunResult::Started(ClaimedTaskRun {
            key,
            started_at,
        }));
    }
    Ok(if task_exists(conn, id).await? {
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

pub async fn request_cancel(pool: &PgPool, id: &str) -> DbResult<CancelTaskResult> {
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
) -> DbResult<CancelTaskRunResult> {
    let db = orm_db(pool);
    let update = Query::update()
        .table(ScheduledTasks)
        .value(Column::State, "Cancelling")
        .and_where(Column::Id.eq(id))
        .and_where(Column::State.eq("Running"))
        .and_where(Column::StartedAt.is_not_null())
        .returning(Query::returning().columns([Column::Key, Column::StartedAt]))
        .take();
    if let Some(row) = db.query_one(&update).await.map_err(orm_err)? {
        let (key, started_at): (String, Option<DateTimeWithTimeZone>) =
            row.try_get_many_by_index().map_err(orm_err)?;
        let Some(started_at) = started_at else {
            return Err(missing_run_identity(id, &key, "Cancelling"));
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
    if matches!(state.as_str(), "Running" | "Cancelling") && started_at.is_none() {
        return Err(missing_run_identity(id, &key, &state));
    }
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

fn missing_run_identity(id: &str, key: &str, state: &str) -> DbError {
    DbError::InternalError(format!(
        "Scheduled task {id} ({key}) is in state {state} with NULL started_at"
    ))
}

pub async fn set_schedule(
    pool: &PgPool,
    id: &str,
    triggers: Value,
    next_run_at: Option<DateTime<Utc>>,
) -> DbResult<bool> {
    let tx = crate::begin_tx(pool).await?;
    let updated = set_occurrence_tx(&tx, id, triggers, next_run_at.map(Into::into)).await?;
    tx.commit().await?;
    Ok(updated)
}

pub async fn locked_schedule(tx: &DbTransaction, id: &str) -> DbResult<Option<TaskSchedule>> {
    let Some(row) = ScheduledTasks::find_by_id(id)
        .lock_exclusive()
        .one(tx.conn())
        .await
        .map_err(orm_err)?
    else {
        return Ok(None);
    };
    // Read after acquiring the task lock, including changes by a prior owner.
    let stored = super::settings::get_tx(tx, &occurrence_key(id)).await?;
    Ok(Some(TaskSchedule {
        task: model_to_row(row),
        stored,
    }))
}

pub async fn set_occurrence_tx(
    tx: &DbTransaction,
    id: &str,
    triggers: Value,
    next: Option<ScheduledOccurrence>,
) -> DbResult<bool> {
    let updated = ScheduledTasks::update_many()
        .col_expr(Column::Triggers, Expr::val(triggers.clone()))
        .col_expr(
            Column::NextRunAt,
            Expr::val(next.map(|n| n.due_at.fixed_offset())),
        )
        .filter(Column::Id.eq(id))
        .exec(tx.conn())
        .await
        .map_err(orm_err)?;
    if updated.rows_affected == 1 {
        save_occurrence(tx, id, &triggers, next).await?;
    }
    Ok(updated.rows_affected == 1)
}

/// Lock the single definition that owns a managed schedule. Return false if missing.
pub async fn lock_task_definition_tx(tx: &DbTransaction, id: &str, key: &str) -> DbResult<bool> {
    Ok(ScheduledTasks::find_by_id(id)
        .select_only()
        .column(Column::Id)
        .filter(Column::Key.eq(key))
        .lock_exclusive()
        .into_tuple::<String>()
        .one(tx.conn())
        .await
        .map_err(orm_err)?
        .is_some())
}

/// Replace a managed schedule only while its triggers still match the expected value.
pub async fn replace_matching_schedule_tx(
    tx: &DbTransaction,
    id: &str,
    expected: &Value,
    replacement: &Value,
    next_run_at: Option<DateTime<Utc>>,
    preserve_running_next: bool,
) -> DbResult<bool> {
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
    if updated.rows_affected == 1 {
        save_occurrence(tx, id, replacement, None).await?;
    }
    Ok(updated.rows_affected == 1)
}

pub async fn initialize_next_runs_with<T: Into<ScheduledOccurrence>>(
    pool: &PgPool,
    initial: fn(&ScheduledTaskRow, DateTime<Utc>) -> Result<Option<T>, String>,
) -> DbResult<()> {
    for schedule in list_schedules(pool).await? {
        let task = &schedule.task;
        if task.state != "Idle" {
            continue;
        }
        let next_run_at =
            initial(task, Utc::now()).map_err(|message| task.invalid_schedule(message))?;
        if let Err(error) = schedule.validate_occurrence() {
            tracing::error!(%error, "Skipping damaged schedule until its triggers are saved");
            continue;
        }
        let Some(next_run_at) = next_run_at else {
            continue;
        };
        let next: ScheduledOccurrence = next_run_at.into();
        let tx = crate::begin_tx(pool).await?;
        let updated = ScheduledTasks::update_many()
            .col_expr(
                Column::NextRunAt,
                Expr::val(Some(next.due_at.fixed_offset())),
            )
            .filter(Column::Id.eq(&task.id))
            .filter(Column::Triggers.eq(task.triggers.clone()))
            .filter(idle_task())
            .exec(tx.conn())
            .await
            .map_err(orm_err)?;
        if updated.rows_affected == 1 {
            save_occurrence(&tx, &task.id, &task.triggers, Some(next)).await?;
        }
        tx.commit().await?;
    }
    Ok(())
}

pub async fn recover_interrupted_tasks_with<T: Into<ScheduledOccurrence>>(
    pool: &PgPool,
    next: fn(&Value, DateTime<Utc>) -> Result<Option<T>, String>,
) -> DbResult<()> {
    for schedule in list_schedules(pool).await? {
        let task = &schedule.task;
        if !matches!(task.state.as_str(), "Running" | "Cancelling") {
            continue;
        }
        let damaged = schedule.validate_occurrence().is_err();
        let started_at = task.run_start()?;
        let end_time = Utc::now();
        let result = json!({
            "StartTimeUtc": started_at,
            "EndTimeUtc": end_time,
            "Status": "Cancelled",
            "Name": task.name,
            "Key": task.key,
            "Id": task.id,
            "ErrorMessage": "SERVER_SHUTDOWN: The server restarted before this task completed.",
        });
        let occurrence = next(&task.triggers, end_time)
            .map_err(|message| task.invalid_schedule(message))?
            .map(Into::into);
        let next_run_at = if damaged {
            task.next_run_at.map(|at| at.fixed_offset())
        } else {
            occurrence.map(|n: ScheduledOccurrence| n.due_at.fixed_offset())
        };
        let tx = crate::begin_tx(pool).await?;
        let updated = ScheduledTasks::update_many()
            .col_expr(Column::State, Expr::val("Idle"))
            .col_expr(Column::CurrentProgress, Expr::val(Option::<f32>::None))
            .col_expr(
                Column::StartedAt,
                Expr::val(Option::<DateTimeWithTimeZone>::None),
            )
            .col_expr(Column::LastExecutionResult, Expr::val(Some(result)))
            .col_expr(Column::NextRunAt, Expr::val(next_run_at))
            .filter(Column::Id.eq(&task.id))
            .filter(Column::Triggers.eq(task.triggers.clone()))
            .filter(Column::StartedAt.eq(started_at.fixed_offset()))
            .filter(Column::State.is_in(["Running", "Cancelling"]))
            .exec(tx.conn())
            .await
            .map_err(orm_err)?;
        if updated.rows_affected == 1 && !damaged {
            save_occurrence(&tx, &task.id, &task.triggers, occurrence).await?;
        }
        tx.commit().await?;
    }
    Ok(())
}

/// Claim in due order up to the reserved capacity. The caller's transaction holds the locks.
pub async fn claim_due_tasks_tx(tx: &DbTransaction, limit: usize) -> DbResult<Vec<String>> {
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
) -> DbResult<Vec<ClaimedTaskRun>> {
    Ok(claim_scheduled_runs_tx(tx, limit, |_, _| Ok(()))
        .await?
        .into_iter()
        .map(|(run, ())| run)
        .collect())
}

fn invalid_occurrence(id: &str) -> DbError {
    DbError::InternalError(format!("Invalid scheduled occurrence for {id}"))
}

fn decode_occurrence(
    id: &str,
    due_at: Option<DateTime<Utc>>,
    triggers: &Value,
    stored: Option<&str>,
) -> DbResult<Option<usize>> {
    let Some(raw) = stored else { return Ok(None) };
    let saved: StoredOccurrence = serde_json::from_str(raw).map_err(|_| invalid_occurrence(id))?;
    if due_at.is_some_and(|due| saved.due_micros != due.timestamp_micros())
        || DateTime::from_timestamp_micros(saved.due_micros).is_none()
        || saved.triggers != *triggers
        || triggers.get(saved.trigger_index).is_none()
    {
        return Err(invalid_occurrence(id));
    }
    Ok(Some(saved.trigger_index))
}

#[derive(sea_orm::FromQueryResult)]
struct DueTask {
    id: String,
    next_run_at: DateTime<Utc>,
    triggers: Value,
    stored: Option<String>,
    delay: f64,
}

async fn timers(conn: &impl ConnectionTrait, due_only: bool) -> DbResult<Vec<DueTask>> {
    let mut query = ScheduledTasks::find()
        .select_only()
        .columns([Column::Id, Column::NextRunAt, Column::Triggers])
        .column_as(stored_occurrence(), "stored")
        .column_as(
            Expr::cust("EXTRACT(EPOCH FROM (next_run_at - NOW()))::double precision"),
            "delay",
        )
        .filter(idle_task())
        .filter(Column::NextRunAt.is_not_null());
    if due_only {
        query = query.filter(Expr::cust("next_run_at <= NOW()"));
    }
    query
        .order_by_asc(Column::NextRunAt)
        .order_by_asc(Column::Id)
        .into_model::<DueTask>()
        .all(conn)
        .await
        .map_err(orm_err)
}

// Only schedule data errors are local to a timer. Query, row decoding and
// claim identity errors must still reach the scheduler's retry classifier.
fn eligible_timers<T>(
    rows: Vec<DueTask>,
    prepare: fn(&Value, ScheduledOccurrence) -> Result<T, String>,
) -> impl Iterator<Item = (DueTask, T)> {
    rows.into_iter().filter_map(move |row| {
        let trigger_index = decode_occurrence(
            &row.id,
            Some(row.next_run_at),
            &row.triggers,
            row.stored.as_deref(),
        )
        .ok()?;
        let occurrence = ScheduledOccurrence {
            due_at: row.next_run_at,
            trigger_index,
        };
        let prepared = prepare(&row.triggers, occurrence).ok()?;
        Some((row, prepared))
    })
}

pub async fn claim_scheduled_runs_tx<T>(
    tx: &DbTransaction,
    limit: usize,
    prepare: fn(&Value, ScheduledOccurrence) -> Result<T, String>,
) -> DbResult<Vec<(ClaimedTaskRun, T)>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let conn = tx.conn();
    let mut guards = Vec::new();
    let mut candidates = Vec::new();
    let mut prepared = HashMap::new();
    // Never wait on the process lock while holding database locks. Validate
    // before applying the batch limit so a bad head cannot starve its peers.
    for (row, value) in eligible_timers(timers(conn, true).await?, prepare) {
        if let Some(guard) = CLAIM_LOCKS.try_lock_owned(row.id.clone()) {
            guards.push(guard);
            let floor = min_started_at(&row.id)?;
            candidates.push(json!({
                "id": row.id, "floor_at": floor, "due_at": row.next_run_at,
                "triggers": row.triggers, "stored": row.stored,
            }));
            prepared.insert(row.id, value);
        }
    }
    if candidates.is_empty() {
        return Ok(Vec::new());
    }

    let update = start_locked_tasks_statement(Value::Array(candidates), limit);
    let mut runs = Vec::new();
    for row in conn.query_all_raw(update).await.map_err(orm_err)? {
        let (id, key, started_at): (String, String, DateTimeWithTimeZone) =
            row.try_get_many_by_index().map_err(orm_err)?;
        let started_at = started_at.with_timezone(&Utc);
        let value = prepared
            .remove(&id)
            .ok_or_else(|| invalid_occurrence(&id))?;
        advance_claim_floor(id, started_at);
        runs.push((ClaimedTaskRun { key, started_at }, value));
    }
    drop(guards);
    Ok(runs)
}

fn start_locked_tasks_statement(candidates: Value, limit: usize) -> Statement {
    let started_at = monotonic_started_at_sql("due.floor_at");
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    // Recheck every validated input under the claim lock. An intervening
    // schedule edit must never inherit the budget of an earlier occurrence.
    // arch-guard: allow-raw-sql(PostgreSQL recordset binds validated schedules and floors to a SKIP LOCKED batch)
    Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!(
            "WITH due AS (
                SELECT t.id, t.next_run_at AS due_at, v.floor_at
                FROM scheduled_tasks t
                JOIN jsonb_to_recordset($1::jsonb) AS v(id text, floor_at timestamptz,
                     due_at timestamptz, triggers jsonb, stored text) ON v.id = t.id
                LEFT JOIN server_settings s ON s.key = 'scheduled_task_occurrence:' || t.id
                WHERE t.state = 'Idle' AND t.next_run_at IS NOT NULL AND t.next_run_at <= NOW()
                  AND t.next_run_at = v.due_at AND t.triggers = v.triggers
                  AND s.value IS NOT DISTINCT FROM v.stored
                ORDER BY t.next_run_at, t.id
                LIMIT $2 FOR UPDATE OF t SKIP LOCKED
             ), claimed AS (
                UPDATE scheduled_tasks t
                SET state = 'Running', current_progress = 0,
                    started_at = {started_at}, next_run_at = NULL
                FROM due WHERE t.id = due.id
                RETURNING t.id, t.key, t.started_at, due.due_at
             )
             SELECT id, key, started_at FROM claimed ORDER BY due_at, id"
        ),
        [candidates.into(), limit.into()],
    )
}

/// Use the same eligibility check as claiming, with the PostgreSQL clock.
pub async fn next_due_delay_secs<T>(
    pool: &PgPool,
    prepare: fn(&Value, ScheduledOccurrence) -> Result<T, String>,
) -> DbResult<Option<f64>> {
    let rows = timers(&orm_db(pool), false).await?;
    Ok(eligible_timers(rows, prepare)
        .next()
        .map(|(row, _)| row.delay))
}

pub async fn is_cancelling(pool: &PgPool, key: &str) -> DbResult<bool> {
    ScheduledTasks::find()
        .filter(Column::Key.eq(key))
        .filter(Column::State.eq("Cancelling"))
        .exists(&orm_db(pool))
        .await
        .map_err(orm_err)
}

fn run_is_cancelling_or_superseded(
    live: Option<(String, Option<DateTimeWithTimeZone>)>,
    run: &ClaimedTaskRun,
) -> bool {
    let expected = run.started_at.fixed_offset();
    !matches!(
        live,
        Some((state, Some(started_at))) if state == "Running" && started_at == expected
    )
}

/// Fail-closed cancellation and run-identity check: returns `Ok(true)` when the
/// task row is missing, no longer `"Running"` (including `"Cancelling"` and
/// `"Idle"`), or owned by a different `started_at` generation.
pub async fn is_run_cancelling_or_superseded(
    pool: &PgPool,
    run: &ClaimedTaskRun,
) -> DbResult<bool> {
    let live = ScheduledTasks::find()
        .select_only()
        .columns([Column::State, Column::StartedAt])
        .filter(Column::Key.eq(&run.key))
        .into_tuple::<(String, Option<DateTimeWithTimeZone>)>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(run_is_cancelling_or_superseded(live, run))
}

pub async fn set_progress_by_key(pool: &PgPool, key: &str, progress: f32) -> DbResult<()> {
    // Concurrent workers can finish their writes out of order. Each new run
    // resets current_progress when claimed, so only advance the active run.
    let progress = progress.clamp(0.0, 100.0);
    ScheduledTasks::update_many()
        .col_expr(Column::CurrentProgress, Expr::val(Some(progress)))
        .filter(Column::Key.eq(key))
        .filter(Column::State.is_in(["Running", "Cancelling"]))
        .filter(
            sea_orm::Condition::any()
                .add(Column::CurrentProgress.is_null())
                .add(Column::CurrentProgress.lt(progress)),
        )
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

fn progress_for_run_update(
    run: &ClaimedTaskRun,
    progress: f32,
) -> sea_orm::UpdateMany<ScheduledTasks> {
    let progress = progress.clamp(0.0, 100.0);
    ScheduledTasks::update_many()
        .col_expr(Column::CurrentProgress, Expr::val(Some(progress)))
        .filter(Column::Key.eq(&run.key))
        .filter(Column::StartedAt.eq(run.started_at.fixed_offset()))
        .filter(Column::State.is_in(["Running", "Cancelling"]))
        .filter(
            sea_orm::Condition::any()
                .add(Column::CurrentProgress.is_null())
                .add(Column::CurrentProgress.lt(progress)),
        )
}

/// Update `current_progress` only while `(key, started_at)` still belongs to
/// `run`, preventing a late write from an exited/superseded worker from
/// mutating a newer execution.
pub async fn set_progress_for_run(
    pool: &PgPool,
    run: &ClaimedTaskRun,
    progress: f32,
) -> DbResult<()> {
    if progress.is_nan() {
        return Ok(());
    }
    progress_for_run_update(run, progress)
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
pub enum RowLockMode {
    Wait,
    Nowait,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskFinish<'a> {
    WorkerExit(Option<&'a str>),
    CancelPreservingUserStop(Option<&'a str>),
    CancelOverridingUserStop(Option<&'a str>),
}

/// A retry after a lost commit acknowledgement may encounter a newer run.
/// Always verify the claimed identity under the same lock as the terminal write.
pub async fn finish_run<T: Into<ScheduledOccurrence>>(
    pool: &PgPool,
    run: &ClaimedTaskRun,
    action: TaskFinish<'_>,
    lock_mode: RowLockMode,
    next: fn(&Value, DateTime<Utc>) -> Result<Option<T>, String>,
) -> DbResult<Option<TaskCompletion>> {
    finish(
        pool,
        &run.key,
        Some(run.started_at),
        action,
        lock_mode,
        next,
    )
    .await
}

/// Finish whichever run is current. A worker with a claim must use finish_run.
pub async fn finish_task<T: Into<ScheduledOccurrence>>(
    pool: &PgPool,
    key: &str,
    action: TaskFinish<'_>,
    next: fn(&Value, DateTime<Utc>) -> Result<Option<T>, String>,
) -> DbResult<Option<TaskCompletion>> {
    finish(pool, key, None, action, RowLockMode::Wait, next).await
}

/// Compute the next run while holding the task row lock. The callback must be pure.
async fn finish<T: Into<ScheduledOccurrence>>(
    pool: &PgPool,
    key: &str,
    expected_started_at: Option<DateTime<Utc>>,
    action: TaskFinish<'_>,
    lock_mode: RowLockMode,
    next: fn(&Value, DateTime<Utc>) -> Result<Option<T>, String>,
) -> DbResult<Option<TaskCompletion>> {
    let tx = crate::begin_tx(pool).await?;
    let select = ScheduledTasks::find().filter(Column::Key.eq(key));
    let select = match lock_mode {
        RowLockMode::Wait => select.lock_exclusive(),
        RowLockMode::Nowait => select.lock_with_behavior(LockType::Update, LockBehavior::Nowait),
    };
    let task = match select.one(tx.conn()).await.map_err(orm_err) {
        Ok(Some(model)) => model_to_row(model),
        Ok(None) => {
            tx.rollback().await?;
            return Ok(None);
        }
        Err(error) => {
            let _ = tx.rollback().await;
            return Err(error);
        }
    };
    if task.state != "Running" && task.state != "Cancelling" {
        tx.rollback().await?;
        return Ok(None);
    }
    let started_at = task.run_start()?;
    if let Some(expected) = expected_started_at
        && started_at != expected
    {
        tx.rollback().await?;
        return Ok(None);
    }

    let end_time = Utc::now();
    let (status, status_enum, error) = match action {
        TaskFinish::CancelOverridingUserStop(error) => {
            ("Cancelled", TaskCompletionStatus::Cancelled, error)
        }
        _ if task.state == "Cancelling" => ("Cancelled", TaskCompletionStatus::Cancelled, None),
        TaskFinish::CancelPreservingUserStop(error) => {
            ("Cancelled", TaskCompletionStatus::Cancelled, error)
        }
        TaskFinish::WorkerExit(Some(error)) => {
            ("Failed", TaskCompletionStatus::Failed, Some(error))
        }
        TaskFinish::WorkerExit(None) => ("Completed", TaskCompletionStatus::Completed, None),
    };
    let effective_error = error.map(str::to_owned);
    let mut result = json!({
        "StartTimeUtc": started_at,
        "EndTimeUtc": end_time,
        "Status": status,
        "Name": task.name,
        "Key": task.key,
        "Id": task.id,
    });
    if let Some(error_message) = effective_error.as_deref() {
        result["ErrorMessage"] = json!(error_message);
    }
    let occurrence = next(&task.triggers, end_time)
        .map_err(|message| task.invalid_schedule(message))?
        .map(Into::into);
    let next_run_at = occurrence.map(|n: ScheduledOccurrence| n.due_at.fixed_offset());
    save_occurrence(&tx, &task.id, &task.triggers, occurrence).await?;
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
    use chrono::Duration;
    use tokio::sync::RwLock;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    // Startup recovery and initialization scan the whole table.
    static TASK_TESTS: RwLock<()> = RwLock::const_new(());

    fn unique(prefix: &str) -> &'static str {
        Box::leak(format!("{prefix}-{}", uuid::Uuid::new_v4()).into_boxed_str())
    }

    #[tokio::test]
    async fn claim_locks_isolate_floors_and_do_not_retain_unknown_ids() -> TestResult {
        let id = unique("clock");
        let other = unique("unknown");
        let guard = CLAIM_LOCKS.lock_owned(id.to_owned()).await;
        assert!(CLAIM_LOCKS.try_lock_owned(id.to_owned()).is_none());
        assert!(CLAIM_LOCKS.try_lock_owned(other.to_owned()).is_some());
        let future = truncate_to_micros(Utc::now() + Duration::hours(1));
        advance_claim_floor(id.to_owned(), future);
        drop(guard);
        let _next = CLAIM_LOCKS.lock_owned(id.to_owned()).await;
        assert_eq!(min_started_at(id)?, future + Duration::microseconds(1));
        assert!(min_started_at(other)? < future);
        assert!(!lock_unpoisoned(&CLAIM_FLOORS).contains_key(other));
        Ok(())
    }

    #[test]
    fn selected_occurrence_is_tied_to_the_stored_schedule_and_timestamp() -> TestResult {
        let due = Utc::now();
        let schedule = json!([{}, {}]);
        let raw = serde_json::to_string(&StoredOccurrence {
            due_micros: due.timestamp_micros(),
            trigger_index: 1,
            triggers: schedule.clone(),
        })?;
        assert_eq!(
            decode_occurrence("id", Some(truncate_to_micros(due)), &schedule, Some(&raw))?,
            Some(1)
        );
        assert!(decode_occurrence("id", Some(due), &json!([{}]), Some(&raw)).is_err());
        assert!(
            decode_occurrence(
                "id",
                Some(due + Duration::seconds(1)),
                &schedule,
                Some(&raw)
            )
            .is_err()
        );
        assert!(decode_occurrence("id", Some(due), &schedule, Some("bad")).is_err());
        Ok(())
    }

    #[test]
    fn invalid_timers_do_not_consume_capacity_or_select_the_next_delay() {
        let timer = |id: &str, stored: Option<&str>, delay| DueTask {
            id: id.to_owned(),
            stored: stored.map(str::to_owned),
            delay,
            triggers: json!([{"Type":"StartupTrigger"}]),
            next_run_at: DateTime::UNIX_EPOCH,
        };
        let timers = vec![
            timer("bad", Some("bad"), -2.0),
            timer(
                "mismatch",
                Some(
                    r#"{"due_micros":1,"trigger_index":0,"triggers":[{"Type":"StartupTrigger"}]}"#,
                ),
                -1.0,
            ),
            timer("healthy", None, 0.0),
        ];
        let eligible = eligible_timers(timers, |_, occurrence| Ok(occurrence))
            .take(1)
            .map(|(row, _)| (row.id, row.delay))
            .collect::<Vec<_>>();
        assert_eq!(eligible, [("healthy".to_owned(), 0.0)]);
        assert!(
            eligible_timers(vec![timer("bad", Some("null"), -1.0)], |_, _| Ok(()))
                .next()
                .is_none()
        );
    }

    fn empty_schedule() -> Value {
        json!([])
    }

    fn test_schedule_hours(hours: i64) -> Value {
        json!([{"hours": hours}])
    }

    fn test_next_run(
        schedule: &Value,
        end: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, String> {
        let Some(hours) = schedule[0]["hours"].as_i64() else {
            return Ok(None);
        };
        Ok(end.checked_add_signed(Duration::try_hours(hours).ok_or("invalid test interval")?))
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

    async fn assert_started(pool: &PgPool, id: &str, key: &str) -> DbResult<()> {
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
        let expected = next(&row.triggers, end_time)?.ok_or("missing next run")?;
        assert_eq!(row.next_run_at, Some(truncate_to_micros(expected)));
        Ok(result)
    }

    async fn assert_task_identity_constraints(
        pool: &PgPool,
        existing: &TaskDefinition,
    ) -> TestResult {
        for (key, triggers, constraint) in [
            (existing.key, empty_schedule(), "scheduled_tasks_key_unique"),
            ("  ", empty_schedule(), "scheduled_tasks_key_not_blank"),
            (unique("key"), json!({}), "scheduled_tasks_triggers_array"),
        ] {
            let other = TaskDefinition {
                id: unique("task"),
                key,
                triggers,
                ..existing.clone()
            };
            let tx = crate::begin_tx(pool).await?;
            let rejected = upsert_definitions_tx(&tx, &[other]).await;
            tx.rollback().await?;
            let Err(error) = rejected else {
                return Err(format!("{constraint} accepted invalid task definition").into());
            };
            assert_eq!(error.constraint_name(), Some(constraint));
        }
        Ok(())
    }

    async fn seed_concurrently(pool: &PgPool, task: TaskDefinition) -> TestResult {
        let first = crate::begin_tx(pool).await?;
        let blocker = first.backend_pid().await?;
        upsert_definitions_tx(&first, std::slice::from_ref(&task)).await?;
        let id = task.id;
        let version = || {
            ScheduledTasks::find_by_id(id)
                .select_only()
                .column_as(Expr::cust("xmin::text"), "row_version")
                .into_tuple::<String>()
        };
        let original = version().one(first.conn()).await?.ok_or("missing seed")?;
        let second = crate::begin_tx(pool).await?;
        let contender = tokio::spawn(async move {
            upsert_definitions_tx(&second, &[task]).await?;
            second.commit().await
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !has_blocked_lock_waiter(pool, blocker).await? {
            assert!(!contender.is_finished(), "seed skipped uncommitted task");
            assert!(std::time::Instant::now() < deadline, "no concurrent seed");
            tokio::task::yield_now().await;
        }
        first.commit().await?;
        contender.await??;
        let current = version().one(&orm_db(pool)).await?.ok_or("lost seed")?;
        assert_eq!(current, original, "identical seed rewrote the task");
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn task_definition_upsert_preserves_user_trigger_and_runtime_state() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let id = unique("task");
        let original = TaskDefinition {
            id,
            key: unique("key"),
            name: "Original task",
            description: "Original description",
            category: "Original category",
            triggers: test_schedule_hours(1),
        };
        seed_concurrently(&pool, original).await?;

        let tx = crate::begin_tx(&pool).await?;
        upsert_definitions_tx(&tx, &[]).await?;
        let custom = test_schedule_hours(3);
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
            triggers: test_schedule_hours(24),
        };
        upsert_definitions_tx(&tx, std::slice::from_ref(&updated)).await?;
        tx.commit().await?;

        assert_task_identity_constraints(&pool, &updated).await?;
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
    #[ignore = "requires disposable PostgreSQL"]
    async fn start_returning_run_tx_respects_commit_rollback_and_task_state() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let (id, key) = insert_task(&pool, empty_schedule(), None).await?;

        let tx = crate::begin_tx(&pool).await?;
        assert!(matches!(
            start_returning_run_tx(&tx, id).await?,
            StartTaskRunResult::Started(run) if run.key == key
        ));
        tx.rollback().await?;
        assert_idle(&task_row(&pool, id).await?);

        let tx = crate::begin_tx(&pool).await?;
        let StartTaskRunResult::Started(run) = start_returning_run_tx(&tx, id).await? else {
            return Err("expected to claim the rolled-back task".into());
        };
        tx.commit().await?;
        let row = task_row(&pool, id).await?;
        assert_eq!(run.key, key);
        assert_eq!(row.state, "Running");
        assert_eq!(row.started_at, Some(run.started_at));

        let tx = crate::begin_tx(&pool).await?;
        assert_eq!(
            start_returning_run_tx(&tx, id).await?,
            StartTaskRunResult::NotIdle
        );
        assert_eq!(
            start_returning_run_tx(&tx, unique("missing")).await?,
            StartTaskRunResult::NotFound
        );
        tx.rollback().await?;
        delete_tasks(&pool, &[id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn task_claim_transaction_rollback_leaves_due_rows_idle() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let earlier = "2000-01-01T00:00:00Z".parse::<DateTime<Utc>>()?;
        let middle = earlier + Duration::minutes(1);
        let later = earlier + Duration::minutes(2);
        let future = truncate_to_micros(Utc::now() + Duration::hours(2));
        let (later_id, later_key) = insert_task(&pool, empty_schedule(), Some(later)).await?;
        let (middle_id, middle_key) = insert_task(&pool, empty_schedule(), Some(middle)).await?;
        let (earlier_id, earlier_key) = insert_task(&pool, empty_schedule(), Some(earlier)).await?;
        let (future_id, future_key) = insert_task(&pool, empty_schedule(), Some(future)).await?;

        // Force both scheduler claims to use the same future DB baseline.
        set_last_execution_result_for_test(&pool, middle_id, json!({"StartTimeUtc": future}))
            .await?;

        // A busy process lock must not consume the only slot or wait on the manual claim.
        let busy = CLAIM_LOCKS.lock_owned(earlier_id.to_owned()).await;
        let probe = crate::begin_tx(&pool).await?;
        let keys = claim_due_tasks_tx(&probe, 1).await?;
        assert_eq!(keys, [middle_key]);
        let rolled_back = task_in_tx(&probe, middle_id)
            .await?
            .started_at
            .ok_or("missing scheduler start")?;
        assert_eq!(rolled_back, future + Duration::microseconds(1));
        probe.rollback().await?;
        drop(busy);

        let tx1 = crate::begin_tx(&pool).await?;
        assert!(claim_due_tasks_tx(&tx1, 0).await?.is_empty());
        assert_eq!(
            claim_due_tasks_tx(&tx1, 2).await?,
            [earlier_key, middle_key]
        );
        assert_eq!(
            task_in_tx(&tx1, middle_id).await?.started_at,
            Some(rolled_back + Duration::microseconds(1))
        );
        for id in [earlier_id, middle_id] {
            let claimed = task_in_tx(&tx1, id).await?;
            assert_eq!(claimed.state, "Running");
            assert!(claimed.started_at.is_some());
            assert_eq!(claimed.current_progress, Some(0.0));
            assert_eq!(claimed.next_run_at, None);
        }

        let tx2 = crate::begin_tx(&pool).await?;
        let keys = claim_due_tasks_tx(&tx2, 1).await?;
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
    #[ignore = "requires disposable PostgreSQL"]
    async fn task_finish_for_run_rejects_stale_run_identity_after_restart() -> TestResult {
        let _guard = TASK_TESTS.write().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let (id, key) = insert_task(&pool, empty_schedule(), None).await?;
        let StartTaskRunResult::Started(run1) = start_returning_run(&pool, id).await? else {
            return Err("first run did not start".into());
        };
        assert_eq!(run1.key, key);
        assert_eq!(task_row(&pool, id).await?.started_at, Some(run1.started_at));
        finish_run(
            &pool,
            &run1,
            TaskFinish::WorkerExit(None),
            RowLockMode::Wait,
            test_next_run,
        )
        .await?
        .ok_or("missing run 1")?;
        let StartTaskRunResult::Started(run2) = start_returning_run(&pool, id).await? else {
            return Err("second run did not start".into());
        };
        assert_eq!(run2.key, key);
        assert!(run2.started_at > run1.started_at);
        for action in [
            TaskFinish::WorkerExit(None),
            TaskFinish::CancelPreservingUserStop(Some("stale")),
            TaskFinish::CancelOverridingUserStop(Some("stale")),
        ] {
            assert!(
                finish_run(&pool, &run1, action, RowLockMode::Wait, test_next_run)
                    .await?
                    .is_none()
            );
        }
        let row = task_row(&pool, id).await?;
        assert_eq!(row.state, "Running");
        assert_eq!(row.started_at, Some(run2.started_at));
        let completion = finish_run(
            &pool,
            &run2,
            TaskFinish::CancelOverridingUserStop(Some("current")),
            RowLockMode::Wait,
            test_next_run,
        )
        .await?
        .ok_or("missing run 2 cancellation")?;
        assert_eq!(completion.status, TaskCompletionStatus::Cancelled);
        assert_eq!(completion.error_message.as_deref(), Some("current"));
        assert_idle(&task_row(&pool, id).await?);

        // Simulate a clock step backwards between the previous run and this one.
        let future = truncate_to_micros(Utc::now() + Duration::hours(1));
        set_last_execution_result_for_test(&pool, id, json!({"StartTimeUtc": future})).await?;
        let StartTaskRunResult::Started(run3) = start_returning_run(&pool, id).await? else {
            return Err("third run did not start".into());
        };
        assert_eq!(run3.started_at, future + Duration::microseconds(1));
        finish_task(&pool, key, TaskFinish::WorkerExit(None), test_next_run)
            .await?
            .ok_or("missing run 3")?;

        // The last row inserted is due first. Equal deadlines use the task ID.
        let due = "2000-01-01T00:00:00Z".parse::<DateTime<Utc>>()?;
        assert!(set_schedule(&pool, id, empty_schedule(), Some(due)).await?);
        let other = insert_task(&pool, empty_schedule(), Some(due)).await?;
        let first = insert_task(&pool, empty_schedule(), Some(due - Duration::minutes(1))).await?;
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
                assert_eq!(run.started_at, run3.started_at + Duration::microseconds(1));
            } else {
                assert!(run.started_at < future - Duration::minutes(30));
            }
        }
        delete_tasks(&pool, &[id, other.0, first.0]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn finish_nowait_returns_lock_not_available_without_blocking() -> TestResult {
        async fn assert_lock_unavailable(
            attempt: impl Future<Output = DbResult<Option<TaskCompletion>>>,
        ) -> TestResult {
            let result = attempt.await;
            let Err(error) = result else {
                return Err("expected NOWAIT to report a locked task".into());
            };
            assert_eq!(error.sqlstate_code().as_deref(), Some("55P03"));
            Ok(())
        }

        let _guard = TASK_TESTS.read().await;
        // The blocker leaves one connection for all attempts and the state check.
        let pool = crate::pool::migrated_test_pool(2).await?;
        let (id, key) = insert_task(&pool, empty_schedule(), None).await?;
        let StartTaskRunResult::Started(run) = start_returning_run(&pool, id).await? else {
            return Err("task did not start".into());
        };
        let blocker = crate::begin_tx(&pool).await?;
        assert!(lock_task_by_key_tx(&blocker, key).await?);
        let attempt = |action| finish_run(&pool, &run, action, RowLockMode::Nowait, test_next_run);
        for action in [
            TaskFinish::WorkerExit(None),
            TaskFinish::CancelPreservingUserStop(None),
            TaskFinish::CancelOverridingUserStop(None),
        ] {
            assert_lock_unavailable(attempt(action)).await?;
        }
        let row = task_row(&pool, id).await?;
        assert_eq!(row.state, "Running");
        assert_eq!(row.started_at, Some(run.started_at));

        blocker.rollback().await?;
        let completion = attempt(TaskFinish::CancelPreservingUserStop(None))
            .await?
            .ok_or("missing cancellation after releasing the lock")?;
        assert_eq!(completion.status, TaskCompletionStatus::Cancelled);
        assert_idle(&task_row(&pool, id).await?);
        delete_tasks(&pool, &[id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn task_finish_uses_latest_locked_trigger_and_clears_runtime_fields() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let future = truncate_to_micros(Utc::now() + Duration::hours(1));
        let (id, key) = insert_task(&pool, test_schedule_hours(1), Some(future)).await?;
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
        let progress_xmin = async || {
            ScheduledTasks::find_by_id(id)
                .select_only()
                .column_as(Expr::cust("xmin::text"), "revision")
                .into_tuple::<String>()
                .one(&orm_db(&pool))
                .await
        };
        let first_write = progress_xmin().await?.ok_or("missing progress row")?;
        set_progress_by_key(&pool, key, 64.0).await?;
        set_progress_by_key(&pool, key, 65.0).await?;
        assert_eq!(progress_xmin().await?, Some(first_write));
        let running = task_row(&pool, id).await?;
        assert_eq!(running.current_progress, Some(65.0));
        assert!(running.started_at.is_some());

        let tx_lock = crate::begin_tx(&pool).await?;
        let blocker_pid = tx_lock.backend_pid().await?;
        let updated_triggers = test_schedule_hours(4);
        ScheduledTasks::update_many()
            .col_expr(Column::Triggers, Expr::val(updated_triggers.clone()))
            .filter(Column::Id.eq(id))
            .exec(tx_lock.conn())
            .await?;
        let pool_clone = pool.clone();
        let handle = tokio::spawn(async move {
            finish_task(
                &pool_clone,
                key,
                TaskFinish::WorkerExit(None),
                test_next_run,
            )
            .await
        });
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while !has_blocked_lock_waiter(&pool, blocker_pid).await? {
            assert!(
                tokio::time::Instant::now() < deadline,
                "missing lock waiter"
            );
            tokio::task::yield_now().await;
        }
        assert!(
            !handle.is_finished(),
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
        let result = assert_finished(&row, "Completed", test_next_run)?;
        assert!(result.get("ErrorMessage").is_none());
        delete_tasks(&pool, &[id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn request_cancel_rejects_active_rows_without_run_identity() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        for state in ["Running", "Cancelling"] {
            let (id, _) = insert_task(&pool, empty_schedule(), None).await?;
            let rejected = ScheduledTasks::update_many()
                .col_expr(Column::State, Expr::val(state))
                .filter(Column::Id.eq(id))
                .exec(&orm_db(&pool))
                .await
                .map_err(orm_err);
            let Err(error) = rejected else {
                return Err("stored active row without run identity".into());
            };
            assert_eq!(error.sqlstate_code().as_deref(), Some("23514"));
            assert_eq!(
                request_cancel_returning_run(&pool, id).await?,
                CancelTaskRunResult::NotRunning
            );
            let row = task_row(&pool, id).await?;
            delete_tasks(&pool, &[id]).await?;
            assert_eq!(row.state, "Idle");
            assert_eq!(row.started_at, None);
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn request_cancel_returning_run_identifies_first_and_repeated_stops() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let (id, key) = insert_task(&pool, empty_schedule(), None).await?;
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
    #[ignore = "requires disposable PostgreSQL"]
    async fn forced_shutdown_settlement_preserves_error_over_late_cancelling_state() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let (id, key) = insert_task(&pool, test_schedule_hours(1), None).await?;
        for error in [Some("SERVER_SHUTDOWN: stopping"), None] {
            assert_started(&pool, id, key).await?;
            let CancelTaskRunResult::CancelRequested(run) =
                request_cancel_returning_run(&pool, id).await?
            else {
                return Err("task cancellation was not recorded".into());
            };
            assert_eq!(task_row(&pool, id).await?.state, "Cancelling");
            let completion = finish_run(
                &pool,
                &run,
                TaskFinish::CancelOverridingUserStop(error),
                RowLockMode::Wait,
                test_next_run,
            )
            .await?
            .ok_or("missing cancellation")?;
            assert_eq!(completion.status, TaskCompletionStatus::Cancelled);
            assert_eq!(completion.error_message.as_deref(), error);
            let row = task_row(&pool, id).await?;
            let result = assert_finished(&row, "Cancelled", test_next_run)?;
            assert_eq!(result["StartTimeUtc"], json!(run.started_at));
            match error {
                Some(message) => assert_eq!(result["ErrorMessage"], message),
                None => assert!(result.get("ErrorMessage").is_none()),
            }
        }
        delete_tasks(&pool, &[id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn worker_unavailable_settlement_preserves_a_committed_user_stop() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let (id, key) = insert_task(&pool, test_schedule_hours(1), None).await?;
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
            let completion = finish_run(
                &pool,
                &run,
                TaskFinish::CancelPreservingUserStop(Some(unavailable)),
                RowLockMode::Wait,
                test_next_run,
            )
            .await?
            .ok_or("missing cancellation")?;
            assert_eq!(completion.status, TaskCompletionStatus::Cancelled);
            assert_eq!(completion.error_message.as_deref(), expected);
            let row = task_row(&pool, id).await?;
            let result = assert_finished(&row, "Cancelled", test_next_run)?;
            assert_eq!(result["StartTimeUtc"], json!(run.started_at));
            match expected {
                Some(message) => assert_eq!(result["ErrorMessage"], message),
                None => assert!(result.get("ErrorMessage").is_none()),
            }
        }
        delete_tasks(&pool, &[id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn task_finish_observes_cancelling_before_worker_error() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let triggers = test_schedule_hours(2);
        let (id, key) = insert_task(&pool, triggers.clone(), None).await?;
        assert_started(&pool, id, key).await?;
        assert!(matches!(
            request_cancel(&pool, id).await?,
            CancelTaskResult::CancelRequested(k) if k == key
        ));
        let completion = finish_task(
            &pool,
            key,
            TaskFinish::WorkerExit(Some("worker failed unexpectedly")),
            test_next_run,
        )
        .await?
        .ok_or("missing user cancellation")?;
        assert_eq!(completion.status, TaskCompletionStatus::Cancelled);
        assert_eq!(completion.error_message, None);
        let row = task_row(&pool, id).await?;
        assert_eq!(row.triggers, triggers);
        let result = assert_finished(&row, "Cancelled", test_next_run)?;
        assert!(result.get("ErrorMessage").is_none());

        assert_started(&pool, id, key).await?;
        let shutdown = "SERVER_SHUTDOWN: stopping";
        let completion = finish_task(
            &pool,
            key,
            TaskFinish::CancelOverridingUserStop(Some(shutdown)),
            test_next_run,
        )
        .await?
        .ok_or("missing shutdown cancellation")?;
        assert_eq!(completion.status, TaskCompletionStatus::Cancelled);
        assert_eq!(completion.error_message.as_deref(), Some(shutdown));
        let row = task_row(&pool, id).await?;
        let result = assert_finished(&row, "Cancelled", test_next_run)?;
        assert_eq!(result["ErrorMessage"], shutdown);
        delete_tasks(&pool, &[id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn task_replace_matching_schedule_preserves_custom_and_running_next() -> TestResult {
        let _guard = TASK_TESTS.read().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let (id, _) = insert_task(&pool, empty_schedule(), None).await?;
        let custom = test_schedule_hours(3);
        let hourly = test_schedule_hours(1);
        let daily = test_schedule_hours(24);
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
            .col_expr(Column::StartedAt, Expr::val(now))
            .filter(Column::Id.eq(id))
            .exec(tx.conn())
            .await?;
        let hourly_next = Some(now + Duration::hours(1));
        assert!(replace_matching_schedule_tx(&tx, id, &daily, &hourly, hourly_next, true).await?);
        check_schedule(&hourly, daily_next).await?;
        let disabled = empty_schedule();
        assert!(replace_matching_schedule_tx(&tx, id, &hourly, &disabled, None, false).await?);
        check_schedule(&disabled, None).await?;
        tx.commit().await?;
        delete_tasks(&pool, &[id]).await
    }

    #[tokio::test]
    #[ignore = "requires disposable PostgreSQL"]
    async fn task_startup_recovery_and_initial_run_callbacks() -> TestResult {
        fn custom_next(
            triggers: &Value,
            end: DateTime<Utc>,
        ) -> Result<Option<DateTime<Utc>>, String> {
            test_next_run(triggers, end + Duration::minutes(17))
        }

        fn custom_initial(
            task: &ScheduledTaskRow,
            _now: DateTime<Utc>,
        ) -> Result<Option<DateTime<Utc>>, String> {
            task.triggers[0]["TestInitialRunUtc"]
                .as_str()
                .map(str::parse)
                .transpose()
                .map_err(|_| "invalid initial run".to_string())
        }

        let _guard = TASK_TESTS.write().await;
        let pool = crate::pool::migrated_test_pool(4).await?;
        let initial = truncate_to_micros(Utc::now() + Duration::hours(7));
        let mut triggers = test_schedule_hours(1);
        triggers[0]["TestInitialRunUtc"] = json!(initial);
        let (running, running_key) = insert_task(&pool, triggers.clone(), None).await?;
        let (cancelling, cancelling_key) =
            insert_task(&pool, test_schedule_hours(24), None).await?;
        assert_started(&pool, running, running_key).await?;
        assert_started(&pool, cancelling, cancelling_key).await?;
        assert!(matches!(
            request_cancel(&pool, cancelling).await?,
            CancelTaskResult::CancelRequested(k) if k == cancelling_key
        ));
        assert!(is_cancelling(&pool, cancelling_key).await?);
        assert!(!is_cancelling(&pool, running_key).await?);
        assert!(!is_cancelling(&pool, unique("missing")).await?);

        recover_interrupted_tasks_with(&pool, custom_next).await?;
        assert!(!is_cancelling(&pool, cancelling_key).await?);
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
    fn run_identity_guards_progress_and_cancellation_checks() {
        use sea_orm::QueryTrait as _;

        let started_at = truncate_to_micros(Utc::now());
        let run = ClaimedTaskRun {
            key: "RefreshLibrary".into(),
            started_at,
        };
        assert!(!run_is_cancelling_or_superseded(
            Some(("Running".into(), Some(started_at.fixed_offset()))),
            &run,
        ));
        assert!(run_is_cancelling_or_superseded(None, &run));
        assert!(run_is_cancelling_or_superseded(
            Some(("Cancelling".into(), Some(started_at.fixed_offset()))),
            &run,
        ));
        assert!(run_is_cancelling_or_superseded(
            Some(("Idle".into(), None)),
            &run,
        ));
        assert!(run_is_cancelling_or_superseded(
            Some(("Running".into(), None)),
            &run,
        ));
        assert!(run_is_cancelling_or_superseded(
            Some((
                "Running".into(),
                Some((started_at + Duration::microseconds(1)).fixed_offset()),
            )),
            &run,
        ));

        let sql = progress_for_run_update(&run, 42.5)
            .build(DbBackend::Postgres)
            .sql;
        assert!(sql.contains(r#""scheduled_tasks"."key""#), "{sql}");
        assert!(sql.contains(r#""scheduled_tasks"."started_at""#), "{sql}");
        assert!(
            sql.contains(r#""scheduled_tasks"."current_progress""#),
            "{sql}"
        );
    }
}
