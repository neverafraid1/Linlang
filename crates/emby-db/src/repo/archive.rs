//! Persistence and atomic ownership changes for archive jobs.
//! JSON documents cross this boundary intact. The domain layer validates their
//! versioned contents before use. Only an explicit clear removes job history.

use chrono::{DateTime, TimeDelta, Utc};
use sea_orm::{
    ActiveValue::{NotSet, Set},
    ColumnTrait, DatabaseTransaction, DeleteMany, EntityTrait, ExprTrait, PaginatorTrait,
    QueryFilter, QueryOrder, QuerySelect, UpdateMany,
    sea_query::{Expr, LockBehavior, LockType, Order, Query},
};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    DbError, DbResult, PgPool, begin_tx,
    entities::{
        archive_jobs::{self as jobs, Column as Job, Entity as Jobs},
        archive_naming_rules as rules, archive_quality_profiles as profiles,
        archive_tasks::{self as tasks, Column as Task, Entity as Tasks},
    },
    orm::{fetch_optional_value, orm_db},
    repo::{PagedResult, locks::lock_id_exists, pagination::saturating_count},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveConfigRow {
    pub id: Uuid,
    pub name: String,
    pub config: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

// Both named JSON documents have the same storage contract and distinct FKs.
macro_rules! config_crud {
    ($table:ident, $create:ident, $get:ident, $list:ident, $update:ident, $delete:ident) => {
        impl From<$table::Model> for ArchiveConfigRow {
            fn from(row: $table::Model) -> Self {
                Self {
                    id: row.id,
                    name: row.name,
                    config: row.config,
                    created_at: row.created_at.into(),
                    updated_at: row.updated_at.into(),
                }
            }
        }

        pub async fn $create(
            pool: &PgPool,
            name: &str,
            config: Value,
        ) -> DbResult<ArchiveConfigRow> {
            let row = $table::Entity::insert($table::ActiveModel {
                name: Set(name.to_owned()),
                config: Set(config),
                ..Default::default()
            })
            .exec_with_returning(&orm_db(pool))
            .await?;
            Ok(row.into())
        }

        pub async fn $get(pool: &PgPool, id: Uuid) -> DbResult<Option<ArchiveConfigRow>> {
            Ok($table::Entity::find_by_id(id)
                .one(&orm_db(pool))
                .await?
                .map(Into::into))
        }

        pub async fn $list(pool: &PgPool) -> DbResult<Vec<ArchiveConfigRow>> {
            let rows = $table::Entity::find()
                .order_by_asc($table::Column::Name)
                .all(&orm_db(pool))
                .await?;
            Ok(rows.into_iter().map(Into::into).collect())
        }

        pub async fn $update(
            pool: &PgPool,
            id: Uuid,
            name: &str,
            config: Value,
        ) -> DbResult<Option<ArchiveConfigRow>> {
            let rows = $table::Entity::update_many()
                .col_expr($table::Column::Name, Expr::val(name))
                .col_expr($table::Column::Config, Expr::val(config))
                .col_expr($table::Column::UpdatedAt, Expr::current_timestamp())
                .filter($table::Column::Id.eq(id))
                .exec_with_returning(&orm_db(pool))
                .await?;
            Ok(rows.into_iter().next().map(Into::into))
        }

        pub async fn $delete(pool: &PgPool, id: Uuid) -> DbResult<bool> {
            Ok($table::Entity::delete_by_id(id)
                .exec(&orm_db(pool))
                .await?
                .rows_affected
                == 1)
        }
    };
}

config_crud!(
    profiles,
    create_quality_profile,
    get_quality_profile,
    list_quality_profiles,
    update_quality_profile,
    delete_quality_profile
);
config_crud!(
    rules,
    create_naming_rule,
    get_naming_rule,
    list_naming_rules,
    update_naming_rule,
    delete_naming_rule
);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveTaskConfig {
    pub name: String,
    pub enabled: bool,
    pub source_path: String,
    pub default_library_id: i64,
    pub default_dest_root: String,
    pub category_library_map: Value,
    pub naming_rule_id: Uuid,
    pub movie_profile_id: Option<Uuid>,
    pub tv_profile_id: Option<Uuid>,
    pub fallback_poll_enabled: bool,
    pub fallback_poll_interval_secs: i32,
    pub stability_window_secs: i32,
    pub filter_config: Value,
    pub wash_config: Value,
    pub disposal_config: Value,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveTaskRow {
    pub id: Uuid,
    pub config: ArchiveTaskConfig,
    pub has_webhook_secret: bool,
    pub last_run_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<tasks::Model> for ArchiveTaskRow {
    fn from(row: tasks::Model) -> Self {
        Self {
            id: row.id,
            config: ArchiveTaskConfig {
                name: row.name,
                enabled: row.enabled,
                source_path: row.source_path,
                default_library_id: row.default_library_id,
                default_dest_root: row.default_dest_root,
                category_library_map: row.category_library_map,
                naming_rule_id: row.naming_rule_id,
                movie_profile_id: row.movie_profile_id,
                tv_profile_id: row.tv_profile_id,
                fallback_poll_enabled: row.fallback_poll_enabled,
                fallback_poll_interval_secs: row.fallback_poll_interval_secs,
                stability_window_secs: row.stability_window_secs,
                filter_config: row.filter_config,
                wash_config: row.wash_config,
                disposal_config: row.disposal_config,
            },
            has_webhook_secret: row.webhook_secret_hash.is_some(),
            last_run_at: row.last_run_at.map(Into::into),
            created_at: row.created_at.into(),
            updated_at: row.updated_at.into(),
        }
    }
}

impl From<ArchiveTaskConfig> for tasks::ActiveModel {
    fn from(config: ArchiveTaskConfig) -> Self {
        Self {
            name: Set(config.name),
            enabled: Set(config.enabled),
            source_path: Set(config.source_path),
            default_library_id: Set(config.default_library_id),
            default_dest_root: Set(config.default_dest_root),
            category_library_map: Set(config.category_library_map),
            naming_rule_id: Set(config.naming_rule_id),
            movie_profile_id: Set(config.movie_profile_id),
            tv_profile_id: Set(config.tv_profile_id),
            fallback_poll_enabled: Set(config.fallback_poll_enabled),
            fallback_poll_interval_secs: Set(config.fallback_poll_interval_secs),
            stability_window_secs: Set(config.stability_window_secs),
            filter_config: Set(config.filter_config),
            wash_config: Set(config.wash_config),
            disposal_config: Set(config.disposal_config),
            ..Default::default()
        }
    }
}

pub async fn create_task(
    pool: &PgPool,
    config: ArchiveTaskConfig,
    webhook_secret_hash: Option<String>,
) -> DbResult<ArchiveTaskRow> {
    let mut model = tasks::ActiveModel::from(config);
    model.webhook_secret_hash = Set(webhook_secret_hash);
    Ok(Tasks::insert(model)
        .exec_with_returning(&orm_db(pool))
        .await?
        .into())
}

pub async fn get_task(pool: &PgPool, id: Uuid) -> DbResult<Option<ArchiveTaskRow>> {
    Ok(Tasks::find_by_id(id)
        .one(&orm_db(pool))
        .await?
        .map(Into::into))
}

/// Read the credential and its exact scope in one statement. A concurrent edit
/// must never authorize an old staging directory with a new secret.
#[derive(Clone)]
pub struct ArchiveWebhookTask {
    pub task: ArchiveTaskRow,
    pub secret_hash: Option<String>,
}

pub async fn get_webhook_task(pool: &PgPool, id: Uuid) -> DbResult<Option<ArchiveWebhookTask>> {
    let row = Tasks::find_by_id(id).one(&orm_db(pool)).await?;
    Ok(row.map(|row| ArchiveWebhookTask {
        secret_hash: row.webhook_secret_hash.clone(),
        task: row.into(),
    }))
}

pub async fn list_tasks(pool: &PgPool) -> DbResult<Vec<ArchiveTaskRow>> {
    let rows = Tasks::find()
        .order_by_asc(Task::Name)
        .all(&orm_db(pool))
        .await?;
    Ok(rows.into_iter().map(Into::into).collect())
}

/// A missing write-only field in a task edit must preserve the stored hash.
pub enum WebhookSecretUpdate {
    Keep,
    Replace(String),
    Clear,
}

pub async fn update_task(
    pool: &PgPool,
    id: Uuid,
    config: ArchiveTaskConfig,
    secret: WebhookSecretUpdate,
) -> DbResult<Option<ArchiveTaskRow>> {
    let mut model = tasks::ActiveModel::from(config);
    model.webhook_secret_hash = match secret {
        WebhookSecretUpdate::Keep => NotSet,
        WebhookSecretUpdate::Replace(hash) => Set(Some(hash)),
        WebhookSecretUpdate::Clear => Set(None),
    };
    let rows = Tasks::update_many()
        .set(model)
        .col_expr(Task::UpdatedAt, Expr::current_timestamp())
        .filter(Task::Id.eq(id))
        .exec_with_returning(&orm_db(pool))
        .await?;
    Ok(rows.into_iter().next().map(Into::into))
}

pub async fn mark_task_run(pool: &PgPool, id: Uuid) -> DbResult<bool> {
    Ok(Tasks::update_many()
        .col_expr(Task::LastRunAt, Expr::current_timestamp())
        .filter(Task::Id.eq(id))
        .exec(&orm_db(pool))
        .await?
        .rows_affected
        == 1)
}

// Review records still block task deletion and remain visible to recovery.
const UNFINISHED: &str = "task_id IS NOT NULL AND status NOT IN ('completed', 'skipped')";
// Use literal predicates matching the partial indexes even for generic PG plans.
const ACTIVE_SOURCE: &str =
    "task_id IS NOT NULL AND status NOT IN ('completed', 'skipped', 'failed_needs_review')";
const TERMINAL_FP: &str = "task_id IS NOT NULL AND status IN ('skipped', 'failed_needs_review')";
const ENABLED_TASK: &str =
    "EXISTS (SELECT 1 FROM archive_tasks t WHERE t.id = archive_jobs.task_id AND t.enabled = TRUE)";

/// FOR UPDATE conflicts with the FK key-share lock of every new job. Take a
/// fresh READ COMMITTED snapshot for the guard after acquiring that lock.
pub async fn delete_task(pool: &PgPool, id: Uuid) -> DbResult<bool> {
    let tx = begin_tx(pool).await?;
    if !lock_id_exists(tx.conn(), Tasks, Task::Id, id, LockType::Update).await? {
        tx.rollback().await?;
        return Ok(false);
    }
    if Jobs::find()
        .select_only()
        .column(Job::Id)
        .filter(Job::TaskId.eq(id))
        .filter(Expr::cust(UNFINISHED))
        .into_tuple::<Uuid>()
        .one(tx.conn())
        .await?
        .is_some()
    {
        tx.rollback().await?;
        return Err(DbError::Conflict(format!(
            "archive task {id} has unfinished jobs"
        )));
    }
    let deleted = Tasks::delete_by_id(id).exec(tx.conn()).await?;
    tx.commit().await?;
    Ok(deleted.rows_affected == 1)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveJobRow {
    pub id: Uuid,
    pub task_id: Option<Uuid>,
    pub task_name_snapshot: String,
    pub execution_id: Option<Uuid>,
    pub source_path: String,
    pub source_size: i64,
    pub source_mtime: Option<DateTime<Utc>>,
    pub source_remote_id: Option<String>,
    pub source_fingerprint: String,
    pub first_seen_at: DateTime<Utc>,
    pub observe_after_at: Option<DateTime<Utc>>,
    pub status: String,
    pub decision: Option<String>,
    pub media_type: Option<String>,
    pub provider_ids: Option<Value>,
    pub season_number: Option<i32>,
    pub episode_start: Option<i32>,
    pub episode_end: Option<i32>,
    pub edition_bucket: Option<String>,
    pub target_library_id: Option<i64>,
    pub target_entity_id: Option<i64>,
    pub target_version_id: Option<i64>,
    pub committed_content_revision: Option<i64>,
    pub target_path: Option<String>,
    pub recycle_paths: Vec<String>,
    pub operation_plan: Option<Value>,
    pub probed_facts: Option<Value>,
    pub score_report: Option<Value>,
    pub candidate_matches: Option<Value>,
    pub error_message: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

impl From<jobs::Model> for ArchiveJobRow {
    fn from(row: jobs::Model) -> Self {
        Self {
            id: row.id,
            task_id: row.task_id,
            task_name_snapshot: row.task_name_snapshot,
            execution_id: row.execution_id,
            source_path: row.source_path,
            source_size: row.source_size,
            source_mtime: row.source_mtime.map(Into::into),
            source_remote_id: row.source_remote_id,
            source_fingerprint: row.source_fingerprint,
            first_seen_at: row.first_seen_at.into(),
            observe_after_at: row.observe_after_at.map(Into::into),
            status: row.status,
            decision: row.decision,
            media_type: row.media_type,
            provider_ids: row.provider_ids,
            season_number: row.season_number,
            episode_start: row.episode_start,
            episode_end: row.episode_end,
            edition_bucket: row.edition_bucket,
            target_library_id: row.target_library_id,
            target_entity_id: row.target_entity_id,
            target_version_id: row.target_version_id,
            committed_content_revision: row.committed_content_revision,
            target_path: row.target_path,
            recycle_paths: row.recycle_paths,
            operation_plan: row.operation_plan,
            probed_facts: row.probed_facts,
            score_report: row.score_report,
            candidate_matches: row.candidate_matches,
            error_message: row.error_message,
            created_at: row.created_at.into(),
            updated_at: row.updated_at.into(),
            completed_at: row.completed_at.map(Into::into),
        }
    }
}

pub async fn get_job(pool: &PgPool, id: Uuid) -> DbResult<Option<ArchiveJobRow>> {
    Ok(Jobs::find_by_id(id)
        .one(&orm_db(pool))
        .await?
        .map(Into::into))
}

/// Wait for an in-flight catalog COMMIT before deciding whether rollback is safe.
/// The row lock ends with this statement, before any filesystem or network work.
pub async fn get_job_for_settlement(pool: &PgPool, id: Uuid) -> DbResult<Option<ArchiveJobRow>> {
    Ok(Jobs::find_by_id(id)
        .lock_exclusive()
        .one(&orm_db(pool))
        .await?
        .map(Into::into))
}

#[derive(Clone, Debug)]
pub struct ObservedSource {
    pub source_path: String,
    pub source_size: i64,
    pub source_mtime: Option<DateTime<Utc>>,
    pub source_remote_id: Option<String>,
    pub source_fingerprint: String,
}

#[derive(Debug, PartialEq, Eq)]
enum ObservationAction {
    Insert,
    Reset,
    Unchanged,
    DiscardObsolete,
    Ignore,
}

fn observation_action(
    active: Option<(&str, &str)>,
    terminal_match: bool,
    fingerprint: &str,
) -> ObservationAction {
    use ObservationAction::*;
    match (active, terminal_match) {
        (Some(("observing", old)), true) if old != fingerprint => DiscardObsolete,
        (None, false) => Insert,
        (Some(("observing", old)), false) if old == fingerprint => Unchanged,
        (Some(("observing", _)), false) => Reset,
        _ => Ignore,
    }
}

/// Only a new fingerprint starts a fresh stability window. A repeated event
/// for an observing source returns the original deadline. None means that a
/// matching terminal record or another execution already owns this source.
pub async fn upsert_observed_job(
    pool: &PgPool,
    task_id: Uuid,
    source: ObservedSource,
) -> DbResult<Option<ArchiveJobRow>> {
    let tx = begin_tx(pool).await?;
    // Serialize discoveries within this task even when neither partial index
    // has a row to lock yet. No file or network observation runs inside the tx.
    // Use the same database clock for the deadline and the dispatch query.
    let (task_name, window, observed_at) = Tasks::find_by_id(task_id)
        .select_only()
        .columns([Task::Name, Task::StabilityWindowSecs])
        .expr(Expr::cust("clock_timestamp()"))
        .lock(LockType::NoKeyUpdate)
        .into_tuple::<(String, i32, DateTime<Utc>)>()
        .one(tx.conn())
        .await?
        .ok_or_else(|| DbError::NotFound(format!("archive task {task_id}")))?;
    let by_path = Jobs::find()
        .filter(Job::TaskId.eq(task_id))
        .filter(Job::SourcePath.eq(&source.source_path));
    let active = by_path
        .clone()
        .filter(Expr::cust(ACTIVE_SOURCE))
        .lock_exclusive()
        .one(tx.conn())
        .await?;
    let terminal_match = by_path
        .select_only()
        .column(Job::Id)
        .filter(Expr::cust(TERMINAL_FP))
        .filter(Job::SourceFingerprint.eq(&source.source_fingerprint))
        .into_tuple::<Uuid>()
        .one(tx.conn())
        .await?
        .is_some();
    let action = observation_action(
        active
            .as_ref()
            .map(|row| (row.status.as_str(), row.source_fingerprint.as_str())),
        terminal_match,
        &source.source_fingerprint,
    );
    let row = match action {
        ObservationAction::Ignore => None,
        ObservationAction::DiscardObsolete => {
            // A suppressed fingerprint interrupts the stability window just
            // like any other change. Only an unclaimed observation can go.
            Jobs::delete_many()
                .filter(Job::TaskId.eq(task_id))
                .filter(Job::SourcePath.eq(&source.source_path))
                .filter(Job::Status.eq("observing"))
                .filter(Job::ExecutionId.is_null())
                .filter(Job::SourceFingerprint.ne(&source.source_fingerprint))
                .exec(tx.conn())
                .await?;
            None
        }
        ObservationAction::Unchanged => active,
        ObservationAction::Reset | ObservationAction::Insert => {
            let now = observed_at.fixed_offset();
            let mut values = jobs::ActiveModel {
                source_size: Set(source.source_size),
                source_mtime: Set(source.source_mtime.map(Into::into)),
                source_remote_id: Set(source.source_remote_id),
                source_fingerprint: Set(source.source_fingerprint),
                observe_after_at: Set(Some(now + TimeDelta::seconds(i64::from(window)))),
                updated_at: Set(now),
                ..Default::default()
            };
            if let Some(current) = active {
                values.probed_facts = Set(None);
                values.operation_plan = Set(None);
                values.error_message = Set(None);
                Jobs::update_many()
                    .set(values)
                    .filter(Job::Id.eq(current.id))
                    .filter(Job::Status.eq("observing"))
                    .exec_with_returning(tx.conn())
                    .await?
                    .into_iter()
                    .next()
            } else {
                values.task_id = Set(Some(task_id));
                values.task_name_snapshot = Set(task_name);
                values.source_path = Set(source.source_path);
                values.first_seen_at = Set(now);
                values.status = Set("observing".into());
                Some(Jobs::insert(values).exec_with_returning(tx.conn()).await?)
            }
        }
    };
    tx.commit().await?;
    Ok(row.map(Into::into))
}

fn due_observations_query(limit: u64) -> sea_orm::Select<Jobs> {
    Jobs::find()
        .filter(Expr::cust("status = 'observing'"))
        .filter(Expr::col(Job::ObserveAfterAt).lte(Expr::current_timestamp()))
        .filter(Expr::cust(ENABLED_TASK))
        .order_by_asc(Job::ObserveAfterAt)
        .order_by_asc(Job::CreatedAt)
        .order_by_asc(Job::Id)
        .limit(limit)
}

pub async fn list_due_observations(pool: &PgPool, limit: u64) -> DbResult<Vec<ArchiveJobRow>> {
    let rows = due_observations_query(limit).all(&orm_db(pool)).await?;
    Ok(rows.into_iter().map(Into::into).collect())
}

fn delay_secs_to_duration(secs: Option<f64>) -> Option<std::time::Duration> {
    let secs = secs?;
    if !secs.is_finite() || secs <= 0.0 {
        return Some(std::time::Duration::ZERO);
    }
    Some(std::time::Duration::try_from_secs_f64(secs).unwrap_or(std::time::Duration::MAX))
}

fn next_due_observation_delay_query() -> sea_orm::sea_query::SelectStatement {
    Query::select()
        .expr(Expr::cust(
            "CASE WHEN MIN(archive_jobs.observe_after_at) IS NULL THEN NULL \
             ELSE EXTRACT(EPOCH FROM GREATEST(MIN(archive_jobs.observe_after_at) - clock_timestamp(), INTERVAL '0 seconds'))::double precision \
             END",
        ))
        .from(Jobs)
        .and_where(Expr::cust("status = 'observing'"))
        .and_where(Expr::col(Job::ObserveAfterAt).is_not_null())
        .and_where(Expr::cust(ENABLED_TASK))
        .take()
}

/// Earliest remaining observation window across enabled archive tasks according
/// to PostgreSQL's own `clock_timestamp()`. Returns `Ok(None)` when no enabled
/// task has an observing job, `Ok(Some(Duration::ZERO))` when already due, or
/// the exact remaining duration otherwise.
pub async fn next_due_observation_delay(pool: &PgPool) -> DbResult<Option<std::time::Duration>> {
    let secs =
        fetch_optional_value::<Option<f64>>(&orm_db(pool), &next_due_observation_delay_query())
            .await?
            .flatten();
    Ok(delay_secs_to_duration(secs))
}

/// The caller must re-stat the source after its persisted deadline. Pass the
/// newly observed fingerprint together with the original deadline so even
/// an A -> B -> A change cannot promote a stale recheck.
#[derive(Clone, Debug)]
pub struct VerifiedObservation {
    pub id: Uuid,
    pub source_fingerprint: String,
    pub observe_after_at: DateTime<Utc>,
}

/// While observing, the journal only contains a bounded retry counter.
pub enum ObservationFailure {
    Missing,
    Retry { attempt: u8, delay_secs: u32 },
    Review,
}

fn observation_update(
    source: &VerifiedObservation,
    failure: ObservationFailure,
    reason: &str,
) -> UpdateMany<Jobs> {
    let update = Jobs::update_many()
        .col_expr(Job::ErrorMessage, Expr::val(reason))
        .col_expr(Job::UpdatedAt, Expr::current_timestamp())
        .filter(Job::Id.eq(source.id))
        .filter(Job::Status.eq("observing"))
        .filter(Job::ExecutionId.is_null())
        .filter(Job::SourceFingerprint.eq(&source.source_fingerprint))
        .filter(Job::ObserveAfterAt.eq(source.observe_after_at));
    match failure {
        ObservationFailure::Missing => update
            .col_expr(Job::Status, Expr::val("skipped"))
            .col_expr(Job::CompletedAt, Expr::current_timestamp()),
        ObservationFailure::Review => update
            .col_expr(Job::Status, Expr::val("failed_needs_review"))
            // Manual resolution needs a CAS owner even before the first claim.
            .col_expr(Job::ExecutionId, Expr::val(Uuid::new_v4()))
            .col_expr(Job::ObserveAfterAt, Expr::val(None::<DateTime<Utc>>)),
        ObservationFailure::Retry {
            attempt,
            delay_secs,
        } => update
            .col_expr(
                Job::OperationPlan,
                Expr::val(serde_json::json!({"observation_retries": attempt})),
            )
            .col_expr(
                Job::ObserveAfterAt,
                Expr::cust_with_values(
                    "CURRENT_TIMESTAMP + $1 * INTERVAL '1 second'",
                    [i64::from(delay_secs)],
                ),
            ),
    }
}

/// A concurrent fresh observation wins by changing the deadline or fingerprint.
pub async fn record_observation_failure(
    pool: &PgPool,
    source: &VerifiedObservation,
    failure: ObservationFailure,
    reason: &str,
) -> DbResult<()> {
    observation_update(source, failure, reason)
        .exec(&orm_db(pool))
        .await?;
    Ok(())
}

pub async fn promote_due_observations(
    pool: &PgPool,
    verified: &[VerifiedObservation],
) -> DbResult<u64> {
    if verified.is_empty() {
        return Ok(0);
    }
    let mut matched = sea_orm::Condition::any();
    for source in verified {
        matched = matched.add(
            Job::Id
                .eq(source.id)
                .and(Job::SourceFingerprint.eq(&source.source_fingerprint))
                .and(Job::ObserveAfterAt.eq(source.observe_after_at)),
        );
    }
    let result = Jobs::update_many()
        .col_expr(Job::Status, Expr::val("queued"))
        .col_expr(Job::OperationPlan, Expr::val(None::<Value>))
        .col_expr(Job::ErrorMessage, Expr::val(None::<String>))
        .col_expr(Job::ObserveAfterAt, Expr::val(None::<DateTime<Utc>>))
        .col_expr(Job::UpdatedAt, Expr::current_timestamp())
        .filter(Expr::cust("status = 'observing'"))
        .filter(Expr::col(Job::ObserveAfterAt).lte(Expr::current_timestamp()))
        .filter(matched)
        .exec(&orm_db(pool))
        .await?;
    Ok(result.rows_affected)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClaimArchiveJobOutcome {
    Claimed(Box<ArchiveJobRow>),
    Contended,
    Empty,
}

fn claim_update(execution_id: Uuid) -> UpdateMany<Jobs> {
    let next = Query::select()
        .column(Job::Id)
        .from(Jobs)
        .and_where(Expr::cust("status = 'queued'"))
        .and_where(Expr::cust(ENABLED_TASK))
        .order_by(Job::CreatedAt, Order::Asc)
        .order_by(Job::Id, Order::Asc)
        .limit(1)
        .lock_with_behavior(LockType::Update, LockBehavior::SkipLocked)
        .take();
    Jobs::update_many()
        .col_expr(Job::Status, Expr::val("evaluating"))
        .col_expr(Job::ExecutionId, Expr::val(execution_id))
        .col_expr(Job::UpdatedAt, Expr::current_timestamp())
        .filter(Expr::col(Job::Id).eq(Expr::SubQuery(None, Box::new(next.into()))))
}

fn has_enabled_queued_job_query() -> sea_orm::sea_query::SelectStatement {
    Query::select()
        .expr(Expr::cust(
            "EXISTS (SELECT 1 FROM archive_jobs j INNER JOIN archive_tasks t ON t.id = j.task_id WHERE j.status = 'queued' AND t.enabled = TRUE)",
        ))
        .take()
}

/// The subselect and UPDATE RETURNING run in one statement. Every claim,
/// including recovery after a rollback, receives a fresh random owner.
pub async fn claim_next_queued_job(pool: &PgPool) -> DbResult<Option<ArchiveJobRow>> {
    let rows = claim_update(Uuid::new_v4())
        .exec_with_returning(&orm_db(pool))
        .await?;
    Ok(rows.into_iter().next().map(Into::into))
}

/// Distinguish a genuinely empty enabled queue (`Empty`) from a momentary row
/// lock collision under `FOR UPDATE SKIP LOCKED` (`Contended`) without polling.
pub async fn claim_next_queued_job_outcome(pool: &PgPool) -> DbResult<ClaimArchiveJobOutcome> {
    if let Some(job) = claim_next_queued_job(pool).await? {
        return Ok(ClaimArchiveJobOutcome::Claimed(Box::new(job)));
    }
    let has_queued = fetch_optional_value::<bool>(&orm_db(pool), &has_enabled_queued_job_query())
        .await?
        .unwrap_or(false);
    Ok(if has_queued {
        ClaimArchiveJobOutcome::Contended
    } else {
        ClaimArchiveJobOutcome::Empty
    })
}

fn deferred_in_use_jobs_after_query(
    after: Option<(DateTime<Utc>, Uuid)>,
    limit: u64,
) -> sea_orm::Select<Jobs> {
    let mut query = Jobs::find()
        .filter(Expr::cust("status = 'deferred_in_use'"))
        .filter(Expr::cust(ENABLED_TASK));
    if let Some((after_created_at, after_id)) = after {
        let after_created_at = after_created_at.fixed_offset();
        query = query.filter(Job::CreatedAt.gte(after_created_at)).filter(
            Job::CreatedAt.gt(after_created_at).or(Job::CreatedAt
                .eq(after_created_at)
                .and(Job::Id.gt(after_id))),
        );
    }
    query
        .order_by_asc(Job::CreatedAt)
        .order_by_asc(Job::Id)
        .limit(limit)
}

/// Keyset cursor scan over enabled `'deferred_in_use'` jobs ordered by
/// `(created_at ASC, id ASC)`, matching `idx_archive_jobs_dispatch`.
pub async fn list_deferred_in_use_jobs_after(
    pool: &PgPool,
    after: Option<(DateTime<Utc>, Uuid)>,
    limit: u64,
) -> DbResult<Vec<ArchiveJobRow>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let rows = deferred_in_use_jobs_after_query(after, limit)
        .all(&orm_db(pool))
        .await?;
    Ok(rows.into_iter().map(Into::into).collect())
}

/// Only supplied fields are written. Checkpoints can append facts, the
/// authorized operation plan and per-file progress without clearing earlier
/// evidence. State, owner, source identity and timestamps are never patchable.
#[derive(Clone, Debug, Default)]
pub struct JobPatch {
    /// Explicit invalidation when identity evidence cannot be trusted.
    pub clear_probed_facts: bool,
    pub decision: Option<String>,
    pub media_type: Option<String>,
    pub provider_ids: Option<Value>,
    pub season_number: Option<i32>,
    pub episode_start: Option<i32>,
    pub episode_end: Option<i32>,
    pub edition_bucket: Option<String>,
    pub target_library_id: Option<i64>,
    pub target_entity_id: Option<i64>,
    pub target_version_id: Option<i64>,
    pub committed_content_revision: Option<i64>,
    pub target_path: Option<String>,
    pub recycle_paths: Option<Vec<String>>,
    pub operation_plan: Option<Value>,
    pub probed_facts: Option<Value>,
    pub score_report: Option<Value>,
    pub candidate_matches: Option<Value>,
    pub error_message: Option<String>,
}

fn transition_update(
    id: Uuid,
    execution_id: Uuid,
    expected: &str,
    next: &str,
    patch: JobPatch,
) -> DbResult<UpdateMany<Jobs>> {
    // Promotion and claim have their own predicates. Only a catalog commit
    // can record a revision or leave moving for disposal or completion.
    let allowed = match expected {
        "evaluating" => matches!(
            next,
            "evaluating"
                | "queued"
                | "needs_confirmation"
                | "deferred_in_use"
                | "moving"
                | "rejecting_source"
                | "failed_needs_review"
                | "skipped"
        ),
        "needs_confirmation" => {
            matches!(next, "queued" | "moving" | "rejecting_source" | "skipped")
        }
        "deferred_in_use" => next == "queued",
        "moving" => matches!(next, "moving" | "failed_needs_review" | "deferred_in_use"),
        "rejecting_source" if next == "needs_confirmation" => true,
        "failed_needs_review" => matches!(next, "queued" | "skipped"),
        "disposing_old" | "rejecting_source" => {
            next == expected || matches!(next, "completed" | "failed_needs_review")
        }
        _ => false,
    };
    if !allowed || patch.committed_content_revision.is_some() {
        return Err(DbError::ValidationError(
            "invalid archive owner transition".into(),
        ));
    }
    cas_update(id, execution_id, expected, next, patch)
}

fn cas_update(
    id: Uuid,
    execution_id: Uuid,
    expected: &str,
    next: &str,
    patch: JobPatch,
) -> DbResult<UpdateMany<Jobs>> {
    let entering_file_operation = matches!(next, "moving" | "rejecting_source") && next != expected;
    let valid_plan = match &patch.operation_plan {
        Some(plan) => plan.is_object(),
        None => !entering_file_operation,
    };
    if !valid_plan {
        return Err(DbError::ValidationError(
            "missing or invalid archive operation plan".into(),
        ));
    }
    let clear_plan = patch.operation_plan.is_none();
    let fields = jobs::ActiveModel {
        decision: patch.decision.map_or(NotSet, |v| Set(Some(v))),
        media_type: patch.media_type.map_or(NotSet, |v| Set(Some(v))),
        provider_ids: patch.provider_ids.map_or(NotSet, |v| Set(Some(v))),
        season_number: patch.season_number.map_or(NotSet, |v| Set(Some(v))),
        episode_start: patch.episode_start.map_or(NotSet, |v| Set(Some(v))),
        episode_end: patch.episode_end.map_or(NotSet, |v| Set(Some(v))),
        edition_bucket: patch.edition_bucket.map_or(NotSet, |v| Set(Some(v))),
        target_library_id: patch.target_library_id.map_or(NotSet, |v| Set(Some(v))),
        target_entity_id: patch.target_entity_id.map_or(NotSet, |v| Set(Some(v))),
        target_version_id: patch.target_version_id.map_or(NotSet, |v| Set(Some(v))),
        committed_content_revision: patch
            .committed_content_revision
            .map_or(NotSet, |v| Set(Some(v))),
        target_path: patch.target_path.map_or(NotSet, |v| Set(Some(v))),
        recycle_paths: patch.recycle_paths.map_or(NotSet, Set),
        operation_plan: patch.operation_plan.map_or(NotSet, |v| Set(Some(v))),
        probed_facts: patch.probed_facts.map_or(NotSet, |v| Set(Some(v))),
        score_report: patch.score_report.map_or(NotSet, |v| Set(Some(v))),
        candidate_matches: patch.candidate_matches.map_or(NotSet, |v| Set(Some(v))),
        error_message: patch.error_message.map_or(NotSet, |v| Set(Some(v))),
        ..Default::default()
    };
    let mut update = Jobs::update_many()
        .set(fields)
        .col_expr(Job::Status, Expr::val(next))
        .col_expr(Job::UpdatedAt, Expr::current_timestamp())
        .filter(Job::Id.eq(id))
        .filter(Job::ExecutionId.eq(execution_id))
        .filter(Job::Status.eq(expected));
    if matches!(expected, "failed_needs_review" | "needs_confirmation") && next != "skipped" {
        update = update.filter(Job::CommittedContentRevision.is_null());
    }
    if expected == "moving" && next == "deferred_in_use" {
        update = update.filter(Job::CommittedContentRevision.is_null());
        if clear_plan {
            update = update.col_expr(Job::OperationPlan, Expr::val(None::<Value>));
        }
    }
    if patch.clear_probed_facts && next == "needs_confirmation" {
        update = update.col_expr(Job::ProbedFacts, Expr::val(None::<Value>));
    }
    if next == "queued" {
        update = update.col_expr(Job::ExecutionId, Expr::val(None::<Uuid>));
    }
    if matches!(next, "completed" | "skipped") {
        update = update.col_expr(Job::CompletedAt, Expr::current_timestamp());
    }
    Ok(update)
}

/// False means the execution lost ownership or the expected state changed.
/// An unsuccessful CAS must never authorize file operations.
pub async fn transition_job_cas(
    pool: &PgPool,
    id: Uuid,
    execution_id: Uuid,
    expected: &str,
    next: &str,
    patch: JobPatch,
) -> DbResult<bool> {
    let result = transition_update(id, execution_id, expected, next, patch)?
        .exec(&orm_db(pool))
        .await?;
    Ok(result.rows_affected == 1)
}

/// Record the catalog revision in the same transaction as the wash or
/// arrival. The caller must roll back the catalog writes on a lost CAS.
pub(crate) async fn transition_job_cas_tx(
    tx: &DatabaseTransaction,
    id: Uuid,
    execution_id: Uuid,
    expected: &str,
    next: &str,
    patch: JobPatch,
) -> DbResult<bool> {
    if !matches!((expected, next), ("moving", "disposing_old" | "completed"))
        || patch
            .committed_content_revision
            .is_none_or(|revision| revision < 0)
    {
        return Err(DbError::ValidationError(
            "invalid archive catalog checkpoint".into(),
        ));
    }
    let result = cas_update(id, execution_id, expected, next, patch)?
        .exec(tx)
        .await?;
    Ok(result.rows_affected == 1)
}

pub async fn list_unfinished_jobs_for_recovery(pool: &PgPool) -> DbResult<Vec<ArchiveJobRow>> {
    let rows = Jobs::find()
        .filter(Expr::cust(UNFINISHED))
        .order_by_asc(Job::CreatedAt)
        .order_by_asc(Job::Id)
        .all(&orm_db(pool))
        .await?;
    Ok(rows.into_iter().map(Into::into).collect())
}

pub async fn list_jobs_paginated(
    pool: &PgPool,
    task_id: Option<Uuid>,
    status: Option<&str>,
    offset: u64,
    limit: u64,
) -> DbResult<PagedResult<ArchiveJobRow>> {
    let mut query = Jobs::find();
    if let Some(task_id) = task_id {
        query = query.filter(Job::TaskId.eq(task_id));
    }
    if let Some(status) = status {
        query = query.filter(Job::Status.eq(status));
    }
    let tx = crate::DbTransaction::begin_repeatable_read_read_only(pool).await?;
    let total_count = saturating_count(query.clone().count(tx.conn()).await?);
    let rows = query
        .order_by_desc(Job::UpdatedAt)
        .order_by_desc(Job::Id)
        .offset(offset)
        .limit(limit)
        .all(tx.conn())
        .await?;
    tx.commit().await?;
    Ok(PagedResult {
        items: rows.into_iter().map(Into::into).collect(),
        total_count,
    })
}

fn terminal_delete(include_failed: bool) -> DeleteMany<Jobs> {
    let mut statuses = vec!["completed", "skipped"];
    if include_failed {
        statuses.push("failed_needs_review");
    }
    Jobs::delete_many().filter(Job::Status.is_in(statuses))
}

/// Explicit administrator action only. Keep an allowlist so that even a new
/// job state added in a future migration is retained by default.
pub async fn clear_terminal_jobs(pool: &PgPool, include_failed: bool) -> DbResult<u64> {
    Ok(terminal_delete(include_failed)
        .exec(&orm_db(pool))
        .await?
        .rows_affected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::{DbBackend, QueryTrait};
    use serde_json::json;

    #[test]
    fn clear_terminal_jobs_only_deletes_explicitly_allowed_states() {
        for (include_failed, allowed) in [
            (false, "'completed', 'skipped'"),
            (true, "'completed', 'skipped', 'failed_needs_review'"),
        ] {
            let sql = terminal_delete(include_failed)
                .build(DbBackend::Postgres)
                .to_string();
            assert_eq!(
                sql,
                format!(
                    r#"DELETE FROM "archive_jobs" WHERE "archive_jobs"."status" IN ({allowed})"#
                )
            );
        }
    }

    #[test]
    fn claim_locks_only_one_queued_job_and_sets_its_owner() {
        let token = Uuid::new_v4();
        let sql = claim_update(token).build(DbBackend::Postgres).to_string();
        assert!(sql.contains("status = 'queued'"), "{sql}");
        assert!(sql.contains("t.enabled = TRUE"), "{sql}");
        assert!(sql.contains("LIMIT 1 FOR UPDATE SKIP LOCKED"), "{sql}");
        assert!(
            sql.contains(&format!(r#""execution_id" = '{token}'"#)),
            "{sql}"
        );
    }

    #[test]
    fn dispatch_and_observation_queries_gate_on_enabled_tasks_and_clamp_delays() {
        use sea_orm::sea_query::PostgresQueryBuilder;

        let due_sql = due_observations_query(32).build(DbBackend::Postgres).sql;
        assert!(due_sql.contains("status = 'observing'"), "{due_sql}");
        assert!(due_sql.contains("t.enabled = TRUE"), "{due_sql}");

        let queued_exists_sql = has_enabled_queued_job_query().to_string(PostgresQueryBuilder);
        assert!(
            queued_exists_sql.contains("j.status = 'queued' AND t.enabled = TRUE"),
            "{queued_exists_sql}"
        );

        let deferred_sql = deferred_in_use_jobs_after_query(Some((Utc::now(), Uuid::new_v4())), 16)
            .build(DbBackend::Postgres)
            .sql;
        assert!(
            deferred_sql.contains("status = 'deferred_in_use'"),
            "{deferred_sql}"
        );
        assert!(deferred_sql.contains("t.enabled = TRUE"), "{deferred_sql}");
        assert!(
            deferred_sql
                .contains(r#"ORDER BY "archive_jobs"."created_at" ASC, "archive_jobs"."id" ASC"#),
            "{deferred_sql}"
        );

        let delay_sql = next_due_observation_delay_query().to_string(PostgresQueryBuilder);
        assert!(delay_sql.contains("status = 'observing'"), "{delay_sql}");
        assert!(delay_sql.contains("t.enabled = TRUE"), "{delay_sql}");
        assert!(delay_sql.contains("clock_timestamp()"), "{delay_sql}");
        assert!(
            delay_sql.contains("WHEN MIN(archive_jobs.observe_after_at) IS NULL THEN NULL"),
            "{delay_sql}"
        );

        assert_eq!(delay_secs_to_duration(None), None);
        assert_eq!(
            delay_secs_to_duration(Some(0.0)),
            Some(std::time::Duration::ZERO)
        );
        assert_eq!(
            delay_secs_to_duration(Some(-2.5)),
            Some(std::time::Duration::ZERO)
        );
        assert_eq!(
            delay_secs_to_duration(Some(1.5)),
            Some(std::time::Duration::from_millis(1500))
        );
    }

    #[test]
    fn upsert_observed_job_preserves_deadlines_and_claims() {
        use ObservationAction::*;
        assert_eq!(observation_action(None, false, "v1"), Insert);
        assert_eq!(
            observation_action(Some(("observing", "v1")), false, "v1"),
            Unchanged
        );
        assert_eq!(
            observation_action(Some(("observing", "v1")), false, "v2"),
            Reset
        );
        for state in [
            "queued",
            "evaluating",
            "moving",
            "disposing_old",
            "rejecting_source",
            "deferred_in_use",
            "needs_confirmation",
        ] {
            for suppressed in [false, true] {
                assert_eq!(
                    observation_action(Some((state, "v1")), suppressed, "v2"),
                    Ignore,
                    "{state}"
                );
            }
        }
    }

    #[test]
    fn failed_jobs_block_deletion_but_only_suppress_the_same_fingerprint() {
        let migration = include_str!("../../../../migrations/pg19/011_archive_and_wash.sql");
        assert_eq!(
            UNFINISHED,
            "task_id IS NOT NULL AND status NOT IN ('completed', 'skipped')"
        );
        assert_eq!(
            ACTIVE_SOURCE,
            "task_id IS NOT NULL AND status NOT IN ('completed', 'skipped', 'failed_needs_review')"
        );
        assert_eq!(
            TERMINAL_FP,
            "task_id IS NOT NULL AND status IN ('skipped', 'failed_needs_review')"
        );
        for (index, predicate) in [
            ("idx_archive_jobs_active_source", ACTIVE_SOURCE),
            ("idx_archive_jobs_terminal_fp", TERMINAL_FP),
        ] {
            let definition = migration
                .split_once(index)
                .and_then(|(_, tail)| tail.split_once(';'))
                .map(|(ddl, _)| ddl);
            assert!(
                definition.is_some_and(|ddl| ddl.ends_with(predicate)),
                "{index}"
            );
        }
    }

    #[test]
    fn terminal_a_interrupts_the_stability_window_in_a_b_a_b() {
        use ObservationAction::*;
        let mut active = None;
        for (fingerprint, expected) in [
            ("A", Ignore),
            ("B", Insert),
            ("A", DiscardObsolete),
            ("B", Insert),
        ] {
            let action = observation_action(active, fingerprint == "A", fingerprint);
            assert_eq!(action, expected);
            active = match action {
                Insert | Reset => Some(("observing", fingerprint)),
                DiscardObsolete => None,
                Ignore | Unchanged => active,
            };
        }
    }

    #[test]
    fn transition_job_cas_matches_job_owner_and_state_in_one_write() -> DbResult<()> {
        let id = Uuid::new_v4();
        let token = Uuid::new_v4();
        let update = transition_update(
            id,
            token,
            "evaluating",
            "moving",
            JobPatch {
                operation_plan: Some(json!({"files": []})),
                ..Default::default()
            },
        )?;
        let sql = update.build(DbBackend::Postgres).to_string();
        let (set, predicate) = sql
            .split_once(" WHERE ")
            .ok_or_else(|| DbError::InternalError(sql.clone()))?;
        assert!(
            set.contains("\"operation_plan\"") && set.contains("'moving'"),
            "{sql}"
        );
        assert_eq!(
            predicate,
            format!(
                r#""archive_jobs"."id" = '{id}' AND "archive_jobs"."execution_id" = '{token}' AND "archive_jobs"."status" = 'evaluating'"#
            )
        );
        Ok(())
    }

    #[test]
    fn archive_observation_retries_are_deadline_and_fingerprint_fenced() {
        let source = VerifiedObservation {
            id: Uuid::new_v4(),
            source_fingerprint: "verified".into(),
            observe_after_at: Utc::now(),
        };
        let sql = |failure| {
            observation_update(&source, failure, "read failed")
                .build(DbBackend::Postgres)
                .to_string()
        };
        let retry = sql(ObservationFailure::Retry {
            attempt: 2,
            delay_secs: 15,
        });
        assert!(retry.contains("observation_retries") && retry.contains("15 * INTERVAL"));
        assert!(retry.contains("verified") && retry.contains("observing"));
        assert_eq!(retry.matches("observe_after_at").count(), 2);
        assert!(!retry.contains("skipped"));
        let failed = sql(ObservationFailure::Review);
        assert!(failed.contains("failed_needs_review") && failed.contains("execution_id"));
        assert!(sql(ObservationFailure::Missing).contains("skipped"));
    }

    #[test]
    fn archive_deferral_restores_manual_request_or_clears_move_journal() -> DbResult<()> {
        for manual in [
            None,
            Some(json!({"action":"wash_replace","target_version_id":53})),
        ] {
            let update = transition_update(
                Uuid::new_v4(),
                Uuid::new_v4(),
                "moving",
                "deferred_in_use",
                JobPatch {
                    operation_plan: manual.clone(),
                    ..Default::default()
                },
            )?;
            let sql = update.build(DbBackend::Postgres).to_string();
            assert!(sql.contains("operation_plan") && !sql.contains("probed_facts"));
            assert_eq!(sql.contains("wash_replace"), manual.is_some());
            assert!(sql.contains("committed_content_revision") && sql.contains("IS NULL"));
        }
        Ok(())
    }

    #[test]
    fn worker_checkpoints_preserve_catalog_ownership() -> DbResult<()> {
        let id = Uuid::new_v4();
        let owner = Uuid::new_v4();
        for (from, to) in [
            ("evaluating", "evaluating"),
            ("evaluating", "queued"),
            ("deferred_in_use", "queued"),
            ("needs_confirmation", "skipped"),
            ("moving", "moving"),
            ("moving", "deferred_in_use"),
            ("rejecting_source", "needs_confirmation"),
            ("moving", "failed_needs_review"),
            ("disposing_old", "completed"),
            ("rejecting_source", "completed"),
        ] {
            transition_update(id, owner, from, to, JobPatch::default())?;
            let forged_revision = JobPatch {
                committed_content_revision: Some(1),
                ..Default::default()
            };
            assert!(matches!(
                transition_update(id, owner, from, to, forged_revision),
                Err(DbError::ValidationError(_))
            ));
        }
        Ok(())
    }

    #[test]
    fn transition_job_cas_rejects_unplanned_moves_and_reopening_history() {
        for (from, to) in [
            ("evaluating", "moving"),
            ("needs_confirmation", "rejecting_source"),
            ("completed", "queued"),
            ("skipped", "queued"),
        ] {
            assert!(
                transition_update(
                    Uuid::new_v4(),
                    Uuid::new_v4(),
                    from,
                    to,
                    JobPatch::default()
                )
                .is_err()
            );
        }
    }

    #[tokio::test]
    async fn pool_cas_rejects_invalid_and_catalog_transitions_before_sql() -> DbResult<()> {
        let pool = PgPool::connect_lazy("postgres://localhost:1/unused_test")?;
        pool.close().await;
        for (from, to) in [
            ("evaluating", "disposing_old"),
            ("evaluating", "completed"),
            ("moving", "disposing_old"),
            ("moving", "completed"),
            ("rejecting_source", "disposing_old"),
            ("failed_needs_review", "completed"),
            ("unknown", "unknown"),
        ] {
            let result = transition_job_cas(
                &pool,
                Uuid::new_v4(),
                Uuid::new_v4(),
                from,
                to,
                JobPatch::default(),
            )
            .await;
            assert!(
                matches!(result, Err(DbError::ValidationError(_))),
                "{from} -> {to}: {result:?}"
            );
        }
        Ok(())
    }
}
