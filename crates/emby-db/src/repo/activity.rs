//! Repository for activity_log table.

use chrono::{DateTime, Utc};
use emby_core::error::AppResult;
use sea_orm::{
    ActiveValue::{NotSet, Set},
    ColumnTrait, DbBackend, EntityTrait, FromQueryResult, Order, PaginatorTrait, QueryFilter,
    QueryOrder, QuerySelect, Statement,
    prelude::DateTimeWithTimeZone,
    sea_query::{OnConflict, Query},
};
use sqlx::PgPool;
use tokio::sync::watch;
use uuid::Uuid;

use crate::{
    entities::{
        activity_log::{
            ActiveModel as ActivityActiveModel, Column as ActCol, Entity as ActivityLog,
            Model as ActivityModel,
        },
        activity_log_user_ids::{
            ActiveModel as UserMapActiveModel, Column as UserMapCol, Entity as ActivityLogUserIds,
        },
    },
    models::ActivityLogRow,
    orm::{orm_db, orm_err},
    pool::execute_unlogged_maintenance_sql,
};

fn model_to_row(m: ActivityModel) -> ActivityLogRow {
    ActivityLogRow {
        id: m.id,
        name: m.name,
        r#type: m.r#type,
        user_id: m.user_id,
        activity_user_id: m.activity_user_id,
        item_id: m.item_id,
        date: m.date.with_timezone(&Utc),
        severity: m.severity,
        short_overview: m.short_overview,
        overview: m.overview,
    }
}

async fn resolve_activity_user_id(pool: &PgPool, uid: Uuid) -> AppResult<Option<i64>> {
    let db = orm_db(pool);
    if let Some(existing) = ActivityLogUserIds::find_by_id(uid)
        .one(&db)
        .await
        .map_err(orm_err)?
    {
        return Ok(Some(existing.activity_user_id));
    }
    ActivityLogUserIds::insert(UserMapActiveModel {
        user_id: Set(uid),
        activity_user_id: NotSet,
    })
    .on_conflict(
        OnConflict::column(UserMapCol::UserId)
            .do_nothing()
            .to_owned(),
    )
    .exec_without_returning(&db)
    .await
    .map_err(orm_err)?;

    let resolved = ActivityLogUserIds::find_by_id(uid)
        .one(&db)
        .await
        .map_err(orm_err)?;
    Ok(resolved.map(|r| r.activity_user_id))
}

#[allow(clippy::too_many_arguments)]
pub async fn insert(
    pool: &PgPool,
    name: &str,
    log_type: &str,
    user_id: Option<Uuid>,
    item_id: Option<i64>,
    severity: &str,
    short_overview: Option<&str>,
    overview: Option<&str>,
) -> AppResult<i64> {
    let activity_user_id = match user_id {
        Some(uid) => resolve_activity_user_id(pool, uid).await?,
        None => None,
    };
    insert_row(
        pool,
        name,
        log_type,
        user_id,
        activity_user_id,
        item_id,
        severity,
        short_overview,
        overview,
    )
    .await
}

/// Insert an activity entry for a user that has already been removed from
/// `users`: preserves the stable numeric `activity_user_id` while writing
/// `user_id = NULL` so the `activity_log_user_id_fkey` constraint is satisfied.
pub async fn insert_for_deleted_user(
    pool: &PgPool,
    name: &str,
    log_type: &str,
    deleted_user_id: Uuid,
    severity: &str,
    short_overview: Option<&str>,
    overview: Option<&str>,
) -> AppResult<i64> {
    let activity_user_id = resolve_activity_user_id(pool, deleted_user_id).await?;
    insert_row(
        pool,
        name,
        log_type,
        None,
        activity_user_id,
        None,
        severity,
        short_overview,
        overview,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn insert_row(
    pool: &PgPool,
    name: &str,
    log_type: &str,
    user_id: Option<Uuid>,
    activity_user_id: Option<i64>,
    item_id: Option<i64>,
    severity: &str,
    short_overview: Option<&str>,
    overview: Option<&str>,
) -> AppResult<i64> {
    let db = orm_db(pool);
    let inserted = ActivityLog::insert(ActivityActiveModel {
        id: NotSet,
        name: Set(name.to_owned()),
        r#type: Set(log_type.to_owned()),
        user_id: Set(user_id),
        activity_user_id: Set(activity_user_id),
        item_id: Set(item_id),
        date: NotSet,
        severity: Set(severity.to_owned()),
        short_overview: Set(short_overview.map(str::to_owned)),
        overview: Set(overview.map(str::to_owned)),
    })
    .exec_with_returning(&db)
    .await
    .map_err(orm_err)?;
    Ok(inserted.id)
}

pub async fn get_entries(
    pool: &PgPool,
    start_index: i64,
    limit: Option<i64>,
    min_date: Option<DateTime<Utc>>,
    include_total: bool,
) -> AppResult<(Vec<ActivityLogRow>, i64)> {
    // Keep the two predicate shapes separate so PostgreSQL can use the date
    // index for filtered requests, and skip the count query when Emby does not
    // expose a total (unbounded export without Limit).
    let db = orm_db(pool);
    let total: i64 = if !include_total {
        0
    } else {
        let mut count_q = ActivityLog::find();
        if let Some(min_date) = min_date {
            count_q = count_q.filter(ActCol::Date.gte(DateTimeWithTimeZone::from(min_date)));
        }
        i64::try_from(count_q.count(&db).await.map_err(orm_err)?).unwrap_or(i64::MAX)
    };

    let mut query = ActivityLog::find();
    if let Some(min_date) = min_date {
        query = query.filter(ActCol::Date.gte(DateTimeWithTimeZone::from(min_date)));
    }
    query = query
        .order_by_desc(ActCol::Date)
        .order_by_desc(ActCol::Id)
        .offset(u64::try_from(start_index.max(0)).unwrap_or(u64::MAX));
    if let Some(limit) = limit {
        query = query.limit(u64::try_from(limit.max(0)).unwrap_or(u64::MAX));
    }

    let rows = query.all(&db).await.map_err(orm_err)?;
    Ok((rows.into_iter().map(model_to_row).collect(), total))
}

/// Deletes expired `activity_log` rows in bounded batches, checking optional
/// cancellation between batches. `user_notifications` stores persistent
/// notification/webhook subscriptions and is intentionally never pruned here.
pub async fn delete_older_than_batched(
    pool: &PgPool,
    cutoff: DateTime<Utc>,
    batch_size: i64,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> AppResult<u64> {
    let clamped = batch_size.clamp(100, 10_000);
    let batch_limit = u64::try_from(clamped).unwrap_or(100);
    let cutoff_tz = DateTimeWithTimeZone::from(cutoff);
    let db = orm_db(pool);
    let mut total_deleted: u64 = 0;

    loop {
        if cancel_rx.is_some_and(|rx| *rx.borrow()) {
            break;
        }
        let subquery = Query::select()
            .column(ActCol::Id)
            .from(ActivityLog)
            .and_where(ActCol::Date.lt(cutoff_tz))
            .order_by(ActCol::Date, Order::Asc)
            .order_by(ActCol::Id, Order::Asc)
            .limit(batch_limit)
            .to_owned();

        let res = ActivityLog::delete_many()
            .filter(ActCol::Id.in_subquery(subquery))
            .exec(&db)
            .await
            .map_err(orm_err)?;
        let deleted = res.rows_affected;
        total_deleted = total_deleted.saturating_add(deleted);
        if deleted < batch_limit {
            break;
        }
    }
    Ok(total_deleted)
}

/// Allowlisted lock-free PostgreSQL daily maintenance statements.
///
/// Strictly excludes blocking table-rewrite commands (`VACUUM FULL`, `REINDEX`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockFreeMaintenanceOp {
    AnalyzeMediaEntities,
    AnalyzeMediaVersions,
    AnalyzePersonLibraryCredits,
    AnalyzeImages,
    AnalyzeUserItemData,
    AnalyzeActivityLog,
    VacuumAnalyzeActivityLog,
    VacuumAnalyzeSessions,
    VacuumAnalyzePlaybackActivity,
}

impl LockFreeMaintenanceOp {
    pub(crate) const fn sql(self) -> &'static str {
        match self {
            Self::AnalyzeMediaEntities => "ANALYZE media_entities",
            Self::AnalyzeMediaVersions => "ANALYZE media_versions",
            Self::AnalyzePersonLibraryCredits => "ANALYZE person_library_credits",
            Self::AnalyzeImages => "ANALYZE images",
            Self::AnalyzeUserItemData => "ANALYZE user_item_data",
            Self::AnalyzeActivityLog => "ANALYZE activity_log",
            Self::VacuumAnalyzeActivityLog => "VACUUM (ANALYZE) activity_log",
            Self::VacuumAnalyzeSessions => "VACUUM (ANALYZE) sessions",
            Self::VacuumAnalyzePlaybackActivity => "VACUUM (ANALYZE) playback_activity",
        }
    }

    pub const fn label(self) -> &'static str {
        self.sql()
    }

    /// Returns the `public` table name for pure `ANALYZE` operations so daily
    /// maintenance can skip expensive expression-index sampling when PostgreSQL
    /// `autoanalyze` statistics are already fresh.
    pub const fn analyze_only_table(self) -> Option<&'static str> {
        match self {
            Self::AnalyzeMediaEntities => Some("media_entities"),
            Self::AnalyzeMediaVersions => Some("media_versions"),
            Self::AnalyzePersonLibraryCredits => Some("person_library_credits"),
            Self::AnalyzeImages => Some("images"),
            Self::AnalyzeUserItemData => Some("user_item_data"),
            Self::AnalyzeActivityLog => Some("activity_log"),
            Self::VacuumAnalyzeActivityLog
            | Self::VacuumAnalyzeSessions
            | Self::VacuumAnalyzePlaybackActivity => None,
        }
    }
}

#[derive(Debug, FromQueryResult)]
struct MaintenanceNeededRow {
    should_run: bool,
}

/// Returns `true` when `op` should execute:
/// - `VACUUM (ANALYZE)` on high-churn ephemeral tables always runs;
/// - pure `ANALYZE` on catalog tables runs only when statistics have never been
///   collected or at least `max(1000, 5% of live rows)` rows changed since the
///   last manual `ANALYZE` or PostgreSQL `autoanalyze`.
pub async fn should_run_lock_free_maintenance_op(
    pool: &PgPool,
    op: LockFreeMaintenanceOp,
) -> AppResult<bool> {
    let Some(table_name) = op.analyze_only_table() else {
        return Ok(true);
    };
    let db = orm_db(pool);
    // arch-guard: allow-raw-sql(PostgreSQL pg_stat_user_tables system catalog freshness check)
    let row = MaintenanceNeededRow::find_by_statement(Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"SELECT COALESCE(
               (
                   SELECT (last_analyze IS NULL AND last_autoanalyze IS NULL)
                          OR n_mod_since_analyze >= GREATEST(
                              1000::BIGINT,
                              (GREATEST(n_live_tup, 0) / 20)::BIGINT
                          )
                     FROM pg_stat_user_tables
                    WHERE schemaname = 'public'
                      AND relname = $1
               ),
               FALSE
           ) AS should_run"#,
        [table_name.into()],
    ))
    .one(&db)
    .await
    .map_err(orm_err)?;
    Ok(row.is_some_and(|r| r.should_run))
}

/// Executes a single lock-free PostgreSQL maintenance statement outside any
/// transaction block on a short-lived maintenance connection with OLTP
/// 1-second slow-statement warnings suppressed (so background `ANALYZE` /
/// `VACUUM` neither occupies a request-pool slot nor logs false-alarm OLTP
/// warnings). Returns `Ok(true)` if executed, or `Ok(false)` if skipped because
/// planner statistics were already fresh.
pub async fn run_lock_free_maintenance_op(
    pool: &PgPool,
    op: LockFreeMaintenanceOp,
) -> AppResult<bool> {
    if !should_run_lock_free_maintenance_op(pool, op).await? {
        return Ok(false);
    }
    execute_unlogged_maintenance_sql(pool, op.sql()).await?;
    Ok(true)
}
