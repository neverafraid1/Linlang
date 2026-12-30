//! Repository for activity_log table.

use crate::error::DbResult;
use chrono::{DateTime, Utc};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbBackend, EntityTrait, FromQueryResult, Order, PaginatorTrait,
    QueryFilter, QueryOrder, QuerySelect, QueryTrait, Statement, prelude::DateTimeWithTimeZone,
    sea_query::Query,
};
use sqlx::PgPool;
use tokio::sync::watch;
use uuid::Uuid;

pub use crate::pool::LockFreeMaintenanceOp;
use crate::{
    entities::activity_log::{Column as ActCol, Entity as ActivityLog, Model as ActivityModel},
    models::ActivityLogRow,
    orm::{fetch_optional, orm_db, orm_err},
    pool::execute_lock_free_maintenance,
    repo::pagination::derived_total_from_page,
};

/// The playback user may be an additional user of the reporting session.
pub async fn playback_names(
    pool: &PgPool,
    user_id: Uuid,
    session_id: &str,
) -> DbResult<Option<(String, Option<String>)>> {
    use crate::entities::{sessions, users};

    let mut names = users::Entity::find_by_id(user_id)
        .select_only()
        .column(users::Column::Name)
        .column(sessions::Column::DeviceName);
    QueryTrait::query(&mut names).join(
        sea_orm::JoinType::LeftJoin,
        sessions::Entity,
        sessions::Column::Id.eq(session_id),
    );
    names.into_tuple().one(&orm_db(pool)).await.map_err(orm_err)
}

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
) -> DbResult<i64> {
    insert_on(
        &orm_db(pool),
        name,
        log_type,
        user_id,
        None,
        item_id,
        severity,
        short_overview,
        overview,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn insert_tx(
    tx: &crate::DbTransaction,
    name: &str,
    log_type: &str,
    user_id: Option<Uuid>,
    item_id: Option<i64>,
    severity: &str,
    short_overview: Option<&str>,
    overview: Option<&str>,
) -> DbResult<i64> {
    insert_on(
        tx.conn(),
        name,
        log_type,
        user_id,
        None,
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
) -> DbResult<i64> {
    insert_on(
        &orm_db(pool),
        name,
        log_type,
        None,
        Some(deleted_user_id),
        None,
        severity,
        short_overview,
        overview,
    )
    .await
}

/// The account row is already gone inside this transaction. Keep only its
/// historical activity ID, just as for an earlier deletion.
pub async fn insert_deleted_user_tx(
    tx: &crate::DbTransaction,
    id: Uuid,
    name: &str,
    overview: &str,
) -> DbResult<i64> {
    insert_on(
        tx.conn(),
        name,
        "user.deleted",
        None,
        Some(id),
        None,
        "Info",
        None,
        Some(overview),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn insert_on(
    db: &impl ConnectionTrait,
    name: &str,
    log_type: &str,
    user_id: Option<Uuid>,
    deleted_user_id: Option<Uuid>,
    item_id: Option<i64>,
    severity: &str,
    short_overview: Option<&str>,
    overview: Option<&str>,
) -> DbResult<i64> {
    // The historical identifier survives account deletion. Create it and the
    // log atomically so a failed FK check cannot leave a phantom user mapping.
    // arch-guard: allow-raw-sql(PG19 ON CONFLICT DO SELECT returns a concurrent mapping without updating or locking it)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH actor AS (
               INSERT INTO activity_log_user_ids (user_id)
               SELECT $3::uuid WHERE $3::uuid IS NOT NULL
               ON CONFLICT (user_id) DO SELECT
               RETURNING activity_user_id
           )
           INSERT INTO activity_log
               (name, type, user_id, activity_user_id, item_id, severity, short_overview, overview)
           VALUES ($1, $2, $4, (SELECT activity_user_id FROM actor), $5, $6, $7, $8)
           RETURNING id"#,
        [
            name.into(),
            log_type.into(),
            user_id.or(deleted_user_id).into(),
            user_id.into(),
            item_id.into(),
            severity.into(),
            short_overview.map(str::to_owned).into(),
            overview.map(str::to_owned).into(),
        ],
    );
    db.query_one_raw(stmt)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| crate::DbError::InternalError("Activity insert returned no ID".into()))?
        .try_get_by_index(0)
        .map_err(orm_err)
}

pub async fn get_entries(
    pool: &PgPool,
    start_index: i64,
    limit: Option<i64>,
    min_date: Option<DateTime<Utc>>,
    include_total: bool,
) -> DbResult<(Vec<ActivityLogRow>, i64)> {
    let db = orm_db(pool);
    let start = start_index.max(0);
    let limit = limit.map(|n| n.max(0));
    let entries = || {
        ActivityLog::find().apply_if(min_date, |q, date| {
            q.filter(ActCol::Date.gte(DateTimeWithTimeZone::from(date)))
        })
    };
    let rows = entries()
        .order_by_desc(ActCol::Date)
        .order_by_desc(ActCol::Id)
        .offset(start as u64)
        .limit(limit.map(|n| n as u64))
        .all(&db)
        .await
        .map_err(orm_err)?;
    let total = if !include_total {
        0
    } else if let Some(total) = derived_total_from_page(start, limit, rows.len()) {
        total
    } else {
        i64::try_from(entries().count(&db).await.map_err(orm_err)?).unwrap_or(i64::MAX)
    };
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
) -> DbResult<u64> {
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
) -> DbResult<bool> {
    let Some(table_name) = op.analyze_only_table() else {
        return Ok(true);
    };
    let db = orm_db(pool);
    // arch-guard: allow-raw-sql(PostgreSQL pg_stat_user_tables system catalog freshness check)
    let stmt = Statement::from_sql_and_values(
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
    );
    let row = fetch_optional::<MaintenanceNeededRow>(&db, stmt).await?;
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
) -> DbResult<bool> {
    if !should_run_lock_free_maintenance_op(pool, op).await? {
        return Ok(false);
    }
    execute_lock_free_maintenance(pool, op).await?;
    Ok(true)
}
