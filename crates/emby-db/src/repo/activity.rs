//! Repository for activity_log table.

use crate::error::DbResult;
use chrono::{DateTime, Utc};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbBackend, EntityTrait, PaginatorTrait, QueryFilter, QueryOrder,
    QuerySelect, QueryTrait, Statement, prelude::DateTimeWithTimeZone,
};
use sqlx::PgPool;
use tokio::sync::watch;
use uuid::Uuid;

pub use crate::pool::LockFreeMaintenanceOp;
use crate::{
    entities::activity_log::{Column as ActCol, Entity as ActivityLog, Model as ActivityModel},
    models::ActivityLogRow,
    orm::{MaintenanceConnection, orm_db, orm_err},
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

fn activity_page_limit(limit: Option<i64>) -> i64 {
    const MAX_ROWS: i64 = 2000;
    limit.unwrap_or(MAX_ROWS).clamp(0, MAX_ROWS)
}

#[test]
fn activity_windows_are_bounded_including_implicit_and_count_only_requests() {
    for (input, expected) in [
        (None, 2000),
        (Some(0), 0),
        (Some(-1), 0),
        (Some(23), 23),
        (Some(i64::MAX), 2000),
    ] {
        assert_eq!(activity_page_limit(input), expected);
    }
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
    // Count selection is independent of the page bound (including Limit=0).
    let limit = activity_page_limit(limit);
    let entries = || {
        ActivityLog::find().apply_if(min_date, |q, date| {
            q.filter(ActCol::Date.gte(DateTimeWithTimeZone::from(date)))
        })
    };
    let rows = entries()
        .order_by_desc(ActCol::Date)
        .order_by_desc(ActCol::Id)
        .offset(start as u64)
        .limit(limit as u64)
        .all(&db)
        .await
        .map_err(orm_err)?;
    let total = if !include_total {
        0
    } else if let Some(total) = derived_total_from_page(start, Some(limit), rows.len()) {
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
    if cancelled(cancel_rx) {
        return Ok(0);
    }
    MaintenancePass::open(pool)
        .await?
        .delete_older_than_batched(cutoff, batch_size, cancel_rx)
        .await
}

fn cancelled(rx: Option<&watch::Receiver<bool>>) -> bool {
    rx.is_some_and(|rx| *rx.borrow() || rx.has_changed().is_err())
}

/// A single lease for all statements in the daily maintenance pass. Drop it
/// before pruning files. Each completed batch commits independently.
pub struct MaintenancePass {
    session: MaintenanceConnection,
}

impl MaintenancePass {
    pub async fn open(pool: &PgPool) -> DbResult<Self> {
        Ok(Self {
            session: MaintenanceConnection::acquire(pool).await?,
        })
    }

    pub async fn setting(&mut self, key: &str) -> DbResult<Option<String>> {
        self.session.setting(key).await
    }

    pub async fn version_ids(&mut self) -> DbResult<std::collections::HashSet<i64>> {
        self.session.version_ids().await
    }

    pub async fn delete_older_than_batched(
        &mut self,
        cutoff: DateTime<Utc>,
        batch_size: i64,
        cancel_rx: Option<&watch::Receiver<bool>>,
    ) -> DbResult<u64> {
        let limit = batch_size.clamp(100, 10_000);
        let mut total = 0_u64;
        while !cancelled(cancel_rx) {
            let deleted = self.session.prune_activity(cutoff, limit).await?;
            total = total.saturating_add(deleted);
            if deleted < limit as u64 {
                break;
            }
        }
        Ok(total)
    }

    /// Read freshness once for all candidate ANALYZE statements.
    pub async fn plan(&mut self, ops: &[LockFreeMaintenanceOp]) -> DbResult<MaintenancePlan> {
        let tables: Vec<_> = ops
            .iter()
            .filter_map(|op| op.analyze_only_table().map(str::to_owned))
            .collect();
        let mut plan = MaintenancePlan::default();
        if !tables.is_empty() {
            plan.tables.extend(self.session.stale_tables(tables).await?);
        }
        Ok(plan)
    }

    pub async fn execute(
        &mut self,
        plan: &MaintenancePlan,
        op: LockFreeMaintenanceOp,
    ) -> DbResult<bool> {
        if !plan.needs(op) {
            return Ok(false);
        }
        self.session.maintain(op).await?;
        Ok(true)
    }
}

/// An empty plan permits only unconditional VACUUM operations.
#[derive(Default)]
pub struct MaintenancePlan {
    tables: std::collections::HashSet<String>,
}

impl MaintenancePlan {
    fn needs(&self, op: LockFreeMaintenanceOp) -> bool {
        op.analyze_only_table()
            .is_none_or(|table| self.tables.contains(table))
    }
}

pub async fn should_run_lock_free_maintenance_op(
    pool: &PgPool,
    op: LockFreeMaintenanceOp,
) -> DbResult<bool> {
    if op.analyze_only_table().is_none() {
        return Ok(true);
    }
    Ok(MaintenancePass::open(pool)
        .await?
        .plan(&[op])
        .await?
        .needs(op))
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
    if pool.is_closed() {
        return Err(crate::DbError::InternalError(
            "Maintenance pool closed".into(),
        ));
    }
    execute_lock_free_maintenance(pool, op).await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maintenance_plan_only_analyzes_stale_tables_and_always_allows_vacuum() {
        use LockFreeMaintenanceOp::*;

        let mut plan = MaintenancePlan::default();
        assert!(!plan.needs(AnalyzeMediaEntities));
        assert!(plan.needs(VacuumAnalyzeActivityLog));
        assert!(plan.needs(VacuumAnalyzeSessions));
        assert!(plan.needs(VacuumAnalyzePlaybackActivity));
        plan.tables.insert("media_entities".into());
        assert!(plan.needs(AnalyzeMediaEntities));
        assert!(!plan.needs(AnalyzeMediaVersions));
    }

    #[tokio::test]
    async fn cancelled_prune_skips_connection_acquisition() -> DbResult<()> {
        let pool = PgPool::connect_lazy("postgres://localhost:1/unused_test")?;
        pool.close().await;
        let (stop, rx) = watch::channel(true);
        let prune = || delete_older_than_batched(&pool, Utc::now(), 100, Some(&rx));
        assert_eq!(prune().await?, 0);
        stop.send_replace(false);
        drop(stop);
        assert_eq!(prune().await?, 0);
        Ok(())
    }
}
