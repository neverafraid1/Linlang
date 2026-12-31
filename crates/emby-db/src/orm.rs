//! Encapsulated SeaORM 2.0 runtime bridge over the shared `sqlx::PgPool`.
//!
//! `sea-orm` stays strictly internal to `emby-db`: upstream crates pass `&PgPool`
//! or the opaque [`DbTransaction`] handle and receive [`DbResult<T>`].

#[cfg(test)]
mod schema_tests;

use crate::error::{DbError, DbResult};
use chrono::{DateTime, Utc};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend, DbErr,
    ExprTrait, FromQueryResult, SqlxPostgresConnector, Statement, TransactionTrait, TryGetableMany,
    Value,
    sea_query::{Alias, Expr, SelectStatement, SimpleExpr, extension::postgres::PgFunc},
};
use sqlx::PgPool;

/// Compare only the business columns, before appending date_modified.
/// NULL and an explicit clear are equal when the column is already NULL.
pub(crate) fn require_changed_fields(update: &mut sea_orm::sea_query::UpdateStatement) {
    let mut changed = sea_orm::Condition::any();
    for (column, value) in update.get_values() {
        changed = changed.add(Expr::cust_with_exprs(
            "$1 IS DISTINCT FROM $2",
            [Expr::col(column.clone()), value.as_ref().clone()],
        ));
    }
    update.cond_where(changed);
}

/// Match SQLx binary timestamptz precision before JSONB serialization.
/// PostgreSQL rounds extra fractional digits when parsing timestamp text.
pub(crate) fn truncate_to_micros(dt: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(dt.timestamp_micros()).unwrap_or(dt)
}

/// Builds a typed PostgreSQL `table.column = ANY($1)` expression that preserves
/// constant 1-parameter prepared-statement cache arity across variable-length slices.
///
/// Precondition: qualifies with `col.entity_name()` (the base table name). For
/// aliased self-joins, use [`alias_col_eq_any`] instead.
#[inline]
pub(crate) fn col_eq_any<C, V>(col: C, values: V) -> Expr
where
    C: ColumnTrait,
    V: Into<Expr>,
{
    ExprTrait::eq(Expr::col((col.entity_name(), col)), PgFunc::any(values))
}

/// A singleton equality lets PostgreSQL use the ordered suffix of a composite
/// index even under a generic plan. Larger scopes share a single array bind.
pub(crate) fn col_in_scope<C, T, I>(col: C, values: I) -> SimpleExpr
where
    C: ColumnTrait,
    T: Into<Value> + Clone,
    I: IntoIterator<Item = T>,
    Vec<T>: Into<Expr>,
{
    let values: Vec<_> = values.into_iter().collect();
    match values.as_slice() {
        [] => Expr::cust("FALSE"),
        [single] => col.eq(single.clone()),
        _ => col_eq_any(col, values),
    }
}

/// Alias-qualified counterpart of [`col_eq_any`] for self-joined table aliases.
#[inline]
pub(crate) fn alias_col_eq_any<C, V>(alias: Alias, col: C, values: V) -> Expr
where
    C: ColumnTrait,
    V: Into<Expr>,
{
    ExprTrait::eq(Expr::col((alias, col)), PgFunc::any(values))
}

/// Builds a typed PostgreSQL `table.column <> ALL($1)` expression for excluding
/// a slice of IDs on the unaliased base table (`col.entity_name()`).
#[inline]
pub(crate) fn col_ne_all<C, V>(col: C, values: V) -> Expr
where
    C: ColumnTrait,
    V: Into<Expr>,
{
    ExprTrait::ne(Expr::col((col.entity_name(), col)), PgFunc::all(values))
}

/// Zero-allocation SeaORM wrapper around the existing [`PgPool`].
///
/// `SqlxPostgresConnector::from_sqlx_postgres_pool` wraps a cheap `Arc::clone`
/// of `pool` without creating a second connection pool or overriding
/// `create_pool`'s `statement_cache_capacity(256)` and `jit=off` options.
#[inline]
pub(crate) fn orm_db(pool: &PgPool) -> DatabaseConnection {
    SqlxPostgresConnector::from_sqlx_postgres_pool(pool.clone())
}

/// SeaORM's pool adapter acquires per statement and its transaction adapter
/// cannot run VACUUM. Keep the nontransactional lease private to this bridge.
pub(crate) struct MaintenanceConnection {
    conn: sqlx::pool::PoolConnection<sqlx::Postgres>,
}

impl MaintenanceConnection {
    pub(crate) async fn acquire(pool: &PgPool) -> DbResult<Self> {
        let conn = pool.acquire().await?;
        Ok(Self { conn })
    }

    pub(crate) async fn setting(&mut self, key: &str) -> DbResult<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT value FROM server_settings WHERE key = $1")
                .bind(key)
                .fetch_optional(&mut *self.conn)
                .await?,
        )
    }

    pub(crate) async fn prune_activity(
        &mut self,
        cutoff: DateTime<Utc>,
        limit: i64,
    ) -> DbResult<u64> {
        let result = sqlx::query(
            "DELETE FROM activity_log WHERE id IN (
                SELECT id FROM activity_log WHERE date < $1 ORDER BY date, id LIMIT $2
            )",
        )
        .bind(cutoff)
        .bind(limit)
        .execute(&mut *self.conn)
        .await?;
        Ok(result.rows_affected())
    }

    pub(crate) async fn stale_tables(&mut self, tables: Vec<String>) -> DbResult<Vec<String>> {
        Ok(sqlx::query_scalar(
            "SELECT relname::text FROM pg_stat_user_tables
             WHERE schemaname = 'public' AND relname = ANY($1::text[])
               AND ((last_analyze IS NULL AND last_autoanalyze IS NULL)
                    OR n_mod_since_analyze >= GREATEST(1000::BIGINT, (GREATEST(n_live_tup, 0) / 20)::BIGINT))",
        )
        .bind(tables)
        .fetch_all(&mut *self.conn)
        .await?)
    }

    pub(crate) async fn maintain(
        &mut self,
        op: crate::pool::LockFreeMaintenanceOp,
    ) -> DbResult<()> {
        use sqlx::Executor;
        self.conn.execute(op.label()).await?;
        Ok(())
    }

    pub(crate) async fn version_ids(&mut self) -> DbResult<std::collections::HashSet<i64>> {
        use futures_util::TryStreamExt;
        Ok(
            sqlx::query_scalar::<_, i64>("SELECT id FROM media_versions")
                .fetch(&mut *self.conn)
                .try_collect()
                .await?,
        )
    }
}

pub(crate) async fn fetch_all<R: FromQueryResult>(
    conn: &impl ConnectionTrait,
    stmt: Statement,
) -> DbResult<Vec<R>> {
    R::find_by_statement(stmt).all(conn).await.map_err(orm_err)
}

pub(crate) async fn fetch_optional<R: FromQueryResult>(
    conn: &impl ConnectionTrait,
    stmt: Statement,
) -> DbResult<Option<R>> {
    R::find_by_statement(stmt).one(conn).await.map_err(orm_err)
}

pub(crate) async fn fetch_rows<R: FromQueryResult>(
    conn: &impl ConnectionTrait,
    select: &SelectStatement,
) -> DbResult<Vec<R>> {
    fetch_all(conn, DbBackend::Postgres.build(select)).await
}

pub(crate) async fn fetch_optional_row<R: FromQueryResult>(
    conn: &impl ConnectionTrait,
    select: &SelectStatement,
) -> DbResult<Option<R>> {
    fetch_optional(conn, DbBackend::Postgres.build(select)).await
}

/// Decode a scalar or tuple by position, without requiring column aliases.
pub(crate) async fn fetch_values<T: TryGetableMany>(
    conn: &impl ConnectionTrait,
    select: &SelectStatement,
) -> DbResult<Vec<T>> {
    conn.query_all(select)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_many_by_index().map_err(orm_err))
        .collect()
}

pub(crate) async fn fetch_optional_value<T: TryGetableMany>(
    conn: &impl ConnectionTrait,
    select: &SelectStatement,
) -> DbResult<Option<T>> {
    conn.query_one(select)
        .await
        .map_err(orm_err)?
        .map(|row| row.try_get_many_by_index())
        .transpose()
        .map_err(orm_err)
}

/// The conversion is shared by direct SQLx and SeaORM callers.
pub(crate) fn orm_err(err: DbErr) -> DbError {
    err.into()
}

/// Opaque transaction handle for atomic multi-repository operations across
/// workspace crates without leaking `sea_orm`, `sqlx::Transaction`, or raw SQL
/// execution capabilities outside `emby-db`.
pub struct DbTransaction(pub(crate) DatabaseTransaction);

/// Begins a new PostgreSQL transaction on the shared [`PgPool`].
pub async fn begin_tx(pool: &PgPool) -> DbResult<DbTransaction> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    Ok(DbTransaction(tx))
}

impl DbTransaction {
    pub async fn begin_repeatable_read_read_only(pool: &PgPool) -> DbResult<Self> {
        let tx = begin_tx(pool).await?;
        // arch-guard: allow-raw-sql(Repeatable-read read-only snapshot keeps cover authorization reads consistent)
        tx.conn()
            .execute_unprepared("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .await
            .map_err(orm_err)?;
        Ok(tx)
    }

    #[inline]
    pub(crate) fn conn(&self) -> &DatabaseTransaction {
        &self.0
    }

    /// Identifies this transaction's PostgreSQL session for lock-barrier tests.
    #[doc(hidden)]
    pub async fn backend_pid(&self) -> DbResult<i32> {
        // arch-guard: allow-raw-sql(PostgreSQL pg_backend_pid identifies the transaction's own backend)
        let stmt = Statement::from_string(DbBackend::Postgres, "SELECT pg_backend_pid() AS pid");
        self.conn()
            .query_one_raw(stmt)
            .await
            .map_err(orm_err)?
            .ok_or_else(|| orm_err(DbErr::RecordNotFound("missing backend PID".into())))?
            .try_get("", "pid")
            .map_err(orm_err)
    }

    /// Commits the transaction.
    pub async fn commit(self) -> DbResult<()> {
        self.0.commit().await.map_err(orm_err)
    }

    /// Explicitly rolls back the transaction (dropping without `commit` also
    /// rolls back on connection return).
    pub async fn rollback(self) -> DbResult<()> {
        self.0.rollback().await.map_err(orm_err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::RuntimeErr;
    use std::sync::Arc;

    #[test]
    fn col_in_scope_uses_false_equality_or_one_array_bind() {
        use crate::entities::libraries::{Column, Entity};
        use sea_orm::sea_query::Query;

        for (ids, predicate) in [
            (vec![], "FALSE"),
            (vec![1_i64], r#""libraries"."id" = $1"#),
            (vec![1, 2], r#""libraries"."id" = ANY($1)"#),
        ] {
            let mut select = Query::select();
            select
                .column(Column::Id)
                .from(Entity)
                .and_where(col_in_scope(Column::Id, ids));
            let sql = DbBackend::Postgres.build(&select).sql;
            assert_eq!(
                sql,
                format!(r#"SELECT "id" FROM "libraries" WHERE {predicate}"#)
            );
        }
    }

    #[test]
    fn shared_sqlx_errors_keep_sqlstate_and_missing_row_across_orm_paths() {
        for wrap in [DbErr::Exec, DbErr::Query, DbErr::Conn] {
            for (code, transient) in [
                ("23505", false),
                ("23503", false),
                ("55P03", true),
                ("08P01", false),
            ] {
                let driver = Arc::new(crate::test_driver::sqlstate(code));
                let shared = orm_err(wrap(RuntimeErr::SqlxError(driver.clone())));
                assert_eq!(shared.sqlstate_code().as_deref(), Some(code));
                assert_eq!(shared.is_retryable_db_error(), transient);
                assert!(!shared.is_db_not_found());
                assert_eq!(
                    Arc::strong_count(&driver),
                    2,
                    "driver source lost for {code}"
                );
            }
            let missing = Arc::new(sqlx::Error::RowNotFound);
            let shared = orm_err(wrap(RuntimeErr::SqlxError(missing.clone())));
            assert!(shared.is_db_not_found());
            assert!(!shared.is_retryable_db_error());
            assert_eq!(Arc::strong_count(&missing), 2);
        }
    }

    #[test]
    fn orm_err_preserves_row_not_found_and_sqlx_database_error() {
        use std::io::ErrorKind;

        let not_found = orm_err(sea_orm::DbErr::RecordNotFound("missing".into()));
        assert!(not_found.is_db_not_found());

        let wrapped = sea_orm::DbErr::Query(sea_orm::RuntimeErr::SqlxError(std::sync::Arc::new(
            sqlx::Error::PoolClosed,
        )));
        assert!(matches!(orm_err(wrapped), DbError::Driver(_)));

        let row_not_found_arc = std::sync::Arc::new(sqlx::Error::RowNotFound);
        let _clone_nf = std::sync::Arc::clone(&row_not_found_arc);
        let shared_nf = orm_err(sea_orm::DbErr::Query(sea_orm::RuntimeErr::SqlxError(
            row_not_found_arc,
        )));
        assert!(shared_nf.is_db_not_found());

        for (driver, retryable) in [
            (sqlx::Error::PoolTimedOut, true),
            (sqlx::Error::Io(ErrorKind::ConnectionReset.into()), true),
            (sqlx::Error::Io(ErrorKind::TimedOut.into()), true),
            (sqlx::Error::Io(ErrorKind::PermissionDenied.into()), false),
            (sqlx::Error::Io(ErrorKind::NotFound.into()), false),
            (sqlx::Error::PoolClosed, false),
            (sqlx::Error::Protocol("protocol".into()), false),
            (sqlx::Error::Tls("certificate".into()), false),
            (sqlx::Error::Decode("invalid value".into()), false),
        ] {
            let arc = Arc::new(driver);
            let shared = orm_err(DbErr::Conn(RuntimeErr::SqlxError(Arc::clone(&arc))));
            assert_eq!(shared.is_retryable_db_error(), retryable);
            assert!(matches!(shared, DbError::Driver(_)));
            let owned = orm_err(DbErr::Exec(RuntimeErr::SqlxError(arc)));
            assert_eq!(owned.is_retryable_db_error(), retryable);
        }
        for (acquire_err, retryable) in [
            (sea_orm::ConnAcquireErr::Timeout, true),
            (sea_orm::ConnAcquireErr::ConnectionClosed, false),
        ] {
            assert_eq!(
                orm_err(DbErr::ConnectionAcquire(acquire_err)).is_retryable_db_error(),
                retryable
            );
        }
    }
}
