//! Encapsulated SeaORM 2.0 runtime bridge over the shared `sqlx::PgPool`.
//!
//! `sea-orm` stays strictly internal to `emby-db`: upstream crates pass `&PgPool`
//! or the opaque [`DbTransaction`] handle and receive [`AppResult<T>`].

use std::sync::Arc;

use chrono::{DateTime, Utc};
use emby_core::error::{AppError, AppResult};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend, DbErr,
    ExprTrait, RuntimeErr, SqlxPostgresConnector, Statement, TransactionTrait,
    sea_query::{Alias, Expr, extension::postgres::PgFunc},
};
use sqlx::PgPool;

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

/// Maps a [`sea_orm::DbErr`] into [`AppError`] while preserving `RowNotFound`
/// and PostgreSQL SQLSTATE codes even when `Arc<sqlx::Error>` has multiple owners.
pub(crate) fn orm_err(err: DbErr) -> AppError {
    match err {
        DbErr::RecordNotFound(_) => AppError::DatabaseError(sqlx::Error::RowNotFound),
        DbErr::Exec(RuntimeErr::SqlxError(arc))
        | DbErr::Query(RuntimeErr::SqlxError(arc))
        | DbErr::Conn(RuntimeErr::SqlxError(arc)) => match Arc::try_unwrap(arc) {
            Ok(sqlx_err) => AppError::DatabaseError(sqlx_err),
            Err(shared) => {
                if matches!(*shared, sqlx::Error::RowNotFound) {
                    AppError::DatabaseError(sqlx::Error::RowNotFound)
                } else {
                    let code = shared
                        .as_database_error()
                        .and_then(|db_err| db_err.code().map(|c| c.into_owned()));
                    AppError::OrmDatabaseError {
                        code,
                        message: shared.to_string(),
                    }
                }
            }
        },
        other => AppError::OrmDatabaseError {
            code: None,
            message: other.to_string(),
        },
    }
}

/// Opaque transaction handle for atomic multi-repository operations across
/// workspace crates without leaking `sea_orm`, `sqlx::Transaction`, or raw SQL
/// execution capabilities outside `emby-db`.
pub struct DbTransaction(pub(crate) DatabaseTransaction);

/// Begins a new PostgreSQL transaction on the shared [`PgPool`].
pub async fn begin_tx(pool: &PgPool) -> AppResult<DbTransaction> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    Ok(DbTransaction(tx))
}

impl DbTransaction {
    #[inline]
    pub(crate) fn conn(&self) -> &DatabaseTransaction {
        &self.0
    }

    /// Identifies this transaction's PostgreSQL session for lock-barrier tests.
    #[doc(hidden)]
    pub async fn backend_pid(&self) -> AppResult<i32> {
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
    pub async fn commit(self) -> AppResult<()> {
        self.0.commit().await.map_err(orm_err)
    }

    /// Explicitly rolls back the transaction (dropping without `commit` also
    /// rolls back on connection return).
    pub async fn rollback(self) -> AppResult<()> {
        self.0.rollback().await.map_err(orm_err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orm_err_preserves_row_not_found_and_sqlx_database_error() {
        let not_found = orm_err(sea_orm::DbErr::RecordNotFound("missing".into()));
        assert!(not_found.is_db_not_found());

        let wrapped = sea_orm::DbErr::Query(sea_orm::RuntimeErr::SqlxError(std::sync::Arc::new(
            sqlx::Error::PoolClosed,
        )));
        assert!(matches!(
            orm_err(wrapped),
            emby_core::error::AppError::DatabaseError(sqlx::Error::PoolClosed)
        ));

        let row_not_found_arc = std::sync::Arc::new(sqlx::Error::RowNotFound);
        let _clone_nf = std::sync::Arc::clone(&row_not_found_arc);
        let shared_nf = orm_err(sea_orm::DbErr::Query(sea_orm::RuntimeErr::SqlxError(
            row_not_found_arc,
        )));
        assert!(shared_nf.is_db_not_found());

        let arc = std::sync::Arc::new(sqlx::Error::PoolTimedOut);
        let _clone = std::sync::Arc::clone(&arc);
        let shared = orm_err(sea_orm::DbErr::Exec(sea_orm::RuntimeErr::SqlxError(arc)));
        assert!(matches!(
            shared,
            emby_core::error::AppError::OrmDatabaseError { code: None, .. }
        ));
    }
}
