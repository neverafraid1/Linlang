//! Encapsulated SeaORM 2.0 runtime bridge over the shared `sqlx::PgPool`.
//!
//! `sea-orm` stays strictly internal to `emby-db`: upstream crates pass `&PgPool`
//! or the opaque [`DbTransaction`] handle and receive [`AppResult<T>`].

use std::sync::Arc;

use emby_core::error::{AppError, AppResult};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbErr, ExprTrait,
    RuntimeErr, SqlxPostgresConnector, TransactionTrait,
    sea_query::{Expr, extension::postgres::PgFunc},
};
use sqlx::PgPool;

/// Builds a typed PostgreSQL `column = ANY($1)` expression that preserves
/// constant 1-parameter prepared-statement cache arity across variable-length slices.
#[inline]
pub(crate) fn col_eq_any<C, V>(col: C, values: V) -> Expr
where
    C: ColumnTrait,
    V: Into<Expr>,
{
    ExprTrait::eq(Expr::col((col.entity_name(), col)), PgFunc::any(values))
}

/// Builds a typed PostgreSQL `column <> ALL($1)` expression for excluding a slice of IDs.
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

/// Maps a [`sea_orm::DbErr`] into [`AppError`] while preserving underlying
/// `sqlx::Error` variants (`RowNotFound`, SQLSTATE `DatabaseError`) whenever
/// the inner `Arc<sqlx::Error>` is uniquely owned.
pub(crate) fn orm_err(err: DbErr) -> AppError {
    match err {
        DbErr::RecordNotFound(_) => AppError::DatabaseError(sqlx::Error::RowNotFound),
        DbErr::Exec(RuntimeErr::SqlxError(arc))
        | DbErr::Query(RuntimeErr::SqlxError(arc))
        | DbErr::Conn(RuntimeErr::SqlxError(arc)) => match Arc::try_unwrap(arc) {
            Ok(sqlx_err) => AppError::DatabaseError(sqlx_err),
            Err(shared) => AppError::OrmDatabaseError(shared.to_string()),
        },
        other => AppError::OrmDatabaseError(other.to_string()),
    }
}

/// Opaque transaction handle for atomic multi-repository operations across
/// workspace crates without leaking `sea_orm` or `sqlx::Transaction` types.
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

    /// Commits the transaction.
    pub async fn commit(self) -> AppResult<()> {
        self.0.commit().await.map_err(orm_err)
    }

    /// Explicitly rolls back the transaction (dropping without `commit` also
    /// rolls back on connection return).
    pub async fn rollback(self) -> AppResult<()> {
        self.0.rollback().await.map_err(orm_err)
    }

    /// Executes an unprepared SQL statement on this transaction (intended for
    /// integration-test lock barriers and explicit DDL helpers).
    pub async fn execute_unprepared(&self, sql: &str) -> AppResult<u64> {
        // arch-guard: allow-raw-sql(explicit unprepared SQL helper on opaque DbTransaction)
        let res = self.0.execute_unprepared(sql).await.map_err(orm_err)?;
        Ok(res.rows_affected())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orm_err_preserves_row_not_found_and_sqlx_database_error() {
        let not_found = orm_err(sea_orm::DbErr::RecordNotFound("missing".into()));
        assert!(matches!(
            not_found,
            emby_core::error::AppError::DatabaseError(sqlx::Error::RowNotFound)
        ));

        let wrapped = sea_orm::DbErr::Query(sea_orm::RuntimeErr::SqlxError(std::sync::Arc::new(
            sqlx::Error::PoolClosed,
        )));
        assert!(matches!(
            orm_err(wrapped),
            emby_core::error::AppError::DatabaseError(sqlx::Error::PoolClosed)
        ));

        let arc = std::sync::Arc::new(sqlx::Error::PoolTimedOut);
        let _clone = std::sync::Arc::clone(&arc);
        let shared = orm_err(sea_orm::DbErr::Exec(sea_orm::RuntimeErr::SqlxError(arc)));
        assert!(matches!(
            shared,
            emby_core::error::AppError::OrmDatabaseError(_)
        ));
    }
}
