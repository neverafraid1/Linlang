//! Repository for `server_settings` table.
//! Key-value store for runtime-configurable server settings.

use std::collections::HashMap;

use crate::error::DbResult;
use sea_orm::{
    ActiveValue::{NotSet, Set},
    ColumnTrait, ConnectionTrait, DbBackend, EntityTrait, ExprTrait, QueryFilter, QuerySelect,
    Statement,
    sea_query::{Expr, OnConflict},
};
use sqlx::PgPool;

use crate::{
    DbTransaction,
    entities::server_settings::{ActiveModel, Column, Entity as ServerSettings},
    orm::{orm_db, orm_err},
};

/// Get a single setting value by key.
pub async fn get(pool: &PgPool, key: &str) -> DbResult<Option<String>> {
    get_on(&orm_db(pool), key).await
}

pub async fn get_tx(tx: &DbTransaction, key: &str) -> DbResult<Option<String>> {
    get_on(tx.conn(), key).await
}

async fn get_on(db: &impl ConnectionTrait, key: &str) -> DbResult<Option<String>> {
    ServerSettings::find_by_id(key)
        .select_only()
        .column(Column::Value)
        .into_tuple::<String>()
        .one(db)
        .await
        .map_err(orm_err)
}

/// Serialize a settings write and its lost-ack readback across connections.
/// Unlike a row lock this also covers the first insert, when there is no
/// visible row to lock. Take this before any row locks for the same scope.
pub async fn lock_publication_tx(tx: &DbTransaction, key: &str) -> DbResult<()> {
    super::lock_text_advisory_orm(tx.conn(), &format!("server_settings:{key}")).await
}

/// Lock an existing setting for a read/modify/write transaction.
pub async fn get_locked_tx(tx: &DbTransaction, key: &str) -> DbResult<Option<String>> {
    get_locked_on(tx.conn(), key).await
}

/// Read a single setting value under a `FOR UPDATE` row lock inside an active
/// `emby-db` transaction.
pub(crate) async fn get_locked_on(
    tx: &sea_orm::DatabaseTransaction,
    key: &str,
) -> DbResult<Option<String>> {
    ServerSettings::find_by_id(key)
        .select_only()
        .column(Column::Value)
        .lock_exclusive()
        .into_tuple::<String>()
        .one(tx)
        .await
        .map_err(orm_err)
}

pub(crate) async fn delete_on<C: ConnectionTrait>(conn: &C, key: &str) -> DbResult<()> {
    ServerSettings::delete_many()
        .filter(Column::Key.eq(key))
        .exec(conn)
        .await
        .map_err(orm_err)?;
    Ok(())
}

/// Get all settings as a HashMap.
pub async fn get_all(pool: &PgPool) -> DbResult<HashMap<String, String>> {
    read_values(&orm_db(pool), ServerSettings::find()).await
}

/// Fetch just the requested settings in one consistent database snapshot.
pub async fn get_values(pool: &PgPool, keys: &[&str]) -> DbResult<HashMap<String, String>> {
    read_values(&orm_db(pool), values_query(keys)).await
}

pub async fn get_values_tx(tx: &DbTransaction, keys: &[&str]) -> DbResult<HashMap<String, String>> {
    read_values(tx.conn(), values_query(keys)).await
}

fn values_query(keys: &[&str]) -> sea_orm::Select<ServerSettings> {
    ServerSettings::find().filter(Column::Key.is_in(keys.iter().copied()))
}

async fn read_values(
    db: &impl ConnectionTrait,
    query: sea_orm::Select<ServerSettings>,
) -> DbResult<HashMap<String, String>> {
    let rows = query
        .select_only()
        .columns([Column::Key, Column::Value])
        .into_tuple::<(String, String)>()
        .all(db)
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().collect())
}

pub(crate) async fn set_on<C: ConnectionTrait>(conn: &C, key: &str, value: &str) -> DbResult<()> {
    let model = ActiveModel {
        key: Set(key.to_owned()),
        value: Set(value.to_owned()),
        updated_at: NotSet,
    };
    ServerSettings::insert(model)
        .on_conflict(
            OnConflict::column(Column::Key)
                .update_column(Column::Value)
                .value(Column::UpdatedAt, Expr::current_timestamp())
                .action_and_where(
                    Expr::col((ServerSettings, Column::Value)).ne(Expr::cust("EXCLUDED.value")),
                )
                .to_owned(),
        )
        .exec_without_returning(conn)
        .await
        .map_err(orm_err)?;
    Ok(())
}

/// Seed a setting shared by concurrent writers before its first row lock.
pub async fn insert_if_absent(pool: &PgPool, key: &str, value: &str) -> DbResult<bool> {
    let inserted = ServerSettings::insert(ActiveModel {
        key: Set(key.to_owned()),
        value: Set(value.to_owned()),
        updated_at: NotSet,
    })
    .on_conflict(OnConflict::column(Column::Key).do_nothing().to_owned())
    .exec_without_returning(&orm_db(pool))
    .await
    .map_err(orm_err)?;
    Ok(inserted == 1)
}

/// Lock the current row through validation and write-back. Returning no
/// replacement leaves the row untouched. Callers serialize first-time inserts.
pub async fn update_locked<T, E: From<crate::DbError>>(
    pool: &PgPool,
    key: &str,
    edit: impl FnOnce(Option<&str>) -> Result<(Option<String>, T), E>,
) -> Result<T, E> {
    apply_batch_with_edit(pool, &[], key, edit).await
}

/// Read and edit one setting under its row lock, committing the other settings
/// in the same transaction. Callers serialize first-time inserts.
pub async fn apply_batch_with_edit<T, E: From<crate::DbError>>(
    pool: &PgPool,
    updates: &[(&str, Option<&str>)],
    key: &str,
    edit: impl FnOnce(Option<&str>) -> Result<(Option<String>, T), E>,
) -> Result<T, E> {
    let tx = crate::begin_tx(pool).await?;
    let current = get_locked_tx(&tx, key).await?;
    let (replacement, result) = edit(current.as_deref())?;
    if let Some(raw) = replacement {
        set_tx(&tx, key, &raw).await?;
    }
    apply_batch_on(tx.conn(), updates).await?;
    tx.commit().await?;
    Ok(result)
}

/// Upsert a single setting.
pub async fn set(pool: &PgPool, key: &str, value: &str) -> DbResult<()> {
    set_on(&orm_db(pool), key, value).await
}

/// Upsert a single setting inside an opaque [`DbTransaction`].
pub async fn set_tx(tx: &DbTransaction, key: &str, value: &str) -> DbResult<()> {
    set_on(tx.conn(), key, value).await
}

/// Apply only the supplied keys. A null value deletes a key, while an empty
/// string remains stored. The last occurrence of a duplicate key wins.
pub async fn apply_batch(pool: &PgPool, updates: &[(&str, Option<&str>)]) -> DbResult<()> {
    apply_batch_on(&orm_db(pool), updates).await
}

/// Include a settings patch in a larger, caller-owned transaction.
pub async fn apply_batch_tx(tx: &DbTransaction, updates: &[(&str, Option<&str>)]) -> DbResult<()> {
    apply_batch_on(tx.conn(), updates).await
}

async fn apply_batch_on(
    db: &impl ConnectionTrait,
    updates: &[(&str, Option<&str>)],
) -> DbResult<()> {
    match updates {
        [] => return Ok(()),
        [(key, Some(value))] => return set_on(db, key, value).await,
        [(key, None)] => return delete_on(db, key).await,
        _ => {}
    }
    let patch: serde_json::Map<_, _> = updates
        .iter()
        .map(|&(key, value)| (key.to_owned(), serde_json::Value::from(value)))
        .collect();
    // arch-guard: allow-raw-sql(PG data-modifying CTE applies disjoint deletes and upserts in one atomic statement)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH patch AS (SELECT key, value FROM jsonb_each_text($1)),
                removed AS (
                    DELETE FROM server_settings s USING patch p
                     WHERE s.key = p.key AND p.value IS NULL
                )
           INSERT INTO server_settings (key, value)
           SELECT key, value FROM patch WHERE value IS NOT NULL ORDER BY key
           ON CONFLICT (key) DO UPDATE
               SET value = EXCLUDED.value, updated_at = CURRENT_TIMESTAMP
             WHERE server_settings.value <> EXCLUDED.value"#,
        [serde_json::Value::Object(patch).into()],
    );
    db.execute_raw(stmt).await.map_err(orm_err)?;
    Ok(())
}
