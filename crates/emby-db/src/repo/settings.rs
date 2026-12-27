//! Repository for `server_settings` table.
//! Key-value store for runtime-configurable server settings.

use std::collections::HashMap;

use emby_core::error::AppResult;
use sea_orm::{
    ActiveValue::{NotSet, Set},
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QuerySelect, TransactionTrait,
    sea_query::{Expr, OnConflict},
};
use sqlx::PgPool;

use crate::{
    DbTransaction,
    entities::server_settings::{ActiveModel, Column, Entity as ServerSettings},
    orm::{orm_db, orm_err},
};

/// Get a single setting value by key.
pub async fn get(pool: &PgPool, key: &str) -> AppResult<Option<String>> {
    let db = orm_db(pool);
    ServerSettings::find_by_id(key)
        .select_only()
        .column(Column::Value)
        .into_tuple::<String>()
        .one(&db)
        .await
        .map_err(orm_err)
}

/// Read a single setting value under a `FOR UPDATE` row lock inside an active
/// `emby-db` transaction.
pub(crate) async fn get_locked_on(
    tx: &sea_orm::DatabaseTransaction,
    key: &str,
) -> AppResult<Option<String>> {
    ServerSettings::find_by_id(key)
        .select_only()
        .column(Column::Value)
        .lock_exclusive()
        .into_tuple::<String>()
        .one(tx)
        .await
        .map_err(orm_err)
}

pub(crate) async fn delete_on<C: ConnectionTrait>(conn: &C, key: &str) -> AppResult<()> {
    ServerSettings::delete_many()
        .filter(Column::Key.eq(key))
        .exec(conn)
        .await
        .map_err(orm_err)?;
    Ok(())
}

/// Get all settings as a HashMap.
pub async fn get_all(pool: &PgPool) -> AppResult<HashMap<String, String>> {
    let db = orm_db(pool);
    let rows = ServerSettings::find()
        .select_only()
        .columns([Column::Key, Column::Value])
        .into_tuple::<(String, String)>()
        .all(&db)
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().collect())
}

pub(crate) async fn set_on<C: ConnectionTrait>(conn: &C, key: &str, value: &str) -> AppResult<()> {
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
                .to_owned(),
        )
        .exec(conn)
        .await
        .map_err(orm_err)?;
    Ok(())
}

/// Upsert a single setting.
pub async fn set(pool: &PgPool, key: &str, value: &str) -> AppResult<()> {
    set_on(&orm_db(pool), key, value).await
}

/// Upsert a single setting inside an opaque [`DbTransaction`].
pub async fn set_tx(tx: &DbTransaction, key: &str, value: &str) -> AppResult<()> {
    set_on(tx.conn(), key, value).await
}

/// Atomically upsert (`Some(value)`) and/or delete (`None`) settings in a
/// single database transaction.
pub async fn apply_batch(pool: &PgPool, updates: &[(&str, Option<&str>)]) -> AppResult<()> {
    if updates.is_empty() {
        return Ok(());
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    for &(key, value) in updates {
        if let Some(value) = value {
            set_on(&tx, key, value).await?;
        } else {
            delete_on(&tx, key).await?;
        }
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}
