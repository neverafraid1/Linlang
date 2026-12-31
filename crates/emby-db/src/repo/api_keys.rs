//! Repository for `api_keys` table.

use crate::error::DbResult;
use chrono::Utc;
use sea_orm::{
    ActiveValue::Set, ColumnTrait, Condition, EntityTrait, PaginatorTrait, QueryFilter, QueryOrder,
    QuerySelect, sea_query::Expr,
};
use sqlx::PgPool;

use crate::{
    entities::api_keys::{ActiveModel, Column, Entity as ApiKeys, Model},
    models::ApiKeyRow,
    orm::{orm_db, orm_err},
};

fn model_to_row(m: Model) -> ApiKeyRow {
    ApiKeyRow {
        id: m.id,
        key: m.key,
        name: m.name,
        user_id: m.user_id,
        created_at: m.created_at.with_timezone(&Utc),
        last_used_at: m.last_used_at.map(|dt| dt.with_timezone(&Utc)),
        app_version: m.app_version,
        reported_device_id: m.reported_device_id,
        device_id: m.device_id,
        device_name: m.device_name,
        ip_address: m.ip_address,
    }
}

pub async fn count_all(pool: &PgPool) -> DbResult<i64> {
    let count = ApiKeys::find()
        .count(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(count as i64)
}

pub async fn list_page(pool: &PgPool, offset: i64, limit: i64) -> DbResult<Vec<ApiKeyRow>> {
    let rows = ApiKeys::find()
        .order_by_asc(Column::Id)
        .offset(Some(offset.max(0) as u64))
        .limit(Some(limit.max(0) as u64))
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

#[allow(clippy::too_many_arguments)]
pub async fn insert(
    pool: &PgPool,
    key: &str,
    name: &str,
    app_version: &str,
    reported_device_id: &str,
    device_id: i64,
    device_name: &str,
    ip_address: &str,
) -> DbResult<()> {
    let model = ActiveModel {
        key: Set(key.to_owned()),
        name: Set(name.to_owned()),
        user_id: Set(None),
        last_used_at: Set(None),
        app_version: Set(app_version.to_owned()),
        reported_device_id: Set(Some(reported_device_id.to_owned())),
        device_id: Set(Some(device_id)),
        device_name: Set(Some(device_name.to_owned())),
        ip_address: Set(ip_address.to_owned()),
        ..Default::default()
    };
    ApiKeys::insert(model)
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn delete_by_key(pool: &PgPool, key: &str) -> DbResult<u64> {
    let res = ApiKeys::delete_many()
        .filter(Column::Key.eq(key))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(res.rows_affected)
}

/// Lock the API key row and its dependent `sessions` rows in canonical
/// parent -> child (`sessions ORDER BY id ASC`) order, delete the key
/// (cascading its sessions), and return the deleted session IDs.
/// Returns `Ok(None)` if the key did not exist.
pub async fn delete_by_key_tx(
    tx: &crate::DbTransaction,
    key: &str,
) -> DbResult<Option<Vec<String>>> {
    let conn = tx.conn();
    let Some(key_id) = ApiKeys::find_by_id(key)
        .select_only()
        .column(Column::Id)
        .lock_exclusive()
        .into_tuple::<i64>()
        .one(conn)
        .await
        .map_err(orm_err)?
    else {
        return Ok(None);
    };
    let session_ids = crate::entities::sessions::Entity::find()
        .select_only()
        .column(crate::entities::sessions::Column::Id)
        .filter(crate::entities::sessions::Column::ApiKeyId.eq(key_id))
        .order_by_asc(crate::entities::sessions::Column::Id)
        .lock_exclusive()
        .into_tuple::<String>()
        .all(conn)
        .await
        .map_err(orm_err)?;
    let deleted = ApiKeys::delete_many()
        .filter(Column::Id.eq(key_id))
        .filter(Column::Key.eq(key))
        .exec(conn)
        .await
        .map_err(orm_err)?;
    if deleted.rows_affected == 0 {
        return Ok(None);
    }
    Ok(Some(session_ids))
}

/// The Emby route accepts either the token or the numeric ID. Resolve a
/// numeric reference before deletion so cache eviction has the real token
/// even if the database connection fails during commit.
pub async fn token_for_revocation(pool: &PgPool, reference: &str) -> DbResult<Option<String>> {
    let Ok(id) = reference.parse::<i64>() else {
        return Ok(Some(reference.to_owned()));
    };
    let mut keys = ApiKeys::find()
        .select_only()
        .column(Column::Key)
        .filter(
            Condition::any()
                .add(Column::Id.eq(id))
                .add(Column::Key.eq(reference)),
        )
        .into_tuple::<String>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    if keys.len() > 1 {
        return Err(crate::DbError::Conflict(
            "Ambiguous API key reference".into(),
        ));
    }
    Ok(keys.pop())
}

pub async fn get_by_key(pool: &PgPool, key: &str) -> DbResult<Option<ApiKeyRow>> {
    let row = ApiKeys::find_by_id(key)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

pub async fn touch_last_used(pool: &PgPool, key: &ApiKeyRow) -> DbResult<bool> {
    let updated = ApiKeys::update_many()
        .col_expr(Column::LastUsedAt, Expr::current_timestamp())
        .filter(Column::Id.eq(key.id))
        .filter(Column::Key.eq(&key.key))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(updated.rows_affected == 1)
}
