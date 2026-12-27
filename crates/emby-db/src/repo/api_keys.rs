//! Repository for `api_keys` table.

use chrono::Utc;
use emby_core::error::AppResult;
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, ConnectionTrait, EntityTrait, PaginatorTrait, QueryFilter, QueryOrder,
    QuerySelect,
    sea_query::{Expr, Query},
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

pub async fn count_all(pool: &PgPool) -> AppResult<i64> {
    let count = ApiKeys::find()
        .count(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(count as i64)
}

pub async fn list_page(pool: &PgPool, offset: i64, limit: i64) -> AppResult<Vec<ApiKeyRow>> {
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
) -> AppResult<()> {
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

pub async fn delete_by_key(pool: &PgPool, key: &str) -> AppResult<u64> {
    let res = ApiKeys::delete_many()
        .filter(Column::Key.eq(key))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(res.rows_affected)
}

pub async fn delete_by_id(pool: &PgPool, id: i64) -> AppResult<Vec<String>> {
    let delete = Query::delete()
        .from_table(ApiKeys)
        .and_where(Column::Id.eq(id))
        .returning_col(Column::Key)
        .take();
    orm_db(pool)
        .query_all(&delete)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_by_index(0).map_err(orm_err))
        .collect()
}

pub async fn get_by_key(pool: &PgPool, key: &str) -> AppResult<Option<ApiKeyRow>> {
    let row = ApiKeys::find_by_id(key)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

pub async fn touch_last_used(pool: &PgPool, key: &str) -> AppResult<()> {
    ApiKeys::update_many()
        .col_expr(Column::LastUsedAt, Expr::current_timestamp())
        .filter(Column::Key.eq(key))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}
