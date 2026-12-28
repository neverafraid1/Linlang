//! Repository for `devices` table.

use std::collections::HashMap;

use crate::error::DbResult;
use chrono::Utc;
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, EntityTrait, Order, PaginatorTrait, QueryFilter, QueryOrder, QuerySelect,
    TransactionTrait,
    sea_query::{Expr, NullOrdering, OnConflict},
};
use serde_json::Value as JsonValue;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::devices::{ActiveModel, Column, Entity as Devices, Model},
    models::DeviceRow,
    orm::{col_eq_any, orm_db, orm_err},
};

fn model_to_row(m: Model) -> DeviceRow {
    DeviceRow {
        internal_id: m.internal_id,
        id: m.id,
        name: m.name,
        custom_name: m.custom_name,
        app_name: m.app_name,
        app_version: m.app_version,
        last_user_id: m.last_user_id,
        last_user_name: m.last_user_name,
        date_last_activity: m.date_last_activity.map(|dt| dt.with_timezone(&Utc)),
        is_disabled: m.is_disabled,
        options: m.options,
    }
}

/// Look up a device by its client-reported string ID, falling back to its
/// numeric `internal_id` when the identifier parses as an integer.
pub async fn find_by_identifier(pool: &PgPool, identifier: &str) -> DbResult<Option<DeviceRow>> {
    let db = orm_db(pool);
    if let Some(reported) = Devices::find_by_id(identifier)
        .one(&db)
        .await
        .map_err(orm_err)?
    {
        return Ok(Some(model_to_row(reported)));
    }

    let Ok(internal_id) = identifier.trim().parse::<i64>() else {
        return Ok(None);
    };
    let row = Devices::find()
        .filter(Column::InternalId.eq(internal_id))
        .one(&db)
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

pub async fn count_all(pool: &PgPool) -> DbResult<i64> {
    let count = Devices::find()
        .count(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(count as i64)
}

pub async fn list_page(pool: &PgPool, offset: i64, limit: i64) -> DbResult<Vec<DeviceRow>> {
    let rows = Devices::find()
        .order_by_with_nulls(Column::DateLastActivity, Order::Desc, NullOrdering::Last)
        .order_by_desc(Column::InternalId)
        .offset(Some(offset.max(0) as u64))
        .limit(Some(limit.max(0) as u64))
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

pub async fn delete_with_sessions(pool: &PgPool, reported_device_id: &str) -> DbResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    super::locks::lock_id_exists(
        &tx,
        Devices,
        Column::Id,
        reported_device_id.to_owned(),
        sea_orm::sea_query::LockType::Update,
    )
    .await?;
    super::sessions::delete_for_device_tx(&tx, reported_device_id).await?;
    Devices::delete_many()
        .filter(Column::Id.eq(reported_device_id))
        .exec(&tx)
        .await
        .map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

pub async fn update_custom_name(
    pool: &PgPool,
    reported_device_id: &str,
    custom_name: Option<&str>,
) -> DbResult<()> {
    Devices::update_many()
        .col_expr(Column::CustomName, Expr::val(custom_name))
        .filter(Column::Id.eq(reported_device_id))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn internal_id_by_reported_id(
    pool: &PgPool,
    reported_device_id: &str,
) -> DbResult<Option<i64>> {
    Devices::find_by_id(reported_device_id)
        .select_only()
        .column(Column::InternalId)
        .into_tuple::<i64>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn internal_ids_by_reported_ids(
    pool: &PgPool,
    reported_device_ids: &[String],
) -> DbResult<HashMap<String, i64>> {
    if reported_device_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = Devices::find()
        .select_only()
        .columns([Column::Id, Column::InternalId])
        .filter(col_eq_any(Column::Id, reported_device_ids.to_vec()))
        .into_tuple::<(String, i64)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().collect())
}

pub async fn is_disabled(pool: &PgPool, device_id: &str) -> DbResult<bool> {
    let disabled = Devices::find_by_id(device_id)
        .select_only()
        .column(Column::IsDisabled)
        .into_tuple::<bool>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?
        .unwrap_or(false);
    Ok(disabled)
}

#[allow(clippy::too_many_arguments)]
pub async fn upsert_session_device(
    pool: &PgPool,
    device_id: &str,
    device_name: Option<&str>,
    app_name: Option<&str>,
    app_version: Option<&str>,
    last_user_id: Option<Uuid>,
    last_user_name: Option<&str>,
    options: &JsonValue,
    update_identity: bool,
    update_options: bool,
) -> DbResult<()> {
    upsert_session_device_on(
        &orm_db(pool),
        device_id,
        device_name,
        app_name,
        app_version,
        last_user_id,
        last_user_name,
        options,
        update_identity,
        update_options,
    )
    .await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn upsert_session_device_on(
    conn: &impl sea_orm::ConnectionTrait,
    device_id: &str,
    device_name: Option<&str>,
    app_name: Option<&str>,
    app_version: Option<&str>,
    last_user_id: Option<Uuid>,
    last_user_name: Option<&str>,
    options: &JsonValue,
    update_identity: bool,
    update_options: bool,
) -> DbResult<Model> {
    let model = ActiveModel {
        id: Set(device_id.to_owned()),
        name: Set(device_name.map(str::to_owned)),
        app_name: Set(app_name.map(str::to_owned)),
        app_version: Set(app_version.map(str::to_owned)),
        last_user_id: Set(last_user_id),
        last_user_name: Set(last_user_name.map(str::to_owned)),
        date_last_activity: Set(Some(Utc::now().fixed_offset())),
        is_disabled: Set(false),
        options: Set(options.clone()),
        ..Default::default()
    };

    let mut conflict = OnConflict::column(Column::Id);
    if update_identity {
        conflict
            .value(
                Column::Name,
                Expr::cust("COALESCE(EXCLUDED.name, devices.name)"),
            )
            .value(
                Column::AppName,
                Expr::cust("COALESCE(EXCLUDED.app_name, devices.app_name)"),
            )
            .value(
                Column::AppVersion,
                Expr::cust("COALESCE(EXCLUDED.app_version, devices.app_version)"),
            );
    }
    conflict
        .value(
            Column::LastUserId,
            Expr::cust("COALESCE(EXCLUDED.last_user_id, devices.last_user_id)"),
        )
        .value(
            Column::LastUserName,
            Expr::cust("COALESCE(EXCLUDED.last_user_name, devices.last_user_name)"),
        )
        .value(Column::DateLastActivity, Expr::current_timestamp());
    if update_options {
        conflict.value(
            Column::Options,
            Expr::cust("devices.options || EXCLUDED.options"),
        );
    }

    Devices::insert(model)
        .on_conflict(conflict.to_owned())
        .exec_with_returning(conn)
        .await
        .map_err(orm_err)
}

#[cfg(test)]
mod tests {
    use sea_orm::Iden;

    use crate::entities::devices::Column;

    #[test]
    fn device_entity_exposes_persisted_internal_id_column() {
        assert_eq!(Column::InternalId.to_string(), "internal_id");
    }
}
