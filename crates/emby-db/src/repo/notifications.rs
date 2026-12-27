//! Persistence for Emby-compatible notification / webhook subscriptions.

use chrono::Utc;
use emby_core::error::AppResult;
use sea_orm::{
    ActiveValue::{NotSet, Set},
    ColumnTrait, EntityTrait, QueryFilter, QueryOrder,
    sea_query::{Expr, OnConflict},
};
use serde_json::Value as JsonValue;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::user_notifications::{ActiveModel, Column, Entity as UserNotifications, Model},
    models::UserNotificationRow,
    orm::{orm_db, orm_err},
};

#[derive(Debug, Clone)]
pub struct UpsertUserNotification {
    pub id: Uuid,
    pub notifier_key: String,
    pub friendly_name: String,
    pub enabled: bool,
    pub user_id: Option<Uuid>,
    pub user_ids: Vec<Uuid>,
    pub device_ids: Vec<String>,
    pub library_ids: Vec<i64>,
    pub event_ids: Vec<String>,
    pub is_self_notification: bool,
    pub group_items: bool,
    pub options: JsonValue,
    pub custom_headers: JsonValue,
}

fn model_to_row(m: Model) -> UserNotificationRow {
    UserNotificationRow {
        id: m.id,
        notifier_key: m.notifier_key,
        friendly_name: m.friendly_name,
        enabled: m.enabled,
        user_id: m.user_id,
        user_ids: m.user_ids,
        device_ids: m.device_ids,
        library_ids: m.library_ids,
        event_ids: m.event_ids,
        is_self_notification: m.is_self_notification,
        group_items: m.group_items,
        options: m.options,
        custom_headers: m.custom_headers,
        created_at: m.created_at.with_timezone(&Utc),
        updated_at: m.updated_at.with_timezone(&Utc),
    }
}

pub async fn list_all(pool: &PgPool) -> AppResult<Vec<UserNotificationRow>> {
    let rows = UserNotifications::find()
        .order_by_asc(Column::CreatedAt)
        .order_by_asc(Column::Id)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

pub async fn list_by_user(pool: &PgPool, user_id: Uuid) -> AppResult<Vec<UserNotificationRow>> {
    let rows = UserNotifications::find()
        .filter(Column::UserId.eq(user_id))
        .order_by_asc(Column::CreatedAt)
        .order_by_asc(Column::Id)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

pub async fn list_enabled_webhooks(pool: &PgPool) -> AppResult<Vec<UserNotificationRow>> {
    let rows = UserNotifications::find()
        .filter(Column::NotifierKey.eq("webhooks"))
        .filter(Column::Enabled.eq(true))
        .order_by_asc(Column::CreatedAt)
        .order_by_asc(Column::Id)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

pub async fn get_by_id(pool: &PgPool, id: Uuid) -> AppResult<Option<UserNotificationRow>> {
    let row = UserNotifications::find_by_id(id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

pub async fn upsert(
    pool: &PgPool,
    entry: &UpsertUserNotification,
) -> AppResult<UserNotificationRow> {
    let model = ActiveModel {
        id: Set(entry.id),
        notifier_key: Set(entry.notifier_key.clone()),
        friendly_name: Set(entry.friendly_name.clone()),
        enabled: Set(entry.enabled),
        user_id: Set(entry.user_id),
        user_ids: Set(entry.user_ids.clone()),
        device_ids: Set(entry.device_ids.clone()),
        library_ids: Set(entry.library_ids.clone()),
        event_ids: Set(entry.event_ids.clone()),
        is_self_notification: Set(entry.is_self_notification),
        group_items: Set(entry.group_items),
        options: Set(entry.options.clone()),
        custom_headers: Set(entry.custom_headers.clone()),
        created_at: NotSet,
        updated_at: NotSet,
    };
    let saved = UserNotifications::insert(model)
        .on_conflict(
            OnConflict::column(Column::Id)
                .update_columns([
                    Column::NotifierKey,
                    Column::FriendlyName,
                    Column::Enabled,
                    Column::UserId,
                    Column::UserIds,
                    Column::DeviceIds,
                    Column::LibraryIds,
                    Column::EventIds,
                    Column::IsSelfNotification,
                    Column::GroupItems,
                    Column::Options,
                    Column::CustomHeaders,
                ])
                .value(Column::UpdatedAt, Expr::current_timestamp())
                .to_owned(),
        )
        .exec_with_returning(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(model_to_row(saved))
}

pub async fn delete(pool: &PgPool, id: Uuid) -> AppResult<bool> {
    let res = UserNotifications::delete_many()
        .filter(Column::Id.eq(id))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(res.rows_affected > 0)
}
