//! Persistence for Emby-compatible notification / webhook subscriptions.

use crate::error::{DbError, DbResult};
use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveValue::{NotSet, Set},
    ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    sea_query::{Expr, LockBehavior, LockType},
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
pub struct SaveUserNotification {
    pub id: Uuid,
    /// None creates a new ID. Edits must match the row used to resolve secrets.
    pub expected_updated_at: Option<DateTime<Utc>>,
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

pub async fn list_all(pool: &PgPool) -> DbResult<Vec<UserNotificationRow>> {
    let rows = UserNotifications::find()
        .order_by_asc(Column::CreatedAt)
        .order_by_asc(Column::Id)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

pub async fn list_by_user(pool: &PgPool, user_id: Uuid) -> DbResult<Vec<UserNotificationRow>> {
    let rows = UserNotifications::find()
        .filter(Column::UserId.eq(user_id))
        .order_by_asc(Column::CreatedAt)
        .order_by_asc(Column::Id)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

pub async fn list_enabled(pool: &PgPool) -> DbResult<Vec<UserNotificationRow>> {
    let rows = UserNotifications::find()
        .filter(Column::NotifierKey.is_in(["webhooks", "telegram"]))
        .filter(Column::Enabled.eq(true))
        .order_by_asc(Column::CreatedAt)
        .order_by_asc(Column::Id)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

pub async fn list_enabled_webhooks(pool: &PgPool) -> DbResult<Vec<UserNotificationRow>> {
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

pub async fn get_by_id(pool: &PgPool, id: Uuid) -> DbResult<Option<UserNotificationRow>> {
    let row = UserNotifications::find_by_id(id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

/// A plain MVCC read can still see the previous URL while a disconnected
/// writer is committing its edit or deletion. Probe only that destination
/// before taking a new snapshot. A concurrent commit yields 55P03.
pub async fn check_destination_settled(pool: &PgPool, id: Uuid) -> DbResult<()> {
    UserNotifications::find_by_id(id)
        .select_only()
        .column(Column::Id)
        .lock_with_behavior(LockType::Update, LockBehavior::Nowait)
        .into_tuple::<Uuid>()
        .one(&orm_db(pool))
        .await
        .map(|_| ())
        .map_err(orm_err)
}

/// A cascading deletion locks the parent even if no enabled destinations were
/// cached. Do not republish a pre-commit snapshot from a plain MVCC read.
pub async fn check_owner_settled(pool: &PgPool, owner: Uuid) -> DbResult<()> {
    use crate::entities::users::{Column, Entity as Users};
    Users::find_by_id(owner)
        .select_only()
        .column(Column::Id)
        .lock_with_behavior(LockType::Update, LockBehavior::Nowait)
        .into_tuple::<Uuid>()
        .one(&orm_db(pool))
        .await
        .map(|_| ())
        .map_err(orm_err)
}

pub async fn save(pool: &PgPool, entry: &SaveUserNotification) -> DbResult<UserNotificationRow> {
    let model = ActiveModel {
        id: NotSet,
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
    // Only issue COMMIT after the statement has acquired its row lock. A
    // lost statement response cannot commit later, past reconciliation.
    let tx = crate::begin_tx(pool).await?;
    let saved = if let Some(expected) = entry.expected_updated_at {
        UserNotifications::update_many()
            .filter(Column::Id.eq(entry.id))
            .filter(Column::UpdatedAt.eq(expected))
            .set(model)
            .col_expr(
                Column::UpdatedAt,
                Expr::cust("GREATEST(clock_timestamp(), updated_at + INTERVAL '1 microsecond')"),
            )
            .exec_with_returning(tx.conn())
            .await
            .map_err(orm_err)?
            .pop()
            .ok_or_else(|| DbError::Conflict("Webhook was changed or deleted".into()))?
    } else {
        UserNotifications::insert(ActiveModel {
            id: Set(entry.id),
            ..model
        })
        .exec_with_returning(tx.conn())
        .await
        .map_err(orm_err)?
    };
    tx.commit().await?;
    Ok(model_to_row(saved))
}

pub async fn delete(pool: &PgPool, id: Uuid) -> DbResult<bool> {
    let tx = crate::begin_tx(pool).await?;
    let res = UserNotifications::delete_many()
        .filter(Column::Id.eq(id))
        .exec(tx.conn())
        .await
        .map_err(orm_err)?;
    tx.commit().await?;
    Ok(res.rows_affected > 0)
}
