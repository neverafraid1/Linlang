//! Repository for `user_track_selections` table.
//! Stores per-user semantic audio/subtitle track memory scoped to item or series.

use chrono::{DateTime, Utc};
use emby_core::error::AppResult;
use sea_orm::{
    ActiveValue::Set, ColumnTrait, Condition, DerivePartialModel, EntityTrait, QueryFilter,
    prelude::DateTimeWithTimeZone, sea_query::OnConflict,
};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::user_track_selections::{ActiveModel, Column, Entity as UserTrackSelections},
    orm::{orm_db, orm_err},
};

#[derive(Debug, Clone)]
pub struct UserTrackSelectionRow {
    pub scope_type: String,
    pub scope_id: i64,
    pub track_type: String,
    pub selection: Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, DerivePartialModel)]
#[sea_orm(entity = "UserTrackSelections")]
struct TrackSelectionPartial {
    scope_type: String,
    scope_id: i64,
    track_type: String,
    selection: Value,
    updated_at: DateTimeWithTimeZone,
}

impl From<TrackSelectionPartial> for UserTrackSelectionRow {
    fn from(p: TrackSelectionPartial) -> Self {
        Self {
            scope_type: p.scope_type,
            scope_id: p.scope_id,
            track_type: p.track_type,
            selection: p.selection,
            updated_at: p.updated_at.with_timezone(&Utc),
        }
    }
}

/// Upserts a remembered track selection for the item scope and, when present,
/// its parent series scope in a single statement.
pub async fn upsert_for_item_and_series(
    pool: &PgPool,
    user_id: Uuid,
    item_id: i64,
    series_id: Option<i64>,
    track_type: &str,
    selection: &Value,
) -> AppResult<()> {
    let now = Utc::now().fixed_offset();
    let mut models = Vec::with_capacity(2);
    models.push(ActiveModel {
        user_id: Set(user_id),
        scope_type: Set("item".to_owned()),
        scope_id: Set(item_id),
        track_type: Set(track_type.to_owned()),
        selection: Set(selection.clone()),
        updated_at: Set(now),
    });
    if let Some(sid) = series_id {
        models.push(ActiveModel {
            user_id: Set(user_id),
            scope_type: Set("series".to_owned()),
            scope_id: Set(sid),
            track_type: Set(track_type.to_owned()),
            selection: Set(selection.clone()),
            updated_at: Set(now),
        });
    }

    UserTrackSelections::insert_many(models)
        .on_conflict(
            OnConflict::columns([
                Column::UserId,
                Column::ScopeType,
                Column::ScopeId,
                Column::TrackType,
            ])
            .update_columns([Column::Selection, Column::UpdatedAt])
            .to_owned(),
        )
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

/// Loads remembered audio and subtitle track selections for an item and
/// optionally its parent series.
pub async fn get_for_playback(
    pool: &PgPool,
    user_id: Uuid,
    item_id: i64,
    series_id: Option<i64>,
) -> AppResult<Vec<UserTrackSelectionRow>> {
    let item_cond = Condition::all()
        .add(Column::ScopeType.eq("item"))
        .add(Column::ScopeId.eq(item_id));
    let scope_cond = if let Some(sid) = series_id {
        Condition::any().add(item_cond).add(
            Condition::all()
                .add(Column::ScopeType.eq("series"))
                .add(Column::ScopeId.eq(sid)),
        )
    } else {
        item_cond
    };

    let rows = UserTrackSelections::find()
        .filter(Column::UserId.eq(user_id))
        .filter(scope_cond)
        .into_partial_model::<TrackSelectionPartial>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(Into::into).collect())
}

/// Deletes remembered track selections for a user, optionally restricted to a
/// specific track type (`"audio"` or `"subtitle"`).
pub async fn delete_for_user(
    pool: &PgPool,
    user_id: Uuid,
    track_type: Option<&str>,
) -> AppResult<u64> {
    let mut del = UserTrackSelections::delete_many().filter(Column::UserId.eq(user_id));
    if let Some(track_type) = track_type {
        del = del.filter(Column::TrackType.eq(track_type));
    }
    let res = del.exec(&orm_db(pool)).await.map_err(orm_err)?;
    Ok(res.rows_affected)
}
