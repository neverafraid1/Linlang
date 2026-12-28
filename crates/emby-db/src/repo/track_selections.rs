//! A file preference follows its version. A show preference follows the
//! series item across changes of representative version.

use crate::{
    DbError, DbResult, PgPool,
    entities::{
        media_entities::Column as Item,
        media_versions::{Column as Version, Entity as Versions},
        user_series_track_selections::{self as series, Column as Show},
        user_track_selections::{self as files, Column as File},
    },
    orm::{fetch_optional_value, fetch_rows, orm_db, orm_err},
    projections::media_item::Catalog,
};
use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, EntityTrait, ExprTrait, FromQueryResult, QueryFilter, TransactionTrait,
    sea_query::{Expr, OnConflict, Query, SelectStatement, UnionType},
};
use serde_json::Value;
use uuid::Uuid;

query_result! {
#[derive(Debug, Clone)]
pub struct UserTrackSelectionRow {
    pub scope_type: String,
    pub scope_id: i64,
    pub track_type: String,
    pub selection: Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(FromQueryResult)]
struct Selection;
}

fn series_for_item(item_id: i64, series_id: i64) -> SelectStatement {
    Query::select()
        .column(("item", Catalog::SeriesEntityId))
        .from_as(Catalog::Table, "item")
        .inner_join(
            Versions,
            Expr::col(("item", Item::Id)).equals((Versions, Version::EntityId)),
        )
        .and_where(Version::Id.eq(item_id))
        .and_where(Expr::col(("item", Catalog::SeriesId)).eq(series_id))
        .take()
}

pub async fn upsert_for_item_and_series(
    pool: &PgPool,
    user_id: Uuid,
    item_id: i64,
    series_id: Option<i64>,
    track_type: &str,
    selection: &Value,
) -> DbResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let now = Utc::now().fixed_offset();
    if let Some(sid) = series_id {
        super::user_data_key::lock_version_entity_ids_orm(&tx, &[item_id, sid]).await?;
        let owner = fetch_optional_value::<i64>(&tx, &series_for_item(item_id, sid))
            .await?
            .ok_or_else(|| DbError::Conflict("Track selection series changed".into()))?;
        series::Entity::insert(series::ActiveModel {
            user_id: Set(user_id),
            series_entity_id: Set(owner),
            track_type: Set(track_type.to_owned()),
            selection: Set(selection.clone()),
            updated_at: Set(now),
            ..Default::default()
        })
        .on_conflict(
            OnConflict::columns([Show::UserId, Show::SeriesEntityId, Show::TrackType])
                .update_columns([Show::Selection, Show::UpdatedAt])
                .to_owned(),
        )
        .exec_without_returning(&tx)
        .await
        .map_err(orm_err)?;
    }
    files::Entity::insert(files::ActiveModel {
        user_id: Set(user_id),
        version_id: Set(item_id),
        track_type: Set(track_type.to_owned()),
        selection: Set(selection.clone()),
        updated_at: Set(now),
    })
    .on_conflict(
        OnConflict::columns([File::UserId, File::VersionId, File::TrackType])
            .update_columns([File::Selection, File::UpdatedAt])
            .to_owned(),
    )
    .exec_without_returning(&tx)
    .await
    .map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)
}

pub async fn get_for_playback(
    pool: &PgPool,
    user_id: Uuid,
    item_id: i64,
    series_id: Option<i64>,
) -> DbResult<Vec<UserTrackSelectionRow>> {
    let mut query = Query::select();
    query
        .expr_as(Expr::val("item"), "scope_type")
        .expr_as(Expr::col(File::VersionId), "scope_id")
        .columns([File::TrackType, File::Selection, File::UpdatedAt])
        .from(files::Entity)
        .and_where(File::UserId.eq(user_id))
        .and_where(File::VersionId.eq(item_id));
    if let Some(sid) = series_id {
        let show = Query::select()
            .expr(Expr::val("series"))
            .expr(Expr::val(sid))
            .columns([Show::TrackType, Show::Selection, Show::UpdatedAt])
            .from(series::Entity)
            .and_where(Show::UserId.eq(user_id))
            .and_where(Show::SeriesEntityId.in_subquery(series_for_item(item_id, sid)))
            .take();
        query.union(UnionType::All, show);
    }
    Ok(fetch_rows::<Selection>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

pub async fn delete_for_user(
    pool: &PgPool,
    user_id: Uuid,
    track_type: Option<&str>,
) -> DbResult<u64> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let mut shows = series::Entity::delete_many().filter(Show::UserId.eq(user_id));
    let mut items = files::Entity::delete_many().filter(File::UserId.eq(user_id));
    if let Some(kind) = track_type {
        shows = shows.filter(Show::TrackType.eq(kind));
        items = items.filter(File::TrackType.eq(kind));
    }
    let total = shows.exec(&tx).await.map_err(orm_err)?.rows_affected
        + items.exec(&tx).await.map_err(orm_err)?.rows_affected;
    tx.commit().await.map_err(orm_err)?;
    Ok(total)
}
