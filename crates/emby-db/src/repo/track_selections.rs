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
    orm::{col_eq_any, fetch_optional_value, fetch_rows, orm_db, orm_err},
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

/// One selection event may change both tracks. An episode and its show
/// share the same changes and timestamp.
pub struct TrackSelectionWrite {
    pub user_id: Uuid,
    pub version_id: i64,
    pub series_id: Option<i64>,
    pub audio: Option<Value>,
    pub subtitle: Option<Value>,
}

impl TrackSelectionWrite {
    pub async fn save(&self, pool: &PgPool) -> DbResult<()> {
        if self.audio.is_none() && self.subtitle.is_none() {
            return Ok(());
        }
        let db = orm_db(pool);
        if let Some(sid) = self.series_id {
            let tx = db.begin().await.map_err(orm_err)?;
            super::user_data_key::lock_version_entity_ids_orm(&tx, &[self.version_id, sid]).await?;
            self.write(&tx).await?;
            tx.commit().await.map_err(orm_err)
        } else {
            self.write(&db).await
        }
    }

    pub(super) async fn write(&self, db: &impl sea_orm::ConnectionTrait) -> DbResult<()> {
        let changes = [
            ("audio", self.audio.as_ref()),
            ("subtitle", self.subtitle.as_ref()),
        ]
        .into_iter()
        .filter_map(|(kind, value)| value.map(|v| (kind, v)));
        let now = Utc::now().fixed_offset();
        if let Some(sid) = self.series_id {
            let owner = fetch_optional_value::<i64>(db, &series_for_item(self.version_id, sid))
                .await?
                .ok_or_else(|| DbError::Conflict("Track selection series changed".into()))?;
            series::Entity::insert_many(changes.clone().map(|(kind, value)| series::ActiveModel {
                user_id: Set(self.user_id),
                series_entity_id: Set(owner),
                track_type: Set(kind.to_owned()),
                selection: Set(value.clone()),
                updated_at: Set(now),
                ..Default::default()
            }))
            .on_conflict(
                OnConflict::columns([Show::UserId, Show::SeriesEntityId, Show::TrackType])
                    .update_columns([Show::Selection, Show::UpdatedAt])
                    .action_and_where(
                        Expr::col((series::Entity, Show::Selection))
                            .ne(Expr::col(("excluded", Show::Selection))),
                    )
                    .to_owned(),
            )
            .exec_without_returning(db)
            .await
            .map_err(orm_err)?;
        }
        files::Entity::insert_many(changes.map(|(kind, value)| files::ActiveModel {
            user_id: Set(self.user_id),
            version_id: Set(self.version_id),
            track_type: Set(kind.to_owned()),
            selection: Set(value.clone()),
            updated_at: Set(now),
        }))
        .on_conflict(
            OnConflict::columns([File::UserId, File::VersionId, File::TrackType])
                .update_columns([File::Selection, File::UpdatedAt])
                .action_and_where(
                    Expr::col((files::Entity, File::Selection))
                        .ne(Expr::col(("excluded", File::Selection))),
                )
                .to_owned(),
        )
        .exec_without_returning(db)
        .await
        .map_err(orm_err)?;
        Ok(())
    }
}

/// All versions belong to the same item and therefore the same series.
pub async fn get_for_playback(
    pool: &PgPool,
    user_id: Uuid,
    versions: &[i64],
    series_id: Option<i64>,
) -> DbResult<Vec<UserTrackSelectionRow>> {
    let Some(&item_id) = versions.first() else {
        return Ok(Vec::new());
    };
    let mut query = Query::select();
    query
        .expr_as(Expr::val("item"), "scope_type")
        .expr_as(Expr::col(File::VersionId), "scope_id")
        .columns([File::TrackType, File::Selection, File::UpdatedAt])
        .from(files::Entity)
        .and_where(File::UserId.eq(user_id))
        .and_where(col_eq_any(File::VersionId, versions.to_vec()));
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
