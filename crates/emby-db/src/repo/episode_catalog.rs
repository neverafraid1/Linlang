//! Persisted remote TV episode catalogues used for virtual Emby episodes.

use crate::error::DbResult;
use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveValue::Set, ColumnTrait, DbBackend, EntityTrait, FromQueryResult, JoinType, QueryFilter,
    QueryOrder, QuerySelect, RelationTrait, Statement, TransactionTrait, sea_query::NullOrdering,
};
use sqlx::PgPool;

use super::{VisibilityPolicy, positional_policy_filter};
use crate::repo::pagination::{PagedResult, SortDirection};
use crate::{
    entities::{
        media_entities as items, media_entity_provider_ids as bindings,
        remote_episode_catalog::{ActiveModel, Column, Entity as RemoteEpisodeCatalog},
    },
    orm::{col_eq_any, fetch_all, orm_db, orm_err},
};

#[derive(Debug, Clone)]
pub struct RemoteEpisodeCatalogEntry {
    pub season_number: i32,
    pub episode_number: i32,
    pub name: Option<String>,
    pub overview: Option<String>,
    pub premiere_date: Option<DateTime<Utc>>,
    pub production_year: Option<i32>,
}

query_result! {
    #[derive(Debug, Clone)]
    pub struct RemoteEpisodeCatalogRow {
        pub series_id: i64,
        pub provider: String,
        pub season_number: i32,
        pub episode_number: i32,
        pub name: Option<String>,
        pub overview: Option<String>,
        pub premiere_date: Option<DateTime<Utc>>,
        pub production_year: Option<i32>,
    }

    #[derive(Debug, FromQueryResult)]
    struct RemoteEpisodeCatalogPartial;
}

#[derive(Debug, Clone, Copy)]
pub enum VirtualEpisodeKind {
    Missing,
    Upcoming,
}

pub struct VirtualEpisode {
    pub episode: RemoteEpisodeCatalogRow,
    pub series_name: String,
    pub series_image_tags: serde_json::Value,
}

#[derive(Debug, FromQueryResult)]
struct VirtualEpisodeQueryRow {
    total_count: i64,
    series_id: Option<i64>,
    provider: Option<String>,
    season_number: Option<i32>,
    episode_number: Option<i32>,
    name: Option<String>,
    overview: Option<String>,
    premiere_date: Option<DateTime<Utc>>,
    production_year: Option<i32>,
    series_name: Option<String>,
    series_image_tags: Option<serde_json::Value>,
}

/// Atomically replace one series' catalogue after a provider completed a
/// successful full lookup. Callers deliberately do not invoke this for a
/// failed lookup, preserving the last usable remote catalogue.
pub async fn replace_series_catalog(
    pool: &PgPool,
    series_id: i64,
    provider: &str,
    entries: &[RemoteEpisodeCatalogEntry],
) -> DbResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let entity = super::items::lock_item_for_edit(&tx, series_id).await?;
    if items::Entity::find_by_id(entity)
        .select_only()
        .column(items::Column::Id)
        .filter(items::Column::Type.eq("Series"))
        .into_tuple::<i64>()
        .one(&tx)
        .await
        .map_err(orm_err)?
        .is_none()
    {
        return Err(crate::DbError::ValidationError("Expected a series".into()));
    }
    replace_locked(&tx, entity, provider, entries).await?;
    tx.commit().await.map_err(orm_err)
}

/// A provider response can arrive after a manual lock, re-identification or
/// merge. Validate the binding after acquiring the series row, before clearing it.
pub async fn publish_scraped_catalog(
    pool: &PgPool,
    series_entity_id: i64,
    provider: &str,
    provider_key: &str,
    external_id: &str,
    entries: &[RemoteEpisodeCatalogEntry],
) -> DbResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let target = items::Entity::find_by_id(series_entity_id)
        .select_only()
        .column(items::Column::Id)
        .filter(items::Column::Type.eq("Series"))
        .filter(items::Column::IsLocked.eq(false))
        .filter(items::Column::PrimaryVersionId.is_not_null())
        .lock_exclusive()
        .into_tuple::<i64>()
        .one(&tx)
        .await
        .map_err(orm_err)?;
    if target.is_none()
        || bindings::Entity::find()
            .select_only()
            .column(bindings::Column::EntityId)
            .filter(bindings::Column::EntityId.eq(series_entity_id))
            .filter(bindings::Column::Provider.eq(provider_key.to_ascii_lowercase()))
            .filter(bindings::Column::ExternalId.eq(external_id.trim().to_owned()))
            .into_tuple::<i64>()
            .one(&tx)
            .await
            .map_err(orm_err)?
            .is_none()
    {
        return Err(crate::DbError::Conflict(
            "Series changed during episode lookup".into(),
        ));
    }
    replace_locked(&tx, series_entity_id, provider, entries).await?;
    tx.commit().await.map_err(orm_err)
}

async fn replace_locked(
    tx: &sea_orm::DatabaseTransaction,
    series_entity_id: i64,
    provider: &str,
    entries: &[RemoteEpisodeCatalogEntry],
) -> DbResult<()> {
    RemoteEpisodeCatalog::delete_many()
        .filter(Column::SeriesEntityId.eq(series_entity_id))
        .exec(tx)
        .await
        .map_err(orm_err)?;

    let now = Utc::now().fixed_offset();
    // A full catalogue can contain hundreds of episodes. Keep replacement
    // atomic while avoiding one database round trip per episode.
    for chunk in entries.chunks(1_000) {
        let models: Vec<ActiveModel> = chunk
            .iter()
            .map(|entry| ActiveModel {
                series_entity_id: Set(series_entity_id),
                provider: Set(provider.to_owned()),
                season_number: Set(entry.season_number),
                episode_number: Set(entry.episode_number),
                name: Set(entry.name.clone()),
                overview: Set(entry.overview.clone()),
                premiere_date: Set(entry.premiere_date.map(|dt| dt.fixed_offset())),
                production_year: Set(entry.production_year),
                updated_at: Set(now),
                ..Default::default()
            })
            .collect();
        RemoteEpisodeCatalog::insert_many(models)
            .exec(tx)
            .await
            .map_err(orm_err)?;
    }

    Ok(())
}

pub async fn get_for_series_ids(
    pool: &PgPool,
    series_ids: &[i64],
) -> DbResult<Vec<RemoteEpisodeCatalogRow>> {
    if series_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = RemoteEpisodeCatalog::find()
        .join(
            JoinType::InnerJoin,
            crate::entities::remote_episode_catalog::Relation::MediaEntities.def(),
        )
        .column_as(items::Column::PrimaryVersionId, "series_id")
        .filter(col_eq_any(
            items::Column::PrimaryVersionId,
            series_ids.to_vec(),
        ))
        .order_by_with_nulls(
            Column::PremiereDate,
            SortDirection::Ascending.sea_order(),
            NullOrdering::Last,
        )
        .order_by_asc(Column::SeasonNumber)
        .order_by_asc(Column::EpisodeNumber)
        .into_model::<RemoteEpisodeCatalogPartial>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(Into::into).collect())
}

/// Count and page narrow catalogue keys in one snapshot. The left join keeps
/// the count available even when the requested page is empty.
pub async fn virtual_episode_page(
    pool: &PgPool,
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    series_id: Option<i64>,
    kind: VirtualEpisodeKind,
    start_index: i64,
    limit: Option<i64>,
) -> DbResult<PagedResult<VirtualEpisode>> {
    let (tags, visibility) = positional_policy_filter(
        "series",
        3,
        policy.blocked_tags,
        policy.tag_blocking_mode_inclusive,
    );
    let comparison = match kind {
        VirtualEpisodeKind::Missing => "<=",
        VirtualEpisodeKind::Upcoming => ">",
    };
    let sql = format!(
        r#"WITH candidates AS (
               SELECT series.primary_version_id AS series_id, remote.season_number, remote.episode_number,
                      remote.premiere_date, series.id AS entity_id
               FROM remote_episode_catalog remote
               JOIN media_entities series ON series.id = remote.series_entity_id
               WHERE series.type = 'Series' AND series.library_id = ANY($1)
                 AND series.primary_version_id IS NOT NULL AND ($2::bigint IS NULL OR series.primary_version_id = $2)
                 AND ({visibility})
                 AND remote.premiere_date {comparison} NOW()
                 AND NOT EXISTS (
                     SELECT 1 FROM catalog_entries episode
                     WHERE episode.type = 'Episode'
                       AND episode.series_entity_id = remote.series_entity_id AND episode.primary_version_id IS NOT NULL
                       AND episode.parent_index_number = remote.season_number
                       AND episode.index_number = remote.episode_number
                 )
           ), page AS (
               SELECT * FROM candidates
               ORDER BY premiere_date, series_id, season_number, episode_number
               LIMIT $6 OFFSET $7
           )
           SELECT totals.total_count, page.series_id, page.season_number, page.episode_number,
                  page.premiere_date, remote.provider, remote.name, remote.overview,
                  remote.production_year, series.name AS series_name,
                  series.image_tags AS series_image_tags
           FROM (SELECT COUNT(*) AS total_count FROM candidates) totals
           LEFT JOIN page ON TRUE
           LEFT JOIN remote_episode_catalog remote ON remote.series_entity_id = page.entity_id AND remote.season_number = page.season_number AND remote.episode_number = page.episode_number
           LEFT JOIN catalog_entries series ON series.id = page.entity_id
           ORDER BY page.premiere_date, page.series_id, page.season_number, page.episode_number"#
    );
    // arch-guard: allow-raw-sql(single-snapshot CTE count-plus-page LEFT JOIN ON TRUE virtual episode query)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        [
            visible_library_ids.to_vec().into(),
            series_id.into(),
            policy.parental_rating_limit.into(),
            tags.into(),
            policy.tag_blocking_mode_inclusive.into(),
            limit.map(|n| Ord::max(n, 0)).into(),
            Ord::max(start_index, 0).into(),
        ],
    );
    let rows = fetch_all::<VirtualEpisodeQueryRow>(&orm_db(pool), stmt).await?;

    let mut items = Vec::with_capacity(rows.len());
    let mut total_count = 0;
    for row in rows {
        total_count = row.total_count;
        if let (
            Some(row_series_id),
            Some(provider),
            Some(season_number),
            Some(episode_number),
            Some(series_name),
            Some(series_image_tags),
        ) = (
            row.series_id,
            row.provider,
            row.season_number,
            row.episode_number,
            row.series_name,
            row.series_image_tags,
        ) {
            items.push(VirtualEpisode {
                episode: RemoteEpisodeCatalogRow {
                    series_id: row_series_id,
                    provider,
                    season_number,
                    episode_number,
                    name: row.name,
                    overview: row.overview,
                    premiere_date: row.premiere_date,
                    production_year: row.production_year,
                },
                series_name,
                series_image_tags,
            });
        }
    }
    Ok(PagedResult { items, total_count })
}
