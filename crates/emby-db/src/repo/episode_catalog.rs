//! Persisted remote TV episode catalogues used for virtual Emby episodes.

use chrono::{DateTime, Utc};
use emby_core::error::AppResult;
use sea_orm::{
    ActiveValue::Set, ColumnTrait, DbBackend, DerivePartialModel, EntityTrait, FromQueryResult,
    QueryFilter, QueryOrder, QuerySelect, Statement, TransactionTrait,
    prelude::DateTimeWithTimeZone, sea_query::NullOrdering,
};
use sqlx::PgPool;

use super::{VisibilityPolicy, positional_policy_filter};
use crate::repo::pagination::{PagedResult, SortDirection};
use crate::{
    entities::{
        media_versions,
        remote_episode_catalog::{ActiveModel, Column, Entity as RemoteEpisodeCatalog},
    },
    orm::{col_eq_any, orm_db, orm_err},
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

#[derive(Debug, DerivePartialModel)]
#[sea_orm(entity = "RemoteEpisodeCatalog")]
struct RemoteEpisodeCatalogPartial {
    series_id: i64,
    provider: String,
    season_number: i32,
    episode_number: i32,
    name: Option<String>,
    overview: Option<String>,
    premiere_date: Option<DateTimeWithTimeZone>,
    production_year: Option<i32>,
}

impl From<RemoteEpisodeCatalogPartial> for RemoteEpisodeCatalogRow {
    fn from(p: RemoteEpisodeCatalogPartial) -> Self {
        Self {
            series_id: p.series_id,
            provider: p.provider,
            season_number: p.season_number,
            episode_number: p.episode_number,
            name: p.name,
            overview: p.overview,
            premiere_date: p.premiere_date.map(|dt| dt.with_timezone(&Utc)),
            production_year: p.production_year,
        }
    }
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
    premiere_date: Option<DateTimeWithTimeZone>,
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
) -> AppResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    // Tier 2a: lock parent Series `media_versions` row FOR SHARE BEFORE
    // deleting/inserting `remote_episode_catalog` so PostgreSQL's implicit FK
    // `KEY SHARE` check never inverts lock order against Series hierarchy merge.
    let series_exists = media_versions::Entity::find_by_id(series_id)
        .select_only()
        .column(media_versions::Column::Id)
        .lock_shared()
        .into_tuple::<i64>()
        .one(&tx)
        .await
        .map_err(orm_err)?;
    if series_exists.is_none() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(());
    }

    RemoteEpisodeCatalog::delete_many()
        .filter(Column::SeriesId.eq(series_id))
        .exec(&tx)
        .await
        .map_err(orm_err)?;

    let now = Utc::now().fixed_offset();
    // A full catalogue can contain hundreds of episodes. Keep replacement
    // atomic while avoiding one database round trip per episode.
    for chunk in entries.chunks(1_000) {
        let models: Vec<ActiveModel> = chunk
            .iter()
            .map(|entry| ActiveModel {
                series_id: Set(series_id),
                provider: Set(provider.to_owned()),
                season_number: Set(entry.season_number),
                episode_number: Set(entry.episode_number),
                name: Set(entry.name.clone()),
                overview: Set(entry.overview.clone()),
                premiere_date: Set(entry.premiere_date.map(|dt| dt.fixed_offset())),
                production_year: Set(entry.production_year),
                updated_at: Set(now),
            })
            .collect();
        RemoteEpisodeCatalog::insert_many(models)
            .exec(&tx)
            .await
            .map_err(orm_err)?;
    }

    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

pub async fn get_for_series_ids(
    pool: &PgPool,
    series_ids: &[i64],
) -> AppResult<Vec<RemoteEpisodeCatalogRow>> {
    if series_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = RemoteEpisodeCatalog::find()
        .filter(col_eq_any(Column::SeriesId, series_ids.to_vec()))
        .order_by_with_nulls(
            Column::PremiereDate,
            SortDirection::Ascending.sea_order(),
            NullOrdering::Last,
        )
        .order_by_asc(Column::SeasonNumber)
        .order_by_asc(Column::EpisodeNumber)
        .into_partial_model::<RemoteEpisodeCatalogPartial>()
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
) -> AppResult<PagedResult<VirtualEpisode>> {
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
               SELECT remote.series_id, remote.season_number, remote.episode_number,
                      remote.premiere_date, series.id AS entity_id
               FROM remote_episode_catalog remote
               JOIN media_versions version ON version.id = remote.series_id
               JOIN media_entities series ON series.id = version.entity_id
               WHERE series.type = 'Series' AND series.library_id = ANY($1)
                 AND ($2::bigint IS NULL OR remote.series_id = $2)
                 AND ({visibility})
                 AND remote.premiere_date {comparison} NOW()
                 AND NOT EXISTS (
                     SELECT 1 FROM media_entities episode
                     WHERE episode.type = 'Episode'
                       AND episode.series_id = remote.series_id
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
           LEFT JOIN remote_episode_catalog remote USING (series_id, season_number, episode_number)
           LEFT JOIN media_entities series ON series.id = page.entity_id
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
            limit.map(|n| n.max(0)).into(),
            start_index.max(0).into(),
        ],
    );
    let rows = VirtualEpisodeQueryRow::find_by_statement(stmt)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;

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
                    premiere_date: row.premiere_date.map(|dt| dt.with_timezone(&Utc)),
                    production_year: row.production_year,
                },
                series_name,
                series_image_tags,
            });
        }
    }
    Ok(PagedResult { items, total_count })
}
