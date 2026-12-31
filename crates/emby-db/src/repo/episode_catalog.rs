//! Persisted remote TV episode catalogues used for virtual Emby episodes.

use crate::error::DbResult;
use chrono::{DateTime, Utc};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbBackend, EntityTrait, FromQueryResult, JoinType, QueryFilter,
    QueryOrder, QuerySelect, RelationTrait, Statement, TransactionTrait,
    sea_query::{NullOrdering, PostgresQueryBuilder},
};
use sqlx::PgPool;

use super::{VisibilityPolicy, items::ItemQuery, positional_policy_filter};
use crate::repo::pagination::{PagedResult, SortDirection};
use crate::{
    entities::{
        media_entities as items, media_entity_provider_ids as bindings,
        remote_episode_catalog::{Column, Entity as RemoteEpisodeCatalog},
    },
    orm::{col_eq_any, orm_db, orm_err},
};

#[derive(Debug, Clone, serde::Serialize)]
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

query_result! {
    #[derive(Debug)]
    pub struct VirtualEpisode {
        pub series_id: i64,
        pub series_name: String,
        pub season_number: i32,
        pub episode_number: i32,
        pub name: Option<String>,
        pub overview: Option<String>,
        pub premiere_date: DateTime<Utc>,
        pub production_year: Option<i32>,
        pub series_primary_tag: Option<String>,
        pub series_thumb_tag: Option<String>,
    }

    #[derive(Debug, FromQueryResult)]
    struct VirtualEpisodePartial;
}

pub const MAX_VIRTUAL_EPISODE_LIMIT: i64 = 2_000;

pub struct VirtualEpisodeQuery {
    pub series_id: Option<i64>,
    pub kind: VirtualEpisodeKind,
    pub start_index: i64,
    pub limit: Option<i64>,
    pub include_total: bool,
    pub primary_image: bool,
    pub thumb_image: bool,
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
    if entries
        .iter()
        .any(|entry| entry.season_number < 0 || entry.episode_number <= 0)
    {
        return Err(crate::DbError::ValidationError(
            "Invalid episode coordinates".into(),
        ));
    }
    // Duplicate coordinates cannot specify a complete catalogue, even if
    // both happen to match an unchanged row and MERGE would skip both.
    let mut positions = std::collections::HashSet::with_capacity(entries.len());
    if entries
        .iter()
        .any(|entry| !positions.insert((entry.season_number, entry.episode_number)))
    {
        return Err(crate::DbError::ValidationError(
            "Duplicate episode coordinates".into(),
        ));
    }
    // The series lock serializes publishers. Restrict removal to that series
    // and match by episode coordinates, independent of provider result order.
    let incoming = serde_json::to_value(entries)
        .map_err(|err| crate::DbError::ValidationError(err.to_string()))?;
    // arch-guard: allow-raw-sql(Share one typed recordset between scoped pruning and PostgreSQL MERGE without locking unchanged episodes)
    let statement = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH incoming AS MATERIALIZED (
              SELECT * FROM jsonb_to_recordset($3::jsonb) AS entry(
                season_number int, episode_number int, name text, overview text,
                premiere_date timestamptz, production_year int)
           ), removed AS (
              DELETE FROM remote_episode_catalog old
               WHERE old.series_entity_id = $1
                 AND NOT EXISTS (SELECT FROM incoming i
                    WHERE (i.season_number, i.episode_number) = (old.season_number, old.episode_number))
           )
           MERGE INTO remote_episode_catalog c USING incoming i
           ON c.series_entity_id = $1 AND c.season_number = i.season_number
              AND c.episode_number = i.episode_number
           WHEN MATCHED AND
              (c.provider, c.name, c.overview, c.premiere_date, c.production_year)
              IS DISTINCT FROM ($2::text, i.name, i.overview, i.premiere_date, i.production_year)
           THEN UPDATE SET provider = $2, name = i.name, overview = i.overview,
                premiere_date = i.premiere_date, production_year = i.production_year, updated_at = now()
           WHEN NOT MATCHED THEN INSERT (series_entity_id, provider, season_number, episode_number,
                name, overview, premiere_date, production_year)
           VALUES ($1, $2, i.season_number, i.episode_number, i.name, i.overview,
                   i.premiere_date, i.production_year)"#,
        [
            series_entity_id.into(),
            provider.to_owned().into(),
            incoming.into(),
        ],
    );
    tx.execute_raw(statement).await.map_err(orm_err)?;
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

#[derive(Clone, Copy)]
enum SeriesScope<'a> {
    All,
    Ids(&'a [i64]),
    VirtualRule(&'a ItemQuery),
}

fn build_virtual_episode_page_statement(
    visible_library_ids: &[i64],
    scope: SeriesScope<'_>,
    policy: VisibilityPolicy<'_>,
    query: &VirtualEpisodeQuery,
) -> Statement {
    let (tags, visibility) = positional_policy_filter(
        "series",
        3,
        policy.blocked_tags,
        policy.tag_blocking_mode_inclusive,
        policy.block_unrated,
    );
    let comparison = match query.kind {
        VirtualEpisodeKind::Missing => "<=",
        VirtualEpisodeKind::Upcoming => ">",
    };
    // With counting off the keys have just one consumer, so the planner can
    // push the page limit down. Only requested image slots reach the index.
    let totals = if query.include_total {
        "SELECT COUNT(*) AS total_count FROM candidates"
    } else {
        "SELECT 0::bigint AS total_count"
    };
    let primary = if query.primary_image {
        "(SELECT tag FROM images WHERE entity_id = series.id AND image_type = 'Primary' AND image_index = 0)"
    } else {
        "NULL::text"
    };
    let thumb = if query.thumb_image {
        "(SELECT tag FROM images WHERE entity_id = series.id AND image_type = 'Thumb' AND image_index = 0)"
    } else {
        "NULL::text"
    };
    let mut values: Vec<sea_orm::Value> = vec![
        visible_library_ids.to_vec().into(),
        query.series_id.into(),
        policy.parental_rating_limit.into(),
        tags.into(),
        policy.tag_blocking_mode_inclusive.into(),
        query
            .limit
            .map(|n| n.clamp(0, MAX_VIRTUAL_EPISODE_LIMIT))
            .into(),
        Ord::max(query.start_index, 0).into(),
    ];
    let series_scope_sql = match scope {
        SeriesScope::All => String::new(),
        SeriesScope::Ids(ids) => {
            values.push(ids.to_vec().into());
            format!("AND series.id = ANY(${})", values.len())
        }
        SeriesScope::VirtualRule(rule_query) => {
            let (sub_sql, sub_vals) = rule_query
                .unbounded_virtual_entity_subquery()
                .build(PostgresQueryBuilder);
            let shifted = ItemQuery::shift_pg_placeholders(&sub_sql, values.len());
            values.extend(sub_vals);
            format!("AND series.id IN ({shifted})")
        }
    };
    let sql = format!(
        r#"WITH candidates AS (
               SELECT series.primary_version_id AS series_id, remote.season_number, remote.episode_number,
                      remote.premiere_date, series.id AS entity_id
               FROM remote_episode_catalog remote
               JOIN media_entities series ON series.id = remote.series_entity_id
               WHERE series.type = 'Series' AND series.library_id = ANY($1)
                 AND series.primary_version_id IS NOT NULL AND ($2::bigint IS NULL OR series.primary_version_id = $2)
                 {series_scope_sql}
                 AND ({visibility})
                 AND remote.premiere_date {comparison} NOW()
                 AND NOT EXISTS (
                     SELECT 1 FROM tv_folder_scope scope
                     JOIN catalog_entries episode ON episode.tv_parent_id = scope.parent_entity_id
                     WHERE scope.folder_type = 'Series' AND scope.folder_id = series.primary_version_id
                       AND episode.type = 'Episode' AND episode.primary_version_id IS NOT NULL
                       AND episode.parent_index_number = remote.season_number
                       AND remote.episode_number BETWEEN episode.index_number
                           AND COALESCE(episode.index_number_end, episode.index_number)
                 )
           ), page AS (
               SELECT * FROM candidates
               ORDER BY premiere_date, series_id, season_number, episode_number
               LIMIT $6 OFFSET $7
           ), page_series AS MATERIALIZED (
               SELECT series.id, series.name, {primary} AS series_primary_tag, {thumb} AS series_thumb_tag
               FROM media_entities series
               WHERE series.id IN (SELECT entity_id FROM page)
           )
           SELECT totals.total_count, page.series_id, page.season_number, page.episode_number,
                  page.premiere_date, remote.name, remote.overview,
                  remote.production_year, series.name AS series_name,
                  series.series_primary_tag, series.series_thumb_tag
           FROM ({totals}) totals
           LEFT JOIN page ON TRUE
           LEFT JOIN remote_episode_catalog remote ON remote.series_entity_id = page.entity_id AND remote.season_number = page.season_number AND remote.episode_number = page.episode_number
           LEFT JOIN page_series series ON series.id = page.entity_id
           ORDER BY page.premiere_date, page.series_id, page.season_number, page.episode_number"#
    );
    // arch-guard: allow-raw-sql(single-snapshot CTE count-plus-page LEFT JOIN ON TRUE virtual episode query)
    Statement::from_sql_and_values(DbBackend::Postgres, sql, values)
}

async fn virtual_episode_page_with_scope(
    pool: &PgPool,
    visible_library_ids: &[i64],
    scope: SeriesScope<'_>,
    policy: VisibilityPolicy<'_>,
    query: VirtualEpisodeQuery,
) -> DbResult<PagedResult<VirtualEpisode>> {
    let empty_scope = match scope {
        SeriesScope::All => false,
        SeriesScope::Ids(ids) => ids.is_empty(),
        SeriesScope::VirtualRule(rule_query) => rule_query.force_empty,
    };
    if visible_library_ids.is_empty()
        || empty_scope
        || (!query.include_total && query.limit.is_some_and(|n| n <= 0))
    {
        return Ok(PagedResult {
            items: Vec::new(),
            total_count: 0,
        });
    }
    let stmt = build_virtual_episode_page_statement(visible_library_ids, scope, policy, &query);
    let rows = orm_db(pool).query_all_raw(stmt).await.map_err(orm_err)?;
    let total_count = rows
        .first()
        .ok_or_else(|| crate::DbError::InternalError("Missing virtual episode totals".into()))?
        .try_get("", "total_count")
        .map_err(orm_err)?;
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        if row
            .try_get::<Option<i64>>("", "series_id")
            .map_err(orm_err)?
            .is_some()
        {
            items.push(
                VirtualEpisodePartial::from_query_result(&row, "")
                    .map_err(orm_err)?
                    .into(),
            );
        }
    }
    Ok(PagedResult { items, total_count })
}

/// Count and page narrow catalogue keys in one snapshot. The left join keeps
/// the count available even when the requested page is empty.
pub async fn virtual_episode_page(
    pool: &PgPool,
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    query: VirtualEpisodeQuery,
) -> DbResult<PagedResult<VirtualEpisode>> {
    virtual_episode_page_with_scope(pool, visible_library_ids, SeriesScope::All, policy, query)
        .await
}

/// Scoped variant constraining results to a materialized set of canonical
/// Series entity IDs (e.g. a bounded virtual library or external chart).
pub async fn virtual_episode_page_scoped(
    pool: &PgPool,
    visible_library_ids: &[i64],
    allowed_series_entity_ids: Option<&[i64]>,
    policy: VisibilityPolicy<'_>,
    query: VirtualEpisodeQuery,
) -> DbResult<PagedResult<VirtualEpisode>> {
    let scope = allowed_series_entity_ids.map_or(SeriesScope::All, SeriesScope::Ids);
    virtual_episode_page_with_scope(pool, visible_library_ids, scope, policy, query).await
}

/// Unbounded pure virtual-library variant that pushes Series membership into
/// PostgreSQL as a SQL semi-join instead of materializing Series IDs.
pub async fn virtual_episode_page_for_virtual_rule(
    pool: &PgPool,
    visible_library_ids: &[i64],
    rule_query: &ItemQuery,
    policy: VisibilityPolicy<'_>,
    query: VirtualEpisodeQuery,
) -> DbResult<PagedResult<VirtualEpisode>> {
    virtual_episode_page_with_scope(
        pool,
        visible_library_ids,
        SeriesScope::VirtualRule(rule_query),
        policy,
        query,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repo::items::VirtualLibraryQuery;

    #[test]
    fn virtual_episode_page_supports_all_ids_and_virtual_rule_semijoin_scopes() {
        let query = VirtualEpisodeQuery {
            series_id: None,
            kind: VirtualEpisodeKind::Upcoming,
            start_index: 0,
            limit: Some(25),
            include_total: true,
            primary_image: false,
            thumb_image: false,
        };
        let all = build_virtual_episode_page_statement(
            &[10],
            SeriesScope::All,
            VisibilityPolicy::default(),
            &query,
        );
        assert!(!all.sql.contains("series.id = ANY("));
        assert!(!all.sql.contains("AND series.id IN (SELECT"));

        let ids = build_virtual_episode_page_statement(
            &[10],
            SeriesScope::Ids(&[101, 102]),
            VisibilityPolicy::default(),
            &query,
        );
        assert!(ids.sql.contains("AND series.id = ANY($8)"), "{}", ids.sql);

        let rule_query = ItemQuery {
            library_ids: Some(vec![10]),
            item_type: Some("Series".into()),
            collapse_media_versions: true,
            virtual_rule: Some(VirtualLibraryQuery {
                min_production_year: Some(2024),
                ..Default::default()
            }),
            ..Default::default()
        };
        let pushed = build_virtual_episode_page_statement(
            &[10],
            SeriesScope::VirtualRule(&rule_query),
            VisibilityPolicy::default(),
            &query,
        );
        assert!(
            pushed.sql.contains("AND series.id IN (SELECT"),
            "{}",
            pushed.sql
        );
        assert!(pushed.sql.contains("$8"), "{}", pushed.sql);
        assert!(pushed.sql.contains("$9"), "{}", pushed.sql);
    }
}
