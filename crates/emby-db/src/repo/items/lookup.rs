//! Direct item lookups, ancestor traversal, version-group reads, and scanner lookups.

use emby_core::error::AppResult;
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseConnection, DbBackend, ExprTrait,
    FromQueryResult, JoinType, Order, Statement, TryGetableMany,
    sea_query::{
        Alias, CaseStatement, Expr, Func, Query, SelectStatement,
        extension::postgres::{PgExpr, PgFunc},
    },
};
use serde_json::Value as JsonValue;
use sqlx::PgPool;
use std::collections::HashMap;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_entity_provider_ids::{Column as ProviderCol, Entity as Providers},
        media_versions::{Column as VerCol, Entity as MediaVersions},
    },
    models::MediaItemRow,
    orm::{col_eq_any, orm_db, orm_err},
    projections::media_item::{
        apply_media_item_projection, fetch_media_items_from_select,
        fetch_media_items_from_statement, media_item_select_list_sql,
    },
};

fn versions() -> SelectStatement {
    Query::select()
        .from(MediaVersions)
        .inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .to_owned()
}

fn primary_versions() -> SelectStatement {
    Query::select()
        .from(MediaEntities)
        .inner_join(
            MediaVersions,
            Expr::col((MediaVersions, VerCol::Id))
                .equals((MediaEntities, EntCol::PrimaryVersionId)),
        )
        .and_where(EntCol::PrimaryVersionId.is_not_null())
        .to_owned()
}

async fn fetch_items(
    db: &DatabaseConnection,
    select: &mut SelectStatement,
    lite: bool,
) -> AppResult<Vec<MediaItemRow>> {
    apply_media_item_projection(
        select,
        Alias::new("media_entities"),
        Alias::new("media_versions"),
        lite,
    );
    fetch_media_items_from_select(db, select, lite).await
}

async fn fetch_item(
    db: &DatabaseConnection,
    select: &mut SelectStatement,
    lite: bool,
) -> AppResult<Option<MediaItemRow>> {
    Ok(fetch_items(db, select.limit(1), lite).await?.pop())
}

async fn fetch_values<T: TryGetableMany>(
    db: &DatabaseConnection,
    query: &SelectStatement,
) -> AppResult<Vec<T>> {
    db.query_all(query)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_many_by_index().map_err(orm_err))
        .collect()
}

async fn fetch_rows<T: FromQueryResult>(
    db: &DatabaseConnection,
    query: &SelectStatement,
) -> AppResult<Vec<T>> {
    T::find_by_statement(DbBackend::Postgres.build(query))
        .all(db)
        .await
        .map_err(orm_err)
}

pub async fn get_by_id(pool: &PgPool, id: i64) -> AppResult<Option<MediaItemRow>> {
    get_by_id_projected(pool, id, false).await
}

pub async fn get_by_id_projected(
    pool: &PgPool,
    id: i64,
    lite: bool,
) -> AppResult<Option<MediaItemRow>> {
    fetch_item(&orm_db(pool), versions().and_where(VerCol::Id.eq(id)), lite).await
}

pub async fn entity_ids_for_versions(pool: &PgPool, ids: &[i64]) -> AppResult<HashMap<i64, i64>> {
    let query = Query::select()
        .columns([VerCol::Id, VerCol::EntityId])
        .from(MediaVersions)
        .and_where(col_eq_any(VerCol::Id, ids.to_vec()))
        .to_owned();
    Ok(fetch_values(&orm_db(pool), &query)
        .await?
        .into_iter()
        .collect())
}

pub struct CoverCandidate {
    pub id: i64,
    pub entity_id: i64,
    pub community_rating: Option<f32>,
    pub date_created: chrono::DateTime<chrono::Utc>,
    pub image_tags: JsonValue,
    pub backdrop_image_tags: JsonValue,
}

#[derive(FromQueryResult)]
struct CoverCandidateQueryRow {
    id: i64,
    entity_id: i64,
    community_rating: Option<f32>,
    date_created: chrono::DateTime<chrono::Utc>,
    image_tags: JsonValue,
    backdrop_image_tags: JsonValue,
}

impl From<CoverCandidateQueryRow> for CoverCandidate {
    fn from(row: CoverCandidateQueryRow) -> Self {
        Self {
            id: row.id,
            entity_id: row.entity_id,
            community_rating: row.community_rating,
            date_created: row.date_created,
            image_tags: row.image_tags,
            backdrop_image_tags: row.backdrop_image_tags,
        }
    }
}

pub async fn cover_candidates(pool: &PgPool, ids: &[i64]) -> AppResult<Vec<CoverCandidate>> {
    let mut query = versions();
    query
        .columns([VerCol::Id, VerCol::EntityId].map(|c| (MediaVersions, c)))
        .columns(
            [
                EntCol::CommunityRating,
                EntCol::DateCreated,
                EntCol::ImageTags,
                EntCol::BackdropImageTags,
            ]
            .map(|c| (MediaEntities, c)),
        )
        .and_where(col_eq_any(VerCol::Id, ids.to_vec()));
    Ok(fetch_rows::<CoverCandidateQueryRow>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

pub async fn get_by_ids(pool: &PgPool, ids: &[i64]) -> AppResult<Vec<MediaItemRow>> {
    get_by_ids_projected(pool, ids, false).await
}

pub async fn get_by_ids_projected(
    pool: &PgPool,
    ids: &[i64],
    lite: bool,
) -> AppResult<Vec<MediaItemRow>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    fetch_items(
        &orm_db(pool),
        versions().and_where(col_eq_any(VerCol::Id, ids.to_vec())),
        lite,
    )
    .await
}

/// Returns an item's parent chain from its immediate parent towards the root.
/// The recursive query preserves the API's bounded traversal semantics without
/// turning a deep breadcrumb request into one database round trip per level.
pub async fn get_ancestors(pool: &PgPool, id: i64) -> AppResult<Vec<MediaItemRow>> {
    let cols = media_item_select_list_sql("media_items", "version", false);
    // arch-guard: allow-raw-sql(Recursive ancestor CTE tracks the visited version IDs and traversal depth)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!(
            r#"WITH RECURSIVE ancestors(id, parent_id, depth, visited) AS (
            SELECT version.id, child.parent_id, 0, ARRAY[version.id]
              FROM media_versions version
              JOIN media_entities child ON child.id = version.entity_id
             WHERE version.id = $1
            UNION ALL
            SELECT parent_version.id, parent.parent_id, ancestors.depth + 1,
                   ancestors.visited || parent_version.id
              FROM ancestors
              JOIN media_versions parent_version ON parent_version.id = ancestors.parent_id
              JOIN media_entities parent ON parent.id = parent_version.entity_id
             WHERE ancestors.depth < 100
               AND NOT (parent_version.id = ANY(ancestors.visited))
        )
        SELECT {cols}
          FROM ancestors
          JOIN media_versions version ON version.id = ancestors.id
          JOIN media_entities media_items ON media_items.id = version.entity_id
         WHERE ancestors.depth > 0
         ORDER BY ancestors.depth"#
        ),
        [id.into()],
    );
    fetch_media_items_from_statement(&orm_db(pool), stmt, false).await
}

/// Fetch every physical version for the specified canonical entities. Movie
/// and episode playback groups both use this canonical boundary.
pub async fn get_by_entity_ids(pool: &PgPool, entity_ids: &[i64]) -> AppResult<Vec<MediaItemRow>> {
    if entity_ids.is_empty() {
        return Ok(Vec::new());
    }

    fetch_items(
        &orm_db(pool),
        versions()
            .and_where(col_eq_any(EntCol::Id, entity_ids.to_vec()))
            .order_by((MediaEntities, EntCol::Id), Order::Asc)
            .order_by((MediaVersions, VerCol::Id), Order::Asc),
        false,
    )
    .await
}

/// Fetch every physical version in the requested local presentation groups.
/// A presentation can share canonical metadata with another directory while
/// remaining a separate item in library browse results.
pub async fn get_by_presentation_ids(
    pool: &PgPool,
    presentation_ids: &[i64],
) -> AppResult<Vec<MediaItemRow>> {
    if presentation_ids.is_empty() {
        return Ok(Vec::new());
    }

    fetch_items(
        &orm_db(pool),
        versions()
            .and_where(col_eq_any(
                VerCol::PresentationId,
                presentation_ids.to_vec(),
            ))
            .order_by((MediaVersions, VerCol::PresentationId), Order::Asc)
            .order_by((MediaVersions, VerCol::Id), Order::Asc),
        false,
    )
    .await
}

/// Resolve a media source back to the physical version that owns it. Primary
/// sources use the `mediasource_<version id>` convention; the JSON lookup
/// preserves support for explicitly stored alternate source IDs.
pub async fn get_by_entity_media_source_id(
    pool: &PgPool,
    entity_id: i64,
    media_source_id: &str,
) -> AppResult<Option<MediaItemRow>> {
    let mut query = versions();
    query.and_where(EntCol::Id.eq(entity_id));
    if let Some(id) = media_source_id
        .strip_prefix("mediasource_")
        .and_then(|value| value.parse::<i64>().ok())
    {
        query.and_where(VerCol::Id.eq(id));
    } else {
        query.and_where(Expr::cust_with_values(
            "EXISTS (SELECT 1 FROM jsonb_array_elements(
                CASE WHEN jsonb_typeof(media_versions.media_sources) = 'array'
                     THEN media_versions.media_sources ELSE '[]'::jsonb END
            ) AS source WHERE source->>'Id' = $1)",
            [media_source_id],
        ));
    }
    fetch_item(&orm_db(pool), &mut query, false).await
}

pub async fn get_by_path(pool: &PgPool, path: &str) -> AppResult<Option<MediaItemRow>> {
    fetch_item(
        &orm_db(pool),
        versions()
            .and_where(VerCol::Path.is_not_null())
            .and_where(VerCol::Path.eq(path)),
        false,
    )
    .await
}

#[derive(Debug, Clone)]
pub struct MigrationMediaCandidate {
    pub version_id: i64,
    pub entity_id: i64,
    pub library_id: i64,
    pub media_type: String,
    pub user_data_key: String,
    pub provider_ids: serde_json::Value,
}

#[derive(FromQueryResult)]
struct MigrationMediaCandidateQueryRow {
    version_id: i64,
    entity_id: i64,
    library_id: i64,
    media_type: String,
    user_data_key: String,
    provider_ids: serde_json::Value,
}

impl From<MigrationMediaCandidateQueryRow> for MigrationMediaCandidate {
    fn from(row: MigrationMediaCandidateQueryRow) -> Self {
        Self {
            version_id: row.version_id,
            entity_id: row.entity_id,
            library_id: row.library_id,
            media_type: row.media_type,
            user_data_key: row.user_data_key,
            provider_ids: row.provider_ids,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationSeasonTarget {
    pub id: i64,
    pub index_number: Option<i32>,
}

#[derive(FromQueryResult)]
struct MigrationSeasonTargetQueryRow {
    id: i64,
    index_number: Option<i32>,
}

impl From<MigrationSeasonTargetQueryRow> for MigrationSeasonTarget {
    fn from(row: MigrationSeasonTargetQueryRow) -> Self {
        Self {
            id: row.id,
            index_number: row.index_number,
        }
    }
}

impl MigrationSeasonTarget {
    /// An earlier episode may have supplied the number of an explicit
    /// parent. Only an implicit parent requires an unnumbered, unmarked row.
    pub async fn find_without_season_number(
        pool: &PgPool,
        library_id: i64,
        series_id: i64,
        source_server_id: &str,
        source_season_id: Option<&str>,
    ) -> AppResult<Option<Self>> {
        Self::find_for_import(
            pool,
            library_id,
            series_id,
            source_server_id,
            source_season_id,
            None,
        )
        .await
    }

    /// An exact source identity outranks a numbered fallback, including when
    /// the source supplies a season number for the first time on re-import.
    pub async fn find_for_import(
        pool: &PgPool,
        library_id: i64,
        series_id: i64,
        source_server_id: &str,
        source_season_id: Option<&str>,
        number: Option<i32>,
    ) -> AppResult<Option<Self>> {
        let mut query = versions();
        query
            .column((MediaVersions, VerCol::Id))
            .column((MediaEntities, EntCol::IndexNumber))
            .and_where(EntCol::LibraryId.eq(library_id))
            .and_where(Expr::col((MediaEntities, EntCol::Type)).eq(Expr::Constant("Season".into())))
            .and_where(EntCol::SeriesId.eq(series_id))
            .and_where(
                Expr::col((MediaVersions, VerCol::IsSynthetic)).eq(Expr::Constant(true.into())),
            );
        let source = Expr::cust("media_entities.extra_data->'LinlangEmbyImport'->>'ItemId'");
        let unmarked = source.clone().is_null();
        match (source_season_id, number) {
            (Some(id), number) => {
                let exact =
                    Expr::cust("media_entities.extra_data->'LinlangEmbyImport'->>'ServerId'")
                        .eq(source_server_id)
                        .and(source.eq(id));
                let matches = Condition::any()
                    .add(exact.clone())
                    .add_option(number.map(|n| EntCol::IndexNumber.eq(n).and(unmarked)));
                query
                    .cond_where(matches)
                    .order_by_expr(Expr::case(exact, 0).finally(1).into(), Order::Asc);
            }
            (None, Some(n)) => {
                query.and_where(EntCol::IndexNumber.eq(n));
            }
            (None, None) => {
                query
                    .and_where(EntCol::IndexNumber.is_null())
                    .and_where(unmarked);
            }
        }
        query
            .order_by((MediaVersions, VerCol::Id), Order::Asc)
            .limit(1);
        MigrationSeasonTargetQueryRow::find_by_statement(DbBackend::Postgres.build(&query))
            .one(&orm_db(pool))
            .await
            .map_err(orm_err)
            .map(|row| row.map(Into::into))
    }
}

#[derive(Debug, Clone)]
pub struct TvChildMigrationCandidate {
    pub series_provider: String,
    pub series_external_id: String,
    pub version_id: i64,
    pub entity_id: i64,
    pub library_id: i64,
    pub media_type: String,
    pub parent_index_number: Option<i32>,
    pub index_number: Option<i32>,
    pub user_data_key: String,
    pub series_provider_ids: serde_json::Value,
    pub provider_ids: serde_json::Value,
}

#[derive(FromQueryResult)]
struct TvChildMigrationCandidateQueryRow {
    series_provider: String,
    series_external_id: String,
    version_id: i64,
    entity_id: i64,
    library_id: i64,
    media_type: String,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
    user_data_key: String,
    series_provider_ids: serde_json::Value,
    provider_ids: serde_json::Value,
}

impl From<TvChildMigrationCandidateQueryRow> for TvChildMigrationCandidate {
    fn from(row: TvChildMigrationCandidateQueryRow) -> Self {
        Self {
            series_provider: row.series_provider,
            series_external_id: row.series_external_id,
            version_id: row.version_id,
            entity_id: row.entity_id,
            library_id: row.library_id,
            media_type: row.media_type,
            parent_index_number: row.parent_index_number,
            index_number: row.index_number,
            user_data_key: row.user_data_key,
            series_provider_ids: row.series_provider_ids,
            provider_ids: row.provider_ids,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PlaybackHistoryItemMeta {
    pub item_id: i64,
    pub entity_id: i64,
    pub series_id: Option<i64>,
    pub series_name: Option<String>,
}

#[derive(FromQueryResult)]
struct PlaybackHistoryItemMetaQueryRow {
    item_id: i64,
    entity_id: i64,
    series_id: Option<i64>,
    series_name: Option<String>,
}

impl From<PlaybackHistoryItemMetaQueryRow> for PlaybackHistoryItemMeta {
    fn from(row: PlaybackHistoryItemMetaQueryRow) -> Self {
        Self {
            item_id: row.item_id,
            entity_id: row.entity_id,
            series_id: row.series_id,
            series_name: row.series_name,
        }
    }
}

#[derive(FromQueryResult)]
struct KeyedCandidateQueryRow {
    lookup_key: String,
    #[sea_orm(nested)]
    candidate: MigrationMediaCandidateQueryRow,
}

async fn keyed_candidates(
    db: &DatabaseConnection,
    query: &mut SelectStatement,
) -> AppResult<HashMap<String, Vec<MigrationMediaCandidate>>> {
    query
        .expr_as(Expr::col((MediaEntities, EntCol::Id)), "entity_id")
        .expr_as(Expr::col((MediaEntities, EntCol::Type)), "media_type")
        .columns([EntCol::UserDataKey, EntCol::ProviderIds].map(|c| (MediaEntities, c)));
    let rows = fetch_rows::<KeyedCandidateQueryRow>(db, query).await?;
    let mut map: HashMap<String, Vec<MigrationMediaCandidate>> = HashMap::new();
    for row in rows {
        map.entry(row.lookup_key)
            .or_default()
            .push(row.candidate.into());
    }
    Ok(map)
}

/// Resolves source Emby item IDs previously imported from `source_server_id`
/// using `media_entities.extra_data->'LinlangEmbyImport'`.
pub async fn version_candidates_by_emby_import(
    pool: &PgPool,
    source_server_id: &str,
    source_item_ids: &[String],
) -> AppResult<HashMap<String, Vec<MigrationMediaCandidate>>> {
    if source_item_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let source = Expr::cust("media_entities.extra_data->'LinlangEmbyImport'->>'ItemId'");
    let server = Expr::cust("media_entities.extra_data->'LinlangEmbyImport'->>'ServerId'");
    keyed_candidates(
        &orm_db(pool),
        Query::select()
            .expr_as(source.clone(), "lookup_key")
            .expr_as(Expr::col(EntCol::PrimaryVersionId), "version_id")
            .column(EntCol::LibraryId)
            .from(MediaEntities)
            .and_where(EntCol::PrimaryVersionId.is_not_null())
            .and_where(server.clone().is_not_null())
            .and_where(server.eq(source_server_id))
            .and_where(source.eq(PgFunc::any(source_item_ids.to_vec())))
            .order_by(EntCol::DateCreated, Order::Asc)
            .order_by(EntCol::Id, Order::Asc),
    )
    .await
}

/// Resolves remapped physical file paths to candidate versions with their
/// library, media type, canonical key, and provider IDs (preserving cross-library
/// candidates so callers can disambiguate or detect ambiguity).
pub async fn version_candidates_by_paths(
    pool: &PgPool,
    paths: &[String],
) -> AppResult<HashMap<String, Vec<MigrationMediaCandidate>>> {
    if paths.is_empty() {
        return Ok(HashMap::new());
    }
    keyed_candidates(
        &orm_db(pool),
        versions()
            .expr_as(Expr::col((MediaVersions, VerCol::Path)), "lookup_key")
            .expr_as(Expr::col((MediaVersions, VerCol::Id)), "version_id")
            .column((MediaVersions, VerCol::LibraryId))
            .and_where(VerCol::Path.is_not_null())
            .and_where(col_eq_any(VerCol::Path, paths.to_vec()))
            .order_by((MediaVersions, VerCol::DateModified), Order::Desc)
            .order_by((MediaVersions, VerCol::Id), Order::Asc),
    )
    .await
}

/// Resolves `(media_type, provider_lower, external_id_lower)` queries for
/// Movie / Series entities via `media_entity_provider_ids`.
pub async fn entity_candidates_by_providers(
    pool: &PgPool,
    queries: &[(String, String, String)],
) -> AppResult<HashMap<(String, String, String), Vec<MigrationMediaCandidate>>> {
    if queries.is_empty() {
        return Ok(HashMap::new());
    }
    let media_types: Vec<String> = queries.iter().map(|(t, _, _)| t.clone()).collect();
    let providers: Vec<String> = queries.iter().map(|(_, p, _)| p.clone()).collect();
    let ext_ids: Vec<String> = queries.iter().map(|(_, _, e)| e.clone()).collect();
    #[derive(FromQueryResult)]
    struct ProviderCandidateQueryRow {
        provider: String,
        external_id: String,
        #[sea_orm(nested)]
        candidate: MigrationMediaCandidateQueryRow,
    }
    // arch-guard: allow-raw-sql(Parallel UNNEST preserves each media type and provider identity triple)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"SELECT q.media_type,
                  q.provider,
                  q.external_id,
                  e.primary_version_id AS version_id,
                  e.id AS entity_id,
                  e.library_id,
                  e.user_data_key,
                  e.provider_ids
             FROM UNNEST($1::text[], $2::text[], $3::text[]) AS q(media_type, provider, external_id)
             JOIN media_entity_provider_ids p
               ON p.media_type = q.media_type
              AND LOWER(p.provider) = LOWER(q.provider)
              AND LOWER(p.external_id) = LOWER(q.external_id)
             JOIN media_entities e ON e.id = p.entity_id
            WHERE e.primary_version_id IS NOT NULL
            ORDER BY e.date_created ASC, e.id ASC"#,
        [media_types.into(), providers.into(), ext_ids.into()],
    );
    let rows = ProviderCandidateQueryRow::find_by_statement(stmt)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;

    let mut map: HashMap<(String, String, String), Vec<MigrationMediaCandidate>> = HashMap::new();
    for row in rows {
        let key = (
            row.candidate.media_type.clone(),
            row.provider.to_ascii_lowercase(),
            row.external_id.to_ascii_lowercase(),
        );
        map.entry(key).or_default().push(row.candidate.into());
    }
    Ok(map)
}

/// Resolves Season and Episode candidates via parent `Series` provider bindings
/// with SQL-side filtering by `(media_type, parent_index_number, index_number)`
/// so large shows do not materialize unrelated episodes.
pub type TvChildProviderQuery = (String, String, String, Option<i32>, Option<i32>);

pub async fn tv_child_candidates_by_series_providers(
    pool: &PgPool,
    queries: &[TvChildProviderQuery],
) -> AppResult<Vec<TvChildMigrationCandidate>> {
    if queries.is_empty() {
        return Ok(Vec::new());
    }
    let providers: Vec<String> = queries.iter().map(|(p, _, _, _, _)| p.clone()).collect();
    let ext_ids: Vec<String> = queries.iter().map(|(_, e, _, _, _)| e.clone()).collect();
    let media_types: Vec<String> = queries.iter().map(|(_, _, t, _, _)| t.clone()).collect();
    // The PostgreSQL binder accepts dense arrays. Restore absent indices with
    // NULLIF after UNNEST, preserving zero and the full signed integer range.
    let index_text = |n: Option<i32>| n.map(|n| n.to_string()).unwrap_or_default();
    let parent_indices: Vec<_> = queries.iter().map(|q| index_text(q.3)).collect();
    let child_indices: Vec<_> = queries.iter().map(|q| index_text(q.4)).collect();
    // arch-guard: allow-raw-sql(Parallel UNNEST joins nullable episode and season coordinates to series providers)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"SELECT LOWER(sp.provider) AS series_provider,
                  LOWER(sp.external_id) AS series_external_id,
                  child.primary_version_id AS version_id,
                  child.id AS entity_id,
                  child.library_id,
                  child.type AS media_type,
                  child.parent_index_number,
                  child.index_number,
                  child.user_data_key,
                  se.provider_ids AS series_provider_ids,
                  child.provider_ids AS provider_ids
             FROM UNNEST($1::text[], $2::text[], $3::text[], $4::text[], $5::text[])
                  AS q(provider, external_id, media_type, parent_index_number, index_number)
             JOIN media_entity_provider_ids sp
               ON sp.media_type = 'Series'
              AND LOWER(sp.provider) = LOWER(q.provider)
              AND LOWER(sp.external_id) = LOWER(q.external_id)
             JOIN media_entities se ON se.id = sp.entity_id
             JOIN media_versions sv ON sv.entity_id = se.id
             JOIN media_entities child
               ON child.series_id = sv.id
              AND child.type = q.media_type
              AND child.index_number IS NOT DISTINCT FROM NULLIF(q.index_number, '')::integer
              AND (
                  q.media_type = 'Season'
                  OR child.parent_index_number IS NOT DISTINCT FROM NULLIF(q.parent_index_number, '')::integer
              )
            WHERE child.primary_version_id IS NOT NULL
            ORDER BY child.date_created ASC, child.id ASC"#,
        [
            providers.into(),
            ext_ids.into(),
            media_types.into(),
            parent_indices.into(),
            child_indices.into(),
        ],
    );
    Ok(TvChildMigrationCandidateQueryRow::find_by_statement(stmt)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(Into::into)
        .collect())
}

/// Loads local playback reporting metadata for verified version IDs.
pub async fn playback_history_item_meta_by_versions(
    pool: &PgPool,
    version_ids: &[i64],
) -> AppResult<HashMap<i64, PlaybackHistoryItemMeta>> {
    if version_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut query = versions();
    query
        .expr_as(Expr::col((MediaVersions, VerCol::Id)), "item_id")
        .column((MediaVersions, VerCol::EntityId))
        .column((MediaEntities, EntCol::SeriesId))
        .expr_as(Expr::col(("series", EntCol::Name)), "series_name")
        .join_as(
            JoinType::LeftJoin,
            MediaVersions,
            "sv",
            Expr::col(("sv", VerCol::Id)).equals((MediaEntities, EntCol::SeriesId)),
        )
        .join_as(
            JoinType::LeftJoin,
            MediaEntities,
            "series",
            Expr::col(("series", EntCol::Id)).equals(("sv", VerCol::EntityId)),
        )
        .and_where(col_eq_any(VerCol::Id, version_ids.to_vec()));
    Ok(
        fetch_rows::<PlaybackHistoryItemMetaQueryRow>(&orm_db(pool), &query)
            .await?
            .into_iter()
            .map(|row| (row.item_id, row.into()))
            .collect(),
    )
}

pub async fn get_by_path_in_library(
    pool: &PgPool,
    library_id: i64,
    path: &str,
) -> AppResult<Option<MediaItemRow>> {
    fetch_item(
        &orm_db(pool),
        versions()
            .and_where(VerCol::LibraryId.eq(library_id))
            .and_where(VerCol::Path.is_not_null())
            .and_where(VerCol::Path.eq(path)),
        false,
    )
    .await
}

/// One snapshot per finalization page, so existing episode paths and new
/// insertions get the same cast/artwork eligibility on every import.
pub async fn locked_hierarchy_targets(pool: &PgPool, ids: &[i64]) -> AppResult<HashMap<i64, i64>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut query = versions();
    query
        .columns([VerCol::Id, VerCol::EntityId].map(|c| (MediaVersions, c)))
        .and_where(col_eq_any(VerCol::Id, ids.to_vec()))
        .and_where(EntCol::Type.is_in(["Series", "Season"]))
        .and_where(Expr::col((MediaEntities, EntCol::IsLocked)).eq(Expr::Constant(true.into())));
    Ok(fetch_values(&orm_db(pool), &query)
        .await?
        .into_iter()
        .collect())
}

async fn version_value<T: sea_orm::TryGetable>(
    db: &DatabaseConnection,
    id: i64,
    column: EntCol,
) -> AppResult<Option<T>> {
    let mut query = versions();
    query
        .column((MediaEntities, column))
        .and_where(VerCol::Id.eq(id));
    db.query_one(&query)
        .await
        .map_err(orm_err)?
        .map(|row| row.try_get_by_index(0))
        .transpose()
        .map_err(orm_err)
}

/// Returns whether the canonical entity backing `version_id` has `is_locked = TRUE`.
pub async fn is_version_locked(pool: &PgPool, version_id: i64) -> AppResult<bool> {
    Ok(version_value(&orm_db(pool), version_id, EntCol::IsLocked)
        .await?
        .unwrap_or(false))
}

#[derive(Debug)]
pub struct ScannerMediaItemRow {
    pub id: i64,
    pub entity_id: i64,
    pub name: String,
    pub r#type: String,
    pub parent_id: Option<i64>,
    pub series_id: Option<i64>,
    pub season_id: Option<i64>,
    pub index_number: Option<i32>,
    pub parent_index_number: Option<i32>,
    pub production_year: Option<i32>,
    pub path: String,
    pub provider_ids: JsonValue,
    pub image_tags: JsonValue,
    pub backdrop_image_tags: JsonValue,
    pub media_streams: JsonValue,
    pub size: Option<i64>,
    pub strm_target: Option<String>,
    pub extra_data: JsonValue,
}

#[derive(FromQueryResult)]
struct ScannerMediaItemQueryRow {
    id: i64,
    entity_id: i64,
    name: String,
    r#type: String,
    parent_id: Option<i64>,
    series_id: Option<i64>,
    season_id: Option<i64>,
    index_number: Option<i32>,
    parent_index_number: Option<i32>,
    production_year: Option<i32>,
    path: String,
    provider_ids: JsonValue,
    image_tags: JsonValue,
    backdrop_image_tags: JsonValue,
    media_streams: JsonValue,
    size: Option<i64>,
    strm_target: Option<String>,
    extra_data: JsonValue,
}

impl From<ScannerMediaItemQueryRow> for ScannerMediaItemRow {
    fn from(row: ScannerMediaItemQueryRow) -> Self {
        Self {
            id: row.id,
            entity_id: row.entity_id,
            name: row.name,
            r#type: row.r#type,
            parent_id: row.parent_id,
            series_id: row.series_id,
            season_id: row.season_id,
            index_number: row.index_number,
            parent_index_number: row.parent_index_number,
            production_year: row.production_year,
            path: row.path,
            provider_ids: row.provider_ids,
            image_tags: row.image_tags,
            backdrop_image_tags: row.backdrop_image_tags,
            media_streams: row.media_streams,
            size: row.size,
            strm_target: row.strm_target,
            extra_data: row.extra_data,
        }
    }
}

/// Compact batch projection for full-library reconciliation. Scanner decisions
/// do not need people, genres, chapters, or artwork arrays from the API
/// projection.
pub async fn get_scanner_items_by_paths(
    pool: &PgPool,
    library_id: i64,
    paths: &[String],
) -> AppResult<Vec<ScannerMediaItemRow>> {
    if paths.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = versions();
    let extra = |column| Func::coalesce([column, Expr::cust("'{}'::jsonb")]);
    query
        .columns(
            [
                VerCol::Id,
                VerCol::EntityId,
                VerCol::Path,
                VerCol::MediaStreams,
                VerCol::Size,
                VerCol::StrmTarget,
            ]
            .map(|c| (MediaVersions, c)),
        )
        .columns(
            [
                EntCol::Name,
                EntCol::Type,
                EntCol::ParentId,
                EntCol::SeriesId,
                EntCol::SeasonId,
                EntCol::IndexNumber,
                EntCol::ParentIndexNumber,
                EntCol::ProductionYear,
                EntCol::ProviderIds,
                EntCol::ImageTags,
                EntCol::BackdropImageTags,
            ]
            .map(|c| (MediaEntities, c)),
        )
        .expr_as(
            extra(Expr::col((MediaEntities, EntCol::ExtraData)))
                .concatenate(extra(Expr::col((MediaVersions, VerCol::ExtraData)))),
            EntCol::ExtraData,
        )
        .and_where(VerCol::LibraryId.eq(library_id))
        .and_where(VerCol::Path.is_not_null())
        .and_where(col_eq_any(VerCol::Path, paths.to_vec()));
    Ok(
        fetch_rows::<ScannerMediaItemQueryRow>(&orm_db(pool), &query)
            .await?
            .into_iter()
            .map(Into::into)
            .collect(),
    )
}

/// Resolve the canonical entity currently attached to an externally
/// addressable version item.
pub async fn entity_id_for_version(pool: &PgPool, version_id: i64) -> AppResult<Option<i64>> {
    let query = Query::select()
        .column(VerCol::EntityId)
        .from(MediaVersions)
        .and_where(VerCol::Id.eq(version_id))
        .to_owned();
    orm_db(pool)
        .query_one(&query)
        .await
        .map_err(orm_err)?
        .map(|row| row.try_get_by_index(0))
        .transpose()
        .map_err(orm_err)
}

/// Resolve the canonical `user_data_key` for each requested version ID.
pub async fn user_data_keys_for_versions(
    pool: &PgPool,
    version_ids: &[i64],
) -> AppResult<HashMap<i64, String>> {
    if version_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut query = versions();
    query
        .column((MediaVersions, VerCol::Id))
        .column((MediaEntities, EntCol::UserDataKey))
        .and_where(col_eq_any(VerCol::Id, version_ids.to_vec()));
    Ok(fetch_values(&orm_db(pool), &query)
        .await?
        .into_iter()
        .collect())
}

/// Filter a batch of candidate version IDs down to the ones that currently
/// exist in `media_versions`.
pub async fn existing_version_ids(pool: &PgPool, ids: &[i64]) -> AppResult<Vec<i64>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let query = Query::select()
        .column(VerCol::Id)
        .from(MediaVersions)
        .and_where(col_eq_any(VerCol::Id, ids.to_vec()))
        .to_owned();
    fetch_values(&orm_db(pool), &query).await
}

/// Read the `provider_ids` JSON object for the entity backing a version.
pub async fn get_provider_ids_for_version(
    pool: &PgPool,
    version_id: i64,
) -> AppResult<Option<JsonValue>> {
    version_value(&orm_db(pool), version_id, EntCol::ProviderIds).await
}

/// Return one representative version and its type per entity, parents first.
pub async fn get_recursive_refresh_version_ids(
    pool: &PgPool,
    item_id: i64,
    item_type: &str,
) -> AppResult<Vec<(i64, String)>> {
    let relation = match item_type {
        "Series" => "entity.series_id",
        "Season" => "entity.season_id",
        _ => return Ok(vec![(item_id, item_type.to_owned())]),
    };
    let sql = format!(
        r#"WITH targets AS (
               SELECT DISTINCT ON (version.entity_id)
                      version.id, entity.type, entity.parent_index_number,
                      entity.index_number, entity.sort_name, entity.name
                 FROM media_versions version
                 JOIN media_entities entity ON entity.id = version.entity_id
                WHERE version.id = $1 OR entity.parent_id = $1 OR {relation} = $1
                ORDER BY version.entity_id, (version.id = $1) DESC, version.id
           )
           SELECT id, type FROM targets
           ORDER BY CASE type WHEN 'Series' THEN 0 WHEN 'Season' THEN 1 ELSE 2 END,
                    parent_index_number NULLS FIRST, index_number NULLS FIRST,
                    sort_name NULLS LAST, name"#
    );
    // arch-guard: allow-raw-sql(DISTINCT ON prefers the selected version for each refresh target)
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres, sql, [item_id.into()]);
    orm_db(pool)
        .query_all_raw(stmt)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_many_by_index().map_err(orm_err))
        .collect()
}

/// List episodes that have detected intro markers (`intro_end_ticks > intro_start_ticks`)
/// directly from indexed typed skip-marker columns without scanning JSONB chapters.
pub async fn list_episode_intros(pool: &PgPool) -> AppResult<Vec<(i64, String, i64, i64)>> {
    let path: Expr = Func::coalesce([Expr::col(VerCol::Path), Expr::Constant("".into())]).into();
    let start: Expr =
        Func::coalesce([Expr::col(VerCol::IntroStartTicks), Expr::Constant(0.into())]).into();
    let query = Query::select()
        .column(VerCol::Id)
        .expr(path.clone())
        .expr(start.clone())
        .column(VerCol::IntroEndTicks)
        .from(MediaVersions)
        .and_where(
            Expr::col((MediaVersions, VerCol::EntityType)).eq(Expr::Constant("Episode".into())),
        )
        .and_where(VerCol::IntroEndTicks.is_not_null())
        .and_where(Expr::col((MediaVersions, VerCol::IntroEndTicks)).gt(start))
        .order_by_expr(path, Order::Asc)
        .order_by(VerCol::Id, Order::Asc)
        .to_owned();
    fetch_values(&orm_db(pool), &query).await
}

// Deletion and playstate use the same denormalized scope. Following arbitrary
// links recursively would expand that scope when folder relationships are corrupt.
fn item_tree(item_id: i64) -> SelectStatement {
    let mut query = versions();
    query.cond_where(
        Condition::any()
            .add(VerCol::Id.eq(item_id))
            .add(EntCol::ParentId.eq(item_id))
            .add(EntCol::SeriesId.eq(item_id))
            .add(EntCol::SeasonId.eq(item_id)),
    );
    query
}

/// Collect distinct non-null filesystem paths for a folder item and all descendants.
pub async fn get_item_tree_paths(pool: &PgPool, item_id: i64) -> AppResult<Vec<String>> {
    let mut query = item_tree(item_id);
    query
        .distinct()
        .column((MediaVersions, VerCol::Path))
        .and_where(VerCol::Path.is_not_null())
        .order_by((MediaVersions, VerCol::Path), Order::Asc);
    fetch_values(&orm_db(pool), &query).await
}

/// Collect all version IDs belonging to a folder item and all its descendants.
pub async fn get_item_tree_ids(pool: &PgPool, item_id: i64) -> AppResult<Vec<i64>> {
    let mut query = item_tree(item_id);
    query
        .column((MediaVersions, VerCol::Id))
        .order_by((MediaVersions, VerCol::Id), Order::Asc);
    fetch_values(&orm_db(pool), &query).await
}

/// Ordered primary episode version IDs grouped by `series_id` (one entry per
/// logical Episode `user_data_key` so multi-version episodes — even before
/// remote scraping merges separate entities — do not duplicate when expanding a
/// Series into a playlist or played batch).
pub async fn get_episode_ids_by_series(
    pool: &PgPool,
    series_ids: &[i64],
) -> AppResult<HashMap<i64, Vec<i64>>> {
    ordered_episode_ids(&orm_db(pool), series_ids, EpisodeParent::Series).await
}

/// Ordered primary episode version IDs grouped by `season_id` (one entry per
/// logical Episode `user_data_key`).
pub async fn get_episode_ids_by_seasons(
    pool: &PgPool,
    season_ids: &[i64],
) -> AppResult<HashMap<i64, Vec<i64>>> {
    ordered_episode_ids(&orm_db(pool), season_ids, EpisodeParent::Season).await
}

enum EpisodeParent {
    Series,
    Season,
}

async fn ordered_episode_ids(
    db: &DatabaseConnection,
    parent_ids: &[i64],
    parent: EpisodeParent,
) -> AppResult<HashMap<i64, Vec<i64>>> {
    if parent_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let sql = episode_groups_sql(parent, "= ANY($1)");
    // arch-guard: allow-raw-sql(DISTINCT ON picks one logical episode per parent before ordered aggregation)
    let stmt =
        Statement::from_sql_and_values(DbBackend::Postgres, sql, [parent_ids.to_vec().into()]);
    db.query_all_raw(stmt)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_many_by_index().map_err(orm_err))
        .collect()
}

// The parent column and predicate are fixed SQL fragments. All IDs are bound.
fn episode_groups_sql(parent: EpisodeParent, predicate: &'static str) -> String {
    let (column, season_projection, season_order) = match parent {
        EpisodeParent::Series => (
            "series_id",
            "entity.parent_index_number,",
            "parent_index_number NULLS LAST,",
        ),
        EpisodeParent::Season => ("season_id", "", ""),
    };
    format!(
        r#"WITH logical_episodes AS (
               SELECT DISTINCT ON (entity.{column}, entity.user_data_key)
                      entity.{column},
                      entity.primary_version_id,
                      {season_projection}
                      entity.index_number,
                      entity.sort_name,
                      entity.name,
                      entity.id
                 FROM media_entities entity
                WHERE entity.type = 'Episode'
                  AND entity.{column} {predicate}
                  AND entity.primary_version_id IS NOT NULL
                ORDER BY entity.{column}, entity.user_data_key, entity.date_created ASC, entity.id ASC
           )
           SELECT {column} AS parent_id, ARRAY_AGG(primary_version_id ORDER BY
                    {season_order}
                    index_number NULLS LAST,
                    sort_name NULLS LAST,
                    name,
                    id) AS episode_ids
             FROM logical_episodes
            GROUP BY {column}"#
    )
}

pub struct PlaylistTarget {
    pub id: i64,
    pub library_id: i64,
    pub item_ids: Vec<i64>,
}

#[derive(FromQueryResult)]
struct PlaylistTargetQueryRow {
    id: i64,
    library_id: i64,
    item_ids: Vec<i64>,
}

impl From<PlaylistTargetQueryRow> for PlaylistTarget {
    fn from(row: PlaylistTargetQueryRow) -> Self {
        Self {
            id: row.id,
            library_id: row.library_id,
            item_ids: row.item_ids,
        }
    }
}

/// Resolve files and expand both kinds of TV folders in one snapshot. Only
/// requested folders participate in the logical episode grouping above.
pub async fn playlist_targets(
    pool: &PgPool,
    ids: &[i64],
) -> AppResult<HashMap<i64, PlaylistTarget>> {
    let series = episode_groups_sql(
        EpisodeParent::Series,
        "IN (SELECT id FROM targets WHERE type = 'Series')",
    );
    let seasons = episode_groups_sql(
        EpisodeParent::Season,
        "IN (SELECT id FROM targets WHERE type = 'Season')",
    );
    // arch-guard: allow-raw-sql(Playlist expansion joins two DISTINCT ON episode groups in one snapshot)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!(
            r#"WITH targets AS (
               SELECT version.id, media_items.type, media_items.library_id
               FROM media_versions version JOIN media_entities media_items ON media_items.id = version.entity_id
               WHERE version.id = ANY($1)
           ), children AS (({series}) UNION ALL ({seasons}))
           SELECT t.id, t.library_id,
                  CASE WHEN t.type IN ('Series', 'Season')
                       THEN COALESCE(c.episode_ids, ARRAY[]::bigint[])
                       ELSE ARRAY[t.id] END AS item_ids
           FROM targets t LEFT JOIN children c ON c.parent_id = t.id"#
        ),
        [ids.to_vec().into()],
    );
    let rows = PlaylistTargetQueryRow::find_by_statement(stmt)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(|row| (row.id, row.into())).collect())
}

/// Find non-folder items of the same type sharing at least one genre with `item_id`,
/// ordered by community rating and creation date.
#[allow(clippy::too_many_arguments)]
pub async fn get_similar_items(
    pool: &PgPool,
    item_id: i64,
    item_type: &str,
    visible_libraries: &[i64],
    rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    limit: i64,
) -> AppResult<Vec<MediaItemRow>> {
    get_similar_items_projected(
        pool,
        item_id,
        item_type,
        visible_libraries,
        rating_limit,
        policy_tags,
        policy_inclusive,
        limit,
        false,
    )
    .await
}

/// Projection-aware variant of [`get_similar_items`] omitting wide TOAST JSONB
/// columns when `lite_projection` is `true`.
#[allow(clippy::too_many_arguments)]
pub async fn get_similar_items_projected(
    pool: &PgPool,
    item_id: i64,
    item_type: &str,
    visible_libraries: &[i64],
    rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    limit: i64,
    lite_projection: bool,
) -> AppResult<Vec<MediaItemRow>> {
    if visible_libraries.is_empty() || limit <= 0 {
        return Ok(Vec::new());
    }
    let select_cols = media_item_select_list_sql("media_items", "version", lite_projection);
    let (normalized_tags, policy_filter) =
        crate::repo::positional_policy_filter("media_items", 5, policy_tags, policy_inclusive);
    let partial_genres_guard = if matches!(item_type, "Movie" | "Series") {
        "AND media_items.type = ANY(ARRAY['Movie'::text, 'Series'::text]) \
         AND jsonb_typeof(media_items.genres) = 'array' \
         AND media_items.genres <> '[]'::jsonb"
    } else {
        ""
    };
    let similar_sql = format!(
        r#"WITH ranked_entities AS (
               SELECT media_items.id,
                      media_items.primary_version_id,
                      media_items.community_rating,
                      media_items.date_created
                 FROM media_entities media_items
                WHERE media_items.primary_version_id IS NOT NULL
                  AND media_items.id <> (SELECT entity_id FROM media_versions WHERE id = $1)
                  AND media_items.type = $2
                  {partial_genres_guard}
                  AND media_items.library_id = ANY($4)
                  AND (media_items.type = 'Series' OR media_items.is_folder = FALSE)
                  AND media_items.genres ?| (
                      SELECT array_agg(genre)
                        FROM media_versions selected
                        JOIN media_entities entity ON entity.id = selected.entity_id
                        CROSS JOIN LATERAL jsonb_array_elements_text(
                            CASE WHEN jsonb_typeof(entity.genres) = 'array' THEN entity.genres
                                 ELSE '[]'::jsonb END
                        ) AS genres(genre)
                       WHERE selected.id = $1
                  )
                  AND {policy_filter}
                ORDER BY media_items.community_rating DESC NULLS LAST,
                         media_items.date_created DESC,
                         media_items.id ASC
                LIMIT $3
           )
           SELECT {select_cols}
             FROM ranked_entities
             JOIN media_versions version ON version.id = ranked_entities.primary_version_id
             JOIN media_entities media_items ON media_items.id = ranked_entities.id
            ORDER BY ranked_entities.community_rating DESC NULLS LAST,
                     ranked_entities.date_created DESC,
                     ranked_entities.id ASC"#,
    );
    // arch-guard: allow-raw-sql(Genre GIN probe uses a lateral JSONB array expansion before ranked entity hydration)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        similar_sql,
        [
            item_id.into(),
            item_type.into(),
            limit.into(),
            visible_libraries.to_vec().into(),
            rating_limit.into(),
            normalized_tags.into(),
            policy_inclusive.into(),
        ],
    );
    fetch_media_items_from_statement(&orm_db(pool), stmt, lite_projection).await
}

fn physical_versions() -> SelectStatement {
    Query::select()
        .from(MediaVersions)
        .and_where(VerCol::Path.is_not_null())
        .and_where(Expr::col((MediaVersions, VerCol::IsSynthetic)).eq(Expr::Constant(false.into())))
        .to_owned()
}

async fn count_versions(db: &DatabaseConnection, query: &mut SelectStatement) -> AppResult<usize> {
    query.expr(Expr::cust("COUNT(*)"));
    let count: i64 = db
        .query_one(query)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| orm_err(sea_orm::DbErr::RecordNotFound("version count".into())))?
        .try_get_by_index(0)
        .map_err(orm_err)?;
    Ok(usize::try_from(std::cmp::max(count, 0)).unwrap_or(usize::MAX))
}

/// Count non-synthetic physical media versions in a library (used by mount-anomaly guard).
pub async fn count_library_physical_versions(pool: &PgPool, library_id: i64) -> AppResult<usize> {
    count_versions(
        &orm_db(pool),
        physical_versions().and_where(VerCol::LibraryId.eq(library_id)),
    )
    .await
}

/// Keyset-paginated read of playable non-folder video items in a library
/// ordered by `(date_created ASC, version.id ASC)`, avoiding `OFFSET` scans
/// during background preview extraction.
pub async fn list_library_video_items_after(
    pool: &PgPool,
    library_id: i64,
    item_types: &[&str],
    after: Option<(chrono::DateTime<chrono::Utc>, i64)>,
    limit: i64,
) -> AppResult<Vec<MediaItemRow>> {
    if limit <= 0 || item_types.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = versions();
    query
        .and_where(EntCol::LibraryId.eq(library_id))
        .and_where(col_eq_any(
            EntCol::Type,
            item_types.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
        ))
        .and_where(Expr::col((MediaEntities, EntCol::IsFolder)).eq(Expr::Constant(false.into())));
    if let Some((created, id)) = after {
        query.and_where(
            Expr::tuple([
                Expr::col((MediaEntities, EntCol::DateCreated)),
                Expr::col((MediaVersions, VerCol::Id)),
            ])
            .gt(Expr::tuple([Expr::val(created), Expr::val(id)])),
        );
    }
    query
        .order_by((MediaEntities, EntCol::DateCreated), Order::Asc)
        .order_by((MediaVersions, VerCol::Id), Order::Asc)
        .limit(limit as u64);
    fetch_items(&orm_db(pool), &mut query, false).await
}

/// Keyset-paginated read of `(id, path)` for non-synthetic physical
/// versions in a library, bounding reconciliation memory on 150k+ libraries.
/// Splits initial vs continuation SQL shapes so prepared generic plans always
/// push `id > $2` into `media_versions_library_id_idx (library_id, id)`.
pub async fn list_library_physical_paths_after(
    pool: &PgPool,
    library_id: i64,
    after_id: Option<i64>,
    limit: i64,
) -> AppResult<Vec<(i64, String)>> {
    let mut query = physical_versions();
    query
        .columns([VerCol::Id, VerCol::Path])
        .and_where(VerCol::LibraryId.eq(library_id));
    if let Some(id) = after_id {
        query.and_where(VerCol::Id.gt(id));
    }
    query
        .order_by(VerCol::Id, Order::Asc)
        .limit(std::cmp::max(limit, 0) as u64);
    fetch_values(&orm_db(pool), &query).await
}

/// Look up an existing canonical entity's primary version by normalized
/// provider identity within the same library and media type.
pub async fn find_canonical_entity_row_by_provider(
    pool: &PgPool,
    library_id: i64,
    item_type: &str,
    provider: &str,
    external_id: &str,
) -> AppResult<Option<MediaItemRow>> {
    let provider = provider.trim().to_ascii_lowercase();
    let external_id = external_id.trim().to_ascii_lowercase();
    if provider.is_empty() || external_id.is_empty() {
        return Ok(None);
    }
    fetch_item(
        &orm_db(pool),
        primary_versions()
            .inner_join(
                Providers,
                Expr::col((Providers, ProviderCol::EntityId)).equals((MediaEntities, EntCol::Id)),
            )
            .and_where(ProviderCol::LibraryId.eq(library_id))
            .and_where(ProviderCol::MediaType.eq(item_type))
            .and_where(ProviderCol::Provider.eq(provider))
            .and_where(ProviderCol::ExternalId.eq(external_id)),
        false,
    )
    .await
}

/// Look up an already-scraped Episode entity matching `(series_id, season, episode)`
/// within `library_id` so newly ingested multi-version episode files can bind
/// directly without re-scraping remote providers.
pub async fn find_scraped_episode_by_hierarchy(
    pool: &PgPool,
    library_id: i64,
    series_id: i64,
    season_number: i32,
    episode_number: i32,
) -> AppResult<Option<MediaItemRow>> {
    fetch_item(
        &orm_db(pool),
        primary_versions()
            .and_where(EntCol::LibraryId.eq(library_id))
            .and_where(
                Expr::col((MediaEntities, EntCol::Type)).eq(Expr::Constant("Episode".into())),
            )
            .and_where(EntCol::SeriesId.eq(series_id))
            .and_where(EntCol::ParentIndexNumber.eq(season_number))
            .and_where(EntCol::IndexNumber.eq(episode_number))
            .and_where(Expr::cust("media_entities.provider_ids <> '{}'::jsonb"))
            .order_by((MediaEntities, EntCol::DateCreated), Order::Asc)
            .order_by((MediaVersions, VerCol::Id), Order::Asc),
        false,
    )
    .await
}

fn synthetic_folders(library_id: i64, kind: &'static str) -> SelectStatement {
    let mut query = versions();
    query
        .and_where(EntCol::LibraryId.eq(library_id))
        .and_where(Expr::col((MediaEntities, EntCol::Type)).eq(Expr::Constant(kind.into())))
        .and_where(Expr::col((MediaVersions, VerCol::IsSynthetic)).eq(Expr::Constant(true.into())));
    query
}

/// Look up an existing scanner-owned synthetic `Series` container by its exact
/// folder path (preserves identity after online directory renames regardless of
/// title language or added/changed year markers).
pub async fn find_synthetic_series_by_path(
    pool: &PgPool,
    library_id: i64,
    folder_path: &str,
) -> AppResult<Option<MediaItemRow>> {
    let trimmed = folder_path.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    fetch_item(
        &orm_db(pool),
        synthetic_folders(library_id, "Series")
            .and_where(VerCol::Path.is_not_null())
            .and_where(VerCol::Path.eq(trimmed))
            .order_by((MediaVersions, VerCol::Id), Order::Asc),
        false,
    )
    .await
}

fn exclude_provider_conflicts(query: &mut SelectStatement, incoming: &[(String, String)]) {
    if incoming.is_empty() {
        return;
    }
    let mut conflicts = Condition::any();
    for (provider, external_id) in incoming {
        conflicts = conflicts.add(
            Expr::col(("mp", ProviderCol::Provider))
                .eq(provider.as_str())
                .and(Expr::col(("mp", ProviderCol::ExternalId)).ne(external_id.as_str())),
        );
    }
    let conflicting_ids = Query::select()
        .column(("mp", ProviderCol::EntityId))
        .from_as(Providers, "mp")
        .and_where(Expr::col(("mp", ProviderCol::EntityId)).equals((MediaEntities, EntCol::Id)))
        .cond_where(conflicts)
        .to_owned();
    query.and_where(Expr::exists(conflicting_ids).not());
}

/// Look up an existing scanner-owned synthetic `Series` container by any of the
/// supplied `(provider, external_id)` pairs (ordered by caller preference),
/// rejecting any candidate that holds a conflicting trusted provider ID against
/// the full incoming `provider_ids` set (e.g. incoming `{Tmdb: 222, Imdb: tt1}`
/// will never match existing `{Tmdb: 111, Imdb: tt1}` via the weaker IMDb ID).
pub async fn find_synthetic_series_by_provider_ids(
    pool: &PgPool,
    library_id: i64,
    provider_ids: &[(String, String)],
) -> AppResult<Option<MediaItemRow>> {
    let normalized: Vec<(String, String)> = provider_ids
        .iter()
        .filter_map(|(provider, external_id)| {
            let p = provider.trim().to_ascii_lowercase();
            let id = external_id.trim().to_ascii_lowercase();
            (!p.is_empty() && !id.is_empty()).then_some((p, id))
        })
        .collect();
    if normalized.is_empty() {
        return Ok(None);
    }
    let mut query = synthetic_folders(library_id, "Series");
    query
        .inner_join(
            Providers,
            Expr::col((Providers, ProviderCol::EntityId)).equals((MediaEntities, EntCol::Id)),
        )
        .and_where(ProviderCol::LibraryId.eq(library_id))
        .and_where(
            Expr::col((Providers, ProviderCol::MediaType)).eq(Expr::Constant("Series".into())),
        );
    // Keep caller priority in one round trip, even if several providers match.
    let mut matches = Condition::any();
    let mut priority = CaseStatement::new();
    for (rank, (provider, external_id)) in normalized.iter().enumerate() {
        let pair = ProviderCol::Provider
            .eq(provider.as_str())
            .and(ProviderCol::ExternalId.eq(external_id.as_str()));
        matches = matches.add(pair.clone());
        priority = priority.case(pair, Expr::Constant((rank as i64).into()));
    }
    query.cond_where(matches);
    exclude_provider_conflicts(&mut query, &normalized);
    query
        .order_by_expr(priority.into(), Order::Asc)
        .order_by((MediaVersions, VerCol::Id), Order::Asc);
    fetch_item(&orm_db(pool), &mut query, false).await
}

/// Look up an existing scanner-owned synthetic `Series` container by parsed/display/original
/// name and compatible optional year. Allows an unscraped `production_year IS NULL`
/// series to absorb a newly added folder year (e.g. `绝命毒师` -> `绝命毒师 (2008)`)
/// while still keeping distinct-year shows separate (e.g. 2001 vs 2005) and
/// rejecting candidates whose trusted provider IDs conflict with `incoming_provider_ids`.
pub async fn find_synthetic_series_by_name_and_year(
    pool: &PgPool,
    library_id: i64,
    name: &str,
    year: Option<i32>,
    incoming_provider_ids: &[(String, String)],
) -> AppResult<Option<MediaItemRow>> {
    let incoming = incoming_provider_ids
        .iter()
        .map(|(p, id)| {
            (
                p.trim().to_ascii_lowercase(),
                id.trim().to_ascii_lowercase(),
            )
        })
        .collect::<Vec<_>>();
    let mut query = synthetic_folders(library_id, "Series");
    query.cond_where(
        Condition::any()
            .add(Func::lower(Expr::col((MediaEntities, EntCol::Name))).eq(Func::lower(name)))
            .add(
                Expr::cust("lower(COALESCE(media_entities.original_title, ''))")
                    .eq(Func::lower(name)),
            )
            .add(
                Expr::cust("lower(COALESCE(media_entities.extra_data->>'ParsedName', ''))")
                    .eq(Func::lower(name)),
            ),
    );
    if let Some(year) = year {
        let exact = EntCol::ProductionYear.eq(year);
        let parsed = Expr::cust("media_entities.extra_data->>'ParsedYear'").eq(year.to_string());
        query
            .cond_where(
                Condition::any()
                    .add(EntCol::ProductionYear.is_null())
                    .add(exact.clone())
                    .add(parsed.clone()),
            )
            .order_by_expr(
                Expr::case(exact, 0).case(parsed, 1).finally(2).into(),
                Order::Asc,
            );
    }
    exclude_provider_conflicts(&mut query, &incoming);
    query.order_by((MediaVersions, VerCol::Id), Order::Asc);
    fetch_item(&orm_db(pool), &mut query, false).await
}

/// Look up an existing scanner-owned synthetic `Season` container by series and
/// optional season number (matching "Season Unknown" only when the number is NULL).
pub async fn find_synthetic_season_by_number(
    pool: &PgPool,
    library_id: i64,
    series_id: i64,
    season_number: Option<i32>,
) -> AppResult<Option<MediaItemRow>> {
    let number = match season_number {
        Some(n) => EntCol::IndexNumber.eq(n),
        None => EntCol::IndexNumber.is_null(),
    };
    fetch_item(
        &orm_db(pool),
        synthetic_folders(library_id, "Season")
            .and_where(EntCol::SeriesId.eq(series_id))
            .and_where(number),
        false,
    )
    .await
}

#[derive(Debug)]
pub struct MarkerSeriesRow {
    pub id: i64,
    pub name: String,
    pub provider_ids: JsonValue,
}

#[derive(FromQueryResult)]
struct MarkerSeriesQueryRow {
    id: i64,
    name: String,
    provider_ids: JsonValue,
}

impl From<MarkerSeriesQueryRow> for MarkerSeriesRow {
    fn from(row: MarkerSeriesQueryRow) -> Self {
        Self {
            id: row.id,
            name: row.name,
            provider_ids: row.provider_ids,
        }
    }
}

#[derive(Debug)]
pub struct MarkerEpisodeRow {
    pub id: i64,
    pub path: Option<String>,
    pub strm_target: Option<String>,
    pub run_time_ticks: Option<i64>,
    pub parent_index_number: Option<i32>,
    pub index_number: Option<i32>,
    pub intro_end_ticks: Option<i64>,
    pub credits_start_ticks: Option<i64>,
}

#[derive(FromQueryResult)]
struct MarkerEpisodeQueryRow {
    id: i64,
    path: Option<String>,
    strm_target: Option<String>,
    run_time_ticks: Option<i64>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
    intro_end_ticks: Option<i64>,
    credits_start_ticks: Option<i64>,
}

impl From<MarkerEpisodeQueryRow> for MarkerEpisodeRow {
    fn from(row: MarkerEpisodeQueryRow) -> Self {
        Self {
            id: row.id,
            path: row.path,
            strm_target: row.strm_target,
            run_time_ticks: row.run_time_ticks,
            parent_index_number: row.parent_index_number,
            index_number: row.index_number,
            intro_end_ticks: row.intro_end_ticks,
            credits_start_ticks: row.credits_start_ticks,
        }
    }
}

pub async fn list_marker_series(
    pool: &PgPool,
    library_ids: &[i64],
) -> AppResult<Vec<MarkerSeriesRow>> {
    if library_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = versions();
    query
        .column((MediaVersions, VerCol::Id))
        .columns([EntCol::Name, EntCol::ProviderIds].map(|c| (MediaEntities, c)))
        .and_where(col_eq_any(EntCol::LibraryId, library_ids.to_vec()))
        .and_where(Expr::col((MediaEntities, EntCol::Type)).eq(Expr::Constant("Series".into())))
        .and_where(Expr::col((MediaVersions, VerCol::IsSynthetic)).eq(Expr::Constant(true.into())))
        .order_by((MediaEntities, EntCol::LibraryId), Order::Asc)
        .order_by((MediaEntities, EntCol::SortName), Order::Asc)
        .order_by((MediaVersions, VerCol::Id), Order::Asc);
    Ok(fetch_rows::<MarkerSeriesQueryRow>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

pub async fn list_marker_episodes(
    pool: &PgPool,
    series_id: i64,
) -> AppResult<Vec<MarkerEpisodeRow>> {
    let mut query = versions();
    query
        .columns(
            [
                VerCol::Id,
                VerCol::Path,
                VerCol::StrmTarget,
                VerCol::RunTimeTicks,
                VerCol::IntroEndTicks,
                VerCol::CreditsStartTicks,
            ]
            .map(|c| (MediaVersions, c)),
        )
        .columns([EntCol::ParentIndexNumber, EntCol::IndexNumber].map(|c| (MediaEntities, c)))
        .and_where(Expr::col((MediaEntities, EntCol::Type)).eq(Expr::Constant("Episode".into())))
        .and_where(EntCol::SeriesId.eq(series_id))
        .order_by((MediaEntities, EntCol::ParentIndexNumber), Order::Asc)
        .order_by((MediaEntities, EntCol::IndexNumber), Order::Asc)
        .order_by((MediaVersions, VerCol::Id), Order::Asc);
    Ok(fetch_rows::<MarkerEpisodeQueryRow>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

#[derive(Debug, Clone)]
pub struct CatchUpEpisodeRow {
    pub id: i64,
    pub name: String,
    pub overview: Option<String>,
    pub image_tags: JsonValue,
    pub production_year: Option<i32>,
    pub index_number: Option<i32>,
    pub path: Option<String>,
    pub date_created: chrono::DateTime<chrono::Utc>,
}

#[derive(FromQueryResult)]
struct CatchUpEpisodeQueryRow {
    id: i64,
    name: String,
    overview: Option<String>,
    image_tags: JsonValue,
    production_year: Option<i32>,
    index_number: Option<i32>,
    path: Option<String>,
    date_created: chrono::DateTime<chrono::Utc>,
}

impl From<CatchUpEpisodeQueryRow> for CatchUpEpisodeRow {
    fn from(row: CatchUpEpisodeQueryRow) -> Self {
        Self {
            id: row.id,
            name: row.name,
            overview: row.overview,
            image_tags: row.image_tags,
            production_year: row.production_year,
            index_number: row.index_number,
            path: row.path,
            date_created: row.date_created,
        }
    }
}

/// Fetch one keyset-paginated slice of unlocked recent episodes in `library_id`
/// that were either added or aired within the last `lookback_days` days.
///
/// Keyset pagination (`(date_created, primary_version_id) < cursor`) aligned
/// with `media_entities_recent_episodes_idx` so large libraries never starve
/// older incomplete episodes inside the lookback window.
pub async fn list_recent_episodes_for_catch_up_page(
    pool: &PgPool,
    library_id: i64,
    lookback_days: i32,
    cursor: Option<(chrono::DateTime<chrono::Utc>, i64)>,
    limit: i64,
) -> AppResult<Vec<CatchUpEpisodeRow>> {
    let days = lookback_days.clamp(1, 365);
    let since = Expr::cust_with_values("NOW() - make_interval(days => $1)", [days]);
    let mut query = primary_versions();
    query
        .columns([VerCol::Id, VerCol::Path].map(|c| (MediaVersions, c)))
        .columns(
            [
                EntCol::Name,
                EntCol::Overview,
                EntCol::ImageTags,
                EntCol::ProductionYear,
                EntCol::IndexNumber,
                EntCol::DateCreated,
            ]
            .map(|c| (MediaEntities, c)),
        )
        .and_where(EntCol::LibraryId.eq(library_id))
        .and_where(Expr::col((MediaEntities, EntCol::Type)).eq(Expr::Constant("Episode".into())))
        .and_where(Expr::col((MediaEntities, EntCol::IsLocked)).eq(Expr::Constant(false.into())))
        .and_where(
            EntCol::ScrapeNextRetryAt.is_null().or(Expr::col((
                MediaEntities,
                EntCol::ScrapeNextRetryAt,
            ))
            .lte(Expr::cust("NOW()"))),
        )
        .cond_where(
            Condition::any()
                .add(Expr::col((MediaEntities, EntCol::DateCreated)).gte(since.clone()))
                .add(
                    Condition::all()
                        .add(EntCol::PremiereDate.is_not_null())
                        .add(Expr::col((MediaEntities, EntCol::PremiereDate)).gte(since))
                        .add(
                            Expr::col((MediaEntities, EntCol::PremiereDate))
                                .lte(Expr::cust("NOW() + INTERVAL '2 days'")),
                        ),
                ),
        );
    if let Some((date, id)) = cursor {
        query.and_where(
            Expr::tuple([
                Expr::col((MediaEntities, EntCol::DateCreated)),
                Expr::col((MediaEntities, EntCol::PrimaryVersionId)),
            ])
            .lt(Expr::tuple([Expr::val(date), Expr::val(id)])),
        );
    }
    query
        .order_by((MediaEntities, EntCol::DateCreated), Order::Desc)
        .order_by((MediaEntities, EntCol::PrimaryVersionId), Order::Desc)
        .limit(limit.clamp(1, 2000) as u64);
    Ok(fetch_rows::<CatchUpEpisodeQueryRow>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

/// Escape a directory prefix for `LIKE $pattern ESCAPE '\'`, enforcing a
/// trailing `/` boundary so `/media/Movies` never matches `/media/Movies2`.
pub(crate) fn directory_like_pattern(dir_prefix: &str) -> String {
    let trimmed = dir_prefix.trim_end_matches('/');
    let base = if trimmed.is_empty() { "/" } else { trimmed };
    let mut escaped = String::with_capacity(base.len() + 2);
    for ch in base.chars() {
        match ch {
            '\\' | '%' | '_' => {
                escaped.push('\\');
                escaped.push(ch);
            }
            _ => escaped.push(ch),
        }
    }
    if !escaped.ends_with('/') {
        escaped.push('/');
    }
    escaped.push('%');
    escaped
}

fn paths_under_prefix(library_id: i64, dir_prefix: &str) -> SelectStatement {
    let mut query = physical_versions();
    query
        .inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(EntCol::LibraryId.eq(library_id))
        .and_where(Expr::cust_with_values(
            r"media_versions.path LIKE $1 ESCAPE '\'",
            [directory_like_pattern(dir_prefix)],
        ));
    query
}

/// Count all physical media file versions in `library_id` residing directly or
/// recursively under `dir_prefix`.
pub async fn count_library_paths_under_prefix(
    pool: &PgPool,
    library_id: i64,
    dir_prefix: &str,
) -> AppResult<usize> {
    count_versions(
        &orm_db(pool),
        &mut paths_under_prefix(library_id, dir_prefix),
    )
    .await
}

/// Lists physical media file paths in `library_id` residing directly or
/// recursively under `dir_prefix`, capped at `limit` rows.
pub async fn list_library_paths_under_prefix(
    pool: &PgPool,
    library_id: i64,
    dir_prefix: &str,
    limit: i64,
) -> AppResult<Vec<String>> {
    let mut query = paths_under_prefix(library_id, dir_prefix);
    query
        .column((MediaVersions, VerCol::Path))
        .order_by((MediaVersions, VerCol::Id), Order::Asc)
        .limit(limit.clamp(1, 5000) as u64);
    fetch_values(&orm_db(pool), &query).await
}

#[cfg(test)]
mod prefix_tests {
    use super::directory_like_pattern;

    #[test]
    fn directory_like_pattern_escapes_wildcards_and_adds_slash_boundary() {
        assert_eq!(directory_like_pattern("/media/Movies"), "/media/Movies/%");
        assert_eq!(
            directory_like_pattern("/media/Movies///"),
            "/media/Movies/%"
        );
        assert_eq!(directory_like_pattern("/"), "/%");
        assert_eq!(
            directory_like_pattern(r"/media/100%_test\dir"),
            r"/media/100\%\_test\\dir/%"
        );
    }
}
