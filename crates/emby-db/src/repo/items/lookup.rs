//! Direct item lookups, ancestor traversal, version-group reads, and scanner lookups.

use super::{ItemQuery, MediaItemFields};
use crate::error::DbResult;
use crate::projections::media_item::Catalog;
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseConnection, DbBackend, ExprTrait,
    FromQueryResult, JoinType, Order, Statement,
    sea_query::{
        Alias, CaseStatement, CommonTableExpression, Expr, Func, Query, SelectStatement, UnionType,
        WithClause,
        extension::postgres::{PgExpr, PgFunc},
    },
};
use serde_json::Value as JsonValue;
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

use crate::{
    entities::{
        collection_items::{Column as CollItemCol, Entity as CollectionItems},
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_entity_provider_ids::{Column as ProviderCol, Entity as Providers},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        user_item_data::{Column as UserDataCol, Entity as UserItemData},
    },
    models::MediaItemRow,
    orm::{
        col_eq_any, fetch_all, fetch_optional_row, fetch_optional_value, fetch_rows, fetch_values,
        orm_db, orm_err,
    },
    projections::media_item::{
        apply_media_item_projection, decode_media_item_row, fetch_media_items_from_select,
        fetch_media_items_from_statement, media_item_select_list_sql,
    },
    repo::{
        VisibilityPolicy, directory_like_pattern,
        visibility::{positional_policy_filter, seaorm_visibility_condition},
    },
};

fn versions() -> SelectStatement {
    Query::select()
        .from(MediaVersions)
        .join_as(
            JoinType::InnerJoin,
            Catalog::Table,
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .to_owned()
}

fn primary_versions() -> SelectStatement {
    Query::select()
        .from_as(Catalog::Table, MediaEntities)
        .inner_join(
            MediaVersions,
            Expr::col((MediaVersions, VerCol::Id))
                .equals((MediaEntities, EntCol::PrimaryVersionId)),
        )
        .and_where(EntCol::PrimaryVersionId.is_not_null())
        .to_owned()
}

async fn fetch_items(
    db: &impl ConnectionTrait,
    select: &mut SelectStatement,
    fields: MediaItemFields,
) -> DbResult<Vec<MediaItemRow>> {
    apply_media_item_projection(
        select,
        Alias::new("media_entities"),
        Alias::new("media_versions"),
        fields,
    );
    fetch_media_items_from_select(db, select, fields).await
}

async fn fetch_item(
    db: &DatabaseConnection,
    select: &mut SelectStatement,
    fields: MediaItemFields,
) -> DbResult<Option<MediaItemRow>> {
    Ok(fetch_items(db, select.limit(1), fields).await?.pop())
}

pub async fn get_by_id(pool: &PgPool, id: i64) -> DbResult<Option<MediaItemRow>> {
    get_by_id_projected(pool, id, MediaItemFields::default()).await
}

pub async fn get_by_id_projected(
    pool: &PgPool,
    id: i64,
    fields: MediaItemFields,
) -> DbResult<Option<MediaItemRow>> {
    fetch_item(
        &orm_db(pool),
        versions().and_where(VerCol::Id.eq(id)),
        fields,
    )
    .await
}

/// Parent routing and Next Up only need to distinguish a series from a
/// season or a regular item. Do not hydrate the parent to decide that.
pub async fn item_type_for_version(pool: &PgPool, id: i64) -> DbResult<Option<String>> {
    let query = versions()
        .column((MediaEntities, EntCol::Type))
        .and_where(VerCol::Id.eq(id))
        .to_owned();
    fetch_optional_value(&orm_db(pool), &query).await
}

/// Manual credit edits undo the public projection (e.g. Episode guest
/// stars). They do not need artwork, playback data or the rest of the DTO.
pub async fn credits_for_edit(pool: &PgPool, id: i64) -> DbResult<Option<(String, JsonValue)>> {
    let query = versions()
        .column((MediaEntities, EntCol::Type))
        .column((MediaEntities, Catalog::People))
        .and_where(VerCol::Id.eq(id))
        .take();
    fetch_optional_value(&orm_db(pool), &query).await
}

pub async fn entity_ids_for_versions(pool: &PgPool, ids: &[i64]) -> DbResult<HashMap<i64, i64>> {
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

/// Lightweight batch existence and path lookup on `media_versions` without
/// joining `catalog_entries`. Callers distinguish missing/deleted rows
/// (absent key) from existing pathless rows such as synthetic Series/Season
/// containers (present key mapped to `None`).
pub async fn version_paths_by_ids(
    pool: &PgPool,
    ids: &[i64],
) -> DbResult<HashMap<i64, Option<String>>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let query = Query::select()
        .columns([VerCol::Id, VerCol::Path])
        .from(MediaVersions)
        .and_where(col_eq_any(VerCol::Id, ids.to_vec()))
        .to_owned();
    Ok(fetch_values::<(i64, Option<String>)>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .collect())
}

/// Match catalog_entries' nonempty Primary tag or any Backdrop without
/// aggregating every artwork tag. Only internal column names reach this SQL.
pub(super) fn has_cover_artwork(entity: &'static str) -> String {
    // The pool is bounded. A scalar probe stops at one hit even in a
    // generic plan that would otherwise hash all image owners for EXISTS.
    format!(
        "(SELECT 1 FROM images art WHERE art.entity_id={entity}
        AND (art.image_type='Backdrop' OR
            (art.image_type='Primary' AND art.image_index=0 AND art.tag<>'')) LIMIT 1) IS NOT NULL"
    )
}

query_result! {
    pub struct CoverCandidate {
        pub id: i64,
        pub entity_id: i64,
        pub community_rating: Option<f32>,
        pub date_created: chrono::DateTime<chrono::Utc>,
        pub has_artwork: bool,
    }
    #[derive(FromQueryResult)]
    struct CoverCandidateQueryRow;
}

pub async fn cover_candidates(pool: &PgPool, ids: &[i64]) -> DbResult<Vec<CoverCandidate>> {
    let mut query = versions();
    query
        .columns([VerCol::Id, VerCol::EntityId].map(|c| (MediaVersions, c)))
        .column((MediaEntities, EntCol::CommunityRating))
        .column((MediaEntities, EntCol::DateCreated))
        .expr_as(
            Expr::cust(has_cover_artwork("media_versions.entity_id")),
            "has_artwork",
        )
        .and_where(col_eq_any(VerCol::Id, ids.to_vec()));
    Ok(fetch_rows::<CoverCandidateQueryRow>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

pub(super) async fn deletion_summaries_on(
    db: &impl ConnectionTrait,
    ids: &[i64],
) -> DbResult<Vec<emby_core::webhook::DeletedItemSummary>> {
    let mut summaries = Vec::new();
    for batch in ids.chunks(1_000) {
        let rows = fetch_items(
            db,
            versions()
                .and_where(col_eq_any(VerCol::Id, batch.to_vec()))
                .and_where(EntCol::Type.is_in(["Movie", "Episode", "Series", "Season"])),
            MediaItemFields {
                images: false,
                provider_ids: true,
                ..MediaItemFields::BASIC
            },
        )
        .await?;
        summaries.extend(rows.iter().map(MediaItemRow::to_deleted_webhook_summary));
    }
    Ok(summaries)
}

pub async fn deletion_summaries(
    pool: &PgPool,
    ids: &[i64],
) -> DbResult<Vec<emby_core::webhook::DeletedItemSummary>> {
    deletion_summaries_on(&orm_db(pool), ids).await
}

/// The playback report exposes just these four values for each active item.
pub async fn now_playing_titles(
    pool: &PgPool,
    ids: &[i64],
) -> DbResult<Vec<(i64, String, String, Option<i64>)>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let query = Query::select()
        .column((MediaVersions, VerCol::Id))
        .column((MediaEntities, EntCol::Name))
        .column((MediaEntities, EntCol::Type))
        .column((MediaVersions, VerCol::RunTimeTicks))
        .from(MediaVersions)
        .inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(col_eq_any(VerCol::Id, ids.to_vec()))
        .to_owned();
    fetch_values(&orm_db(pool), &query).await
}

pub async fn get_by_ids(pool: &PgPool, ids: &[i64]) -> DbResult<Vec<MediaItemRow>> {
    get_by_ids_projected(pool, ids, MediaItemFields::default()).await
}

pub async fn get_by_ids_projected(
    pool: &PgPool,
    ids: &[i64],
    fields: MediaItemFields,
) -> DbResult<Vec<MediaItemRow>> {
    get_visible_by_ids_projected(pool, ids, fields, VisibilityPolicy::default()).await
}

pub async fn get_visible_by_ids_projected(
    pool: &PgPool,
    ids: &[i64],
    fields: MediaItemFields,
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<MediaItemRow>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    fetch_items(
        &orm_db(pool),
        versions()
            .and_where(col_eq_any(VerCol::Id, ids.to_vec()))
            .cond_where(seaorm_visibility_condition("media_entities", policy)),
        fields,
    )
    .await
}

/// Returns an item's parent chain from its immediate parent towards the root.
/// The recursive query preserves the API's bounded traversal semantics without
/// turning a deep breadcrumb request into one database round trip per level.
pub async fn get_ancestors(pool: &PgPool, id: i64) -> DbResult<Vec<MediaItemRow>> {
    get_ancestors_projected(pool, id, MediaItemFields::default()).await
}

pub async fn get_ancestors_projected(
    pool: &PgPool,
    id: i64,
    fields: MediaItemFields,
) -> DbResult<Vec<MediaItemRow>> {
    get_visible_ancestors_projected(pool, id, fields, None, VisibilityPolicy::default()).await
}

pub async fn get_visible_ancestors_projected(
    pool: &PgPool,
    id: i64,
    fields: MediaItemFields,
    library_id: Option<i64>,
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<MediaItemRow>> {
    let cols = media_item_select_list_sql("media_items", "version", fields);
    let (tags, visible) = crate::repo::positional_policy_filter(
        "media_items",
        3,
        policy.blocked_tags,
        policy.tag_blocking_mode_inclusive,
        policy.block_unrated,
    );
    // arch-guard: allow-raw-sql(Recursive ancestor CTE tracks the visited version IDs and traversal depth)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!(
            r#"WITH RECURSIVE ancestors(id, parent_id, depth, visited) AS (
            SELECT version.id, child.parent_id, 0, ARRAY[version.id]
              FROM media_versions version
              JOIN catalog_entries child ON child.id = version.entity_id
             WHERE version.id = $1
            UNION ALL
            SELECT parent_version.id, parent.parent_id, ancestors.depth + 1,
                   ancestors.visited || parent_version.id
              FROM ancestors
              JOIN media_versions parent_version ON parent_version.id = ancestors.parent_id
              JOIN catalog_entries parent ON parent.id = parent_version.entity_id
             WHERE ancestors.depth < 100
               AND NOT (parent_version.id = ANY(ancestors.visited))
        )
        SELECT {cols}
          FROM ancestors
          JOIN media_versions version ON version.id = ancestors.id
          JOIN catalog_entries media_items ON media_items.id = version.entity_id
         WHERE ancestors.depth > 0 AND ($2::bigint IS NULL OR media_items.library_id = $2)
           AND {visible}
         ORDER BY ancestors.depth"#
        ),
        [
            id.into(),
            library_id.into(),
            policy.parental_rating_limit.into(),
            tags.into(),
            policy.tag_blocking_mode_inclusive.into(),
        ],
    );
    fetch_media_items_from_statement(&orm_db(pool), stmt, fields).await
}

/// Reuse the authorized version and fetch only its siblings. The returned
/// index identifies the requested row, which can carry richer detail fields
/// than the other sources. Preserve source order even for a non-primary ID.
pub async fn playback_versions(
    pool: &PgPool,
    row: MediaItemRow,
) -> DbResult<(Vec<MediaItemRow>, usize)> {
    if !super::MULTI_VERSION_ITEM_TYPES.contains(&row.r#type.as_str()) {
        return Ok((vec![row], 0));
    }
    let mut siblings = fetch_items(
        &orm_db(pool),
        versions()
            .and_where(VerCol::EntityId.eq(row.entity_id))
            .and_where(VerCol::Id.ne(row.id))
            .order_by((MediaVersions, VerCol::Id), Order::Asc),
        MediaItemFields {
            tags: false,
            ..MediaItemFields::PLAYBACK
        },
    )
    .await?;
    let index = siblings.partition_point(|version| version.id < row.id);
    siblings.insert(index, row);
    Ok((siblings, index))
}

/// Fetch every physical version in the requested local presentation groups.
/// A presentation can share canonical metadata with another directory while
/// remaining a separate item in library browse results.
pub async fn get_by_presentation_ids(
    pool: &PgPool,
    presentation_ids: &[i64],
) -> DbResult<Vec<MediaItemRow>> {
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
        MediaItemFields::default(),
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
    fields: MediaItemFields,
) -> DbResult<Option<MediaItemRow>> {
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
    let mut hits = fetch_items(&orm_db(pool), query.limit(2), fields).await?;
    if hits.len() > 1 {
        return Err(crate::DbError::Conflict(
            "Media source ID belongs to multiple versions".into(),
        ));
    }
    Ok(hits.pop())
}

/// A path identifies a version only within a library. An unscoped watcher
/// event must never pick an arbitrary owner of a shared mount.
pub async fn get_by_path(pool: &PgPool, path: &str) -> DbResult<Option<MediaItemRow>> {
    get_by_path_projected(pool, None, path, MediaItemFields::default()).await
}

pub async fn get_by_path_projected(
    pool: &PgPool,
    library_id: Option<i64>,
    path: &str,
    fields: MediaItemFields,
) -> DbResult<Option<MediaItemRow>> {
    let mut query = versions();
    query
        .and_where(VerCol::Path.is_not_null())
        .and_where(VerCol::Path.eq(path));
    if let Some(id) = library_id {
        query.and_where(VerCol::LibraryId.eq(id));
        return fetch_item(&orm_db(pool), &mut query, fields).await;
    }
    let mut hits = fetch_items(&orm_db(pool), query.limit(2), fields).await?;
    if hits.len() > 1 {
        return Err(crate::DbError::Conflict(
            "Path belongs to multiple libraries".into(),
        ));
    }
    Ok(hits.pop())
}

query_result! {
    #[derive(Debug, Clone)]
    pub struct MigrationMediaCandidate {
        pub version_id: i64,
        pub entity_id: i64,
        pub library_id: i64,
        pub media_type: String,
        pub content_id: i64,
        pub provider_ids: serde_json::Value,
    }
    #[derive(FromQueryResult)]
    struct MigrationMediaCandidateQueryRow;
}

query_result! {
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct MigrationTargetRow {
        pub id: i64,
        pub entity_id: i64,
        pub library_id: i64,
        pub path: String,
        pub item_type: String,
        pub parent_id: Option<i64>,
        pub series_id: Option<i64>,
        pub season_id: Option<i64>,
        pub physical: bool,
    }
    #[derive(FromQueryResult)]
    struct MigrationTargetQueryRow;
}

fn migration_targets(library_id: i64) -> SelectStatement {
    let mut query = versions();
    query
        .columns(
            [
                VerCol::Id,
                VerCol::EntityId,
                VerCol::LibraryId,
                VerCol::Path,
            ]
            .map(|c| (MediaVersions, c)),
        )
        .expr_as(Expr::col((MediaEntities, EntCol::Type)), "item_type")
        .columns(
            [Catalog::ParentId, Catalog::SeriesId, Catalog::SeasonId].map(|c| (MediaEntities, c)),
        )
        .expr_as(
            Expr::col((MediaVersions, VerCol::IsSynthetic))
                .not()
                .and(Expr::col((MediaEntities, EntCol::IsFolder)).not()),
            "physical",
        )
        .and_where(VerCol::LibraryId.eq(library_id))
        .and_where(EntCol::LibraryId.eq(library_id))
        .and_where(VerCol::Path.is_not_null());
    query
}

#[derive(FromQueryResult)]
struct MigrationCandidate {
    #[sea_orm(nested)]
    target: MigrationTargetQueryRow,
    provider_ids: JsonValue,
    locked_fields: JsonValue,
    is_locked: bool,
    series_entity_id: Option<i64>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
    index_number_end: Option<i32>,
}

pub async fn migration_targets_by_paths(
    pool: &PgPool,
    library_id: i64,
    paths: &[String],
) -> DbResult<
    Vec<(
        MigrationTargetRow,
        crate::repo::scrape_tracking::ObservedScrapeIdentity,
    )>,
> {
    use crate::repo::scrape_tracking::{ObservedScrapeIdentity, normalize_observed_provider_map};
    if paths.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = migration_targets(library_id);
    query
        .and_where(col_eq_any(VerCol::Path, paths.to_vec()))
        .columns(
            [
                Catalog::ProviderIds,
                Catalog::SeriesEntityId,
                Catalog::ParentIndexNumber,
            ]
            .map(|c| (MediaEntities, c)),
        )
        .columns(
            [
                EntCol::LockedFields,
                EntCol::IsLocked,
                EntCol::IndexNumber,
                EntCol::IndexNumberEnd,
            ]
            .map(|c| (MediaEntities, c)),
        );
    fetch_rows::<MigrationCandidate>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .map(|row| {
            let observed = ObservedScrapeIdentity {
                version_id: row.target.id,
                entity_id: row.target.entity_id,
                normalized_provider_ids: normalize_observed_provider_map(&row.provider_ids)?,
                locked_fields: super::decode_locked_fields(&row.locked_fields)?,
                is_locked: row.is_locked,
                scrape_state: None,
                series_entity_id: row.series_entity_id,
                parent_provider_ids: None,
                parent_index_number: row.parent_index_number,
                index_number: row.index_number,
                index_number_end: row.index_number_end,
            };
            Ok((row.target.into(), observed))
        })
        .collect()
}

impl MigrationTargetRow {
    /// Caller holds the catalog locks on the entity, version and parents.
    pub(super) async fn verify_locked(
        &self,
        tx: &sea_orm::DatabaseTransaction,
        version: i64,
    ) -> DbResult<()> {
        let mut query = migration_targets(self.library_id);
        query.and_where(VerCol::Id.eq(version));
        if !self.physical
            || !matches!(self.item_type.as_str(), "Movie" | "Episode" | "Video")
            || fetch_optional_row::<MigrationTargetQueryRow>(tx, &query)
                .await?
                .map(Self::from)
                .as_ref()
                != Some(self)
        {
            return Err(crate::DbError::Conflict(
                "Physical import target changed".into(),
            ));
        }
        Ok(())
    }
}

query_result! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct MigrationSeasonTarget {
        pub id: i64,
        pub index_number: Option<i32>,
    }
    #[derive(FromQueryResult)]
    struct MigrationSeasonTargetQueryRow;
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
    ) -> DbResult<Option<Self>> {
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
    ) -> DbResult<Option<Self>> {
        let mut query = versions();
        query
            .column((MediaVersions, VerCol::Id))
            .column((MediaEntities, EntCol::IndexNumber))
            .and_where(EntCol::LibraryId.eq(library_id))
            .and_where(Expr::col((MediaEntities, EntCol::Type)).eq(Expr::Constant("Season".into())))
            .and_where(EntCol::TvParentId.in_subquery(super::series_parent_ids(series_id)))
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
        fetch_optional_row::<MigrationSeasonTargetQueryRow>(&orm_db(pool), &query)
            .await
            .map(|row| row.map(Into::into))
    }
}

query_result! {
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
        pub index_number_end: Option<i32>,
        pub content_id: i64,
        pub series_provider_ids: serde_json::Value,
        pub provider_ids: serde_json::Value,
    }
    #[derive(FromQueryResult)]
    struct TvChildMigrationCandidateQueryRow;
}

query_result! {
    #[derive(Debug, Clone)]
    pub struct PlaybackHistoryItemMeta {
        pub item_id: i64,
        pub entity_id: i64,
        pub series_id: Option<i64>,
        pub series_name: Option<String>,
    }
    #[derive(FromQueryResult)]
    struct PlaybackHistoryItemMetaQueryRow;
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
) -> DbResult<HashMap<String, Vec<MigrationMediaCandidate>>> {
    query
        .expr_as(Expr::col((MediaEntities, EntCol::Id)), "entity_id")
        .expr_as(Expr::col((MediaEntities, EntCol::Type)), "media_type")
        .column((MediaEntities, EntCol::ContentId))
        .column((MediaEntities, Catalog::ProviderIds));
    let rows = fetch_rows::<KeyedCandidateQueryRow>(db, query).await?;
    let mut map: HashMap<String, Vec<MigrationMediaCandidate>> = HashMap::new();
    for row in rows {
        map.entry(row.lookup_key)
            .or_default()
            .push(row.candidate.into());
    }
    Ok(map)
}

/// A shared entity marker cannot distinguish siblings. Return all its versions
/// so a caller can use a physical path or decline an ambiguous association.
pub async fn entity_versions_by_emby_import(
    pool: &PgPool,
    source_server_id: &str,
    source_item_ids: &[String],
) -> DbResult<HashMap<String, Vec<MigrationMediaCandidate>>> {
    if source_item_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let source = Expr::cust("media_entities.extra_data->'LinlangEmbyImport'->>'ItemId'");
    let server = Expr::cust("media_entities.extra_data->'LinlangEmbyImport'->>'ServerId'");
    keyed_candidates(
        &orm_db(pool),
        versions()
            .expr_as(source.clone(), "lookup_key")
            .expr_as(Expr::col((MediaVersions, VerCol::Id)), "version_id")
            .column((MediaVersions, VerCol::LibraryId))
            .and_where(EntCol::PrimaryVersionId.is_not_null())
            .and_where(server.clone().is_not_null())
            .and_where(server.eq(source_server_id))
            .and_where(source.eq(PgFunc::any(source_item_ids.to_vec())))
            .order_by((MediaEntities, EntCol::DateCreated), Order::Asc)
            .order_by((MediaVersions, VerCol::Id), Order::Asc),
    )
    .await
}

#[derive(Default)]
pub struct EmbyImportMarkers {
    pub physical: HashMap<String, Vec<MigrationMediaCandidate>>,
    pub legacy: HashMap<String, Vec<MigrationMediaCandidate>>,
}

pub async fn emby_import_markers(
    pool: &PgPool,
    server_id: &str,
    ids: &[String],
) -> DbResult<EmbyImportMarkers> {
    if ids.is_empty() {
        return Ok(EmbyImportMarkers::default());
    }
    // arch-guard: allow-raw-sql(PostgreSQL nested JSONB text extraction mirrors the entity marker)
    let source = Expr::cust("media_versions.extra_data->'LinlangEmbyImport'->>'ItemId'");
    // arch-guard: allow-raw-sql(Keep the JSONB server key literal for the marker predicate)
    let server = Expr::cust("media_versions.extra_data->'LinlangEmbyImport'->>'ServerId'");
    let physical = keyed_candidates(
        &orm_db(pool),
        versions()
            .expr_as(source.clone(), "lookup_key")
            .expr_as(Expr::col((MediaVersions, VerCol::Id)), "version_id")
            .column((MediaVersions, VerCol::LibraryId))
            .and_where(VerCol::IsSynthetic.eq(false))
            .and_where(server.eq(server_id))
            .and_where(source.eq(PgFunc::any(ids.to_vec())))
            .order_by((MediaVersions, VerCol::Id), Order::Asc),
    )
    .await?;
    let missing: Vec<_> = ids
        .iter()
        .filter(|id| !physical.contains_key(*id))
        .cloned()
        .collect();
    let legacy = entity_versions_by_emby_import(pool, server_id, &missing).await?;
    Ok(EmbyImportMarkers { physical, legacy })
}

/// Marker-only consumers (playback history) have no path to disambiguate
/// legacy siblings. Never substitute the entity's primary version.
pub async fn version_candidates_by_emby_import(
    pool: &PgPool,
    source_server_id: &str,
    source_item_ids: &[String],
) -> DbResult<HashMap<String, Vec<MigrationMediaCandidate>>> {
    let mut markers = emby_import_markers(pool, source_server_id, source_item_ids).await?;
    markers.physical.extend(
        markers
            .legacy
            .into_iter()
            .filter(|(_, rows)| rows.len() == 1),
    );
    Ok(markers.physical)
}

/// Resolves remapped physical file paths to candidate versions with their
/// library, media type, canonical key, and provider IDs (preserving cross-library
/// candidates so callers can disambiguate or detect ambiguity).
pub async fn version_candidates_by_paths(
    pool: &PgPool,
    paths: &[String],
) -> DbResult<HashMap<String, Vec<MigrationMediaCandidate>>> {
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
) -> DbResult<HashMap<(String, String, String), Vec<MigrationMediaCandidate>>> {
    if queries.is_empty() {
        return Ok(HashMap::new());
    }
    let media_types: Vec<String> = queries.iter().map(|(t, _, _)| t.clone()).collect();
    let providers: Vec<String> = queries
        .iter()
        .map(|(_, p, _)| p.to_ascii_lowercase())
        .collect();
    let ext_ids: Vec<String> = queries
        .iter()
        .map(|(_, _, e)| e.to_ascii_lowercase())
        .collect();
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
                  e.content_id,
                  e.provider_ids
             FROM UNNEST($1::text[], $2::text[], $3::text[]) AS q(media_type, provider, external_id)
             JOIN media_entity_provider_ids p
               ON p.media_type = q.media_type
              AND p.provider = q.provider
              AND p.external_id = q.external_id
             JOIN catalog_entries e ON e.id = p.entity_id
            WHERE e.primary_version_id IS NOT NULL
            ORDER BY e.date_created ASC, e.id ASC"#,
        [media_types.into(), providers.into(), ext_ids.into()],
    );
    let rows = fetch_all::<ProviderCandidateQueryRow>(&orm_db(pool), stmt).await?;

    let mut map: HashMap<(String, String, String), Vec<MigrationMediaCandidate>> = HashMap::new();
    for row in rows {
        let key = (
            row.candidate.media_type.clone(),
            row.provider,
            row.external_id,
        );
        map.entry(key).or_default().push(row.candidate.into());
    }
    Ok(map)
}

/// Resolves Season and Episode candidates via parent `Series` provider bindings
/// with SQL-side filtering by `(media_type, parent_index_number, index_number, index_number_end)`
/// so large shows do not materialize unrelated episodes and multi-episode spans
/// never collide with single-episode entities.
pub type TvChildProviderQuery = (
    String,
    String,
    String,
    Option<i32>,
    Option<i32>,
    Option<i32>,
);

pub async fn tv_child_candidates_by_series_providers(
    pool: &PgPool,
    queries: &[TvChildProviderQuery],
) -> DbResult<Vec<TvChildMigrationCandidate>> {
    if queries.is_empty() {
        return Ok(Vec::new());
    }
    let providers: Vec<String> = queries
        .iter()
        .map(|(p, _, _, _, _, _)| p.to_ascii_lowercase())
        .collect();
    let ext_ids: Vec<String> = queries
        .iter()
        .map(|(_, e, _, _, _, _)| e.to_ascii_lowercase())
        .collect();
    let media_types: Vec<String> = queries.iter().map(|(_, _, t, _, _, _)| t.clone()).collect();
    // The PostgreSQL binder accepts dense arrays. Restore absent indices with
    // NULLIF after UNNEST, preserving zero and the full signed integer range.
    let index_text = |n: Option<i32>| n.map(|n| n.to_string()).unwrap_or_default();
    let parent_indices: Vec<_> = queries.iter().map(|q| index_text(q.3)).collect();
    let child_indices: Vec<_> = queries.iter().map(|q| index_text(q.4)).collect();
    let child_end_indices: Vec<_> = queries
        .iter()
        .map(|q| {
            let normalized = emby_core::episode_range::EpisodeSpan::normalize_end(&q.2, q.4, q.5);
            index_text(normalized)
        })
        .collect();
    // arch-guard: allow-raw-sql(Parallel UNNEST joins nullable episode/range and season coordinates to series providers)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"SELECT sp.provider AS series_provider,
                  sp.external_id AS series_external_id,
                  child.primary_version_id AS version_id,
                  child.id AS entity_id,
                  child.library_id,
                  child.type AS media_type,
                  child.parent_index_number,
                  child.index_number,
                  child.index_number_end,
                  child.content_id,
                  se.provider_ids AS series_provider_ids,
                  child.provider_ids AS provider_ids
             FROM UNNEST($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[])
                  AS q(provider, external_id, media_type, parent_index_number, index_number, index_number_end)
             JOIN media_entity_provider_ids sp
               ON sp.media_type = 'Series'
              AND sp.provider = q.provider
              AND sp.external_id = q.external_id
             JOIN catalog_entries se ON se.id = sp.entity_id
             CROSS JOIN LATERAL (
                 SELECT sp.entity_id AS parent_id
                 UNION ALL SELECT id FROM media_entities
                 WHERE tv_parent_id = sp.entity_id AND type = 'Season'
             ) family
             JOIN catalog_entries child
               ON child.tv_parent_id = family.parent_id
              AND child.type = q.media_type
              AND child.index_number IS NOT DISTINCT FROM NULLIF(q.index_number, '')::integer
              AND (
                  q.media_type = 'Season'
                  OR (
                      child.parent_index_number IS NOT DISTINCT FROM NULLIF(q.parent_index_number, '')::integer
                      AND child.index_number_end IS NOT DISTINCT FROM NULLIF(q.index_number_end, '')::integer
                  )
              )
            WHERE child.primary_version_id IS NOT NULL
            ORDER BY child.date_created ASC, child.id ASC"#,
        [
            providers.into(),
            ext_ids.into(),
            media_types.into(),
            parent_indices.into(),
            child_indices.into(),
            child_end_indices.into(),
        ],
    );
    Ok(
        fetch_all::<TvChildMigrationCandidateQueryRow>(&orm_db(pool), stmt)
            .await?
            .into_iter()
            .map(Into::into)
            .collect(),
    )
}

/// Loads local playback reporting metadata for verified version IDs.
pub async fn playback_history_item_meta_by_versions(
    pool: &PgPool,
    version_ids: &[i64],
) -> DbResult<HashMap<i64, PlaybackHistoryItemMeta>> {
    if version_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut query = versions();
    query
        .expr_as(Expr::col((MediaVersions, VerCol::Id)), "item_id")
        .column((MediaVersions, VerCol::EntityId))
        .column((MediaEntities, Catalog::SeriesId))
        .expr_as(Expr::col(("series", EntCol::Name)), "series_name")
        .join_as(
            JoinType::LeftJoin,
            MediaEntities,
            "series",
            Expr::col(("series", EntCol::Id)).equals((MediaEntities, Catalog::SeriesEntityId)),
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

pub async fn path_in_library_exists(pool: &PgPool, library_id: i64, path: &str) -> DbResult<bool> {
    let query = Query::select()
        .column(VerCol::Id)
        .from(MediaVersions)
        .and_where(VerCol::LibraryId.eq(library_id))
        .and_where(VerCol::Path.eq(path))
        .limit(1)
        .to_owned();
    Ok(fetch_optional_value::<i64>(&orm_db(pool), &query)
        .await?
        .is_some())
}

pub async fn get_by_path_in_library(
    pool: &PgPool,
    library_id: i64,
    path: &str,
) -> DbResult<Option<MediaItemRow>> {
    get_by_path_projected(pool, Some(library_id), path, MediaItemFields::default()).await
}

/// One snapshot per finalization page, so existing episode paths and new
/// insertions get the same cast/artwork eligibility on every import.
pub async fn locked_hierarchy_targets(pool: &PgPool, ids: &[i64]) -> DbResult<HashMap<i64, i64>> {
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
    column: impl sea_orm::sea_query::IntoIden,
) -> DbResult<Option<T>> {
    let mut query = versions();
    query
        .column((MediaEntities, column))
        .and_where(VerCol::Id.eq(id));
    fetch_optional_value(db, &query).await
}

/// Returns whether the canonical entity backing `version_id` has `is_locked = TRUE`.
pub async fn is_version_locked(pool: &PgPool, version_id: i64) -> DbResult<bool> {
    Ok(version_value(&orm_db(pool), version_id, EntCol::IsLocked)
        .await?
        .unwrap_or(false))
}

query_result! {
    #[derive(Debug)]
    pub struct ScannerMediaItemRow {
        pub id: i64,
        pub content_revision:i64,
        pub entity_id: i64,
        pub name: String,
        pub r#type: String,
        pub parent_id: Option<i64>,
        pub series_id: Option<i64>,
        pub season_id: Option<i64>,
        pub index_number: Option<i32>,
        pub index_number_end: Option<i32>,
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
    struct ScannerMediaItemQueryRow;
}

/// Compact batch projection for full-library reconciliation. Scanner decisions
/// do not need people, genres, chapters, or artwork arrays from the API
/// projection.
pub async fn get_scanner_items_by_paths(
    pool: &PgPool,
    library_id: i64,
    paths: &[String],
) -> DbResult<Vec<ScannerMediaItemRow>> {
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
                VerCol::ContentRevision,
                VerCol::MediaStreams,
                VerCol::Size,
                VerCol::StrmTarget,
            ]
            .map(|c| (MediaVersions, c)),
        )
        .column((MediaEntities, EntCol::Name))
        .column((MediaEntities, EntCol::Type))
        .column((MediaEntities, Catalog::ParentId))
        .column((MediaEntities, Catalog::SeriesId))
        .column((MediaEntities, Catalog::SeasonId))
        .column((MediaEntities, EntCol::IndexNumber))
        .column((MediaEntities, EntCol::IndexNumberEnd))
        .column((MediaEntities, Catalog::ParentIndexNumber))
        .column((MediaEntities, EntCol::ProductionYear))
        .column((MediaEntities, Catalog::ProviderIds))
        .column((MediaEntities, Catalog::ImageTags))
        .column((MediaEntities, Catalog::BackdropImageTags))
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

query_result! {
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct DeleteCandidateRow {
        pub id: i64,
        pub path: String,
        pub item_type: String,
        pub season_id: Option<i64>,
        pub series_id: Option<i64>,
    }
    #[derive(FromQueryResult)]
    struct DeleteCandidateQueryRow;
}

/// Lightweight 5-column projection for realtime file and directory delete
/// confirmation, avoiding `media_streams`, `extra_data`, and artwork JSONB
/// hydration during watcher deletion paths.
pub async fn delete_candidates_by_paths(
    pool: &PgPool,
    library_id: i64,
    paths: &[String],
) -> DbResult<Vec<DeleteCandidateRow>> {
    if paths.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = versions();
    query
        .columns([VerCol::Id, VerCol::Path].map(|c| (MediaVersions, c)))
        .expr_as(Expr::col((MediaEntities, EntCol::Type)), "item_type")
        .column((MediaEntities, Catalog::SeasonId))
        .column((MediaEntities, Catalog::SeriesId))
        .and_where(VerCol::LibraryId.eq(library_id))
        .and_where(VerCol::Path.is_not_null())
        .and_where(col_eq_any(VerCol::Path, paths.to_vec()));
    Ok(fetch_rows::<DeleteCandidateQueryRow>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

/// Resolve the canonical entity currently attached to an externally
/// addressable version item.
pub async fn entity_id_for_version(pool: &PgPool, version_id: i64) -> DbResult<Option<i64>> {
    let query = Query::select()
        .column(VerCol::EntityId)
        .from(MediaVersions)
        .and_where(VerCol::Id.eq(version_id))
        .to_owned();
    fetch_optional_value(&orm_db(pool), &query).await
}

/// Resolve the canonical `content_id` for each requested version ID.
pub async fn content_ids_for_versions(
    pool: &PgPool,
    version_ids: &[i64],
) -> DbResult<HashMap<i64, i64>> {
    if version_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut query = versions();
    query
        .column((MediaVersions, VerCol::Id))
        .column((MediaEntities, EntCol::ContentId))
        .and_where(col_eq_any(VerCol::Id, version_ids.to_vec()));
    Ok(fetch_values(&orm_db(pool), &query)
        .await?
        .into_iter()
        .collect())
}

/// Filter a batch of candidate version IDs down to the ones that currently
/// exist in `media_versions`.
pub async fn existing_version_ids(pool: &PgPool, ids: &[i64]) -> DbResult<Vec<i64>> {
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

/// Bulk membership checks only need IDs. The composite entity/library FK
/// lets us check library grants on the version even without joining metadata.
pub async fn visible_version_ids(
    pool: &PgPool,
    ids: &[i64],
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<HashSet<i64>> {
    if ids.is_empty() || library_ids.is_empty() {
        return Ok(HashSet::new());
    }
    let mut query = Query::select();
    query
        .column((MediaVersions, VerCol::Id))
        .from(MediaVersions)
        .and_where(col_eq_any(VerCol::Id, ids.to_vec()))
        .and_where(col_eq_any(VerCol::LibraryId, library_ids.to_vec()));
    if policy.is_restricted() {
        query
            .inner_join(
                MediaEntities,
                Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)),
            )
            .cond_where(seaorm_visibility_condition("media_entities", policy));
    }
    Ok(fetch_values::<i64>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .collect())
}

/// Read the `provider_ids` JSON object for the entity backing a version.
pub async fn get_provider_ids_for_version(
    pool: &PgPool,
    version_id: i64,
) -> DbResult<Option<JsonValue>> {
    version_value(&orm_db(pool), version_id, Catalog::ProviderIds).await
}

/// Return one representative version and its type per entity, parents first.
pub async fn get_recursive_refresh_version_ids(
    pool: &PgPool,
    item_id: i64,
    item_type: &str,
) -> DbResult<Vec<(i64, String)>> {
    if !matches!(item_type, "Series" | "Season") {
        return Ok(vec![(item_id, item_type.to_owned())]);
    }
    let sql = format!(
        r#"WITH targets AS (
               SELECT DISTINCT ON (version.entity_id)
                      version.id, entity.type, entity.parent_index_number,
                      entity.index_number, entity.sort_name, entity.name
                 FROM media_versions version
                 JOIN catalog_entries entity ON entity.id = version.entity_id
                WHERE version.id IN ({TREE_VERSION_IDS})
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
pub async fn list_episode_intros(pool: &PgPool) -> DbResult<Vec<(i64, String, i64, i64)>> {
    let path: Expr = Func::coalesce([Expr::col(VerCol::Path), Expr::Constant("".into())]).into();
    let start: Expr =
        Func::coalesce([Expr::col(VerCol::IntroStartTicks), Expr::Constant(0.into())]).into();
    let query = Query::select()
        .column((MediaVersions, VerCol::Id))
        .expr(path.clone())
        .expr(start.clone())
        .column(VerCol::IntroEndTicks)
        .from(MediaVersions)
        .inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(Expr::col((MediaEntities, EntCol::Type)).eq(Expr::Constant("Episode".into())))
        .and_where(VerCol::IntroEndTicks.is_not_null())
        .and_where(Expr::col((MediaVersions, VerCol::IntroEndTicks)).gt(start))
        .order_by_expr(path, Order::Asc)
        .order_by((MediaVersions, VerCol::Id), Order::Asc)
        .to_owned();
    fetch_values(&orm_db(pool), &query).await
}

// Refresh, playback and deletion must agree on structural membership. Resolve
// the requested version to its folder even when it is not the primary one.
// Only ordinary directories own children through the browsing relationship.
const TREE_VERSION_IDS: &str = r#"WITH root AS (
    SELECT v.id, e.id AS entity_id, e.type, e.primary_version_id
    FROM media_versions v JOIN media_entities e ON e.id = v.entity_id
    WHERE v.id = $1
)
SELECT id FROM root
UNION ALL
SELECT v.id FROM root
JOIN tv_folder_scope scope ON scope.folder_id = root.primary_version_id
JOIN media_entities child ON child.tv_parent_id = scope.parent_entity_id
JOIN media_versions v ON v.entity_id = child.id
UNION ALL
SELECT v.id FROM root
JOIN media_entities child ON child.browse_parent_id = root.entity_id
JOIN media_versions v ON v.entity_id = child.id
WHERE root.type NOT IN ('Series', 'Season')"#;

pub(super) fn item_tree(item_id: i64) -> SelectStatement {
    versions()
        .and_where(Expr::cust_with_values(
            format!("media_versions.id IN ({TREE_VERSION_IDS})"),
            [item_id],
        ))
        .take()
}

pub(super) async fn all_versions_visible_on(
    db: &impl ConnectionTrait,
    library: i64,
    ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<bool> {
    if !policy.is_restricted() {
        return Ok(true);
    }
    let query = versions()
        .expr(Expr::cust("COUNT(*)"))
        .and_where(VerCol::LibraryId.eq(library))
        .and_where(col_eq_any(VerCol::Id, ids.to_vec()))
        .cond_where(seaorm_visibility_condition("media_entities", policy))
        .take();
    Ok(fetch_optional_value::<i64>(db, &query).await? == Some(ids.len() as i64))
}

pub async fn removal_is_visible(
    pool: &PgPool,
    library: i64,
    versions: &[(i64, Option<String>)],
    policy: VisibilityPolicy<'_>,
) -> DbResult<bool> {
    if !policy.is_restricted() {
        return Ok(true);
    }
    let ids: Vec<_> = versions.iter().map(|v| v.0).collect();
    all_versions_visible_on(&orm_db(pool), library, &ids, policy).await
}

/// An entity is constrained to a single library. A deletion only needs
/// version IDs and their exact observed paths, including pathless nodes.
pub async fn version_paths_for_entity(
    pool: &PgPool,
    library_id: i64,
    entity_id: i64,
) -> DbResult<Vec<(i64, Option<String>)>> {
    let query = Query::select()
        .columns([VerCol::Id, VerCol::Path])
        .from(MediaVersions)
        .and_where(VerCol::EntityId.eq(entity_id))
        .and_where(VerCol::LibraryId.eq(library_id))
        .order_by(VerCol::Id, Order::Asc)
        .take();
    fetch_values(&orm_db(pool), &query).await
}

/// Read both halves of the deletion plan from one PostgreSQL snapshot.
/// Never follow a stale parent link into a different library.
pub async fn removal_candidates(
    pool: &PgPool,
    library_id: i64,
    item_id: i64,
) -> DbResult<Vec<(i64, Option<String>)>> {
    let mut query = item_tree(item_id);
    query
        .column((MediaVersions, VerCol::Id))
        .column((MediaVersions, VerCol::Path))
        .and_where(VerCol::LibraryId.eq(library_id))
        .order_by((MediaVersions, VerCol::Id), Order::Asc);
    fetch_values(&orm_db(pool), &query).await
}

/// Collect distinct non-null filesystem paths for a folder item and all descendants.
pub async fn get_item_tree_paths(pool: &PgPool, item_id: i64) -> DbResult<Vec<String>> {
    let mut query = item_tree(item_id);
    query
        .distinct()
        .column((MediaVersions, VerCol::Path))
        .and_where(VerCol::Path.is_not_null())
        .order_by((MediaVersions, VerCol::Path), Order::Asc);
    fetch_values(&orm_db(pool), &query).await
}

/// Ordered (version, shared content) IDs for a folder and its visible descendants.
pub async fn get_item_tree_ids(
    pool: &PgPool,
    item_id: i64,
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<(i64, i64)>> {
    let mut query = item_tree(item_id);
    query
        .column((MediaVersions, VerCol::Id))
        .column((MediaEntities, EntCol::ContentId))
        .cond_where(seaorm_visibility_condition("media_entities", policy))
        .order_by((MediaVersions, VerCol::Id), Order::Asc);
    fetch_values(&orm_db(pool), &query).await
}

/// Ordered primary episode version IDs grouped by `series_id` (one entry per
/// logical Episode `content_id` so multi-version episodes — even before
/// remote scraping merges separate entities — do not duplicate when expanding a
/// Series into a playlist or played batch).
pub async fn get_episode_ids_by_series(
    pool: &PgPool,
    series_ids: &[i64],
) -> DbResult<HashMap<i64, Vec<i64>>> {
    ordered_episode_ids(&orm_db(pool), series_ids, "Series").await
}

/// Ordered primary episode version IDs grouped by `season_id` (one entry per
/// logical Episode `content_id`).
pub async fn get_episode_ids_by_seasons(
    pool: &PgPool,
    season_ids: &[i64],
) -> DbResult<HashMap<i64, Vec<i64>>> {
    ordered_episode_ids(&orm_db(pool), season_ids, "Season").await
}

async fn ordered_episode_ids(
    db: &DatabaseConnection,
    parent_ids: &[i64],
    kind: &str,
) -> DbResult<HashMap<i64, Vec<i64>>> {
    if parent_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let sql = episode_groups_sql("scope.folder_id = ANY($1) AND scope.folder_type = $2");
    // arch-guard: allow-raw-sql(DISTINCT ON picks one logical episode per parent before ordered aggregation)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        [parent_ids.to_vec().into(), kind.into()],
    );
    db.query_all_raw(stmt)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_many_by_index().map_err(orm_err))
        .collect()
}

// Choose the representative before sorting episodes, even for a single result.
const EPISODE_ORDER: &str =
    "season_number NULLS LAST, index_number NULLS LAST, sort_name NULLS LAST, name, id";

fn logical_episodes_sql(predicate: &str) -> String {
    format!(
        r#"WITH logical_episodes AS (
               SELECT DISTINCT ON (scope.folder_id, entity.content_id)
                      scope.folder_id,
                      entity.primary_version_id,
                      CASE WHEN scope.folder_type = 'Series' THEN entity.parent_index_number END AS season_number,
                      entity.index_number, entity.sort_name, entity.name, entity.id
                 FROM tv_folder_scope scope
                 JOIN catalog_entries entity ON entity.tv_parent_id = scope.parent_entity_id
                WHERE entity.type = 'Episode' AND {predicate}
                  AND entity.primary_version_id IS NOT NULL
                ORDER BY scope.folder_id, entity.content_id, entity.date_created ASC, entity.id ASC
           )"#
    )
}

fn episode_groups_sql(predicate: &str) -> String {
    let episodes = logical_episodes_sql(predicate);
    format!(
        r#"{episodes}
           SELECT folder_id AS parent_id, ARRAY_AGG(primary_version_id ORDER BY {EPISODE_ORDER}) AS episode_ids
             FROM logical_episodes
            GROUP BY folder_id"#
    )
}

/// The same first file as playlist expansion, without aggregating every ID.
pub async fn first_episode(
    pool: &PgPool,
    folder_id: i64,
    kind: &str,
) -> DbResult<Option<MediaItemRow>> {
    let episodes = logical_episodes_sql("scope.folder_id = $1 AND scope.folder_type = $2");
    let first = Expr::cust_with_values(
        format!(
            "media_versions.id = ({episodes}
             SELECT primary_version_id FROM logical_episodes ORDER BY {EPISODE_ORDER} LIMIT 1)"
        ),
        [sea_orm::Value::from(folder_id), kind.into()],
    );
    fetch_item(
        &orm_db(pool),
        versions().and_where(first),
        MediaItemFields {
            images: false,
            ..MediaItemFields::BASIC
        },
    )
    .await
}

query_result! {
    pub struct PlaylistTarget {
        pub id: i64,
        pub library_id: i64,
        pub item_ids: Vec<i64>,
    }
    #[derive(FromQueryResult)]
    struct PlaylistTargetQueryRow;
}

/// Resolve files and expand both kinds of TV folders in one snapshot. Only
/// requested folders participate in the logical episode grouping above.
pub async fn playlist_targets(
    pool: &PgPool,
    ids: &[i64],
) -> DbResult<HashMap<i64, PlaylistTarget>> {
    let children = episode_groups_sql("scope.folder_id IN (SELECT id FROM targets)");
    // arch-guard: allow-raw-sql(Playlist expansion groups all requested TV folders in one snapshot)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!(
            r#"WITH targets AS (
               SELECT version.id, media_items.type, media_items.library_id
               FROM media_versions version JOIN catalog_entries media_items ON media_items.id = version.entity_id
               WHERE version.id = ANY($1)
           ), children AS ({children})
           SELECT t.id, t.library_id,
                  CASE WHEN t.type IN ('Series', 'Season')
                       THEN COALESCE(c.episode_ids, ARRAY[]::bigint[])
                       ELSE ARRAY[t.id] END AS item_ids
           FROM targets t LEFT JOIN children c ON c.parent_id = t.id"#
        ),
        [ids.to_vec().into()],
    );
    let rows = fetch_all::<PlaylistTargetQueryRow>(&orm_db(pool), stmt).await?;
    Ok(rows.into_iter().map(|row| (row.id, row.into())).collect())
}

/// Policy-aware variant of [`playlist_targets`] that enforces library scope and
/// visibility policy on both the requested targets and any expanded TV folder
/// episodes BEFORE `DISTINCT ON` picks one representative per logical episode
/// `content_id`. Unauthorized and restricted targets are omitted identically to
/// nonexistent IDs so callers cannot distinguish between the two.
pub async fn playlist_targets_with_policy(
    pool: &PgPool,
    ids: &[i64],
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<HashMap<i64, PlaylistTarget>> {
    if ids.is_empty() || visible_library_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let (normalized_tags, child_policy_filter) = positional_policy_filter(
        "entity",
        3,
        policy.blocked_tags,
        policy.tag_blocking_mode_inclusive,
        policy.block_unrated,
    );
    let (_, target_policy_filter) = positional_policy_filter(
        "media_items",
        3,
        policy.blocked_tags,
        policy.tag_blocking_mode_inclusive,
        policy.block_unrated,
    );
    let predicate = format!(
        "scope.folder_id IN (SELECT id FROM targets) AND entity.library_id = ANY($2) AND ({child_policy_filter})"
    );
    let children = episode_groups_sql(&predicate);
    // arch-guard: allow-raw-sql(Playlist expansion enforces library/visibility policy on targets and before DISTINCT ON logical episode selection)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!(
            r#"WITH targets AS (
               SELECT version.id, media_items.type, media_items.library_id
               FROM media_versions version JOIN catalog_entries media_items ON media_items.id = version.entity_id
               WHERE version.id = ANY($1)
                 AND media_items.library_id = ANY($2)
                 AND ({target_policy_filter})
           ), children AS ({children})
           SELECT t.id, t.library_id,
                  CASE WHEN t.type IN ('Series', 'Season')
                       THEN COALESCE(c.episode_ids, ARRAY[]::bigint[])
                       ELSE ARRAY[t.id] END AS item_ids
           FROM targets t LEFT JOIN children c ON c.parent_id = t.id"#
        ),
        [
            ids.to_vec().into(),
            visible_library_ids.to_vec().into(),
            policy.parental_rating_limit.into(),
            normalized_tags.into(),
            policy.tag_blocking_mode_inclusive.into(),
        ],
    );
    let rows = fetch_all::<PlaylistTargetQueryRow>(&orm_db(pool), stmt).await?;
    Ok(rows.into_iter().map(|row| (row.id, row.into())).collect())
}

/// Expands a virtual library's matched catalog entity IDs (Movies, Series, etc.)
/// into the visible playable entity IDs eligible for Resume: directly matched
/// non-folder items plus every visible playable Episode under matched Series or
/// Seasons (including versionless intermediate seasons).
pub async fn expand_playable_scope_entity_ids(
    pool: &PgPool,
    matched_entity_ids: &[i64],
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<i64>> {
    if matched_entity_ids.is_empty() || visible_library_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut direct = Query::select();
    direct
        .column(("e", EntCol::Id))
        .from_as(MediaEntities, "e")
        .and_where(Expr::col(("e", EntCol::Id)).eq(PgFunc::any(matched_entity_ids.to_vec())))
        .and_where(Expr::cust("e.type NOT IN ('Series', 'Season')"))
        .and_where(Expr::col(("e", EntCol::PrimaryVersionId)).is_not_null())
        .and_where(
            Expr::col(("e", EntCol::LibraryId)).eq(PgFunc::any(visible_library_ids.to_vec())),
        )
        .cond_where(seaorm_visibility_condition("e", policy));

    let seasons = Query::select()
        .column(("sn", EntCol::Id))
        .from_as(MediaEntities, "sn")
        .and_where(Expr::cust("sn.type = 'Season'"))
        .and_where(
            Expr::col(("sn", EntCol::TvParentId)).eq(PgFunc::any(matched_entity_ids.to_vec())),
        )
        .take();

    let mut episodes = Query::select();
    episodes
        .column(("ep", EntCol::Id))
        .from_as(MediaEntities, "ep")
        .and_where(Expr::cust("ep.type = 'Episode'"))
        .and_where(Expr::col(("ep", EntCol::PrimaryVersionId)).is_not_null())
        .and_where(
            Expr::col(("ep", EntCol::LibraryId)).eq(PgFunc::any(visible_library_ids.to_vec())),
        )
        .cond_where(
            Condition::any()
                .add(
                    Expr::col(("ep", EntCol::TvParentId))
                        .eq(PgFunc::any(matched_entity_ids.to_vec())),
                )
                .add(Expr::col(("ep", EntCol::TvParentId)).in_subquery(seasons)),
        )
        .cond_where(seaorm_visibility_condition("ep", policy));

    direct.union(UnionType::Distinct, episodes);
    fetch_values(&orm_db(pool), &direct).await
}

const RESUMABLE_CONTENT_FILTER_SQL: &str = "user_item_data.playback_position_ticks > 0
    AND user_item_data.played = FALSE
    AND user_item_data.hide_from_resume = FALSE
    AND user_item_data.last_played_date IS NOT NULL";

pub(super) fn playable_scope_for_virtual_query_select(
    rule_query: &ItemQuery,
    resumable_user_id: Option<Uuid>,
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> SelectStatement {
    let matched_cte = CommonTableExpression::new()
        .table_name("matched")
        .query(rule_query.unbounded_virtual_entity_subquery())
        .to_owned();
    let mut with_clause = WithClause::new();
    with_clause.cte(matched_cte);
    if let Some(uid) = resumable_user_id {
        let resumable = Query::select()
            .column(UserDataCol::ContentId)
            .from(UserItemData)
            .and_where(Expr::col((UserItemData, UserDataCol::UserId)).eq(uid))
            .and_where(Expr::cust(RESUMABLE_CONTENT_FILTER_SQL))
            .take();
        let resumable_cte = CommonTableExpression::new()
            .table_name("resumable_contents")
            .query(resumable)
            .to_owned();
        with_clause.cte(resumable_cte);
    }

    let matched_ids = || {
        Query::select()
            .column(("matched", "id"))
            .from("matched")
            .take()
    };
    let resumable_ids = || {
        Query::select()
            .column(("resumable_contents", "content_id"))
            .from("resumable_contents")
            .take()
    };

    let mut direct = Query::select();
    direct
        .with_cte(with_clause)
        .column(("e", EntCol::Id))
        .from_as(MediaEntities, "e")
        .and_where(Expr::col(("e", EntCol::Id)).in_subquery(matched_ids()))
        .and_where(Expr::cust("e.type NOT IN ('Series', 'Season')"))
        .and_where(Expr::col(("e", EntCol::PrimaryVersionId)).is_not_null())
        .and_where(
            Expr::col(("e", EntCol::LibraryId)).eq(PgFunc::any(visible_library_ids.to_vec())),
        )
        .cond_where(seaorm_visibility_condition("e", policy));
    if resumable_user_id.is_some() {
        direct.and_where(Expr::col(("e", EntCol::ContentId)).in_subquery(resumable_ids()));
    }

    let seasons = Query::select()
        .column(("sn", EntCol::Id))
        .from_as(MediaEntities, "sn")
        .and_where(Expr::cust("sn.type = 'Season'"))
        .and_where(Expr::col(("sn", EntCol::TvParentId)).in_subquery(matched_ids()))
        .take();

    let mut episodes = Query::select();
    episodes
        .column(("ep", EntCol::Id))
        .from_as(MediaEntities, "ep")
        .and_where(Expr::cust("ep.type = 'Episode'"))
        .and_where(Expr::col(("ep", EntCol::PrimaryVersionId)).is_not_null())
        .and_where(
            Expr::col(("ep", EntCol::LibraryId)).eq(PgFunc::any(visible_library_ids.to_vec())),
        )
        .cond_where(
            Condition::any()
                .add(Expr::col(("ep", EntCol::TvParentId)).in_subquery(matched_ids()))
                .add(Expr::col(("ep", EntCol::TvParentId)).in_subquery(seasons)),
        )
        .cond_where(seaorm_visibility_condition("ep", policy));
    if resumable_user_id.is_some() {
        episodes.and_where(Expr::col(("ep", EntCol::ContentId)).in_subquery(resumable_ids()));
    }

    direct.union(UnionType::Distinct, episodes);
    direct
}

pub(super) async fn expand_playable_scope_for_virtual_query(
    pool: &PgPool,
    rule_query: &ItemQuery,
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<i64>> {
    if rule_query.force_empty || visible_library_ids.is_empty() {
        return Ok(Vec::new());
    }
    let select =
        playable_scope_for_virtual_query_select(rule_query, None, visible_library_ids, policy);
    fetch_values(&orm_db(pool), &select).await
}

pub(super) async fn expand_resumable_playable_scope_for_virtual_query(
    pool: &PgPool,
    user_id: Uuid,
    rule_query: &ItemQuery,
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<i64>> {
    if rule_query.force_empty || visible_library_ids.is_empty() {
        return Ok(Vec::new());
    }
    let select = playable_scope_for_virtual_query_select(
        rule_query,
        Some(user_id),
        visible_library_ids,
        policy,
    );
    fetch_values(&orm_db(pool), &select).await
}

pub(super) fn collection_member_scope_for_virtual_query_select(
    rule_query: &ItemQuery,
) -> SelectStatement {
    let matched_cte = CommonTableExpression::new()
        .table_name("matched")
        .query(rule_query.unbounded_virtual_entity_subquery())
        .to_owned();
    let in_collection = Query::select()
        .expr(Expr::cust("1"))
        .from_as(CollectionItems, "ci")
        .and_where(Expr::col(("ci", CollItemCol::ContentId)).equals(("e", EntCol::ContentId)))
        .take();
    let mut select = Query::select();
    select
        .with_cte(WithClause::new().cte(matched_cte).to_owned())
        .distinct()
        .column(("e", EntCol::Id))
        .from_as(MediaEntities, "e")
        .and_where(
            Expr::col(("e", EntCol::Id)).in_subquery(
                Query::select()
                    .column(("matched", "id"))
                    .from("matched")
                    .take(),
            ),
        )
        .and_where(Expr::exists(in_collection));
    select
}

pub(super) async fn matching_collection_member_entity_ids_for_virtual_query(
    pool: &PgPool,
    rule_query: &ItemQuery,
) -> DbResult<Vec<i64>> {
    if rule_query.force_empty {
        return Ok(Vec::new());
    }
    let select = collection_member_scope_for_virtual_query_select(rule_query);
    fetch_values(&orm_db(pool), &select).await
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
) -> DbResult<Vec<MediaItemRow>> {
    get_similar_items_projected(
        pool,
        item_id,
        item_type,
        visible_libraries,
        rating_limit,
        policy_tags,
        policy_inclusive,
        limit,
        Default::default(),
    )
    .await
}

/// Read the persisted official rating of a canonical series entity directly by
/// its internal `media_entities.id`, independent of whether the series has a
/// public `primary_version_id`.
pub async fn get_entity_official_rating(pool: &PgPool, entity_id: i64) -> DbResult<Option<String>> {
    let query = Query::select()
        .column(EntCol::OfficialRating)
        .from(MediaEntities)
        .and_where(EntCol::Id.eq(entity_id))
        .and_where(EntCol::Type.eq("Series"))
        .to_owned();
    let row = orm_db(pool).query_one(&query).await.map_err(orm_err)?;
    let rating: Option<String> = row
        .map(|r| r.try_get("", "official_rating"))
        .transpose()
        .map_err(orm_err)?
        .flatten();
    Ok(rating
        .as_deref()
        .and_then(|value| crate::repo::non_empty_official_rating(Some(value)))
        .map(str::to_owned))
}

/// Read only the requested payload columns for [`get_similar_items`].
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
    fields: crate::repo::items::MediaItemFields,
) -> DbResult<Vec<MediaItemRow>> {
    get_similar_items_with_policy(
        pool,
        item_id,
        item_type,
        visible_libraries,
        VisibilityPolicy {
            parental_rating_limit: rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
            block_unrated: crate::repo::BlockedUnratedItems::NONE,
        },
        limit,
        fields,
    )
    .await
}

pub(super) fn similar_items_sql(item_type: &str, select_cols: &str, policy_filter: &str) -> String {
    let partial_genres_guard = if matches!(item_type, "Movie" | "Series") {
        "AND media_items.type = ANY(ARRAY['Movie'::text, 'Series'::text]) \
         AND jsonb_typeof(media_items.genres) = 'array' \
         AND media_items.genres <> '[]'::jsonb"
    } else {
        ""
    };
    format!(
        r#"WITH source AS (
               SELECT entity.content_id, entity.genres
                 FROM media_versions selected
                 JOIN media_entities entity ON entity.id = selected.entity_id
                WHERE selected.id = $1
                  AND jsonb_typeof(entity.genres) = 'array'
                  AND entity.genres <> '[]'::jsonb
           ), candidates AS (
               SELECT DISTINCT ON (media_items.content_id) media_items.id,
                      media_items.primary_version_id,
                      media_items.community_rating,
                      media_items.date_created
                 FROM media_entities media_items
                WHERE EXISTS (SELECT 1 FROM source)
                  AND media_items.primary_version_id IS NOT NULL
                  AND media_items.content_id <> (SELECT content_id FROM source)
                  AND media_items.type = $2
                  {partial_genres_guard}
                  AND media_items.library_id = ANY($4)
                  AND (media_items.type = 'Series' OR media_items.is_folder = FALSE)
                  AND media_items.genres ?| (
                      SELECT array_agg(genre)
                        FROM source
                        CROSS JOIN LATERAL jsonb_array_elements_text(
                            CASE WHEN jsonb_typeof(source.genres) = 'array' THEN source.genres
                                 ELSE '[]'::jsonb END
                        ) AS genres(genre)
                  )
                  AND {policy_filter}
                ORDER BY media_items.content_id, media_items.community_rating DESC NULLS LAST,
                         media_items.date_created DESC, media_items.id
           ), ranked_entities AS (
               SELECT * FROM candidates
               ORDER BY community_rating DESC NULLS LAST, date_created DESC, id
               LIMIT $3
           )
           SELECT {select_cols}
             FROM ranked_entities
             JOIN media_versions version ON version.id = ranked_entities.primary_version_id
             JOIN catalog_entries media_items ON media_items.id = ranked_entities.id
            ORDER BY ranked_entities.community_rating DESC NULLS LAST,
                     ranked_entities.date_created DESC,
                     ranked_entities.id ASC"#,
    )
}

/// Policy-aware variant of [`get_similar_items_projected`], enforcing
/// `MaxParentalRating`, `BlockedTags`, and `BlockUnratedItems`.
pub async fn get_similar_items_with_policy(
    pool: &PgPool,
    item_id: i64,
    item_type: &str,
    visible_libraries: &[i64],
    policy: VisibilityPolicy<'_>,
    limit: i64,
    fields: crate::repo::items::MediaItemFields,
) -> DbResult<Vec<MediaItemRow>> {
    if visible_libraries.is_empty() || limit <= 0 {
        return Ok(Vec::new());
    }
    let select_cols = media_item_select_list_sql("media_items", "version", fields);
    let (normalized_tags, policy_filter) = crate::repo::positional_policy_filter(
        "media_items",
        5,
        policy.blocked_tags,
        policy.tag_blocking_mode_inclusive,
        policy.block_unrated,
    );
    let rating_limit = policy.parental_rating_limit;
    let policy_inclusive = policy.tag_blocking_mode_inclusive;
    let similar_sql = similar_items_sql(item_type, &select_cols, &policy_filter);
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
    fetch_media_items_from_statement(&orm_db(pool), stmt, fields).await
}

fn physical_versions() -> SelectStatement {
    Query::select()
        .from(MediaVersions)
        .and_where(VerCol::Path.is_not_null())
        .and_where(Expr::col((MediaVersions, VerCol::IsSynthetic)).eq(Expr::Constant(false.into())))
        .to_owned()
}

async fn count_versions(db: &DatabaseConnection, query: &mut SelectStatement) -> DbResult<usize> {
    query.expr(Expr::cust("COUNT(*)"));
    let count: i64 = fetch_optional_value(db, query)
        .await?
        .ok_or_else(|| orm_err(sea_orm::DbErr::RecordNotFound("version count".into())))?;
    Ok(usize::try_from(std::cmp::max(count, 0)).unwrap_or(usize::MAX))
}

/// Count non-synthetic physical media versions in a library (used by mount-anomaly guard).
pub async fn count_library_physical_versions(pool: &PgPool, library_id: i64) -> DbResult<usize> {
    count_versions(
        &orm_db(pool),
        physical_versions().and_where(VerCol::LibraryId.eq(library_id)),
    )
    .await
}

/// Sweep in (library_id, id) index order. Chapter extraction needs the
/// existing markers as well as the lite projection's path and probe fields.
pub async fn list_library_video_items_after(
    pool: &PgPool,
    library_id: i64,
    item_types: &[&str],
    after_id: Option<i64>,
    limit: i64,
    fields: MediaItemFields,
) -> DbResult<Vec<MediaItemRow>> {
    if limit <= 0 || item_types.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = versions();
    query.and_where(VerCol::LibraryId.eq(library_id));
    if let Some(id) = after_id {
        query.and_where(VerCol::Id.gt(id));
    }
    apply_media_item_projection(
        &mut query,
        Alias::new("media_entities"),
        Alias::new("media_versions"),
        fields,
    );
    query
        .and_where(col_eq_any(
            EntCol::Type,
            item_types.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
        ))
        .and_where(Expr::col((MediaEntities, EntCol::IsFolder)).eq(Expr::Constant(false.into())))
        .order_by((MediaVersions, VerCol::Id), Order::Asc)
        .limit(limit as u64);
    orm_db(pool)
        .query_all(&query)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| decode_media_item_row(&row, fields))
        .collect()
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
) -> DbResult<Vec<(i64, String)>> {
    list_scoped_physical_paths_after(pool, library_id, &[], after_id, limit).await
}

/// Read IDs and observed paths together. A nonempty set of directory prefixes
/// limits the keyset walk without matching siblings or treating %/_ as globs.
pub async fn list_scoped_physical_paths_after(
    pool: &PgPool,
    library_id: i64,
    prefixes: &[&str],
    after_id: Option<i64>,
    limit: i64,
) -> DbResult<Vec<(i64, String)>> {
    let mut query = physical_versions();
    query
        .columns([VerCol::Id, VerCol::Path])
        .and_where(VerCol::LibraryId.eq(library_id));
    if !prefixes.is_empty() {
        let mut scope = Condition::any();
        for prefix in prefixes {
            scope = scope.add(path_under_prefix(prefix));
        }
        query.cond_where(scope);
    }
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
) -> DbResult<Option<MediaItemRow>> {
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
        MediaItemFields::default(),
    )
    .await
}

/// Look up an already-scraped Episode entity matching `(series_id, season, span)`
/// within `library_id` so newly ingested multi-version episode files can bind
/// directly without re-scraping remote providers.
///
/// Single-episode spans (`span.end().is_none()`) match rows with
/// `index_number_end IS NULL` and non-empty `provider_ids`. Multi-episode spans
/// intentionally do not hold single-episode direct provider bindings, so they
/// match exact `index_number_end = end` with populated scraped metadata or lock.
pub async fn find_scraped_episode_by_hierarchy(
    pool: &PgPool,
    library_id: i64,
    series_id: i64,
    season_number: i32,
    episode_span: emby_core::episode_range::EpisodeSpan,
) -> DbResult<Option<MediaItemRow>> {
    let mut query = primary_versions();
    query
        .and_where(EntCol::LibraryId.eq(library_id))
        .and_where(Expr::col((MediaEntities, EntCol::Type)).eq(Expr::Constant("Episode".into())))
        .and_where(EntCol::TvParentId.in_subquery(super::series_parent_ids(series_id)))
        .and_where(Expr::col((MediaEntities, Catalog::ParentIndexNumber)).eq(season_number))
        .and_where(EntCol::IndexNumber.eq(episode_span.start()));
    if let Some(end) = episode_span.end() {
        query
            .and_where(EntCol::IndexNumberEnd.eq(end))
            .and_where(Expr::cust(
                "(media_entities.is_locked = TRUE \
                  OR NULLIF(public.linlang_trim_ws(media_entities.overview), '') IS NOT NULL \
                  OR media_entities.premiere_date IS NOT NULL \
                  OR media_entities.community_rating IS NOT NULL \
                  OR media_entities.external_urls <> '[]'::jsonb \
                  OR media_entities.genres <> '[]'::jsonb \
                  OR EXISTS (SELECT 1 FROM person_credits pc WHERE pc.entity_id = media_entities.id))",
            ));
    } else {
        query
            .and_where(EntCol::IndexNumberEnd.is_null())
            .and_where(Expr::cust("media_entities.provider_ids <> '{}'::jsonb"));
    }
    query
        .order_by((MediaEntities, EntCol::DateCreated), Order::Asc)
        .order_by((MediaVersions, VerCol::Id), Order::Asc);
    fetch_item(&orm_db(pool), &mut query, MediaItemFields::default()).await
}

// Scanner planning uses provider identity and artwork, but never cast,
// chapters, streams or taxonomy to resolve a series or season.
const SCAN_FOLDER_FIELDS: MediaItemFields = MediaItemFields {
    provider_ids: true,
    ..MediaItemFields::BASIC
};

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
) -> DbResult<Option<MediaItemRow>> {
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
        SCAN_FOLDER_FIELDS,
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
) -> DbResult<Option<MediaItemRow>> {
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
    fetch_item(&orm_db(pool), &mut query, SCAN_FOLDER_FIELDS).await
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
) -> DbResult<Option<MediaItemRow>> {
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
    fetch_item(&orm_db(pool), &mut query, SCAN_FOLDER_FIELDS).await
}

/// Look up an existing scanner-owned synthetic `Season` container by series and
/// optional season number (matching "Season Unknown" only when the number is NULL).
pub async fn find_synthetic_season_by_number(
    pool: &PgPool,
    library_id: i64,
    series_id: i64,
    season_number: Option<i32>,
) -> DbResult<Option<MediaItemRow>> {
    let number = match season_number {
        Some(n) => EntCol::IndexNumber.eq(n),
        None => EntCol::IndexNumber.is_null(),
    };
    fetch_item(
        &orm_db(pool),
        synthetic_folders(library_id, "Season")
            .and_where(EntCol::TvParentId.in_subquery(super::series_parent_ids(series_id)))
            .and_where(number),
        SCAN_FOLDER_FIELDS,
    )
    .await
}

query_result! {
    #[derive(Debug)]
    pub struct MarkerSeriesRow {
        pub id: i64,
        pub name: String,
        pub provider_ids: JsonValue,
    }
    #[derive(FromQueryResult)]
    struct MarkerSeriesQueryRow;
}

query_result! {
    #[derive(Debug)]
    pub struct MarkerEpisodeRow {
        pub id: i64,
        pub library_id: i64,
        pub content_revision: i64,
        pub path: Option<String>,
        pub strm_target: Option<String>,
        pub run_time_ticks: Option<i64>,
        pub parent_index_number: Option<i32>,
        pub index_number: Option<i32>,
        pub intro_end_ticks: Option<i64>,
        pub credits_start_ticks: Option<i64>,
    }
    #[derive(FromQueryResult)]
    struct MarkerEpisodeQueryRow;
}

pub async fn list_marker_series(
    pool: &PgPool,
    library_ids: &[i64],
    series_ids: Option<&HashSet<i64>>,
) -> DbResult<Vec<MarkerSeriesRow>> {
    if library_ids.is_empty() || series_ids.is_some_and(HashSet::is_empty) {
        return Ok(Vec::new());
    }
    let mut query = versions();
    if let Some(ids) = series_ids {
        query.and_where(col_eq_any(
            VerCol::Id,
            ids.iter().copied().collect::<Vec<_>>(),
        ));
    }
    query
        .column((MediaVersions, VerCol::Id))
        .column((MediaEntities, EntCol::Name))
        .column((MediaEntities, Catalog::ProviderIds))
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
) -> DbResult<Vec<MarkerEpisodeRow>> {
    let mut query = versions();
    query
        .columns(
            [
                VerCol::Id,
                VerCol::LibraryId,
                VerCol::ContentRevision,
                VerCol::Path,
                VerCol::StrmTarget,
                VerCol::RunTimeTicks,
                VerCol::IntroEndTicks,
                VerCol::CreditsStartTicks,
            ]
            .map(|c| (MediaVersions, c)),
        )
        .column((MediaEntities, Catalog::ParentIndexNumber))
        .column((MediaEntities, EntCol::IndexNumber))
        .and_where(Expr::col((MediaEntities, EntCol::Type)).eq(Expr::Constant("Episode".into())))
        .and_where(EntCol::TvParentId.in_subquery(super::series_parent_ids(series_id)))
        .order_by((MediaEntities, Catalog::ParentIndexNumber), Order::Asc)
        .order_by((MediaEntities, EntCol::IndexNumber), Order::Asc)
        .order_by((MediaVersions, VerCol::Id), Order::Asc);
    Ok(fetch_rows::<MarkerEpisodeQueryRow>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

query_result! {
    #[derive(Debug, Clone)]
    pub struct CatchUpEpisodeRow {
        pub id: i64,
        pub name: String,
        pub overview: Option<String>,
        pub image_tags: JsonValue,
        pub locked_fields: JsonValue,
        pub production_year: Option<i32>,
        pub index_number: Option<i32>,
        pub path: Option<String>,
        pub date_created: chrono::DateTime<chrono::Utc>,
    }
    #[derive(FromQueryResult)]
    struct CatchUpEpisodeQueryRow;
}

fn recent_episodes_for_catch_up_query(
    library_id: i64,
    lookback_days: i32,
    cursor: Option<(chrono::DateTime<chrono::Utc>, i64)>,
    limit: i64,
) -> SelectStatement {
    let days = lookback_days.clamp(1, 365);
    let since = Expr::cust_with_values("NOW() - make_interval(days => $1)", [days]);
    let mut query = primary_versions();
    query
        .columns([VerCol::Id, VerCol::Path].map(|c| (MediaVersions, c)))
        .column((MediaEntities, EntCol::Name))
        .column((MediaEntities, EntCol::Overview))
        .column((MediaEntities, Catalog::ImageTags))
        .column((MediaEntities, EntCol::LockedFields))
        .column((MediaEntities, EntCol::ProductionYear))
        .column((MediaEntities, EntCol::IndexNumber))
        .column((MediaEntities, EntCol::DateCreated))
        .and_where(EntCol::LibraryId.eq(library_id))
        .and_where(Expr::col((MediaEntities, EntCol::Type)).eq(Expr::Constant("Episode".into())))
        .and_where(Expr::col((MediaEntities, EntCol::IsLocked)).eq(Expr::Constant(false.into())))
        .cond_where(
            Condition::any()
                .add(Expr::col((MediaEntities, EntCol::ScrapeStatus)).is_null())
                .add(Expr::col((MediaEntities, EntCol::ScrapeStatus)).is_in(["ok", "no_match"]))
                .add(
                    Condition::all()
                        .add(Expr::col((MediaEntities, EntCol::ScrapeStatus)).eq("failed"))
                        .add(Expr::col((MediaEntities, EntCol::ScrapeNextRetryAt)).is_not_null()),
                ),
        )
        .and_where(
            EntCol::ScrapeNextRetryAt.is_null().or(Expr::col((
                MediaEntities,
                EntCol::ScrapeNextRetryAt,
            ))
            .lte(Expr::cust("NOW()"))),
        )
        .and_where(Expr::cust(
            "NOT EXISTS ( \
                 SELECT 1 FROM metadata_scrape_queue q \
                 JOIN media_versions qv ON qv.id = q.version_id \
                 WHERE qv.entity_id = media_entities.id \
                   AND q.observed_type = media_entities.type \
             )",
        ))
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
    query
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
) -> DbResult<Vec<CatchUpEpisodeRow>> {
    let query = recent_episodes_for_catch_up_query(library_id, lookback_days, cursor, limit);
    Ok(fetch_rows::<CatchUpEpisodeQueryRow>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

fn path_under_prefix(dir_prefix: &str) -> Expr {
    Expr::cust_with_values(
        r"media_versions.path LIKE $1 ESCAPE '\'",
        [directory_like_pattern(dir_prefix)],
    )
}

pub(super) fn paths_under_prefix(library_id: i64, dir_prefix: &str) -> SelectStatement {
    let mut query = physical_versions();
    query
        .and_where(VerCol::LibraryId.eq(library_id))
        .and_where(path_under_prefix(dir_prefix));
    query
}

/// Only the affected TV parents can become empty after a directory is detached.
/// The browse hierarchy can differ from the canonical season/series.
pub(super) async fn parent_version_ids(
    tx: &impl ConnectionTrait,
    ids: &[i64],
) -> DbResult<Vec<i64>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = versions();
    query
        .distinct()
        .columns(
            [Catalog::ParentId, Catalog::SeasonId, Catalog::SeriesId]
                .map(|col| (MediaEntities, col)),
        )
        .and_where(col_eq_any(VerCol::Id, ids.to_owned()));
    let rows: Vec<(Option<i64>, Option<i64>, Option<i64>)> = fetch_values(tx, &query).await?;
    let mut parents: Vec<_> = rows
        .into_iter()
        .flat_map(|(a, b, c)| [a, b, c])
        .flatten()
        .collect();
    parents.sort_unstable();
    parents.dedup();
    Ok(parents)
}

/// Count all physical media file versions in `library_id` residing directly or
/// recursively under `dir_prefix`.
pub async fn count_library_paths_under_prefix(
    pool: &PgPool,
    library_id: i64,
    dir_prefix: &str,
) -> DbResult<usize> {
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
) -> DbResult<Vec<String>> {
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

    #[test]
    fn catch_up_query_pushes_retry_eligibility_queue_exclusion_and_locked_fields_before_limit() {
        use sea_orm::sea_query::PostgresQueryBuilder;

        let sql = super::recent_episodes_for_catch_up_query(10, 7, None, 500)
            .to_string(PostgresQueryBuilder);
        assert!(sql.contains("locked_fields"), "{sql}");
        assert!(sql.contains("metadata_scrape_queue"), "{sql}");
        assert!(sql.contains("NOT EXISTS"), "{sql}");
        assert!(sql.contains("scrape_status"), "{sql}");
        let queue_pos = sql.find("metadata_scrape_queue");
        let limit_pos = sql.find("LIMIT");
        assert!(
            matches!((queue_pos, limit_pos), (Some(q), Some(l)) if q < l),
            "queue exclusion must happen before LIMIT: {sql}"
        );
    }
}
