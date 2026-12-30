//! Watch history and resume queries constrained by library visibility.

use std::collections::HashMap;

use crate::error::DbResult;
use crate::projections::media_item::Catalog;
use chrono::Utc;
use sea_orm::{
    ColumnTrait, Condition, DbBackend, EntityTrait, ExprTrait, FromQueryResult, JoinType,
    PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, QueryTrait, Select, Statement,
    sea_query::{Alias, Expr, Func, Order, Query, SelectStatement, extension::postgres::PgFunc},
};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        user_item_data::{self, Column, Entity as UserItemData},
    },
    models::{MediaItemRow, UserItemDataRow},
    orm::{col_eq_any, col_in_scope, fetch_values, orm_db, orm_err},
    projections::media_item::{fetch_media_items_from_statement, media_item_select_list_sql},
    repo::{
        pagination::saturating_count,
        visibility::{VisibilityPolicy, positional_policy_filter, seaorm_visibility_condition},
    },
};

pub async fn get(pool: &PgPool, user_id: Uuid, item_id: i64) -> DbResult<Option<UserItemDataRow>> {
    Ok(get_for_user_and_ids(pool, user_id, &[item_id])
        .await?
        .remove(&item_id))
}

/// An authorized media row already carries the key shared by all its versions.
pub async fn get_by_content_id(
    pool: &PgPool,
    user_id: Uuid,
    content_id: i64,
) -> DbResult<Option<UserItemDataRow>> {
    let data = UserItemData::find_by_id((user_id, content_id))
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(data.map(Into::into))
}

/// The page query already resolved each version to its stable content key.
pub async fn get_by_content_ids(
    pool: &PgPool,
    user_id: Uuid,
    ids: Vec<i64>,
) -> DbResult<HashMap<i64, UserItemDataRow>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = UserItemData::find()
        .filter(Column::UserId.eq(user_id))
        .filter(col_eq_any(Column::ContentId, ids))
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows
        .into_iter()
        .map(|row| (row.content_id, row.into()))
        .collect())
}

/// Filter before choosing a copy, so an inaccessible earlier copy cannot shadow
/// the first visible one. The same correlated query backs the resume count.
fn visible_candidates(
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    needs_hierarchy_view: bool,
) -> SelectStatement {
    let mut select = Query::select();
    select.columns([
        (MediaEntities, EntCol::Id),
        (MediaEntities, EntCol::PrimaryVersionId),
    ]);
    if needs_hierarchy_view {
        select.from_as(Catalog::Table, MediaEntities);
    } else {
        select.from(MediaEntities);
    }
    select
        .and_where(
            Expr::col((MediaEntities, EntCol::ContentId)).equals((UserItemData, Column::ContentId)),
        )
        .and_where(EntCol::PrimaryVersionId.is_not_null())
        .and_where(col_in_scope(EntCol::LibraryId, library_ids.iter().copied()))
        .cond_where(seaorm_visibility_condition("media_entities", policy))
        .to_owned()
}

fn join_first_visible(select: &mut Select<UserItemData>, mut candidates: SelectStatement) {
    candidates
        .order_by((MediaEntities, EntCol::DateCreated), Order::Asc)
        .order_by((MediaEntities, EntCol::Id), Order::Asc)
        .limit(1);
    QueryTrait::query(select).join_lateral(
        JoinType::InnerJoin,
        candidates,
        Alias::new("resolved"),
        Expr::cust("TRUE"),
    );
}

/// Returns the most recently played visible primary media version IDs for
/// recommendation-style views.
///
/// Pushes library, parental-rating, and tag visibility predicates inside the
/// `LATERAL` candidate selector so a user with access only to Library B is
/// never shadowed by an earlier-created copy in Library A.
/// A virtual library narrows eligible copies before the history limit too.
pub async fn get_recently_played_item_ids_for_user(
    pool: &PgPool,
    user_id: Uuid,
    item_type: Option<&str>,
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    allowed_versions: Option<&[i64]>,
    limit: i64,
) -> DbResult<Vec<i64>> {
    if visible_library_ids.is_empty() || limit <= 0 {
        return Ok(Vec::new());
    }
    let mut candidates = visible_candidates(visible_library_ids, policy, false);
    if let Some(ids) = allowed_versions {
        candidates.and_where(col_in_scope(EntCol::PrimaryVersionId, ids.iter().copied()));
    }
    if let Some(item_type) = item_type {
        // Generic plans can only match the catalog partial indexes for literal types.
        candidates.and_where(match item_type {
            "Movie" | "Series" | "Episode" => EntCol::Type
                .into_expr()
                .eq(Expr::Constant(item_type.into())),
            _ => EntCol::Type.eq(item_type),
        });
    }
    let primary = Expr::col((Alias::new("resolved"), EntCol::PrimaryVersionId));
    let mut select = UserItemData::find()
        .select_only()
        .expr(primary.clone())
        .filter(Column::UserId.eq(user_id))
        .filter(Column::LastPlayedDate.is_not_null())
        .order_by_desc(Column::LastPlayedDate)
        .order_by_asc(primary)
        .limit(limit as u64);
    join_first_visible(&mut select, candidates);
    fetch_values(&orm_db(pool), select.as_query()).await
}

/// Loads playback state for a page of media version IDs in one query.
///
/// Every physical version of an entity shares its canonical `entity.content_id`,
/// so multi-version items automatically present unified playback, watched, and
/// favorite state without lateral sibling aggregation.
fn version_data(user_id: Uuid) -> Select<UserItemData> {
    let mut select = UserItemData::find().filter(Column::UserId.eq(user_id));
    QueryTrait::query(&mut select)
        .join(
            JoinType::InnerJoin,
            MediaEntities,
            Expr::col((MediaEntities, EntCol::ContentId)).equals((UserItemData, Column::ContentId)),
        )
        .join(
            JoinType::InnerJoin,
            MediaVersions,
            Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)),
        );
    select
}

/// Progress is shared by content, but the percentage denominator belongs
/// to the particular version selected by the client.
pub async fn get_with_runtime(
    pool: &PgPool,
    user_id: Uuid,
    item_id: i64,
) -> DbResult<Option<(UserItemDataRow, Option<i64>)>> {
    #[derive(FromQueryResult)]
    struct Progress {
        runtime: Option<i64>,
        #[sea_orm(nested)]
        data: user_item_data::Model,
    }

    let row = version_data(user_id)
        .column_as(VerCol::RunTimeTicks, "runtime")
        .filter(VerCol::Id.eq(item_id))
        .into_model::<Progress>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(|row| (row.data.into(), row.runtime)))
}

pub async fn get_for_user_and_ids(
    pool: &PgPool,
    user_id: Uuid,
    item_ids: &[i64],
) -> DbResult<HashMap<i64, UserItemDataRow>> {
    if item_ids.is_empty() {
        return Ok(HashMap::new());
    }

    #[derive(FromQueryResult)]
    struct VersionData {
        version_id: i64,
        #[sea_orm(nested)]
        data: user_item_data::Model,
    }

    let select = version_data(user_id)
        .column_as(VerCol::Id, "version_id")
        .filter(col_eq_any(VerCol::Id, item_ids.to_vec()));

    let rows = select
        .into_model::<VersionData>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows
        .into_iter()
        .map(|VersionData { version_id, data }| (version_id, data.into()))
        .collect())
}

impl From<user_item_data::Model> for UserItemDataRow {
    fn from(data: user_item_data::Model) -> Self {
        Self {
            user_id: data.user_id,
            content_id: data.content_id,
            playback_position_ticks: data.playback_position_ticks,
            play_count: data.play_count,
            is_favorite: data.is_favorite,
            played: data.played,
            last_played_date: data.last_played_date.map(|date| date.with_timezone(&Utc)),
            rating: data.rating,
            hide_from_resume: data.hide_from_resume,
        }
    }
}

// The page and count must both imply idx_user_item_data_resume_page even
// before PostgreSQL knows the parameter values of a generic plan.
const RESUME_DATA_FILTER_SQL: &str = "user_item_data.playback_position_ticks > 0
    AND user_item_data.played = FALSE
    AND user_item_data.hide_from_resume = FALSE
    AND user_item_data.last_played_date IS NOT NULL";

/// Reads one page of resumable items after applying the user's library,
/// parental-rating, and tag visibility policy in PostgreSQL.
///
/// Selects at most ONE deterministic visible entity per `user_item_data.content_id`
/// so a title existing in multiple visible libraries (e.g. 1080p + 4K libraries)
/// never occupies duplicate Continue Watching slots.
#[allow(clippy::too_many_arguments)]
pub async fn get_resume_item_page(
    pool: &PgPool,
    user_id: Uuid,
    library_ids: &[i64],
    parent_id: Option<i64>,
    include_item_types: Option<&[String]>,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    start_index: i64,
    limit: i64,
) -> DbResult<Vec<MediaItemRow>> {
    get_resume_item_page_projected(
        pool,
        user_id,
        library_ids,
        parent_id,
        include_item_types,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        start_index,
        limit,
        Default::default(),
    )
    .await
}

/// Read only the requested payload columns for [`get_resume_item_page`].
#[allow(clippy::too_many_arguments)]
pub async fn get_resume_item_page_projected(
    pool: &PgPool,
    user_id: Uuid,
    library_ids: &[i64],
    parent_id: Option<i64>,
    include_item_types: Option<&[String]>,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    start_index: i64,
    limit: i64,
    fields: crate::repo::items::MediaItemFields,
) -> DbResult<Vec<MediaItemRow>> {
    get_resume_item_page_with_policy(
        pool,
        user_id,
        library_ids,
        parent_id,
        None,
        include_item_types,
        VisibilityPolicy {
            parental_rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
            block_unrated: crate::repo::BlockedUnratedItems::NONE,
        },
        start_index,
        limit,
        fields,
    )
    .await
}

/// Policy- and virtual-library-scope-aware variant of [`get_resume_item_page_projected`].
///
/// When `scoped_entity_ids` is `Some`, only entities in that resolved scope
/// (such as a virtual library's matching movies and episodes of matching series)
/// are eligible. When `parent_id` is `None`, candidate selection reads
/// `media_entities` directly instead of the full `catalog_entries` view.
#[allow(clippy::too_many_arguments)]
pub async fn get_resume_item_page_with_policy(
    pool: &PgPool,
    user_id: Uuid,
    library_ids: &[i64],
    parent_id: Option<i64>,
    scoped_entity_ids: Option<&[i64]>,
    include_item_types: Option<&[String]>,
    policy: VisibilityPolicy<'_>,
    start_index: i64,
    limit: i64,
    fields: crate::repo::items::MediaItemFields,
) -> DbResult<Vec<MediaItemRow>> {
    if library_ids.is_empty() || limit <= 0 || scoped_entity_ids.is_some_and(<[i64]>::is_empty) {
        return Ok(Vec::new());
    }

    // Preserve the nine positional bindings used by the Home Resume plan probe
    // when no virtual-library entity scope is attached.
    let (normalized_tags, policy_filter) = positional_policy_filter(
        "candidate",
        5,
        policy.blocked_tags,
        policy.tag_blocking_mode_inclusive,
        policy.block_unrated,
    );
    let columns = media_item_select_list_sql("media_items", "version", fields);
    let candidate_source = if parent_id.is_some() {
        "catalog_entries candidate"
    } else {
        "media_entities candidate"
    };
    let parent_predicate = if parent_id.is_some() {
        "AND ($3::bigint IS NULL OR candidate.library_id = $3 OR candidate.parent_id = $3 \
         OR candidate.series_id = $3 OR candidate.season_id = $3)"
    } else {
        "AND ($3::bigint IS NULL OR candidate.library_id = $3)"
    };
    let scope_predicate = if scoped_entity_ids.is_some() {
        "AND candidate.id = ANY($10)"
    } else {
        ""
    };
    let sql = format!(
        r#"WITH paged AS (
               SELECT resolved.entity_id, resolved.version_id,
                      ROW_NUMBER() OVER (
                          ORDER BY user_item_data.last_played_date DESC, user_item_data.content_id ASC
                      ) AS ord
                 FROM user_item_data
                 JOIN LATERAL (
                     SELECT candidate.id AS entity_id,
                            COALESCE(preferred.id, candidate.primary_version_id) AS version_id
                       FROM {candidate_source}
                       LEFT JOIN media_versions preferred
                         ON preferred.id = user_item_data.resume_version_id
                        AND preferred.entity_id = candidate.id
                      WHERE candidate.content_id = user_item_data.content_id
                        AND candidate.primary_version_id IS NOT NULL
                        AND candidate.library_id = ANY($2)
                        {parent_predicate}
                        {scope_predicate}
                        AND ($4::text[] IS NULL OR LOWER(candidate.type) = ANY($4))
                        AND {policy_filter}
                      ORDER BY (preferred.id IS NOT NULL) DESC, candidate.date_created ASC, candidate.id ASC
                      LIMIT 1
                 ) resolved ON TRUE
                WHERE user_item_data.user_id = $1 AND {RESUME_DATA_FILTER_SQL}
                ORDER BY user_item_data.last_played_date DESC, user_item_data.content_id ASC
                OFFSET $8 LIMIT $9
           )
           SELECT {columns}
             FROM paged
             JOIN catalog_entries media_items ON media_items.id = paged.entity_id
             JOIN media_versions version ON version.id = paged.version_id
                                        AND version.entity_id = paged.entity_id
            ORDER BY paged.ord"#
    );
    let mut values: Vec<sea_orm::Value> = vec![
        user_id.into(),
        library_ids.to_vec().into(),
        parent_id.into(),
        include_item_types.map(|types| types.to_vec()).into(),
        policy.parental_rating_limit.into(),
        normalized_tags.into(),
        policy.tag_blocking_mode_inclusive.into(),
        Ord::max(start_index, 0).into(),
        limit.into(),
    ];
    if let Some(ids) = scoped_entity_ids {
        values.push(ids.to_vec().into());
    }
    // arch-guard: allow-raw-sql(LATERAL top-1 visible copy per key with fixed positional policy and pagination bindings)
    let statement = Statement::from_sql_and_values(DbBackend::Postgres, sql, values);

    fetch_media_items_from_statement(&orm_db(pool), statement, fields).await
}

/// Counts the exact same deduplicated visible resume scope as [`get_resume_item_page`].
#[allow(clippy::too_many_arguments)]
pub async fn count_resume_items(
    pool: &PgPool,
    user_id: Uuid,
    library_ids: &[i64],
    parent_id: Option<i64>,
    include_item_types: Option<&[String]>,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
) -> DbResult<i64> {
    count_resume_items_with_policy(
        pool,
        user_id,
        library_ids,
        parent_id,
        None,
        include_item_types,
        VisibilityPolicy {
            parental_rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
            block_unrated: crate::repo::BlockedUnratedItems::NONE,
        },
    )
    .await
}

/// Policy- and virtual-library-scope-aware variant of [`count_resume_items`].
#[allow(clippy::too_many_arguments)]
pub async fn count_resume_items_with_policy(
    pool: &PgPool,
    user_id: Uuid,
    library_ids: &[i64],
    parent_id: Option<i64>,
    scoped_entity_ids: Option<&[i64]>,
    include_item_types: Option<&[String]>,
    policy: VisibilityPolicy<'_>,
) -> DbResult<i64> {
    if library_ids.is_empty() || scoped_entity_ids.is_some_and(<[i64]>::is_empty) {
        return Ok(0);
    }

    let mut candidates = visible_candidates(library_ids, policy, parent_id.is_some());
    if let Some(parent) = parent_id {
        candidates.cond_where(
            Condition::any()
                .add(EntCol::LibraryId.eq(parent))
                .add(Expr::col((MediaEntities, Catalog::ParentId)).eq(parent))
                .add(Expr::col((MediaEntities, Catalog::SeriesId)).eq(parent))
                .add(Expr::col((MediaEntities, Catalog::SeasonId)).eq(parent)),
        );
    }
    if let Some(ids) = scoped_entity_ids {
        candidates.and_where(col_eq_any(EntCol::Id, ids.to_vec()));
    }
    if let Some(types) = include_item_types {
        candidates.and_where(
            Func::lower(Expr::col((MediaEntities, EntCol::Type))).eq(PgFunc::any(types.to_vec())),
        );
    }
    let count = UserItemData::find()
        .filter(Column::UserId.eq(user_id))
        .filter(Expr::cust(RESUME_DATA_FILTER_SQL))
        .filter(Expr::exists(candidates))
        .count(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(saturating_count(count))
}
