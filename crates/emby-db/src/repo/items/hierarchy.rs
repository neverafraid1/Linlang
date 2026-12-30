//! TV folder metadata/counts, library root entity counts, and NextUp queries.

use crate::error::DbResult;
use serde_json::Value as JsonValue;
use sqlx::PgPool;
use std::collections::HashMap;
use uuid::Uuid;

use crate::{
    entities::{
        images::{Column as ImageCol, Entity as Images},
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
    },
    models::MediaItemRow,
    orm::{col_eq_any, fetch_all, fetch_optional, fetch_values, orm_db, orm_err},
    projections::media_item::{
        fetch_counted_media_items_from_statement, media_item_select_list_sql,
    },
    repo::{VisibilityPolicy, positional_policy_filter, seaorm_visibility_condition},
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DbBackend, FromQueryResult, Statement, Value,
    sea_query::{Expr, Query, SelectStatement, UnionType},
};

/// Parent keys of direct and season-linked children for a public series ID.
/// Reverse lookups should not filter on catalog_entries' computed series_id.
pub(in crate::repo) fn series_parent_ids(series_id: i64) -> SelectStatement {
    use sea_orm::ExprTrait;
    Query::select()
        .column("parent_entity_id")
        .from("tv_folder_scope")
        .and_where(Expr::col("folder_id").eq(series_id))
        .and_where(Expr::col("folder_type").eq(Expr::Constant("Series".into())))
        .take()
}

/// Writes already hold entity IDs. A show has direct children and episodes
/// under its seasons. A season only has direct children. Neither needs the
/// computed series ID or a primary version to discover descendants.
pub(super) fn tv_descendant_ids(roots: &[i64]) -> SelectStatement {
    let mut children = Query::select()
        .column(EntCol::Id)
        .from(MediaEntities)
        .and_where(col_eq_any(EntCol::TvParentId, roots.to_vec()))
        .take();
    let mut seasons = children.clone();
    seasons.and_where(EntCol::Type.eq("Season"));
    let episodes = Query::select()
        .column(EntCol::Id)
        .from(MediaEntities)
        .and_where(EntCol::TvParentId.in_subquery(seasons))
        .take();
    children.union(UnionType::All, episodes).take()
}

query_result! {
    #[derive(Debug, Clone, Copy)]
    pub struct TvFolderCountRow {
        pub item_id: i64,
        pub child_count: i64,
        pub recursive_item_count: i64,
        pub series_season_count: i64,
        pub series_episode_count: i64,
        pub unplayed_item_count: i64,
    }
    #[derive(FromQueryResult)]
    struct TvFolderCountQueryRow;
}

// Each query selects children as "entity". Bind visibility at that level,
// before ranking, choosing a path, or aggregating the visible children.
fn tv_child_filter(mut params: Vec<Value>, policy: VisibilityPolicy<'_>) -> (String, Vec<Value>) {
    let (tags, filter) = positional_policy_filter(
        "entity",
        params.len() + 1,
        policy.blocked_tags,
        policy.tag_blocking_mode_inclusive,
        policy.block_unrated,
    );
    params.extend([
        policy.parental_rating_limit.into(),
        tags.into(),
        policy.tag_blocking_mode_inclusive.into(),
    ]);
    (filter, params)
}

/// Fetch one representative Episode file path for each requested Series/Season
/// so TV folders can derive their folder path when not persisted directly.
pub async fn get_tv_folder_child_paths(
    pool: &PgPool,
    series_ids: &[i64],
    season_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<HashMap<i64, Option<String>>> {
    if series_ids.is_empty() && season_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let (policy_filter, params) = tv_child_filter(
        vec![series_ids.to_vec().into(), season_ids.to_vec().into()],
        policy,
    );
    // arch-guard: allow-raw-sql(UNNEST retains empty TV folders for correlated first-path probes)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!(
            r#"SELECT target.id AS item_id,
                (SELECT version.path
                 FROM tv_folder_scope scope
                 JOIN catalog_entries entity ON entity.type = 'Episode'
                   AND entity.tv_parent_id = scope.parent_entity_id
                 JOIN media_versions version ON version.entity_id = entity.id
                 WHERE scope.folder_id = target.id AND scope.folder_type = target.kind
                   AND {policy_filter}
                   AND version.path IS NOT NULL AND version.path <> ''
                 ORDER BY CASE WHEN target.kind = 'Series' THEN entity.parent_index_number END NULLS LAST,
                          entity.index_number NULLS LAST, entity.sort_name, version.id
                 LIMIT 1) AS child_path
           FROM (SELECT unnest($1::bigint[]) AS id, 'Series' AS kind
                 UNION ALL SELECT unnest($2::bigint[]), 'Season') target"#
        ),
        params,
    );
    orm_db(pool)
        .query_all_raw(stmt)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_many_by_index().map_err(orm_err))
        .collect()
}

/// Fetch ordered backdrop image tags stored in `images` for Series items whose
/// denormalized `backdrop_image_tags` array is empty.
pub async fn get_series_backdrop_tags(
    pool: &PgPool,
    series_ids: &[i64],
) -> DbResult<HashMap<i64, Vec<String>>> {
    use sea_orm::ExprTrait;
    if series_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let query = Query::select()
        .column((MediaVersions, VerCol::Id))
        .expr(Expr::cust(
            "ARRAY_AGG(images.tag ORDER BY images.image_index ASC)",
        ))
        .from(MediaVersions)
        .inner_join(
            Images,
            Expr::col((Images, ImageCol::EntityId)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(Expr::col((Images, ImageCol::ImageType)).is_in(["Backdrop", "backdrop"]))
        .and_where(col_eq_any(VerCol::Id, series_ids.to_vec()))
        .group_by_col((MediaVersions, VerCol::Id))
        .to_owned();
    Ok(fetch_values(&orm_db(pool), &query)
        .await?
        .into_iter()
        .collect())
}

/// Collect fallback people arrays from Seasons/Episodes for Series whose own
/// `people` array is empty.
pub async fn get_series_child_people(
    pool: &PgPool,
    series_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<(i64, JsonValue)>> {
    if series_ids.is_empty() {
        return Ok(Vec::new());
    }
    let (policy_filter, params) = tv_child_filter(vec![series_ids.to_vec().into()], policy);
    // arch-guard: allow-raw-sql(Partitioned row_number caps fallback people at 25 children per series)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!(
            r#"WITH ranked AS (
               SELECT scope.folder_id AS item_id, entity.id,
                      row_number() OVER (
                        PARTITION BY scope.folder_id
                        ORDER BY CASE WHEN entity.type = 'Season' THEN 0 ELSE 1 END,
                                 entity.parent_index_number NULLS LAST, entity.index_number NULLS LAST,
                                 entity.id
                      ) AS row_number
               FROM tv_folder_scope scope
               JOIN catalog_entries entity ON entity.tv_parent_id = scope.parent_entity_id
               WHERE scope.folder_type = 'Series' AND scope.folder_id = ANY($1)
                 AND entity.primary_version_id IS NOT NULL
                 AND {policy_filter}
                 AND EXISTS (SELECT 1 FROM person_credits c WHERE c.entity_id = entity.id)
           )
           SELECT ranked.item_id, entry.people FROM ranked
           JOIN catalog_entries entry ON entry.id = ranked.id
           WHERE ranked.row_number <= 25 ORDER BY ranked.item_id, ranked.row_number"#
        ),
        params,
    );
    orm_db(pool)
        .query_all_raw(stmt)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_many_by_index().map_err(orm_err))
        .collect()
}

/// Average episode runtime ticks for Series/Season items lacking an explicit
/// `run_time_ticks` value.
pub async fn get_tv_folder_avg_runtimes(
    pool: &PgPool,
    series_ids: &[i64],
    season_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<HashMap<i64, Option<i64>>> {
    if series_ids.is_empty() && season_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let (policy_filter, params) = tv_child_filter(
        vec![series_ids.to_vec().into(), season_ids.to_vec().into()],
        policy,
    );
    // arch-guard: allow-raw-sql(UNNEST keeps requested series and seasons with no episode runtimes)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!(
            r#"SELECT target.id AS item_id, AVG(version.run_time_ticks)::BIGINT AS run_time_ticks
           FROM (SELECT unnest($1::bigint[]) AS id, 'Series' AS kind
                 UNION ALL SELECT unnest($2::bigint[]), 'Season') target
           LEFT JOIN tv_folder_scope scope ON scope.folder_id = target.id AND scope.folder_type = target.kind
           LEFT JOIN media_entities entity
             ON entity.type = 'Episode' AND entity.tv_parent_id = scope.parent_entity_id
             AND {policy_filter}
           LEFT JOIN media_versions version ON version.entity_id = entity.id
           GROUP BY target.id"#
        ),
        params,
    );
    orm_db(pool)
        .query_all_raw(stmt)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_many_by_index().map_err(orm_err))
        .collect()
}

/// Compute season/episode/unplayed child counts for Series and Season folders
/// using separate focused queries so Series-only or Season-only pages avoid
/// `UNION ALL` planning overhead and hit clean single-branch index plans.
/// Enforces the viewer's parental-rating and tag visibility policy so blocked
/// episodes never leak into folder counts or derived `Played` status.
pub async fn get_tv_folder_counts(
    pool: &PgPool,
    series_ids: &[i64],
    season_ids: &[i64],
    user_id: Uuid,
    policy: VisibilityPolicy<'_>,
) -> DbResult<HashMap<i64, TvFolderCountRow>> {
    let db = orm_db(pool);
    let mut results = HashMap::with_capacity(series_ids.len() + season_ids.len());
    if !series_ids.is_empty() {
        let (policy_filter, params) =
            tv_child_filter(vec![series_ids.to_vec().into(), user_id.into()], policy);
        // arch-guard: allow-raw-sql(UNNEST retains zero counts for every requested series after policy filtering)
        let stmt = Statement::from_sql_and_values(
            DbBackend::Postgres,
            format!(
                r#"SELECT target.id AS item_id,
                      0::BIGINT AS child_count,
                      0::BIGINT AS recursive_item_count,
                      COUNT(entity.id) FILTER (WHERE entity.type = 'Season')::BIGINT AS series_season_count,
                      COUNT(entity.id) FILTER (WHERE entity.type = 'Episode')::BIGINT AS series_episode_count,
                      COUNT(entity.id) FILTER (
                          WHERE entity.type = 'Episode'
                            AND NOT EXISTS (
                                SELECT 1
                                FROM user_item_data u
                                WHERE u.content_id = entity.content_id
                                  AND u.user_id = $2
                                  AND u.played = TRUE
                            )
                      )::BIGINT AS unplayed_item_count
               FROM unnest($1::bigint[]) AS target(id)
               LEFT JOIN tv_folder_scope scope ON scope.folder_id = target.id AND scope.folder_type = 'Series'
               LEFT JOIN media_entities entity
                 ON entity.tv_parent_id = scope.parent_entity_id
                AND entity.primary_version_id IS NOT NULL
                AND {policy_filter}
               GROUP BY target.id"#
            ),
            params,
        );
        for row in fetch_all::<TvFolderCountQueryRow>(&db, stmt).await? {
            results.insert(row.item_id, row.into());
        }
    }

    if !season_ids.is_empty() {
        let (policy_filter, params) =
            tv_child_filter(vec![season_ids.to_vec().into(), user_id.into()], policy);
        // arch-guard: allow-raw-sql(UNNEST retains zero counts for every requested season after policy filtering)
        let stmt = Statement::from_sql_and_values(
            DbBackend::Postgres,
            format!(
                r#"SELECT target.id AS item_id,
                      COUNT(entity.id)::BIGINT AS child_count,
                      COUNT(entity.id)::BIGINT AS recursive_item_count,
                      0::BIGINT AS series_season_count,
                      0::BIGINT AS series_episode_count,
                      COUNT(entity.id) FILTER (
                          WHERE NOT EXISTS (
                              SELECT 1
                              FROM user_item_data u
                              WHERE u.content_id = entity.content_id
                                AND u.user_id = $2
                                AND u.played = TRUE
                          )
                      )::BIGINT AS unplayed_item_count
               FROM unnest($1::bigint[]) AS target(id)
               LEFT JOIN tv_folder_scope scope ON scope.folder_id = target.id AND scope.folder_type = 'Season'
               LEFT JOIN media_entities entity
                 ON entity.type = 'Episode'
                AND entity.tv_parent_id = scope.parent_entity_id
                AND entity.primary_version_id IS NOT NULL
                AND {policy_filter}
               GROUP BY target.id"#
            ),
            params,
        );
        for row in fetch_all::<TvFolderCountQueryRow>(&db, stmt).await? {
            results.insert(row.item_id, row.into());
        }
    }

    Ok(results)
}

/// Per-library counts of movies, series and items without either parent for
/// populating root library folder `ChildCount`, filtered by viewer policy.
pub async fn get_library_root_entity_counts(
    pool: &PgPool,
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<HashMap<i64, (i64, i64, i64)>> {
    if library_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let query = Query::select()
        .column(EntCol::LibraryId)
        .expr(Expr::cust("COUNT(*) FILTER (WHERE type = 'Movie')"))
        .expr(Expr::cust("COUNT(*) FILTER (WHERE type = 'Series')"))
        .expr(Expr::cust(
            "COUNT(*) FILTER (WHERE browse_parent_id IS NULL)",
        ))
        .from(MediaEntities)
        // tv_direction only permits Season and Episode to have a TV parent.
        .and_where(EntCol::TvParentId.is_null())
        .and_where(EntCol::PrimaryVersionId.is_not_null())
        .and_where(col_eq_any(EntCol::LibraryId, library_ids.to_vec()))
        .cond_where(seaorm_visibility_condition("media_entities", policy))
        .group_by_col(EntCol::LibraryId)
        .to_owned();
    Ok(fetch_values::<(i64, i64, i64, i64)>(&orm_db(pool), &query)
        .await?
        .into_iter()
        .map(|(library, movies, series, roots)| (library, (movies, series, roots)))
        .collect())
}

/// Emby's Next Up feed for a single explicitly selected series: returns every
/// regular episode after the most recently played regular episode.
#[allow(clippy::too_many_arguments)]
pub async fn get_next_up_for_series(
    pool: &PgPool,
    user_id: Uuid,
    series_id: i64,
    visible_library_ids: &[i64],
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    rating_limit: Option<i32>,
    start_index: i64,
    limit: i64,
    include_total_count: bool,
) -> DbResult<(Vec<MediaItemRow>, i32)> {
    get_next_up_for_series_projected(
        pool,
        user_id,
        series_id,
        visible_library_ids,
        policy_tags,
        policy_inclusive,
        rating_limit,
        start_index,
        limit,
        include_total_count,
        Default::default(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn get_next_up_for_series_projected(
    pool: &PgPool,
    user_id: Uuid,
    series_id: i64,
    visible_library_ids: &[i64],
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    rating_limit: Option<i32>,
    start_index: i64,
    limit: i64,
    include_total_count: bool,
    fields: crate::repo::items::MediaItemFields,
) -> DbResult<(Vec<MediaItemRow>, i32)> {
    get_next_up_for_series_with_policy(
        pool,
        user_id,
        series_id,
        visible_library_ids,
        VisibilityPolicy {
            parental_rating_limit: rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
            block_unrated: crate::repo::BlockedUnratedItems::NONE,
        },
        start_index,
        limit,
        include_total_count,
        fields,
    )
    .await
}

/// Policy-aware variant of [`get_next_up_for_series_projected`], enforcing
/// `MaxParentalRating`, `BlockedTags`, and `BlockUnratedItems`.
#[allow(clippy::too_many_arguments)]
pub async fn get_next_up_for_series_with_policy(
    pool: &PgPool,
    user_id: Uuid,
    series_id: i64,
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    start_index: i64,
    limit: i64,
    include_total_count: bool,
    fields: crate::repo::items::MediaItemFields,
) -> DbResult<(Vec<MediaItemRow>, i32)> {
    if !include_total_count && limit <= 0 {
        return Ok((Vec::new(), 0));
    }
    let select_cols = media_item_select_list_sql("media_items", "version", fields);
    let count_sql = if include_total_count {
        "COUNT(*) OVER ()"
    } else {
        "0::bigint"
    };
    let (normalized_tags, policy_filter) = positional_policy_filter(
        "media_items",
        4,
        policy.blocked_tags,
        policy.tag_blocking_mode_inclusive,
        policy.block_unrated,
    );
    let rating_limit = policy.parental_rating_limit;
    let policy_inclusive = policy.tag_blocking_mode_inclusive;
    let series_query = |projection: &str| {
        format!(
            include_str!("next_up_series.sql"),
            projection = projection,
            policy_filter = policy_filter,
        )
    };
    let rows = series_query(&format!("{count_sql} AS __total_count, {select_cols}"));
    let rows_sql = format!(
        r#"{rows}
        ORDER BY COALESCE(media_items.parent_index_number, 0) ASC,
                 CASE
                     WHEN COALESCE(media_items.parent_index_number, 0) = watched.watched_season
                         THEN GREATEST(
                             COALESCE(media_items.index_number, 0)::BIGINT,
                             watched.watched_episode::BIGINT + 1
                         )
                     ELSE COALESCE(media_items.index_number, 0)::BIGINT
                 END ASC,
                 CASE
                     WHEN COALESCE(media_items.parent_index_number, 0) = watched.watched_season
                         THEN GREATEST(
                             0::BIGINT,
                             watched.watched_episode::BIGINT - COALESCE(media_items.index_number, 0)::BIGINT + 1
                         )
                     ELSE 0::BIGINT
                 END ASC,
                 COALESCE(media_items.index_number, 0) ASC,
                 COALESCE(media_items.index_number_end, media_items.index_number, 0) ASC,
                 media_items.sort_name ASC,
                 version.id ASC
        LIMIT $7 OFFSET $8
        "#,
    );
    let safe_limit = limit.max(0);
    let safe_start = start_index.max(0);
    let page = NextUpPage {
        params: [
            user_id.into(),
            series_id.into(),
            visible_library_ids.to_vec().into(),
            rating_limit.into(),
            normalized_tags.into(),
            policy_inclusive.into(),
        ],
        start: safe_start,
        limit: safe_limit,
        include_total_count,
        fields,
    };
    page.fetch(&orm_db(pool), rows_sql, || {
        series_query("COUNT(*) AS total")
    })
    .await
}

/// Emby's global Next Up feed: each watched show contributes the single episode
/// immediately following its most recently played regular episode.
#[allow(clippy::too_many_arguments)]
pub async fn get_next_up_global(
    pool: &PgPool,
    user_id: Uuid,
    visible_library_ids: &[i64],
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    rating_limit: Option<i32>,
    start_index: i64,
    limit: i64,
) -> DbResult<(Vec<MediaItemRow>, i32)> {
    get_next_up_global_scoped(
        pool,
        user_id,
        visible_library_ids,
        None,
        policy_tags,
        policy_inclusive,
        rating_limit,
        start_index,
        limit,
        true,
    )
    .await
}

/// Global Next Up feed optionally restricted to a specific set of Series
/// primary version IDs (used when `ParentId` points to a virtual / external-list library).
#[allow(clippy::too_many_arguments)]
pub async fn get_next_up_global_scoped(
    pool: &PgPool,
    user_id: Uuid,
    visible_library_ids: &[i64],
    allowed_series_ids: Option<&[i64]>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    rating_limit: Option<i32>,
    start_index: i64,
    limit: i64,
    include_total_count: bool,
) -> DbResult<(Vec<MediaItemRow>, i32)> {
    get_next_up_global_scoped_projected(
        pool,
        user_id,
        visible_library_ids,
        allowed_series_ids,
        policy_tags,
        policy_inclusive,
        rating_limit,
        start_index,
        limit,
        include_total_count,
        Default::default(),
    )
    .await
}

/// Projection-aware variant of [`get_next_up_global_scoped`].
#[allow(clippy::too_many_arguments)]
pub async fn get_next_up_global_scoped_projected(
    pool: &PgPool,
    user_id: Uuid,
    visible_library_ids: &[i64],
    allowed_series_ids: Option<&[i64]>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    rating_limit: Option<i32>,
    start_index: i64,
    limit: i64,
    include_total_count: bool,
    fields: crate::repo::items::MediaItemFields,
) -> DbResult<(Vec<MediaItemRow>, i32)> {
    get_next_up_global_with_policy(
        pool,
        user_id,
        visible_library_ids,
        allowed_series_ids,
        VisibilityPolicy {
            parental_rating_limit: rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
            block_unrated: crate::repo::BlockedUnratedItems::NONE,
        },
        start_index,
        limit,
        include_total_count,
        fields,
    )
    .await
}

/// Policy-aware variant of [`get_next_up_global_scoped_projected`], enforcing
/// `MaxParentalRating`, `BlockedTags`, and `BlockUnratedItems`.
#[allow(clippy::too_many_arguments)]
pub async fn get_next_up_global_with_policy(
    pool: &PgPool,
    user_id: Uuid,
    visible_library_ids: &[i64],
    allowed_series_ids: Option<&[i64]>,
    policy: VisibilityPolicy<'_>,
    start_index: i64,
    limit: i64,
    include_total_count: bool,
    fields: crate::repo::items::MediaItemFields,
) -> DbResult<(Vec<MediaItemRow>, i32)> {
    if !include_total_count && limit <= 0 {
        return Ok((Vec::new(), 0));
    }
    let select_cols = media_item_select_list_sql("media_items", "version", fields);
    let count_sql = if include_total_count {
        "COUNT(*) OVER ()"
    } else {
        "0::bigint"
    };
    if visible_library_ids.is_empty() || allowed_series_ids.is_some_and(|ids| ids.is_empty()) {
        return Ok((Vec::new(), 0));
    }
    let (normalized_tags, policy_filter) = positional_policy_filter(
        "m",
        4,
        policy.blocked_tags,
        policy.tag_blocking_mode_inclusive,
        policy.block_unrated,
    );
    let rating_limit = policy.parental_rating_limit;
    let policy_inclusive = policy.tag_blocking_mode_inclusive;
    let candidates_cte = format!(
        include_str!("next_up_candidates.sql"),
        policy_filter = policy_filter,
    );
    let safe_limit = limit.max(0);
    let safe_start = start_index.max(0);
    let rows_sql = format!(
        r#"
        {candidates_cte},
        paged_candidates AS (
            SELECT
                candidates.item_id,
                candidates.last_played_date,
                {count_sql} AS __total_count
            FROM candidates
            ORDER BY candidates.last_played_date DESC,
                     candidates.sort_name ASC,
                     candidates.item_id ASC
            LIMIT $7 OFFSET $8
        )
        SELECT paged_candidates.__total_count, {select_cols}
        FROM paged_candidates
        JOIN media_versions version ON version.id = paged_candidates.item_id
        JOIN catalog_entries media_items ON media_items.id = version.entity_id
        ORDER BY paged_candidates.last_played_date DESC,
                 media_items.sort_name ASC,
                 version.id ASC
        "#,
    );
    let page = NextUpPage {
        params: [
            user_id.into(),
            visible_library_ids.to_vec().into(),
            allowed_series_ids.map(<[i64]>::to_vec).into(),
            rating_limit.into(),
            normalized_tags.into(),
            policy_inclusive.into(),
        ],
        start: safe_start,
        limit: safe_limit,
        include_total_count,
        fields,
    };
    page.fetch(&orm_db(pool), rows_sql, || {
        format!("{candidates_cte} SELECT COUNT(*) AS total FROM candidates")
    })
    .await
}

struct NextUpPage {
    params: [Value; 6],
    start: i64,
    limit: i64,
    include_total_count: bool,
    fields: crate::repo::items::MediaItemFields,
}

impl NextUpPage {
    async fn fetch(
        self,
        db: &DatabaseConnection,
        rows_sql: String,
        count_sql: impl FnOnce() -> String,
    ) -> DbResult<(Vec<MediaItemRow>, i32)> {
        let (items, count) = if self.limit == 0 {
            // A count-only request has no page from which to read a window total.
            (Vec::new(), None)
        } else {
            let params = self
                .params
                .iter()
                .cloned()
                .chain([self.limit.into(), self.start.into()]);
            // arch-guard: allow-raw-sql(Next Up windowed pages over latest-watched and DISTINCT ON candidate CTEs)
            let stmt = Statement::from_sql_and_values(DbBackend::Postgres, rows_sql, params);
            fetch_counted_media_items_from_statement(db, stmt, "__total_count", self.fields).await?
        };
        let total = if !self.include_total_count {
            0
        } else if let Some(count) = count {
            count
        } else if self.start == 0 && self.limit > 0 {
            0
        } else {
            // arch-guard: allow-raw-sql(Empty offsets need the same latest-watched or DISTINCT ON CTE without pagination)
            let stmt =
                Statement::from_sql_and_values(DbBackend::Postgres, count_sql(), self.params);
            #[derive(FromQueryResult)]
            struct NextUpCount {
                total: i64,
            }
            fetch_optional::<NextUpCount>(db, stmt)
                .await?
                .ok_or_else(|| orm_err(sea_orm::DbErr::RecordNotFound("Next Up count".into())))?
                .total
        };
        Ok((items, total.min(i64::from(i32::MAX)) as i32))
    }
}
