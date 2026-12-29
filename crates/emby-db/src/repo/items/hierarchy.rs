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
    repo::{
        VisibilityPolicy, positional_policy_filter, seaorm_visibility_condition,
        tag_policy_filter_sql,
    },
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DbBackend, FromQueryResult, Statement, Value,
    sea_query::{Expr, Query},
};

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
                   AND (entity.tv_parent_id = scope.parent_entity_id
                     OR (scope.folder_type = 'Season' AND entity.browse_parent_id = scope.parent_entity_id))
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
                AND (entity.browse_parent_id = scope.parent_entity_id OR entity.tv_parent_id = scope.parent_entity_id)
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
        false,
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
    lite_projection: bool,
) -> DbResult<(Vec<MediaItemRow>, i32)> {
    if !include_total_count && limit <= 0 {
        return Ok((Vec::new(), 0));
    }
    let select_cols = media_item_select_list_sql("media_items", "version", lite_projection);
    let count_sql = if include_total_count {
        "COUNT(*) OVER ()"
    } else {
        "0::bigint"
    };
    let (normalized_tags, candidate_policy_filter) =
        positional_policy_filter("media_items", 4, policy_tags, policy_inclusive);
    let watched_tag_filter = tag_policy_filter_sql(
        "media_items",
        "$5",
        "$6",
        normalized_tags.is_some(),
        policy_inclusive,
    );
    let series_cte = format!(
        r#"
        WITH episode_parents AS (
            SELECT parent_entity_id AS id FROM tv_folder_scope
            WHERE folder_id = $2 AND folder_type = 'Series'
        ), latest_watched AS (
            SELECT
                COALESCE(media_items.parent_index_number, 0) AS watched_season,
                COALESCE(media_items.index_number, 0) AS watched_episode
            FROM catalog_entries media_items
            JOIN user_item_data uid
              ON uid.content_id = media_items.content_id
             AND uid.user_id = $1
            WHERE media_items.type = 'Episode'
              AND media_items.tv_parent_id IN (SELECT id FROM episode_parents)
              AND media_items.primary_version_id IS NOT NULL
              AND media_items.library_id = ANY($3)
              AND {watched_tag_filter}
              AND uid.played = TRUE
              AND uid.last_played_date IS NOT NULL
              AND media_items.parent_index_number > 0
            ORDER BY uid.last_played_date DESC,
                     COALESCE(media_items.parent_index_number, 0) ASC,
                     COALESCE(media_items.index_number, 0) ASC,
                     media_items.primary_version_id ASC
            LIMIT 1
        )
        "#
    );
    let series_from_where = format!(
        r#"
        FROM catalog_entries media_items
        JOIN media_versions version ON version.id = media_items.primary_version_id
        CROSS JOIN latest_watched watched
        WHERE media_items.type = 'Episode'
          AND media_items.tv_parent_id IN (SELECT id FROM episode_parents)
          AND media_items.primary_version_id IS NOT NULL
          AND version.library_id = ANY($3)
          AND media_items.parent_index_number > 0
          AND media_items.parent_index_number >= watched.watched_season
          AND (
              COALESCE(media_items.parent_index_number, 0),
              COALESCE(media_items.index_number, 0)
          ) > (watched.watched_season, watched.watched_episode)
          AND {candidate_policy_filter}
        "#
    );
    let rows_sql = format!(
        r#"
        {series_cte}
        SELECT {count_sql} AS __total_count, {select_cols}
        {series_from_where}
        ORDER BY COALESCE(media_items.parent_index_number, 0) ASC,
                 COALESCE(media_items.index_number, 0) ASC,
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
        lite_projection,
    };
    page.fetch(&orm_db(pool), rows_sql, || {
        format!("{series_cte} SELECT COUNT(*) AS total {series_from_where}")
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
        false,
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
    lite_projection: bool,
) -> DbResult<(Vec<MediaItemRow>, i32)> {
    if !include_total_count && limit <= 0 {
        return Ok((Vec::new(), 0));
    }
    let select_cols = media_item_select_list_sql("media_items", "version", lite_projection);
    let count_sql = if include_total_count {
        "COUNT(*) OVER ()"
    } else {
        "0::bigint"
    };
    if visible_library_ids.is_empty() || allowed_series_ids.is_some_and(|ids| ids.is_empty()) {
        return Ok((Vec::new(), 0));
    }
    let (normalized_tags, candidate_policy_filter) =
        positional_policy_filter("m", 4, policy_tags, policy_inclusive);
    let watched_tag_filter =
        tag_policy_filter_sql("m", "$5", "$6", normalized_tags.is_some(), policy_inclusive);
    let candidates_cte = format!(
        r#"
        WITH latest_watched AS (
            SELECT DISTINCT ON (series_entity.content_id)
                series_entity.content_id AS series_key,
                COALESCE(m.parent_index_number, 0) AS watched_season,
                COALESCE(m.index_number, 0) AS watched_episode,
                uid.last_played_date
            FROM user_item_data uid
            JOIN catalog_entries m ON m.content_id = uid.content_id
            JOIN media_entities series_entity ON series_entity.id = m.series_entity_id
            WHERE uid.user_id = $1
              AND uid.played = TRUE
              AND uid.last_played_date IS NOT NULL
              AND m.type = 'Episode'
              AND m.series_id IS NOT NULL
              AND ($3::bigint[] IS NULL OR m.series_id = ANY($3))
              AND m.primary_version_id IS NOT NULL
              AND m.library_id = ANY($2)
              AND {watched_tag_filter}
              AND m.parent_index_number > 0
            ORDER BY series_entity.content_id,
                     uid.last_played_date DESC,
                     COALESCE(m.parent_index_number, 0) ASC,
                     COALESCE(m.index_number, 0) ASC,
                     m.primary_version_id ASC
        ),
        matched_series AS (
            SELECT latest_watched.*, scope.parent_entity_id AS episode_parent_id
            FROM latest_watched
            JOIN tv_folder_scope scope ON scope.content_id = latest_watched.series_key
            WHERE scope.folder_type = 'Series' AND scope.library_id = ANY($2)
              AND ($3::bigint[] IS NULL OR scope.folder_id = ANY($3))
        ),
        candidates AS (
            SELECT DISTINCT ON (matched_series.series_key)
                m.primary_version_id AS item_id,
                m.sort_name,
                matched_series.last_played_date
            FROM matched_series
            JOIN catalog_entries m
              ON m.tv_parent_id = matched_series.episode_parent_id
             AND m.type = 'Episode'
            WHERE m.primary_version_id IS NOT NULL
              AND m.library_id = ANY($2)
              AND m.parent_index_number > 0
              AND m.parent_index_number >= matched_series.watched_season
              AND (
                  COALESCE(m.parent_index_number, 0),
                  COALESCE(m.index_number, 0)
              ) > (matched_series.watched_season, matched_series.watched_episode)
              AND {candidate_policy_filter}
            ORDER BY matched_series.series_key,
                     COALESCE(m.parent_index_number, 0) ASC,
                     COALESCE(m.index_number, 0) ASC,
                     m.date_created ASC,
                     m.sort_name ASC,
                     m.primary_version_id ASC
        )
        "#,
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
        lite_projection,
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
    lite_projection: bool,
}

impl NextUpPage {
    async fn fetch(
        self,
        db: &DatabaseConnection,
        rows_sql: String,
        count_sql: impl FnOnce() -> String,
    ) -> DbResult<(Vec<MediaItemRow>, i32)> {
        let params = self
            .params
            .iter()
            .cloned()
            .chain([self.limit.into(), self.start.into()]);
        // arch-guard: allow-raw-sql(Next Up windowed pages over latest-watched and DISTINCT ON candidate CTEs)
        let stmt = Statement::from_sql_and_values(DbBackend::Postgres, rows_sql, params);
        let (items, count) = fetch_counted_media_items_from_statement(
            db,
            stmt,
            "__total_count",
            self.lite_projection,
        )
        .await?;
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
