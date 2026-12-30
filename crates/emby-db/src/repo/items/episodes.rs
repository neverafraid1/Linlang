//! Lightweight episode browsing retains scalar metadata and runtime while the
//! selected payload columns come from the same projection as general browsing.
use super::{
    ItemQuery, PagedResult, derived_total_from_page,
    query::{
        effective_item_query_limit, hierarchy_scope, library_scope, ranked_episodes, visibility,
    },
    sort::{SortKey, SortSpec, SqlSortTerm, apply_projected_sort_orders},
};
use crate::error::DbResult;
use crate::projections::media_item::Catalog;
use crate::{
    entities::{media_entities::Column as EntCol, media_versions::Entity as MediaVersions},
    models::MediaItemRow,
    orm::{fetch_optional_value, orm_db, orm_err},
    projections::media_item::{
        apply_media_item_projection, decode_media_item_row, fetch_media_items_from_select,
    },
    repo::visibility::seaorm_visibility_condition,
};
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbErr, ExprTrait, JoinType, Order,
    sea_query::{
        Alias, Asterisk, CommonTableExpression, Expr, Func, Query, SelectStatement, WithClause,
    },
};
use sqlx::PgPool;

fn is_standard_episode_sort(sort_spec: &SortSpec) -> bool {
    !sort_spec.clauses.is_empty()
        && sort_spec.clauses.iter().all(|clause| {
            matches!(
                clause.key,
                SortKey::ParentIndexNumber
                    | SortKey::IndexNumber
                    | SortKey::SortName
                    | SortKey::DateCreated
            )
        })
}

/// Returns `true` when `q` is a clean collapsed series/season episode listing
/// eligible for [`query_episode_page`] (no search, ID, user-state, taxonomy,
/// or version-level filters, and standard episode ordering).
pub fn can_use_episode_browse_fast_path(q: &ItemQuery) -> bool {
    if !q.collapse_media_versions || q.force_empty {
        return false;
    }
    let is_episode_type = q
        .item_type
        .as_deref()
        .is_some_and(|item_type| item_type.eq_ignore_ascii_case("Episode"));
    if !is_episode_type || q.item_types.is_some() {
        return false;
    }
    if q.exclude_item_types
        .as_deref()
        .is_some_and(|types| !types.is_empty())
    {
        return false;
    }
    if q.series_id.is_none() && q.season_id.is_none() {
        return false;
    }
    if q.library_id.is_some() || q.is_folder.is_some() || super::query::has_extra_filters(q) {
        return false;
    }
    let sort_spec = SortSpec::parse(q.sort_by.as_deref(), q.sort_order.as_deref());
    is_standard_episode_sort(&sort_spec)
}

fn episode_scope(q: &ItemQuery) -> SelectStatement {
    let mut select = Query::select();
    select
        .from_as(Catalog::Table, "media_items")
        .and_where(Expr::cust("media_items.type = 'Episode'"))
        .and_where(Expr::col(("media_items", EntCol::PrimaryVersionId)).is_not_null())
        .cond_where(library_scope("media_items", q))
        .cond_where(hierarchy_scope(q))
        .cond_where(seaorm_visibility_condition("media_items", visibility(q)));
    select
}

fn join_episode_page(select: &mut SelectStatement, join: JoinType) {
    select
        .join_as(
            join.to_owned(),
            MediaVersions,
            "version",
            Expr::col(("version", "id")).equals(("page", "_selected_version_id")),
        )
        .join_as(
            join,
            Catalog::Table,
            "media_items",
            Expr::col(("media_items", "id")).equals(("page", "_selected_entity_id")),
        );
}

fn episode_page(q: &ItemQuery, start: i64, limit: Option<i64>) -> SelectStatement {
    let sort = SortSpec::parse(q.sort_by.as_deref(), q.sort_order.as_deref());
    let terms = sort.sql_terms(false, q);
    let mut page = episode_scope(q);
    let paged = start > 0 || limit.is_some();
    if paged {
        page.expr_as(
            Expr::col(("media_items", EntCol::Id)),
            "_selected_entity_id",
        )
        .expr_as(
            Expr::col(("media_items", EntCol::PrimaryVersionId)),
            "_selected_version_id",
        );
    }
    for (i, term) in terms.iter().enumerate() {
        let mut expr = Expr::cust(term.expr.clone());
        if paged {
            let alias = Alias::new(SqlSortTerm::alias(i));
            page.expr_as(expr.clone(), alias.clone());
            if !term.is_plain_column {
                expr = Expr::col(alias);
            }
        }
        term.apply_order_to_select(&mut page, expr);
    }
    page.order_by(
        ("media_items", EntCol::Id),
        sort.primary_direction.sea_order(),
    );
    let mut select = if paged {
        page.offset(start as u64);
        if let Some(limit) = limit {
            page.limit(limit as u64);
        }
        let cte = CommonTableExpression::new()
            .table_name("page")
            .query(page)
            .to_owned();
        let mut outer = Query::select();
        outer
            .with_cte(WithClause::new().cte(cte).to_owned())
            .from("page");
        join_episode_page(&mut outer, JoinType::InnerJoin);
        apply_projected_sort_orders(
            &mut outer,
            &terms,
            Some(Alias::new("page")),
            Expr::col(("page", "_selected_entity_id")),
            sort.primary_direction,
        );
        outer
    } else {
        page.join_as(
            JoinType::InnerJoin,
            MediaVersions,
            "version",
            Expr::col(("version", "id")).equals(("media_items", EntCol::PrimaryVersionId)),
        );
        page
    };
    apply_media_item_projection(
        &mut select,
        Alias::new("media_items"),
        Alias::new("version"),
        q.fields,
    );
    select
}

pub enum EpisodeAnchor {
    StartItem(i64),
    AdjacentTo(i64),
}

fn anchored_episode_page(q: &ItemQuery, anchor: EpisodeAnchor) -> SelectStatement {
    // StartItemId changes the origin of both the page and the total. An
    // AdjacentTo hit starts one episode earlier and ignores StartIndex.
    let (target, position, total) = match anchor {
        EpisodeAnchor::StartItem(id) => (
            id,
            "pos - COALESCE(bounds.anchor, 0) >= $1",
            "bounds.n - COALESCE(bounds.anchor, 0)",
        ),
        EpisodeAnchor::AdjacentTo(id) => (id, "pos >= COALESCE(bounds.anchor - 1, $1)", "bounds.n"),
    };
    let ranked = CommonTableExpression::new()
        .table_name("ranked")
        .query(ranked_episodes(q))
        .to_owned();
    let mut bounds = Query::select();
    bounds.from("ranked").expr_as(
        Expr::cust_with_values(
            "MIN(pos) FILTER (WHERE _selected_entity_id = \
             (SELECT entity_id FROM media_versions WHERE id = $1))",
            [target],
        ),
        "anchor",
    );
    if !q.skip_total_count {
        bounds.expr_as(Expr::cust("COUNT(*)"), "n");
    }
    let mut page = Query::select();
    page.column(Asterisk)
        .from("ranked")
        .and_where(Expr::cust_with_values(
            position,
            [std::cmp::max(q.start_index, 0)],
        ))
        .order_by("pos", Order::Asc);
    if let Some(limit) = effective_item_query_limit(q) {
        page.limit(limit as u64);
    }
    // The aggregate survives an empty page, including Limit=0 or a deep
    // offset. Only the selected keys reach the payload joins.
    let mut select = Query::select();
    select
        .with_cte(WithClause::new().cte(ranked).to_owned())
        .from_subquery(bounds, "bounds")
        .join_lateral(JoinType::LeftJoin, page, "page", Expr::cust("TRUE"))
        .expr_as(
            Expr::cust(if q.skip_total_count {
                "0::bigint"
            } else {
                total
            }),
            "total_count",
        )
        .order_by(("page", "pos"), Order::Asc);
    join_episode_page(&mut select, JoinType::LeftJoin);
    apply_media_item_projection(
        &mut select,
        Alias::new("media_items"),
        Alias::new("version"),
        q.fields,
    );
    select
}

/// Resolve a version (including a secondary copy) against the filtered
/// episode order and hydrate just its requested page in one snapshot.
pub async fn query_anchored_episode_page(
    pool: &PgPool,
    q: &ItemQuery,
    anchor: EpisodeAnchor,
) -> DbResult<PagedResult<MediaItemRow>> {
    if q.force_empty || (q.skip_total_count && effective_item_query_limit(q) == Some(0)) {
        return Ok(PagedResult {
            items: Vec::new(),
            total_count: 0,
        });
    }
    let rows = orm_db(pool)
        .query_all(&anchored_episode_page(q, anchor))
        .await
        .map_err(orm_err)?;
    let mut items = Vec::with_capacity(rows.len());
    let total_count = rows
        .first()
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("episode bounds".into())))?
        .try_get("", "total_count")
        .map_err(orm_err)?;
    for row in rows {
        if row
            .try_get::<Option<i64>>("", "id")
            .map_err(orm_err)?
            .is_some()
        {
            items.push(decode_media_item_row(&row, q.fields)?);
        }
    }
    Ok(PagedResult { items, total_count })
}

/// Browse visible primary episodes. Unsupported filters fall back to the
/// general catalog query, preserving the caller's projection.
pub async fn query_episode_page(
    pool: &PgPool,
    q: &ItemQuery,
) -> DbResult<PagedResult<MediaItemRow>> {
    if !can_use_episode_browse_fast_path(q) {
        return super::query_items(pool, q).await;
    }
    if q.library_ids.as_deref().is_some_and(<[i64]>::is_empty)
        || q.parental_rating_limit.is_some_and(|limit| limit < 0)
    {
        return Ok(PagedResult {
            items: Vec::new(),
            total_count: 0,
        });
    }
    let db = orm_db(pool);
    let start = Ord::max(q.start_index, 0);
    let limit = effective_item_query_limit(q);
    let items = if limit == Some(0) {
        Vec::new()
    } else {
        fetch_media_items_from_select(&db, &episode_page(q, start, limit), q.fields).await?
    };
    let total_count = if q.skip_total_count {
        0
    } else if let Some(total) = derived_total_from_page(start, limit, items.len()) {
        total
    } else {
        count_episodes(&db, q).await?
    };
    Ok(PagedResult { items, total_count })
}

async fn count_episodes(db: &DatabaseConnection, q: &ItemQuery) -> DbResult<i64> {
    let mut query = episode_scope(q);
    query.expr(Func::count(Expr::col(Asterisk)));
    fetch_optional_value(db, &query)
        .await?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("episode count".into())))
}

#[cfg(test)]
mod tests {
    use super::{
        EpisodeAnchor, anchored_episode_page, can_use_episode_browse_fast_path, ranked_episodes,
    };
    use crate::repo::items::ItemQuery;
    use sea_orm::DbBackend;

    fn base_episode_query() -> ItemQuery {
        ItemQuery {
            item_type: Some("Episode".into()),
            series_id: Some(67257),
            library_ids: Some(vec![10, 20]),
            sort_by: Some("ParentIndexNumber".into()),
            sort_order: Some("Ascending".into()),
            collapse_media_versions: true,
            ..Default::default()
        }
    }

    #[test]
    fn episode_anchors_rank_only_keys_before_projecting_the_page() {
        let mut q = base_episode_query();
        q.start_index = 25;
        q.limit = Some(2);
        q.order_by_ids = true;
        for ids in [None, Some(vec![9, 7, 3])] {
            q.ids = ids;
            let keys = DbBackend::Postgres.build(&ranked_episodes(&q)).sql;
            assert!(keys.contains("ROW_NUMBER() OVER (ORDER BY"));
            assert!(!keys.contains("media_streams"));
            assert!(!keys.contains(" OFFSET "));
            let select = anchored_episode_page(&q, EpisodeAnchor::StartItem(7));
            let sql = DbBackend::Postgres
                .build(&select)
                .to_string()
                .replace('"', "");
            assert!(sql.contains("version.media_streams"));
            assert!(sql.contains("LEFT JOIN LATERAL"));
            assert!(sql.contains("LIMIT 2"));
            assert_eq!(sql.matches("ROW_NUMBER() OVER").count(), 1);
        }
    }

    #[test]
    fn fast_path_accepts_clean_series_and_season_episode_queries() {
        assert!(can_use_episode_browse_fast_path(&base_episode_query()));

        let mut season_query = base_episode_query();
        season_query.series_id = None;
        season_query.season_id = Some(67258);
        season_query.sort_by = Some("IndexNumber".into());
        season_query.enable_pinyin_sort = true;
        season_query.parental_rating_limit = Some(8);
        season_query.policy_blocked_tags = Some(vec!["nsfw".into()]);
        assert!(can_use_episode_browse_fast_path(&season_query));

        for sort_by in [
            "ParentIndexNumber",
            "IndexNumber",
            "SortName",
            "DateCreated",
        ] {
            let mut q = base_episode_query();
            q.sort_by = Some(sort_by.into());
            q.parent_index_number = Some(1);
            assert!(
                can_use_episode_browse_fast_path(&q),
                "expected fast path for sort_by={sort_by}"
            );
        }
    }

    #[test]
    fn fast_path_rejects_unscoped_filtered_uncollapsed_and_nonstandard_sort_queries() {
        type QueryMutation = fn(&mut ItemQuery);
        let cases: &[(&str, QueryMutation)] = &[
            ("collapse_media_versions=false", |q| {
                q.collapse_media_versions = false;
            }),
            ("force_empty=true", |q| q.force_empty = true),
            ("non-episode type", |q| q.item_type = Some("Season".into())),
            ("no series or season scope", |q| {
                q.series_id = None;
                q.season_id = None;
            }),
            ("search_term", |q| q.name_contains = Some("pilot".into())),
            ("ids", |q| q.ids = Some(vec![1])),
            ("exclude_ids", |q| q.exclude_ids = Some(vec![1])),
            ("is_played", |q| q.is_played = Some(false)),
            ("is_favorite", |q| q.is_favorite = Some(true)),
            ("has_overview", |q| q.has_overview = Some(true)),
            ("has_subtitles", |q| q.has_subtitles = Some(true)),
            ("is_special_season", |q| q.is_special_season = Some(false)),
            ("min_community_rating", |q| {
                q.min_community_rating = Some(7.5);
            }),
            ("production_years", |q| {
                q.production_years = Some(vec![2024])
            }),
            ("genres", |q| q.genres = Some(vec!["Drama".into()])),
            ("studios", |q| q.studios = Some(vec!["HBO".into()])),
            ("tags", |q| q.tags = Some(vec!["vip".into()])),
            ("official_ratings", |q| {
                q.official_ratings = Some(vec!["TV-14".into()]);
            }),
            ("runtime sort", |q| q.sort_by = Some("Runtime".into())),
            ("premiere date sort", |q| {
                q.sort_by = Some("PremiereDate".into());
            }),
            ("random sort", |q| q.sort_by = Some("Random".into())),
        ];

        for &(label, mutate) in cases {
            let mut q = base_episode_query();
            mutate(&mut q);
            assert!(
                !can_use_episode_browse_fast_path(&q),
                "expected fast path rejection for {label}"
            );
        }
    }
}
