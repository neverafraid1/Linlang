//! Lightweight episode browsing retains scalar metadata and runtime while the
//! shared lite projection omits the ten wide JSONB columns.
use super::{
    ItemQuery, PagedResult, derived_total_from_page,
    query::{effective_item_query_limit, hierarchy_scope, visibility},
    sort::{SortKey, SortSpec, SqlSortTerm, apply_projected_sort_orders},
};
use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::Entity as MediaVersions,
    },
    models::MediaItemRow,
    orm::{alias_col_eq_any, orm_db, orm_err},
    projections::media_item::{apply_media_item_projection, fetch_media_items_from_select},
    repo::visibility::seaorm_visibility_condition,
};
use emby_core::error::AppResult;
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbErr, ExprTrait, JoinType,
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
/// eligible for [`query_episodes_lite`] (no search, ID, user-state, taxonomy,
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
        .from_as(MediaEntities, "media_items")
        .and_where(Expr::cust("media_items.type = 'Episode'"))
        .and_where(Expr::col(("media_items", EntCol::PrimaryVersionId)).is_not_null());
    if let Some(ids) = &q.library_ids {
        select.and_where(alias_col_eq_any(
            Alias::new("media_items"),
            EntCol::LibraryId,
            ids.clone(),
        ));
    }
    select
        .cond_where(hierarchy_scope(q))
        .cond_where(seaorm_visibility_condition("media_items", visibility(q)));
    select
}

fn episode_page(q: &ItemQuery, start: i64, limit: Option<i64>) -> SelectStatement {
    let sort = SortSpec::parse(q.sort_by.as_deref(), q.sort_order.as_deref());
    let terms = sort.sql_terms(true, false, q.enable_pinyin_sort);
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
            .from("page")
            .join_as(
                JoinType::InnerJoin,
                MediaVersions,
                "version",
                Expr::col(("version", "id")).equals(("page", "_selected_version_id")),
            )
            .join_as(
                JoinType::InnerJoin,
                MediaEntities,
                "media_items",
                Expr::col(("media_items", "id")).equals(("page", "_selected_entity_id")),
            );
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
        true,
    );
    select
}

/// Browse visible primary episodes. Unsupported filters fall back to the
/// general catalog query, preserving the caller's projection.
pub async fn query_episodes_lite(
    pool: &PgPool,
    q: &ItemQuery,
) -> AppResult<PagedResult<MediaItemRow>> {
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
        fetch_media_items_from_select(&db, &episode_page(q, start, limit), true).await?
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

async fn count_episodes(db: &DatabaseConnection, q: &ItemQuery) -> AppResult<i64> {
    let mut query = episode_scope(q);
    query.expr(Func::count(Expr::col(Asterisk)));
    db.query_one(&query)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("episode count".into())))?
        .try_get_by_index(0)
        .map_err(orm_err)
}

#[cfg(test)]
mod tests {
    use super::can_use_episode_browse_fast_path;
    use crate::repo::items::ItemQuery;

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
