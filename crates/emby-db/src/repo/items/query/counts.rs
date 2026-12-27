//! Search window totals, compact library rollups and exact live aggregates.
use super::{ItemQuery, QueryPlan, has_extra_filters};
use crate::{
    entities::library_item_counts::{Column as CountCol, Entity as LibraryItemCounts},
    orm::{col_eq_any, orm_err},
    repo::items::{counts::has_complete_library_item_counts, derived_total_from_page},
};
use emby_core::error::AppResult;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DbBackend, DbErr, ExprTrait,
    sea_query::{Asterisk, Expr, Func, Query, SelectStatement},
};

pub(super) fn should_use_window_total_count(q: &ItemQuery, effective_limit: Option<i64>) -> bool {
    !q.skip_total_count
        && effective_limit != Some(0)
        && q.name_contains
            .as_deref()
            .is_some_and(|term| !term.trim().is_empty())
}

/// Returns the item type when a query exactly matches the compact per-library
/// count read model. Keep this deliberately narrow: every other ItemQuery
/// filter must use the live aggregate so Emby response counts stay exact.
pub(in crate::repo::items) fn compact_library_total_type(q: &ItemQuery) -> Option<&str> {
    let has_library_scope = q.library_id.is_some()
        || q.library_ids
            .as_deref()
            .is_some_and(|library_ids| !library_ids.is_empty());
    let item_type = match (q.item_type.as_deref(), q.item_types.as_deref()) {
        (Some(single), None) => single,
        (None, Some([single])) => single.as_str(),
        (Some(single), Some([only])) if single == only => single,
        _ => return None,
    };
    if !has_library_scope
        || !q.collapse_media_versions
        || q.force_empty
        || q.series_id.is_some()
        || q.season_id.is_some()
        || q.parent_index_number.is_some()
        || q.exclude_item_types.is_some()
        || q.parental_rating_limit.is_some()
        || q.is_folder == Some(true)
        || q.policy_blocked_tags.is_some()
        || has_extra_filters(q)
    {
        return None;
    }

    matches!(item_type, "Movie" | "Episode").then_some(item_type)
}

async fn count_compact_library_items(
    db: &DatabaseConnection,
    q: &ItemQuery,
    item_type: &str,
    min_expected: i64,
) -> AppResult<Option<i64>> {
    if !has_complete_library_item_counts(
        db.get_postgres_connection_pool(),
        q.library_id,
        q.library_ids.as_deref(),
    )
    .await?
    {
        return Ok(None);
    }
    let mut query = Query::select();
    query
        .expr(CountCol::ItemCount.sum().cast_as("bigint"))
        .from(LibraryItemCounts)
        .and_where(CountCol::ItemType.eq(item_type));
    if let Some(id) = q.library_id {
        query.and_where(CountCol::LibraryId.eq(id));
    }
    if let Some(ids) = &q.library_ids {
        query.and_where(col_eq_any(CountCol::LibraryId, ids.clone()));
    }
    let total: Option<i64> = db
        .query_one(&query)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("library count".into())))?
        .try_get_by_index(0)
        .map_err(orm_err)?;
    Ok(total.filter(|&n| n >= min_expected))
}

async fn fetch_count(db: &DatabaseConnection, select: &SelectStatement) -> AppResult<i64> {
    let mut stmt = DbBackend::Postgres.build(select);
    // Keep the established count prefix used to identify prepared catalog
    // statements in pg_prepared_statements. Only the fixed alias spelling changes.
    stmt.sql = stmt.sql.replacen(
        r#"SELECT COUNT(*) FROM "media_entities" AS "media_items" "#,
        "SELECT COUNT(*) FROM media_entities media_items ",
        1,
    );
    db.query_one_raw(stmt)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("item count".into())))?
        .try_get_by_index(0)
        .map_err(orm_err)
}

async fn live_count(db: &DatabaseConnection, plan: &QueryPlan<'_>) -> AppResult<i64> {
    let mut select = plan.filtered_select(false);
    if plan.collapse && !plan.entity {
        select.expr(Func::count_distinct(Expr::cust(plan.version_group())));
    } else {
        select.expr(Func::count(Expr::col(Asterisk)));
    }
    fetch_count(db, &select).await
}

pub(super) async fn total_count(
    db: &DatabaseConnection,
    plan: &QueryPlan<'_>,
    rows: usize,
    window: Option<i64>,
) -> AppResult<i64> {
    let q = plan.q;
    if q.force_empty || q.skip_total_count {
        return Ok(0);
    }
    let total = if let Some(total) = window {
        total
    } else if plan.window && plan.start == 0 {
        // Empty first page. Past-the-end pages still need a live count.
        0
    } else if let Some(total) = derived_total_from_page(plan.start, plan.limit, rows) {
        total
    } else if let Some(kind) = compact_library_total_type(q)
        && let Some(total) =
            count_compact_library_items(db, q, kind, plan.start.saturating_add(rows as i64)).await?
    {
        total
    } else {
        live_count(db, plan).await?
    };
    Ok(q.virtual_rule
        .as_ref()
        .and_then(|rule| rule.max_pool_items)
        .map_or(total, |cap| Ord::min(total, Ord::max(cap, 0))))
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn window_total_count_targets_non_empty_search_queries_only() {
        let mut query = ItemQuery::default();
        assert!(!should_use_window_total_count(&query, Some(30)));

        query.name_contains = Some("   ".into());
        assert!(!should_use_window_total_count(&query, Some(30)));

        query.name_contains = Some("猫".into());
        assert!(should_use_window_total_count(&query, Some(30)));
        assert!(should_use_window_total_count(&query, None));
        assert!(!should_use_window_total_count(&query, Some(0)));

        query.skip_total_count = true;
        assert!(!should_use_window_total_count(&query, Some(30)));
    }
}
