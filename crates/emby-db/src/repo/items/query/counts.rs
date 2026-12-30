//! Filtered page totals and exact live aggregates.
use super::{ItemQuery, Projection, QueryPlan, filters};
use crate::error::DbResult;
use crate::{
    orm::{fetch_optional_value, fetch_values, orm_db, orm_err},
    repo::items::derived_total_from_page,
};
use sea_orm::{
    DatabaseConnection, DbErr,
    sea_query::{Asterisk, Expr, Func, SelectStatement, UnionType},
};
use sqlx::PgPool;
use std::collections::HashMap;

pub(super) fn should_use_window_total_count(q: &ItemQuery, effective_limit: Option<i64>) -> bool {
    !q.skip_total_count
        && effective_limit != Some(0)
        && (q.name_contains.as_deref().is_some_and(|term| !term.trim().is_empty())
            // Both page and count would otherwise probe the same TV folders.
            || (q.user_id.is_some() && q.is_played.is_some()
                && filters::item_query_can_include_tv_folder(q)))
}

fn count_select(plan: &QueryPlan<'_>) -> SelectStatement {
    let mut select = plan.filtered_select(false);
    if plan.collapse && !plan.entity {
        select.expr(Func::count_distinct(Expr::cust(plan.version_group())));
    } else {
        select.expr(Func::count(Expr::col(Asterisk)));
    }
    select
}

fn capped_total(q: &ItemQuery, total: i64) -> i64 {
    q.virtual_rule
        .as_ref()
        .and_then(|rule| rule.max_pool_items)
        .map_or(total, |cap| Ord::min(total, Ord::max(cap, 0)))
}

/// Each rule has its own indexed predicates and version grouping. Keep those
/// plans independent and batch the round trips for root ChildCount requests.
pub async fn count_rule_libraries(
    pool: &PgPool,
    mut queries: Vec<(i64, ItemQuery)>,
) -> DbResult<HashMap<i64, i64>> {
    let db = orm_db(pool);
    let mut counts = HashMap::with_capacity(queries.len());
    // Bound the size of the UNION even for unpaged library listings.
    for batch in queries.chunks_mut(32) {
        let mut union: Option<SelectStatement> = None;
        for (id, query) in batch.iter_mut() {
            if query.force_empty {
                counts.insert(*id, 0);
                continue;
            }
            query.normalize_types();
            let mut select = count_select(&QueryPlan::new(query, Projection::Rows));
            select.expr(Expr::val(*id));
            if let Some(combined) = &mut union {
                combined.union(UnionType::All, select);
            } else {
                union = Some(select);
            }
        }
        if let Some(select) = union {
            for (total, id) in fetch_values::<(i64, i64)>(&db, &select).await? {
                counts.insert(id, total);
            }
        }
        for (id, query) in batch {
            if let Some(total) = counts.get_mut(id) {
                *total = capped_total(query, *total);
            }
        }
    }
    Ok(counts)
}

async fn live_count(db: &DatabaseConnection, plan: &QueryPlan<'_>) -> DbResult<i64> {
    fetch_optional_value(db, &count_select(plan))
        .await?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("item count".into())))
}

pub(super) async fn total_count(
    db: &DatabaseConnection,
    plan: &QueryPlan<'_>,
    rows: usize,
    window: Option<i64>,
) -> DbResult<i64> {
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
    } else {
        live_count(db, plan).await?
    };
    Ok(capped_total(q, total))
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn window_total_count_shares_search_and_folder_playback_filters() {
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

        let mut played = ItemQuery {
            user_id: Some(uuid::Uuid::nil()),
            is_played: Some(false),
            item_types: Some(vec!["Movie".into(), "Series".into()]),
            ..Default::default()
        };
        assert!(should_use_window_total_count(&played, Some(20)));
        played.is_played = Some(true);
        assert!(should_use_window_total_count(&played, Some(20)));
        played.exclude_item_types = Some(vec!["Series".into()]);
        assert!(!should_use_window_total_count(&played, Some(20)));
    }
}
