//! Discovery queries keep the membership predicate inside PostgreSQL.
use super::{ItemQuery, Projection, QueryPlan, VirtualLibraryQuery, filters};
use crate::{
    DbError, DbResult,
    entities::{media_entities::Entity as Entities, user_item_data::Entity as History},
    models::MediaItemRow,
    orm::{fetch_optional, fetch_optional_value, fetch_values, orm_db},
    projections::media_item::{
        fetch_counted_media_items_from_statement, media_item_select_list_sql,
    },
    repo::{items::MediaItemFields, positional_policy_filter},
};
use sea_orm::{
    DbBackend, ExprTrait, JoinType, Order, Statement, Value,
    sea_query::{Expr, PostgresQueryBuilder, Query, SelectStatement},
};
use sqlx::PgPool;
use uuid::Uuid;

fn recent_versions(plan: &QueryPlan<'_>, user: Uuid, limit: u64) -> SelectStatement {
    let mut matched = plan.filtered_select(false);
    matched
        .and_where(Expr::col(("media_items", "content_id")).equals(("history", "content_id")))
        .order_by(("media_items", "date_created"), Order::Asc)
        .order_by(("media_items", "id"), Order::Asc)
        .limit(1);
    if plan.entity {
        matched.expr_as(
            Expr::col(("media_items", "primary_version_id")),
            "version_id",
        );
    } else {
        matched
            .expr_as(Expr::col(("version", "id")), "version_id")
            .order_by_expr(
                Expr::cust("CASE WHEN version.id=media_items.primary_version_id THEN 0 ELSE 1 END"),
                Order::Asc,
            )
            .order_by_expr(Expr::cust("version.run_time_ticks IS NULL"), Order::Asc)
            .order_by(("version", "id"), Order::Asc);
    }
    Query::select()
        .column(("matched", "version_id"))
        .from_as(History, "history")
        .join_lateral(JoinType::InnerJoin, matched, "matched", Expr::cust("TRUE"))
        .and_where(Expr::col(("history", "user_id")).eq(user))
        .and_where(Expr::col(("history", "last_played_date")).is_not_null())
        .order_by(("history", "last_played_date"), Order::Desc)
        .order_by(("matched", "version_id"), Order::Asc)
        .limit(limit)
        .take()
}

impl ItemQuery {
    pub async fn recently_played_movies(
        &self,
        pool: &PgPool,
        user: Uuid,
        limit: i64,
    ) -> DbResult<Vec<MediaItemRow>> {
        if self.force_empty || self.ids.as_ref().is_some_and(Vec::is_empty) || limit <= 0 {
            return Ok(Vec::new());
        }
        let mut q = self.clone();
        q.normalize_types();
        let plan = QueryPlan::new(&q, Projection::Targets);
        let ids =
            fetch_values::<i64>(&orm_db(pool), &recent_versions(&plan, user, limit as u64)).await?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        q.ids = Some(ids);
        q.order_by_ids = true;
        q.limit = Some(limit);
        q.start_index = 0;
        q.skip_total_count = true;
        Ok(super::query_items(pool, &q).await?.items)
    }

    pub async fn contains_series(&self, pool: &PgPool, series_id: i64) -> DbResult<bool> {
        let mut probe = self.unbounded_virtual_entity_subquery();
        probe
            .and_where(Expr::col(("media_items", "primary_version_id")).eq(series_id))
            .limit(1);
        Ok(fetch_optional_value::<i64>(&orm_db(pool), &probe)
            .await?
            .is_some())
    }
}

fn candidates(rule: &ItemQuery, user: Uuid) -> DbResult<(String, Vec<Value>)> {
    let policy = filters::visibility(rule);
    let (tags, filter) = positional_policy_filter(
        "m",
        3,
        policy.blocked_tags,
        policy.tag_blocking_mode_inclusive,
        policy.block_unrated,
    );
    let mut values: Vec<Value> = vec![
        user.into(),
        rule.library_ids
            .clone()
            .ok_or_else(|| DbError::ValidationError("Missing Next Up library scope".into()))?
            .into(),
        policy.parental_rating_limit.into(),
        tags.into(),
        policy.tag_blocking_mode_inclusive.into(),
    ];
    let (sql, binds) = Query::select()
        .column(("series", "primary_version_id"))
        .from_as(Entities, "series")
        .and_where(
            Expr::col(("series", "id")).in_subquery(rule.unbounded_virtual_entity_subquery()),
        )
        .build(PostgresQueryBuilder);
    let eligible = ItemQuery::shift_pg_placeholders(&sql, values.len());
    values.extend(binds.0);
    // Share both episode ordering and visibility with the physical Next Up CTE.
    // Fail closed if either series constraint in that template changes.
    let mut cte = include_str!("../next_up_candidates.sql")
        .strip_prefix("WITH ")
        .ok_or_else(|| DbError::InternalError("Invalid Next Up template".into()))?
        .to_owned();
    for key in ["m.series_id", "scope.folder_id"] {
        let old = format!("($3::bigint[] IS NULL OR {key} = ANY($3))");
        if !cte.contains(&old) {
            return Err(DbError::InternalError(format!(
                "Missing Next Up constraint for {key}"
            )));
        }
        cte = cte.replace(&old, &format!("{key} IN (SELECT * FROM eligible_series)"));
    }
    let cte = cte.replace("{policy_filter}", &filter);
    Ok((
        format!("WITH eligible_series AS NOT MATERIALIZED ({eligible}), {cte}"),
        values,
    ))
}

impl VirtualLibraryQuery {
    pub async fn next_up_for_rule(
        pool: &PgPool,
        rule: &ItemQuery,
        user: Uuid,
        start: i64,
        limit: i64,
        total: bool,
        fields: MediaItemFields,
    ) -> DbResult<(Vec<MediaItemRow>, i32)> {
        if !rule
            .virtual_rule
            .as_ref()
            .is_some_and(Self::is_unbounded_pure_rule)
        {
            return Err(DbError::ValidationError(
                "Expected an unbounded Next Up rule".into(),
            ));
        }
        let (cte, values) = candidates(rule, user)?;
        let db = orm_db(pool);
        let (items, count) = if limit > 0 {
            let columns = media_item_select_list_sql("media_items", "version", fields);
            let window = if total {
                "COUNT(*) OVER ()"
            } else {
                "0::bigint"
            };
            let n = values.len();
            let sql = format!(
                "{cte}, page AS (
                SELECT item_id,last_played_date,{window} AS __total_count FROM candidates
                ORDER BY last_played_date DESC,sort_name ASC,item_id ASC LIMIT ${} OFFSET ${})
                SELECT page.__total_count,{columns} FROM page
                JOIN media_versions version ON version.id=page.item_id
                JOIN catalog_entries media_items ON media_items.id=version.entity_id
                ORDER BY page.last_played_date DESC,media_items.sort_name ASC,version.id ASC",
                n + 1,
                n + 2
            );
            let params = values
                .iter()
                .cloned()
                .chain([Value::from(limit), Value::from(Ord::max(start, 0))]);
            // arch-guard: allow-raw-sql(Shared DISTINCT ON and materialized Next Up CTE with rule semi-joins and window total)
            let stmt = Statement::from_sql_and_values(DbBackend::Postgres, sql, params);
            fetch_counted_media_items_from_statement(&db, stmt, "__total_count", fields).await?
        } else {
            (Vec::new(), None)
        };
        let count = if let Some(count) = count {
            count
        } else if total && (start > 0 || limit <= 0) {
            #[derive(sea_orm::FromQueryResult)]
            struct Count {
                total: i64,
            }
            // arch-guard: allow-raw-sql(Reuse identical Next Up candidate CTE for empty offsets and count-only requests)
            let stmt = Statement::from_sql_and_values(
                DbBackend::Postgres,
                format!("{cte} SELECT COUNT(*) AS total FROM candidates"),
                values,
            );
            fetch_optional::<Count>(&db, stmt)
                .await?
                .ok_or_else(|| DbError::InternalError("Missing Next Up count".into()))?
                .total
        } else {
            0
        };
        Ok((items, i32::try_from(count).unwrap_or(i32::MAX)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_and_both_next_up_series_scopes_apply_the_rule() -> DbResult<()> {
        let user = Uuid::nil();
        let q = ItemQuery {
            library_ids: Some(vec![4]),
            item_type: Some("Series".into()),
            virtual_rule: Some(VirtualLibraryQuery {
                min_video_width: Some(3800),
                ..Default::default()
            }),
            ..Default::default()
        };
        let (sql, params) = candidates(&q, user)?;
        assert!(sql.contains("m.series_id IN (SELECT * FROM eligible_series)"));
        assert!(sql.contains("scope.folder_id IN (SELECT * FROM eligible_series)"));
        assert!(!sql.contains("ANY($3)") && !sql.contains("{policy_filter}"));
        assert!(params.len() > 5 && sql.contains("$6"));
        let sql = DbBackend::Postgres
            .build(&recent_versions(
                &QueryPlan::new(&q, Projection::Targets),
                user,
                50,
            ))
            .sql
            .replace('"', "");
        assert!(
            sql.contains("history.last_played_date IS NOT NULL")
                && sql.contains("version.width")
                && sql.contains("LIMIT"),
            "{sql}"
        );
        Ok(())
    }
}
