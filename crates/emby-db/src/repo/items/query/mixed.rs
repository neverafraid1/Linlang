//! /Items may include people alongside media. Order only narrow keys across
//! both sources. The same statement projects the final page by primary key.
use super::super::sort::apply_projected_sort_orders;
use super::pagination::{VERSION, version_representatives};
use super::{ItemQuery, Projection, QueryPlan, SortKey, SqlSortTerm, filters};
use crate::{
    entities::libraries,
    error::DbResult,
    models::MediaItemRow,
    orm::{col_in_scope, fetch_optional_value, orm_db, orm_err},
    projections::{
        media_item::{Catalog, apply_media_item_projection, decode_media_item_row},
        person::project_person,
    },
    repo::people::{PersonListFields, PersonRow, person_item_scope, profile_sort_key},
};
use sea_orm::{
    ConnectionTrait, DbErr, ExprTrait, JoinType,
    sea_query::{Alias, Asterisk, Expr, NullOrdering, Query, SelectStatement, UnionType},
};
use sqlx::PgPool;

// NULL for media. The identity key gives same-name people the same order
// as the dedicated profile pages, while lookups still use the numeric PK.
const PROFILE_KEY: &str = "_profile_key";

/// Keep the SQL positions while the application enriches media in one batch.
#[derive(Default)]
pub struct MixedPage {
    pub media: Vec<MediaItemRow>,
    pub people: Vec<(usize, PersonRow)>,
    pub total_count: i64,
}

fn candidates(plan: &QueryPlan<'_>, people: &ItemQuery) -> SelectStatement {
    let mut media = plan.filtered_select(true);
    let id = if plan.entity {
        ("media_items", "primary_version_id")
    } else {
        ("version", "id")
    };
    media
        .expr_as(Expr::cust("NULL::text"), PROFILE_KEY)
        .expr_as(Expr::col(id), VERSION);
    let mut profiles = person_item_scope(
        people.library_ids.as_deref().unwrap_or_default(),
        filters::visibility(people),
        people,
    );
    profiles
        .expr_as(Expr::col(("person", "identity_key")), PROFILE_KEY)
        .expr_as(Expr::col(("person", "id")), VERSION);

    // A row outside the leading offset + limit of its own source cannot
    // enter the merged page. An exact count still needs every candidate.
    let prefix = plan
        .limit
        .filter(|_| plan.q.skip_total_count)
        .map(|limit| plan.start as u64 + limit as u64);
    for (i, term) in plan.terms.iter().enumerate() {
        let key = term.key.and_then(|key| profile_sort_key(people, key));
        // Constants cannot change the order within this source. Ordering an
        // untyped NULL here would coerce it to text before UNION sees its type.
        if prefix.is_some() && key.is_some() {
            term.apply_order_to_select(&mut profiles, Expr::col(Alias::new(SqlSortTerm::alias(i))));
        }
        let profile = key.unwrap_or_else(|| {
            Expr::cust(match term.key {
                Some(SortKey::SeriesPresentation) => "2",
                Some(SortKey::IsFolder) => "FALSE",
                Some(SortKey::IsPlayed) => "1",
                Some(SortKey::PlayCount) => "0",
                _ => "NULL",
            })
        });
        profiles.expr_as(profile, Alias::new(SqlSortTerm::alias(i)));
        let expr = if term.key == Some(SortKey::Name) {
            // Match the case-insensitive display name used for profiles.
            Expr::cust(
                r#"translate(btrim(media_items.name), 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') COLLATE "C""#,
            )
        } else {
            plan.sort_expression(term)
        };
        media.expr_as(expr, Alias::new(SqlSortTerm::alias(i)));
    }
    let mut media = representatives(plan, media);
    if let Some(limit) = prefix {
        profiles
            .order_by(PROFILE_KEY, plan.sort.primary_direction.sea_order())
            .limit(limit);
        if plan.entity
            && let Some(ids) = plan.q.library_ids.as_deref()
        {
            media = library_prefixes(plan, media, ids, limit);
        }
    }
    media.union(UnionType::All, profiles);
    media
}

// Catalog ordering indexes start with (library_id, type). A single
// parameterized index walk per visible library can stop at the page bound.
// Only the entity path has one representative per row before this step.
fn library_prefixes(
    plan: &QueryPlan<'_>,
    mut media: SelectStatement,
    ids: &[i64],
    limit: u64,
) -> SelectStatement {
    media.and_where(
        Expr::col(("media_items", "library_id")).equals((libraries::Entity, libraries::Column::Id)),
    );
    apply_projected_sort_orders(
        &mut media,
        &plan.terms,
        None,
        Expr::col(VERSION),
        plan.sort.primary_direction,
    );
    media.limit(limit);
    Query::select()
        .column(("prefix", Asterisk))
        .from(libraries::Entity)
        .join_lateral(JoinType::InnerJoin, media, "prefix", Expr::cust("TRUE"))
        .and_where(col_in_scope(libraries::Column::Id, ids.iter().copied()))
        .take()
}

fn representatives(plan: &QueryPlan<'_>, mut media: SelectStatement) -> SelectStatement {
    if !plan.collapse || plan.entity {
        return media;
    }
    // Pick the same representative as a plain catalog page before counting.
    media
        .expr_as(Expr::col(("media_items", "id")), "_selected_entity_id")
        .expr_as(
            Expr::col(("media_items", "date_created")),
            "_entity_date_created",
        )
        .expr_as(
            Expr::cust("CASE WHEN version.id = media_items.primary_version_id THEN 0 ELSE 1 END"),
            "_primary_rank",
        )
        .expr_as(Expr::cust(plan.version_group()), "_version_group")
        .column(("version", "run_time_ticks"));
    let mut grouped = Query::select();
    grouped.columns([PROFILE_KEY, VERSION]).from_subquery(
        version_representatives(media, plan.q.collection_id.is_some()),
        "representatives",
    );
    for i in 0..plan.terms.len() {
        grouped.column(Alias::new(SqlSortTerm::alias(i)));
    }
    grouped
}

fn order_page(select: &mut SelectStatement, plan: &QueryPlan<'_>) {
    for (i, term) in plan.terms.iter().enumerate() {
        term.apply_order_to_select(select, Expr::col(Alias::new(SqlSortTerm::alias(i))));
    }
    let tie = plan.sort.primary_direction.sea_order();
    select
        .order_by_expr_with_nulls(Expr::col(PROFILE_KEY), tie.clone(), NullOrdering::First)
        .order_by(VERSION, tie);
}

fn project_page(
    plan: &QueryPlan<'_>,
    mut page: SelectStatement,
    fields: PersonListFields,
) -> SelectStatement {
    page.column(Asterisk);
    if !plan.q.skip_total_count {
        page.expr_as(Expr::cust("COUNT(*) OVER ()"), "page_total");
    }
    order_page(&mut page, plan);
    page.offset(plan.start as u64);
    if let Some(limit) = plan.limit {
        page.limit(limit as u64);
    }
    // Keep both payload lookups correlated with the selected page. A plain
    // join can hash the whole catalog view, aggregating images for off-page
    // items before PostgreSQL checks their version IDs.
    let mut media = Query::select();
    apply_media_item_projection(
        &mut media,
        Alias::new("media_items"),
        Alias::new("version"),
        plan.q.fields,
    );
    media
        .from_as("media_versions", "version")
        .join_as(
            JoinType::InnerJoin,
            Catalog::Table,
            "media_items",
            Expr::col(("media_items", "id")).equals(("version", "entity_id")),
        )
        .and_where(Expr::col(("page", PROFILE_KEY)).is_null())
        .and_where(Expr::col(("version", "id")).equals(("page", VERSION)))
        .limit(1);
    let mut profile = Query::select();
    project_person(&mut profile, Alias::new("person"), Some(fields), "person_");
    profile
        .from_as("person_profiles", "person")
        .and_where(Expr::col(("page", PROFILE_KEY)).is_not_null())
        .and_where(Expr::col(("person", "id")).equals(("page", VERSION)))
        .limit(1);
    let mut result = Query::select();
    result
        .from_subquery(page, "page")
        .expr_as(Expr::col(("page", PROFILE_KEY)).is_not_null(), "is_person")
        .join_lateral(JoinType::LeftJoin, media, "media", Expr::cust("TRUE"))
        .join_lateral(JoinType::LeftJoin, profile, "profile", Expr::cust("TRUE"))
        .column(("profile", Asterisk));
    if !plan.q.skip_total_count {
        result.column(("page", "page_total"));
    }
    if let Some(index) = plan.terms.iter().position(|term| plan.search_runtime(term)) {
        result.expr_as(
            Expr::col(("page", Alias::new(SqlSortTerm::alias(index)))),
            "search_runtime",
        );
    }
    result.column(("media", Asterisk));
    order_page(&mut result, plan);
    result
}

pub async fn query_mixed_items(
    pool: &PgPool,
    query: &ItemQuery,
    person_exclusions: &[i64],
    fields: PersonListFields,
) -> DbResult<MixedPage> {
    let mut media = query.clone();
    media.normalize_types();
    if let Some(types) = &mut media.item_types
        && types.iter().any(|t| t != "Person")
    {
        types.retain(|t| t != "Person");
    }
    let plan = QueryPlan::new(&media, Projection::Mixed);
    if media.force_empty || (plan.limit == Some(0) && media.skip_total_count) {
        return Ok(MixedPage::default());
    }
    let mut people = query.clone();
    people.exclude_ids = Some(person_exclusions.to_vec());
    let union = candidates(&plan, &people);
    let mut page = Query::select();
    page.from_subquery(union, "candidates");
    let db = orm_db(pool);
    if plan.limit == Some(0) {
        page.expr(Expr::col(Asterisk).count());
        let total_count = fetch_optional_value(&db, &page)
            .await?
            .ok_or_else(|| orm_err(DbErr::RecordNotFound("missing mixed count".into())))?;
        return Ok(MixedPage {
            total_count,
            ..Default::default()
        });
    }
    let rows = db
        .query_all(&project_page(&plan, page, fields))
        .await
        .map_err(orm_err)?;
    let mut result = MixedPage::default();
    let sorted_by_runtime = plan.terms.iter().any(|term| plan.search_runtime(term));
    for (position, row) in rows.into_iter().enumerate() {
        if position == 0 && !media.skip_total_count {
            result.total_count = row.try_get("", "page_total").map_err(orm_err)?;
        }
        if row.try_get("", "is_person").map_err(orm_err)? {
            result
                .people
                .push((position, PersonRow::decode_with_prefix(&row, "person_")?));
        } else {
            let mut decoded = decode_media_item_row(&row, media.fields)?;
            if sorted_by_runtime {
                decoded.run_time_ticks = row.try_get("", "search_runtime").map_err(orm_err)?;
            }
            result.media.push(decoded);
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repo::items::MediaItemFields;
    use sea_orm::sea_query::PostgresQueryBuilder;

    #[test]
    fn mixed_page_projects_media_only_for_selected_versions() {
        for images in [false, true] {
            let query = ItemQuery {
                library_ids: Some(vec![1]),
                limit: Some(50),
                fields: MediaItemFields {
                    images,
                    ..MediaItemFields::BASIC
                },
                ..Default::default()
            };
            let plan = QueryPlan::new(&query, Projection::Mixed);
            let mut page = Query::select();
            page.from_subquery(candidates(&plan, &query), "candidates");
            let sql = project_page(&plan, page, PersonListFields::default())
                .to_string(PostgresQueryBuilder);
            let parts: Vec<_> = sql.split("LEFT JOIN LATERAL (").collect();
            assert_eq!(parts.len(), 3, "{sql}");
            assert!(parts[0].contains("LIMIT 50"));
            let media = parts[1];
            assert!(media.contains(r#""page"."_profile_key" IS NULL"#));
            assert!(media.contains(r#""version"."id" = "page"."_selected_version_id""#));
            assert!(media.contains(r#"LIMIT 1) AS "media""#));
            assert_eq!(media.contains(r#""media_items"."image_tags""#), images);
            assert!(!media.contains('*'));
            assert!(!media.contains("media_streams"));
            assert!(!media.contains("media_sources"));
            assert!(parts[2].contains(r#""page"."_profile_key" IS NOT NULL"#));
        }
    }
}
