//! Extra filters and sort clauses for Person entries returned by /Items.
//! Keep the visibility predicate on the same credit as all parent constraints.
use super::*;
use crate::entities::person_provider_ids::{Column as ProviderCol, Entity as Providers};
use crate::repo::SortSpec;
use sea_orm::sea_query::NullOrdering;

fn provider_match(provider: &str, external_id: Option<&str>) -> Expr {
    let mut binding = Query::select();
    binding
        .expr(Expr::Constant(1.into()))
        .from(Providers)
        .and_where(Expr::col((Providers, ProviderCol::PersonId)).eq(person_col(Col::Id)))
        .and_where(ProviderCol::Provider.eq(provider.to_ascii_lowercase()));
    if let Some(value) = external_id {
        // Provider IDs use ASCII case folding. The canonical binding table
        // already rejects empty IDs and strips surrounding spaces on write.
        binding.and_where(Expr::cust_with_values(
            "translate(external_id,'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz') = $1",
            [value.trim().to_ascii_lowercase()],
        ));
    }
    Expr::exists(binding.take())
}

fn birth_year() -> Expr {
    Expr::cust("EXTRACT(YEAR FROM person.premiere_date AT TIME ZONE 'UTC')::integer")
}

fn profile_filters(scope: &mut SelectStatement, q: &ItemQuery) {
    if let Some(ids) = &q.ids {
        scope.and_where(person_col(Col::Id).eq(PgFunc::any(ids.clone())));
    }
    if let Some(ids) = q.exclude_ids.as_ref().filter(|v| !v.is_empty()) {
        scope.and_where(person_col(Col::Id).ne(PgFunc::all(ids.clone())));
    }
    if let Some(term) = q
        .name_contains
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        scope.cond_where(person_search(term, q.enable_chinese_search));
    }
    if let Some(year) = q.production_year {
        scope.and_where(birth_year().eq(year));
    }
    if let Some(years) = q.production_years.as_ref().filter(|v| !v.is_empty()) {
        scope.and_where(birth_year().eq(PgFunc::any(years.clone())));
    }
    if let Some(min) = q.min_premiere_date {
        scope.and_where(person_col(Col::PremiereDate).gte(min));
    }
    if let Some(max) = q.max_premiere_date {
        scope.and_where(person_col(Col::PremiereDate).lte(max));
    }
    if let Some(expected) = q.is_unaired {
        scope.and_where(
            person_col(Col::PremiereDate)
                .gt(Expr::current_timestamp())
                .eq(expected),
        );
    }
    if let Some(expected) = q.has_overview {
        let present = Expr::cust(
            r#"COALESCE(person.overview COLLATE "pg_unicode_fast" ~ '[^[:space:]]', FALSE)"#,
        );
        scope.and_where(present.eq(expected));
    }
    if let Some(filters) = &q.any_provider_id_equals {
        let mut any = Condition::any();
        for (provider, value) in filters {
            any = any.add(provider_match(provider, Some(value)));
        }
        scope.cond_where(any);
    }
    for (provider, expected) in &q.provider_id_presence {
        scope.and_where(provider_match(provider, None).eq(*expected));
    }
    if let Some(prefix) = &q.name_starts_with {
        scope.and_where(Expr::cust_with_values(
            r#"starts_with(lower(person.name COLLATE "pg_unicode_fast"), $1)"#,
            [prefix.to_lowercase()],
        ));
    }
    let sort_text = || {
        Expr::cust(
            r#"lower(regexp_replace(person.name COLLATE "pg_unicode_fast", '^[[:space:]]+|[[:space:]]+$', '', 'g')) COLLATE "C""#,
        )
    };
    if let Some(bound) = &q.name_starts_with_or_greater {
        scope.and_where(sort_text().gte(bound.to_lowercase()));
    }
    if let Some(bound) = &q.name_less_than {
        scope.and_where(sort_text().lt(bound.to_lowercase()));
    }
}

pub(in crate::repo) fn person_item_scope(
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    query: &ItemQuery,
) -> SelectStatement {
    let entity_filter = Condition::all()
        .add_option(
            query
                .library_id
                .map(|id| Expr::col(("entity", EntityCol::LibraryId)).eq(id)),
        )
        .add_option(
            query
                .parent_id
                .map(|id| Expr::col(("entity", Catalog::ParentId)).eq(id)),
        )
        .add_option(query.series_id.map(|id| {
            Expr::col(("entity", EntityCol::TvParentId))
                .in_subquery(crate::repo::items::series_parent_ids(id))
        }))
        .add_option(
            query
                .season_id
                .map(|id| Expr::col(("entity", Catalog::SeasonId)).eq(id)),
        );
    let mut scope = visible_people(Some(library_ids), policy, entity_filter);
    profile_filters(&mut scope, query);
    if let (Some(user), Some(expected)) = (query.user_id, query.is_favorite) {
        scope.and_where(person_favorite(user).eq(expected));
    }
    scope
}

pub(in crate::repo) fn profile_sort_key(q: &ItemQuery, key: SortKey) -> Option<Expr> {
    Some(match key {
        SortKey::Name => person_display_name(),
        SortKey::SortName | SortKey::SeriesSortName => person_sort_name(),
        SortKey::Random => Expr::cust("RANDOM()"),
        SortKey::DateCreated | SortKey::DateLastContentAdded => person_col(Col::DateCreated),
        SortKey::DateModified => person_col(Col::DateModified),
        SortKey::PremiereDate => person_col(Col::PremiereDate),
        SortKey::ProductionYear => birth_year(),
        SortKey::IsFavoriteOrLiked => person_favorite(q.user_id?),
        _ => return None,
    })
}

fn order_profiles(page: &mut SelectStatement, q: &ItemQuery, global: bool) {
    if q.order_by_ids
        && let Some(ids) = &q.ids
    {
        page.order_by_expr(
            Expr::cust_with_values("array_position($1::bigint[], person.id)", [ids.clone()]),
            Order::Asc,
        );
        return;
    }
    let sort = SortSpec::parse(q.sort_by.as_deref(), q.sort_order.as_deref());
    if sort.clauses.len() == 1
        && matches!(
            sort.primary_key(),
            SortKey::SortName | SortKey::Name | SortKey::DateCreated
        )
    {
        order_people(
            page,
            sort.is_primary_date_created(),
            sort.primary_direction.is_descending(),
            global && sort.primary_key() != SortKey::SortName,
        );
        return;
    }
    for clause in sort.clauses {
        if clause.key == SortKey::IsFavoriteOrLiked && q.is_favorite.is_some() {
            continue;
        }
        if let Some(key) = profile_sort_key(q, clause.key) {
            page.order_by_expr_with_nulls(key, clause.direction.sea_order(), NullOrdering::Last);
        }
    }
    order_people(page, false, sort.primary_direction.is_descending(), global);
}

#[derive(FromQueryResult)]
struct PageRow {
    #[sea_orm(nested)]
    person: PersonQueryRow,
    page_total: i64,
}

/// Check only the requested IDs before paging together with other resource kinds.
pub async fn requested_person_ids(
    pool: &PgPool,
    query: &ItemQuery,
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<i64>> {
    let libraries = query.library_ids.as_deref().unwrap_or_default();
    if query.ids.as_ref().is_none_or(Vec::is_empty)
        || libraries.is_empty()
        || query.force_empty
        || query
            .any_provider_id_equals
            .as_ref()
            .is_some_and(Vec::is_empty)
    {
        return Ok(Vec::new());
    }
    let mut ids = person_item_scope(libraries, policy, query);
    ids.expr(person_col(Col::Id));
    crate::orm::fetch_values(&orm_db(pool), &ids).await
}

/// Return just the requested profiles. Sort keys remain in PostgreSQL.
pub async fn filtered_people_page(
    pool: &PgPool,
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    query: &ItemQuery,
    fields: Option<PersonListFields>,
    global: bool,
) -> DbResult<PagedResult<PersonRow>> {
    if library_ids.is_empty()
        || query.force_empty
        || query
            .any_provider_id_equals
            .as_ref()
            .is_some_and(Vec::is_empty)
        || (query.is_favorite.is_some() && query.user_id.is_none())
    {
        return Ok(PagedResult {
            items: Vec::new(),
            total_count: 0,
        });
    }
    let db = orm_db(pool);
    let mut scope = person_item_scope(library_ids, policy, query);
    let include_total = !query.skip_total_count && !fields.is_some_and(|f| f.skip_total_count);
    if query.limit.is_some_and(|limit| limit <= 0) {
        let total_count = if include_total {
            scope.expr(Expr::col(Asterisk).count());
            count_people(&db, &scope).await?
        } else {
            0
        };
        return Ok(PagedResult {
            items: Vec::new(),
            total_count,
        });
    }
    let mut page = scope;
    apply_person_projection(&mut page, Alias::new("person"), fields);
    page.expr_as(
        Expr::cust(if include_total {
            "COUNT(*) OVER ()"
        } else {
            "0::bigint"
        }),
        "page_total",
    );
    order_profiles(&mut page, query, global);
    if let Some(limit) = query.limit {
        page.limit(Ord::max(limit, 0) as u64);
    }
    page.offset(Ord::max(query.start_index, 0) as u64);
    let rows = fetch_rows::<PageRow>(&db, &page).await?;
    // /Items reports zero on a positive-limit page beyond the last match.
    let total_count = rows.first().map_or(0, |first| first.page_total);
    let items = rows.into_iter().map(|row| row.person.into()).collect();
    Ok(PagedResult { items, total_count })
}
