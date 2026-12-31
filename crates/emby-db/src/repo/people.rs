//! Canonical person metadata shared by cast credits in all libraries.

use std::collections::{HashMap, HashSet};

mod credits;
mod items;
use crate::projections::media_item::Catalog;
pub(crate) use credits::replace_credits;
pub use credits::{
    ResolvedCredit, tmdb_keys_for_version, upsert_import_stubs, upsert_person_stubs_keys,
    upsert_stubs,
};
pub use items::{filtered_people_page, requested_person_ids};
pub(in crate::repo) use items::{person_item_scope, profile_sort_key};

use crate::error::{DbError, DbResult};
use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, Condition, ConnectionTrait, DatabaseConnection, DbBackend, DbErr, EntityTrait,
    ExprTrait, FromQueryResult, JoinType, Order, QueryFilter, QuerySelect, SelectExt, Statement,
    TransactionTrait,
    sea_query::{
        Alias, Asterisk, CommonTableExpression, Expr, Func, OnConflict, Query, SelectStatement,
        WithClause, extension::postgres::PgFunc,
    },
};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::{
        media_entities::{Column as EntityCol, Entity as MediaEntities},
        people::{Column as Col, Entity as People},
        person_credits::{Column as CreditCol, Entity as Credits},
        user_person_data::{self, Column as UserCol, Entity as UserData},
    },
    orm::{
        alias_col_eq_any, col_eq_any, fetch_all, fetch_optional_row, fetch_optional_value,
        fetch_rows, orm_db, orm_err,
    },
    projections::person::apply_person_projection,
    repo::{
        PagedResult, SortKey, VisibilityPolicy, can_use_cjk_search_index, escape_like_substring,
        items::ItemQuery, pagination::derived_total_from_page, seaorm_visibility_condition,
        search_index::person_search_text, search_patterns,
    },
};

query_result! {
    #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
    pub struct PersonRow {
        pub id: i64,
        pub identity_key: String,
        pub name: String,
        pub overview: Option<String>,
        pub provider_ids: Value,
        pub external_urls: Value,
        pub image_url: Option<String>,
        pub image_path: Option<String>,
        pub primary_image_tag: Option<String>,
        pub premiere_date: Option<DateTime<Utc>>,
        pub production_locations: Value,
        pub metadata_refreshed_at: Option<DateTime<Utc>>,
        pub metadata_refresh_attempted_at: Option<DateTime<Utc>>,
        pub date_created: DateTime<Utc>,
        pub date_modified: DateTime<Utc>,
    }

    #[derive(FromQueryResult)]
    struct PersonQueryRow;
}

impl PersonRow {
    pub(super) fn decode(row: &sea_orm::QueryResult) -> DbResult<Self> {
        Self::decode_with_prefix(row, "")
    }

    pub(super) fn decode_with_prefix(row: &sea_orm::QueryResult, prefix: &str) -> DbResult<Self> {
        PersonQueryRow::from_query_result(row, prefix)
            .map(Into::into)
            .map_err(orm_err)
    }
}

#[derive(Debug, Clone)]
pub struct PersonStub {
    pub identity_key: String,
    pub name: String,
    pub provider_ids: Value,
    pub image_url: Option<String>,
}

/// The optional, wide fields supported by a person list. Detail lookups use
/// the full profile. A basic list never expands the provider-ID subquery.
#[derive(Clone, Copy, Debug, Default)]
pub struct PersonListFields {
    pub provider_ids: bool,
    pub external_urls: bool,
    pub skip_images: bool,
    pub skip_total_count: bool,
}

pub struct PeopleFavoriteFilter<'a> {
    pub person_ids: super::taxonomy::TaxonomyIds,
    pub entity_ids: Option<&'a [i64]>,
    pub rule: Option<&'a ItemQuery>,
    pub user_id: Uuid,
    pub is_favorite: bool,
    pub include_item_types: Option<&'a [String]>,
    pub parent_id: Option<i64>,
    pub recursive: bool,
}

fn person_col(col: Col) -> Expr {
    Expr::col((Alias::new("person"), col))
}

pub(super) fn filter_person_ids(
    scope: &mut SelectStatement,
    include: Option<&[i64]>,
    exclude: &[i64],
) {
    if let Some(ids) = include {
        scope.and_where(person_col(Col::Id).eq(PgFunc::any(ids.to_vec())));
    }
    if !exclude.is_empty() {
        scope.and_where(person_col(Col::Id).ne(PgFunc::all(exclude.to_vec())));
    }
}

fn favorite_condition(user_id: Uuid) -> Condition {
    Condition::all()
        .add(UserCol::UserId.eq(user_id))
        .add(Expr::col((UserData, UserCol::IsFavorite)).eq(Expr::Constant(true.into())))
}

pub struct PersonDirectoryScope<'a> {
    pub descending: bool,
    pub video_item_types: &'a [&'a str],
    pub include_item_types: Option<&'a [String]>,
    pub parent_id: Option<i64>,
    pub recursive: bool,
    pub scoped_entity_ids: Option<&'a [i64]>,
    pub rule: Option<&'a ItemQuery>,
    pub search: Option<&'a str>,
    pub enable_chinese_search: bool,
    pub person_ids: super::taxonomy::TaxonomyIds,
}

fn build_entity_scope_condition(
    entity_ids: Option<&[i64]>,
    rule: Option<&ItemQuery>,
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
) -> Condition {
    let entity = Alias::new("entity");
    let col = |column| Expr::col((entity.clone(), column));
    let relation = |column| Expr::col((entity.clone(), column));
    let mut scope = Condition::all();
    if let Some(rule) = rule {
        scope = scope.add(col(EntityCol::Id).in_subquery(rule.unbounded_virtual_entity_subquery()));
    }
    if let Some(ids) = entity_ids {
        scope = scope.add(alias_col_eq_any(
            entity.clone(),
            EntityCol::Id,
            ids.to_vec(),
        ));
    }
    if let Some(types) = include_item_types.filter(|types| !types.is_empty()) {
        let lowered = types
            .iter()
            .map(|t| t.to_ascii_lowercase())
            .collect::<Vec<_>>();
        scope = scope.add(Func::lower(col(EntityCol::Type)).eq(PgFunc::any(lowered)));
    }
    if let Some(id) = parent_id {
        let mut parent = Condition::any().add(relation(Catalog::ParentId).eq(id));
        if recursive {
            parent = parent
                .add(col(EntityCol::LibraryId).eq(id))
                .add(relation(Catalog::SeriesId).eq(id))
                .add(relation(Catalog::SeasonId).eq(id));
        } else {
            parent = parent.add(
                relation(Catalog::ParentId)
                    .is_null()
                    .and(col(EntityCol::LibraryId).eq(id)),
            );
        }
        scope = scope.add(parent);
    }
    scope
}

fn entity_scope(filter: &PeopleFavoriteFilter<'_>) -> Condition {
    build_entity_scope_condition(
        filter.entity_ids,
        filter.rule,
        filter.include_item_types,
        filter.parent_id,
        filter.recursive,
    )
}

fn visible_credits(
    library_ids: Option<&[i64]>,
    policy: VisibilityPolicy<'_>,
    entity_filter: Condition,
    person_id: Expr,
) -> SelectStatement {
    let entity = Alias::new("entity");
    let mut credit = Query::select();
    credit
        .expr(Expr::Constant(1.into()))
        .from(Credits)
        .join_as(
            JoinType::InnerJoin,
            Catalog::Table,
            entity.clone(),
            Expr::col((entity.clone(), EntityCol::Id)).equals((Credits, CreditCol::EntityId)),
        )
        .and_where(Expr::col((Credits, CreditCol::PersonId)).eq(person_id))
        .and_where(Expr::col((entity.clone(), EntityCol::PrimaryVersionId)).is_not_null())
        .cond_where(seaorm_visibility_condition("entity", policy));
    if let Some(ids) = library_ids {
        credit.and_where(alias_col_eq_any(entity, EntityCol::LibraryId, ids.to_vec()));
    }
    credit.cond_where(entity_filter);
    credit
}

fn visible_people(
    library_ids: Option<&[i64]>,
    policy: VisibilityPolicy<'_>,
    entity_filter: Condition,
) -> SelectStatement {
    let credit = visible_credits(library_ids, policy, entity_filter, person_col(Col::Id));
    Query::select()
        .from_as(People, Alias::new("person"))
        .and_where(Expr::exists(credit))
        .take()
}

/// Defer `person_profiles` provider-ID aggregation until after `ORDER BY` +
/// `LIMIT`/`OFFSET` whenever `ProviderIds` are requested. Callers that omit
/// `ProviderIds` read directly from the `people` base table.
pub(super) fn project_deferred_person_page(
    mut page: SelectStatement,
    fields: Option<PersonListFields>,
    total_alias: Option<&'static str>,
) -> SelectStatement {
    if fields.is_some_and(|f| !f.provider_ids) {
        apply_person_projection(&mut page, Alias::new("person"), fields);
        if let Some(alias) = total_alias {
            page.expr_as(Expr::cust("COUNT(*) OVER ()"), alias);
        }
        return page;
    }
    page.expr_as(person_col(Col::Id), "_page_person_id");
    if let Some(alias) = total_alias {
        page.expr_as(Expr::cust("COUNT(*) OVER ()"), alias);
    }
    let paged_cte = CommonTableExpression::new()
        .table_name("paged_people")
        .query(page)
        .to_owned();
    let mut numbered = Query::select();
    numbered
        .column(("paged_people", "_page_person_id"))
        .expr_as(Expr::cust("ROW_NUMBER() OVER ()"), "_page_ord")
        .from("paged_people");
    if let Some(alias) = total_alias {
        numbered.column(("paged_people", alias));
    }
    let ordered_cte = CommonTableExpression::new()
        .table_name("ordered_people")
        .query(numbered)
        .to_owned();
    let mut select = Query::select();
    select
        .with_cte(WithClause::new().cte(paged_cte).cte(ordered_cte).to_owned())
        .from("ordered_people")
        .join_as(
            JoinType::InnerJoin,
            "person_profiles",
            Alias::new("person"),
            Expr::col((Alias::new("person"), Col::Id))
                .equals(("ordered_people", "_page_person_id")),
        );
    apply_person_projection(&mut select, Alias::new("person"), fields);
    if let Some(alias) = total_alias {
        select.column(("ordered_people", alias));
    }
    select.order_by(("ordered_people", "_page_ord"), Order::Asc);
    select
}

pub(super) fn person_search(term: &str, chinese: bool) -> Condition {
    let patterns: Vec<_> = search_patterns(term, chinese, escape_like_substring).collect();
    let indexed = can_use_cjk_search_index(&patterns);
    let mut matches = Condition::any();
    for search in patterns {
        let mut branch = Condition::all();
        if indexed {
            let candidate = if search.has_bigrams() {
                "linlang_search_bigrams(person.search_text) @> linlang_search_bigrams($1)"
            } else {
                "linlang_search_cjk_unigrams(person.search_text) && linlang_search_cjk_unigrams($1)"
            };
            branch = branch.add(Expr::cust_with_values(candidate, [search.term]));
        }
        let predicate = if search.raw {
            r"person.name ILIKE $1 ESCAPE E'\\'"
        } else {
            r"person.search_text LIKE $1 ESCAPE E'\\'"
        };
        matches = matches.add(branch.add(Expr::cust_with_values(predicate, [search.pattern])));
    }
    Condition::all()
        .add(person_col(Col::SearchText).ne(Expr::Constant("".into())))
        .add(matches)
}

fn person_favorite(user_id: Uuid) -> Expr {
    Expr::exists(
        Query::select()
            .expr(Expr::Constant(1.into()))
            .from(UserData)
            .cond_where(favorite_condition(user_id))
            .and_where(Expr::col((UserData, UserCol::PersonId)).eq(person_col(Col::Id)))
            .take(),
    )
}

fn scoped_people(
    library_ids: Option<&[i64]>,
    policy: VisibilityPolicy<'_>,
    favorite: Option<&PeopleFavoriteFilter<'_>>,
    search_term: Option<&str>,
    enable_chinese_search: bool,
) -> SelectStatement {
    let mut select = visible_people(
        library_ids,
        policy,
        favorite.map_or_else(Condition::all, entity_scope),
    );
    if let Some(fav) = favorite {
        filter_person_ids(
            &mut select,
            fav.person_ids.include.as_deref(),
            &fav.person_ids.exclude,
        );
        let exists = person_favorite(fav.user_id);
        select.and_where(if fav.is_favorite {
            exists
        } else {
            exists.not()
        });
    }
    if let Some(term) = search_term {
        select.cond_where(person_search(term, enable_chinese_search));
    }
    select
}

// SortName uses the same database collation as the catalog sort key.
// An explicit Name on the global list uses the Emby display order.
fn person_sort_name() -> Expr {
    Expr::cust("lower(btrim(person.name))")
}

pub(super) fn person_display_name() -> Expr {
    Expr::cust(
        r#"translate(btrim(person.name), 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') COLLATE "C""#,
    )
}

fn order_people(select: &mut SelectStatement, by_date: bool, descending: bool, mixed: bool) {
    let direction = if descending { Order::Desc } else { Order::Asc };
    if by_date {
        select.order_by_expr(person_col(Col::DateCreated), direction.clone());
    }
    let name = if mixed {
        person_display_name()
    } else {
        person_sort_name()
    };
    // Standard date pages always break ties by ascending name and identity.
    let tie = if by_date && !mixed {
        Order::Asc
    } else {
        direction
    };
    select
        .order_by_expr(name, tie.clone())
        .order_by_expr(person_col(Col::IdentityKey), tie);
}

// Count distinct profiles with a visible representative across the selected libraries.
fn identity_count(library_ids: &[i64]) -> SelectStatement {
    Query::select()
        .expr(Expr::col((Credits, CreditCol::PersonId)).count_distinct())
        .from(Credits)
        .inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntityCol::Id)).equals((Credits, CreditCol::EntityId)),
        )
        .and_where(col_eq_any(EntityCol::LibraryId, library_ids.to_vec()))
        .and_where(EntityCol::PrimaryVersionId.is_not_null())
        .take()
}

pub(super) async fn count_people(
    db: &DatabaseConnection,
    count: &SelectStatement,
) -> DbResult<i64> {
    fetch_optional_value(db, count)
        .await?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("missing person count".into())))
}

async fn person_rows(
    db: &DatabaseConnection,
    select: SelectStatement,
    fields: Option<PersonListFields>,
) -> DbResult<Vec<PersonRow>> {
    let query = project_deferred_person_page(select, fields, None);
    Ok(fetch_rows::<PersonQueryRow>(db, &query)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

async fn person_by(pool: &PgPool, predicate: Expr) -> DbResult<Option<PersonRow>> {
    let mut select = Query::select();
    select
        .from_as("person_profiles", "person")
        .and_where(predicate);
    apply_person_projection(&mut select, Alias::new("person"), None);
    Ok(fetch_optional_row::<PersonQueryRow>(&orm_db(pool), &select)
        .await?
        .map(Into::into))
}

#[allow(clippy::too_many_arguments)]
async fn run_people_page(
    db: &DatabaseConnection,
    library_ids: &[i64],
    scope: impl Fn() -> SelectStatement,
    use_window_count: bool,
    can_use_identity_count: bool,
    sort_by_date_created: bool,
    descending: bool,
    mixed: bool,
    start: i64,
    limit: i64,
    include_total_count: bool,
    fields: Option<PersonListFields>,
) -> DbResult<(Vec<PersonRow>, i64)> {
    let start = Ord::max(start, 0);
    let limit = Ord::max(limit, 0);
    let rows = if limit <= 0 {
        Vec::new()
    } else {
        let mut page = scope();
        order_people(&mut page, sort_by_date_created, descending, mixed);
        page.limit(limit as u64).offset(start as u64);
        // A search count would repeat both text matching and the per-person
        // visibility check. Count the same snapshot before applying pagination.
        if include_total_count && use_window_count {
            #[derive(FromQueryResult)]
            struct CountedPerson {
                #[sea_orm(nested)]
                person: PersonQueryRow,
                total: i64,
            }
            let query = if fields.is_some_and(|f| !f.provider_ids) {
                apply_person_projection(&mut page, Alias::new("person"), fields);
                page.expr_as(Expr::cust("COUNT(*) OVER ()"), "total");
                page
            } else {
                project_deferred_person_page(page, fields, Some("total"))
            };
            let rows = fetch_rows::<CountedPerson>(db, &query).await?;
            if let Some(total) = rows.first().map(|row| row.total) {
                return Ok((
                    rows.into_iter().map(|row| row.person.into()).collect(),
                    total,
                ));
            }
            // An empty offset has no window row. Reuse the same scoped count below.
            Vec::new()
        } else {
            person_rows(db, page, fields).await?
        }
    };
    let total = if !include_total_count {
        0
    } else if let Some(total) = derived_total_from_page(start, Some(limit), rows.len()) {
        total
    } else if can_use_identity_count {
        count_people(db, &identity_count(library_ids)).await?
    } else {
        let mut count = scope();
        count.expr(Expr::col(Asterisk).count());
        count_people(db, &count).await?
    };
    Ok((rows, total))
}

/// Query a page and optionally count it with the exact same scope.
#[allow(clippy::too_many_arguments)]
pub async fn people_page(
    pool: &PgPool,
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    favorite: Option<&PeopleFavoriteFilter<'_>>,
    search_term: Option<&str>,
    enable_chinese_search: bool,
    sort_by_date_created: bool,
    descending: bool,
    mixed: bool,
    start: i64,
    limit: i64,
    include_total_count: bool,
    fields: Option<PersonListFields>,
) -> DbResult<(Vec<PersonRow>, i64)> {
    if library_ids.is_empty()
        || favorite
            .and_then(|f| f.entity_ids)
            .is_some_and(<[i64]>::is_empty)
    {
        return Ok((Vec::new(), 0));
    }
    let db = orm_db(pool);
    let term = search_term.map(str::trim).filter(|term| !term.is_empty());
    let scope = || {
        scoped_people(
            Some(library_ids),
            policy,
            favorite,
            term,
            enable_chinese_search,
        )
    };
    run_people_page(
        &db,
        library_ids,
        scope,
        term.is_some(),
        favorite.is_none() && term.is_none() && !policy.is_restricted(),
        sort_by_date_created,
        descending,
        mixed,
        start,
        limit,
        include_total_count,
        fields,
    )
    .await
}

/// Count and hydrate an unrestricted person directory page sorted by `date_created`.
pub async fn list_person_page_fast_by_date(
    pool: &PgPool,
    visible_library_ids: &[i64],
    descending: bool,
    start: i64,
    limit: i64,
    fields: PersonListFields,
) -> DbResult<PagedResult<PersonRow>> {
    let (items, total_count) = people_page(
        pool,
        visible_library_ids,
        VisibilityPolicy::default(),
        None,
        None,
        false,
        true,
        descending,
        false,
        start,
        limit,
        !fields.skip_total_count,
        Some(fields),
    )
    .await?;
    Ok(PagedResult { items, total_count })
}

/// Scoped non-favorite `/Persons` query sorted by `date_created` with canonical
/// name and identity tie-breakers.
pub async fn list_person_page_scoped_by_date(
    pool: &PgPool,
    visible_library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    scope: PersonDirectoryScope<'_>,
    start: i64,
    limit: i64,
    fields: PersonListFields,
) -> DbResult<PagedResult<PersonRow>> {
    let selected_types: Vec<String> = scope
        .video_item_types
        .iter()
        .copied()
        .filter(|kind| {
            scope
                .include_item_types
                .is_none_or(|types| types.iter().any(|t| t.eq_ignore_ascii_case(kind)))
        })
        .map(str::to_ascii_lowercase)
        .collect();
    if visible_library_ids.is_empty()
        || selected_types.is_empty()
        || scope.scoped_entity_ids.is_some_and(<[i64]>::is_empty)
        || scope.person_ids.include.as_ref().is_some_and(Vec::is_empty)
        || (limit <= 0 && fields.skip_total_count)
    {
        return Ok(PagedResult {
            items: Vec::new(),
            total_count: 0,
        });
    }
    let db = orm_db(pool);
    let term = scope.search.map(str::trim).filter(|term| !term.is_empty());
    let unfiltered_types = scope.include_item_types.is_none()
        && super::taxonomy::can_use_fast_person_taxonomy(
            scope.video_item_types,
            None,
            None,
            None,
            None,
            None,
            None,
        );
    let type_filter = (!unfiltered_types).then_some(selected_types.as_slice());
    let build_scope = || {
        let entity_filter = build_entity_scope_condition(
            scope.scoped_entity_ids,
            scope.rule,
            type_filter,
            scope.parent_id,
            scope.recursive,
        );
        let mut select = visible_people(Some(visible_library_ids), policy, entity_filter);
        filter_person_ids(
            &mut select,
            scope.person_ids.include.as_deref(),
            &scope.person_ids.exclude,
        );
        if let Some(term) = term {
            select.cond_where(person_search(term, scope.enable_chinese_search));
        }
        select
    };
    let can_use_identity_count = unfiltered_types
        && scope.parent_id.is_none()
        && scope.scoped_entity_ids.is_none()
        && scope.rule.is_none()
        && scope.person_ids.include.is_none()
        && scope.person_ids.exclude.is_empty()
        && term.is_none()
        && !policy.is_restricted();
    let (items, total_count) = run_people_page(
        &db,
        visible_library_ids,
        build_scope,
        term.is_some(),
        can_use_identity_count,
        true,
        scope.descending,
        false,
        start,
        limit,
        !fields.skip_total_count,
        Some(fields),
    )
    .await?;
    Ok(PagedResult { items, total_count })
}

/// A favorite edit only needs proof of one visible credit, not the profile.
pub async fn has_visible_credit(
    pool: &PgPool,
    person_id: i64,
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<bool> {
    if library_ids.is_empty() {
        return Ok(false);
    }
    let mut credit = visible_credits(
        Some(library_ids),
        policy,
        Condition::all(),
        Expr::val(person_id),
    );
    credit.limit(1);
    Ok(orm_db(pool)
        .query_one(&credit)
        .await
        .map_err(orm_err)?
        .is_some())
}

pub async fn set_favorite(
    pool: &PgPool,
    user_id: Uuid,
    person_id: i64,
    is_favorite: bool,
) -> DbResult<bool> {
    if !is_favorite {
        let deleted = UserData::delete_many()
            .filter(favorite_condition(user_id))
            .filter(UserCol::PersonId.eq(person_id))
            .exec(&orm_db(pool))
            .await
            .map_err(orm_err)?;
        return Ok(deleted.rows_affected > 0);
    }
    let affected = UserData::insert(user_person_data::ActiveModel {
        user_id: Set(user_id),
        person_id: Set(person_id),
        is_favorite: Set(is_favorite),
    })
    .on_conflict(
        OnConflict::columns([UserCol::UserId, UserCol::PersonId])
            .update_column(UserCol::IsFavorite)
            .action_and_where(Expr::col((UserData, UserCol::IsFavorite)).ne(is_favorite))
            .to_owned(),
    )
    .exec_without_returning(&orm_db(pool))
    .await
    .map_err(orm_err)?;
    Ok(affected != 0)
}

pub async fn is_favorite(pool: &PgPool, user_id: Uuid, person_id: i64) -> DbResult<bool> {
    UserData::find()
        .filter(favorite_condition(user_id))
        .filter(UserCol::PersonId.eq(person_id))
        .exists(&orm_db(pool))
        .await
        .map_err(orm_err)
}

/// Load favourite state for a displayed page of person IDs in one indexed query.
/// The API must not issue one favourite lookup per actor card.
pub async fn favorite_ids(
    pool: &PgPool,
    user_id: Uuid,
    person_ids: &[i64],
) -> DbResult<HashSet<i64>> {
    if person_ids.is_empty() {
        return Ok(HashSet::new());
    }
    let ids = UserData::find()
        .select_only()
        .column(UserCol::PersonId)
        .filter(favorite_condition(user_id))
        .filter(col_eq_any(UserCol::PersonId, person_ids.to_vec()))
        .into_tuple::<i64>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(ids.into_iter().collect())
}

pub async fn get_by_identity(pool: &PgPool, identity_key: &str) -> DbResult<Option<PersonRow>> {
    person_by(pool, person_col(Col::IdentityKey).eq(identity_key)).await
}

async fn visible_person(
    db: &DatabaseConnection,
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    predicate: Expr,
) -> DbResult<Option<PersonRow>> {
    let mut select = scoped_people(Some(library_ids), policy, None, None, false);
    select
        .and_where(predicate)
        .order_by_expr(person_col(Col::IdentityKey), Order::Asc)
        .limit(1);
    Ok(person_rows(db, select, None).await?.pop())
}

pub async fn get_by_identity_in_libraries(
    pool: &PgPool,
    identity_key: &str,
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<Option<PersonRow>> {
    visible_person(
        &orm_db(pool),
        library_ids,
        policy,
        person_col(Col::IdentityKey).eq(identity_key),
    )
    .await
}

pub async fn get_by_name_in_libraries(
    pool: &PgPool,
    name: &str,
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<Option<PersonRow>> {
    visible_person(
        &orm_db(pool),
        library_ids,
        policy,
        Expr::cust_with_values("lower(btrim(person.name)) = lower(btrim($1))", [name]),
    )
    .await
}

/// Retrieve complete, unpaged records for callers that consume every profile.
pub async fn list_in_libraries(
    pool: &PgPool,
    library_ids: Option<&[i64]>,
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<PersonRow>> {
    let mut select = scoped_people(library_ids, policy, None, None, false);
    order_people(&mut select, false, false, false);
    person_rows(&orm_db(pool), select, None).await
}

/// Returns one client-facing page of people. Separates search vs non-search SQL
/// shapes so prepared statements always preserve GIN bigram / B-tree plans.
#[allow(clippy::too_many_arguments)]
pub async fn list_page_in_libraries(
    pool: &PgPool,
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    search_term: Option<&str>,
    enable_chinese_search: bool,
    sort_by_date_created: bool,
    descending: bool,
    start: i64,
    limit: i64,
) -> DbResult<Vec<PersonRow>> {
    let (rows, _) = people_page(
        pool,
        library_ids,
        policy,
        None,
        search_term,
        enable_chinese_search,
        sort_by_date_created,
        descending,
        false,
        start,
        limit,
        false,
        None,
    )
    .await?;
    Ok(rows)
}

/// Resolves a person only when at least one visible library contains a
/// policy-visible relational credit for it.
pub async fn get_by_id_in_libraries(
    pool: &PgPool,
    id: i64,
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<Option<PersonRow>> {
    visible_person(
        &orm_db(pool),
        library_ids,
        policy,
        person_col(Col::Id).eq(id),
    )
    .await
}

/// Resolves a set of client-facing person IDs within the caller's visible
/// libraries and visibility policy. This is the batched counterpart of
/// [`get_by_id_in_libraries`] for `/Items?Ids=` virtual-person entries.
pub async fn get_by_ids_in_libraries(
    pool: &PgPool,
    ids: &[i64],
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<PersonRow>> {
    if ids.is_empty() || library_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut select = scoped_people(Some(library_ids), policy, None, None, false);
    select
        .and_where(alias_col_eq_any(
            Alias::new("person"),
            Col::Id,
            ids.to_vec(),
        ))
        .order_by_expr(person_col(Col::Id), Order::Asc);
    person_rows(&orm_db(pool), select, None).await
}

/// Resolve the public IDs in an administrator's item edit in one round trip.
pub async fn identity_keys_by_ids(pool: &PgPool, ids: &[i64]) -> DbResult<HashMap<i64, String>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = People::find()
        .select_only()
        .columns([Col::Id, Col::IdentityKey])
        .filter(col_eq_any(Col::Id, ids.to_vec()))
        .into_tuple::<(i64, String)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().collect())
}

query_result! {
    #[derive(Debug, Clone, Default, PartialEq, Eq)]
    pub struct PortraitSnapshot {
        pub identity_key: String,
        person_id: Option<i64>,
        metadata_refresh_attempted_at: Option<DateTime<Utc>>,
        metadata_refreshed_at: Option<DateTime<Utc>>,
        image_path: Option<String>,
        image_url: Option<String>,
        primary_image_tag: Option<String>,
    }
    #[derive(FromQueryResult)]
    struct PortraitSnapshotQueryRow;
}

impl PortraitSnapshot {
    /// Local ownership lasts until an explicit removal or a confirmed missing
    /// file clears the path. A remote URL alone is still eligible for download.
    pub fn has_local_portrait(&self) -> bool {
        self.image_path
            .as_deref()
            .is_some_and(|path| !path.trim().is_empty())
    }
}

/// Atomically reserve missing or stale remote lookups in one batch. Concurrent
/// title scrapes see no row returned and reuse the metadata written by the
/// winner. Failed lookups are retried after one hour; complete profiles refresh
/// after thirty days without re-scraping every repeated cast credit.
pub async fn claim_metadata_refreshes(
    pool: &PgPool,
    identity_keys: &[String],
) -> DbResult<Vec<PortraitSnapshot>> {
    if identity_keys.is_empty() {
        return Ok(Vec::new());
    }
    // arch-guard: allow-raw-sql(PG19 FOR UPDATE SKIP LOCKED batch claim with atomic snapshot RETURNING)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH eligible AS (
               SELECT id FROM people
               WHERE identity_key = ANY($1)
                 AND (metadata_refreshed_at IS NULL
                      OR metadata_refreshed_at < NOW() - INTERVAL '30 days')
                 AND (metadata_refresh_attempted_at IS NULL
                      OR metadata_refresh_attempted_at < NOW() - INTERVAL '1 hour')
               ORDER BY identity_key
               FOR UPDATE SKIP LOCKED
           )
           UPDATE people AS person
           SET metadata_refresh_attempted_at = NOW()
           FROM eligible
           WHERE person.id = eligible.id
           RETURNING person.identity_key, person.id AS person_id,
                     person.metadata_refresh_attempted_at, person.metadata_refreshed_at,
                     person.image_path,
                     person.image_url, person.primary_image_tag"#,
        [identity_keys.to_vec().into()],
    );
    let rows = fetch_all::<PortraitSnapshotQueryRow>(&orm_db(pool), stmt).await?;
    Ok(rows.into_iter().map(Into::into).collect())
}

/// Conditionally relinquish an unstarted or shutdown-cancelled refresh claim
/// without touching rows already refreshed or claimed by a newer attempt.
pub async fn release_claimed_metadata_refresh(
    pool: &PgPool,
    observed: &PortraitSnapshot,
) -> DbResult<bool> {
    let (Some(person_id), Some(attempted_at)) =
        (observed.person_id, observed.metadata_refresh_attempted_at)
    else {
        return Ok(false);
    };
    let mut filter = Condition::all()
        .add(Col::Id.eq(person_id))
        .add(Col::IdentityKey.eq(&observed.identity_key))
        .add(Col::MetadataRefreshAttemptedAt.eq(attempted_at));
    filter = match observed.metadata_refreshed_at {
        Some(previous) => filter.add(Col::MetadataRefreshedAt.eq(previous)),
        None => filter.add(Col::MetadataRefreshedAt.is_null()),
    };
    let updated = People::update_many()
        .filter(filter)
        .col_expr(
            Col::MetadataRefreshAttemptedAt,
            Expr::val(Option::<DateTime<Utc>>::None),
        )
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?
        .rows_affected;
    Ok(updated == 1)
}

/// Imports without a prior refresh claim can fill an empty portrait only.
#[allow(clippy::too_many_arguments)]
pub async fn complete_metadata_refresh(
    pool: &PgPool,
    identity_key: &str,
    name: &str,
    overview: Option<&str>,
    provider_ids: &Value,
    external_urls: &Value,
    premiere_date: Option<DateTime<Utc>>,
    production_locations: &Value,
    image_url: Option<&str>,
    image_path: Option<&str>,
    primary_image_tag: Option<&str>,
) -> DbResult<()> {
    let empty = PortraitSnapshot {
        identity_key: identity_key.to_owned(),
        ..Default::default()
    };
    let refresh = PersonMetadataRefresh {
        name,
        overview,
        provider_ids,
        external_urls,
        premiere_date,
        production_locations,
        image_url,
        image_path,
        primary_image_tag,
    };
    complete_claimed_metadata_refresh(pool, &empty, refresh).await
}

pub struct PersonMetadataRefresh<'a> {
    pub name: &'a str,
    pub overview: Option<&'a str>,
    pub provider_ids: &'a Value,
    pub external_urls: &'a Value,
    pub premiere_date: Option<DateTime<Utc>>,
    pub production_locations: &'a Value,
    pub image_url: Option<&'a str>,
    pub image_path: Option<&'a str>,
    pub primary_image_tag: Option<&'a str>,
}

/// PostgreSQL rechecks the portrait against the latest row when an upload
/// races the update. Keep profile edits independent of the portrait snapshot.
pub async fn complete_claimed_metadata_refresh(
    pool: &PgPool,
    observed: &PortraitSnapshot,
    refresh: PersonMetadataRefresh<'_>,
) -> DbResult<()> {
    complete_claimed_metadata_refresh_with_primary(pool, observed, refresh, None).await
}

/// Same as [`complete_claimed_metadata_refresh`], additionally enforcing that
/// `primary_lookup` (when supplied or inferred from `observed.identity_key`) is
/// not owned by another person before writing biography/portrait edits, and
/// acquiring identity advisory locks strictly BEFORE mutating `people`.
pub async fn complete_claimed_metadata_refresh_with_primary(
    pool: &PgPool,
    observed: &PortraitSnapshot,
    refresh: PersonMetadataRefresh<'_>,
    primary_lookup: Option<(&str, &str)>,
) -> DbResult<()> {
    complete_profile(pool, observed, refresh, primary_lookup, None).await
}

/// An import has no refresh claim but must still address the observed person.
pub async fn import_profile(
    pool: &PgPool,
    person: &PersonRow,
    refresh: PersonMetadataRefresh<'_>,
) -> DbResult<()> {
    let observed = PortraitSnapshot {
        identity_key: person.identity_key.clone(),
        ..Default::default()
    };
    complete_profile(pool, &observed, refresh, None, Some(person.id)).await
}

async fn complete_profile(
    pool: &PgPool,
    observed: &PortraitSnapshot,
    refresh: PersonMetadataRefresh<'_>,
    primary_lookup: Option<(&str, &str)>,
    import_id: Option<i64>,
) -> DbResult<()> {
    let providers = credits::provider_ids(refresh.provider_ids)?;
    let effective_primary = primary_lookup
        .and_then(|(provider, external_id)| credits::normalize_provider_pair(provider, external_id))
        .or_else(|| credits::inferred_primary_lookup(&observed.identity_key, &providers));
    let trimmed_name = refresh.name.trim();
    let mut target = Condition::all().add(Col::IdentityKey.eq(&observed.identity_key));
    if let Some(id) = import_id {
        target = target.add(Col::Id.eq(id));
    }
    if let Some(id) = observed.person_id {
        // A retry must be at least an hour newer than the last attempt. A
        // completed import or refresh also supersedes the outstanding lookup.
        target = target
            .add(Col::Id.eq(id))
            .add(Col::MetadataRefreshAttemptedAt.eq(observed.metadata_refresh_attempted_at))
            .add(match observed.metadata_refreshed_at {
                Some(previous) => Col::MetadataRefreshedAt.eq(previous),
                None => Col::MetadataRefreshedAt.is_null(),
            });
    }
    let mut update = People::update_many()
        .filter(target)
        .col_expr(Col::Name, Expr::val(trimmed_name))
        .col_expr(Col::SearchText, Expr::val(person_search_text(trimmed_name)))
        .col_expr(Col::Overview, Expr::val(refresh.overview))
        .col_expr(Col::ExternalUrls, Expr::val(refresh.external_urls.clone()))
        .col_expr(Col::MetadataRefreshedAt, Expr::current_timestamp())
        .col_expr(Col::DateModified, Expr::cust(super::NEXT_MODIFIED));
    if let Some(date) = refresh.premiere_date {
        update = update.col_expr(Col::PremiereDate, Expr::val(date));
    }
    if refresh
        .production_locations
        .as_array()
        .is_some_and(|locations| !locations.is_empty())
    {
        update = update.col_expr(
            Col::ProductionLocations,
            Expr::val(refresh.production_locations.clone()),
        );
    }
    let unchanged = Expr::cust_with_values(
        "(image_path, image_url, primary_image_tag) IS NOT DISTINCT FROM ($1::text, $2::text, $3::text)",
        [
            observed.image_path.as_deref(),
            observed.image_url.as_deref(),
            observed.primary_image_tag.as_deref(),
        ],
    );
    for (column, value) in [
        (Col::ImageUrl, refresh.image_url),
        (Col::ImagePath, refresh.image_path),
        (Col::PrimaryImageTag, refresh.primary_image_tag),
    ] {
        if !observed.has_local_portrait()
            && let Some(value) = value
        {
            update = update.col_expr(
                column,
                Expr::case(unchanged.clone(), Expr::val(value))
                    .finally(Expr::col(column))
                    .into(),
            );
        }
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    // Acquire identity advisory locks in deterministic sorted order strictly
    // BEFORE mutating `people`, matching `credits::resolve_stubs` so concurrent
    // cast writes and person refreshes cannot AB-BA deadlock.
    credits::lock_person_identities(
        &tx,
        &observed.identity_key,
        &providers,
        effective_primary.as_ref(),
    )
    .await?;
    if let Some(primary) = effective_primary.as_ref()
        && !credits::primary_identity_available(
            &tx,
            &observed.identity_key,
            observed.person_id.or(import_id),
            primary,
        )
        .await?
    {
        tx.rollback().await.map_err(orm_err)?;
        return Err(DbError::Conflict(format!(
            "Primary person identity {}:{} belongs to a different person",
            primary.0, primary.1
        )));
    }
    if update.exec(&tx).await.map_err(orm_err)?.rows_affected > 0 {
        credits::add_provider_ids_checked(
            &tx,
            &observed.identity_key,
            &providers,
            effective_primary.as_ref(),
        )
        .await?;
    } else if import_id.is_some() {
        return Err(DbError::Conflict("Imported person changed".into()));
    }
    tx.commit().await.map_err(orm_err)
}

/// A re-upload can restore exactly the same path and tag. Only clear the
/// reference from the snapshot whose file the reader actually checked.
pub async fn clear_missing_local_image(
    pool: &PgPool,
    identity_key: &str,
    missing_path: &str,
    observed_modified: DateTime<Utc>,
) -> DbResult<bool> {
    clear_observed_image(pool, identity_key, None, missing_path, observed_modified).await
}

pub async fn clear_missing_import_image(
    pool: &PgPool,
    person: &PersonRow,
    path: &str,
) -> DbResult<bool> {
    clear_observed_image(
        pool,
        &person.identity_key,
        Some(person.id),
        path,
        person.date_modified,
    )
    .await
}

async fn clear_observed_image(
    pool: &PgPool,
    identity_key: &str,
    id: Option<i64>,
    missing_path: &str,
    observed_modified: DateTime<Utc>,
) -> DbResult<bool> {
    let result = People::update_many()
        .filter(Col::IdentityKey.eq(identity_key))
        .filter(Condition::all().add_option(id.map(|id| Col::Id.eq(id))))
        .filter(Col::ImagePath.eq(missing_path))
        .filter(Col::DateModified.eq(observed_modified))
        .col_expr(Col::ImagePath, Expr::val(None::<String>))
        .col_expr(Col::PrimaryImageTag, Expr::val(None::<String>))
        .col_expr(Col::DateModified, Expr::cust(super::NEXT_MODIFIED))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected == 1)
}

pub async fn get_by_id(pool: &PgPool, id: i64) -> DbResult<Option<PersonRow>> {
    person_by(pool, person_col(Col::Id).eq(id)).await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConditionalLocalImageUpdate {
    Updated(Option<String>),
    Stale,
}

/// Publish a downloaded image only while the source and portrait still match
/// the snapshot taken before the download.
pub async fn set_local_image_if_unchanged(
    pool: &PgPool,
    identity_key: &str,
    expected_image_path: Option<&str>,
    expected_image_url: Option<&str>,
    expected_primary_image_tag: Option<&str>,
    image_path: &str,
    primary_image_tag: &str,
) -> DbResult<ConditionalLocalImageUpdate> {
    let filter = portrait_filter(
        identity_key,
        expected_image_path,
        expected_image_url,
        expected_primary_image_tag,
    );
    update_local_image(&orm_db(pool), filter, Some((image_path, primary_image_tag))).await
}

fn portrait_filter(
    identity_key: &str,
    expected_image_path: Option<&str>,
    expected_image_url: Option<&str>,
    expected_primary_image_tag: Option<&str>,
) -> Condition {
    let mut filter = Condition::all().add(Col::IdentityKey.eq(identity_key));
    for (column, expected) in [
        (Col::ImagePath, expected_image_path),
        (Col::ImageUrl, expected_image_url),
        (Col::PrimaryImageTag, expected_primary_image_tag),
    ] {
        filter = filter.add(match expected {
            Some(value) => column.eq(value),
            None => column.is_null(),
        });
    }
    filter
}

pub async fn import_portrait(
    pool: &PgPool,
    person: &PersonRow,
    path: &str,
    tag: &str,
) -> DbResult<PersonRow> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let filter = portrait_filter(
        &person.identity_key,
        person.image_path.as_deref(),
        person.image_url.as_deref(),
        person.primary_image_tag.as_deref(),
    )
    .add(Col::Id.eq(person.id));
    // A stale portrait returns the winning local values, never the candidate.
    update_local_image(&tx, filter, Some((path, tag))).await?;
    let mut select = Query::select();
    select
        .from_as("person_profiles", "person")
        .and_where(person_col(Col::Id).eq(person.id))
        .and_where(person_col(Col::IdentityKey).eq(&person.identity_key));
    apply_person_projection(&mut select, Alias::new("person"), None);
    let row = fetch_optional_row::<PersonQueryRow>(&tx, &select)
        .await?
        .ok_or_else(|| DbError::Conflict("Imported person changed".into()))?;
    tx.commit().await.map_err(orm_err)?;
    Ok(row.into())
}

// PostgreSQL 19 exposes the old row in RETURNING. The UPDATE rechecks the
// snapshot predicate after waiting for any concurrent portrait writer.
async fn update_local_image(
    db: &impl ConnectionTrait,
    filter: Condition,
    image: Option<(&str, &str)>,
) -> DbResult<ConditionalLocalImageUpdate> {
    let mut update = Query::update();
    update
        .table(People)
        .value(Col::ImagePath, image.map(|(path, _)| path))
        .value(Col::PrimaryImageTag, image.map(|(_, tag)| tag))
        .value(Col::DateModified, Expr::cust(super::NEXT_MODIFIED))
        .cond_where(filter)
        .returning_col((Alias::new("old"), Col::ImagePath));
    if image.is_none() {
        update.value(Col::ImageUrl, None::<String>);
    }
    match db.query_one(&update).await.map_err(orm_err)? {
        Some(row) => Ok(ConditionalLocalImageUpdate::Updated(
            row.try_get_by_index(0).map_err(orm_err)?,
        )),
        None => Ok(ConditionalLocalImageUpdate::Stale),
    }
}

async fn set_local_image_by_column(
    db: &DatabaseConnection,
    key: Expr,
    image: Option<(&str, &str)>,
) -> DbResult<Option<String>> {
    match update_local_image(db, Condition::all().add(key), image).await? {
        ConditionalLocalImageUpdate::Updated(previous) => Ok(previous),
        ConditionalLocalImageUpdate::Stale => Ok(None),
    }
}

/// Persist a locally cached or uploaded primary portrait for a canonical person
/// identified by `identity_key`, returning any previously stored path so callers
/// can clean up unreferenced blobs.
pub async fn set_local_image(
    pool: &PgPool,
    identity_key: &str,
    image_path: &str,
    primary_image_tag: &str,
) -> DbResult<Option<String>> {
    set_local_image_by_column(
        &orm_db(pool),
        Col::IdentityKey.eq(identity_key),
        Some((image_path, primary_image_tag)),
    )
    .await
}

/// Persist a locally cached or uploaded primary portrait for a canonical person
/// by primary ID, returning any previously stored path.
pub async fn set_local_image_by_id(
    pool: &PgPool,
    person_id: i64,
    image_path: &str,
    primary_image_tag: &str,
) -> DbResult<Option<String>> {
    set_local_image_by_column(
        &orm_db(pool),
        Col::Id.eq(person_id),
        Some((image_path, primary_image_tag)),
    )
    .await
}

/// Clear a canonical person's local and remote primary image by primary ID,
/// returning any previously stored local file path for post-commit cleanup.
pub async fn clear_local_image_by_id(pool: &PgPool, person_id: i64) -> DbResult<Option<String>> {
    set_local_image_by_column(&orm_db(pool), Col::Id.eq(person_id), None).await
}

#[cfg(test)]
mod scope_tests {
    use sea_orm::{DbBackend, sea_query::Expr};

    #[test]
    fn routine_refresh_only_fills_missing_portraits() {
        let mut snapshot = super::PortraitSnapshot {
            image_url: Some("remote".into()),
            ..Default::default()
        };
        assert!(!snapshot.has_local_portrait());
        snapshot.image_path = Some("/cache/upload.png".into());
        assert!(snapshot.has_local_portrait());
        snapshot.primary_image_tag = Some("upload".into());
        assert!(snapshot.has_local_portrait());
        snapshot.image_path = None;
        assert!(!snapshot.has_local_portrait());
    }

    #[test]
    fn person_facet_filter_embeds_scoped_entity_ids_when_present() {
        let filter = super::PeopleFavoriteFilter {
            person_ids: Default::default(),
            user_id: uuid::Uuid::nil(),
            is_favorite: true,
            include_item_types: None,
            parent_id: None,
            recursive: true,
            entity_ids: Some(&[101, 202]),
            rule: None,
        };
        let mut select = super::scoped_people(
            Some(&[10, 20]),
            Default::default(),
            Some(&filter),
            None,
            false,
        );
        select.expr(Expr::Constant(1.into()));
        let sql = DbBackend::Postgres.build(&select).sql;
        assert!(sql.contains(r#""entity"."id" = ANY("#), "{sql}");
        assert!(sql.contains(r#""is_favorite" = TRUE"#), "{sql}");
    }

    #[test]
    fn unfiltered_people_use_indexed_credit_probes_and_literal_sort_expression() {
        let mut select = super::scoped_people(Some(&[1]), Default::default(), None, None, false);
        select.expr(Expr::Constant(1.into()));
        super::order_people(&mut select, false, true, true);
        let sql = DbBackend::Postgres.build(&select).sql;
        assert!(
            sql.contains("primary_version_id") && sql.contains("person_id"),
            "{sql}"
        );
        assert!(
            sql.contains(r#"COLLATE "C" DESC, "person"."identity_key" DESC"#),
            "{sql}"
        );
        let count = DbBackend::Postgres.build(&super::identity_count(&[1])).sql;
        assert!(
            count.contains("COUNT(DISTINCT") && count.contains("primary_version_id"),
            "{count}"
        );
    }

    #[test]
    fn bigram_search_keeps_partial_index_predicate_literal() {
        let mut select =
            super::scoped_people(Some(&[1]), Default::default(), None, Some("小明"), true);
        select.expr(Expr::Constant(1.into()));
        let sql = DbBackend::Postgres.build(&select).sql;
        assert!(sql.contains(r#""person"."search_text" <> ''"#), "{sql}");
        assert!(
            sql.contains("linlang_search_bigrams(person.search_text) @>"),
            "{sql}"
        );
    }
}
