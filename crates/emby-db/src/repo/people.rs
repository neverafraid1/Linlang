//! Canonical person metadata shared by cast credits in all libraries.

use std::collections::{BTreeMap, HashMap, HashSet};

use chrono::{DateTime, Utc};
use emby_core::error::AppResult;
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, Condition, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend,
    DbErr, EntityTrait, ExprTrait, FromQueryResult, JoinType, Order, QueryFilter, QuerySelect,
    SelectExt, Statement, TransactionTrait,
    sea_query::{
        Alias, Asterisk, Expr, Func, OnConflict, Query, SelectStatement,
        extension::postgres::{PgBinOper, PgExpr, PgFunc},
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
        person_library_credits::{Column as LibraryCreditCol, Entity as LibraryCredits},
        user_person_data::{self, Column as UserCol, Entity as UserData},
    },
    entities_ext::{PersonCountDirtyIden as Dirty, PersonLibrarySetCountsIden as Counts},
    orm::{
        alias_col_eq_any, col_eq_any, fetch_all, fetch_optional_row, fetch_optional_value,
        fetch_rows, orm_db, orm_err,
    },
    projections::person::{apply_person_projection, person_select_list_sql},
    repo::{
        PagedResult, SortKey, SortSpec, VisibilityPolicy, can_use_bigram_index,
        escape_like_substring, items::ItemQuery, libraries::MetadataTargets, normalize_policy_tags,
        pagination::derived_total_from_page, positional_policy_filter, seaorm_visibility_condition,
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

#[derive(Debug, Clone)]
pub struct PersonStub {
    pub identity_key: String,
    pub name: String,
    pub provider_ids: Value,
    pub image_url: Option<String>,
}

pub struct PeopleFavoriteFilter<'a> {
    pub entity_ids: Option<&'a [i64]>,
    pub user_id: Uuid,
    pub is_favorite: bool,
    pub include_item_types: Option<&'a [String]>,
    pub parent_id: Option<i64>,
    pub recursive: bool,
}

fn person_col(col: Col) -> Expr {
    Expr::col((Alias::new("person"), col))
}

fn has_entity_policy(policy: VisibilityPolicy<'_>) -> bool {
    policy.parental_rating_limit.is_some() || normalize_policy_tags(policy.blocked_tags).is_some()
}

fn favorite_condition(user_id: Uuid) -> Condition {
    Condition::all()
        .add(UserCol::UserId.eq(user_id))
        .add(Expr::col((UserData, UserCol::IsFavorite)).eq(Expr::Constant(true.into())))
}

fn entity_scope(filter: &PeopleFavoriteFilter<'_>) -> Condition {
    let entity = Alias::new("entity");
    let col = |column| Expr::col((entity.clone(), column));
    let mut scope = Condition::all();
    if let Some(ids) = filter.entity_ids {
        scope = scope.add(alias_col_eq_any(
            entity.clone(),
            EntityCol::Id,
            ids.to_vec(),
        ));
    }
    if let Some(types) = filter.include_item_types.filter(|types| !types.is_empty()) {
        let lowered = types
            .iter()
            .map(|t| t.to_ascii_lowercase())
            .collect::<Vec<_>>();
        scope = scope.add(Func::lower(col(EntityCol::Type)).eq(PgFunc::any(lowered)));
    }
    if let Some(id) = filter.parent_id {
        let mut parent = Condition::any().add(col(EntityCol::ParentId).eq(id));
        if filter.recursive {
            parent = parent
                .add(col(EntityCol::LibraryId).eq(id))
                .add(col(EntityCol::SeriesId).eq(id))
                .add(col(EntityCol::SeasonId).eq(id));
        } else {
            parent = parent.add(
                col(EntityCol::ParentId)
                    .is_null()
                    .and(col(EntityCol::LibraryId).eq(id)),
            );
        }
        scope = scope.add(parent);
    }
    scope
}

fn visible_credit(
    library_ids: Option<&[i64]>,
    policy: VisibilityPolicy<'_>,
    favorite: Option<&PeopleFavoriteFilter<'_>>,
) -> Expr {
    let mut credit = Query::select();
    credit
        .expr(Expr::Constant(1.into()))
        .from(Credits)
        .and_where(Expr::col((Credits, CreditCol::IdentityKey)).eq(person_col(Col::IdentityKey)));
    if let Some(ids) = library_ids {
        credit.and_where(col_eq_any(CreditCol::LibraryId, ids.to_vec()));
    }

    // The credit foreign key guarantees existence. Only join the entity if
    // we have predicates on it, keeping unrestricted probes index-only.
    let visibility = seaorm_visibility_condition("entity", policy);
    let scope = favorite.map(entity_scope).unwrap_or_else(Condition::all);
    if !visibility.is_empty() || !scope.is_empty() {
        let entity = Alias::new("entity");
        credit
            .join_as(
                JoinType::InnerJoin,
                MediaEntities,
                entity.clone(),
                Expr::col((entity, EntityCol::Id)).equals((Credits, CreditCol::EntityId)),
            )
            .cond_where(visibility)
            .cond_where(scope);
    }
    Expr::exists(credit)
}

fn person_search(term: &str, chinese: bool) -> Condition {
    let patterns: Vec<_> = search_patterns(term, chinese, escape_like_substring).collect();
    let use_bigrams = can_use_bigram_index(&patterns);
    let mut matches = Condition::any();
    for search in patterns {
        let mut branch = Condition::all();
        if use_bigrams {
            branch = branch.add(Expr::cust_with_values(
                "linlang_search_bigrams(person.search_text) @> linlang_search_bigrams($1)",
                [search.term],
            ));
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
    let mut select = Query::select();
    select
        .from_as(People, Alias::new("person"))
        .and_where(visible_credit(library_ids, policy, favorite));
    if let Some(fav) = favorite {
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

fn order_people(select: &mut SelectStatement, by_date: bool, descending: bool, mixed: bool) {
    let direction = if descending { Order::Desc } else { Order::Asc };
    if by_date {
        select.order_by_expr(person_col(Col::DateCreated), direction.clone());
    }
    let name = if mixed {
        Expr::cust(
            r#"translate(person.name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') COLLATE "C""#,
        )
    } else {
        Func::lower(person_col(Col::Name)).into()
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

// Keep the dirty check and both counts in one MVCC snapshot. PostgreSQL
// executes only the selected CASE branch, including under a generic plan.
fn identity_count(library_ids: &[i64]) -> SelectStatement {
    let dirty = Query::select()
        .expr(Expr::Constant(1.into()))
        .from(Dirty::Table)
        .take();
    let rollup = Query::select()
        .expr(
            Func::coalesce([
                Expr::col(Counts::IdentityCount).sum(),
                Expr::Constant(0.into()),
            ])
            .cast_as("bigint"),
        )
        .from(Counts::Table)
        .and_where(Expr::col(Counts::LibraryIds).binary(PgBinOper::Overlap, library_ids.to_vec()))
        .take();
    let identities = Query::select()
        .distinct()
        .column(LibraryCreditCol::IdentityKey)
        .from(LibraryCredits)
        .and_where(col_eq_any(
            LibraryCreditCol::LibraryId,
            library_ids.to_vec(),
        ))
        .take();
    let plc = Alias::new("plc");
    let identity = (plc.clone(), LibraryCreditCol::IdentityKey);
    // The covering index omits blank names, but identity_count includes
    // them. Probe the unique key only on a miss to distinguish a blank
    // canonical row from a credit awaiting materialization.
    let canonical = Query::select()
        .expr(Expr::Constant(1.into()))
        .from(People)
        .and_where(Expr::col((People, Col::IdentityKey)).equals(identity.clone()))
        .take();
    let live = Query::select()
        .expr(Expr::col(Asterisk).count())
        .from_subquery(identities, plc)
        .join_as(
            JoinType::LeftJoin,
            People,
            Alias::new("person"),
            person_col(Col::IdentityKey)
                .equals(identity)
                .and(Expr::cust("BTRIM(person.name) <> ''")),
        )
        .and_where(
            person_col(Col::IdentityKey)
                .is_not_null()
                .or(Expr::exists(canonical)),
        )
        .take();
    Query::select()
        .expr(Expr::case(Expr::exists(dirty).not(), rollup).finally(live))
        .take()
}

async fn count_people(db: &DatabaseConnection, count: &SelectStatement) -> AppResult<i64> {
    fetch_optional_value(db, count)
        .await?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("missing person count".into())))
}

async fn person_rows(
    db: &DatabaseConnection,
    mut select: SelectStatement,
) -> AppResult<Vec<PersonRow>> {
    apply_person_projection(&mut select, Alias::new("person"));
    Ok(fetch_rows::<PersonQueryRow>(db, &select)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

pub(super) async fn fetch_person_rows_from_statement(
    db: &DatabaseConnection,
    stmt: Statement,
) -> AppResult<Vec<PersonRow>> {
    Ok(fetch_all::<PersonQueryRow>(db, stmt)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

async fn person_by(pool: &PgPool, predicate: Expr) -> AppResult<Option<PersonRow>> {
    let mut select = Query::select();
    select.from_as(People, "person").and_where(predicate);
    apply_person_projection(&mut select, Alias::new("person"));
    Ok(fetch_optional_row::<PersonQueryRow>(&orm_db(pool), &select)
        .await?
        .map(Into::into))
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
) -> AppResult<(Vec<PersonRow>, i64)> {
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
    let start = Ord::max(start, 0);
    let limit = Ord::max(limit, 0);
    let rows = if limit <= 0 {
        Vec::new()
    } else {
        let mut page = scope();
        order_people(
            &mut page,
            sort_by_date_created,
            descending,
            mixed && favorite.is_none(),
        );
        page.limit(limit as u64).offset(start as u64);
        person_rows(&db, page).await?
    };
    let total = if !include_total_count {
        0
    } else if let Some(total) = derived_total_from_page(start, Some(limit), rows.len()) {
        total
    } else if favorite.is_none() && term.is_none() && !has_entity_policy(policy) {
        count_people(&db, &identity_count(library_ids)).await?
    } else {
        let mut count = scope();
        count.expr(Expr::col(Asterisk).count());
        count_people(&db, &count).await?
    };
    Ok((rows, total))
}

pub async fn set_favorite(
    pool: &PgPool,
    user_id: Uuid,
    person_id: i64,
    is_favorite: bool,
) -> AppResult<()> {
    UserData::insert(user_person_data::ActiveModel {
        user_id: Set(user_id),
        person_id: Set(person_id),
        is_favorite: Set(is_favorite),
    })
    .on_conflict(
        OnConflict::columns([UserCol::UserId, UserCol::PersonId])
            .update_column(UserCol::IsFavorite)
            .to_owned(),
    )
    .exec_with_returning(&orm_db(pool))
    .await
    .map_err(orm_err)?;
    Ok(())
}

pub async fn is_favorite(pool: &PgPool, user_id: Uuid, person_id: i64) -> AppResult<bool> {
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
) -> AppResult<HashSet<i64>> {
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

/// Upsert credit stubs and load the canonical profiles for import callers.
pub async fn upsert_stubs(pool: &PgPool, stubs: &[PersonStub]) -> AppResult<Vec<PersonRow>> {
    let keys = upsert_person_stubs_keys(pool, stubs).await?;
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let mut select = Query::select();
    select.from_as(People, "person").and_where(alias_col_eq_any(
        Alias::new("person"),
        Col::IdentityKey,
        keys,
    ));
    person_rows(&orm_db(pool), select).await
}

/// Return the deduplicated keys after all batches succeed. A no-op conflict
/// also confirms the key exists, even though RETURNING would omit that row.
/// Sorting keeps concurrent scrapes in the same lock order and prevents a
/// batch from updating a duplicate key twice (SQLSTATE 21000).
pub async fn upsert_person_stubs_keys(
    pool: &PgPool,
    stubs: &[PersonStub],
) -> AppResult<Vec<String>> {
    if stubs.is_empty() {
        return Ok(Vec::new());
    }

    let mut deduped = BTreeMap::<&str, PersonStub>::new();
    for stub in stubs {
        deduped
            .entry(stub.identity_key.as_str())
            .and_modify(|existing| {
                if existing.name.trim().is_empty() && !stub.name.trim().is_empty() {
                    existing.name = stub.name.clone();
                }
                if existing.image_url.is_none() && stub.image_url.is_some() {
                    existing.image_url = stub.image_url.clone();
                }
                if let Some(incoming_obj) = stub.provider_ids.as_object() {
                    if !existing.provider_ids.is_object() {
                        existing.provider_ids = Value::Object(serde_json::Map::new());
                    }
                    if let Some(existing_obj) = existing.provider_ids.as_object_mut() {
                        for (k, v) in incoming_obj {
                            existing_obj.insert(k.clone(), v.clone());
                        }
                    }
                }
            })
            .or_insert_with(|| stub.clone());
    }
    let ordered: Vec<PersonStub> = deduped.into_values().collect();

    let db = orm_db(pool);
    for chunk in ordered.chunks(1_000) {
        // One JSONB value per stub preserves nullable URLs, including the
        // distinction between an absent URL and an empty string.
        let rows = chunk
            .iter()
            .map(|stub| {
                let name = stub.name.trim();
                serde_json::json!({
                    "identity_key": stub.identity_key,
                    "name": name,
                    "provider_ids": stub.provider_ids,
                    "image_url": stub.image_url,
                    "search_text": person_search_text(name),
                })
            })
            .collect::<Vec<_>>();
        // arch-guard: allow-raw-sql(PG18 ordered UNNEST batch with conditional JSONB conflict merge)
        let stmt = Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"INSERT INTO people (identity_key, name, provider_ids, image_url, search_text)
               SELECT stub->>'identity_key', stub->>'name', stub->'provider_ids',
                      stub->>'image_url', stub->>'search_text'
                 FROM UNNEST($1::jsonb[]) WITH ORDINALITY AS batch(stub, ord)
                ORDER BY ord
                ON CONFLICT (identity_key) DO UPDATE SET
                    name = CASE
                        WHEN BTRIM(people.name) = '' THEN EXCLUDED.name
                        ELSE people.name
                    END,
                    search_text = CASE
                        WHEN BTRIM(people.name) = '' OR people.search_text = '' THEN EXCLUDED.search_text
                        ELSE people.search_text
                    END,
                    provider_ids = people.provider_ids || EXCLUDED.provider_ids,
                    image_url = COALESCE(people.image_url, EXCLUDED.image_url),
                    date_modified = NOW()
                WHERE (BTRIM(people.name) = '' AND BTRIM(EXCLUDED.name) <> '')
                   OR people.search_text = ''
                   OR people.provider_ids IS DISTINCT FROM people.provider_ids || EXCLUDED.provider_ids
                   OR (people.image_url IS NULL AND EXCLUDED.image_url IS NOT NULL)"#,
            [rows.into()],
        );
        db.execute_raw(stmt).await.map_err(orm_err)?;
    }

    Ok(ordered.into_iter().map(|stub| stub.identity_key).collect())
}

pub async fn get_by_identity(pool: &PgPool, identity_key: &str) -> AppResult<Option<PersonRow>> {
    person_by(pool, person_col(Col::IdentityKey).eq(identity_key)).await
}

async fn visible_person(
    db: &DatabaseConnection,
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    predicate: Expr,
) -> AppResult<Option<PersonRow>> {
    let mut select = scoped_people(Some(library_ids), policy, None, None, false);
    select
        .and_where(predicate)
        .order_by_expr(person_col(Col::IdentityKey), Order::Asc)
        .limit(1);
    Ok(person_rows(db, select).await?.pop())
}

pub async fn get_by_identity_in_libraries(
    pool: &PgPool,
    identity_key: &str,
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> AppResult<Option<PersonRow>> {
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
) -> AppResult<Option<PersonRow>> {
    visible_person(
        &orm_db(pool),
        library_ids,
        policy,
        Func::lower(person_col(Col::Name)).eq(Func::lower(Expr::val(name))),
    )
    .await
}

fn dedup_lower_person_names(names: &[String]) -> Vec<String> {
    let mut seen = HashSet::with_capacity(names.len());
    let mut lower_names = Vec::with_capacity(names.len());
    for name in names {
        let lowered = name.to_lowercase();
        if !lowered.is_empty() && seen.insert(lowered.clone()) {
            lower_names.push(lowered);
        }
    }
    lower_names
}

/// Fetch one visible stored person for each requested display name. The
/// identity-key tie break matches [`get_by_name_in_libraries`] while driving
/// `people_name_ci_idx` + `person_credits_identity_library_idx` via
/// `UNNEST` + `CROSS JOIN LATERAL` so PostgreSQL 18 probes one B-tree entry per
/// name instead of overestimating `LOWER(name) = ANY($1)` into a parallel full
/// scan of `person_credits` and `media_entities`.
pub async fn get_by_names_in_libraries(
    pool: &PgPool,
    names: &[String],
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
) -> AppResult<Vec<PersonRow>> {
    if names.is_empty() || library_ids.is_empty() {
        return Ok(Vec::new());
    }
    let lower_names = dedup_lower_person_names(names);
    if lower_names.is_empty() {
        return Ok(Vec::new());
    }

    let person_cols = person_select_list_sql("person");
    let inner_cols = person_select_list_sql("p");
    let mut params = vec![lower_names.into(), library_ids.to_vec().into()];
    let (join, filter) = if has_entity_policy(policy) {
        let (tags, predicate) = positional_policy_filter(
            "entity",
            3,
            policy.blocked_tags,
            policy.tag_blocking_mode_inclusive,
        );
        params.extend([
            sea_orm::Value::from(policy.parental_rating_limit),
            tags.into(),
            policy.tag_blocking_mode_inclusive.into(),
        ]);
        (
            "JOIN media_entities AS entity ON entity.id = credit.entity_id",
            format!("AND {predicate}"),
        )
    } else {
        ("", String::new())
    };
    let sql = format!(
        r#"SELECT {person_cols}
             FROM UNNEST($1::text[]) WITH ORDINALITY AS req(lower_name, ord)
             CROSS JOIN LATERAL (
                 SELECT {inner_cols}
                   FROM people AS p
                  WHERE LOWER(p.name) = req.lower_name
                    AND EXISTS (
                        SELECT 1
                          FROM person_credits AS credit
                          {join}
                         WHERE credit.identity_key = p.identity_key
                           AND credit.library_id = ANY($2)
                           {filter}
                    )
                  ORDER BY p.identity_key ASC
                  LIMIT 1
             ) AS person
            ORDER BY req.ord"#
    );
    // arch-guard: allow-raw-sql(PG18 UNNEST WITH ORDINALITY and LATERAL top-one indexed name probes)
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres, sql, params);
    fetch_person_rows_from_statement(&orm_db(pool), stmt).await
}

query_result! {
    /// Fields used by the Rust filters and ordering for mixed item lists.
    /// Provider IDs, overview presence and favourite state are populated
    /// only when the query needs them for filtering or sorting.
    pub struct PersonPageCandidate {
        pub id: i64,
        pub identity_key: String,
        pub name: String,
        pub date_created: DateTime<Utc>,
        pub date_modified: DateTime<Utc>,
        pub premiere_date: Option<DateTime<Utc>>,
        pub provider_ids: Option<Value>,
        pub has_overview: bool,
        pub is_favorite: bool,
    }

    #[derive(FromQueryResult)]
    struct PersonPageCandidateQueryRow;
}

/// Apply client-specific predicates and ordering before paging. Only the
/// selected identities need biographies, artwork and the other profile data.
pub async fn filtered_people_page(
    pool: &PgPool,
    library_ids: &[i64],
    policy: VisibilityPolicy<'_>,
    query: &ItemQuery,
    filter_and_sort: impl FnOnce(&mut Vec<PersonPageCandidate>),
) -> AppResult<PagedResult<PersonRow>> {
    if library_ids.is_empty() || query.force_empty {
        return Ok(PagedResult {
            items: Vec::new(),
            total_count: 0,
        });
    }
    let db = orm_db(pool);
    let mut scope = scoped_people(Some(library_ids), policy, None, None, false);
    let mut select = scope.clone();
    select.columns(
        [
            Col::Id,
            Col::IdentityKey,
            Col::Name,
            Col::DateCreated,
            Col::DateModified,
            Col::PremiereDate,
        ]
        .map(|col| ("person", col)),
    );
    if query.any_provider_id_equals.is_some() || !query.provider_id_presence.is_empty() {
        select.column(("person", Col::ProviderIds));
    } else {
        select.expr_as(Expr::cust("NULL::jsonb"), Col::ProviderIds);
    }
    let overview = if query.has_overview.is_some() {
        // Match Rust str::trim even when the database locale classifies
        // non-breaking spaces as printable text.
        Expr::cust(r#"COALESCE(person.overview COLLATE "pg_unicode_fast" ~ '[^[:space:]]', FALSE)"#)
    } else {
        Expr::Constant(false.into())
    };
    let sort = SortSpec::parse(query.sort_by.as_deref(), query.sort_order.as_deref());
    let favorite = query
        .user_id
        .filter(|_| {
            query.is_favorite.is_some()
                || sort
                    .clauses
                    .iter()
                    .any(|c| c.key == SortKey::IsFavoriteOrLiked)
        })
        .map_or_else(|| Expr::Constant(false.into()), person_favorite);
    select
        .expr_as(overview, "has_overview")
        .expr_as(favorite, "is_favorite");
    // Preserve the original tie order when a client sort compares equal.
    order_people(&mut select, false, false, false);
    let mut candidates: Vec<PersonPageCandidate> =
        fetch_rows::<PersonPageCandidateQueryRow>(&db, &select)
            .await?
            .into_iter()
            .map(Into::into)
            .collect();
    filter_and_sort(&mut candidates);
    let total_count = candidates.len() as i64;
    let start = query.start_index.clamp(0, total_count) as usize;
    let take = query.limit.unwrap_or(total_count).clamp(0, total_count) as usize;
    let keys: Vec<_> = candidates
        .into_iter()
        .skip(start)
        .take(take)
        .map(|candidate| candidate.identity_key)
        .collect();
    if keys.is_empty() {
        return Ok(PagedResult {
            items: Vec::new(),
            total_count,
        });
    }

    // Recheck visibility at hydration time and restore the Rust sort order.
    scope.and_where(alias_col_eq_any(
        Alias::new("person"),
        Col::IdentityKey,
        keys.clone(),
    ));
    let mut rows: HashMap<_, _> = person_rows(&db, scope)
        .await?
        .into_iter()
        .map(|row| (row.identity_key.clone(), row))
        .collect();
    let items = keys.iter().filter_map(|key| rows.remove(key)).collect();
    Ok(PagedResult { items, total_count })
}

/// Retrieve complete, unpaged records for callers that consume every profile.
pub async fn list_in_libraries(
    pool: &PgPool,
    library_ids: Option<&[i64]>,
    policy: VisibilityPolicy<'_>,
) -> AppResult<Vec<PersonRow>> {
    let mut select = scoped_people(library_ids, policy, None, None, false);
    order_people(&mut select, false, false, false);
    person_rows(&orm_db(pool), select).await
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
) -> AppResult<Vec<PersonRow>> {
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
) -> AppResult<Option<PersonRow>> {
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
) -> AppResult<Vec<PersonRow>> {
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
    person_rows(&orm_db(pool), select).await
}

/// Resolve the public IDs in an administrator's item edit in one round trip.
pub async fn identity_keys_by_ids(pool: &PgPool, ids: &[i64]) -> AppResult<HashMap<i64, String>> {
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

const PERSON_CREDIT_PROJECTION_AGG_SQL: &str = r#"COALESCE(
    jsonb_agg(
        CASE
            WHEN person.id IS NULL THEN
                credit.value - 'PublicId' - 'PrimaryImageTag'
            ELSE
                CASE
                    WHEN person.primary_image_tag IS NULL THEN
                        jsonb_set(
                            credit.value - 'PrimaryImageTag',
                            '{PublicId}',
                            to_jsonb(person.id::text),
                            true
                        )
                    ELSE
                        jsonb_set(
                            jsonb_set(
                                credit.value,
                                '{PublicId}',
                                to_jsonb(person.id::text),
                                true
                            ),
                            '{PrimaryImageTag}',
                            to_jsonb(person.primary_image_tag),
                            true
                        )
                END
        END
        ORDER BY credit.ordinality
    ),
    '[]'::jsonb
)"#;

/// Rebuilds the denormalized client projection for one media entity. `Id`
/// remains the canonical identity key used by `person_credits`; `PublicId`
/// and `PrimaryImageTag` are read caches that can be regenerated from
/// `people`.
pub async fn cache_item_person_projection(pool: &PgPool, item_id: i64) -> AppResult<()> {
    let (tx, entities) = MetadataTargets::Credits.lock(pool, item_id).await?;
    if let Some(&entity_id) = entities.first() {
        cache_projection(&tx, entity_id).await?;
    }
    tx.commit().await.map_err(orm_err)
}

// MetadataTargets::Credits holds FOR NO KEY UPDATE until commit, so the
// projection cannot race an edit of the underlying cast.
async fn cache_projection(tx: &DatabaseTransaction, entity_id: i64) -> AppResult<()> {
    let sql = format!(
        r#"WITH target AS MATERIALIZED (
               SELECT entity.id,
                      (
                          SELECT {PERSON_CREDIT_PROJECTION_AGG_SQL}
                          FROM jsonb_array_elements(
                              CASE
                                  WHEN jsonb_typeof(entity.people) = 'array' THEN entity.people
                                  ELSE '[]'::jsonb
                              END
                          ) WITH ORDINALITY AS credit(value, ordinality)
                          LEFT JOIN people AS person
                            ON person.identity_key = BTRIM(credit.value->>'Id')
                      ) AS new_people
               FROM media_entities AS entity
               WHERE entity.id = $1
           )
           UPDATE media_entities AS entity
           SET people = target.new_people
           FROM target
           WHERE entity.id = target.id
             AND entity.people IS DISTINCT FROM target.new_people"#
    );
    // arch-guard: allow-raw-sql(PG18 MATERIALIZED computes the ordered JSONB projection once)
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres, sql, [entity_id.into()]);
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    Ok(())
}

/// Materializes any missing canonical person rows for one item's credits and
/// refreshes its projection cache. This is used by the administrator metadata
/// editor, whose People payload may introduce identities outside a scrape.
pub async fn materialize_item_credits(pool: &PgPool, item_id: i64) -> AppResult<()> {
    let (tx, entities) = MetadataTargets::Credits.lock(pool, item_id).await?;
    if let Some(&entity_id) = entities.first() {
        insert_missing_credits(&tx, entity_id).await?;
        cache_projection(&tx, entity_id).await?;
    }
    tx.commit().await.map_err(orm_err)
}

async fn insert_missing_credits(tx: &DatabaseTransaction, entity_id: i64) -> AppResult<()> {
    // arch-guard: allow-raw-sql(PG18 DISTINCT ON expands JSONB credits for the locked entity)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"INSERT INTO people (identity_key, name, provider_ids, image_url)
           SELECT DISTINCT ON (BTRIM(credit.value->>'Id'))
                  BTRIM(credit.value->>'Id'),
                  BTRIM(credit.value->>'Name'),
                  CASE
                      WHEN jsonb_typeof(credit.value->'ProviderIds') = 'object'
                      THEN credit.value->'ProviderIds'
                      ELSE '{}'::jsonb
                  END,
                  NULLIF(BTRIM(credit.value->>'ImageUrl'), '')
           FROM media_entities AS entity
           CROSS JOIN LATERAL jsonb_array_elements(
               CASE WHEN jsonb_typeof(entity.people) = 'array'
                    THEN entity.people ELSE '[]'::jsonb END
           ) AS credit(value)
           WHERE entity.id = $1
             AND NULLIF(BTRIM(credit.value->>'Id'), '') IS NOT NULL
             AND NULLIF(BTRIM(credit.value->>'Name'), '') IS NOT NULL
           ORDER BY BTRIM(credit.value->>'Id')
           ON CONFLICT (identity_key) DO NOTHING
           RETURNING id, name"#,
        [entity_id.into()],
    );
    let inserted = tx.query_all_raw(stmt).await.map_err(orm_err)?;
    if !inserted.is_empty() {
        let mut ids = Vec::with_capacity(inserted.len());
        let mut texts = Vec::with_capacity(inserted.len());
        for row in inserted {
            let (id, name): (i64, String) = row.try_get_many_by_index().map_err(orm_err)?;
            ids.push(id);
            texts.push(person_search_text(&name));
        }
        // arch-guard: allow-raw-sql(PG18 UPDATE FROM UNNEST for all newly inserted person search keys)
        let stmt = Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"UPDATE people AS target
               SET search_text = updates.search_text
               FROM UNNEST($1::bigint[], $2::text[]) AS updates(id, search_text)
               WHERE target.id = updates.id"#,
            [ids.into(), texts.into()],
        );
        tx.execute_raw(stmt).await.map_err(orm_err)?;
    }
    Ok(())
}

/// Creates canonical person stubs for credits written before person metadata
/// was materialized and repairs any entity credit arrays missing `PublicId`.
/// The completion marker keeps normal server starts from repeatedly scanning a
/// catalogue that may contain hundreds of thousands of titles.
pub async fn backfill_people_from_entity_credits(pool: &PgPool) -> AppResult<u64> {
    const COMPLETION_SETTING: &str = "people_credit_backfill_v3";

    if super::settings::get(pool, COMPLETION_SETTING)
        .await?
        .as_deref()
        == Some("complete")
    {
        return Ok(0);
    }
    #[derive(FromQueryResult)]
    struct MissingPerson {
        identity_key: String,
        name: String,
    }

    let db = orm_db(pool);
    // arch-guard: allow-raw-sql(PG18 DISTINCT ON selects the first canonical credit per missing identity)
    let stmt = Statement::from_string(
        DbBackend::Postgres,
        r#"SELECT DISTINCT ON (credit.identity_key)
                  credit.identity_key,
                  BTRIM(credit.name) AS name
           FROM person_credits AS credit
           LEFT JOIN people AS existing ON existing.identity_key = credit.identity_key
           WHERE existing.identity_key IS NULL
             AND NULLIF(BTRIM(credit.identity_key), '') IS NOT NULL
             AND NULLIF(BTRIM(credit.name), '') IS NOT NULL
           ORDER BY credit.identity_key, credit.library_id, credit.entity_id"#,
    );
    let missing = fetch_all::<MissingPerson>(&db, stmt).await?;
    let mut inserted = 0;
    for chunk in missing.chunks(1_000) {
        let models = chunk
            .iter()
            .map(|person| crate::entities::people::ActiveModel {
                identity_key: Set(person.identity_key.clone()),
                name: Set(person.name.clone()),
                search_text: Set(person_search_text(&person.name)),
                ..Default::default()
            });
        inserted += People::insert_many(models)
            .on_conflict(OnConflict::column(Col::IdentityKey).do_nothing().to_owned())
            .exec_without_returning(&db)
            .await
            .map_err(orm_err)?;
    }

    let tx = db.begin().await.map_err(orm_err)?;
    repair_projections(&tx).await?;
    super::settings::set_on(&tx, COMPLETION_SETTING, "complete").await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(inserted)
}

async fn repair_projections(tx: &DatabaseTransaction) -> AppResult<()> {
    let sql = format!(
        r#"WITH targets AS (
               SELECT entity.id, entity.people FROM media_entities AS entity
               WHERE jsonb_typeof(entity.people) = 'array'
                 AND EXISTS (
                     SELECT 1
                     FROM jsonb_array_elements(
                         CASE WHEN jsonb_typeof(entity.people) = 'array'
                              THEN entity.people ELSE '[]'::jsonb END
                     ) AS credit(value)
                     JOIN people AS person ON person.identity_key = BTRIM(credit.value->>'Id')
                     WHERE NULLIF(BTRIM(credit.value->>'PublicId'), '') IS NULL
                 )
               ORDER BY entity.id
               FOR NO KEY UPDATE
           )
           UPDATE media_entities AS entity
           SET people = (
               SELECT {PERSON_CREDIT_PROJECTION_AGG_SQL}
               FROM jsonb_array_elements(targets.people) WITH ORDINALITY AS credit(value, ordinality)
               LEFT JOIN people AS person ON person.identity_key = BTRIM(credit.value->>'Id')
           )
           FROM targets
           WHERE entity.id = targets.id"#
    );
    // arch-guard: allow-raw-sql(PG18 ordered row locks and WITH ORDINALITY repair of legacy JSONB arrays)
    let stmt = Statement::from_string(DbBackend::Postgres, sql);
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    Ok(())
}

query_result! {
    #[derive(Debug, Clone, Default, PartialEq, Eq)]
    pub struct PortraitSnapshot {
        pub identity_key: String,
        person_id: Option<i64>,
        image_path: Option<String>,
        image_url: Option<String>,
        primary_image_tag: Option<String>,
    }
    #[derive(FromQueryResult)]
    struct PortraitSnapshotQueryRow;
}

/// Atomically reserve missing or stale remote lookups in one batch. Concurrent
/// title scrapes see no row returned and reuse the metadata written by the
/// winner. Failed lookups are retried after one hour; complete profiles refresh
/// after thirty days without re-scraping every repeated cast credit.
pub async fn claim_metadata_refreshes(
    pool: &PgPool,
    identity_keys: &[String],
) -> AppResult<Vec<PortraitSnapshot>> {
    if identity_keys.is_empty() {
        return Ok(Vec::new());
    }
    // arch-guard: allow-raw-sql(PG18 FOR UPDATE SKIP LOCKED batch claim with atomic snapshot RETURNING)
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
           SET metadata_refresh_attempted_at = NOW(), date_modified = NOW()
           FROM eligible
           WHERE person.id = eligible.id
           RETURNING person.identity_key, person.id AS person_id, person.image_path,
                     person.image_url, person.primary_image_tag"#,
        [identity_keys.to_vec().into()],
    );
    let rows = fetch_all::<PortraitSnapshotQueryRow>(&orm_db(pool), stmt).await?;
    Ok(rows.into_iter().map(Into::into).collect())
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
) -> AppResult<()> {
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
) -> AppResult<()> {
    let trimmed_name = refresh.name.trim();
    // A deleted and recreated identity must not inherit an old claim.
    let target = Condition::all()
        .add_option(observed.person_id.map(|id| Col::Id.eq(id)))
        .add(Col::IdentityKey.eq(&observed.identity_key));
    let mut update = People::update_many()
        .filter(target)
        .col_expr(Col::Name, Expr::val(trimmed_name))
        .col_expr(Col::SearchText, Expr::val(person_search_text(trimmed_name)))
        .col_expr(Col::Overview, Expr::val(refresh.overview))
        .col_expr(
            Col::ProviderIds,
            Expr::col(Col::ProviderIds).concatenate(refresh.provider_ids.clone()),
        )
        .col_expr(Col::ExternalUrls, Expr::val(refresh.external_urls.clone()))
        .col_expr(Col::MetadataRefreshedAt, Expr::current_timestamp())
        .col_expr(Col::DateModified, Expr::current_timestamp());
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
        if let Some(value) = value {
            update = update.col_expr(
                column,
                Expr::case(unchanged.clone(), Expr::val(value))
                    .finally(Expr::col(column))
                    .into(),
            );
        }
    }
    update.exec(&orm_db(pool)).await.map_err(orm_err)?;
    Ok(())
}

/// Clear a stale local image reference only if it still points at the path
/// that was found missing. This avoids erasing an image replaced by another
/// concurrent metadata refresh.
pub async fn clear_missing_local_image(
    pool: &PgPool,
    identity_key: &str,
    missing_path: &str,
) -> AppResult<()> {
    People::update_many()
        .filter(Col::IdentityKey.eq(identity_key))
        .filter(Col::ImagePath.eq(missing_path))
        .col_expr(Col::ImagePath, Expr::val(None::<String>))
        .col_expr(Col::PrimaryImageTag, Expr::val(None::<String>))
        .col_expr(Col::DateModified, Expr::current_timestamp())
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn get_by_id(pool: &PgPool, id: i64) -> AppResult<Option<PersonRow>> {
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
) -> AppResult<ConditionalLocalImageUpdate> {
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
    update_local_image(&orm_db(pool), filter, Some((image_path, primary_image_tag))).await
}

// PostgreSQL 18 exposes the old row in RETURNING. The UPDATE rechecks the
// snapshot predicate after waiting for any concurrent portrait writer.
async fn update_local_image(
    db: &DatabaseConnection,
    filter: Condition,
    image: Option<(&str, &str)>,
) -> AppResult<ConditionalLocalImageUpdate> {
    let mut update = Query::update();
    update
        .table(People)
        .value(Col::ImagePath, image.map(|(path, _)| path))
        .value(Col::PrimaryImageTag, image.map(|(_, tag)| tag))
        .value(Col::DateModified, Expr::current_timestamp())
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
) -> AppResult<Option<String>> {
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
) -> AppResult<Option<String>> {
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
) -> AppResult<Option<String>> {
    set_local_image_by_column(
        &orm_db(pool),
        Col::Id.eq(person_id),
        Some((image_path, primary_image_tag)),
    )
    .await
}

/// Clear a canonical person's local and remote primary image by primary ID,
/// returning any previously stored local file path for post-commit cleanup.
pub async fn clear_local_image_by_id(pool: &PgPool, person_id: i64) -> AppResult<Option<String>> {
    set_local_image_by_column(&orm_db(pool), Col::Id.eq(person_id), None).await
}

#[cfg(test)]
mod tests {
    use super::dedup_lower_person_names;

    #[test]
    fn dedup_lower_person_names_preserves_order_and_drops_duplicates() {
        let names = vec![
            "Tom Cruise".to_string(),
            "Alice".to_string(),
            "tom cruise".to_string(),
            String::new(),
            "Édith Piaf".to_string(),
            "édith piaf".to_string(),
            "ALICE".to_string(),
        ];
        assert_eq!(
            dedup_lower_person_names(&names),
            vec!["tom cruise", "alice", "édith piaf"]
        );
    }
}

#[cfg(test)]
mod scope_tests {
    use sea_orm::{DbBackend, sea_query::Expr};

    #[test]
    fn person_facet_filter_embeds_scoped_entity_ids_when_present() {
        let filter = super::PeopleFavoriteFilter {
            user_id: uuid::Uuid::nil(),
            is_favorite: true,
            include_item_types: None,
            parent_id: None,
            recursive: true,
            entity_ids: Some(&[101, 202]),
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
        assert!(!sql.contains("media_entities"), "{sql}");
        assert!(
            sql.contains(r#"COLLATE "C" DESC, "person"."identity_key" DESC"#),
            "{sql}"
        );
        let count = DbBackend::Postgres.build(&super::identity_count(&[1])).sql;
        assert!(count.contains("BTRIM(person.name) <> ''"), "{count}");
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
