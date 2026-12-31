//! Repository for taxonomy items (genres, studios, people, official ratings).

use crate::error::DbResult;
use chrono::{DateTime, Utc};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbBackend, DbErr, EntityTrait, ExprTrait, JoinType, QueryFilter,
    QuerySelect, Statement, TryGetableMany, Value,
    sea_query::{
        Alias, Expr, Func, Order, PostgresQueryBuilder, Query, SelectStatement,
        extension::postgres::PgFunc,
    },
};
use sqlx::PgPool;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        people::{Column as PersonCol, Entity as People},
        person_credits::{Column as CreditCol, Entity as Credits},
        taxonomy_items::{Column as GenreCol, Entity as TaxonomyItems, Model as TaxonomyItem},
    },
    orm::{col_eq_any, orm_db, orm_err},
    projections::person::person_select_list_sql,
    repo::{
        PagedResult, VisibilityPolicy,
        items::ItemQuery,
        normalize_policy_tags, parent_scope_sql,
        people::{PersonListFields, PersonRow, filter_person_ids, person_search},
        positional_policy_filter, seaorm_visibility_condition,
    },
};

#[derive(Debug, Clone)]
pub struct GenreRow {
    pub id: i64,
    pub name: String,
    pub created_at: DateTime<Utc>,
    pub date_modified: DateTime<Utc>,
}

impl From<TaxonomyItem> for GenreRow {
    fn from(row: TaxonomyItem) -> Self {
        Self {
            id: row.id,
            name: row.name,
            created_at: row.created_at.with_timezone(&Utc),
            date_modified: row.date_modified.with_timezone(&Utc),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum TaxonomyKind {
    Genres,
    Studios,
    People,
}

/// An explicit list with no valid public IDs must match nothing.
#[derive(Default)]
pub struct TaxonomyIds {
    pub include: Option<Vec<i64>>,
    pub exclude: Vec<i64>,
}

#[derive(Clone, Copy)]
enum EntityScope<'a> {
    All,
    Ids(&'a [i64]),
    VirtualRule(&'a ItemQuery),
}

impl<'a> EntityScope<'a> {
    fn from_ids(ids: Option<&'a [i64]>) -> Self {
        ids.map_or(Self::All, Self::Ids)
    }

    fn is_unscoped(self) -> bool {
        matches!(self, Self::All)
    }
}

struct FacetScope<'a> {
    visible_library_ids: &'a [i64],
    include_item_types: Option<&'a [String]>,
    parent_id: Option<i64>,
    recursive: bool,
    policy: VisibilityPolicy<'a>,
    entity_scope: EntityScope<'a>,
}

fn video_types(types: &[&str]) -> Vec<String> {
    types.iter().map(|s| (*s).to_owned()).collect()
}

impl FacetScope<'_> {
    fn is_empty(&self) -> bool {
        self.visible_library_ids.is_empty()
            || match self.entity_scope {
                EntityScope::All => false,
                EntityScope::Ids(ids) => ids.is_empty(),
                EntityScope::VirtualRule(rule_query) => rule_query.force_empty,
            }
    }

    fn source_table(&self) -> &'static str {
        if self.parent_id.is_some() {
            "catalog_entries"
        } else {
            "media_entities"
        }
    }

    fn entities(&self) -> SelectStatement {
        let mut select = Query::select();
        // Only parent filters need the public IDs derived from the TV hierarchy.
        if self.parent_id.is_some() {
            select.from_as(
                crate::projections::media_item::Catalog::Table,
                MediaEntities,
            );
        } else {
            select.from(MediaEntities);
        }
        select
            .and_where(EntCol::PrimaryVersionId.is_not_null())
            .and_where(col_eq_any(
                EntCol::LibraryId,
                self.visible_library_ids.to_vec(),
            ))
            .cond_where(seaorm_visibility_condition("media_entities", self.policy));
        if let Some(types) = self.include_item_types {
            select.and_where(
                Func::lower(Expr::col((MediaEntities, EntCol::Type)))
                    .eq(PgFunc::any(types.to_vec())),
            );
        }
        if let Some(parent_id) = self.parent_id {
            select.and_where(Expr::cust_with_values(
                parent_scope_sql("media_entities", "$1", "$2"),
                [Value::from(parent_id), self.recursive.into()],
            ));
        }
        match self.entity_scope {
            EntityScope::All => {}
            EntityScope::Ids(ids) => {
                select.and_where(col_eq_any(EntCol::Id, ids.to_vec()));
            }
            EntityScope::VirtualRule(rule_query) => {
                select.and_where(
                    Expr::col((MediaEntities, EntCol::Id))
                        .in_subquery(rule_query.unbounded_virtual_entity_subquery()),
                );
            }
        }
        select
    }

    // The PG19 LATERAL and CTE queries share the first nine bind positions.
    // When `parent_id` is None we query `media_entities` directly (avoiding
    // `catalog_entries`'s 3-way hierarchy joins) while retaining slots $4/$5.
    fn video_sql(&self, types: &[&str]) -> (String, Vec<Value>) {
        let alias = "media_items";
        let parent_scope = if self.parent_id.is_some() {
            parent_scope_sql(alias, "$4", "$5")
        } else {
            "($4::bigint IS NULL AND ($5::boolean OR NOT $5::boolean))".to_owned()
        };
        let (tags, policy_filter) = positional_policy_filter(
            alias,
            6,
            self.policy.blocked_tags,
            self.policy.tag_blocking_mode_inclusive,
            self.policy.block_unrated,
        );
        let scoped_ids = match self.entity_scope {
            EntityScope::Ids(ids) => Some(ids.to_vec()),
            EntityScope::All | EntityScope::VirtualRule(_) => None,
        };
        let mut predicate = format!(
            "{alias}.primary_version_id IS NOT NULL AND {alias}.type = ANY($1) \
             AND {alias}.library_id = ANY($2) \
             AND ($3::text[] IS NULL OR LOWER({alias}.type) = ANY($3)) \
             AND {parent_scope} \
             AND {policy_filter} \
             AND ($9::bigint[] IS NULL OR {alias}.id = ANY($9))"
        );
        let mut values = vec![
            video_types(types).into(),
            self.visible_library_ids.to_vec().into(),
            self.include_item_types.map(<[_]>::to_vec).into(),
            self.parent_id.into(),
            self.recursive.into(),
            self.policy.parental_rating_limit.into(),
            tags.into(),
            self.policy.tag_blocking_mode_inclusive.into(),
            scoped_ids.into(),
        ];
        if let EntityScope::VirtualRule(rule_query) = self.entity_scope {
            let (sub_sql, sub_vals) = rule_query
                .unbounded_virtual_entity_subquery()
                .build(PostgresQueryBuilder);
            let shifted = ItemQuery::shift_pg_placeholders(&sub_sql, values.len());
            values.extend(sub_vals);
            predicate.push_str(&format!(" AND {alias}.id IN ({shifted})"));
        }
        (predicate, values)
    }
}

fn json_facet_source(column: &'static str, scope: &str, source_table: &'static str) -> String {
    format!(
        r#"SELECT BTRIM(CASE
                      WHEN jsonb_typeof(value) = 'string' THEN value #>> '{{}}'
                      WHEN jsonb_typeof(value) = 'object' THEN COALESCE(value->>'Name', value->>'name', '')
                      ELSE ''
                  END) AS taxonomy_name,
                  media_items.date_created, media_items.sort_name, media_items.name,
                  source.ordinality, media_items.id AS source_id
             FROM {source_table} media_items
             CROSS JOIN LATERAL jsonb_array_elements(
                 CASE WHEN jsonb_typeof(media_items.{column}) = 'array'
                      THEN media_items.{column} ELSE '[]'::jsonb END
             ) WITH ORDINALITY AS source(value, ordinality)
            WHERE {scope} AND jsonb_typeof(media_items.{column}) = 'array'
              AND media_items.{column} <> '[]'::jsonb"#
    )
}

async fn fetch_values<T: TryGetableMany>(pool: &PgPool, stmt: Statement) -> DbResult<Vec<T>> {
    orm_db(pool)
        .query_all_raw(stmt)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_many_by_index().map_err(orm_err))
        .collect()
}

fn facet_source(kind: TaxonomyKind, scope: &str, source_table: &'static str) -> String {
    match kind {
        TaxonomyKind::People => format!(
            r#"SELECT BTRIM(credit.credited_name) AS taxonomy_name,
                      media_items.sort_name, media_items.name, credit.sort_order AS ordinality,
                      media_items.id AS source_id
                 FROM person_credits credit
                 JOIN {source_table} media_items ON media_items.id = credit.entity_id
                WHERE {scope}"#
        ),
        TaxonomyKind::Genres => json_facet_source("genres", scope, source_table),
        TaxonomyKind::Studios => json_facet_source("studios", scope, source_table),
    }
}

/// A detail chip hashes the spelling on the title. Keep every spelling for
/// reverse lookups even when the dictionary displays a single label.
pub async fn visible_facet_spellings(
    pool: &PgPool,
    kind: TaxonomyKind,
    types: &[&str],
    libraries: &[i64],
    parent: Option<(i64, bool)>,
    policy: VisibilityPolicy<'_>,
) -> DbResult<Vec<String>> {
    if libraries.is_empty() || types.is_empty() {
        return Ok(Vec::new());
    }
    let facets = FacetScope {
        visible_library_ids: libraries,
        include_item_types: None,
        parent_id: parent.map(|(id, _)| id),
        recursive: parent.is_some_and(|(_, recursive)| recursive),
        policy,
        entity_scope: EntityScope::All,
    };
    let (scope, values) = facets.video_sql(types);
    let source = facet_source(kind, &scope, facets.source_table());
    // arch-guard: allow-raw-sql(DISTINCT over scoped LATERAL JSONB spellings preserves existing case-sensitive Emby chip IDs)
    let sql =
        format!("SELECT DISTINCT taxonomy_name FROM ({source}) facet WHERE taxonomy_name <> ''");
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres, sql, values);
    fetch_values(pool, stmt).await
}

#[allow(clippy::too_many_arguments)]
pub async fn list_values(
    pool: &PgPool,
    kind: TaxonomyKind,
    video_item_types: &[&str],
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
) -> DbResult<Vec<String>> {
    list_values_scoped(
        pool,
        kind,
        video_item_types,
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        None,
        TaxonomyIds::default(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn list_values_scoped(
    pool: &PgPool,
    kind: TaxonomyKind,
    video_item_types: &[&str],
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    scoped_entity_ids: Option<&[i64]>,
    genre_ids: TaxonomyIds,
) -> DbResult<Vec<String>> {
    list_values_scoped_with_policy(
        pool,
        kind,
        video_item_types,
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        VisibilityPolicy {
            parental_rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
            block_unrated: crate::repo::BlockedUnratedItems::NONE,
        },
        scoped_entity_ids,
        genre_ids,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn list_values_scoped_with_policy(
    pool: &PgPool,
    kind: TaxonomyKind,
    video_item_types: &[&str],
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    policy: VisibilityPolicy<'_>,
    scoped_entity_ids: Option<&[i64]>,
    genre_ids: TaxonomyIds,
) -> DbResult<Vec<String>> {
    list_values_with_scope(
        pool,
        kind,
        video_item_types,
        FacetScope {
            visible_library_ids,
            include_item_types,
            parent_id,
            recursive,
            policy,
            entity_scope: EntityScope::from_ids(scoped_entity_ids),
        },
        genre_ids,
    )
    .await
}

/// Pushes an unbounded pure virtual-library rule directly into SQL as a
/// semi-join instead of materializing matching entity IDs in application memory.
#[allow(clippy::too_many_arguments)]
pub async fn list_values_for_virtual_rule(
    pool: &PgPool,
    kind: TaxonomyKind,
    video_item_types: &[&str],
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    policy: VisibilityPolicy<'_>,
    rule_query: &ItemQuery,
    genre_ids: TaxonomyIds,
) -> DbResult<Vec<String>> {
    list_values_with_scope(
        pool,
        kind,
        video_item_types,
        FacetScope {
            visible_library_ids,
            include_item_types,
            parent_id: None,
            recursive: true,
            policy,
            entity_scope: EntityScope::VirtualRule(rule_query),
        },
        genre_ids,
    )
    .await
}

async fn list_values_with_scope(
    pool: &PgPool,
    kind: TaxonomyKind,
    video_item_types: &[&str],
    facets: FacetScope<'_>,
    genre_ids: TaxonomyIds,
) -> DbResult<Vec<String>> {
    if facets.is_empty() || genre_ids.include.as_ref().is_some_and(Vec::is_empty) {
        return Ok(Vec::new());
    }
    let (scope, mut values) = facets.video_sql(video_item_types);
    let values_source = facet_source(kind, &scope, facets.source_table());
    let labels = format!(
        r#"WITH values_with_source AS (
               {values_source}
           )
           SELECT DISTINCT ON (LOWER(taxonomy_name)) taxonomy_name
             FROM values_with_source
            WHERE taxonomy_name <> ''
            ORDER BY LOWER(taxonomy_name), sort_name, name, ordinality, source_id, taxonomy_name"#,
    );
    // Only genres use dictionary IDs. An excluded ID must not hide new
    // labels that have never been assigned a dictionary row.
    let mut filter = String::new();
    if matches!(kind, TaxonomyKind::Genres) {
        for (op, ids) in [
            ("IN", genre_ids.include),
            ("NOT IN", Some(genre_ids.exclude)),
        ] {
            if let Some(ids) = ids.filter(|ids| !ids.is_empty()) {
                values.push(ids.into());
                filter.push_str(&format!(
                    " AND lower(label) {op} (SELECT lower(name) FROM taxonomy_items \
                     WHERE item_type='Genre' AND id = ANY(${}::bigint[]))",
                    values.len()
                ));
            }
        }
    }
    let sql = if filter.is_empty() {
        labels
    } else {
        // Match the str::trim used when assigning IDs. Normalize only distinct
        // labels, not every genre occurrence in the library.
        format!(
            r#"SELECT label FROM (
                 SELECT regexp_replace(taxonomy_name COLLATE "pg_unicode_fast",
                          '^[[:space:]]+|[[:space:]]+$', '', 'g') COLLATE "default" AS label
                   FROM ({labels}) names
               ) genres WHERE label <> ''{filter}"#
        )
    };
    // arch-guard: allow-raw-sql(DISTINCT ON selects the first credit or JSONB element by source order and ordinality)
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres, sql, values);
    fetch_values(pool, stmt).await
}

pub struct VisibleTaxonomyValue {
    pub name: String,
    pub date_created: DateTime<Utc>,
    pub person: Option<PersonRow>,
}

#[allow(clippy::too_many_arguments)]
pub async fn find_visible_value_scoped(
    pool: &PgPool,
    kind: TaxonomyKind,
    visible_library_ids: &[i64],
    video_item_types: &[&str],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    requested_name: &str,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    scoped_entity_ids: Option<&[i64]>,
) -> DbResult<Option<VisibleTaxonomyValue>> {
    find_visible_value_scoped_with_policy(
        pool,
        kind,
        visible_library_ids,
        video_item_types,
        include_item_types,
        parent_id,
        recursive,
        requested_name,
        VisibilityPolicy {
            parental_rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
            block_unrated: crate::repo::BlockedUnratedItems::NONE,
        },
        scoped_entity_ids,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn find_visible_value_scoped_with_policy(
    pool: &PgPool,
    kind: TaxonomyKind,
    visible_library_ids: &[i64],
    video_item_types: &[&str],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    requested_name: &str,
    policy: VisibilityPolicy<'_>,
    scoped_entity_ids: Option<&[i64]>,
) -> DbResult<Option<VisibleTaxonomyValue>> {
    find_visible_value_with_scope(
        pool,
        kind,
        video_item_types,
        requested_name,
        FacetScope {
            visible_library_ids,
            include_item_types,
            parent_id,
            recursive,
            policy,
            entity_scope: EntityScope::from_ids(scoped_entity_ids),
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn find_visible_value_for_virtual_rule(
    pool: &PgPool,
    kind: TaxonomyKind,
    visible_library_ids: &[i64],
    video_item_types: &[&str],
    include_item_types: Option<&[String]>,
    requested_name: &str,
    policy: VisibilityPolicy<'_>,
    rule_query: &ItemQuery,
) -> DbResult<Option<VisibleTaxonomyValue>> {
    find_visible_value_with_scope(
        pool,
        kind,
        video_item_types,
        requested_name,
        FacetScope {
            visible_library_ids,
            include_item_types,
            parent_id: None,
            recursive: true,
            policy,
            entity_scope: EntityScope::VirtualRule(rule_query),
        },
    )
    .await
}

async fn find_visible_value_with_scope(
    pool: &PgPool,
    kind: TaxonomyKind,
    video_item_types: &[&str],
    requested_name: &str,
    facets: FacetScope<'_>,
) -> DbResult<Option<VisibleTaxonomyValue>> {
    if facets.is_empty() {
        return Ok(None);
    }
    let source_table = facets.source_table();
    let (scope, mut values) = facets.video_sql(video_item_types);
    values.push(requested_name.into());
    let name_param = format!("${}", values.len());
    let source_sql = match kind {
        TaxonomyKind::People => {
            // A canonical profile name wins over another person's credit alias.
            // Break ties by the same identity key as the list, then take that
            // person's earliest visible credit for the taxonomy date.
            let person_cols = person_select_list_sql("person", None);
            format!(
                r#"WITH winner AS (
                     (SELECT p.id, BTRIM(p.name) AS taxonomy_name,
                             media_items.date_created AS source_created, false AS is_alias
                        FROM people p
                        JOIN person_credits credit ON credit.person_id = p.id
                        JOIN {source_table} media_items ON media_items.id = credit.entity_id
                       WHERE LOWER(BTRIM(p.name)) = LOWER(BTRIM({name_param})) AND {scope}
                       ORDER BY p.identity_key, media_items.date_created
                       LIMIT 1)
                     UNION ALL
                     (SELECT p.id, BTRIM(credit.credited_name) AS taxonomy_name,
                             media_items.date_created AS source_created, true AS is_alias
                        FROM person_credits credit
                        JOIN people p ON p.id = credit.person_id
                        JOIN {source_table} media_items ON media_items.id = credit.entity_id
                       WHERE LOWER(credit.credited_name) = LOWER(BTRIM({name_param})) AND {scope}
                       ORDER BY p.identity_key, media_items.date_created
                       LIMIT 1)
                     ORDER BY is_alias LIMIT 1
                   )
                   SELECT winner.taxonomy_name, winner.source_created, {person_cols}
                     FROM winner JOIN person_profiles person ON person.id = winner.id"#
            )
        }
        TaxonomyKind::Genres | TaxonomyKind::Studios => {
            let source = facet_source(kind, &scope, source_table);
            // Pick the list spelling even when another title was created first.
            format!(
                r#"SELECT taxonomy_name, MIN(date_created) OVER () AS source_created
                     FROM ({source}) AS matches
                    WHERE taxonomy_name <> '' AND LOWER(taxonomy_name) = LOWER(BTRIM({name_param}))
                    ORDER BY sort_name, name, ordinality, source_id, taxonomy_name
                    LIMIT 1"#
            )
        }
    };
    // arch-guard: allow-raw-sql(Top-one UNION ALL probes for credit aliases or LATERAL JSONB with ordinality)
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres, source_sql, values);
    let Some(row) = orm_db(pool).query_one_raw(stmt).await.map_err(orm_err)? else {
        return Ok(None);
    };
    Ok(Some(VisibleTaxonomyValue {
        name: row.try_get("", "taxonomy_name").map_err(orm_err)?,
        date_created: row.try_get("", "source_created").map_err(orm_err)?,
        person: matches!(kind, TaxonomyKind::People)
            .then(|| PersonRow::decode(&row))
            .transpose()?,
    }))
}

pub async fn ensure_genre_rows(pool: &PgPool, names: &[String]) -> DbResult<Vec<GenreRow>> {
    let names: Vec<_> = names.iter().map(|name| name.trim().to_owned()).collect();
    if names.is_empty() {
        return Ok(Vec::new());
    }
    let db = orm_db(pool);
    let lookup = async || {
        // arch-guard: allow-raw-sql(UNNEST WITH ORDINALITY restores duplicate input positions after the case-insensitive join)
        let select = Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"SELECT item.id, item.item_type, item.name, item.created_at, item.date_modified
           FROM unnest($1::text[]) WITH ORDINALITY AS source(name, ordinality)
           JOIN taxonomy_items item
             ON item.item_type = 'Genre'
            AND lower(item.name) = lower(source.name)
           ORDER BY source.ordinality"#,
            [names.clone().into()],
        );
        TaxonomyItems::find()
            .from_raw_sql(select)
            .all(&db)
            .await
            .map_err(orm_err)
    };
    let mut rows = lookup().await?;
    if rows.len() != names.len() {
        // arch-guard: allow-raw-sql(UNNEST WITH ORDINALITY keeps the first spelling for the LOWER expression index)
        let insert = Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"INSERT INTO taxonomy_items (item_type, name)
           SELECT 'Genre', source.name
           FROM (
               SELECT DISTINCT ON (lower(n)) n AS name
               FROM unnest($1::text[]) WITH ORDINALITY AS t(n, ord)
               ORDER BY lower(n), ord
           ) AS source
           WHERE NOT EXISTS (SELECT 1 FROM taxonomy_items item
                             WHERE item.item_type='Genre' AND lower(item.name)=lower(source.name))
           ON CONFLICT (item_type, lower(name)) DO NOTHING"#,
            [names.clone().into()],
        );
        db.execute_raw(insert).await.map_err(orm_err)?;

        // A concurrent creator may have won the insert. Read the committed
        // spelling and ID in input order using a fresh statement snapshot.
        rows = lookup().await?;
    }
    Ok(rows.into_iter().map(Into::into).collect())
}

/// Genre IDs are global dictionary keys. A detail or image read still
/// needs at least one visible title using the name.
pub async fn visible_genre_by_id(
    pool: &PgPool,
    id: i64,
    libraries: &[i64],
    policy: VisibilityPolicy<'_>,
    types: &[&str],
) -> DbResult<Option<GenreRow>> {
    if libraries.is_empty() {
        return Ok(None);
    }
    let facets = FacetScope {
        visible_library_ids: libraries,
        include_item_types: None,
        parent_id: None,
        recursive: true,
        policy,
        entity_scope: EntityScope::All,
    };
    let (scope, mut values) = facets.video_sql(types);
    let source = json_facet_source("genres", &scope, facets.source_table());
    values.push(id.into());
    // arch-guard: allow-raw-sql(Correlated EXISTS reuses the scoped JSONB facet expansion for a single public genre ID)
    let select = Statement::from_sql_and_values(DbBackend::Postgres,
        format!("SELECT g.* FROM taxonomy_items g WHERE g.item_type='Genre' AND g.id=$10
                 AND EXISTS (SELECT 1 FROM ({source}) visible WHERE LOWER(visible.taxonomy_name)=LOWER(g.name))"),
        values);
    let row = TaxonomyItems::find()
        .from_raw_sql(select)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(Into::into))
}

pub async fn get_genre_by_id(pool: &PgPool, id: i64) -> DbResult<Option<GenreRow>> {
    let row = TaxonomyItems::find_by_id(id)
        .filter(GenreCol::ItemType.eq("Genre"))
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(Into::into))
}

/// Pure read-only genre lookup by case-insensitive name. Never inserts into
/// `taxonomy_items`, making it safe on unauthenticated image-read routes.
pub async fn find_genre_by_name(pool: &PgPool, name: &str) -> DbResult<Option<GenreRow>> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let row = TaxonomyItems::find()
        .filter(GenreCol::ItemType.eq("Genre"))
        .filter(Func::lower(Expr::col(GenreCol::Name)).eq(Func::lower(Expr::val(trimmed))))
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(Into::into))
}

pub async fn get_genre_names_by_ids(pool: &PgPool, ids: &[i64]) -> DbResult<Vec<(i64, String)>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    TaxonomyItems::find()
        .select_only()
        .columns([GenreCol::Id, GenreCol::Name])
        .filter(GenreCol::ItemType.eq("Genre"))
        .filter(col_eq_any(GenreCol::Id, ids.to_vec()))
        .into_tuple::<(i64, String)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn clear_genre_auto_primary(pool: &PgPool, id: i64) -> DbResult<()> {
    TaxonomyItems::update_many()
        .col_expr(GenreCol::DateModified, Expr::current_timestamp())
        .filter(GenreCol::ItemType.eq("Genre"))
        .filter(GenreCol::Id.eq(id))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

const ALL_VIDEO_ITEM_TYPES: &[&str] = &["Movie", "Series", "Season", "Episode", "Video", "Trailer"];

fn covers_all_video_item_types(video_item_types: &[&str]) -> bool {
    ALL_VIDEO_ITEM_TYPES
        .iter()
        .all(|required| video_item_types.contains(required))
}

/// Returns true when the people taxonomy query has no entity-level filters
/// (item type, parent scope, parental rating, tag policy, virtual-library
/// entity scope, or search term) and covers all video entity types.
#[allow(clippy::too_many_arguments)]
pub fn can_use_fast_person_taxonomy(
    video_item_types: &[&str],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    scoped_entity_ids: Option<&[i64]>,
    search: Option<&str>,
) -> bool {
    let has_search = search.map(str::trim).is_some_and(|value| !value.is_empty());
    let has_tags = normalize_policy_tags(policy_tags).is_some();
    include_item_types.is_none()
        && parent_id.is_none()
        && parental_rating_limit.is_none()
        && !has_tags
        && scoped_entity_ids.is_none()
        && !has_search
        && covers_all_video_item_types(video_item_types)
}

/// Count and hydrate the same visible identities from one statement snapshot.
pub async fn list_person_page_fast(
    pool: &PgPool,
    visible_library_ids: &[i64],
    descending: bool,
    start: i64,
    limit: i64,
    fields: PersonListFields,
) -> DbResult<PagedResult<PersonRow>> {
    list_person_page_scoped(
        pool,
        ALL_VIDEO_ITEM_TYPES,
        visible_library_ids,
        None,
        None,
        true,
        None,
        None,
        false,
        None,
        None,
        false,
        descending,
        start,
        limit,
        fields,
        TaxonomyIds::default(),
    )
    .await
}

pub async fn count_person_taxonomy_fast(
    pool: &PgPool,
    visible_library_ids: &[i64],
) -> DbResult<i64> {
    Ok(
        list_person_page_fast(pool, visible_library_ids, false, 0, 0, Default::default())
            .await?
            .total_count,
    )
}

#[allow(clippy::too_many_arguments)]
pub async fn list_person_page_scoped(
    pool: &PgPool,
    video_item_types: &[&str],
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    scoped_entity_ids: Option<&[i64]>,
    search: Option<&str>,
    enable_chinese_search: bool,
    descending: bool,
    start: i64,
    limit: i64,
    fields: PersonListFields,
    ids: TaxonomyIds,
) -> DbResult<PagedResult<PersonRow>> {
    list_person_page_scoped_with_policy(
        pool,
        video_item_types,
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        VisibilityPolicy {
            parental_rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
            block_unrated: crate::repo::BlockedUnratedItems::NONE,
        },
        scoped_entity_ids,
        search,
        enable_chinese_search,
        descending,
        start,
        limit,
        fields,
        ids,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn list_person_page_scoped_with_policy(
    pool: &PgPool,
    video_item_types: &[&str],
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    policy: VisibilityPolicy<'_>,
    scoped_entity_ids: Option<&[i64]>,
    search: Option<&str>,
    enable_chinese_search: bool,
    descending: bool,
    start: i64,
    limit: i64,
    fields: PersonListFields,
    ids: TaxonomyIds,
) -> DbResult<PagedResult<PersonRow>> {
    list_person_page_with_scope(
        pool,
        video_item_types,
        include_item_types,
        FacetScope {
            visible_library_ids,
            include_item_types: None,
            parent_id,
            recursive,
            policy,
            entity_scope: EntityScope::from_ids(scoped_entity_ids),
        },
        search,
        enable_chinese_search,
        descending,
        start,
        limit,
        fields,
        ids,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn list_person_page_for_virtual_rule(
    pool: &PgPool,
    video_item_types: &[&str],
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    policy: VisibilityPolicy<'_>,
    rule_query: &ItemQuery,
    search: Option<&str>,
    enable_chinese_search: bool,
    descending: bool,
    start: i64,
    limit: i64,
    fields: PersonListFields,
    ids: TaxonomyIds,
) -> DbResult<PagedResult<PersonRow>> {
    list_person_page_with_scope(
        pool,
        video_item_types,
        include_item_types,
        FacetScope {
            visible_library_ids,
            include_item_types: None,
            parent_id: None,
            recursive: true,
            policy,
            entity_scope: EntityScope::VirtualRule(rule_query),
        },
        search,
        enable_chinese_search,
        descending,
        start,
        limit,
        fields,
        ids,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn list_person_page_with_scope(
    pool: &PgPool,
    video_item_types: &[&str],
    include_item_types: Option<&[String]>,
    facets: FacetScope<'_>,
    search: Option<&str>,
    enable_chinese_search: bool,
    descending: bool,
    start: i64,
    limit: i64,
    fields: PersonListFields,
    ids: TaxonomyIds,
) -> DbResult<PagedResult<PersonRow>> {
    let unfiltered = facets.policy.block_unrated.is_empty()
        && facets.entity_scope.is_unscoped()
        && can_use_fast_person_taxonomy(
            video_item_types,
            include_item_types,
            facets.parent_id,
            facets.policy.parental_rating_limit,
            facets.policy.blocked_tags,
            None,
            search,
        );
    // Resolve client spelling against the stored video kinds once so the
    // database can use the (library_id, type) key without folding every row.
    let selected: Vec<_> = video_item_types
        .iter()
        .copied()
        .filter(|kind| {
            include_item_types
                .is_none_or(|types| types.iter().any(|t| t.eq_ignore_ascii_case(kind)))
        })
        .collect();
    if facets.is_empty()
        || selected.is_empty()
        || ids.include.as_ref().is_some_and(Vec::is_empty)
        || (limit <= 0 && fields.skip_total_count)
    {
        return Ok(PagedResult {
            items: Vec::new(),
            total_count: 0,
        });
    }
    let term = search.map(str::trim).filter(|term| !term.is_empty());
    // EXISTS tests visibility without multiplying a profile by its credits.
    // A bounded page can stop in display order. A full directory pass can
    // read the narrow credits index instead of every credit document.
    let full_directory = ids.include.is_none()
        && term.is_none()
        && facets.parent_id.is_none()
        && facets.entity_scope.is_unscoped()
        && (!fields.skip_total_count || limit == i64::MAX);
    let mut credit = facets.entities();
    let join = Expr::col((Credits, CreditCol::EntityId)).equals((MediaEntities, EntCol::Id));
    if full_directory {
        let keys = Query::select()
            .columns([CreditCol::PersonId, CreditCol::EntityId])
            .from(Credits)
            .order_by(CreditCol::PersonId, Order::Asc)
            .to_owned();
        credit.join_subquery(JoinType::InnerJoin, keys, Credits, join);
    } else {
        credit.inner_join(Credits, join);
    }
    if !unfiltered {
        credit.and_where(
            Expr::col((MediaEntities, EntCol::Type)).eq(PgFunc::any(video_types(&selected))),
        );
    }
    credit.expr(Expr::Constant(1.into())).and_where(
        Expr::col((Credits, CreditCol::PersonId)).equals((Alias::new("person"), PersonCol::Id)),
    );
    let mut candidates = Query::select();
    candidates
        .from_as(People, "person")
        .and_where(Expr::exists(credit));
    filter_person_ids(&mut candidates, ids.include.as_deref(), &ids.exclude);
    if let Some(term) = term {
        candidates.cond_where(person_search(term, enable_chinese_search));
    }

    if limit <= 0 {
        candidates.expr(Expr::col(sea_orm::sea_query::Asterisk).count());
        let total_count = super::people::count_people(&orm_db(pool), &candidates).await?;
        return Ok(PagedResult {
            items: Vec::new(),
            total_count,
        });
    }
    candidates
        .columns([PersonCol::Id, PersonCol::IdentityKey])
        .expr_as(super::people::person_display_name(), "sort_key");
    let (source, values) = candidates.build(PostgresQueryBuilder);
    let mut binds: Vec<_> = values.into_iter().collect();
    let offset = binds.len() + 1;
    let bound = offset + 1;
    binds.extend([Value::from(Ord::max(start, 0)), limit.into()]);
    let dir = if descending { "DESC" } else { "ASC" };
    let totals = if fields.skip_total_count {
        "SELECT 0::bigint AS total"
    } else {
        "SELECT COUNT(*) AS total FROM visible_people"
    };
    let person_cols = person_select_list_sql("person", Some(fields));
    // PostgreSQL can inline the single-use scope for pages without totals.
    // With a count, both consumers share the same narrow set of visible IDs.
    let sql = format!(
        r#"WITH visible_people AS ({source}),
                page AS MATERIALIZED (
                    SELECT id, sort_key, identity_key FROM visible_people
                    ORDER BY sort_key {dir}, identity_key {dir}
                    OFFSET ${offset} LIMIT ${bound}
                )
           SELECT totals.total, {person_cols}
             FROM ({totals}) totals
             LEFT JOIN page ON TRUE
             LEFT JOIN person_profiles person ON person.id = page.id
            ORDER BY page.sort_key {dir}, page.identity_key {dir}"#
    );
    // arch-guard: allow-raw-sql(PG19 page CTE shares visibility with the count and projects only selected profiles)
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres, sql, binds);
    let rows = orm_db(pool).query_all_raw(stmt).await.map_err(orm_err)?;
    // The count supplies one row even when the offset is out of range.
    let total_count = rows
        .first()
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("missing taxonomy count".into())))?
        .try_get("", "total")
        .map_err(orm_err)?;
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        if row
            .try_get::<Option<i64>>("", "id")
            .map_err(orm_err)?
            .is_some()
        {
            items.push(PersonRow::decode(&row)?);
        }
    }
    Ok(PagedResult { items, total_count })
}

#[allow(clippy::too_many_arguments)]
pub async fn list_official_ratings_scoped(
    pool: &PgPool,
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    scoped_entity_ids: Option<&[i64]>,
) -> DbResult<Vec<String>> {
    list_official_ratings_scoped_with_policy(
        pool,
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        VisibilityPolicy {
            parental_rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
            block_unrated: crate::repo::BlockedUnratedItems::NONE,
        },
        scoped_entity_ids,
    )
    .await
}

pub async fn list_official_ratings_scoped_with_policy(
    pool: &PgPool,
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    policy: VisibilityPolicy<'_>,
    scoped_entity_ids: Option<&[i64]>,
) -> DbResult<Vec<String>> {
    list_official_ratings_with_scope(
        pool,
        FacetScope {
            visible_library_ids,
            include_item_types,
            parent_id,
            recursive,
            policy,
            entity_scope: EntityScope::from_ids(scoped_entity_ids),
        },
    )
    .await
}

pub async fn list_official_ratings_for_virtual_rule(
    pool: &PgPool,
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    policy: VisibilityPolicy<'_>,
    rule_query: &ItemQuery,
) -> DbResult<Vec<String>> {
    list_official_ratings_with_scope(
        pool,
        FacetScope {
            visible_library_ids,
            include_item_types,
            parent_id: None,
            recursive: true,
            policy,
            entity_scope: EntityScope::VirtualRule(rule_query),
        },
    )
    .await
}

async fn list_official_ratings_with_scope(
    pool: &PgPool,
    facets: FacetScope<'_>,
) -> DbResult<Vec<String>> {
    if facets.is_empty() {
        return Ok(Vec::new());
    }
    let mut select = facets.entities();
    select
        .distinct()
        .column(EntCol::OfficialRating)
        .and_where(EntCol::OfficialRating.is_not_null())
        .order_by(EntCol::OfficialRating, Order::Asc);
    crate::orm::fetch_values(&orm_db(pool), &select).await
}

#[allow(clippy::too_many_arguments)]
pub async fn list_name_prefixes(
    pool: &PgPool,
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    use_pinyin_sort: bool,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
) -> DbResult<Vec<String>> {
    list_name_prefixes_scoped(
        pool,
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        use_pinyin_sort,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn list_name_prefixes_scoped(
    pool: &PgPool,
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    use_pinyin_sort: bool,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    scoped_entity_ids: Option<&[i64]>,
) -> DbResult<Vec<String>> {
    list_name_prefixes_scoped_with_policy(
        pool,
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        use_pinyin_sort,
        VisibilityPolicy {
            parental_rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
            block_unrated: crate::repo::BlockedUnratedItems::NONE,
        },
        scoped_entity_ids,
    )
    .await
}

fn prefix_sort_key_sql(use_pinyin_sort: bool) -> &'static str {
    if use_pinyin_sort {
        "trim(coalesce(nullif(pinyin_sort_name, ''), nullif(btrim(sort_name), ''), name))"
    } else {
        "coalesce(nullif(btrim(sort_name), ''), btrim(name))"
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn list_name_prefixes_scoped_with_policy(
    pool: &PgPool,
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    use_pinyin_sort: bool,
    policy: VisibilityPolicy<'_>,
    scoped_entity_ids: Option<&[i64]>,
) -> DbResult<Vec<String>> {
    list_name_prefixes_with_scope(
        pool,
        use_pinyin_sort,
        FacetScope {
            visible_library_ids,
            include_item_types,
            parent_id,
            recursive,
            policy,
            entity_scope: EntityScope::from_ids(scoped_entity_ids),
        },
    )
    .await
}

pub async fn list_name_prefixes_for_virtual_rule(
    pool: &PgPool,
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    use_pinyin_sort: bool,
    policy: VisibilityPolicy<'_>,
    rule_query: &ItemQuery,
) -> DbResult<Vec<String>> {
    list_name_prefixes_with_scope(
        pool,
        use_pinyin_sort,
        FacetScope {
            visible_library_ids,
            include_item_types,
            parent_id: None,
            recursive: true,
            policy,
            entity_scope: EntityScope::VirtualRule(rule_query),
        },
    )
    .await
}

async fn list_name_prefixes_with_scope(
    pool: &PgPool,
    use_pinyin_sort: bool,
    facets: FacetScope<'_>,
) -> DbResult<Vec<String>> {
    if facets.is_empty() {
        return Ok(Vec::new());
    }
    let sort_key = prefix_sort_key_sql(use_pinyin_sort);
    let initial = format!("upper(left({sort_key}, 1))");
    let prefix = if use_pinyin_sort {
        format!("CASE WHEN {initial} ~ '^[A-Z]$' THEN {initial} ELSE '#' END")
    } else {
        initial
    };
    let mut select = facets.entities();
    select
        .distinct()
        .expr_as(Expr::cust(prefix), Alias::new("prefix"))
        .and_where(Expr::cust(format!("{sort_key} <> ''")))
        .order_by(Alias::new("prefix"), Order::Asc);
    crate::orm::fetch_values(&orm_db(pool), &select).await
}

#[derive(Debug, Clone, Copy)]
pub enum DictionaryKind {
    Tags,
    Years,
    Containers,
    VideoCodecs,
    SubtitleCodecs,
    StreamLanguages,
    ExtendedVideoTypes,
}

/// Push dictionary extraction (`DISTINCT` + JSONB unnesting) down into
/// PostgreSQL so filter-dictionary routes never transfer full-catalog JSONB
/// payloads into application memory.
#[allow(clippy::too_many_arguments)]
pub async fn list_dictionary_values(
    pool: &PgPool,
    kind: DictionaryKind,
    video_item_types: &[&str],
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
) -> DbResult<Vec<String>> {
    list_dictionary_values_scoped(
        pool,
        kind,
        video_item_types,
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn list_dictionary_values_scoped(
    pool: &PgPool,
    kind: DictionaryKind,
    video_item_types: &[&str],
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    scoped_entity_ids: Option<&[i64]>,
) -> DbResult<Vec<String>> {
    list_dictionary_values_scoped_with_policy(
        pool,
        kind,
        video_item_types,
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        VisibilityPolicy {
            parental_rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
            block_unrated: crate::repo::BlockedUnratedItems::NONE,
        },
        scoped_entity_ids,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn list_dictionary_values_scoped_with_policy(
    pool: &PgPool,
    kind: DictionaryKind,
    video_item_types: &[&str],
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    policy: VisibilityPolicy<'_>,
    scoped_entity_ids: Option<&[i64]>,
) -> DbResult<Vec<String>> {
    list_dictionary_values_with_scope(
        pool,
        kind,
        video_item_types,
        FacetScope {
            visible_library_ids,
            include_item_types,
            parent_id,
            recursive,
            policy,
            entity_scope: EntityScope::from_ids(scoped_entity_ids),
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn list_dictionary_values_for_virtual_rule(
    pool: &PgPool,
    kind: DictionaryKind,
    video_item_types: &[&str],
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    policy: VisibilityPolicy<'_>,
    rule_query: &ItemQuery,
) -> DbResult<Vec<String>> {
    list_dictionary_values_with_scope(
        pool,
        kind,
        video_item_types,
        FacetScope {
            visible_library_ids,
            include_item_types,
            parent_id: None,
            recursive: true,
            policy,
            entity_scope: EntityScope::VirtualRule(rule_query),
        },
    )
    .await
}

async fn list_dictionary_values_with_scope(
    pool: &PgPool,
    kind: DictionaryKind,
    video_item_types: &[&str],
    facets: FacetScope<'_>,
) -> DbResult<Vec<String>> {
    if facets.is_empty() {
        return Ok(Vec::new());
    }
    let mut source = facets.entities();
    source.and_where(col_eq_any(EntCol::Type, video_types(video_item_types)));
    if !matches!(kind, DictionaryKind::Tags | DictionaryKind::Years) {
        source.join(
            JoinType::InnerJoin,
            MediaVersions,
            Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)),
        );
    }

    // Only the extracted values leave PostgreSQL. The video-codec UNION reuses
    // the same scoped versions for both container and stream metadata.
    const STREAM_SOURCE: &str = r#"FROM scoped
        CROSS JOIN LATERAL jsonb_array_elements(
            CASE WHEN jsonb_typeof(scoped.media_streams) = 'array'
                 THEN scoped.media_streams ELSE '[]'::jsonb END
        ) AS stream(value)
        WHERE jsonb_typeof(stream.value) = 'object'"#;
    let extraction = match kind {
        DictionaryKind::Years => {
            source
                .distinct()
                .expr(Expr::col(EntCol::ProductionYear).cast_as(Alias::new("text")))
                .and_where(EntCol::ProductionYear.is_not_null());
            return crate::orm::fetch_values(&orm_db(pool), &source).await;
        }
        DictionaryKind::Tags => {
            source.column(EntCol::Tags);
            r#"SELECT DISTINCT BTRIM(tag.value #>> '{}') AS val
                 FROM scoped
                 CROSS JOIN LATERAL jsonb_array_elements(
                     CASE WHEN jsonb_typeof(scoped.tags) = 'array'
                          THEN scoped.tags ELSE '[]'::jsonb END
                 ) AS tag(value)
                WHERE jsonb_typeof(tag.value) = 'string'
                  AND BTRIM(tag.value #>> '{}') <> ''"#
                .to_owned()
        }
        DictionaryKind::Containers => {
            source
                .column((MediaVersions, VerCol::Container))
                .and_where(VerCol::Container.is_not_null());
            r#"SELECT DISTINCT BTRIM(part) AS val
                 FROM scoped
                 CROSS JOIN LATERAL regexp_split_to_table(scoped.container, '[,;|]') AS part
                WHERE BTRIM(part) <> ''"#
                .to_owned()
        }
        DictionaryKind::VideoCodecs => {
            source.columns([
                (MediaVersions, VerCol::VideoCodec),
                (MediaVersions, VerCol::MediaStreams),
            ]);
            format!(
                r#"SELECT BTRIM(video_codec) AS val
                     FROM scoped
                    WHERE video_codec IS NOT NULL AND BTRIM(video_codec) <> ''
                   UNION
                   SELECT BTRIM(stream.value->>'Codec') AS val
                     {STREAM_SOURCE}
                      AND LOWER(COALESCE(stream.value->>'Type', stream.value->>'StreamType', '')) = 'video'
                      AND BTRIM(COALESCE(stream.value->>'Codec', '')) <> ''"#
            )
        }
        DictionaryKind::SubtitleCodecs => {
            source.column((MediaVersions, VerCol::MediaStreams));
            format!(
                r#"SELECT DISTINCT BTRIM(stream.value->>'Codec') AS val
                     {STREAM_SOURCE}
                      AND LOWER(COALESCE(stream.value->>'Type', stream.value->>'StreamType', '')) = 'subtitle'
                      AND BTRIM(COALESCE(stream.value->>'Codec', '')) <> ''"#
            )
        }
        DictionaryKind::StreamLanguages => {
            source.column((MediaVersions, VerCol::MediaStreams));
            format!(
                r#"SELECT DISTINCT BTRIM(stream.value->>'Language') AS val
                     {STREAM_SOURCE}
                      AND BTRIM(COALESCE(stream.value->>'Language', '')) <> ''"#
            )
        }
        DictionaryKind::ExtendedVideoTypes => {
            source.column((MediaVersions, VerCol::MediaStreams));
            format!(
                r#"SELECT DISTINCT val FROM (
                       SELECT COALESCE(
                                  NULLIF(BTRIM(stream.value->>'ExtendedVideoType'), ''),
                                  NULLIF(BTRIM(stream.value->>'VideoRangeType'), ''),
                                  NULLIF(BTRIM(stream.value->>'VideoRange'), '')
                              ) AS val
                         {STREAM_SOURCE}
                          AND LOWER(COALESCE(stream.value->>'Type', stream.value->>'StreamType', '')) = 'video'
                   ) AS video_types
                   WHERE val IS NOT NULL"#
            )
        }
    };
    let (scope, values) = source.build(PostgresQueryBuilder);
    let sql = format!("WITH scoped AS ({scope}) {extraction}");
    // arch-guard: allow-raw-sql(PG19 LATERAL array expansion and regexp_split_to_table keep dictionary extraction in SQL)
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres, sql, values);
    fetch_values(pool, stmt).await
}

#[cfg(test)]
mod tests {
    use super::{
        ALL_VIDEO_ITEM_TYPES, EntCol, EntityScope, FacetScope, ItemQuery, PostgresQueryBuilder,
        TaxonomyKind, can_use_fast_person_taxonomy, facet_source, json_facet_source,
        prefix_sort_key_sql,
    };
    use crate::repo::items::VirtualLibraryQuery;

    #[test]
    fn inclusive_tag_predicates_stay_literal_for_generic_plans() {
        let tags = [" Family ".to_owned()];
        let scope = FacetScope {
            visible_library_ids: &[1],
            include_item_types: None,
            parent_id: None,
            recursive: false,
            policy: super::VisibilityPolicy {
                blocked_tags: Some(&tags),
                tag_blocking_mode_inclusive: true,
                ..Default::default()
            },
            entity_scope: EntityScope::All,
        };
        let (select, _) = scope
            .entities()
            .column(EntCol::Id)
            .build(PostgresQueryBuilder);
        assert!(!select.contains("catalog_entries"));
        let parent = FacetScope {
            parent_id: Some(17),
            ..scope
        };
        assert!(
            parent
                .entities()
                .column(EntCol::Id)
                .build(PostgresQueryBuilder)
                .0
                .contains("catalog_entries")
        );
        let (predicate, _) = scope.video_sql(ALL_VIDEO_ITEM_TYPES);
        for (sql, alias) in [(select, "media_entities"), (predicate, "media_items")] {
            assert!(sql.contains(&format!("jsonb_typeof({alias}.tags) = 'array'")));
            assert!(sql.contains(&format!("{alias}.tags <> '[]'::jsonb")));
            assert!(sql.contains(&format!("linlang_normalized_text_array({alias}.tags) ?| $")));
            assert!(!sql.to_lowercase().contains("family"));
        }
    }

    #[test]
    fn parentless_json_facets_query_media_entities_directly_and_preserve_binds() {
        let scope = FacetScope {
            visible_library_ids: &[1, 2],
            include_item_types: None,
            parent_id: None,
            recursive: true,
            policy: Default::default(),
            entity_scope: EntityScope::All,
        };
        let (predicate, values) = scope.video_sql(ALL_VIDEO_ITEM_TYPES);
        assert_eq!(values.len(), 9);
        assert!(!predicate.contains("media_items.parent_id"));
        assert!(!predicate.contains("media_items.series_id"));
        assert!(!predicate.contains("media_items.season_id"));
        assert!(predicate.contains("$4::bigint IS NULL"));
        let sql = json_facet_source("genres", &predicate, scope.source_table());
        assert!(sql.contains("FROM media_entities media_items"), "{sql}");
        assert!(!sql.contains("catalog_entries"), "{sql}");

        let with_parent = FacetScope {
            parent_id: Some(42),
            ..scope
        };
        let (parent_pred, parent_vals) = with_parent.video_sql(ALL_VIDEO_ITEM_TYPES);
        assert_eq!(parent_vals.len(), 9);
        assert!(parent_pred.contains("media_items.parent_id"));
        let parent_sql = facet_source(
            TaxonomyKind::Studios,
            &parent_pred,
            with_parent.source_table(),
        );
        assert!(
            parent_sql.contains("FROM catalog_entries media_items"),
            "{parent_sql}"
        );
    }

    #[test]
    fn non_pinyin_prefix_sort_key_falls_back_when_sort_name_is_blank() {
        let non_pinyin = prefix_sort_key_sql(false);
        assert_eq!(
            non_pinyin,
            "coalesce(nullif(btrim(sort_name), ''), btrim(name))"
        );
        let pinyin = prefix_sort_key_sql(true);
        assert!(pinyin.contains("nullif(btrim(sort_name), '')"));
    }

    #[test]
    fn virtual_rule_entity_scope_pushes_down_sql_semijoin() {
        let rule_query = ItemQuery {
            library_ids: Some(vec![10]),
            item_type: Some("Movie".into()),
            collapse_media_versions: true,
            virtual_rule: Some(VirtualLibraryQuery {
                min_production_year: Some(2020),
                ..Default::default()
            }),
            ..Default::default()
        };
        let scope = FacetScope {
            visible_library_ids: &[10],
            include_item_types: None,
            parent_id: None,
            recursive: true,
            policy: Default::default(),
            entity_scope: EntityScope::VirtualRule(&rule_query),
        };
        let (entities_sql, _) = scope
            .entities()
            .column(EntCol::Id)
            .build(PostgresQueryBuilder);
        assert!(entities_sql.contains(r#""media_entities"."id" IN (SELECT"#));
        assert!(entities_sql.contains("production_year"));

        let (video_pred, video_vals) = scope.video_sql(ALL_VIDEO_ITEM_TYPES);
        assert!(video_vals.len() > 9);
        assert!(video_pred.contains("media_items.id IN (SELECT"));
        assert!(video_pred.contains("$10"), "{video_pred}");
        assert!(video_pred.contains("$11"), "{video_pred}");
    }

    #[test]
    fn fast_person_taxonomy_eligibility_requires_unfiltered_video_scope() {
        assert!(can_use_fast_person_taxonomy(
            ALL_VIDEO_ITEM_TYPES,
            None,
            None,
            None,
            None,
            None,
            None,
        ));
        // Whitespace-only search and empty policy tags are equivalent to None.
        let empty_tags = vec!["   ".to_string()];
        assert!(can_use_fast_person_taxonomy(
            ALL_VIDEO_ITEM_TYPES,
            None,
            None,
            None,
            Some(&empty_tags),
            None,
            Some("   "),
        ));

        let movie_only = vec!["movie".to_string()];
        let tag = vec!["kids".to_string()];
        let entity_ids = vec![42_i64];
        assert!(!can_use_fast_person_taxonomy(
            &["Movie"],
            None,
            None,
            None,
            None,
            None,
            None,
        ));
        assert!(!can_use_fast_person_taxonomy(
            ALL_VIDEO_ITEM_TYPES,
            Some(&movie_only),
            None,
            None,
            None,
            None,
            None,
        ));
        assert!(!can_use_fast_person_taxonomy(
            ALL_VIDEO_ITEM_TYPES,
            None,
            Some(1),
            None,
            None,
            None,
            None,
        ));
        assert!(!can_use_fast_person_taxonomy(
            ALL_VIDEO_ITEM_TYPES,
            None,
            None,
            Some(13),
            None,
            None,
            None,
        ));
        assert!(!can_use_fast_person_taxonomy(
            ALL_VIDEO_ITEM_TYPES,
            None,
            None,
            None,
            Some(&tag),
            None,
            None,
        ));
        assert!(!can_use_fast_person_taxonomy(
            ALL_VIDEO_ITEM_TYPES,
            None,
            None,
            None,
            None,
            Some(&entity_ids),
            None,
        ));
        assert!(!can_use_fast_person_taxonomy(
            ALL_VIDEO_ITEM_TYPES,
            None,
            None,
            None,
            None,
            None,
            Some("tom"),
        ));
    }
}
