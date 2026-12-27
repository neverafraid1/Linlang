//! Repository for taxonomy items (genres, studios, people, official ratings).

use chrono::{DateTime, Utc};
use emby_core::error::AppResult;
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
        taxonomy_items::{Column as GenreCol, Entity as TaxonomyItems, Model as TaxonomyItem},
    },
    orm::{col_eq_any, orm_db, orm_err},
    projections::person::{fetch_person_rows_from_statement, person_select_list_sql},
    repo::{
        VisibilityPolicy, can_use_bigram_index, escape_like_substring, normalize_policy_tags,
        parent_scope_sql, positional_policy_filter, seaorm_visibility_condition, search_patterns,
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

struct FacetScope<'a> {
    visible_library_ids: &'a [i64],
    include_item_types: Option<&'a [String]>,
    parent_id: Option<i64>,
    recursive: bool,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&'a [String]>,
    policy_inclusive: bool,
    scoped_entity_ids: Option<&'a [i64]>,
}

fn video_types(types: &[&str]) -> Vec<String> {
    types.iter().map(|s| (*s).to_owned()).collect()
}

impl FacetScope<'_> {
    fn is_empty(&self) -> bool {
        self.visible_library_ids.is_empty() || self.scoped_entity_ids.is_some_and(<[i64]>::is_empty)
    }

    fn entities(&self) -> SelectStatement {
        let mut select = Query::select();
        select
            .from(MediaEntities)
            .and_where(col_eq_any(
                EntCol::LibraryId,
                self.visible_library_ids.to_vec(),
            ))
            .cond_where(seaorm_visibility_condition(
                "media_entities",
                VisibilityPolicy {
                    parental_rating_limit: self.parental_rating_limit,
                    blocked_tags: self.policy_tags,
                    tag_blocking_mode_inclusive: self.policy_inclusive,
                },
            ));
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
        if let Some(ids) = self.scoped_entity_ids {
            select.and_where(col_eq_any(EntCol::Id, ids.to_vec()));
        }
        select
    }

    // The PG18 LATERAL and CTE queries share the first nine bind positions.
    fn video_sql(&self, types: &[&str]) -> (String, Vec<Value>) {
        let alias = "media_items";
        let parent_scope = parent_scope_sql(alias, "$4", "$5");
        let (tags, policy_filter) =
            positional_policy_filter(alias, 6, self.policy_tags, self.policy_inclusive);
        let predicate = format!(
            "{alias}.type = ANY($1) \
             AND {alias}.library_id = ANY($2) \
             AND ($3::text[] IS NULL OR LOWER({alias}.type) = ANY($3)) \
             AND {parent_scope} \
             AND {policy_filter} \
             AND ($9::bigint[] IS NULL OR {alias}.id = ANY($9))"
        );
        let values = vec![
            video_types(types).into(),
            self.visible_library_ids.to_vec().into(),
            self.include_item_types.map(<[_]>::to_vec).into(),
            self.parent_id.into(),
            self.recursive.into(),
            self.parental_rating_limit.into(),
            tags.into(),
            self.policy_inclusive.into(),
            self.scoped_entity_ids.map(<[_]>::to_vec).into(),
        ];
        (predicate, values)
    }
}

fn json_facet_source(column: &'static str, scope: &str) -> String {
    format!(
        r#"SELECT BTRIM(CASE
                      WHEN jsonb_typeof(value) = 'string' THEN value #>> '{{}}'
                      WHEN jsonb_typeof(value) = 'object' THEN COALESCE(value->>'Name', value->>'name', '')
                      ELSE ''
                  END) AS taxonomy_name,
                  media_items.date_created, media_items.sort_name, media_items.name, source.ordinality
             FROM media_entities media_items
             CROSS JOIN LATERAL jsonb_array_elements(
                 CASE WHEN jsonb_typeof(media_items.{column}) = 'array'
                      THEN media_items.{column} ELSE '[]'::jsonb END
             ) WITH ORDINALITY AS source(value, ordinality)
            WHERE {scope}"#
    )
}

async fn fetch_values<T: TryGetableMany>(pool: &PgPool, stmt: Statement) -> AppResult<Vec<T>> {
    orm_db(pool)
        .query_all_raw(stmt)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_many_by_index().map_err(orm_err))
        .collect()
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
) -> AppResult<Vec<String>> {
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
) -> AppResult<Vec<String>> {
    let facets = FacetScope {
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        scoped_entity_ids,
    };
    if facets.is_empty() {
        return Ok(Vec::new());
    }
    let (scope, values) = facets.video_sql(video_item_types);
    let values_source = match kind {
        TaxonomyKind::People => format!(
            r#"SELECT BTRIM(credit.name) AS taxonomy_name,
                      media_items.sort_name, media_items.name, credit.sort_order + 1 AS ordinality
                 FROM person_credits credit
                 JOIN media_entities media_items ON media_items.id = credit.entity_id
                WHERE {scope}"#
        ),
        TaxonomyKind::Genres => json_facet_source("genres", &scope),
        TaxonomyKind::Studios => json_facet_source("studios", &scope),
    };
    let sql = format!(
        r#"WITH values_with_source AS (
               {values_source}
           )
           SELECT DISTINCT ON (LOWER(taxonomy_name)) taxonomy_name
             FROM values_with_source
            WHERE taxonomy_name <> ''
            ORDER BY LOWER(taxonomy_name), sort_name, name, ordinality"#,
    );
    // arch-guard: allow-raw-sql(DISTINCT ON selects the first credit or JSONB element by source order and ordinality)
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres, sql, values);
    fetch_values(pool, stmt).await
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
) -> AppResult<Option<(String, DateTime<Utc>)>> {
    let facets = FacetScope {
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        scoped_entity_ids,
    };
    if facets.is_empty() {
        return Ok(None);
    }
    let (scope, mut values) = facets.video_sql(video_item_types);
    values.push(requested_name.into());
    let source_sql = match kind {
        TaxonomyKind::People => format!(
            r#"SELECT taxonomy_name, date_created
              FROM (
                  (SELECT BTRIM(credit.name) AS taxonomy_name,
                          media_items.date_created,
                          media_items.sort_name,
                          media_items.name,
                          credit.sort_order
                     FROM person_credits credit
                     JOIN media_entities media_items ON media_items.id = credit.entity_id
                    WHERE {scope}
                      AND LOWER(credit.name) = LOWER(BTRIM($10))
                    ORDER BY media_items.date_created ASC, media_items.sort_name, media_items.name, credit.sort_order
                    LIMIT 1)
                  UNION ALL
                  (SELECT BTRIM(matched_person.name) AS taxonomy_name,
                          media_items.date_created,
                          media_items.sort_name,
                          media_items.name,
                          credit.sort_order
                     FROM people matched_person
                     JOIN person_credits credit ON credit.identity_key = matched_person.identity_key
                     JOIN media_entities media_items ON media_items.id = credit.entity_id
                    WHERE LOWER(matched_person.name) = LOWER(BTRIM($10))
                      AND credit.library_id = ANY($2)
                      AND {scope}
                    ORDER BY media_items.date_created ASC, media_items.sort_name, media_items.name, credit.sort_order
                    LIMIT 1)
              ) AS matches
             ORDER BY date_created ASC, sort_name, name, sort_order
             LIMIT 1"#
        ),
        TaxonomyKind::Genres | TaxonomyKind::Studios => {
            let column = if matches!(kind, TaxonomyKind::Genres) {
                "genres"
            } else {
                "studios"
            };
            let source = json_facet_source(column, &scope);
            format!(
                r#"SELECT taxonomy_name, date_created
                     FROM ({source}) AS matches
                    WHERE LOWER(taxonomy_name) = LOWER($10)
                    ORDER BY date_created ASC, sort_name, name, ordinality
                    LIMIT 1"#
            )
        }
    };
    // arch-guard: allow-raw-sql(Top-one UNION ALL probes for credit aliases or LATERAL JSONB with ordinality)
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres, source_sql, values);
    orm_db(pool)
        .query_one_raw(stmt)
        .await
        .map_err(orm_err)?
        .map(|row| row.try_get_many_by_index())
        .transpose()
        .map_err(orm_err)
}

pub async fn ensure_genre_rows(pool: &PgPool, names: &[String]) -> AppResult<Vec<GenreRow>> {
    let names: Vec<_> = names.iter().map(|name| name.trim().to_owned()).collect();
    if names.is_empty() {
        return Ok(Vec::new());
    }
    let db = orm_db(pool);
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
           ON CONFLICT (item_type, lower(name)) DO NOTHING"#,
        [names.clone().into()],
    );
    db.execute_raw(insert).await.map_err(orm_err)?;

    // Read again after conflict resolution so concurrent winners are visible, in input order.
    // arch-guard: allow-raw-sql(UNNEST WITH ORDINALITY restores duplicate input positions after the case-insensitive join)
    let select = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"SELECT item.id, item.item_type, item.name, item.created_at, item.date_modified
           FROM unnest($1::text[]) WITH ORDINALITY AS source(name, ordinality)
           JOIN taxonomy_items item
             ON item.item_type = 'Genre'
            AND lower(item.name) = lower(source.name)
           ORDER BY source.ordinality"#,
        [names.into()],
    );
    let rows = TaxonomyItems::find()
        .from_raw_sql(select)
        .all(&db)
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(Into::into).collect())
}

pub async fn get_genre_by_id(pool: &PgPool, id: i64) -> AppResult<Option<GenreRow>> {
    let row = TaxonomyItems::find_by_id(id)
        .filter(GenreCol::ItemType.eq("Genre"))
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(Into::into))
}

pub async fn get_genre_names_by_ids(pool: &PgPool, ids: &[i64]) -> AppResult<Vec<String>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    TaxonomyItems::find()
        .select_only()
        .column(GenreCol::Name)
        .filter(GenreCol::ItemType.eq("Genre"))
        .filter(col_eq_any(GenreCol::Id, ids.to_vec()))
        .into_tuple::<String>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn clear_genre_auto_primary(pool: &PgPool, id: i64) -> AppResult<()> {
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
/// Eligible queries can stream `people` via `people_ascii_sort_name_idx` and
/// check library visibility against `person_credits` without joining
/// `media_entities`.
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

/// Single-pass indexed fast path for unfiltered, library-scoped `/Persons`
/// pagination that returns canonical [`crate::repo::people::PersonRow`] records
/// directly without a second `people` query.
///
/// Streams `people` in `people_ascii_sort_name_idx` order (forward for `ASC`,
/// backward for `DESC`), probes `person_credits_identity_library_idx` via an
/// Index Only Scan, terminates as soon as `OFFSET + LIMIT` distinct names are
/// produced, and resolves each page entry to its canonical lowest-`identity_key`
/// visible `people` row via `people_name_ci_idx`.
pub async fn list_person_rows_page_fast(
    pool: &PgPool,
    visible_library_ids: &[i64],
    descending: bool,
    start: i64,
    limit: i64,
) -> AppResult<Vec<crate::repo::people::PersonRow>> {
    let start = Ord::max(start, 0);
    let limit = Ord::max(limit, 0);
    if visible_library_ids.is_empty() || limit == 0 {
        return Ok(Vec::new());
    }
    let order_dir = if descending { "DESC" } else { "ASC" };
    let person_cols = person_select_list_sql("person");
    let inner_cols = person_select_list_sql("p3");
    let sql = format!(
        r#"WITH page AS MATERIALIZED (
               SELECT DISTINCT ON (
                   translate(p.name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') COLLATE "C"
               )
                   LOWER(p.name) AS lower_name,
                   translate(p.name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') COLLATE "C" AS sort_key,
                   p.identity_key AS page_identity_key
                 FROM people p
                WHERE BTRIM(p.name) <> ''
                  AND EXISTS (
                      SELECT 1
                        FROM person_credits pc
                       WHERE pc.identity_key = p.identity_key
                         AND pc.library_id = ANY($1)
                  )
                  AND (
                      p.name !~ '[^\x00-\x7F]'
                      OR LOWER(p.name) COLLATE "C" = translate(p.name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') COLLATE "C"
                      OR NOT EXISTS (
                          SELECT 1
                            FROM people p2
                           WHERE LOWER(p2.name) = LOWER(p.name)
                             AND p2.identity_key <> p.identity_key
                             AND (
                                 LOWER(p2.name) COLLATE "C" = translate(p2.name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') COLLATE "C"
                                 OR p2.identity_key < p.identity_key
                             )
                             AND EXISTS (
                                 SELECT 1
                                   FROM person_credits pc2
                                  WHERE pc2.identity_key = p2.identity_key
                                    AND pc2.library_id = ANY($1)
                             )
                      )
                  )
                ORDER BY translate(p.name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') COLLATE "C" {order_dir},
                         p.identity_key {order_dir}
                OFFSET $2 LIMIT $3
           )
           SELECT {person_cols}
             FROM page
             CROSS JOIN LATERAL (
                 SELECT {inner_cols}
                   FROM people p3
                  WHERE LOWER(p3.name) = page.lower_name
                    AND EXISTS (
                        SELECT 1
                          FROM person_credits pc3
                         WHERE pc3.identity_key = p3.identity_key
                           AND pc3.library_id = ANY($1)
                    )
                  ORDER BY p3.identity_key ASC
                  LIMIT 1
             ) AS person
            ORDER BY page.sort_key {order_dir}, page.page_identity_key {order_dir}"#
    );
    // arch-guard: allow-raw-sql(PG18 MATERIALIZED DISTINCT ON ASCII sort page + LATERAL person row hydration)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        [
            visible_library_ids.to_vec().into(),
            start.into(),
            limit.into(),
        ],
    );
    fetch_person_rows_from_statement(&orm_db(pool), stmt).await
}

/// Indexed fast path for unfiltered, library-scoped `/Persons` name pagination.
/// Streams `people` in `people_ascii_sort_name_idx` order (forward for `ASC`,
/// backward for `DESC`), probes `person_credits_identity_library_idx` via an
/// Index Only Scan, and deduplicates case-insensitively while terminating as
/// soon as `OFFSET + LIMIT` distinct names are produced.
pub async fn list_person_page_fast(
    pool: &PgPool,
    visible_library_ids: &[i64],
    descending: bool,
    start: i64,
    limit: i64,
) -> AppResult<Vec<String>> {
    let start = Ord::max(start, 0);
    let limit = Ord::max(limit, 0);
    if visible_library_ids.is_empty() || limit == 0 {
        return Ok(Vec::new());
    }
    let order_dir = if descending { "DESC" } else { "ASC" };
    let sql = format!(
        r#"SELECT DISTINCT ON (
               translate(p.name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') COLLATE "C"
           ) BTRIM(p.name) AS taxonomy_name
             FROM people p
            WHERE BTRIM(p.name) <> ''
              AND EXISTS (
                  SELECT 1
                    FROM person_credits pc
                   WHERE pc.identity_key = p.identity_key
                     AND pc.library_id = ANY($1)
              )
              AND (
                  p.name !~ '[^\x00-\x7F]'
                  OR LOWER(p.name) COLLATE "C" = translate(p.name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') COLLATE "C"
                  OR NOT EXISTS (
                      SELECT 1
                        FROM people p2
                       WHERE LOWER(p2.name) = LOWER(p.name)
                         AND p2.identity_key <> p.identity_key
                         AND (
                             LOWER(p2.name) COLLATE "C" = translate(p2.name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') COLLATE "C"
                             OR p2.identity_key < p.identity_key
                         )
                         AND EXISTS (
                             SELECT 1
                               FROM person_credits pc2
                              WHERE pc2.identity_key = p2.identity_key
                                AND pc2.library_id = ANY($1)
                         )
                  )
              )
            ORDER BY translate(p.name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') COLLATE "C" {order_dir},
                     p.identity_key {order_dir}
            OFFSET $2 LIMIT $3"#
    );
    // arch-guard: allow-raw-sql(PG18 DISTINCT ON and C collation match people_ascii_sort_name_idx in both directions)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        [
            visible_library_ids.to_vec().into(),
            start.into(),
            limit.into(),
        ],
    );
    fetch_values(pool, stmt).await
}

/// Fast count of distinct case-insensitive visible person names across
/// `visible_library_ids`.
///
/// Reads the pre-aggregated `person_library_set_counts` (~300 rows = 2 pages)
/// whenever `person_count_dirty` is empty (`0.08 ms` cold), and transparently
/// short-circuits to the live `person_library_credits` + covering
/// `people_identity_name_cover_idx` rollup while person mutations are dirty.
pub async fn count_person_taxonomy_fast(
    pool: &PgPool,
    visible_library_ids: &[i64],
) -> AppResult<i64> {
    if visible_library_ids.is_empty() {
        return Ok(0);
    }
    // arch-guard: allow-raw-sql(PG18 CASE short-circuits the live covering-index count on a clean library-set snapshot)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"SELECT CASE
               WHEN NOT EXISTS (SELECT 1 FROM person_count_dirty LIMIT 1)
               THEN (
                   SELECT COALESCE(SUM(name_count), 0)::BIGINT
                     FROM person_library_set_counts
                    WHERE library_ids && $1
               )
               ELSE (
                   SELECT COUNT(*)::BIGINT
                     FROM (
                         SELECT DISTINCT LOWER(BTRIM(p.name)) COLLATE "C"
                           FROM (
                               SELECT DISTINCT identity_key
                                 FROM person_library_credits
                                WHERE library_id = ANY($1)
                           ) plc
                           JOIN people p ON p.identity_key = plc.identity_key
                          WHERE BTRIM(p.name) <> ''
                     ) AS distinct_names
               )
           END"#,
        [visible_library_ids.to_vec().into()],
    );
    orm_db(pool)
        .query_one_raw(stmt)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("missing taxonomy count".into())))?
        .try_get_by_index(0)
        .map_err(orm_err)
}

#[allow(clippy::too_many_arguments)]
pub async fn list_person_page(
    pool: &PgPool,
    video_item_types: &[&str],
    visible_library_ids: &[i64],
    include_item_types: Option<&[String]>,
    parent_id: Option<i64>,
    recursive: bool,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    search: Option<&str>,
    enable_chinese_search: bool,
    descending: bool,
    start: i64,
    limit: i64,
) -> AppResult<Vec<(Option<String>, i64)>> {
    list_person_page_scoped(
        pool,
        video_item_types,
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        None,
        search,
        enable_chinese_search,
        descending,
        start,
        limit,
    )
    .await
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
) -> AppResult<Vec<(Option<String>, i64)>> {
    let facets = FacetScope {
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        scoped_entity_ids,
    };
    if facets.is_empty() {
        return Ok(Vec::new());
    }
    if can_use_fast_person_taxonomy(
        video_item_types,
        include_item_types,
        parent_id,
        parental_rating_limit,
        policy_tags,
        scoped_entity_ids,
        search,
    ) {
        let names =
            list_person_page_fast(pool, visible_library_ids, descending, start, limit).await?;
        let total = count_person_taxonomy_fast(pool, visible_library_ids).await?;
        if names.is_empty() {
            return Ok(vec![(None, total)]);
        }
        return Ok(names.into_iter().map(|name| (Some(name), total)).collect());
    }
    let (scope, mut binds) = facets.video_sql(video_item_types);
    let order_dir = if descending { "DESC" } else { "ASC" };
    let search = search.map(str::trim).filter(|value| !value.is_empty());
    let (matched_people_cte, credit_source) = if let Some(term) = search {
        let patterns: Vec<_> =
            search_patterns(term, enable_chinese_search, escape_like_substring).collect();
        let use_bigram_index = can_use_bigram_index(&patterns);
        let mut predicates = Vec::new();
        for search in patterns {
            let bigram = if use_bigram_index {
                let param = binds.len() + 1;
                binds.push(search.term.into());
                format!(
                    "linlang_search_bigrams(person.search_text) \
                     @> linlang_search_bigrams(${param}) AND "
                )
            } else {
                String::new()
            };
            let comparison = if search.raw {
                "person.name ILIKE"
            } else {
                "person.search_text LIKE"
            };
            let param = binds.len() + 1;
            predicates.push(format!(
                "(person.search_text <> '' AND {bigram}{comparison} ${param} ESCAPE '\\')"
            ));
            binds.push(search.pattern.into());
        }
        (
            format!(
                "matched_people AS (SELECT person.identity_key FROM people person WHERE {}),",
                predicates.join(" OR ")
            ),
            "matched_people mp JOIN person_credits credit \
             ON credit.identity_key = mp.identity_key AND credit.library_id = ANY($2)",
        )
    } else {
        (String::new(), "person_credits credit")
    };
    let offset_param = binds.len() + 1;
    let limit_param = offset_param + 1;
    let sql = format!(
        r#"WITH {matched_people_cte} values_with_source AS (
               SELECT BTRIM(credit.name) AS taxonomy_name,
                      media_items.sort_name, media_items.name, credit.sort_order + 1 AS ordinality
                 FROM {credit_source}
                 JOIN media_entities media_items ON media_items.id = credit.entity_id
                WHERE {scope}
                  AND BTRIM(credit.name) <> ''
           ), distinct_values AS MATERIALIZED (
               SELECT DISTINCT ON (LOWER(taxonomy_name)) taxonomy_name
                 FROM values_with_source
                ORDER BY LOWER(taxonomy_name), sort_name, name, ordinality
           ), totals AS (
               SELECT COUNT(*)::BIGINT AS total FROM distinct_values
           )
           SELECT value.taxonomy_name, totals.total
             FROM totals
             LEFT JOIN LATERAL (
                 SELECT taxonomy_name
                   FROM distinct_values
                  ORDER BY translate(taxonomy_name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz') COLLATE "C" {order_dir}
                  OFFSET ${offset_param} LIMIT ${limit_param}
             ) value ON TRUE"#
    );
    binds.push(start.into());
    binds.push(limit.into());
    // arch-guard: allow-raw-sql(MATERIALIZED distinct credit names feed both the total and the LATERAL search page)
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres, sql, binds);
    fetch_values(pool, stmt).await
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
) -> AppResult<Vec<String>> {
    let facets = FacetScope {
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        scoped_entity_ids,
    };
    if facets.is_empty() {
        return Ok(Vec::new());
    }
    let mut select = facets.entities();
    select
        .distinct()
        .column(EntCol::OfficialRating)
        .and_where(EntCol::OfficialRating.is_not_null())
        .order_by(EntCol::OfficialRating, Order::Asc);
    fetch_values(pool, DbBackend::Postgres.build(&select)).await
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
) -> AppResult<Vec<String>> {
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
) -> AppResult<Vec<String>> {
    let facets = FacetScope {
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        scoped_entity_ids,
    };
    if facets.is_empty() {
        return Ok(Vec::new());
    }
    let sort_key = if use_pinyin_sort {
        "trim(coalesce(nullif(pinyin_sort_name, ''), nullif(btrim(sort_name), ''), name))"
    } else {
        "trim(coalesce(sort_name, name))"
    };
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
    fetch_values(pool, DbBackend::Postgres.build(&select)).await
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
) -> AppResult<Vec<String>> {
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
) -> AppResult<Vec<String>> {
    let facets = FacetScope {
        visible_library_ids,
        include_item_types,
        parent_id,
        recursive,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        scoped_entity_ids,
    };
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
            return fetch_values(pool, DbBackend::Postgres.build(&source)).await;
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
    // arch-guard: allow-raw-sql(PG18 LATERAL array expansion and regexp_split_to_table keep dictionary extraction in SQL)
    let stmt = Statement::from_sql_and_values(DbBackend::Postgres, sql, values);
    fetch_values(pool, stmt).await
}

#[cfg(test)]
mod tests {
    use super::{
        ALL_VIDEO_ITEM_TYPES, EntCol, FacetScope, PostgresQueryBuilder,
        can_use_fast_person_taxonomy,
    };

    #[test]
    fn inclusive_tag_predicates_stay_literal_for_generic_plans() {
        let tags = [" Family ".to_owned()];
        let scope = FacetScope {
            visible_library_ids: &[1],
            include_item_types: None,
            parent_id: None,
            recursive: false,
            parental_rating_limit: None,
            policy_tags: Some(&tags),
            policy_inclusive: true,
            scoped_entity_ids: None,
        };
        let (select, _) = scope
            .entities()
            .column(EntCol::Id)
            .build(PostgresQueryBuilder);
        let (predicate, _) = scope.video_sql(ALL_VIDEO_ITEM_TYPES);
        for (sql, alias) in [(select, "media_entities"), (predicate, "media_items")] {
            assert!(sql.contains(&format!("jsonb_typeof({alias}.tags) = 'array'")));
            assert!(sql.contains(&format!("{alias}.tags <> '[]'::jsonb")));
            assert!(sql.contains(&format!("linlang_normalized_text_array({alias}.tags) ?| $")));
            assert!(!sql.to_lowercase().contains("family"));
        }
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
