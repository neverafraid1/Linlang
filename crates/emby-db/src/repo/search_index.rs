//! Chinese search token & pinyin sort key builders and batch backfill helpers.

use crate::error::DbResult;
use emby_core::chinese::{build_search_tokens, pinyin_sort_key};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbBackend, DerivePartialModel, EntityTrait, ExprTrait,
    FromQueryResult, QueryFilter, QueryOrder, QuerySelect, QueryTrait, Statement,
    sea_query::{Alias, Expr, Func},
};
use serde_json::{Value, json};
use sqlx::PgPool;

use crate::{
    entities::{collections, media_entities, people},
    orm::{orm_db, orm_err},
};

const BACKFILL_BATCH_SIZE: i64 = 500;
const SEARCH_INDEX_BACKFILL_MARKER_KEY: &str = "search_index_backfill_v1";

/// Compute `(search_text, pinyin_sort_name)` for a `media_entities` row.
pub fn entity_search_and_sort_keys(
    name: &str,
    original_title: Option<&str>,
    sort_name: Option<&str>,
    extra_data: &Value,
) -> (String, String) {
    // TV labels belong to the parent. Indexing them here bypasses its visibility policy.
    entity_keys(
        name,
        original_title,
        sort_name,
        extra_data.get("ParsedName"),
    )
}

fn entity_keys(
    name: &str,
    original_title: Option<&str>,
    sort_name: Option<&str>,
    parsed_name: Option<&Value>,
) -> (String, String) {
    let parsed_name = parsed_name.and_then(Value::as_str);
    let search_text = build_search_tokens(&[Some(name), original_title, sort_name, parsed_name]);
    let sort_key = pinyin_sort_key(name, sort_name);
    (search_text, sort_key)
}

/// Compute `search_text` for a `people` row.
pub fn person_search_text(name: &str) -> String {
    build_search_tokens(&[Some(name)])
}

/// Compute `(search_text, pinyin_sort_name)` for a `collections` row.
pub fn collection_search_and_sort_keys(name: &str) -> (String, String) {
    (
        build_search_tokens(&[Some(name)]),
        pinyin_sort_key(name, None),
    )
}

#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct SearchIndexBackfillStats {
    pub entities_updated: u64,
    pub people_updated: u64,
    pub collections_updated: u64,
}

#[derive(FromQueryResult)]
struct EntityBackfillSeed {
    id: i64,
    name: String,
    original_title: Option<String>,
    sort_name: Option<String>,
    parsed_name: Option<Value>,
}

#[derive(DerivePartialModel, FromQueryResult)]
#[sea_orm(entity = "people::Entity", from_query_result = "false")]
struct PersonBackfillSeed {
    id: i64,
    name: String,
}

#[derive(DerivePartialModel, FromQueryResult)]
#[sea_orm(entity = "collections::Entity", from_query_result = "false")]
struct CollectionBackfillSeed {
    id: i64,
    name: String,
}

fn non_blank_name(column: impl ColumnTrait) -> Expr {
    // Generic PostgreSQL plans need the literal to match people_identity_name_cover_idx.
    Func::cust(Alias::new("btrim"))
        .arg(Expr::col(column.as_column_ref()))
        .ne(Expr::Constant("".into()))
}

/// Populate `search_text` and `pinyin_sort_name` across `media_entities`,
/// `people`, and `collections` in bounded batches.
///
/// When `force_all` is `false`, only rows with empty index keys are touched,
/// making startup backfill near-instant on already-indexed databases.
pub async fn backfill_search_indexes(
    pool: &PgPool,
    force_all: bool,
) -> DbResult<SearchIndexBackfillStats> {
    let mut stats = SearchIndexBackfillStats::default();
    backfill_search_indexes_cancellable(pool, force_all, &mut stats, || false).await?;
    Ok(stats)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackfillStatus {
    Complete,
    Cancelled,
}

/// Each UPDATE commits independently. The caller retains the counts even on
/// cancellation, a later statement failure, or a lost marker acknowledgement.
pub async fn backfill_search_indexes_cancellable(
    pool: &PgPool,
    force_all: bool,
    stats: &mut SearchIndexBackfillStats,
    cancelled: impl Fn() -> bool,
) -> DbResult<BackfillStatus> {
    if cancelled() {
        return Ok(BackfillStatus::Cancelled);
    }
    if !force_all
        && crate::repo::settings::get(pool, SEARCH_INDEX_BACKFILL_MARKER_KEY)
            .await?
            .as_deref()
            == Some("done")
    {
        return Ok(BackfillStatus::Complete);
    }

    let db = orm_db(pool);

    // 1. media_entities
    let mut last_entity_id: Option<i64> = None;
    loop {
        if cancelled() {
            return Ok(BackfillStatus::Cancelled);
        }
        use media_entities::Column;
        let mut query = media_entities::Entity::find()
            .apply_if(last_entity_id, |q, id| q.filter(Column::Id.gt(id)));
        if !force_all {
            query = query
                .filter(non_blank_name(Column::Name))
                .filter(Column::PinyinSortName.eq("").or(Column::SearchText.eq("")));
        }
        let rows = query
            .select_only()
            .columns([
                Column::Id,
                Column::Name,
                Column::OriginalTitle,
                Column::SortName,
            ])
            .column_as(Expr::cust("extra_data -> 'ParsedName'"), "parsed_name")
            .order_by_asc(Column::Id)
            .limit(BACKFILL_BATCH_SIZE as u64)
            .into_model::<EntityBackfillSeed>()
            .all(&db)
            .await
            .map_err(orm_err)?;
        if rows.is_empty() {
            break;
        }
        last_entity_id = rows.last().map(|row| row.id);

        let mut ids = Vec::with_capacity(rows.len());
        let mut search_texts = Vec::with_capacity(rows.len());
        let mut sort_names = Vec::with_capacity(rows.len());
        let mut src_names = Vec::with_capacity(rows.len());
        let mut sources = Vec::with_capacity(rows.len());
        for row in rows {
            let (search_text, sort_key) = entity_keys(
                &row.name,
                row.original_title.as_deref(),
                row.sort_name.as_deref(),
                row.parsed_name.as_ref(),
            );
            ids.push(row.id);
            search_texts.push(search_text);
            sort_names.push(sort_key);
            src_names.push(row.name);
            // The text[] binder requires Vec<String>. A JSONB source snapshot
            // preserves nullable titles and the JSON types of the search inputs.
            sources.push(json!({
                "original_title": row.original_title,
                "sort_name": row.sort_name,
                "ParsedName": row.parsed_name,
            }));
        }

        // Optimistic concurrency guard: only commit derived keys if the source
        // title columns have not changed since this batch was read (so a
        // concurrent scrape or rename can never be overwritten by stale keys).
        // arch-guard: allow-raw-sql(PG19 UPDATE FROM UNNEST batch backfill with optimistic source guards)
        let stmt = Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"UPDATE media_entities AS target
               SET search_text = updates.search_text,
                   pinyin_sort_name = updates.pinyin_sort_name
               FROM UNNEST($1::bigint[], $2::text[], $3::text[], $4::text[], $5::jsonb[])
                    AS updates(id, search_text, pinyin_sort_name, src_name, src)
               WHERE target.id = updates.id
                 AND target.name = updates.src_name
                 AND target.original_title IS NOT DISTINCT FROM (updates.src ->> 'original_title')
                 AND target.sort_name IS NOT DISTINCT FROM (updates.src ->> 'sort_name')
                 AND COALESCE(target.extra_data -> 'ParsedName', 'null'::jsonb) = (updates.src -> 'ParsedName')
                 AND ($6::boolean OR target.pinyin_sort_name = '' OR target.search_text = '')
                 AND (
                     target.search_text IS DISTINCT FROM updates.search_text
                     OR target.pinyin_sort_name IS DISTINCT FROM updates.pinyin_sort_name
                 )"#,
            [
                ids.into(),
                search_texts.into(),
                sort_names.into(),
                src_names.into(),
                sources.into(),
                force_all.into(),
            ],
        );
        if cancelled() {
            return Ok(BackfillStatus::Cancelled);
        }
        let affected = db.execute_raw(stmt).await.map_err(orm_err)?.rows_affected();
        stats.entities_updated += affected;
    }

    // 2. people
    let mut last_person_id: Option<i64> = None;
    loop {
        if cancelled() {
            return Ok(BackfillStatus::Cancelled);
        }
        use people::Column;
        let mut query =
            people::Entity::find().apply_if(last_person_id, |q, id| q.filter(Column::Id.gt(id)));
        if !force_all {
            query = query
                .filter(non_blank_name(Column::Name))
                .filter(Column::SearchText.eq(""));
        }
        let rows = query
            .order_by_asc(Column::Id)
            .limit(BACKFILL_BATCH_SIZE as u64)
            .into_partial_model::<PersonBackfillSeed>()
            .all(&db)
            .await
            .map_err(orm_err)?;
        if rows.is_empty() {
            break;
        }
        last_person_id = rows.last().map(|row| row.id);

        let mut ids = Vec::with_capacity(rows.len());
        let mut search_texts = Vec::with_capacity(rows.len());
        let mut src_names = Vec::with_capacity(rows.len());
        for row in rows {
            let search_text = person_search_text(&row.name);
            ids.push(row.id);
            search_texts.push(search_text);
            src_names.push(row.name);
        }

        // arch-guard: allow-raw-sql(PG19 UPDATE FROM UNNEST batch backfill with optimistic source guards)
        let stmt = Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"UPDATE people AS target
               SET search_text = updates.search_text
               FROM UNNEST($1::bigint[], $2::text[], $3::text[])
                    AS updates(id, search_text, src_name)
               WHERE target.id = updates.id
                 AND target.name = updates.src_name
                 AND ($4::boolean OR target.search_text = '')
                 AND target.search_text IS DISTINCT FROM updates.search_text"#,
            [
                ids.into(),
                search_texts.into(),
                src_names.into(),
                force_all.into(),
            ],
        );
        if cancelled() {
            return Ok(BackfillStatus::Cancelled);
        }
        let affected = db.execute_raw(stmt).await.map_err(orm_err)?.rows_affected();
        stats.people_updated += affected;
    }

    // 3. collections
    let mut last_collection_id: Option<i64> = None;
    loop {
        if cancelled() {
            return Ok(BackfillStatus::Cancelled);
        }
        use collections::Column;
        let mut query = collections::Entity::find()
            .apply_if(last_collection_id, |q, id| q.filter(Column::Id.gt(id)));
        if !force_all {
            query = query
                .filter(non_blank_name(Column::Name))
                .filter(Column::PinyinSortName.eq("").or(Column::SearchText.eq("")));
        }
        let rows = query
            .order_by_asc(Column::Id)
            .limit(BACKFILL_BATCH_SIZE as u64)
            .into_partial_model::<CollectionBackfillSeed>()
            .all(&db)
            .await
            .map_err(orm_err)?;
        if rows.is_empty() {
            break;
        }
        last_collection_id = rows.last().map(|row| row.id);

        let mut ids = Vec::with_capacity(rows.len());
        let mut search_texts = Vec::with_capacity(rows.len());
        let mut sort_names = Vec::with_capacity(rows.len());
        let mut src_names = Vec::with_capacity(rows.len());
        for row in rows {
            let (search_text, sort_key) = collection_search_and_sort_keys(&row.name);
            ids.push(row.id);
            search_texts.push(search_text);
            sort_names.push(sort_key);
            src_names.push(row.name);
        }

        // arch-guard: allow-raw-sql(PG19 UPDATE FROM UNNEST batch backfill with optimistic source guards)
        let stmt = Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"UPDATE collections AS target
               SET search_text = updates.search_text,
                   pinyin_sort_name = updates.pinyin_sort_name
               FROM UNNEST($1::bigint[], $2::text[], $3::text[], $4::text[])
                    AS updates(id, search_text, pinyin_sort_name, src_name)
               WHERE target.id = updates.id
                 AND target.name = updates.src_name
                 AND ($5::boolean OR target.pinyin_sort_name = '' OR target.search_text = '')
                 AND (
                     target.search_text IS DISTINCT FROM updates.search_text
                     OR target.pinyin_sort_name IS DISTINCT FROM updates.pinyin_sort_name
                 )"#,
            [
                ids.into(),
                search_texts.into(),
                sort_names.into(),
                src_names.into(),
                force_all.into(),
            ],
        );
        if cancelled() {
            return Ok(BackfillStatus::Cancelled);
        }
        let affected = db.execute_raw(stmt).await.map_err(orm_err)?.rows_affected();
        stats.collections_updated += affected;
    }

    if cancelled() {
        return Ok(BackfillStatus::Cancelled);
    }
    crate::repo::settings::set(pool, SEARCH_INDEX_BACKFILL_MARKER_KEY, "done").await?;
    Ok(BackfillStatus::Complete)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelled_backfill_preserves_counts_and_skips_all_database_io() -> DbResult<()> {
        let pool = PgPool::connect_lazy("postgres://localhost:1/unused_test")?;
        pool.close().await;
        let mut stats = SearchIndexBackfillStats {
            entities_updated: 3,
            ..Default::default()
        };
        for force_all in [false, true] {
            let outcome =
                backfill_search_indexes_cancellable(&pool, force_all, &mut stats, || true).await?;
            assert_eq!(outcome, BackfillStatus::Cancelled);
            assert_eq!(stats.entities_updated, 3);
        }
        Ok(())
    }

    #[test]
    fn people_backfill_keeps_partial_index_predicate_literal() {
        let sql = people::Entity::find()
            .filter(non_blank_name(people::Column::Name))
            .into_partial_model::<PersonBackfillSeed>()
            .into_statement(DbBackend::Postgres)
            .sql;

        assert!(sql.contains(r#"btrim("people"."name") <> ''"#), "{sql}");
    }
}
