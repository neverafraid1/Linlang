//! Scrape history belongs to the canonical entity. Pending work belongs to a version.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use chrono::{DateTime, Duration, Utc};
use emby_core::error::{AppError, AppResult};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DbBackend, DerivePartialModel, EntityTrait, ExprTrait,
    FromQueryResult, JoinType, PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, RelationTrait,
    Statement, TransactionTrait,
    prelude::DateTimeWithTimeZone,
    sea_query::{Expr, LockType},
};
use sqlx::PgPool;

use crate::{
    entities::{
        libraries::{Column as LibCol, Entity as Libraries},
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions,
        metadata_scrape_queue::{
            Column as QueueCol, Entity as MetadataScrapeQueue, Model as QueueModel,
            Relation as QueueRel,
        },
    },
    models::{EntityScrapeState, ScrapeQueueItem},
    orm::{col_eq_any, col_ne_all, orm_db, orm_err},
};

pub fn sanitize_scrape_error(error: &str) -> String {
    emby_core::redaction::redact_log_text(&error.replace('\0', ""))
        .chars()
        .take(500)
        .collect()
}

fn queue_model_to_item(m: QueueModel) -> AppResult<ScrapeQueueItem> {
    let item_id = m.item_id;
    let image_paths = serde_json::from_value::<Vec<String>>(m.image_paths).map_err(|e| {
        AppError::InternalError(format!(
            "decode metadata_scrape_queue.image_paths for item_id={item_id}: {e}"
        ))
    })?;
    Ok(ScrapeQueueItem {
        item_id,
        library_id: m.library_id,
        item_type: m.item_type,
        name: m.name,
        production_year: m.production_year,
        media_path: m.media_path,
        nfo_path: m.nfo_path,
        image_paths,
        force_title_search: m.force_title_search,
        is_new: m.is_new,
        attempts: m.attempts,
        next_retry_at: m.next_retry_at.with_timezone(&Utc),
        last_error: m.last_error,
    })
}

pub(crate) async fn record_scrape_outcome_on<C: ConnectionTrait>(
    conn: &C,
    entity_id: i64,
    status: &str,
    error: Option<&str>,
    next_retry_at: Option<DateTime<Utc>>,
) -> AppResult<()> {
    let sanitized_error = error
        .filter(|_| status == "failed")
        .map(sanitize_scrape_error);
    let effective_retry = next_retry_at
        .filter(|_| status != "ok")
        .map(DateTimeWithTimeZone::from);

    MediaEntities::update_many()
        .col_expr(EntCol::ScrapeStatus, Expr::val(Some(status.to_owned())))
        .col_expr(EntCol::ScrapeError, Expr::val(sanitized_error))
        .col_expr(EntCol::ScrapeAttemptedAt, Expr::current_timestamp())
        .col_expr(EntCol::ScrapeNextRetryAt, Expr::val(effective_retry))
        .filter(EntCol::Id.eq(entity_id))
        .exec(conn)
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn record_scrape_outcome(
    pool: &PgPool,
    entity_id: i64,
    status: &str,
    error: Option<&str>,
    next_retry_at: Option<DateTime<Utc>>,
) -> AppResult<()> {
    let db = orm_db(pool);
    record_scrape_outcome_on(&db, entity_id, status, error, next_retry_at).await
}

pub async fn is_scrape_in_backoff(pool: &PgPool, entity_id: i64) -> AppResult<bool> {
    let db = orm_db(pool);
    let hit = MediaEntities::find_by_id(entity_id)
        .filter(
            Expr::col((
                EntCol::ScrapeNextRetryAt.entity_name(),
                EntCol::ScrapeNextRetryAt,
            ))
            .gt(Expr::current_timestamp()),
        )
        .select_only()
        .column(EntCol::Id)
        .into_tuple::<i64>()
        .one(&db)
        .await
        .map_err(orm_err)?;
    Ok(hit.is_some())
}

#[derive(Debug, DerivePartialModel)]
#[sea_orm(entity = "MediaEntities")]
struct EntityScrapePartial {
    id: i64,
    scrape_status: Option<String>,
    scrape_error: Option<String>,
    scrape_attempted_at: Option<DateTimeWithTimeZone>,
    scrape_next_retry_at: Option<DateTimeWithTimeZone>,
}

pub async fn get_entity_scrape_states(
    pool: &PgPool,
    entity_ids: &[i64],
) -> AppResult<HashMap<i64, EntityScrapeState>> {
    let mut states = HashMap::with_capacity(entity_ids.len());
    if entity_ids.is_empty() {
        return Ok(states);
    }
    let db = orm_db(pool);
    let rows = MediaEntities::find()
        .filter(col_eq_any(EntCol::Id, entity_ids.to_vec()))
        .into_partial_model::<EntityScrapePartial>()
        .all(&db)
        .await
        .map_err(orm_err)?;
    for row in rows {
        states.insert(
            row.id,
            EntityScrapeState {
                status: row.scrape_status,
                error: row.scrape_error,
                attempted_at: row.scrape_attempted_at.map(|dt| dt.with_timezone(&Utc)),
                next_retry_at: row.scrape_next_retry_at.map(|dt| dt.with_timezone(&Utc)),
            },
        );
    }
    Ok(states)
}

/// Only persist live versions eligible for automatic scraping. A rescan may
/// supply newer paths but must retain any retry deadline and attempt count.
pub async fn enqueue_scrape_queue_items(
    pool: &PgPool,
    items: &[ScrapeQueueItem],
) -> AppResult<u64> {
    if items.is_empty() {
        return Ok(0);
    }
    use media_versions::{Column as VerCol, Entity as MediaVersions};

    let mut candidates = BTreeMap::new();
    for item in items {
        candidates.entry(item.item_id).or_insert(item);
    }
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    // Follow library cascades and version deletion in the same order. SHARE
    // also waits for a rename's NO KEY UPDATE before reading its final path.
    let libraries: BTreeSet<_> = candidates.values().map(|item| item.library_id).collect();
    let pinned = Libraries::find()
        .select_only()
        .column(LibCol::Id)
        .filter(col_eq_any(LibCol::Id, Vec::from_iter(libraries)))
        .order_by_asc(LibCol::Id)
        .lock(LockType::KeyShare)
        .into_tuple::<i64>()
        .all(&tx)
        .await
        .map_err(orm_err)?;
    let versions = MediaVersions::find()
        .select_only()
        .columns([
            VerCol::Id,
            VerCol::LibraryId,
            VerCol::EntityId,
            VerCol::Path,
        ])
        .filter(col_eq_any(
            VerCol::Id,
            candidates.keys().copied().collect::<Vec<_>>(),
        ))
        .filter(col_eq_any(VerCol::LibraryId, pinned))
        .order_by_asc(VerCol::Id)
        .lock_shared()
        .into_tuple::<(i64, i64, i64, Option<String>)>()
        .all(&tx)
        .await
        .map_err(orm_err)?;
    let entities: Vec<_> = versions.iter().map(|v| v.2).collect();
    let eligible: HashSet<_> = MediaEntities::find()
        .select_only()
        .column(EntCol::Id)
        .filter(col_eq_any(EntCol::Id, entities))
        .filter(EntCol::IsLocked.eq(false))
        .filter(entity_not_in_backoff_condition())
        .into_tuple::<i64>()
        .all(&tx)
        .await
        .map_err(orm_err)?
        .into_iter()
        .collect();

    let mut batch = Vec::with_capacity(versions.len());
    let mut stale = Vec::new();
    for (id, library, entity, path) in versions {
        let item = candidates[&id];
        if library != item.library_id || !eligible.contains(&entity) {
            continue;
        }
        let mut item = item.clone();
        if item.media_path.is_some() && item.media_path != path {
            // The scanner captured pre-rename companions. Drop them for new
            // rows and retain the queue's already rewritten paths on conflict.
            stale.push(id);
            item.nfo_path = None;
            item.image_paths.clear();
        }
        item.media_path = path;
        batch.push(item);
    }
    if batch.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(0);
    }
    let payload = serde_json::to_value(batch)
        .map_err(|e| AppError::InternalError(format!("serialize scrape queue items: {e}")))?;
    // arch-guard: allow-raw-sql(PG18 ordered jsonb_to_recordset upsert preserves companions for stale scanner snapshots)
    let result = tx
        .execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"INSERT INTO metadata_scrape_queue AS q
                   (item_id, library_id, item_type, name, production_year, media_path,
                    nfo_path, image_paths, force_title_search, is_new)
               SELECT i.item_id, i.library_id, i.item_type, i.name, i.production_year,
                      i.media_path, i.nfo_path, i.image_paths,
                      i.force_title_search, i.is_new
               FROM jsonb_to_recordset($1::jsonb) AS i(
                   item_id bigint, library_id bigint, item_type text, name text, production_year int,
                   media_path text, nfo_path text, image_paths jsonb, force_title_search bool, is_new bool
               )
               ORDER BY i.item_id
               ON CONFLICT (item_id) DO UPDATE SET
                   name = EXCLUDED.name, item_type = EXCLUDED.item_type,
                   production_year = EXCLUDED.production_year, media_path = EXCLUDED.media_path,
                   nfo_path = CASE WHEN q.item_id = ANY($2::bigint[]) THEN q.nfo_path ELSE EXCLUDED.nfo_path END,
                   image_paths = CASE WHEN q.item_id = ANY($2::bigint[]) THEN q.image_paths ELSE EXCLUDED.image_paths END,
                   force_title_search = EXCLUDED.force_title_search OR q.force_title_search,
                   is_new = EXCLUDED.is_new OR q.is_new, updated_at = NOW()"#,
            [payload.into(), stale.into()],
        ))
        .await
        .map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok(result.rows_affected())
}

fn entity_not_in_backoff_condition() -> Condition {
    Condition::any()
        .add(EntCol::ScrapeNextRetryAt.is_null())
        .add(
            Expr::col((
                EntCol::ScrapeNextRetryAt.entity_name(),
                EntCol::ScrapeNextRetryAt,
            ))
            .lte(Expr::current_timestamp()),
        )
}

pub async fn list_due_scrape_queue_items(
    pool: &PgPool,
    limit: i64,
) -> AppResult<Vec<ScrapeQueueItem>> {
    list_due_scrapes_excluding_libraries(pool, limit, &[]).await
}

pub async fn list_due_scrapes_excluding_libraries(
    pool: &PgPool,
    limit: i64,
    busy: &[i64],
) -> AppResult<Vec<ScrapeQueueItem>> {
    let clamped = u64::try_from(limit.clamp(0, 1000)).unwrap_or(0);
    if clamped == 0 {
        return Ok(Vec::new());
    }
    let db = orm_db(pool);
    let mut query = MetadataScrapeQueue::find()
        .join(JoinType::InnerJoin, QueueRel::MediaVersions.def())
        .join(
            JoinType::InnerJoin,
            media_versions::Relation::MediaEntities2.def(),
        )
        .filter(
            Expr::col((QueueCol::NextRetryAt.entity_name(), QueueCol::NextRetryAt))
                .lte(Expr::current_timestamp()),
        )
        .filter(entity_not_in_backoff_condition());

    if !busy.is_empty() {
        query = query.filter(col_ne_all(QueueCol::LibraryId, busy.to_vec()));
    }

    let rows = query
        .order_by_asc(QueueCol::NextRetryAt)
        .order_by_asc(QueueCol::LibraryId)
        .order_by_asc(QueueCol::ItemId)
        .limit(clamped)
        .all(&db)
        .await
        .map_err(orm_err)?;
    rows.into_iter().map(queue_model_to_item).collect()
}

/// Recheck after waiting on the concurrency gate. A manual refresh may
/// already have completed the queued version or deferred its entity.
pub async fn scrape_queue_item_due(pool: &PgPool, item_id: i64) -> AppResult<bool> {
    let db = orm_db(pool);
    let hit = MetadataScrapeQueue::find_by_id(item_id)
        .join(JoinType::InnerJoin, QueueRel::MediaVersions.def())
        .join(
            JoinType::InnerJoin,
            media_versions::Relation::MediaEntities2.def(),
        )
        .filter(
            Expr::col((QueueCol::NextRetryAt.entity_name(), QueueCol::NextRetryAt))
                .lte(Expr::current_timestamp()),
        )
        .filter(entity_not_in_backoff_condition())
        .select_only()
        .column(QueueCol::ItemId)
        .into_tuple::<i64>()
        .one(&db)
        .await
        .map_err(orm_err)?;
    Ok(hit.is_some())
}

pub(crate) async fn complete_scrape_queue_item_on<C: ConnectionTrait>(
    conn: &C,
    item_id: i64,
) -> AppResult<()> {
    MetadataScrapeQueue::delete_by_id(item_id)
        .exec(conn)
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn complete_scrape_queue_item(pool: &PgPool, item_id: i64) -> AppResult<()> {
    let db = orm_db(pool);
    complete_scrape_queue_item_on(&db, item_id).await
}

pub(crate) async fn defer_scrape_queue_item_on<C: ConnectionTrait>(
    conn: &C,
    item_id: i64,
    max_attempts: i32,
    next_retry_at: DateTime<Utc>,
    error: &str,
) -> AppResult<()> {
    let next_attempts = Expr::col((QueueCol::Attempts.entity_name(), QueueCol::Attempts)).add(1);
    let deleted = MetadataScrapeQueue::delete_many()
        .filter(QueueCol::ItemId.eq(item_id))
        .filter(next_attempts.clone().gte(max_attempts))
        .exec(conn)
        .await
        .map_err(orm_err)?
        .rows_affected;
    if deleted == 0 {
        MetadataScrapeQueue::update_many()
            .col_expr(QueueCol::Attempts, next_attempts.clone())
            .col_expr(
                QueueCol::NextRetryAt,
                Expr::val(DateTimeWithTimeZone::from(next_retry_at)),
            )
            .col_expr(
                QueueCol::LastError,
                Expr::val(Some(sanitize_scrape_error(error))),
            )
            .col_expr(QueueCol::UpdatedAt, Expr::current_timestamp())
            .filter(QueueCol::ItemId.eq(item_id))
            .filter(next_attempts.lt(max_attempts))
            .exec(conn)
            .await
            .map_err(orm_err)?;
    }
    Ok(())
}

pub async fn defer_scrape_queue_item(
    pool: &PgPool,
    item_id: i64,
    max_attempts: i32,
    next_retry_at: DateTime<Utc>,
    error: &str,
) -> AppResult<()> {
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    defer_scrape_queue_item_on(&tx, item_id, max_attempts, next_retry_at, error).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

pub async fn count_pending_scrape_queue(pool: &PgPool) -> AppResult<i64> {
    let db = orm_db(pool);
    let count = MetadataScrapeQueue::find()
        .count(&db)
        .await
        .map_err(orm_err)?;
    Ok(i64::try_from(count).unwrap_or(i64::MAX))
}

#[derive(Debug, FromQueryResult)]
struct DelayRow {
    delay_secs: Option<f64>,
}

/// Returns seconds until the earliest queued scrape item becomes due according
/// to PostgreSQL's own clock, or `None` when the queue is empty.
pub async fn next_due_delay_secs(pool: &PgPool) -> AppResult<Option<f64>> {
    let db = orm_db(pool);
    // arch-guard: allow-raw-sql(PostgreSQL EXTRACT EPOCH MIN GREATEST aggregate across joined retry timestamps)
    let row = DelayRow::find_by_statement(Statement::from_string(
        DbBackend::Postgres,
        r#"SELECT EXTRACT(EPOCH FROM (
               MIN(GREATEST(q.next_retry_at, COALESCE(e.scrape_next_retry_at, q.next_retry_at)))
               - NOW()
           ))::double precision AS delay_secs
           FROM metadata_scrape_queue q
           JOIN media_versions v ON v.id = q.item_id
           JOIN media_entities e ON e.id = v.entity_id"#,
    ))
    .one(&db)
    .await
    .map_err(orm_err)?;
    Ok(row.and_then(|r| r.delay_secs))
}

pub enum ScrapeResult<'a> {
    Ok,
    NoMatch,
    Failed(&'a str),
    Locked,
}

// One initial attempt followed by up to five retries.
const MAX_ATTEMPTS: i32 = 6;

fn retry_delay(attempts: Option<i32>, previous_minutes: Option<i64>) -> Duration {
    const MINUTES: [i64; 5] = [5, 15, 60, 360, 1440];
    // Manual and catch-up attempts may have no queued version. Their last
    // failed interval still identifies the next step until an explicit reset.
    let index = match attempts {
        Some(n) => std::cmp::Ord::max(n, 0) as usize,
        None => MINUTES.partition_point(|&delay| delay <= previous_minutes.unwrap_or_default()),
    };
    Duration::minutes(MINUTES.get(index).copied().unwrap_or(1440))
}

#[derive(Debug, FromQueryResult)]
struct ScrapeTargetLock {
    entity_id: i64,
    now: DateTimeWithTimeZone,
    previous_minutes: Option<i64>,
}

/// Resolve the version again after identification or deduplication. Persist
/// history and acknowledge the job together so a crash cannot split them.
pub async fn finish_scrape_attempt(
    pool: &PgPool,
    item_id: i64,
    result: ScrapeResult<'_>,
) -> AppResult<()> {
    if matches!(result, ScrapeResult::Locked) {
        return complete_scrape_queue_item(pool, item_id).await;
    }
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    // arch-guard: allow-raw-sql(PostgreSQL FOR UPDATE OF e table-specific row lock across version-to-entity join)
    let target = ScrapeTargetLock::find_by_statement(Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT e.id AS entity_id, NOW() AS now,
                CASE WHEN e.scrape_status = 'failed' THEN
                    EXTRACT(EPOCH FROM e.scrape_next_retry_at - e.scrape_attempted_at)::bigint / 60
                END AS previous_minutes
           FROM media_versions v JOIN media_entities e ON e.id = v.entity_id
          WHERE v.id = $1 FOR UPDATE OF e",
        [item_id.into()],
    ))
    .one(&tx)
    .await
    .map_err(orm_err)?;

    let Some(target) = target else {
        return Ok(());
    };
    let now = target.now.with_timezone(&Utc);
    if let ScrapeResult::Failed(error) = result {
        let attempts = MetadataScrapeQueue::find_by_id(item_id)
            .lock_exclusive()
            .select_only()
            .column(QueueCol::Attempts)
            .into_tuple::<i32>()
            .one(&tx)
            .await
            .map_err(orm_err)?;
        let retry = now + retry_delay(attempts, target.previous_minutes);
        record_scrape_outcome_on(&tx, target.entity_id, "failed", Some(error), Some(retry)).await?;
        defer_scrape_queue_item_on(&tx, item_id, MAX_ATTEMPTS, retry, error).await?;
    } else {
        let (status, retry) = if matches!(result, ScrapeResult::NoMatch) {
            ("no_match", Some(now + Duration::hours(24)))
        } else {
            ("ok", None)
        };
        record_scrape_outcome_on(&tx, target.entity_id, status, None, retry).await?;
        complete_scrape_queue_item_on(&tx, item_id).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub enum MetadataIssue {
    Unmatched,
    NoMatch,
    Failed,
    MissingOverview,
}

impl MetadataIssue {
    pub(super) fn predicate(self) -> &'static str {
        match self {
            Self::Unmatched => {
                r#" AND NOT EXISTS (
                    SELECT FROM jsonb_each(
                        CASE WHEN jsonb_typeof(media_items.provider_ids) = 'object'
                             THEN media_items.provider_ids ELSE '{}'::jsonb END
                    ) p
                    WHERE lower(p.key) IN ('tmdb', 'tvdb', 'imdb', 'bangumi')
                      AND jsonb_typeof(p.value) IN ('number', 'string')
                      AND (p.value #>> '{}') ~ '[^[:space:]]'
                )"#
            }
            Self::NoMatch => " AND media_items.scrape_status = 'no_match'",
            Self::Failed => " AND media_items.scrape_status = 'failed'",
            Self::MissingOverview => " AND COALESCE(media_items.overview, '') !~ '[^[:space:]]'",
        }
    }
}

#[derive(Debug, FromQueryResult)]
struct ScrapeCountsRow {
    queue_count: i64,
    failed_count: i64,
    no_match_count: i64,
}

/// Counts use the same library scope as RetryFailed, independent of the page.
/// Evaluated in a single PostgreSQL SELECT so queue, failed, and no_match share one MVCC snapshot.
pub async fn scrape_counts(pool: &PgPool, library_id: Option<i64>) -> AppResult<(i64, i64, i64)> {
    use sea_orm::sea_query::{Query, QueryStatementBuilder};

    let mut queue_subquery = Query::select();
    queue_subquery
        .expr(Expr::cust("COUNT(*)"))
        .from(MetadataScrapeQueue);
    if let Some(lid) = library_id {
        queue_subquery.and_where(QueueCol::LibraryId.eq(lid));
    }

    let mut select = Query::select();
    select
        .expr_as(
            Expr::SubQuery(None, Box::new(queue_subquery.into_sub_query_statement())),
            "queue_count",
        )
        .expr_as(
            Expr::cust("COUNT(*) FILTER (WHERE scrape_status = 'failed')"),
            "failed_count",
        )
        .expr_as(
            Expr::cust("COUNT(*) FILTER (WHERE scrape_status = 'no_match')"),
            "no_match_count",
        )
        .from(MediaEntities)
        .and_where(Expr::cust(
            "scrape_status IN ('failed', 'no_match') \
             AND NOT is_locked \
             AND primary_version_id IS NOT NULL \
             AND type IN ('Movie', 'Series', 'Season', 'Episode')",
        ));
    if let Some(lid) = library_id {
        select.and_where(EntCol::LibraryId.eq(lid));
    }

    let db = orm_db(pool);
    let stmt = db.get_database_backend().build(&select);
    let row = ScrapeCountsRow::find_by_statement(stmt)
        .one(&db)
        .await
        .map_err(orm_err)?
        .unwrap_or(ScrapeCountsRow {
            queue_count: 0,
            failed_count: 0,
            no_match_count: 0,
        });
    Ok((row.queue_count, row.failed_count, row.no_match_count))
}

/// Explicit admin retries bypass backoff and start a fresh retry budget.
/// Keep any discovered local companions on an already pending version.
pub async fn retry_failed_scrapes(
    pool: &PgPool,
    library_id: Option<i64>,
    status: Option<&str>,
) -> AppResult<u64> {
    let db = orm_db(pool);
    // arch-guard: allow-raw-sql(PostgreSQL data-modifying UPDATE RETURNING CTE piped into INSERT ON CONFLICT)
    let result = db
        .execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"WITH candidates AS (
                   UPDATE media_entities SET scrape_next_retry_at = NULL
                   WHERE scrape_status IN ('failed', 'no_match') AND NOT is_locked
                     AND primary_version_id IS NOT NULL AND type IN ('Movie','Series','Season','Episode')
                     AND ($1::bigint IS NULL OR library_id = $1)
                     AND ($2::text IS NULL OR scrape_status = $2)
                   RETURNING primary_version_id, library_id, type, name, production_year
               )
               INSERT INTO metadata_scrape_queue
                   (item_id, library_id, item_type, name, production_year, media_path)
               SELECT v.id, e.library_id, e.type, e.name, e.production_year, v.path
               FROM candidates e JOIN media_versions v ON v.id = e.primary_version_id
               ORDER BY v.id
               ON CONFLICT (item_id) DO UPDATE SET
                   attempts = 0, next_retry_at = NOW(), last_error = NULL,
                   name = EXCLUDED.name, production_year = EXCLUDED.production_year,
                   media_path = EXCLUDED.media_path, updated_at = NOW()"#,
            [
                library_id.into(),
                status.map(str::to_owned).into(),
            ],
        ))
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_delays_grow_to_one_day_with_or_without_a_queue_entry() {
        let mut previous = None;
        for (attempts, minutes) in (0..).zip([5, 15, 60, 360, 1440, 1440]) {
            let expected = Duration::minutes(minutes);
            assert_eq!(retry_delay(Some(attempts), None), expected);
            assert_eq!(retry_delay(None, previous), expected);
            previous = Some(minutes);
        }
        assert_eq!(retry_delay(Some(0), previous), Duration::minutes(5));
    }

    #[test]
    fn unmatched_issue_predicate_recognizes_bangumi_provider_id() {
        assert!(MetadataIssue::Unmatched.predicate().contains("'bangumi'"));
    }
}
