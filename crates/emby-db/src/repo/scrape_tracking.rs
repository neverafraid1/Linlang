//! Scrape history belongs to the canonical entity. Pending work belongs to a version.

use std::collections::{BTreeMap, HashMap};

use crate::error::{DbError, DbResult};
use chrono::{DateTime, Duration, Utc};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DbBackend, DerivePartialModel, EntityTrait, ExprTrait,
    FromQueryResult, JoinType, PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, RelationTrait,
    SelectExt, Statement, TransactionTrait,
    prelude::DateTimeWithTimeZone,
    sea_query::{Expr, LockType, Query, QueryStatementBuilder},
};
use sqlx::PgPool;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{self, Column as VerCol, Entity as MediaVersions},
        metadata_scrape_queue::{
            Column as QueueCol, Entity as MetadataScrapeQueue, Model as QueueModel,
            Relation as QueueRel,
        },
    },
    models::{EntityScrapeState, ScrapeQueueItem},
    orm::{
        col_eq_any, col_in_scope, col_ne_all, fetch_optional, fetch_optional_value, fetch_values,
        orm_db, orm_err,
    },
    repo::locks::pin_libraries_ordered,
};

pub fn sanitize_scrape_error(error: &str) -> String {
    emby_core::redaction::redact_log_text(&error.replace('\0', ""))
        .chars()
        .take(500)
        .collect()
}

#[derive(FromQueryResult)]
struct PendingVersion {
    #[sea_orm(nested)]
    job: QueueModel,
    library_id: i64,
    version_path: Option<String>,
}

fn queue_model_to_item(row: PendingVersion) -> DbResult<ScrapeQueueItem> {
    let m = row.job;
    let item_id = m.version_id;
    let image_paths = serde_json::from_value::<Vec<String>>(m.image_paths).map_err(|e| {
        DbError::InternalError(format!(
            "decode metadata_scrape_queue.image_paths for item_id={item_id}: {e}"
        ))
    })?;
    let replace_local_image_paths = serde_json::from_value::<Vec<String>>(m.replace_image_paths)
        .map_err(|e| {
            DbError::InternalError(format!(
                "decode metadata_scrape_queue.replace_image_paths for item_id={item_id}: {e}"
            ))
        })?;
    Ok(ScrapeQueueItem {
        item_id,
        library_id: row.library_id,
        item_type: m.observed_type,
        name: m.name,
        production_year: m.production_year,
        media_path: m.media_path,
        observed_version_path: row.version_path,
        nfo_path: m.nfo_path,
        image_paths,
        replace_local_image_paths,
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
) -> DbResult<()> {
    let sanitized_error = error
        .filter(|_| matches!(status, "failed" | "needs_confirmation"))
        .map(sanitize_scrape_error);
    let effective_retry = next_retry_at
        .filter(|_| matches!(status, "failed" | "no_match"))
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
) -> DbResult<()> {
    let db = orm_db(pool);
    record_scrape_outcome_on(&db, entity_id, status, error, next_retry_at).await
}

fn can_catch_up_query(version_id: i64) -> sea_orm::Select<MediaVersions> {
    MediaVersions::find_by_id(version_id)
        .join(
            JoinType::InnerJoin,
            media_versions::Relation::MediaEntities.def(),
        )
        .filter(EntCol::IsLocked.eq(false))
        .filter(scrape_due_condition())
        .filter(Expr::cust(
            "NOT EXISTS ( \
                 SELECT 1 FROM metadata_scrape_queue q \
                 JOIN media_versions qv ON qv.id = q.version_id \
                 WHERE qv.entity_id = media_entities.id \
                   AND q.observed_type = media_entities.type \
             )",
        ))
}

/// Check the version's current owner, lock state, pending scan queue, and
/// retry window in the same snapshot.
pub async fn can_catch_up(pool: &PgPool, version_id: i64) -> DbResult<bool> {
    can_catch_up_query(version_id)
        .exists(&orm_db(pool))
        .await
        .map_err(orm_err)
}

query_result! {
    pub struct ScrapeTarget {
        pub entity_id: i64,
        pub library_id: i64,
        pub item_type: String,
        pub is_locked: bool,
        pub scrape_status: Option<String>,
    }
    #[derive(FromQueryResult)]
    struct ScrapeTargetRow;
}

/// A provider match may rebind a version. Resolve its current owner at
/// intake and again before dispatch without loading the catalog entry.
pub async fn scrape_target(pool: &PgPool, version_id: i64) -> DbResult<Option<ScrapeTarget>> {
    MediaEntities::find()
        .select_only()
        .column_as(EntCol::Id, "entity_id")
        .column_as(EntCol::Type, "item_type")
        .columns([EntCol::LibraryId, EntCol::IsLocked, EntCol::ScrapeStatus])
        .join(
            JoinType::InnerJoin,
            media_versions::Relation::MediaEntities.def().rev(),
        )
        .filter(VerCol::Id.eq(version_id))
        .into_model::<ScrapeTargetRow>()
        .one(&orm_db(pool))
        .await
        .map(|row| row.map(Into::into))
        .map_err(orm_err)
}

#[derive(Debug, DerivePartialModel)]
#[sea_orm(entity = "MediaEntities")]
struct EntityScrapePartial {
    id: i64,
    scrape_status: Option<String>,
    scrape_error: Option<String>,
    scrape_attempted_at: Option<DateTime<Utc>>,
    scrape_next_retry_at: Option<DateTime<Utc>>,
}

pub async fn get_entity_scrape_states(
    pool: &PgPool,
    entity_ids: &[i64],
) -> DbResult<HashMap<i64, EntityScrapeState>> {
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
                attempted_at: row.scrape_attempted_at,
                next_retry_at: row.scrape_next_retry_at,
            },
        );
    }
    Ok(states)
}

/// Only persist live versions eligible for automatic scraping. A rescan may
/// supply newer paths but must retain any retry deadline and attempt count.
pub async fn enqueue_scrape_queue_items(pool: &PgPool, items: &[ScrapeQueueItem]) -> DbResult<u64> {
    Ok(enqueue_scan_scrapes(pool, items).await?.0)
}

/// Report backoff separately from deletion, a changed path or a lock. A watcher
/// can apply edits to those live versions without spending a provider retry.
pub async fn enqueue_scan_scrapes<'a>(
    pool: &PgPool,
    items: &'a [ScrapeQueueItem],
) -> DbResult<(u64, Vec<&'a ScrapeQueueItem>)> {
    if items.is_empty() {
        return Ok((0, Vec::new()));
    }

    let mut candidates = BTreeMap::new();
    for item in items {
        candidates.entry(item.item_id).or_insert(item);
    }
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    // Follow library cascades and version deletion in the same order. SHARE
    // also waits for a rename's NO KEY UPDATE before reading its final path.
    let libraries: Vec<_> = candidates.values().map(|item| item.library_id).collect();
    let pinned = pin_libraries_ordered(&tx, &libraries).await?;
    let ids = candidates
        .iter()
        .filter_map(|(&id, item)| pinned.contains(&item.library_id).then_some(id))
        .collect::<Vec<_>>();
    let versions = super::items::lock_version_owners(&tx, &ids).await?;
    let can_scrape: Expr = Expr::case(scrape_due_condition(), true)
        .finally(false)
        .into();
    let unlocked: HashMap<_, _> = MediaEntities::find()
        .select_only()
        .columns([EntCol::Id, EntCol::Type])
        .column_as(can_scrape, "can_scrape")
        .filter(col_in_scope(
            EntCol::Id,
            versions.iter().map(|v| v.entity_id),
        ))
        .filter(EntCol::IsLocked.eq(false))
        .into_tuple::<(i64, String, bool)>()
        .all(&tx)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|(id, kind, ready)| (id, (kind, ready)))
        .collect();

    let mut deferred = Vec::new();
    let mut batch = Vec::with_capacity(versions.len());
    let mut stale = Vec::new();
    for version in versions {
        let id = version.id;
        let path = version.path;
        let is_synthetic = version.is_synthetic;
        let item = candidates[&id];
        let Some((kind, ready)) = unlocked.get(&version.entity_id) else {
            continue;
        };
        if version.library_id != item.library_id || kind != &item.item_type {
            continue;
        }
        // Only physical items can use the discovery path as a fallback snapshot.
        let expected_version_path = item.observed_version_path.as_ref().or((!is_synthetic)
            .then_some(&item.media_path)
            .and_then(|p| p.as_ref()));
        let moved = expected_version_path.is_some_and(|exp| Some(exp.as_str()) != path.as_deref());
        if !ready {
            if !moved {
                deferred.push(item);
            }
            continue;
        }
        let mut item = item.clone();
        if moved {
            // The scanner captured pre-rename companions. Drop them for new
            // rows and retain the queue's already rewritten paths on conflict.
            stale.push(id);
            item.media_path = path;
            item.nfo_path = None;
            item.image_paths.clear();
            item.replace_local_image_paths.clear();
        } else if is_synthetic {
            // An unchanged primary folder can coexist with a secondary folder's assets.
            item.media_path = item.media_path.or(path);
        } else {
            item.media_path = path;
        }
        batch.push(item);
    }
    if batch.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok((0, deferred));
    }
    // Report eligible versions even if a pending job already has exactly
    // this payload. A replay after a partial enqueue must not rewrite it.
    let accepted = batch.len() as u64;
    let payload = serde_json::to_value(batch)
        .map_err(|e| DbError::InternalError(format!("serialize scrape queue items: {e}")))?;
    // arch-guard: allow-raw-sql(PG19 ordered jsonb_to_recordset upsert preserves companions and merges replacement paths)
    tx.execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"INSERT INTO metadata_scrape_queue AS q
                   (version_id, observed_type, name, production_year, media_path,
                    nfo_path, image_paths, replace_image_paths, force_title_search, is_new)
               SELECT i.item_id, i.item_type, i.name, i.production_year,
                      i.media_path, i.nfo_path, i.image_paths,
                      COALESCE(i.replace_local_image_paths, '[]'::jsonb),
                      i.force_title_search, i.is_new
               FROM jsonb_to_recordset($1::jsonb) AS i(
                   item_id bigint, item_type text, name text, production_year int,
                   media_path text, nfo_path text, image_paths jsonb,
                   replace_local_image_paths jsonb, force_title_search bool, is_new bool
               )
               ORDER BY i.item_id
               ON CONFLICT (version_id) DO UPDATE SET
                   name = EXCLUDED.name, observed_type = EXCLUDED.observed_type,
                   production_year = EXCLUDED.production_year,
                   media_path = CASE WHEN q.version_id = ANY($2::bigint[]) THEN COALESCE(q.media_path, EXCLUDED.media_path) ELSE EXCLUDED.media_path END,
                   nfo_path = CASE WHEN q.version_id = ANY($2::bigint[]) THEN q.nfo_path ELSE EXCLUDED.nfo_path END,
                   image_paths = CASE WHEN q.version_id = ANY($2::bigint[]) THEN q.image_paths ELSE EXCLUDED.image_paths END,
                   replace_image_paths = CASE
                       WHEN q.version_id = ANY($2::bigint[]) THEN q.replace_image_paths
                       WHEN EXCLUDED.replace_image_paths = '[]'::jsonb THEN q.replace_image_paths
                       WHEN q.replace_image_paths = '[]'::jsonb THEN EXCLUDED.replace_image_paths
                       ELSE COALESCE((
                           SELECT jsonb_agg(val ORDER BY src, ord)
                           FROM (
                               SELECT DISTINCT ON (val) val, src, ord
                               FROM (
                                   SELECT val, 0 AS src, ord
                                   FROM jsonb_array_elements_text(q.replace_image_paths) WITH ORDINALITY AS a(val, ord)
                                   UNION ALL
                                   SELECT val, 1 AS src, ord
                                   FROM jsonb_array_elements_text(EXCLUDED.replace_image_paths) WITH ORDINALITY AS b(val, ord)
                               ) merged
                               ORDER BY val, src, ord
                           ) deduped
                       ), '[]'::jsonb)
                   END,
                   force_title_search = EXCLUDED.force_title_search OR q.force_title_search,
                   is_new = EXCLUDED.is_new OR q.is_new, updated_at = NOW()
               WHERE (q.name, q.observed_type, q.production_year) IS DISTINCT FROM
                     (EXCLUDED.name, EXCLUDED.observed_type, EXCLUDED.production_year)
                  OR (EXCLUDED.force_title_search AND NOT q.force_title_search)
                  OR (EXCLUDED.is_new AND NOT q.is_new)
                  OR (NOT (q.version_id = ANY($2::bigint[]))
                      AND NOT (q.replace_image_paths @> EXCLUDED.replace_image_paths))
                  OR CASE WHEN q.version_id = ANY($2::bigint[])
                          THEN q.media_path IS NULL AND EXCLUDED.media_path IS NOT NULL
                          ELSE (q.media_path, q.nfo_path, q.image_paths) IS DISTINCT FROM
                               (EXCLUDED.media_path, EXCLUDED.nfo_path, EXCLUDED.image_paths)
                     END"#,
            [payload.into(), stale.into()],
        ))
        .await
        .map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok((accepted, deferred))
}

// A tie requires manual identification. Other failures with no deadline
// are terminal until an explicit retry.
// The queue, rescans and catch-up jobs must all respect this distinction.
fn automatic_retry_allowed() -> Condition {
    Condition::any()
        .add(Expr::col((MediaEntities, EntCol::ScrapeStatus)).is_null())
        .add(Expr::col((MediaEntities, EntCol::ScrapeStatus)).is_in(["ok", "no_match"]))
        .add(
            Condition::all()
                .add(Expr::col((MediaEntities, EntCol::ScrapeStatus)).eq("failed"))
                .add(Expr::col((MediaEntities, EntCol::ScrapeNextRetryAt)).is_not_null()),
        )
}

fn scrape_due_condition() -> Condition {
    Condition::all().add(automatic_retry_allowed()).add(
        Condition::any()
            .add(Expr::col((MediaEntities, EntCol::ScrapeNextRetryAt)).is_null())
            .add(
                Expr::col((MediaEntities, EntCol::ScrapeNextRetryAt))
                    .lte(Expr::current_timestamp()),
            ),
    )
}

const SCRAPE_TYPE_PRIORITY_SQL: &str = "\
    CASE metadata_scrape_queue.observed_type \
        WHEN 'Series' THEN 0 \
        WHEN 'Season' THEN 1 \
        WHEN 'Episode' THEN 2 \
        ELSE 3 \
    END";

/// Defer a queued `Season`/`Episode` behind its parent `Series` queue row ONLY
/// when the child lacks its own direct trusted provider ID AND the parent
/// `Series` is actionable (unlocked, automatically retryable, and still lacks
/// a trusted provider ID). Locked, terminal, or already-identified parents
/// never starve children.
const PARENT_SERIES_DEPENDENCY_SQL: &str = "\
    NOT ( \
        media_entities.type IN ('Season', 'Episode') \
        AND NOT EXISTS ( \
            SELECT 1 FROM media_entity_provider_ids cp \
            WHERE cp.entity_id = media_entities.id \
              AND cp.provider IN ('tmdb', 'tvdb', 'imdb', 'bangumi') \
        ) \
        AND EXISTS ( \
            SELECT 1 \
            FROM media_entities ps \
            JOIN media_versions pv ON pv.entity_id = ps.id \
            JOIN metadata_scrape_queue pq ON pq.version_id = pv.id \
            WHERE ps.type = 'Series' \
              AND pq.observed_type = 'Series' \
              AND ps.id = CASE media_entities.tv_parent_type \
                  WHEN 'Series' THEN media_entities.tv_parent_id \
                  WHEN 'Season' THEN ( \
                      SELECT s.tv_parent_id \
                      FROM media_entities s \
                      WHERE s.id = media_entities.tv_parent_id \
                        AND s.tv_parent_type = 'Series' \
                  ) \
                  ELSE NULL \
              END \
              AND NOT ps.is_locked \
              AND ( \
                  ps.scrape_status IS NULL \
                  OR ps.scrape_status IN ('ok', 'no_match') \
                  OR (ps.scrape_status = 'failed' AND ps.scrape_next_retry_at IS NOT NULL) \
              ) \
              AND NOT EXISTS ( \
                  SELECT 1 FROM media_entity_provider_ids pp \
                  WHERE pp.entity_id = ps.id \
                    AND pp.provider IN ('tmdb', 'tvdb', 'imdb', 'bangumi') \
              ) \
        ) \
    )";

pub async fn list_due_scrape_queue_items(
    pool: &PgPool,
    limit: i64,
) -> DbResult<Vec<ScrapeQueueItem>> {
    list_due_scrapes_excluding_libraries(pool, limit, &[]).await
}

pub async fn list_due_scrapes_excluding_libraries(
    pool: &PgPool,
    limit: i64,
    busy: &[i64],
) -> DbResult<Vec<ScrapeQueueItem>> {
    let clamped = u64::try_from(limit.clamp(0, 1000)).unwrap_or(0);
    if clamped == 0 {
        return Ok(Vec::new());
    }
    let db = orm_db(pool);
    let mut query = due_scrapes();
    if !busy.is_empty() {
        query = query.filter(col_ne_all(VerCol::LibraryId, busy.to_vec()));
    }

    let rows = query
        .order_by_asc(Expr::cust(SCRAPE_TYPE_PRIORITY_SQL))
        .order_by_asc(QueueCol::NextRetryAt)
        .order_by_asc(VerCol::LibraryId)
        .order_by_asc(QueueCol::VersionId)
        .limit(clamped)
        .into_model::<PendingVersion>()
        .all(&db)
        .await
        .map_err(orm_err)?;
    rows.into_iter().map(queue_model_to_item).collect()
}

fn due_scrapes() -> sea_orm::Select<MetadataScrapeQueue> {
    MetadataScrapeQueue::find()
        .join(JoinType::InnerJoin, QueueRel::MediaVersions.def())
        .join(
            JoinType::InnerJoin,
            media_versions::Relation::MediaEntities.def(),
        )
        .filter(
            Expr::col((QueueCol::NextRetryAt.entity_name(), QueueCol::NextRetryAt))
                .lte(Expr::current_timestamp()),
        )
        .filter(EntCol::IsLocked.eq(false))
        .filter(
            Expr::col((MediaEntities, EntCol::Type))
                .equals((MetadataScrapeQueue, QueueCol::ObservedType)),
        )
        .filter(scrape_due_condition())
        .filter(Expr::cust(PARENT_SERIES_DEPENDENCY_SQL))
        .column(VerCol::LibraryId)
        .column_as(VerCol::Path, "version_path")
}

/// A page read before waiting for a library or version may have obsolete
/// paths or options. Read the actual work and eligibility in one statement.
pub async fn due_scrape_queue_item(
    pool: &PgPool,
    item_id: i64,
) -> DbResult<Option<ScrapeQueueItem>> {
    due_scrapes()
        .filter(QueueCol::VersionId.eq(item_id))
        .into_model::<PendingVersion>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?
        .map(queue_model_to_item)
        .transpose()
}

pub async fn scrape_queue_item_due(pool: &PgPool, item_id: i64) -> DbResult<bool> {
    Ok(due_scrape_queue_item(pool, item_id).await?.is_some())
}

pub(crate) async fn complete_scrape_queue_item_on<C: ConnectionTrait>(
    conn: &C,
    item_id: i64,
) -> DbResult<()> {
    MetadataScrapeQueue::delete_by_id(item_id)
        .exec(conn)
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn complete_scrape_queue_item(pool: &PgPool, item_id: i64) -> DbResult<()> {
    let db = orm_db(pool);
    complete_scrape_queue_item_on(&db, item_id).await
}

pub async fn count_pending_scrape_queue(pool: &PgPool) -> DbResult<i64> {
    let db = orm_db(pool);
    let count = MetadataScrapeQueue::find()
        .count(&db)
        .await
        .map_err(orm_err)?;
    Ok(i64::try_from(count).unwrap_or(i64::MAX))
}

/// Returns seconds until the earliest queued scrape item becomes due according
/// to PostgreSQL's own clock, or `None` when the queue is empty.
pub async fn next_due_delay_secs(pool: &PgPool) -> DbResult<Option<f64>> {
    // PostgreSQL GREATEST ignores a NULL entity deadline.
    let select = Query::select()
        .expr(Expr::cust(
            "EXTRACT(EPOCH FROM (MIN(GREATEST(metadata_scrape_queue.next_retry_at, \
             media_entities.scrape_next_retry_at)) - NOW()))::double precision",
        ))
        .from(MetadataScrapeQueue)
        .inner_join(
            MediaVersions,
            Expr::col((MediaVersions, VerCol::Id))
                .equals((MetadataScrapeQueue, QueueCol::VersionId)),
        )
        .inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(EntCol::IsLocked.eq(false))
        .and_where(
            Expr::col((MediaEntities, EntCol::Type))
                .equals((MetadataScrapeQueue, QueueCol::ObservedType)),
        )
        .cond_where(automatic_retry_allowed())
        .and_where(Expr::cust(PARENT_SERIES_DEPENDENCY_SQL))
        .take();
    Ok(fetch_optional_value::<Option<f64>>(&orm_db(pool), &select)
        .await?
        .flatten())
}

pub enum ScrapeResult<'a> {
    Ok,
    NoMatch,
    NeedsConfirmation(&'a str),
    RetryableFailure(&'a str),
    PermanentFailure(&'a str),
    Locked,
}

// One initial attempt followed by at most one retry per interval.
// Exhaustion must close the entity AND remove the pending version.
fn retry_delay(attempts: Option<i32>, previous_minutes: Option<i64>) -> Option<Duration> {
    const MINUTES: [i64; 5] = [5, 15, 60, 360, 1440];
    // Manual and catch-up attempts may have no queued version. Their last
    // failed interval still identifies the next step until an explicit reset.
    let index = match attempts {
        Some(n) => std::cmp::Ord::max(n, 0) as usize,
        None => MINUTES.partition_point(|&delay| delay <= previous_minutes.unwrap_or_default()),
    };
    MINUTES.get(index).copied().map(Duration::minutes)
}

#[derive(Debug, FromQueryResult)]
struct ScrapeTargetLock {
    entity_id: i64,
    now: DateTime<Utc>,
    previous_minutes: Option<i64>,
}

/// Resolve the version again after identification or deduplication. Persist
/// history and acknowledge the job together so a crash cannot split them.
pub async fn finish_scrape_attempt(
    pool: &PgPool,
    item_id: i64,
    result: ScrapeResult<'_>,
) -> DbResult<()> {
    finish_scrape_attempt_inner(pool, item_id, result, true).await
}

/// Record catch-up entity scrape history without deleting or mutating any
/// unconsumed row in `metadata_scrape_queue`.
pub async fn finish_catch_up_attempt(
    pool: &PgPool,
    item_id: i64,
    result: ScrapeResult<'_>,
) -> DbResult<()> {
    finish_scrape_attempt_inner(pool, item_id, result, false).await
}

async fn settle_retryable_failure_queue(
    tx: &sea_orm::DatabaseTransaction,
    item_id: i64,
    now: DateTime<Utc>,
    previous_minutes: Option<i64>,
    error: &str,
) -> DbResult<Option<DateTime<Utc>>> {
    let attempts = MetadataScrapeQueue::find_by_id(item_id)
        .lock_exclusive()
        .select_only()
        .column(QueueCol::Attempts)
        .into_tuple::<i32>()
        .one(tx)
        .await
        .map_err(orm_err)?;
    let retry = retry_delay(attempts, previous_minutes).map(|delay| now + delay);
    if attempts.is_some() {
        if let Some(at) = retry {
            MetadataScrapeQueue::update_many()
                .col_expr(QueueCol::Attempts, Expr::col(QueueCol::Attempts).add(1))
                .col_expr(QueueCol::NextRetryAt, Expr::val(at))
                .col_expr(QueueCol::LastError, Expr::val(sanitize_scrape_error(error)))
                .col_expr(QueueCol::UpdatedAt, Expr::current_timestamp())
                .filter(QueueCol::VersionId.eq(item_id))
                .exec(tx)
                .await
                .map_err(orm_err)?;
        } else {
            complete_scrape_queue_item_on(tx, item_id).await?;
        }
    }
    Ok(retry)
}

async fn finish_scrape_attempt_inner(
    pool: &PgPool,
    item_id: i64,
    result: ScrapeResult<'_>,
    settle_queue: bool,
) -> DbResult<()> {
    let (status, error) = match result {
        ScrapeResult::Locked => {
            if settle_queue {
                complete_scrape_queue_item(pool, item_id).await?;
            }
            return Ok(());
        }
        ScrapeResult::Ok => ("ok", None),
        ScrapeResult::NoMatch => ("no_match", None),
        ScrapeResult::NeedsConfirmation(reason) => ("needs_confirmation", Some(reason)),
        ScrapeResult::PermanentFailure(error) | ScrapeResult::RetryableFailure(error) => {
            ("failed", Some(error))
        }
    };
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    // A joined SELECT FOR UPDATE can wait on the old owner and then return
    // its stale version mapping. Use the same validated owner as item edits.
    let entity_id = match super::items::lock_item_for_edit(&tx, item_id).await {
        Ok(id) => id,
        Err(DbError::NotFound(_)) => return Ok(()),
        Err(error) => return Err(error),
    };
    // arch-guard: allow-raw-sql(PostgreSQL interval extraction for the previous retry delay under the validated owner lock)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT e.id AS entity_id, NOW() AS now,
                CASE WHEN e.scrape_status = 'failed' THEN
                    EXTRACT(EPOCH FROM e.scrape_next_retry_at - e.scrape_attempted_at)::bigint / 60
                END AS previous_minutes
           FROM media_entities e WHERE e.id = $1",
        [entity_id.into()],
    );
    let Some(target) = fetch_optional::<ScrapeTargetLock>(&tx, stmt).await? else {
        return Ok(());
    };
    let now = target.now;
    let retry = if let ScrapeResult::RetryableFailure(error) = result {
        if settle_queue {
            settle_retryable_failure_queue(&tx, item_id, now, target.previous_minutes, error)
                .await?
        } else {
            retry_delay(None, target.previous_minutes).map(|delay| now + delay)
        }
    } else {
        if settle_queue {
            complete_scrape_queue_item_on(&tx, item_id).await?;
        }
        matches!(result, ScrapeResult::NoMatch).then(|| now + Duration::hours(24))
    };
    record_scrape_outcome_on(&tx, target.entity_id, status, error, retry).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub enum MetadataIssue {
    Unmatched,
    NoMatch,
    NeedsConfirmation,
    Failed,
    MissingOverview,
}

impl MetadataIssue {
    pub(super) fn predicate(self) -> &'static str {
        match self {
            Self::Unmatched => {
                r#" AND NOT EXISTS (
                    SELECT 1 FROM media_entity_provider_ids p
                    WHERE p.entity_id = media_items.id
                      AND p.provider IN ('tmdb','tvdb','imdb','bangumi')
                )"#
            }
            Self::NoMatch => " AND media_items.scrape_status = 'no_match'",
            Self::NeedsConfirmation => " AND media_items.scrape_status = 'needs_confirmation'",
            Self::Failed => " AND media_items.scrape_status = 'failed'",
            Self::MissingOverview => " AND COALESCE(media_items.overview, '') !~ '[^[:space:]]'",
        }
    }
}

fn retry_eligible(status: Option<&str>) -> Condition {
    Condition::all()
        .add(Expr::cust(
            "scrape_status IN ('failed', 'no_match') AND NOT is_locked \
             AND primary_version_id IS NOT NULL \
             AND type IN ('Movie', 'Series', 'Season', 'Episode')",
        ))
        .add_option(status.map(|status| EntCol::ScrapeStatus.eq(status)))
}

fn scrape_counts_query(library_id: Option<i64>) -> sea_orm::sea_query::SelectStatement {
    let mut queue_subquery = Query::select();
    queue_subquery
        .expr(Expr::cust("COUNT(*)"))
        .from(MetadataScrapeQueue)
        .inner_join(
            MediaVersions,
            Expr::col((MediaVersions, VerCol::Id))
                .equals((MetadataScrapeQueue, QueueCol::VersionId)),
        )
        .inner_join(
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(Expr::col((MediaEntities, EntCol::IsLocked)).eq(false))
        .and_where(
            Expr::col((MediaEntities, EntCol::Type))
                .equals((MetadataScrapeQueue, QueueCol::ObservedType)),
        )
        .cond_where(automatic_retry_allowed());
    if let Some(lid) = library_id {
        queue_subquery.and_where(Expr::col((MediaVersions, VerCol::LibraryId)).eq(lid));
    }

    let mut select = Query::select();
    select
        .expr(Expr::SubQuery(
            None,
            Box::new(queue_subquery.into_sub_query_statement()),
        ))
        .expr(Expr::cust(
            "COUNT(*) FILTER (WHERE scrape_status = 'failed')",
        ))
        .expr(Expr::cust(
            "COUNT(*) FILTER (WHERE scrape_status = 'no_match')",
        ))
        .from(MediaEntities)
        .cond_where(retry_eligible(None));
    if let Some(lid) = library_id {
        select.and_where(EntCol::LibraryId.eq(lid));
    }
    select
}

/// Counts use the same library scope as RetryFailed, independent of the page.
/// Evaluated in a single PostgreSQL SELECT so queue, failed, and no_match share one MVCC snapshot.
/// Excludes locked, drifted, or terminal zombie rows from the pending queue count while
/// keeping deferred retryable tasks counted and intact.
pub async fn scrape_counts(pool: &PgPool, library_id: Option<i64>) -> DbResult<(i64, i64, i64)> {
    let select = scrape_counts_query(library_id);
    Ok(fetch_optional_value(&orm_db(pool), &select)
        .await?
        .unwrap_or_default())
}

/// Explicit admin retries bypass backoff and start a fresh retry budget.
/// Keep any discovered local companions on an already pending version.
pub async fn retry_failed_scrapes(
    pool: &PgPool,
    library_id: Option<i64>,
    status: Option<&str>,
) -> DbResult<u64> {
    let db = orm_db(pool);
    let tx = db.begin().await.map_err(orm_err)?;
    let libraries = if let Some(id) = library_id {
        vec![id]
    } else {
        let scope = Query::select()
            .distinct()
            .column(EntCol::LibraryId)
            .from(MediaEntities)
            .cond_where(retry_eligible(status))
            .take();
        fetch_values(&tx, &scope).await?
    };
    let pinned = pin_libraries_ordered(&tx, &libraries).await?;
    if pinned.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(0);
    }

    // Lock in catalog order. Only then wait for concurrent path renames
    // and enqueue the current representative in a fresh statement snapshot.
    let primary = Query::select()
        .column(EntCol::PrimaryVersionId)
        .from(MediaEntities)
        .and_where(col_in_scope(EntCol::LibraryId, pinned))
        .cond_where(retry_eligible(status))
        .order_by(EntCol::Id, sea_orm::Order::Asc)
        .lock(LockType::NoKeyUpdate)
        .take();
    let selected = fetch_values::<i64>(&tx, &primary).await?;
    let versions = Query::select()
        .column(VerCol::Id)
        .from(MediaVersions)
        .and_where(col_eq_any(VerCol::Id, selected))
        .order_by(VerCol::Id, sea_orm::Order::Asc)
        .lock(LockType::Share)
        .take();
    let ids: Vec<i64> = fetch_values(&tx, &versions).await?;
    if ids.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(0);
    }

    // Recheck eligibility and the primary pointer under the entity lock.
    // arch-guard: allow-raw-sql(PostgreSQL ordered entity locks and writable CTE feeding an ordered queue upsert)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH locked AS (
               SELECT id FROM media_entities
               WHERE primary_version_id = ANY($1::bigint[])
                 AND scrape_status IN ('failed', 'no_match') AND NOT is_locked
                 AND type IN ('Movie','Series','Season','Episode')
                 AND ($2::text IS NULL OR scrape_status = $2)
               ORDER BY id FOR NO KEY UPDATE
           ), candidates AS (
               UPDATE media_entities e SET scrape_next_retry_at = NOW()
               FROM locked l WHERE e.id = l.id
               RETURNING e.primary_version_id, e.library_id, e.type, e.name, e.production_year
           )
           INSERT INTO metadata_scrape_queue
               (version_id, observed_type, name, production_year, media_path)
           SELECT v.id, e.type, e.name, e.production_year, v.path
           FROM candidates e JOIN media_versions v ON v.id = e.primary_version_id
           ORDER BY v.id
           ON CONFLICT (version_id) DO UPDATE SET
               attempts = 0, next_retry_at = NOW(), last_error = NULL,
               observed_type = EXCLUDED.observed_type, name = EXCLUDED.name, production_year = EXCLUDED.production_year,
               media_path = EXCLUDED.media_path, updated_at = NOW()"#,
        [ids.into(), status.map(str::to_owned).into()],
    );
    let result = tx.execute_raw(stmt).await.map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok(result.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn automatic_retries_end_after_five_delays_with_or_without_a_queue_entry() {
        let mut previous = None;
        for (attempts, minutes) in (0..).zip([5, 15, 60, 360, 1440]) {
            let expected = Some(Duration::minutes(minutes));
            assert_eq!(retry_delay(Some(attempts), None), expected);
            assert_eq!(retry_delay(None, previous), expected);
            previous = Some(minutes);
        }
        assert_eq!(retry_delay(Some(5), previous), None);
        assert_eq!(retry_delay(None, previous), None);
        assert_eq!(retry_delay(Some(0), previous), Some(Duration::minutes(5)));
    }

    #[test]
    fn unmatched_issue_predicate_recognizes_bangumi_provider_id() {
        assert!(MetadataIssue::Unmatched.predicate().contains("'bangumi'"));
    }

    #[test]
    fn due_scrapes_query_orders_series_season_episode_before_limit_and_guards_parent() {
        use sea_orm::QueryTrait;

        let sql = due_scrapes()
            .order_by_asc(Expr::cust(SCRAPE_TYPE_PRIORITY_SQL))
            .order_by_asc(QueueCol::NextRetryAt)
            .order_by_asc(VerCol::LibraryId)
            .order_by_asc(QueueCol::VersionId)
            .limit(64)
            .build(DbBackend::Postgres)
            .sql;
        let order_pos = sql.find("ORDER BY");
        let case_pos = sql.find("WHEN 'Series' THEN 0");
        let limit_pos = sql.find("LIMIT");
        assert!(
            matches!((order_pos, case_pos, limit_pos), (Some(o), Some(c), Some(l)) if o < c && c < l),
            "expected Series->Season->Episode CASE ordering before LIMIT: {sql}"
        );
        assert!(sql.contains("WHEN 'Season' THEN 1"));
        assert!(sql.contains("WHEN 'Episode' THEN 2"));
        assert!(sql.contains("NOT ps.is_locked"));
        assert!(sql.contains("media_entity_provider_ids cp"));
        assert!(sql.contains("media_entity_provider_ids pp"));
    }

    #[test]
    fn can_catch_up_query_excludes_locked_and_queued_entities() {
        use sea_orm::QueryTrait;

        let sql = can_catch_up_query(42).build(DbBackend::Postgres).sql;
        assert!(sql.contains("metadata_scrape_queue"), "{sql}");
        assert!(sql.contains("NOT EXISTS"), "{sql}");
        assert!(sql.contains("is_locked"), "{sql}");
    }

    #[test]
    fn scrape_counts_query_filters_locked_drifted_and_terminal_queue_rows() {
        use sea_orm::sea_query::PostgresQueryBuilder;

        let sql = scrape_counts_query(Some(10)).to_string(PostgresQueryBuilder);
        assert!(sql.contains("metadata_scrape_queue"), "{sql}");
        assert!(sql.contains("observed_type"), "{sql}");
        assert!(sql.contains("is_locked"), "{sql}");
        assert!(sql.contains("scrape_next_retry_at"), "{sql}");
    }

    #[test]
    fn queue_model_to_item_roundtrips_replace_image_paths_and_rejects_corrupt_json() -> DbResult<()>
    {
        let now: DateTimeWithTimeZone = Utc::now().into();
        let row = PendingVersion {
            job: QueueModel {
                version_id: 99,
                observed_type: "Movie".into(),
                name: "Film".into(),
                production_year: Some(2025),
                media_path: Some("/movies/Film.mkv".into()),
                nfo_path: Some("/movies/Film.nfo".into()),
                image_paths: serde_json::json!(["/movies/poster.jpg", "/movies/fanart.jpg"]),
                replace_image_paths: serde_json::json!(["/movies/poster.jpg"]),
                force_title_search: false,
                is_new: true,
                attempts: 1,
                next_retry_at: now,
                last_error: None,
                created_at: now,
                updated_at: now,
            },
            library_id: 10,
            version_path: Some("/movies/Film.mkv".into()),
        };
        let decoded = queue_model_to_item(row)?;
        assert_eq!(
            decoded.replace_local_image_paths,
            vec!["/movies/poster.jpg".to_string()]
        );

        let bad_row = PendingVersion {
            job: QueueModel {
                version_id: 100,
                observed_type: "Movie".into(),
                name: "Bad".into(),
                production_year: None,
                media_path: None,
                nfo_path: None,
                image_paths: serde_json::json!([]),
                replace_image_paths: serde_json::json!([123]),
                force_title_search: false,
                is_new: false,
                attempts: 0,
                next_retry_at: now,
                last_error: None,
                created_at: now,
                updated_at: now,
            },
            library_id: 10,
            version_path: None,
        };
        assert!(queue_model_to_item(bad_row).is_err());
        Ok(())
    }
}
