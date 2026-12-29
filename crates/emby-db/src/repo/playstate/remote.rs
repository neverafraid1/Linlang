//! Apply only the updates whose binding and content keys were locked and
//! verified by the scrobble coordinator in the caller's transaction.

use std::collections::BTreeMap;

use crate::error::{DbError, DbResult};
use chrono::{DateTime, Utc};
use sea_orm::{ConnectionTrait, DatabaseTransaction, DbBackend, Statement};
use serde::Serialize;
use uuid::Uuid;

use crate::orm::{orm_err, truncate_to_micros};

#[derive(Debug, Clone)]
pub struct RemoteWatchedUpdate {
    pub version_id: i64,
    pub expected_content_id: i64,
    pub watched_at: Option<DateTime<Utc>>,
    pub plays: i32,
}

#[derive(Debug, Clone)]
pub struct RemoteResumeUpdate {
    pub version_id: i64,
    pub expected_content_id: i64,
    pub position_ticks: i64,
    pub paused_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct RemoteUnwatchedUpdate {
    pub version_id: i64,
    pub expected_content_id: i64,
    pub observed_updated_at: Option<DateTime<Utc>>,
    pub observed_last_played_at: Option<DateTime<Utc>>,
}

#[derive(Serialize)]
struct WatchedBatchItem {
    content_id: i64,
    watched_at: Option<DateTime<Utc>>,
    plays: i32,
}

pub(in crate::repo) async fn watched_tx(
    tx: &DatabaseTransaction,
    user_id: Uuid,
    updates: Vec<&RemoteWatchedUpdate>,
) -> DbResult<usize> {
    // Collapse by ascending `content_id`.
    let mut by_key: BTreeMap<i64, (Option<DateTime<Utc>>, i32)> = BTreeMap::new();
    for update in updates {
        let plays = std::cmp::Ord::max(update.plays, 1);
        by_key
            .entry(update.expected_content_id)
            .and_modify(|(existing_at, existing_plays)| {
                if update.watched_at > *existing_at {
                    *existing_at = update.watched_at;
                }
                *existing_plays = std::cmp::Ord::max(*existing_plays, plays);
            })
            .or_insert((update.watched_at, plays));
    }
    if by_key.is_empty() {
        return Ok(0);
    }

    let items: Vec<WatchedBatchItem> = by_key
        .into_iter()
        .map(|(content_id, (watched_at, plays))| WatchedBatchItem {
            content_id,
            watched_at: watched_at.map(truncate_to_micros),
            plays,
        })
        .collect();
    let payload = serde_json::to_value(&items)
        .map_err(|e| DbError::InternalError(format!("serialize remote watched batch: {e}")))?;

    // A direct zero-count edit may retain a last_played_date. Both local
    // timestamps are lower bounds for a watch that could supersede a reset.
    // arch-guard: allow-raw-sql(PG19 jsonb_to_recordset batch upsert with content ID lock ordering and conditional GREATEST state merge on user_item_data)
    let result = tx
        .execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"INSERT INTO user_item_data AS u (
                    user_id, content_id, playback_position_ticks, played, play_count,
                    last_played_date, playback_position_updated_at, hide_from_resume
               )
               SELECT $1, d.content_id, 0, TRUE, d.plays, d.watched_at, d.watched_at, FALSE
               FROM jsonb_to_recordset($2::jsonb)
                    AS d(content_id bigint, watched_at timestamptz, plays int4)
               ORDER BY d.content_id
               ON CONFLICT (user_id, content_id) DO UPDATE SET
                   played = CASE
                       WHEN u.playback_position_ticks > 0
                        AND GREATEST(u.playback_position_updated_at, u.last_played_date)
                            > EXCLUDED.last_played_date
                       THEN u.played
                       ELSE TRUE
                   END,
                   play_count = GREATEST(u.play_count, EXCLUDED.play_count),
                   last_played_date = GREATEST(u.last_played_date, EXCLUDED.last_played_date),
                   playback_position_ticks = CASE
                       WHEN GREATEST(u.playback_position_updated_at, u.last_played_date)
                            > EXCLUDED.last_played_date
                       THEN u.playback_position_ticks
                       ELSE 0
                   END,
                   resume_version_id = CASE
                       WHEN GREATEST(u.playback_position_updated_at, u.last_played_date)
                            > EXCLUDED.last_played_date
                       THEN u.resume_version_id
                       ELSE NULL
                   END,
                   playback_position_updated_at =
                       GREATEST(u.playback_position_updated_at, EXCLUDED.last_played_date)
               WHERE CASE
                   WHEN EXCLUDED.last_played_date IS NULL THEN
                       NOT u.played AND u.playback_position_ticks = 0 AND u.play_count = 0
                       AND u.playback_position_updated_at IS NULL AND u.last_played_date IS NULL
                   WHEN NOT u.played AND u.playback_position_ticks = 0
                        AND (u.play_count = 0 OR u.last_played_date IS NULL) THEN
                       (u.playback_position_updated_at IS NULL
                        OR EXCLUDED.last_played_date > u.playback_position_updated_at)
                       AND (u.last_played_date IS NULL
                        OR EXCLUDED.last_played_date > u.last_played_date)
                   ELSE
                       (NOT u.played AND (u.playback_position_ticks = 0
                           OR EXCLUDED.last_played_date >=
                              GREATEST(u.playback_position_updated_at, u.last_played_date)))
                       OR u.last_played_date IS NULL
                       OR EXCLUDED.last_played_date > u.last_played_date
                       OR u.play_count < EXCLUDED.play_count
               END"#,
            [user_id.into(), payload.into()],
        ))
        .await
        .map_err(orm_err)?;

    Ok(result.rows_affected() as usize)
}

#[derive(Serialize)]
struct UnwatchedBatchItem {
    content_id: i64,
    observed_updated_at: Option<DateTime<Utc>>,
    observed_last_played_at: Option<DateTime<Utc>>,
}

pub(in crate::repo) async fn unwatched_tx(
    tx: &DatabaseTransaction,
    user_id: Uuid,
    mut updates: Vec<&RemoteUnwatchedUpdate>,
) -> DbResult<usize> {
    if updates.is_empty() {
        return Ok(0);
    }

    updates.sort_by_key(|u| u.expected_content_id);
    let items: Vec<UnwatchedBatchItem> = updates
        .into_iter()
        .map(|u| UnwatchedBatchItem {
            content_id: u.expected_content_id,
            observed_updated_at: u.observed_updated_at.map(truncate_to_micros),
            observed_last_played_at: u.observed_last_played_at.map(truncate_to_micros),
        })
        .collect();
    let payload = serde_json::to_value(&items)
        .map_err(|e| DbError::InternalError(format!("serialize remote unwatched batch: {e}")))?;

    // Lock in canonical key order, then compare against the pre-fetch snapshot.
    // A local rewatch can advance either timestamp independently.
    // arch-guard: allow-raw-sql(PG19 jsonb_to_recordset FOR UPDATE OF u lock-ordered CTE conditional unwatched reversal)
    let result = tx
        .execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"WITH locked AS (
                   SELECT u.user_id, u.content_id, d.observed_updated_at, d.observed_last_played_at
                     FROM user_item_data u
                     JOIN jsonb_to_recordset($2::jsonb)
                        AS d(content_id bigint, observed_updated_at timestamptz, observed_last_played_at timestamptz)
                       ON d.content_id = u.content_id
                    WHERE u.user_id = $1 AND u.played
                    ORDER BY u.content_id
                      FOR UPDATE OF u
               )
               UPDATE user_item_data u
                  SET played = FALSE
                 FROM locked
                WHERE u.user_id = locked.user_id AND u.content_id = locked.content_id AND u.played
                  AND u.playback_position_updated_at IS NOT DISTINCT FROM locked.observed_updated_at
                  AND u.last_played_date IS NOT DISTINCT FROM locked.observed_last_played_at"#,
            [user_id.into(), payload.into()],
        ))
        .await
        .map_err(orm_err)?;

    Ok(result.rows_affected() as usize)
}

#[derive(Serialize)]
struct ResumeBatchItem {
    content_id: i64,
    version_id: i64,
    position_ticks: i64,
    paused_at: DateTime<Utc>,
}

pub(in crate::repo) async fn resume_tx(
    tx: &DatabaseTransaction,
    user_id: Uuid,
    updates: Vec<&RemoteResumeUpdate>,
) -> DbResult<usize> {
    let mut by_key: BTreeMap<i64, &RemoteResumeUpdate> = BTreeMap::new();
    for update in updates {
        if update.position_ticks <= 0 {
            continue;
        }
        by_key
            .entry(update.expected_content_id)
            .and_modify(|existing| {
                if update.paused_at > existing.paused_at {
                    *existing = update;
                }
            })
            .or_insert(update);
    }
    if by_key.is_empty() {
        return Ok(0);
    }

    let items: Vec<ResumeBatchItem> = by_key
        .into_iter()
        .map(|(content_id, update)| ResumeBatchItem {
            content_id,
            version_id: update.version_id,
            position_ticks: update.position_ticks,
            paused_at: truncate_to_micros(update.paused_at),
        })
        .collect();
    let payload = serde_json::to_value(&items)
        .map_err(|e| DbError::InternalError(format!("serialize remote resume batch: {e}")))?;

    // arch-guard: allow-raw-sql(PG19 jsonb_to_recordset batch upsert with content ID lock ordering and conditional resume merge on user_item_data)
    let result = tx
        .execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"INSERT INTO user_item_data (
                    user_id, content_id, playback_position_ticks, resume_version_id, played, play_count,
                    last_played_date, playback_position_updated_at, hide_from_resume
               )
               SELECT $1, d.content_id, d.position_ticks, d.version_id, FALSE, 0, d.paused_at, d.paused_at, FALSE
               FROM jsonb_to_recordset($2::jsonb)
                    AS d(content_id bigint, version_id bigint, position_ticks int8, paused_at timestamptz)
               ORDER BY d.content_id
               ON CONFLICT (user_id, content_id) DO UPDATE SET
                   playback_position_ticks = EXCLUDED.playback_position_ticks,
                   resume_version_id = EXCLUDED.resume_version_id,
                   playback_position_updated_at = EXCLUDED.playback_position_updated_at,
                   last_played_date = CASE
                       WHEN user_item_data.last_played_date IS NULL THEN EXCLUDED.last_played_date
                       ELSE GREATEST(user_item_data.last_played_date, EXCLUDED.last_played_date)
                   END,
                   hide_from_resume = FALSE
               WHERE user_item_data.played = FALSE
                 AND (
                     user_item_data.playback_position_updated_at IS NULL
                     OR EXCLUDED.playback_position_updated_at > user_item_data.playback_position_updated_at
                 )"#,
            [user_id.into(), payload.into()],
        ))
        .await
        .map_err(orm_err)?;

    Ok(result.rows_affected() as usize)
}
