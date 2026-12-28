//! Import watch snapshots and merge duplicate content keys in one transaction.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use emby_core::error::AppResult;
use sea_orm::{ConnectionTrait, DbBackend, Statement, TransactionTrait};
use serde_json::{Value as JsonValue, json};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    orm::{orm_db, orm_err, truncate_to_micros},
    repo::{
        locks::pin_users_ordered,
        user_data_key::{ResolvedMediaRef, resolve_media_refs_locked_orm},
    },
};

#[derive(Debug, Clone)]
pub struct ImportedUserItemData {
    pub media_ref: ResolvedMediaRef,
    pub played: bool,
    pub play_count: i32,
    pub playback_position_ticks: i64,
    pub is_favorite: bool,
    pub last_played_date: Option<DateTime<Utc>>,
    pub rating: Option<f32>,
    pub hide_from_resume: Option<bool>,
}

#[derive(Debug, Clone, Default)]
pub struct MergeImportedUserDataStats {
    pub merged: usize,
    pub deferred: usize,
    pub skipped: usize,
}

/// Atomic watch-state snapshot shared between Emby filter-query fusion
/// (`user_sync.rs`) and batch `data_key` deduplication (`playstate::import`).
#[derive(Debug, Clone)]
pub struct WatchStateSnapshot {
    pub played: bool,
    pub play_count: i32,
    pub playback_position_ticks: i64,
    pub is_favorite: bool,
    pub last_played_date: Option<DateTime<Utc>>,
    pub rating: Option<f32>,
    pub hide_from_resume: Option<bool>,
}

/// Single source of truth for comparing two watch-state snapshots of the same
/// logical work. Compares BEFORE mutating `play_count` so equal-timestamp
/// higher-`play_count` snapshots properly win tie-breaks (e.g. `hide_from_resume`).
fn incoming_watch_snapshot_wins(
    incoming: &WatchStateSnapshot,
    existing: &WatchStateSnapshot,
) -> bool {
    match (incoming.last_played_date, existing.last_played_date) {
        (Some(a), Some(b)) if a != b => a > b,
        (Some(_), None) => true,
        (None, Some(_)) => false,
        _ => {
            (
                incoming.played,
                incoming.playback_position_ticks,
                incoming.play_count,
            ) > (
                existing.played,
                existing.playback_position_ticks,
                existing.play_count,
            )
        }
    }
}

/// Non-destructively merges `incoming` into `existing` as one atomic snapshot:
/// `(played, playback_position_ticks, last_played_date)` come from the winning
/// snapshot, `is_favorite` is OR-ed, and `play_count` takes the maximum.
pub fn merge_watch_snapshot(existing: &mut WatchStateSnapshot, incoming: WatchStateSnapshot) {
    let incoming_wins = incoming_watch_snapshot_wins(&incoming, existing);
    existing.is_favorite |= incoming.is_favorite;
    if existing.rating.is_none() {
        existing.rating = incoming.rating;
    }
    existing.play_count = Ord::max(existing.play_count, incoming.play_count);
    if incoming_wins {
        existing.played = incoming.played;
        existing.playback_position_ticks = incoming.playback_position_ticks;
        existing.last_played_date = incoming.last_played_date;
        if incoming.hide_from_resume.is_some() {
            existing.hide_from_resume = incoming.hide_from_resume;
        }
    } else if existing.hide_from_resume.is_none() {
        existing.hide_from_resume = incoming.hide_from_resume;
    }
}

#[derive(Debug, Clone)]
struct AggregatedUserItemData {
    snapshot: WatchStateSnapshot,
    is_deferred: bool,
}

impl AggregatedUserItemData {
    fn merge_with(&mut self, incoming: Self) {
        self.is_deferred &= incoming.is_deferred;
        merge_watch_snapshot(&mut self.snapshot, incoming.snapshot);
    }
}

const LOCAL_HAS_NO_WATCH_SQL: &str = "(
    user_item_data.playback_position_updated_at IS NULL
    AND user_item_data.last_played_date IS NULL
    AND NOT user_item_data.played
    AND user_item_data.playback_position_ticks = 0
    AND user_item_data.play_count = 0
)";

const SOURCE_IS_NEWER_SQL: &str = "(
    EXCLUDED.last_played_date IS NOT NULL
    AND (
        GREATEST(user_item_data.playback_position_updated_at, user_item_data.last_played_date) IS NULL
        OR EXCLUDED.last_played_date > GREATEST(user_item_data.playback_position_updated_at, user_item_data.last_played_date)
    )
)";

const SOURCE_HAS_WATCH_SQL: &str = "(
    EXCLUDED.played
    OR EXCLUDED.playback_position_ticks > 0
    OR EXCLUDED.play_count > 0
    OR EXCLUDED.last_played_date IS NOT NULL
)";

/// Non-destructively merges a batch of imported Emby user item states into
/// `user_item_data` inside a single transaction following Linlang's strict
/// lock hierarchy (Tier 1d -> Tier 2a -> Tier 2c -> Tier 3 ordered by `data_key COLLATE "C"`).
///
/// Guarantees:
/// - Deduplicates multiple source versions resolving to the same `data_key`
///   within the batch (preventing PG18 `ON CONFLICT DO UPDATE` cardinality errors).
/// - Protects local manual "Mark Unplayed" resets (`playback_position_updated_at IS NOT NULL`)
///   and newer local watch/rewatch progress against older or undated source records.
pub async fn merge_imported_user_data_batch(
    pool: &PgPool,
    user_id: Uuid,
    entries: &[ImportedUserItemData],
) -> AppResult<MergeImportedUserDataStats> {
    if entries.is_empty() {
        return Ok(MergeImportedUserDataStats::default());
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let refs: Vec<ResolvedMediaRef> = entries.iter().map(|e| e.media_ref.clone()).collect();
    let resolved_keys = resolve_media_refs_locked_orm(&tx, &refs).await?;

    let mut aggregated: BTreeMap<String, AggregatedUserItemData> = BTreeMap::new();
    let mut skipped = 0usize;
    for (entry, maybe_resolved) in entries.iter().zip(resolved_keys) {
        let Some(resolved) = maybe_resolved else {
            skipped += 1;
            continue;
        };
        let candidate = AggregatedUserItemData {
            snapshot: WatchStateSnapshot {
                played: entry.played,
                play_count: Ord::max(entry.play_count, 0),
                playback_position_ticks: Ord::max(entry.playback_position_ticks, 0),
                is_favorite: entry.is_favorite,
                last_played_date: entry.last_played_date,
                rating: entry.rating,
                hide_from_resume: entry.hide_from_resume,
            },
            is_deferred: resolved.is_deferred,
        };
        aggregated
            .entry(resolved.data_key)
            .and_modify(|existing| existing.merge_with(candidate.clone()))
            .or_insert(candidate);
    }

    // Pin the parent before touching any child. Otherwise a cascade can wait
    // on an updated key while the next insert waits on the user's FK lock.
    if aggregated.is_empty() || pin_users_ordered(&tx, &[user_id]).await?.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(MergeImportedUserDataStats {
            skipped: entries.len(),
            ..Default::default()
        });
    }

    let merged = aggregated.len();
    let deferred = aggregated.values().filter(|item| item.is_deferred).count();
    let any_hide_set = aggregated
        .values()
        .any(|item| item.snapshot.hide_from_resume.is_some());
    // A recordset preserves NULL dates, ratings and absent hide flags in mixed batches.
    let incoming = JsonValue::Array(
        aggregated
            .into_iter()
            .map(|(key, item)| {
                let snapshot = item.snapshot;
                json!({
                    "data_key": key,
                    "played": snapshot.played,
                    "play_count": snapshot.play_count,
                    "playback_position_ticks": snapshot.playback_position_ticks,
                    "is_favorite": snapshot.is_favorite,
                    "last_played_date": snapshot.last_played_date.map(truncate_to_micros),
                    "rating": snapshot.rating,
                    "hide_from_resume": snapshot.hide_from_resume,
                })
            })
            .collect(),
    );
    let use_watch =
        format!("({SOURCE_HAS_WATCH_SQL} AND ({LOCAL_HAS_NO_WATCH_SQL} OR {SOURCE_IS_NEWER_SQL}))");
    let hide_update_clause = if any_hide_set {
        format!(
            "CASE WHEN EXCLUDED.data_key IN (SELECT data_key FROM incoming WHERE hide_from_resume IS NOT NULL)
                   AND ({LOCAL_HAS_NO_WATCH_SQL} OR {SOURCE_IS_NEWER_SQL})
                  THEN EXCLUDED.hide_from_resume ELSE user_item_data.hide_from_resume END"
        )
    } else {
        "user_item_data.hide_from_resume".to_owned()
    };
    let cte_mod = if any_hide_set { "MATERIALIZED " } else { "" };

    let sql = format!(
        r#"WITH incoming AS {cte_mod}(
               SELECT *
                 FROM jsonb_to_recordset($2::jsonb) AS inc(
                     data_key text, played boolean, play_count integer, playback_position_ticks bigint,
                     is_favorite boolean, last_played_date timestamptz, rating real, hide_from_resume boolean
                 )
           )
           INSERT INTO user_item_data (
               user_id, data_key, playback_position_ticks, play_count,
               is_favorite, played, last_played_date, rating,
               hide_from_resume, playback_position_updated_at
           )
           SELECT $1,
                  inc.data_key,
                  inc.playback_position_ticks,
                  inc.play_count,
                  inc.is_favorite,
                  inc.played,
                  inc.last_played_date,
                  inc.rating,
                  COALESCE(inc.hide_from_resume, FALSE),
                  inc.last_played_date
             FROM incoming AS inc
            ORDER BY inc.data_key COLLATE "C"
           ON CONFLICT (user_id, data_key) DO UPDATE SET
               is_favorite = user_item_data.is_favorite OR EXCLUDED.is_favorite,
               rating = COALESCE(user_item_data.rating, EXCLUDED.rating),
               played = CASE WHEN {use_watch} THEN EXCLUDED.played ELSE user_item_data.played END,
               playback_position_ticks = CASE WHEN {use_watch} THEN EXCLUDED.playback_position_ticks ELSE user_item_data.playback_position_ticks END,
               play_count = CASE WHEN {use_watch} THEN GREATEST(user_item_data.play_count, EXCLUDED.play_count) ELSE user_item_data.play_count END,
               last_played_date = CASE WHEN {use_watch} THEN COALESCE(EXCLUDED.last_played_date, user_item_data.last_played_date) ELSE user_item_data.last_played_date END,
               playback_position_updated_at = CASE WHEN {use_watch} THEN COALESCE(EXCLUDED.last_played_date, user_item_data.playback_position_updated_at) ELSE user_item_data.playback_position_updated_at END,
               hide_from_resume = {hide_update_clause}"#
    );
    // arch-guard: allow-raw-sql(Nullable JSONB recordset and C-collated conflict order for atomic watch imports)
    let statement =
        Statement::from_sql_and_values(DbBackend::Postgres, sql, [user_id.into(), incoming.into()]);
    tx.execute_raw(statement).await.map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok(MergeImportedUserDataStats {
        merged,
        deferred,
        skipped,
    })
}

#[cfg(test)]
mod tests {
    use super::{WatchStateSnapshot, merge_watch_snapshot};
    #[test]
    fn undated_watch_beats_favorite_only_in_either_order() {
        let favorite = WatchStateSnapshot {
            played: false,
            play_count: 0,
            playback_position_ticks: 0,
            is_favorite: true,
            last_played_date: None,
            rating: None,
            hide_from_resume: None,
        };
        let watched = WatchStateSnapshot {
            played: true,
            play_count: 3,
            is_favorite: false,
            ..favorite.clone()
        };
        for (mut first, second) in [(favorite.clone(), watched.clone()), (watched, favorite)] {
            merge_watch_snapshot(&mut first, second);
            assert!(first.played && first.is_favorite);
            assert_eq!(first.play_count, 3);
            assert_eq!(first.last_played_date, None);
        }
    }
}
