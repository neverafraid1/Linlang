//! Merge inactive content keys after the coordinator locks affected owners.

use crate::error::{DbError, DbResult};
use sea_orm::{ConnectionTrait, DatabaseTransaction, DbBackend, Statement};
use uuid::Uuid;

use crate::orm::orm_err;

fn merge_playstate_sql() -> String {
    // 1a. Merge user_item_data rows strictly obeying Tier 3b ascending
    // `(user_id, content_id)` lock order:
    // - Lock ONLY inactive source rows (`content_id = ANY($1)`). Step 0 already
    //   proved zero live `media_entities` reference them, so concurrent normal
    //   playstate writes can never contend on these source keys.
    // - Do NOT pre-lock existing target rows before the UPSERT; instead let the
    //   ordered `INSERT ... ORDER BY user_id, new_key ON CONFLICT DO UPDATE`
    //   acquire and fuse target rows in strictly ascending `(user_id, content_id)`
    //   order (identical to `set_played_many`),
    //   eliminating cross-library missing-target-key deadlocks.
    // - Never resolve conflicting ratings or resume points by recency.
    //   Explicit local resets still suppress old imported history.
    // Single source of truth for watch-state dominance & explicit manual-reset
    // protection during content-key merges (mirrors `playstate::merge_imported_user_data_batch`).
    let row_is_explicit_unplayed = |p: &str| {
        format!(
            "(NOT {p}played AND {p}playback_position_ticks = 0 AND {p}play_count = 0 AND {p}last_played_date IS NULL AND {p}playback_position_updated_at IS NOT NULL)"
        )
    };
    let agg_reset = row_is_explicit_unplayed("");
    let excluded_reset = row_is_explicit_unplayed("EXCLUDED.");
    let target_reset = row_is_explicit_unplayed("user_item_data.");
    let target_no_watch = "(user_item_data.playback_position_updated_at IS NULL AND user_item_data.last_played_date IS NULL AND NOT user_item_data.played AND user_item_data.playback_position_ticks = 0 AND user_item_data.play_count = 0)";
    let excluded_has_watch = "(EXCLUDED.played OR EXCLUDED.playback_position_ticks > 0 OR EXCLUDED.play_count > 0 OR EXCLUDED.last_played_date IS NOT NULL OR EXCLUDED.playback_position_updated_at IS NOT NULL)";
    let excluded_wins = format!(
        "((\
            COALESCE(EXCLUDED.playback_position_updated_at, EXCLUDED.last_played_date) IS NOT NULL \
            AND (\
                COALESCE(user_item_data.playback_position_updated_at, user_item_data.last_played_date) IS NULL \
                OR COALESCE(EXCLUDED.playback_position_updated_at, EXCLUDED.last_played_date) \
                   > COALESCE(user_item_data.playback_position_updated_at, user_item_data.last_played_date)\
            )\
        ) OR ({target_no_watch} AND {excluded_has_watch}))"
    );

    // Break timestamp ties using the source count, before MAX over siblings
    // replaces it with the aggregate. Newer resets still win by timestamp.
    format!(
        r#"WITH raw_mapping AS (
               SELECT old_key, new_key
                 FROM UNNEST($1::bigint[], $2::bigint[]) AS m(old_key, new_key)
           ),
           locked_sources AS (
               SELECT u.*, m.new_key
                 FROM user_item_data u
                 JOIN raw_mapping m ON m.old_key = u.content_id
                ORDER BY u.user_id, u.content_id
                  FOR UPDATE OF u
           ),
           conflicts AS (
               SELECT user_id, new_key
                 FROM locked_sources
                GROUP BY user_id, new_key
               HAVING COUNT(DISTINCT rating) > 1
                   OR COUNT(DISTINCT (played, playback_position_ticks))
                      FILTER (WHERE played OR playback_position_ticks > 0) > 1
           ),
           aggregated AS (
               SELECT DISTINCT ON (user_id, new_key)
                      user_id,
                      new_key,
                      playback_position_ticks,
                      resume_version_id,
                      CASE WHEN {agg_reset} THEN 0 ELSE MAX(play_count) OVER siblings END AS play_count,
                      BOOL_OR(is_favorite) OVER siblings AS is_favorite,
                      played,
                      CASE WHEN {agg_reset} THEN NULL ELSE MAX(last_played_date) OVER siblings END AS last_played_date,
                      COALESCE(rating, MAX(rating) OVER siblings) AS rating,
                      hide_from_resume,
                      playback_position_updated_at
                 FROM locked_sources
               WINDOW siblings AS (PARTITION BY user_id, new_key)
                ORDER BY user_id, new_key,
                         COALESCE(playback_position_updated_at, last_played_date) DESC NULLS LAST,
                         (played OR playback_position_ticks > 0 OR play_count > 0) DESC,
                         played DESC, playback_position_ticks DESC,
                         locked_sources.play_count DESC, content_id ASC
           ),
           upserted AS (
               INSERT INTO user_item_data (
                   user_id, content_id, playback_position_ticks, resume_version_id, play_count, is_favorite,
                   played, last_played_date, rating, hide_from_resume, playback_position_updated_at
               )
               SELECT user_id, new_key, playback_position_ticks, resume_version_id, play_count, is_favorite,
                      played, last_played_date, rating, hide_from_resume, playback_position_updated_at
                 FROM aggregated a
                WHERE NOT EXISTS (SELECT FROM conflicts c WHERE c.user_id=a.user_id AND c.new_key=a.new_key)
                ORDER BY user_id, new_key
               ON CONFLICT (user_id, content_id) DO UPDATE SET
                   playback_position_ticks = CASE WHEN {excluded_wins} THEN EXCLUDED.playback_position_ticks ELSE user_item_data.playback_position_ticks END,
                   resume_version_id = CASE WHEN {excluded_wins} THEN EXCLUDED.resume_version_id ELSE user_item_data.resume_version_id END,
                   played = CASE WHEN {excluded_wins} THEN EXCLUDED.played ELSE user_item_data.played END,
                   hide_from_resume = CASE WHEN {excluded_wins} THEN EXCLUDED.hide_from_resume ELSE user_item_data.hide_from_resume END,
                   playback_position_updated_at = GREATEST(
                       user_item_data.playback_position_updated_at,
                       EXCLUDED.playback_position_updated_at
                   ),
                   play_count = CASE
                       WHEN {excluded_wins} AND {excluded_reset} THEN 0
                       WHEN NOT {excluded_wins} AND {target_reset} THEN 0
                       ELSE GREATEST(user_item_data.play_count, EXCLUDED.play_count)
                   END,
                   is_favorite = user_item_data.is_favorite OR EXCLUDED.is_favorite,
                   last_played_date = CASE
                       WHEN {excluded_wins} AND {excluded_reset} THEN NULL
                       WHEN NOT {excluded_wins} AND {target_reset} THEN NULL
                       ELSE GREATEST(user_item_data.last_played_date, EXCLUDED.last_played_date)
                   END,
                   rating = COALESCE(user_item_data.rating, EXCLUDED.rating)
               WHERE (user_item_data.rating IS NULL OR EXCLUDED.rating IS NULL
                         OR user_item_data.rating = EXCLUDED.rating)
                 AND (NOT (user_item_data.played OR user_item_data.playback_position_ticks > 0)
                      OR NOT (EXCLUDED.played OR EXCLUDED.playback_position_ticks > 0)
                      OR (user_item_data.played, user_item_data.playback_position_ticks)
                         = (EXCLUDED.played, EXCLUDED.playback_position_ticks))
               RETURNING user_id, content_id
           )
           SELECT src.user_id, src.content_id, dst.user_id IS NOT NULL AS merged
             FROM locked_sources src
             LEFT JOIN upserted dst ON dst.user_id=src.user_id AND dst.content_id=src.new_key"#
    )
}

const DELETE_MIGRATED_PLAYSTATE_SQL: &str = r#"DELETE FROM user_item_data u
                USING UNNEST($1::uuid[], $2::bigint[]) AS migrated(user_id, content_id)
                WHERE u.user_id = migrated.user_id
                  AND u.content_id = migrated.content_id"#;

pub(in crate::repo) async fn merge_tx(
    tx: &DatabaseTransaction,
    old: &[i64],
    new: &[i64],
) -> DbResult<()> {
    // arch-guard: allow-raw-sql(PG19 ordered FOR UPDATE and windowed playstate merge with reset-aware ON CONFLICT)
    let statement = Statement::from_sql_and_values(
        DbBackend::Postgres,
        merge_playstate_sql(),
        [old.to_vec().into(), new.to_vec().into()],
    );
    let migrated = tx.query_all_raw(statement).await.map_err(orm_err)?;
    if !migrated.is_empty() {
        // The upsert checks the current target even when another transaction
        // creates it while we wait. Any skipped pair aborts the whole move.
        for row in &migrated {
            if !row.try_get::<bool>("", "merged").map_err(orm_err)? {
                return Err(DbError::Conflict(
                    "Content has incompatible playback positions or ratings".into(),
                ));
            }
        }
        // Never delete a concurrent write that was absent from locked_sources.
        let (users, keys): (Vec<Uuid>, Vec<i64>) = migrated
            .into_iter()
            .map(|row| row.try_get_many_by_index::<(Uuid, i64)>())
            .collect::<Result<_, _>>()
            .map_err(orm_err)?;
        // arch-guard: allow-raw-sql(DELETE USING paired UNNEST removes only the exact locked and merged sources)
        let delete = Statement::from_sql_and_values(
            DbBackend::Postgres,
            DELETE_MIGRATED_PLAYSTATE_SQL,
            [users.into(), keys.into()],
        );
        tx.execute_raw(delete).await.map_err(orm_err)?;
    }
    Ok(())
}
