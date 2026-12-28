//! Merge inactive content keys after the coordinator locks affected owners.

use emby_core::error::AppResult;
use sea_orm::{ConnectionTrait, DatabaseTransaction, DbBackend, Statement};
use uuid::Uuid;

use crate::orm::orm_err;

fn merge_playstate_sql() -> String {
    // 1a. Merge user_item_data rows strictly obeying Tier 3b ascending
    // `(user_id, data_key)` lock order:
    // - Lock ONLY inactive source rows (`data_key = ANY($1)`). Step 0 already
    //   proved zero live `media_entities` reference them, so concurrent normal
    //   playstate writes can never contend on these source keys.
    // - Do NOT pre-lock existing target rows before the UPSERT; instead let the
    //   ordered `INSERT ... ORDER BY user_id, new_key ON CONFLICT DO UPDATE`
    //   acquire and fuse target rows in strictly ascending `(user_id, data_key)`
    //   order (identical to `mark_played_many` / `mark_unplayed_many`),
    //   eliminating cross-library missing-target-key deadlocks.
    // - Keep `(played, playback_position_ticks, hide_from_resume, playback_position_updated_at)`
    //   together from the newest update so a newer rewatch is never swallowed by an old `played=true`.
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
                 FROM UNNEST($1::text[], $2::text[]) AS m(old_key, new_key)
           ),
           locked_sources AS (
               SELECT u.*, m.new_key
                 FROM user_item_data u
                 JOIN raw_mapping m ON m.old_key = u.data_key
                ORDER BY u.user_id, u.data_key COLLATE "C"
                  FOR UPDATE OF u
           ),
           aggregated AS (
               SELECT DISTINCT ON (user_id, new_key)
                      user_id,
                      new_key,
                      playback_position_ticks,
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
                         locked_sources.play_count DESC, data_key COLLATE "C" ASC
           ),
           upserted AS (
               INSERT INTO user_item_data (
                   user_id, data_key, playback_position_ticks, play_count, is_favorite,
                   played, last_played_date, rating, hide_from_resume, playback_position_updated_at
               )
               SELECT user_id, new_key, playback_position_ticks, play_count, is_favorite,
                      played, last_played_date, rating, hide_from_resume, playback_position_updated_at
                 FROM aggregated
                ORDER BY user_id, new_key COLLATE "C"
               ON CONFLICT (user_id, data_key) DO UPDATE SET
                   playback_position_ticks = CASE WHEN {excluded_wins} THEN EXCLUDED.playback_position_ticks ELSE user_item_data.playback_position_ticks END,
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
               RETURNING 1
           )
           SELECT DISTINCT src.user_id, src.data_key
             FROM locked_sources src
            WHERE EXISTS (SELECT 1 FROM upserted)"#
    )
}

const DELETE_MIGRATED_PLAYSTATE_SQL: &str = r#"DELETE FROM user_item_data u
                USING UNNEST($1::uuid[], $2::text[]) AS migrated(user_id, data_key)
                WHERE u.user_id = migrated.user_id
                  AND u.data_key = migrated.data_key"#;

pub(in crate::repo) async fn merge_tx(
    tx: &DatabaseTransaction,
    old: &[String],
    new: &[String],
) -> AppResult<()> {
    // arch-guard: allow-raw-sql(PG18 ordered FOR UPDATE and windowed playstate merge with reset-aware ON CONFLICT)
    let statement = Statement::from_sql_and_values(
        DbBackend::Postgres,
        merge_playstate_sql(),
        [old.to_vec().into(), new.to_vec().into()],
    );
    let migrated = tx.query_all_raw(statement).await.map_err(orm_err)?;
    if !migrated.is_empty() {
        // Never delete a concurrent write that was absent from locked_sources.
        let (users, keys): (Vec<Uuid>, Vec<String>) = migrated
            .into_iter()
            .map(|row| row.try_get_many_by_index::<(Uuid, String)>())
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
