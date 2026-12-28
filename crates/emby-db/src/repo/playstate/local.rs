//! Local playback events, explicit edits and resume preferences.

use crate::error::{DbError, DbResult};
use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveValue::Set,
    ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, FromQueryResult, Statement,
    TransactionTrait,
    sea_query::{Expr, OnConflict, Query},
};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::user_item_data::{self, Column, Entity as UserItemData},
    orm::{fetch_all, orm_db, orm_err},
    repo::{
        locks::pin_users_ordered,
        user_data_key::{
            resolve_single_version_content_id_locked_orm, resolve_version_content_ids_locked_orm,
        },
    },
};

#[cfg(test)]
pub(crate) async fn seed_content_progress(
    db: &sea_orm::DatabaseConnection,
    user_id: Uuid,
    content_id: i64,
) -> Result<crate::entities::user_item_data::Model, sea_orm::DbErr> {
    use crate::entities::user_item_data;
    use sea_orm::ActiveModelTrait;

    user_item_data::ActiveModel {
        user_id: Set(user_id),
        content_id: Set(content_id),
        playback_position_ticks: Set(12345),
        ..Default::default()
    }
    .insert(db)
    .await
}

async fn with_locked_version_key(
    pool: &PgPool,
    item_id: i64,
    write: impl AsyncFnOnce(&DatabaseTransaction, i64) -> DbResult<()>,
) -> DbResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    if let Some(content_id) = resolve_single_version_content_id_locked_orm(&tx, item_id).await? {
        write(&tx, content_id).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

fn user_item_conflict() -> OnConflict {
    OnConflict::columns([Column::UserId, Column::ContentId])
}

const FIRST_PLAYED_DATE: &str =
    "COALESCE(user_item_data.last_played_date, EXCLUDED.last_played_date)";
const FRESH_PROGRESS: &str = "user_item_data.playback_position_updated_at IS NULL
    OR EXCLUDED.playback_position_updated_at >= user_item_data.playback_position_updated_at";

fn is_explicit_reset(played: bool, play_count: Option<i32>, position_ticks: i64) -> bool {
    !played && play_count == Some(0) && position_ticks == 0
}

/// An explicit zero-count reset has exactly the same semantics as Mark Unplayed.
/// Omitting the count preserves the existing history.
pub async fn update_from_user_data(
    pool: &PgPool,
    user_id: Uuid,
    item_id: i64,
    position_ticks: i64,
    played: bool,
    play_count: Option<i32>,
) -> DbResult<()> {
    let position_ticks = Ord::max(position_ticks, 0);
    let play_count = play_count.map(|count| Ord::max(count, 0));
    if is_explicit_reset(played, play_count, position_ticks) {
        return mark_unplayed(pool, user_id, item_id).await;
    }
    with_locked_version_key(pool, item_id, async move |tx, content_id| {
        let mut conflict = user_item_conflict();
        conflict.update_columns([
            Column::PlaybackPositionTicks,
            Column::Played,
            Column::PlaybackPositionUpdatedAt,
        ]);
        if play_count.is_some() {
            conflict.update_column(Column::PlayCount);
        }
        let last_played = if position_ticks > 0 {
            conflict
                .value(Column::LastPlayedDate, Expr::cust(FIRST_PLAYED_DATE))
                .update_column(Column::HideFromResume);
            Expr::current_timestamp()
        } else {
            Expr::cust("NULL")
        };

        let mut insert = Query::insert();
        insert
            .into_table(UserItemData)
            .columns([
                Column::UserId,
                Column::ContentId,
                Column::PlaybackPositionTicks,
                Column::Played,
                Column::PlayCount,
                Column::LastPlayedDate,
                Column::PlaybackPositionUpdatedAt,
            ])
            .values([
                Expr::val(user_id),
                Expr::val(content_id),
                Expr::val(position_ticks),
                Expr::val(played),
                Expr::val(play_count.unwrap_or_default()),
                last_played,
                Expr::current_timestamp(),
            ])
            .map_err(|err| DbError::InternalError(err.to_string()))?
            .on_conflict(conflict);
        tx.execute(&insert).await.map_err(orm_err)?;
        Ok(())
    })
    .await
}

/// Persists the latest resumable position reported by a playback session.
///
/// This does not increment play count: clients can send many progress reports
/// during one play. Starting another play of an item previously marked watched
/// makes it resumable again as soon as the position advances.
pub async fn record_playback_progress(
    pool: &PgPool,
    user_id: Uuid,
    item_id: i64,
    position_ticks: i64,
    run_time_ticks: Option<i64>,
    played_to_completion: Option<bool>,
    reported_at: DateTime<Utc>,
) -> DbResult<()> {
    let Some((position_ticks, played)) =
        normalized_playback_state(position_ticks, run_time_ticks, played_to_completion)
    else {
        return Ok(());
    };
    with_locked_version_key(pool, item_id, async move |tx, content_id| {
        record_playback_progress_on(tx, user_id, content_id, position_ticks, played, reported_at)
            .await
    })
    .await
}

pub(super) async fn record_playback_progress_on(
    tx: &DatabaseTransaction,
    user_id: Uuid,
    content_id: i64,
    position_ticks: i64,
    played: bool,
    reported_at: DateTime<Utc>,
) -> DbResult<()> {
    let reported_at = Some(reported_at.fixed_offset());
    UserItemData::insert(user_item_data::ActiveModel {
        user_id: Set(user_id),
        content_id: Set(content_id),
        playback_position_ticks: Set(position_ticks),
        played: Set(played),
        last_played_date: Set(reported_at),
        playback_position_updated_at: Set(reported_at),
        ..Default::default()
    })
    .on_conflict(
        user_item_conflict()
            .update_columns([
                Column::PlaybackPositionTicks,
                Column::Played,
                Column::PlaybackPositionUpdatedAt,
                Column::HideFromResume,
            ])
            .value(Column::LastPlayedDate, Expr::cust(FIRST_PLAYED_DATE))
            .action_and_where(Expr::cust(FRESH_PROGRESS))
            .to_owned(),
    )
    .exec_without_returning(tx)
    .await
    .map_err(orm_err)?;
    Ok(())
}

pub type PlaybackProgressUpdate = (
    String,
    Uuid,
    i64,
    i64,
    Option<i64>,
    Option<bool>,
    DateTime<Utc>,
);

/// Batch form of [`record_playback_progress`] for the smoothed background
/// writer. Only a session that is still playing the reported item may update
/// resume state, preventing a delayed heartbeat from undoing a synchronous
/// stop or applying to the next item in the same client session.
pub async fn record_playback_progress_batch(
    pool: &PgPool,
    updates: &[PlaybackProgressUpdate],
) -> DbResult<Vec<Uuid>> {
    if updates.is_empty() {
        return Ok(Vec::new());
    }

    let normalized: Vec<_> = updates
        .iter()
        .filter_map(
            |(session_id, user_id, item_id, position, runtime, completion, reported_at)| {
                normalized_playback_state(*position, *runtime, *completion).map(
                    |(position, played)| {
                        (
                            session_id,
                            *user_id,
                            *item_id,
                            position,
                            played,
                            *reported_at,
                        )
                    },
                )
            },
        )
        .collect();
    if normalized.is_empty() {
        return Ok(Vec::new());
    }

    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let all_item_ids: Vec<i64> = normalized
        .iter()
        .map(|(_, _, item_id, ..)| *item_id)
        .collect();
    let key_map = resolve_version_content_ids_locked_orm(&tx, &all_item_ids).await?;
    let mut user_ids: Vec<_> = normalized
        .iter()
        .filter_map(|(_, user_id, item_id, ..)| key_map.contains_key(item_id).then_some(*user_id))
        .collect();
    let pinned_users = pin_users_ordered(&tx, &user_ids).await?;
    if pinned_users.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(Vec::new());
    }

    // Reuse the candidate buffer for the aligned arrays, omitting owners
    // deleted while we waited for their locks.
    user_ids.clear();
    let mut session_ids = Vec::with_capacity(normalized.len());
    let mut item_ids = Vec::with_capacity(normalized.len());
    let mut content_ids = Vec::with_capacity(normalized.len());
    let mut positions = Vec::with_capacity(normalized.len());
    let mut played = Vec::with_capacity(normalized.len());
    let mut reported_at = Vec::with_capacity(normalized.len());

    for (session_id, user_id, item_id, position_ticks, is_played, ts) in normalized {
        if pinned_users.binary_search(&user_id).is_err() {
            continue;
        }
        let Some(content_id) = key_map.get(&item_id) else {
            continue;
        };
        session_ids.push(session_id.clone());
        user_ids.push(user_id);
        item_ids.push(item_id);
        content_ids.push(*content_id);
        positions.push(position_ticks);
        played.push(is_played);
        // The binary timestamptz[] binding already truncates to microseconds.
        reported_at.push(ts);
    }

    let sql = format!(
        r#"WITH incoming AS (
                SELECT *
                FROM UNNEST($1::text[], $2::uuid[], $3::bigint[], $4::bigint[], $5::bigint[], $6::boolean[], $7::timestamptz[])
                    AS update(session_id, user_id, item_id, content_id, position_ticks, played, reported_at)
            ), valid AS (
                SELECT DISTINCT ON (update.user_id, update.content_id)
                       update.user_id,
                       update.content_id,
                       update.position_ticks,
                       update.played,
                       update.reported_at
                FROM incoming AS update
                JOIN sessions AS session
                  ON session.id = update.session_id
                 AND session.user_id = update.user_id
                 AND session.now_playing_item_id = update.item_id
                ORDER BY update.user_id, update.content_id,
                         update.reported_at DESC, update.session_id
            ), ordered AS (
                SELECT user_id, content_id, position_ticks, played, reported_at
                FROM valid
                ORDER BY user_id, content_id
            ), persisted AS (
                INSERT INTO user_item_data (
                    user_id, content_id, playback_position_ticks, played,
                    last_played_date, playback_position_updated_at, hide_from_resume
                )
                SELECT user_id, content_id, position_ticks, played, reported_at, reported_at, FALSE
                FROM ordered
                ON CONFLICT (user_id, content_id) DO UPDATE SET
                    playback_position_ticks = EXCLUDED.playback_position_ticks,
                    played = EXCLUDED.played,
                    last_played_date = {FIRST_PLAYED_DATE},
                    playback_position_updated_at = EXCLUDED.playback_position_updated_at,
                    hide_from_resume = FALSE
                WHERE {FRESH_PROGRESS}
                RETURNING user_id
            )
            SELECT DISTINCT user_id FROM persisted"#
    );
    // arch-guard: allow-raw-sql(UNNEST and DISTINCT ON validate live sessions before ordered upserts returning affected users)
    let statement = Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        [
            session_ids.into(),
            user_ids.into(),
            item_ids.into(),
            content_ids.into(),
            positions.into(),
            played.into(),
            reported_at.into(),
        ],
    );
    #[derive(FromQueryResult)]
    struct AffectedUser {
        user_id: Uuid,
    }
    let affected_users = fetch_all::<AffectedUser>(&tx, statement).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(affected_users.into_iter().map(|row| row.user_id).collect())
}

const TICKS_PER_SECOND: i64 = 10_000_000;
const MIN_RESUME_DURATION_SECONDS: i64 = 120;
// A percentage-based threshold makes the required position grow with the
// episode length.  In practice it discards useful positions on long episodes
// (for example, 38 seconds is below 2% of a 48-minute episode).  Keep only a
// small absolute guard against accidental opens instead.
const MIN_RESUME_POSITION_SECONDS: i64 = 10;
// Emby retains a resume point at exactly 90% and marks completion only after
// crossing the configured boundary.
const MAX_RESUME_PERCENT: i128 = 90;

pub(super) fn normalized_playback_state(
    position_ticks: i64,
    run_time_ticks: Option<i64>,
    played_to_completion: Option<bool>,
) -> Option<(i64, bool)> {
    if played_to_completion == Some(true) {
        return Some((0, true));
    }
    if position_ticks <= 0 {
        return None;
    }
    let Some(runtime) = run_time_ticks.filter(|runtime| *runtime > 0) else {
        return Some((position_ticks, false));
    };
    let percentage_numerator = i128::from(position_ticks) * 100;
    let runtime = i128::from(runtime);
    if percentage_numerator > runtime * MAX_RESUME_PERCENT {
        return Some((0, true));
    }
    if position_ticks <= MIN_RESUME_POSITION_SECONDS * TICKS_PER_SECOND {
        return None;
    }
    // Emby's minimum-duration option controls whether a short item can keep a
    // resume position. Completion still wins above; unknown runtimes retain
    // the explicit client position.
    if runtime < i128::from(MIN_RESUME_DURATION_SECONDS * TICKS_PER_SECOND) {
        return None;
    }
    Some((position_ticks, false))
}

/// Evaluates whether a playback report should be considered played to
/// completion using the same threshold rules applied when persisting user data.
pub fn is_played_to_completion(
    position_ticks: i64,
    run_time_ticks: Option<i64>,
    played_to_completion: Option<bool>,
) -> bool {
    normalized_playback_state(position_ticks, run_time_ticks, played_to_completion)
        .is_some_and(|(_, completed)| completed)
}

/// Records the side effects Emby applies when the legacy
/// `/Users/{UserId}/PlayingItems/{Id}` endpoint begins a play.  It is not the
/// same operation as marking an item played: it preserves both the existing
/// resume position and `Played` flag while incrementing the play count.
/// A late start may still count towards an active watch, but cannot change
/// newer playback state or count towards history already cleared by a reset.
pub async fn record_playback_started(
    pool: &PgPool,
    user_id: Uuid,
    item_id: i64,
    started_at: DateTime<Utc>,
) -> DbResult<()> {
    with_locked_version_key(pool, item_id, async move |tx, content_id| {
        record_playback_started_on(tx, user_id, content_id, started_at).await
    })
    .await
}

pub(super) async fn record_playback_started_on(
    tx: &DatabaseTransaction,
    user_id: Uuid,
    content_id: i64,
    started_at: DateTime<Utc>,
) -> DbResult<()> {
    let started_at = Some(started_at.fixed_offset());
    UserItemData::insert(user_item_data::ActiveModel {
        user_id: Set(user_id),
        content_id: Set(content_id),
        play_count: Set(1),
        last_played_date: Set(started_at),
        playback_position_updated_at: Set(started_at),
        ..Default::default()
    })
    .on_conflict(user_item_conflict()
        .value(Column::PlayCount, Expr::cust("user_item_data.play_count + 1"))
        .value(Column::LastPlayedDate, Expr::cust(
            "CASE WHEN user_item_data.playback_position_updated_at > EXCLUDED.playback_position_updated_at
                  THEN user_item_data.last_played_date
                  ELSE GREATEST(user_item_data.last_played_date, EXCLUDED.last_played_date) END"
        ))
        .value(Column::PlaybackPositionUpdatedAt, Expr::cust(
            "GREATEST(user_item_data.playback_position_updated_at, EXCLUDED.playback_position_updated_at)"
        ))
        .value(Column::HideFromResume, Expr::cust(
            "CASE WHEN user_item_data.playback_position_updated_at > EXCLUDED.playback_position_updated_at
                  THEN user_item_data.hide_from_resume ELSE FALSE END"
        ))
        .action_and_where(Expr::cust(format!("{FRESH_PROGRESS} OR user_item_data.last_played_date IS NOT NULL")))
        .to_owned())
    .exec_without_returning(tx)
    .await.map_err(orm_err)?;
    Ok(())
}

async fn locked_user_version_keys(
    tx: &DatabaseTransaction,
    user_id: Uuid,
    item_ids: &[i64],
) -> DbResult<Vec<i64>> {
    let key_map = resolve_version_content_ids_locked_orm(tx, item_ids).await?;
    if key_map.is_empty() || pin_users_ordered(tx, &[user_id]).await?.is_empty() {
        return Ok(Vec::new());
    }
    let mut keys: Vec<_> = key_map.into_values().collect();
    keys.sort_unstable();
    keys.dedup();
    Ok(keys)
}

pub async fn mark_played(
    pool: &PgPool,
    user_id: Uuid,
    item_id: i64,
    played_date: DateTime<Utc>,
) -> DbResult<()> {
    mark_played_many(pool, user_id, &[item_id], played_date).await
}

pub async fn mark_played_many(
    pool: &PgPool,
    user_id: Uuid,
    item_ids: &[i64],
    played_date: DateTime<Utc>,
) -> DbResult<()> {
    if item_ids.is_empty() {
        return Ok(());
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let keys = locked_user_version_keys(&tx, user_id, item_ids).await?;
    if keys.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(());
    }
    // Insert in ascending `content_id` order so Tier 3 row locks strictly match
    // `merge_content_keys_in_tx`'s `(user_id, content_id)` lock order.
    // arch-guard: allow-raw-sql(UNNEST keeps played upserts in numeric content ID lock order)
    let statement = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"INSERT INTO user_item_data (
                user_id, content_id, playback_position_ticks, played, play_count,
                last_played_date, playback_position_updated_at, hide_from_resume
           )
           SELECT $1, content_id, 0, TRUE, 1, $3, NOW(), FALSE
           FROM UNNEST($2::bigint[]) AS content_id
           ORDER BY content_id
           ON CONFLICT (user_id, content_id) DO UPDATE SET
               played = TRUE,
               playback_position_ticks = 0,
               play_count = GREATEST(user_item_data.play_count, 1),
               last_played_date = $3,
               playback_position_updated_at = NOW(),
               hide_from_resume = FALSE"#,
        [user_id.into(), keys.into(), played_date.into()],
    );
    tx.execute_raw(statement).await.map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

pub async fn mark_unplayed(pool: &PgPool, user_id: Uuid, item_id: i64) -> DbResult<()> {
    mark_unplayed_many(pool, user_id, &[item_id]).await
}

pub async fn mark_unplayed_many(pool: &PgPool, user_id: Uuid, item_ids: &[i64]) -> DbResult<()> {
    if item_ids.is_empty() {
        return Ok(());
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let keys = locked_user_version_keys(&tx, user_id, item_ids).await?;
    if keys.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(());
    }
    // arch-guard: allow-raw-sql(UNNEST keeps manual resets in numeric content ID lock order)
    let statement = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"INSERT INTO user_item_data (
                user_id, content_id, played, playback_position_ticks,
                playback_position_updated_at, hide_from_resume
           )
           SELECT $1, content_id, FALSE, 0, NOW(), FALSE
           FROM UNNEST($2::bigint[]) AS content_id
           ORDER BY content_id
           ON CONFLICT (user_id, content_id) DO UPDATE SET
               played = FALSE,
               playback_position_ticks = 0,
               play_count = 0,
               last_played_date = NULL,
               playback_position_updated_at = NOW(),
               hide_from_resume = FALSE"#,
        [user_id.into(), keys.into()],
    );
    tx.execute_raw(statement).await.map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

pub async fn set_favorite(
    pool: &PgPool,
    user_id: Uuid,
    item_id: i64,
    is_favorite: bool,
) -> DbResult<()> {
    with_locked_version_key(pool, item_id, async move |tx, content_id| {
        UserItemData::insert(user_item_data::ActiveModel {
            user_id: Set(user_id),
            content_id: Set(content_id),
            is_favorite: Set(is_favorite),
            ..Default::default()
        })
        .on_conflict(
            user_item_conflict()
                .update_column(Column::IsFavorite)
                .to_owned(),
        )
        .exec_without_returning(tx)
        .await
        .map_err(orm_err)?;
        Ok(())
    })
    .await
}

/// Stores Emby's internal resume-list visibility flag without changing any
/// playback fields exposed through `UserItemDataDto`.
pub async fn set_hide_from_resume(
    pool: &PgPool,
    user_id: Uuid,
    item_id: i64,
    hide: bool,
) -> DbResult<()> {
    with_locked_version_key(pool, item_id, async move |tx, content_id| {
        UserItemData::insert(user_item_data::ActiveModel {
            user_id: Set(user_id),
            content_id: Set(content_id),
            hide_from_resume: Set(hide),
            ..Default::default()
        })
        .on_conflict(
            user_item_conflict()
                .update_column(Column::HideFromResume)
                .to_owned(),
        )
        .exec_without_returning(tx)
        .await
        .map_err(orm_err)?;
        Ok(())
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::{is_explicit_reset, normalized_playback_state};

    const RUNTIME: i64 = 10_000_000_000;

    #[test]
    fn explicit_reset_requires_zero_count_and_no_watch_or_resume() {
        assert!(is_explicit_reset(false, Some(0), 0));
        assert!(!is_explicit_reset(false, None, 0));
        assert!(!is_explicit_reset(false, Some(1), 0));
        assert!(!is_explicit_reset(true, Some(0), 0));
        assert!(!is_explicit_reset(false, Some(0), 1));
    }

    #[test]
    fn playback_resume_thresholds_use_an_absolute_minimum_position() {
        assert_eq!(
            normalized_playback_state(RUNTIME / 100, Some(RUNTIME), None),
            None
        );
        assert_eq!(
            normalized_playback_state(RUNTIME * 2 / 100, Some(RUNTIME), None),
            Some((RUNTIME * 2 / 100, false))
        );
        assert_eq!(
            normalized_playback_state(RUNTIME / 10, Some(RUNTIME), None),
            Some((RUNTIME / 10, false))
        );
        assert_eq!(
            normalized_playback_state(RUNTIME * 90 / 100, Some(RUNTIME), None),
            Some((RUNTIME * 90 / 100, false))
        );
        assert_eq!(
            normalized_playback_state(RUNTIME * 95 / 100, Some(RUNTIME), None),
            Some((0, true))
        );
        assert_eq!(
            normalized_playback_state(RUNTIME * 2 / 100 + 1, Some(RUNTIME), None),
            Some((RUNTIME * 2 / 100 + 1, false))
        );

        let forty_eight_minutes = 48 * 60 * 10_000_000;
        let thirty_eight_seconds = 38 * 10_000_000;
        assert_eq!(
            normalized_playback_state(thirty_eight_seconds, Some(forty_eight_minutes), None),
            Some((thirty_eight_seconds, false))
        );
    }

    #[test]
    fn playback_completion_flag_and_unknown_runtime_are_supported() {
        assert_eq!(
            normalized_playback_state(1, Some(RUNTIME), Some(true)),
            Some((0, true))
        );
        assert_eq!(normalized_playback_state(50, None, None), Some((50, false)));
    }

    #[test]
    fn short_videos_do_not_create_resume_positions() {
        let short_runtime = 60 * 10_000_000;
        assert_eq!(
            normalized_playback_state(short_runtime / 2, Some(short_runtime), None),
            None
        );
    }
}
