//! Repository for `user_item_data` table keyed by content-addressed `data_key`.

use chrono::{DateTime, Utc};
use emby_core::error::{AppError, AppResult};
use sea_orm::{
    AccessMode,
    ActiveValue::Set,
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait,
    ExprTrait, FromQueryResult, IsolationLevel, JoinType, PaginatorTrait, QueryFilter, QueryOrder,
    QuerySelect, QueryTrait, Select, Statement, TransactionTrait,
    sea_query::{
        Alias, Expr, Func, OnConflict, Order, Query, SelectStatement, extension::postgres::PgFunc,
    },
};
use serde_json::{Value as JsonValue, json};
use sqlx::PgPool;
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;

use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        user_item_data::{self, Column, Entity as UserItemData},
    },
    models::{MediaItemRow, UserItemDataRow},
    orm::{col_eq_any, orm_db, orm_err, truncate_to_micros},
    projections::media_item::{apply_media_item_projection, fetch_media_items_from_select},
    repo::{
        user_data_key::{
            ResolvedMediaRef, resolve_media_refs_locked_orm,
            resolve_single_version_data_key_locked_orm, resolve_version_data_keys_locked_orm,
        },
        visibility::{VisibilityPolicy, positional_policy_filter, seaorm_visibility_condition},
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
/// (`user_sync.rs`) and batch `data_key` deduplication (`playstate.rs`).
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

    if aggregated.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(MergeImportedUserDataStats {
            merged: 0,
            deferred: 0,
            skipped,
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

pub async fn get(pool: &PgPool, user_id: Uuid, item_id: i64) -> AppResult<Option<UserItemDataRow>> {
    Ok(get_for_user_and_ids(pool, user_id, &[item_id])
        .await?
        .remove(&item_id))
}

/// Filter before choosing a copy, so an inaccessible earlier copy cannot shadow
/// the first visible one. The same correlated query backs the resume count.
fn visible_candidates(library_ids: &[i64], policy: VisibilityPolicy<'_>) -> SelectStatement {
    Query::select()
        .columns([
            (MediaEntities, EntCol::Id),
            (MediaEntities, EntCol::PrimaryVersionId),
        ])
        .from(MediaEntities)
        .and_where(
            Expr::col((MediaEntities, EntCol::UserDataKey)).equals((UserItemData, Column::DataKey)),
        )
        .and_where(EntCol::PrimaryVersionId.is_not_null())
        .and_where(col_eq_any(EntCol::LibraryId, library_ids.to_vec()))
        .cond_where(seaorm_visibility_condition("media_entities", policy))
        .to_owned()
}

fn join_first_visible(select: &mut Select<UserItemData>, mut candidates: SelectStatement) {
    candidates
        .order_by((MediaEntities, EntCol::DateCreated), Order::Asc)
        .order_by((MediaEntities, EntCol::Id), Order::Asc)
        .limit(1);
    QueryTrait::query(select).join_lateral(
        JoinType::InnerJoin,
        candidates,
        Alias::new("resolved"),
        Expr::cust("TRUE"),
    );
}

/// Returns the most recently played visible primary media version IDs for
/// recommendation-style views.
///
/// Pushes library, parental-rating, and tag visibility predicates inside the
/// `LATERAL` candidate selector so a user with access only to Library B is
/// never shadowed by an earlier-created copy in Library A.
#[allow(clippy::too_many_arguments)]
pub async fn get_recently_played_item_ids_for_user(
    pool: &PgPool,
    user_id: Uuid,
    item_type: Option<&str>,
    visible_library_ids: &[i64],
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    limit: i64,
) -> AppResult<Vec<i64>> {
    if visible_library_ids.is_empty() || limit <= 0 {
        return Ok(Vec::new());
    }
    let mut candidates = visible_candidates(
        visible_library_ids,
        VisibilityPolicy {
            parental_rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
        },
    );
    if let Some(item_type) = item_type {
        candidates.and_where(EntCol::Type.eq(item_type));
    }
    let primary = Expr::col((Alias::new("resolved"), EntCol::PrimaryVersionId));
    let mut select = UserItemData::find()
        .select_only()
        .expr(primary.clone())
        .filter(Column::UserId.eq(user_id))
        .filter(Column::LastPlayedDate.is_not_null())
        .order_by_desc(Column::LastPlayedDate)
        .order_by_asc(primary)
        .limit(limit as u64);
    join_first_visible(&mut select, candidates);
    select
        .into_tuple::<i64>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

/// Loads playback state for a page of media version IDs in one query.
///
/// Every physical version of an entity shares its canonical `entity.user_data_key`,
/// so multi-version items automatically present unified playback, watched, and
/// favorite state without lateral sibling aggregation.
pub async fn get_for_user_and_ids(
    pool: &PgPool,
    user_id: Uuid,
    item_ids: &[i64],
) -> AppResult<HashMap<i64, UserItemDataRow>> {
    if item_ids.is_empty() {
        return Ok(HashMap::new());
    }

    #[derive(FromQueryResult)]
    struct VersionData {
        version_id: i64,
        #[sea_orm(nested)]
        data: user_item_data::Model,
    }

    let mut select = UserItemData::find()
        .column_as(VerCol::Id, "version_id")
        .filter(Column::UserId.eq(user_id))
        .filter(col_eq_any(VerCol::Id, item_ids.to_vec()));
    QueryTrait::query(&mut select)
        .join(
            JoinType::InnerJoin,
            MediaEntities,
            Expr::col((MediaEntities, EntCol::UserDataKey)).equals((UserItemData, Column::DataKey)),
        )
        .join(
            JoinType::InnerJoin,
            MediaVersions,
            Expr::col((MediaVersions, VerCol::EntityId)).equals((MediaEntities, EntCol::Id)),
        );

    let rows = select
        .into_model::<VersionData>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows
        .into_iter()
        .map(|VersionData { version_id, data }| {
            (
                version_id,
                UserItemDataRow {
                    user_id: data.user_id,
                    data_key: data.data_key,
                    playback_position_ticks: data.playback_position_ticks,
                    play_count: data.play_count,
                    is_favorite: data.is_favorite,
                    played: data.played,
                    last_played_date: data.last_played_date.map(|date| date.with_timezone(&Utc)),
                    rating: data.rating,
                    hide_from_resume: data.hide_from_resume,
                },
            )
        })
        .collect())
}

async fn with_locked_version_key(
    pool: &PgPool,
    item_id: i64,
    write: impl AsyncFnOnce(&DatabaseTransaction, String) -> AppResult<()>,
) -> AppResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    if let Some(data_key) = resolve_single_version_data_key_locked_orm(&tx, item_id).await? {
        write(&tx, data_key).await?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

fn user_item_conflict() -> OnConflict {
    OnConflict::columns([Column::UserId, Column::DataKey])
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
) -> AppResult<()> {
    let position_ticks = Ord::max(position_ticks, 0);
    let play_count = play_count.map(|count| Ord::max(count, 0));
    if is_explicit_reset(played, play_count, position_ticks) {
        return mark_unplayed(pool, user_id, item_id).await;
    }
    with_locked_version_key(pool, item_id, async move |tx, data_key| {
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
                Column::DataKey,
                Column::PlaybackPositionTicks,
                Column::Played,
                Column::PlayCount,
                Column::LastPlayedDate,
                Column::PlaybackPositionUpdatedAt,
            ])
            .values([
                Expr::val(user_id),
                Expr::val(data_key),
                Expr::val(position_ticks),
                Expr::val(played),
                Expr::val(play_count.unwrap_or_default()),
                last_played,
                Expr::current_timestamp(),
            ])
            .map_err(|err| AppError::InternalError(err.to_string()))?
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
) -> AppResult<()> {
    let Some((position_ticks, played)) =
        normalized_playback_state(position_ticks, run_time_ticks, played_to_completion)
    else {
        return Ok(());
    };
    with_locked_version_key(pool, item_id, async move |tx, data_key| {
        let reported_at = Some(reported_at.fixed_offset());
        UserItemData::insert(user_item_data::ActiveModel {
            user_id: Set(user_id),
            data_key: Set(data_key),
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
    })
    .await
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
) -> AppResult<Vec<Uuid>> {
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
    let key_map = resolve_version_data_keys_locked_orm(&tx, &all_item_ids).await?;
    if key_map.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(Vec::new());
    }

    let mut session_ids = Vec::with_capacity(normalized.len());
    let mut user_ids = Vec::with_capacity(normalized.len());
    let mut item_ids = Vec::with_capacity(normalized.len());
    let mut data_keys = Vec::with_capacity(normalized.len());
    let mut positions = Vec::with_capacity(normalized.len());
    let mut played = Vec::with_capacity(normalized.len());
    let mut reported_at = Vec::with_capacity(normalized.len());

    for (session_id, user_id, item_id, position_ticks, is_played, ts) in normalized {
        let Some(data_key) = key_map.get(&item_id) else {
            continue;
        };
        session_ids.push(session_id.clone());
        user_ids.push(user_id);
        item_ids.push(item_id);
        data_keys.push(data_key.clone());
        positions.push(position_ticks);
        played.push(is_played);
        // The binary timestamptz[] binding already truncates to microseconds.
        reported_at.push(ts);
    }
    if session_ids.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(Vec::new());
    }

    let sql = format!(
        r#"WITH incoming AS (
                SELECT *
                FROM UNNEST($1::text[], $2::uuid[], $3::bigint[], $4::text[], $5::bigint[], $6::boolean[], $7::timestamptz[])
                    AS update(session_id, user_id, item_id, data_key, position_ticks, played, reported_at)
            ), valid AS (
                SELECT DISTINCT ON (update.user_id, update.data_key)
                       update.user_id,
                       update.data_key,
                       update.position_ticks,
                       update.played,
                       update.reported_at
                FROM incoming AS update
                JOIN sessions AS session
                  ON session.id = update.session_id
                 AND session.user_id = update.user_id
                 AND session.now_playing_item_id = update.item_id
                ORDER BY update.user_id, update.data_key,
                         update.reported_at DESC, update.session_id
            ), ordered AS (
                SELECT user_id, data_key, position_ticks, played, reported_at
                FROM valid
                ORDER BY user_id, data_key COLLATE "C"
            ), persisted AS (
                INSERT INTO user_item_data (
                    user_id, data_key, playback_position_ticks, played,
                    last_played_date, playback_position_updated_at, hide_from_resume
                )
                SELECT user_id, data_key, position_ticks, played, reported_at, reported_at, FALSE
                FROM ordered
                ON CONFLICT (user_id, data_key) DO UPDATE SET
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
            data_keys.into(),
            positions.into(),
            played.into(),
            reported_at.into(),
        ],
    );
    let affected_users = tx
        .query_all_raw(statement)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get("", "user_id"))
        .collect::<Result<Vec<Uuid>, _>>()
        .map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok(affected_users)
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

fn normalized_playback_state(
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
) -> AppResult<()> {
    with_locked_version_key(pool, item_id, async move |tx, data_key| {
        let started_at = Some(started_at.fixed_offset());
        UserItemData::insert(user_item_data::ActiveModel {
            user_id: Set(user_id),
            data_key: Set(data_key),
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
    })
    .await
}

async fn unique_version_keys_locked(
    tx: &DatabaseTransaction,
    item_ids: &[i64],
) -> AppResult<Vec<String>> {
    let key_map = resolve_version_data_keys_locked_orm(tx, item_ids).await?;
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
) -> AppResult<()> {
    mark_played_many(pool, user_id, &[item_id], played_date).await
}

pub async fn mark_played_many(
    pool: &PgPool,
    user_id: Uuid,
    item_ids: &[i64],
    played_date: DateTime<Utc>,
) -> AppResult<()> {
    if item_ids.is_empty() {
        return Ok(());
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let keys = unique_version_keys_locked(&tx, item_ids).await?;
    if keys.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(());
    }
    // Insert in ascending `data_key` order so Tier 3 row locks strictly match
    // `merge_content_keys_in_tx`'s `(user_id, data_key)` lock order.
    // arch-guard: allow-raw-sql(UNNEST keeps played upserts in C-collated data key lock order)
    let statement = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"INSERT INTO user_item_data (
                user_id, data_key, playback_position_ticks, played, play_count,
                last_played_date, playback_position_updated_at, hide_from_resume
           )
           SELECT $1, data_key, 0, TRUE, 1, $3, NOW(), FALSE
           FROM UNNEST($2::text[]) AS data_key
           ORDER BY data_key COLLATE "C"
           ON CONFLICT (user_id, data_key) DO UPDATE SET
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

pub async fn mark_unplayed(pool: &PgPool, user_id: Uuid, item_id: i64) -> AppResult<()> {
    mark_unplayed_many(pool, user_id, &[item_id]).await
}

pub async fn mark_unplayed_many(pool: &PgPool, user_id: Uuid, item_ids: &[i64]) -> AppResult<()> {
    if item_ids.is_empty() {
        return Ok(());
    }
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let keys = unique_version_keys_locked(&tx, item_ids).await?;
    if keys.is_empty() {
        tx.commit().await.map_err(orm_err)?;
        return Ok(());
    }
    // arch-guard: allow-raw-sql(UNNEST keeps manual resets in C-collated data key lock order)
    let statement = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"INSERT INTO user_item_data (
                user_id, data_key, played, playback_position_ticks,
                playback_position_updated_at, hide_from_resume
           )
           SELECT $1, data_key, FALSE, 0, NOW(), FALSE
           FROM UNNEST($2::text[]) AS data_key
           ORDER BY data_key COLLATE "C"
           ON CONFLICT (user_id, data_key) DO UPDATE SET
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
) -> AppResult<()> {
    with_locked_version_key(pool, item_id, async move |tx, data_key| {
        UserItemData::insert(user_item_data::ActiveModel {
            user_id: Set(user_id),
            data_key: Set(data_key),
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
) -> AppResult<()> {
    with_locked_version_key(pool, item_id, async move |tx, data_key| {
        UserItemData::insert(user_item_data::ActiveModel {
            user_id: Set(user_id),
            data_key: Set(data_key),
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

// The page and count must both imply idx_user_item_data_resume_page even
// before PostgreSQL knows the parameter values of a generic plan.
const RESUME_DATA_FILTER_SQL: &str = "user_item_data.playback_position_ticks > 0
    AND user_item_data.played = FALSE
    AND user_item_data.last_played_date IS NOT NULL
    AND user_item_data.hide_from_resume = FALSE";

#[derive(FromQueryResult)]
struct ResumeVersion {
    entity_id: i64,
    version_id: i64,
}

async fn hydrate_resume_page(
    tx: &DatabaseTransaction,
    page: Vec<ResumeVersion>,
    lite_projection: bool,
) -> AppResult<Vec<MediaItemRow>> {
    if page.is_empty() {
        return Ok(Vec::new());
    }
    let version_ids: Vec<_> = page.iter().map(|row| row.version_id).collect();
    let mut select = Query::select();
    select
        .from(MediaVersions)
        .join(
            JoinType::InnerJoin,
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .and_where(col_eq_any(VerCol::Id, version_ids));
    apply_media_item_projection(
        &mut select,
        Alias::new("media_entities"),
        Alias::new("media_versions"),
        lite_projection,
    );
    let rows = fetch_media_items_from_select(tx, &select, lite_projection).await?;
    let mut by_pair: HashMap<_, _> = rows
        .into_iter()
        .map(|row| ((row.entity_id, row.id), row))
        .collect();
    Ok(page
        .into_iter()
        .filter_map(|row| by_pair.remove(&(row.entity_id, row.version_id)))
        .collect())
}

/// Reads one page of resumable items after applying the user's library,
/// parental-rating, and tag visibility policy in PostgreSQL.
///
/// Selects at most ONE deterministic visible entity per `user_item_data.data_key`
/// so a title existing in multiple visible libraries (e.g. 1080p + 4K libraries)
/// never occupies duplicate Continue Watching slots.
#[allow(clippy::too_many_arguments)]
pub async fn get_resume_item_page(
    pool: &PgPool,
    user_id: Uuid,
    library_ids: &[i64],
    parent_id: Option<i64>,
    include_item_types: Option<&[String]>,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    start_index: i64,
    limit: i64,
) -> AppResult<Vec<MediaItemRow>> {
    get_resume_item_page_projected(
        pool,
        user_id,
        library_ids,
        parent_id,
        include_item_types,
        parental_rating_limit,
        policy_tags,
        policy_inclusive,
        start_index,
        limit,
        false,
    )
    .await
}

/// Projection-aware variant of [`get_resume_item_page`]: omits wide JSONB TOAST
/// columns when `lite_projection` is `true`.
#[allow(clippy::too_many_arguments)]
pub async fn get_resume_item_page_projected(
    pool: &PgPool,
    user_id: Uuid,
    library_ids: &[i64],
    parent_id: Option<i64>,
    include_item_types: Option<&[String]>,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
    start_index: i64,
    limit: i64,
    lite_projection: bool,
) -> AppResult<Vec<MediaItemRow>> {
    if library_ids.is_empty() || limit <= 0 {
        return Ok(Vec::new());
    }

    // Preserve the nine positional bindings used by the Home Resume plan probe.
    let (normalized_tags, policy_filter) =
        positional_policy_filter("candidate", 5, policy_tags, policy_inclusive);
    let sql = format!(
        r#"SELECT resolved.entity_id, resolved.version_id
             FROM user_item_data
             JOIN LATERAL (
                 SELECT candidate.id AS entity_id, candidate.primary_version_id AS version_id
                   FROM media_entities candidate
                  WHERE candidate.user_data_key = user_item_data.data_key
                    AND candidate.primary_version_id IS NOT NULL
                    AND candidate.library_id = ANY($2)
                    AND ($3::bigint IS NULL OR candidate.library_id = $3 OR candidate.parent_id = $3
                         OR candidate.series_id = $3 OR candidate.season_id = $3)
                    AND ($4::text[] IS NULL OR LOWER(candidate.type) = ANY($4))
                    AND {policy_filter}
                  ORDER BY candidate.date_created ASC, candidate.id ASC
                  LIMIT 1
             ) resolved ON TRUE
            WHERE user_item_data.user_id = $1 AND {RESUME_DATA_FILTER_SQL}
            ORDER BY user_item_data.last_played_date DESC, user_item_data.data_key ASC
            OFFSET $8 LIMIT $9"#
    );
    // arch-guard: allow-raw-sql(LATERAL top-1 visible copy per key with fixed positional policy and pagination bindings)
    let statement = Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        [
            user_id.into(),
            library_ids.to_vec().into(),
            parent_id.into(),
            include_item_types.map(|types| types.to_vec()).into(),
            parental_rating_limit.into(),
            normalized_tags.into(),
            policy_inclusive.into(),
            Ord::max(start_index, 0).into(),
            limit.into(),
        ],
    );

    // Keep visibility and hydration on one snapshot even if a scan replaces
    // a version or changes its rating between the two reads.
    let tx = orm_db(pool)
        .begin_with_config(
            Some(IsolationLevel::RepeatableRead),
            Some(AccessMode::ReadOnly),
        )
        .await
        .map_err(orm_err)?;
    let page = ResumeVersion::find_by_statement(statement)
        .all(&tx)
        .await
        .map_err(orm_err)?;
    let rows = hydrate_resume_page(&tx, page, lite_projection).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(rows)
}

/// Counts the exact same deduplicated visible resume scope as [`get_resume_item_page`].
#[allow(clippy::too_many_arguments)]
pub async fn count_resume_items(
    pool: &PgPool,
    user_id: Uuid,
    library_ids: &[i64],
    parent_id: Option<i64>,
    include_item_types: Option<&[String]>,
    parental_rating_limit: Option<i32>,
    policy_tags: Option<&[String]>,
    policy_inclusive: bool,
) -> AppResult<i64> {
    if library_ids.is_empty() {
        return Ok(0);
    }

    let mut candidates = visible_candidates(
        library_ids,
        VisibilityPolicy {
            parental_rating_limit,
            blocked_tags: policy_tags,
            tag_blocking_mode_inclusive: policy_inclusive,
        },
    );
    if let Some(parent) = parent_id {
        candidates.cond_where(
            Condition::any()
                .add(EntCol::LibraryId.eq(parent))
                .add(EntCol::ParentId.eq(parent))
                .add(EntCol::SeriesId.eq(parent))
                .add(EntCol::SeasonId.eq(parent)),
        );
    }
    if let Some(types) = include_item_types {
        candidates.and_where(
            Func::lower(Expr::col((MediaEntities, EntCol::Type))).eq(PgFunc::any(types.to_vec())),
        );
    }
    let count = UserItemData::find()
        .filter(Column::UserId.eq(user_id))
        .filter(Expr::cust(RESUME_DATA_FILTER_SQL))
        .filter(Expr::exists(candidates))
        .count(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(i64::try_from(count).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::{
        WatchStateSnapshot, is_explicit_reset, merge_watch_snapshot, normalized_playback_state,
    };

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
