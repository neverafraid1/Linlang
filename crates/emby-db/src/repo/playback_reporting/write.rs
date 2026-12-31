use std::collections::BTreeMap;

use crate::error::{DbError, DbResult};
use crate::projections::media_item::Catalog;
use chrono::{DateTime, Utc};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbBackend, EntityTrait, FromQueryResult, JoinType, QueryFilter,
    QueryOrder, QuerySelect, QueryTrait, Statement, TransactionTrait,
    sea_query::{Expr, LockType, Query},
};
use sqlx::PgPool;
use tokio::sync::watch;
use uuid::Uuid;

use super::{
    ActivityDurationUpdate, ImportPlaybackHistoryResult, ImportedPlaybackActivity,
    NewPlaybackActivity, PlaybackItemContext, latest_activity_updates,
};
use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
        playback_activity::{Column, Entity as PlaybackActivity},
        sessions::{Column as SessionCol, Entity as Sessions},
        users::{Column as UserCol, Entity as Users},
    },
    orm::{col_eq_any, fetch_all, fetch_optional, orm_db, orm_err, truncate_to_micros},
};

/// Resolves media entity/version/series metadata plus optional user & session
/// snapshots for a playback start event. Never fails when the user or session
/// row is absent (e.g. API key playback or concurrent user deletion).
pub async fn get_playback_context(
    pool: &PgPool,
    item_id: i64,
    user_id: Uuid,
    session_id: &str,
) -> DbResult<Option<PlaybackItemContext>> {
    use sea_orm::ExprTrait;
    let mut select = MediaVersions::find_by_id(item_id)
        .select_only()
        .column_as(VerCol::Id, "item_id")
        .column(VerCol::EntityId)
        .expr(Expr::col((MediaEntities, Catalog::SeriesId)))
        .expr(Expr::col((MediaEntities, Catalog::SeriesName)))
        .column_as(EntCol::Type, "item_type")
        .column_as(EntCol::Name, "item_name")
        .column_as(
            Expr::col((MediaEntities, Catalog::ParentIndexNumber)),
            "season_number",
        )
        .column_as(EntCol::IndexNumber, "episode_number")
        .column_as(UserCol::Id.is_not_null(), "user_exists")
        .column_as(UserCol::Name, "user_name")
        .column_as(SessionCol::ClientName, "session_client_name")
        .column_as(SessionCol::DeviceName, "session_device_name")
        .column_as(SessionCol::RemoteEndPoint, "session_remote_address");
    QueryTrait::query(&mut select)
        .join_as(
            JoinType::InnerJoin,
            Catalog::Table,
            MediaEntities,
            Expr::col((MediaEntities, EntCol::Id)).equals((MediaVersions, VerCol::EntityId)),
        )
        .join(
            JoinType::LeftJoin,
            Users,
            UserCol::Id.eq((!user_id.is_nil()).then_some(user_id)),
        )
        .join(
            JoinType::LeftJoin,
            Sessions,
            SessionCol::Id.eq((!session_id.trim().is_empty()).then_some(session_id)),
        );

    let row = fetch_optional::<super::PlaybackItemContextQueryRow>(
        &orm_db(pool),
        select.build(DbBackend::Postgres),
    )
    .await?;
    Ok(row.map(PlaybackItemContext::from))
}

pub async fn insert_activity(pool: &PgPool, entry: &NewPlaybackActivity) -> DbResult<i64> {
    // Resolve the nullable FK inside the INSERT. A concurrent delete either wins
    // first (the subquery returns NULL) or follows the FK's ON DELETE SET NULL.
    // The raw ID and name are historical facts in both cases.
    let user = Users::find()
        .select_only()
        .column(UserCol::Id)
        .filter(UserCol::Id.eq(entry.user_id))
        .lock(LockType::KeyShare)
        .into_query();
    let play = entry.play_duration_secs.max(0);
    let fields = [
        (Column::StartedAt, Expr::val(entry.started_at)),
        (Column::UpdatedAt, Expr::val(entry.updated_at)),
        (Column::UserId, Expr::SubQuery(None, Box::new(user.into()))),
        (Column::UserIdRaw, Expr::val(entry.user_id_raw.clone())),
        (
            Column::UserNameSnapshot,
            Expr::val(entry.user_name_snapshot.clone()),
        ),
        (Column::ItemId, Expr::val(entry.item_id)),
        (Column::EntityId, Expr::val(entry.entity_id)),
        (Column::SeriesId, Expr::val(entry.series_id)),
        (Column::SeriesName, Expr::val(entry.series_name.clone())),
        (Column::ItemType, Expr::val(entry.item_type.clone())),
        (Column::ItemName, Expr::val(entry.item_name.clone())),
        (
            Column::PlaybackMethod,
            Expr::val(entry.playback_method.clone()),
        ),
        (
            Column::TranscodeReasons,
            Expr::val(entry.transcode_reasons.clone()),
        ),
        (Column::ClientName, Expr::val(entry.client_name.clone())),
        (Column::DeviceId, Expr::val(entry.device_id.clone())),
        (Column::DeviceName, Expr::val(entry.device_name.clone())),
        (
            Column::RemoteAddress,
            Expr::val(entry.remote_address.clone()),
        ),
        (Column::PlayDurationSecs, Expr::val(play)),
        (
            Column::PauseDurationSecs,
            Expr::val(entry.pause_duration_secs.clamp(0, play)),
        ),
    ];
    let mut insert = Query::insert();
    insert
        .into_table(PlaybackActivity)
        .columns(fields.iter().map(|(column, _)| *column))
        .values(fields.into_iter().map(|(_, value)| value))
        .map_err(|err| DbError::InternalError(err.to_string()))?
        .returning_col(Column::Id);
    orm_db(pool)
        .query_one(&insert)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| DbError::InternalError("Activity INSERT returned no row".into()))?
        .try_get_by_index(0)
        .map_err(orm_err)
}

// A single conflict statement cannot update the same row twice. Preserve
// the first snapshot and merge longer play times and newly resolved IDs.
fn deduplicate_imports(
    entries: &[ImportedPlaybackActivity],
) -> (Vec<ImportedPlaybackActivity>, usize) {
    let mut dedup = BTreeMap::new();
    let mut conflicts = 0;
    for entry in entries {
        let existing = dedup
            .entry(&entry.source_import_key)
            .or_insert_with(|| entry.clone());
        // Same ownership rule as ON CONFLICT, before merging any observations.
        if existing.user_id != entry.user_id {
            conflicts += 1;
            continue;
        }
        existing.play_duration_secs = existing.play_duration_secs.max(entry.play_duration_secs);
        existing.updated_at = existing.updated_at.max(entry.updated_at);
        existing.item_id = entry.item_id.or(existing.item_id);
        existing.entity_id = entry.entity_id.or(existing.entity_id);
        existing.series_id = entry.series_id.or(existing.series_id);
        if entry.series_name.is_some() {
            existing.series_name.clone_from(&entry.series_name);
        }
    }
    let entries = dedup
        .into_values()
        .map(|mut entry| {
            entry.updated_at = truncate_to_micros(entry.updated_at.max(entry.started_at));
            entry.started_at = truncate_to_micros(entry.started_at);
            entry.play_duration_secs = entry.play_duration_secs.max(0);
            entry
        })
        .collect();
    (entries, conflicts)
}

#[derive(FromQueryResult)]
struct ImportOutcome {
    inserted: Option<bool>,
}

/// Upsert imported history monotonically and skip conflicts owned by other users.
pub async fn insert_imported_activities_batch(
    pool: &PgPool,
    entries: &[ImportedPlaybackActivity],
) -> DbResult<ImportPlaybackHistoryResult> {
    if entries.is_empty() {
        return Ok(ImportPlaybackHistoryResult::default());
    }
    let (entries, conflicts) = deduplicate_imports(entries);
    let total = entries.len();
    let mut users: Vec<_> = entries.iter().map(|e| e.user_id).collect();
    users.sort_unstable();
    users.dedup();
    let payload = serde_json::to_value(&entries)
        .map_err(|e| DbError::InternalError(format!("serialize playback imports: {e}")))?;
    // arch-guard: allow-raw-sql(PG jsonb_to_recordset upsert with partial import key conflict and OLD outcome)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH incoming AS (
           SELECT inc.*, EXISTS (
               SELECT 1 FROM playback_activity p
               WHERE p.source_import_key = inc.source_import_key AND p.user_id = inc.user_id
                 AND p.play_duration_secs >= inc.play_duration_secs
                 AND p.updated_at >= inc.updated_at
                 AND (inc.item_id IS NULL OR p.item_id = inc.item_id)
                 AND (inc.entity_id IS NULL OR p.entity_id = inc.entity_id)
                 AND (inc.series_id IS NULL OR p.series_id = inc.series_id)
                 AND (inc.series_name IS NULL OR p.series_name = inc.series_name)
           ) AS unchanged
           FROM jsonb_to_recordset($1::jsonb) AS inc(
               source_import_key text, started_at timestamptz, updated_at timestamptz,
               user_id uuid, user_id_raw text, user_name_snapshot text,
               item_id bigint, entity_id bigint, series_id bigint, series_name text,
               item_type text, item_name text, playback_method text, remote_address text,
               play_duration_secs integer
           )
           ), written AS (
           INSERT INTO playback_activity (
               source_import_key, started_at, updated_at,
               user_id, user_id_raw, user_name_snapshot,
               item_id, entity_id, series_id, series_name,
               item_type, item_name, playback_method, remote_address, play_duration_secs
           )
           SELECT source_import_key, started_at, updated_at, user_id, user_id_raw,
                  user_name_snapshot, item_id, entity_id, series_id, series_name,
                  item_type, item_name, playback_method, remote_address, play_duration_secs
           FROM incoming WHERE NOT unchanged
           ORDER BY source_import_key COLLATE "C"
           ON CONFLICT (source_import_key) WHERE source_import_key IS NOT NULL
           DO UPDATE SET
               play_duration_secs = GREATEST(playback_activity.play_duration_secs, EXCLUDED.play_duration_secs),
               updated_at = GREATEST(playback_activity.updated_at, EXCLUDED.updated_at),
               item_id = COALESCE(EXCLUDED.item_id, playback_activity.item_id),
               entity_id = COALESCE(EXCLUDED.entity_id, playback_activity.entity_id),
               series_id = COALESCE(EXCLUDED.series_id, playback_activity.series_id),
               series_name = COALESCE(EXCLUDED.series_name, playback_activity.series_name)
           WHERE playback_activity.user_id = EXCLUDED.user_id
           RETURNING OLD.id IS NULL AS inserted
           )
           SELECT inserted FROM written
           UNION ALL SELECT NULL FROM incoming WHERE unchanged"#,
        [payload.into()],
    );
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    // Unmatched history can legitimately have no local media. Revalidate
    // resolved version/owner pairs before pinning the dependent users.
    let ids: Vec<_> = entries.iter().filter_map(|e| e.item_id).collect();
    if !ids.is_empty() {
        let owners: BTreeMap<_, _> =
            crate::repo::user_data_key::lock_version_entity_ids_orm(&tx, &ids)
                .await?
                .into_iter()
                .collect();
        if entries
            .iter()
            .filter_map(|e| e.item_id.zip(e.entity_id))
            .any(|(v, e)| owners.get(&v) != Some(&e))
        {
            return Err(DbError::Conflict(
                "Playback item changed during import".into(),
            ));
        }
    }
    if crate::repo::locks::pin_users_ordered(&tx, &users).await? != users {
        return Err(DbError::Conflict(
            "Playback user disappeared during import".into(),
        ));
    }
    let outcomes = fetch_all::<ImportOutcome>(&tx, stmt).await?;
    tx.commit().await.map_err(orm_err)?;
    let inserted = outcomes
        .iter()
        .filter(|row| row.inserted == Some(true))
        .count();
    let unchanged = outcomes.iter().filter(|row| row.inserted.is_none()).count();
    Ok(ImportPlaybackHistoryResult {
        inserted,
        updated: outcomes.len() - inserted - unchanged,
        unchanged,
        conflict_skipped: conflicts + total.saturating_sub(outcomes.len()),
    })
}

/// Apply a batch atomically in one round trip, in activity ID order.
pub async fn update_activity_batch(
    pool: &PgPool,
    updates: &[ActivityDurationUpdate],
) -> DbResult<()> {
    if updates.is_empty() {
        return Ok(());
    }
    let updates: Vec<_> = latest_activity_updates(updates)
        .into_values()
        .cloned()
        .map(|mut update| {
            update.updated_at = truncate_to_micros(update.updated_at);
            update.play_duration_secs = update.play_duration_secs.max(0);
            update.pause_duration_secs = update
                .pause_duration_secs
                .clamp(0, update.play_duration_secs);
            update
        })
        .collect();
    let payload = serde_json::to_value(updates)
        .map_err(|e| DbError::InternalError(format!("serialize playback updates: {e}")))?;
    // arch-guard: allow-raw-sql(PG UPDATE FROM jsonb_to_recordset for atomic per-activity duration and method changes)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"UPDATE playback_activity AS pa
           SET play_duration_secs = batch.play_duration_secs,
               pause_duration_secs = batch.pause_duration_secs,
               playback_method = COALESCE(batch.playback_method, pa.playback_method),
               updated_at = batch.updated_at
           FROM jsonb_to_recordset($1::jsonb) AS batch(
               id bigint, play_duration_secs integer, pause_duration_secs integer,
               playback_method text, updated_at timestamptz
           )
           WHERE pa.id = batch.id
             AND pa.updated_at <= batch.updated_at
             AND (pa.updated_at, pa.play_duration_secs, pa.pause_duration_secs, pa.playback_method)
                 IS DISTINCT FROM (batch.updated_at, batch.play_duration_secs, batch.pause_duration_secs,
                                   COALESCE(batch.playback_method, pa.playback_method))"#,
        [payload.into()],
    );
    orm_db(pool).execute_raw(stmt).await.map_err(orm_err)?;
    Ok(())
}

pub async fn delete_activity(pool: &PgPool, id: i64) -> DbResult<bool> {
    let result = PlaybackActivity::delete_by_id(id)
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected > 0)
}

pub async fn delete_activities(pool: &PgPool, ids: &[i64]) -> DbResult<u64> {
    if ids.is_empty() {
        return Ok(0);
    }
    let result = PlaybackActivity::delete_many()
        .filter(col_eq_any(Column::Id, ids.to_vec()))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected)
}

/// Deletes expired activity rows in bounded batches, checking optional task
/// cancellation between batches.
pub async fn delete_older_than_batched(
    pool: &PgPool,
    cutoff: DateTime<Utc>,
    batch_size: i64,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> DbResult<u64> {
    let db = orm_db(pool);
    let batch_size = batch_size.clamp(100, 10_000) as u64;
    let doomed = PlaybackActivity::find()
        .select_only()
        .column(Column::Id)
        .filter(Column::StartedAt.lt(cutoff))
        .order_by_asc(Column::StartedAt)
        .order_by_asc(Column::Id)
        .limit(batch_size)
        .into_query();
    let mut total_deleted = 0u64;
    while !cancel_rx.is_some_and(|rx| *rx.borrow()) {
        let result = PlaybackActivity::delete_many()
            .filter(Column::Id.in_subquery(doomed.clone()))
            .exec(&db)
            .await
            .map_err(orm_err)?;
        total_deleted = total_deleted.saturating_add(result.rows_affected);
        if result.rows_affected < batch_size {
            break;
        }
    }
    Ok(total_deleted)
}

pub async fn delete_unknown_users(pool: &PgPool) -> DbResult<u64> {
    use sea_orm::ExprTrait;
    let raw_id = Expr::cust_with_expr("REPLACE($1::text, '-', '')", UserCol::Id.into_expr());
    let known = Query::select()
        .expr(Expr::val(1))
        .from(Users)
        .and_where(raw_id.eq(Column::UserIdRaw.into_expr()))
        .to_owned();
    let result = PlaybackActivity::delete_many()
        // A live FK is definitive. Only raw-only snapshots need the legacy lookup.
        .filter(Column::UserId.is_null())
        .filter(Expr::not_exists(known))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected)
}
