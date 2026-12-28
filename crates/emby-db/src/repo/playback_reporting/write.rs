use std::collections::BTreeMap;

use crate::error::{DbError, DbResult};
use crate::projections::media_item::Catalog;
use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, Condition, ConnectionTrait, DbBackend, EntityTrait, FromQueryResult, JoinType,
    QueryFilter, QueryOrder, QuerySelect, QueryTrait, Statement,
    sea_query::{Alias, Expr, Query, extension::postgres::PgExpr},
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
        playback_activity::{ActiveModel, Column, Entity as PlaybackActivity},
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
    let se = Alias::new("series_entity");
    let series_name = Expr::cust_with_exprs(
        "COALESCE(NULLIF($1, ''), NULLIF($2, ''))",
        [
            Expr::col((se.clone(), EntCol::Name)),
            EntCol::ExtraData.into_expr().cast_json_field("SeriesName"),
        ],
    );
    let mut select = MediaVersions::find_by_id(item_id)
        .select_only()
        .column_as(VerCol::Id, "item_id")
        .column(VerCol::EntityId)
        .expr(Expr::col((MediaEntities, Catalog::SeriesId)))
        .column_as(series_name, "series_name")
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
        .join_as(
            JoinType::LeftJoin,
            MediaEntities,
            se.clone(),
            Expr::col((se, EntCol::Id)).equals((MediaEntities, Catalog::SeriesEntityId)),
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
    let db = orm_db(pool);
    let play = entry.play_duration_secs.max(0);
    let model = |user_id| ActiveModel {
        started_at: Set(entry.started_at.into()),
        updated_at: Set(entry.updated_at.into()),
        user_id: Set(user_id),
        user_id_raw: Set(entry.user_id_raw.clone()),
        user_name_snapshot: Set(entry.user_name_snapshot.clone()),
        item_id: Set(entry.item_id),
        entity_id: Set(entry.entity_id),
        series_id: Set(entry.series_id),
        series_name: Set(entry.series_name.clone()),
        item_type: Set(entry.item_type.clone()),
        item_name: Set(entry.item_name.clone()),
        playback_method: Set(entry.playback_method.clone()),
        transcode_reasons: Set(entry.transcode_reasons.clone()),
        client_name: Set(entry.client_name.clone()),
        device_id: Set(entry.device_id.clone()),
        device_name: Set(entry.device_name.clone()),
        remote_address: Set(entry.remote_address.clone()),
        play_duration_secs: Set(play),
        pause_duration_secs: Set(entry.pause_duration_secs.clamp(0, play)),
        ..Default::default()
    };
    let result = PlaybackActivity::insert(model(entry.user_id))
        .exec(&db)
        .await
        .map_err(orm_err);
    match result {
        Ok(row) => Ok(row.last_insert_id),
        Err(err) if entry.user_id.is_some() && err.sqlstate_code().as_deref() == Some("23503") => {
            // A concurrent user deletion must not discard the raw ID or snapshot.
            let row = PlaybackActivity::insert(model(None))
                .exec(&db)
                .await
                .map_err(orm_err)?;
            Ok(row.last_insert_id)
        }
        Err(err) => Err(err),
    }
}

// A single conflict statement cannot update the same row twice. Preserve
// the first snapshot and merge longer play times and newly resolved IDs.
fn deduplicate_imports(entries: &[ImportedPlaybackActivity]) -> Vec<ImportedPlaybackActivity> {
    let mut dedup = BTreeMap::new();
    for entry in entries {
        let existing = dedup
            .entry(&entry.source_import_key)
            .or_insert_with(|| entry.clone());
        if entry.play_duration_secs > existing.play_duration_secs {
            existing.play_duration_secs = entry.play_duration_secs;
            existing.updated_at = existing.updated_at.max(entry.updated_at);
        }
        if existing.item_id.is_none() && entry.item_id.is_some() {
            existing.item_id = entry.item_id;
            existing.entity_id = entry.entity_id;
            existing.series_id = entry.series_id;
            existing.series_name.clone_from(&entry.series_name);
        }
    }
    dedup
        .into_values()
        .map(|mut entry| {
            entry.updated_at = truncate_to_micros(entry.updated_at.max(entry.started_at));
            entry.started_at = truncate_to_micros(entry.started_at);
            entry.play_duration_secs = entry.play_duration_secs.max(0);
            entry
        })
        .collect()
}

#[derive(FromQueryResult)]
struct ImportOutcome {
    inserted: bool,
}

/// Upsert imported history monotonically and skip conflicts owned by other users.
pub async fn insert_imported_activities_batch(
    pool: &PgPool,
    entries: &[ImportedPlaybackActivity],
) -> DbResult<ImportPlaybackHistoryResult> {
    if entries.is_empty() {
        return Ok(ImportPlaybackHistoryResult::default());
    }
    let entries = deduplicate_imports(entries);
    let total = entries.len();
    let payload = serde_json::to_value(entries)
        .map_err(|e| DbError::InternalError(format!("serialize playback imports: {e}")))?;
    // arch-guard: allow-raw-sql(PG jsonb_to_recordset upsert with partial import key conflict and xmax outcome)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"INSERT INTO playback_activity (
               source_import_key, started_at, updated_at,
               user_id, user_id_raw, user_name_snapshot,
               item_id, entity_id, series_id, series_name,
               item_type, item_name, playback_method, remote_address, play_duration_secs
           )
           SELECT inc.*
           FROM jsonb_to_recordset($1::jsonb) AS inc(
               source_import_key text, started_at timestamptz, updated_at timestamptz,
               user_id uuid, user_id_raw text, user_name_snapshot text,
               item_id bigint, entity_id bigint, series_id bigint, series_name text,
               item_type text, item_name text, playback_method text, remote_address text,
               play_duration_secs integer
           )
           ORDER BY inc.source_import_key COLLATE "C"
           ON CONFLICT (source_import_key) WHERE source_import_key IS NOT NULL
           DO UPDATE SET
               play_duration_secs = GREATEST(playback_activity.play_duration_secs, EXCLUDED.play_duration_secs),
               updated_at = GREATEST(playback_activity.updated_at, EXCLUDED.updated_at),
               item_id = COALESCE(playback_activity.item_id, EXCLUDED.item_id),
               entity_id = COALESCE(playback_activity.entity_id, EXCLUDED.entity_id),
               series_id = COALESCE(playback_activity.series_id, EXCLUDED.series_id),
               series_name = COALESCE(playback_activity.series_name, EXCLUDED.series_name)
           WHERE playback_activity.user_id = EXCLUDED.user_id
           RETURNING (xmax = 0) AS inserted"#,
        [payload.into()],
    );
    let outcomes = fetch_all::<ImportOutcome>(&orm_db(pool), stmt).await?;
    let inserted = outcomes.iter().filter(|row| row.inserted).count();
    Ok(ImportPlaybackHistoryResult {
        inserted,
        updated: outcomes.len() - inserted,
        conflict_skipped: total.saturating_sub(outcomes.len()),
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
           WHERE pa.id = batch.id"#,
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
        .filter(
            Condition::any()
                .add(Column::UserIdRaw.eq(""))
                .add(Expr::not_exists(known)),
        )
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected)
}
