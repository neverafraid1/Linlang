//! Repository for `sessions` and `session_access_tokens` tables.

use chrono::{DateTime, Utc};
use emby_core::error::AppResult;
use sea_orm::{
    ActiveValue::{NotSet, Set},
    ColumnTrait, Condition, ConnectionTrait, DbBackend, EntityTrait, FromQueryResult, JoinType,
    QueryFilter, QueryOrder, QuerySelect, RelationTrait, Statement, TransactionTrait,
    sea_query::{Expr, OnConflict},
};
use serde_json::Value as JsonValue;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::{
        session_access_tokens::{
            ActiveModel as TokenActiveModel, Column as TokenColumn, Entity as SessionAccessTokens,
        },
        sessions::{ActiveModel, Column, Entity as Sessions, Model, Relation},
        users,
    },
    models::SessionRow,
    orm::{col_eq_any, orm_db, orm_err},
};

fn model_to_row(m: Model) -> SessionRow {
    SessionRow {
        id: m.id,
        user_id: m.user_id,
        device_id: m.device_id,
        device_name: m.device_name,
        client_name: m.client_name,
        client_version: m.client_version,
        app_version: m.app_version,
        remote_end_point: m.remote_end_point,
        last_activity_date: m.last_activity_date.with_timezone(&Utc),
        now_playing_item_id: m.now_playing_item_id,
        now_playing_position_ticks: m.now_playing_position_ticks,
        is_active: m.is_active,
        capabilities: m.capabilities,
        created_at: m.created_at.with_timezone(&Utc),
    }
}

pub async fn get_by_token(pool: &PgPool, token: &str) -> AppResult<Option<SessionRow>> {
    let row = Sessions::find()
        .join(JoinType::InnerJoin, Relation::SessionAccessTokens.def())
        .filter(TokenColumn::Token.eq(token))
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

pub async fn get_by_id(pool: &PgPool, id: &str) -> AppResult<Option<SessionRow>> {
    let row = Sessions::find_by_id(id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

/// Literal `sessions.is_active = TRUE` predicate so PostgreSQL's generic
/// prepared-statement planner always matches partial index `idx_sessions_active`
/// (`WHERE (is_active = true)`).
fn session_is_active_expr() -> sea_orm::sea_query::SimpleExpr {
    Expr::cust("sessions.is_active = TRUE")
}

pub async fn get_active(pool: &PgPool) -> AppResult<Vec<SessionRow>> {
    let rows = Sessions::find()
        .filter(session_is_active_expr())
        .order_by_desc(Column::LastActivityDate)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

/// Read one active session by its canonical ID instead of materializing the
/// complete active-session list for `/Sessions?Id=...` requests.
pub async fn get_active_by_id(pool: &PgPool, id: &str) -> AppResult<Option<SessionRow>> {
    let row = Sessions::find()
        .filter(Column::Id.eq(id))
        .filter(session_is_active_expr())
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

/// Device-scoped session polling is common in client management screens.
/// Keep the response ordering identical to the unfiltered active-session
/// query while allowing PostgreSQL to use the device lookup index first.
pub async fn get_active_by_device(pool: &PgPool, device_id: &str) -> AppResult<Vec<SessionRow>> {
    let rows = Sessions::find()
        .filter(Column::DeviceId.eq(device_id))
        .filter(session_is_active_expr())
        .order_by_desc(Column::LastActivityDate)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

pub async fn get_latest_active_by_device(
    pool: &PgPool,
    device_id: &str,
) -> AppResult<Option<SessionRow>> {
    let row = Sessions::find()
        .filter(Column::DeviceId.eq(device_id))
        .filter(session_is_active_expr())
        .order_by_desc(Column::LastActivityDate)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

pub async fn get_active_by_user_and_device(
    pool: &PgPool,
    user_id: Uuid,
    device_id: &str,
) -> AppResult<Option<SessionRow>> {
    let row = Sessions::find()
        .filter(Column::UserId.eq(user_id))
        .filter(Column::DeviceId.eq(device_id))
        .filter(session_is_active_expr())
        .order_by_desc(Column::LastActivityDate)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

#[allow(clippy::too_many_arguments)]
async fn upsert_session_row<C: ConnectionTrait>(
    conn: &C,
    session_id: &str,
    user_id: Option<Uuid>,
    device_id: &str,
    device_name: Option<&str>,
    client_name: Option<&str>,
    client_version: Option<&str>,
    app_version: Option<&str>,
    remote_end_point: Option<&str>,
    capabilities: &JsonValue,
) -> AppResult<()> {
    let model = ActiveModel {
        id: Set(session_id.to_owned()),
        user_id: Set(user_id),
        device_id: Set(device_id.to_owned()),
        device_name: Set(device_name.map(str::to_owned)),
        client_name: Set(client_name.map(str::to_owned)),
        client_version: Set(client_version.map(str::to_owned)),
        app_version: Set(app_version.map(str::to_owned)),
        remote_end_point: Set(remote_end_point.map(str::to_owned)),
        last_activity_date: NotSet,
        now_playing_item_id: NotSet,
        now_playing_position_ticks: NotSet,
        is_active: Set(true),
        capabilities: Set(capabilities.clone()),
        created_at: NotSet,
    };

    Sessions::insert(model)
        .on_conflict(
            OnConflict::column(Column::Id)
                .value(
                    Column::UserId,
                    Expr::cust("COALESCE(EXCLUDED.user_id, sessions.user_id)"),
                )
                .update_column(Column::DeviceId)
                .value(
                    Column::DeviceName,
                    Expr::cust("COALESCE(EXCLUDED.device_name, sessions.device_name)"),
                )
                .value(
                    Column::ClientName,
                    Expr::cust("COALESCE(EXCLUDED.client_name, sessions.client_name)"),
                )
                .value(
                    Column::ClientVersion,
                    Expr::cust("COALESCE(EXCLUDED.client_version, sessions.client_version)"),
                )
                .value(
                    Column::AppVersion,
                    Expr::cust("COALESCE(EXCLUDED.app_version, sessions.app_version)"),
                )
                .value(
                    Column::RemoteEndPoint,
                    Expr::cust("COALESCE(EXCLUDED.remote_end_point, sessions.remote_end_point)"),
                )
                .value(Column::LastActivityDate, Expr::current_timestamp())
                .value(Column::IsActive, Expr::val(true))
                .to_owned(),
        )
        .exec(conn)
        .await
        .map_err(orm_err)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn insert(
    pool: &PgPool,
    session_id: &str,
    user_id: Option<Uuid>,
    device_id: &str,
    device_name: Option<&str>,
    client_name: Option<&str>,
    client_version: Option<&str>,
    app_version: Option<&str>,
    remote_end_point: Option<&str>,
    capabilities: &JsonValue,
) -> AppResult<()> {
    upsert_session_row(
        &orm_db(pool),
        session_id,
        user_id,
        device_id,
        device_name,
        client_name,
        client_version,
        app_version,
        remote_end_point,
        capabilities,
    )
    .await
}

/// Atomically upsert a session row and issue its access token in one transaction.
#[allow(clippy::too_many_arguments)]
pub async fn upsert_with_access_token(
    pool: &PgPool,
    session_id: &str,
    user_id: Option<Uuid>,
    device_id: &str,
    device_name: Option<&str>,
    client_name: Option<&str>,
    client_version: Option<&str>,
    app_version: Option<&str>,
    remote_end_point: Option<&str>,
    capabilities: &JsonValue,
    token: &str,
) -> AppResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    upsert_session_row(
        &tx,
        session_id,
        user_id,
        device_id,
        device_name,
        client_name,
        client_version,
        app_version,
        remote_end_point,
        capabilities,
    )
    .await?;
    let token_model = TokenActiveModel {
        token: Set(token.to_owned()),
        session_id: Set(session_id.to_owned()),
        created_at: NotSet,
    };
    SessionAccessTokens::insert(token_model)
        .on_conflict(
            OnConflict::column(TokenColumn::Token)
                .update_column(TokenColumn::SessionId)
                .to_owned(),
        )
        .exec(&tx)
        .await
        .map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

pub async fn access_token_for_session(
    pool: &PgPool,
    session_id: &str,
) -> AppResult<Option<String>> {
    SessionAccessTokens::find()
        .select_only()
        .column(TokenColumn::Token)
        .filter(TokenColumn::SessionId.eq(session_id))
        .order_by_asc(TokenColumn::CreatedAt)
        .into_tuple::<String>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn update_now_playing(
    pool: &PgPool,
    session_id: &str,
    item_id: Option<i64>,
    position_ticks: Option<i64>,
) -> AppResult<()> {
    Sessions::update_many()
        .col_expr(Column::NowPlayingItemId, Expr::val(item_id))
        .col_expr(Column::NowPlayingPositionTicks, Expr::val(position_ticks))
        .col_expr(Column::LastActivityDate, Expr::current_timestamp())
        .filter(Column::Id.eq(session_id))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

/// Clears `now_playing_item_id` / `now_playing_position_ticks` only if the
/// session is currently playing `expected_item_id` (or if `expected_item_id`
/// is `None` for anonymous stops). Returns `true` if the session row matched.
pub async fn clear_now_playing_if_matches(
    pool: &PgPool,
    session_id: &str,
    expected_item_id: Option<i64>,
) -> AppResult<bool> {
    let mut upd = Sessions::update_many()
        .col_expr(Column::NowPlayingItemId, Expr::val(Option::<i64>::None))
        .col_expr(
            Column::NowPlayingPositionTicks,
            Expr::val(Option::<i64>::None),
        )
        .col_expr(Column::LastActivityDate, Expr::current_timestamp())
        .filter(Column::Id.eq(session_id));

    if let Some(expected) = expected_item_id {
        upd = upd.filter(
            Condition::any()
                .add(Column::NowPlayingItemId.is_null())
                .add(Column::NowPlayingItemId.eq(expected)),
        );
    }

    let res = upd.exec(&orm_db(pool)).await.map_err(orm_err)?;
    Ok(res.rows_affected > 0)
}

/// Applies the newest reported position for each active playback session.
pub async fn update_now_playing_positions_batch(
    pool: &PgPool,
    updates: &[(String, i64, i64)],
) -> AppResult<u64> {
    if updates.is_empty() {
        return Ok(0);
    }

    let session_ids: Vec<String> = updates.iter().map(|(sid, _, _)| sid.clone()).collect();
    let item_ids: Vec<i64> = updates.iter().map(|(_, iid, _)| *iid).collect();
    let positions: Vec<i64> = updates.iter().map(|(_, _, pos)| *pos).collect();

    // arch-guard: allow-raw-sql(PG18 3-array UNNEST batch update guarded by live now_playing_item_id)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH updates AS (
                SELECT *
                FROM UNNEST($1::text[], $2::bigint[], $3::bigint[])
                    AS incoming(session_id, item_id, position_ticks)
            )
            UPDATE sessions AS session
            SET now_playing_position_ticks = updates.position_ticks
            FROM updates
            WHERE session.id = updates.session_id
              AND session.now_playing_item_id = updates.item_id"#,
        [session_ids.into(), item_ids.into(), positions.into()],
    );
    let res = orm_db(pool).execute_raw(stmt).await.map_err(orm_err)?;
    Ok(res.rows_affected())
}

pub async fn clear_stale_now_playing(pool: &PgPool, older_than: DateTime<Utc>) -> AppResult<u64> {
    let res = Sessions::update_many()
        .col_expr(Column::NowPlayingItemId, Expr::val(Option::<i64>::None))
        .col_expr(
            Column::NowPlayingPositionTicks,
            Expr::val(Option::<i64>::None),
        )
        .filter(Column::NowPlayingItemId.is_not_null())
        .filter(Column::LastActivityDate.lt(older_than.fixed_offset()))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(res.rows_affected)
}

/// Atomically revoke an access token and mark its backing session inactive
/// in a single CTE statement so logout cannot leave a live token on an
/// inactive session.
pub async fn logout_by_access_token(pool: &PgPool, token: &str) -> AppResult<()> {
    // arch-guard: allow-raw-sql(single-statement DELETE RETURNING CTE coupled with sessions UPDATE)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH revoked AS (
               DELETE FROM session_access_tokens
               WHERE token = $1
               RETURNING session_id
           )
           UPDATE sessions AS session
           SET is_active = FALSE,
               last_activity_date = NOW()
           FROM revoked
           WHERE session.id = revoked.session_id"#,
        [token.into()],
    );
    orm_db(pool).execute_raw(stmt).await.map_err(orm_err)?;
    Ok(())
}

#[derive(Debug, FromQueryResult)]
struct RevokedSessionTokenRow {
    session_id: String,
    token: Option<String>,
}

/// Atomically delete access tokens and mark sessions inactive for `user_id`
/// (excluding `keep_session_id` when `Some`), returning affected
/// `(session_id, access_token)` pairs in a single CTE statement.
pub async fn revoke_for_user_except(
    pool: &PgPool,
    user_id: Uuid,
    keep_session_id: Option<&str>,
) -> AppResult<Vec<(String, Option<String>)>> {
    // arch-guard: allow-raw-sql(atomic multi-CTE DELETE USING + UPDATE RETURNING session revocation)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"WITH revoked_tokens AS (
               DELETE FROM session_access_tokens AS tokens
               USING sessions
               WHERE tokens.session_id = sessions.id
                 AND sessions.user_id = $1
                 AND ($2::text IS NULL OR sessions.id <> $2)
               RETURNING tokens.session_id, tokens.token
           ),
           deactivated_sessions AS (
               UPDATE sessions
               SET is_active = FALSE,
                   now_playing_item_id = NULL,
                   now_playing_position_ticks = NULL,
                   last_activity_date = NOW()
               WHERE user_id = $1
                 AND ($2::text IS NULL OR id <> $2)
                 AND (is_active = TRUE OR id IN (SELECT session_id FROM revoked_tokens))
               RETURNING id
           )
           SELECT ds.id AS session_id, rt.token
           FROM deactivated_sessions ds
           LEFT JOIN revoked_tokens rt ON rt.session_id = ds.id
           UNION
           SELECT rt.session_id, rt.token
           FROM revoked_tokens rt"#,
        [user_id.into(), keep_session_id.map(str::to_owned).into()],
    );
    let rows = RevokedSessionTokenRow::find_by_statement(stmt)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(|r| (r.session_id, r.token)).collect())
}

/// Batch-touch `sessions.last_activity_date` and monotonically advance owning
/// `users.last_activity_at` in canonical `users (ORDER BY id) -> sessions` lock order.
pub async fn touch_batch(pool: &PgPool, session_ids: &[String]) -> AppResult<()> {
    if session_ids.is_empty() {
        return Ok(());
    }
    let now = Utc::now().fixed_offset();
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let user_ids = Sessions::find()
        .select_only()
        .column(Column::UserId)
        .distinct()
        .filter(col_eq_any(Column::Id, session_ids.to_vec()))
        .filter(Column::UserId.is_not_null())
        .order_by_asc(Column::UserId)
        .into_tuple::<Uuid>()
        .all(&tx)
        .await
        .map_err(orm_err)?;

    if !user_ids.is_empty() {
        let locked_user_ids = users::Entity::find()
            .select_only()
            .column(users::Column::Id)
            .filter(col_eq_any(users::Column::Id, user_ids))
            .order_by_asc(users::Column::Id)
            .lock_exclusive()
            .into_tuple::<Uuid>()
            .all(&tx)
            .await
            .map_err(orm_err)?;

        if !locked_user_ids.is_empty() {
            users::Entity::update_many()
                .col_expr(
                    users::Column::LastActivityAt,
                    Expr::cust_with_values("GREATEST(COALESCE(last_activity_at, $1), $1)", [now]),
                )
                .filter(col_eq_any(users::Column::Id, locked_user_ids))
                .exec(&tx)
                .await
                .map_err(orm_err)?;
        }
    }

    Sessions::update_many()
        .col_expr(
            Column::LastActivityDate,
            Expr::cust_with_values("GREATEST(COALESCE(last_activity_date, $1), $1)", [now]),
        )
        .filter(col_eq_any(Column::Id, session_ids.to_vec()))
        .exec(&tx)
        .await
        .map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

pub async fn delete_old(pool: &PgPool, older_than: DateTime<Utc>) -> AppResult<u64> {
    let res = Sessions::delete_many()
        .filter(Column::LastActivityDate.lt(older_than.fixed_offset()))
        .filter(Column::IsActive.eq(false))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(res.rows_affected)
}

pub async fn timeout_inactive(pool: &PgPool, cutoff: DateTime<Utc>) -> AppResult<Vec<String>> {
    let updated = Sessions::update_many()
        .col_expr(Column::IsActive, Expr::val(false))
        .filter(session_is_active_expr())
        .filter(Column::LastActivityDate.lt(cutoff.fixed_offset()))
        .exec_with_returning(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(updated.into_iter().map(|m| m.id).collect())
}

pub async fn update_capabilities(
    pool: &PgPool,
    session_id: &str,
    capabilities: &JsonValue,
) -> AppResult<()> {
    Sessions::update_many()
        .col_expr(Column::Capabilities, Expr::val(capabilities.clone()))
        .filter(Column::Id.eq(session_id))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}
