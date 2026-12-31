//! Repository for `sessions` and `session_access_tokens` tables.

use crate::error::{DbError, DbResult};
use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait,
    ExprTrait, JoinType, QueryFilter, QueryOrder, QuerySelect, RelationTrait, Statement,
    TransactionTrait,
    sea_query::{Expr, LockType, OnConflict, Query},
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
    repo::locks::lock_id_exists,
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

query_result! {
    /// Fields consumed when accepting an access token. Session management
    /// loads playback state and capabilities separately.
    #[derive(Debug)]
    pub struct TokenSession {
        pub id: String,
        pub user_id: Option<Uuid>,
        pub device_id: String,
        pub device_name: Option<String>,
        pub client_name: Option<String>,
        pub client_version: Option<String>,
        pub app_version: Option<String>,
        pub remote_end_point: Option<String>,
        pub is_active: bool,
    }

    #[derive(sea_orm::DerivePartialModel)]
    #[sea_orm(entity = "Sessions")]
    struct TokenSessionQueryRow;
}

pub async fn get_by_token(pool: &PgPool, token: &str) -> DbResult<Option<TokenSession>> {
    Sessions::find()
        .join(JoinType::InnerJoin, Relation::SessionAccessTokens.def())
        .filter(TokenColumn::Token.eq(token))
        .into_partial_model::<TokenSessionQueryRow>()
        .one(&orm_db(pool))
        .await
        .map(|row| row.map(Into::into))
        .map_err(orm_err)
}

pub async fn get_by_id(pool: &PgPool, id: &str) -> DbResult<Option<SessionRow>> {
    let row = Sessions::find_by_id(id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

query_result! {
    /// Client identity for delayed playback events, including ended sessions.
    #[derive(Debug)]
    pub struct SessionClient {
        pub device_id: String,
        pub device_name: Option<String>,
        pub client_name: Option<String>,
        pub app_version: Option<String>,
        pub remote_end_point: Option<String>,
    }

    #[derive(sea_orm::DerivePartialModel)]
    #[sea_orm(entity = "Sessions")]
    struct SessionClientQueryRow;
}

pub async fn client_by_id(pool: &PgPool, id: &str) -> DbResult<Option<SessionClient>> {
    Sessions::find_by_id(id)
        .into_partial_model::<SessionClientQueryRow>()
        .one(&orm_db(pool))
        .await
        .map(|row| row.map(Into::into))
        .map_err(orm_err)
}

/// A position-less heartbeat only needs the matching item's last position.
pub async fn now_playing_position(
    pool: &PgPool,
    id: &str,
) -> DbResult<Option<(Option<i64>, Option<i64>)>> {
    Sessions::find_by_id(id)
        .select_only()
        .columns([Column::NowPlayingItemId, Column::NowPlayingPositionTicks])
        .into_tuple::<(Option<i64>, Option<i64>)>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn capabilities(pool: &PgPool, id: &str) -> DbResult<Option<JsonValue>> {
    Sessions::find_by_id(id)
        .select_only()
        .column(Column::Capabilities)
        .into_tuple::<JsonValue>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}

/// Literal `sessions.is_active = TRUE` predicate so PostgreSQL's generic
/// prepared-statement planner always matches partial index `idx_sessions_active`
/// (`WHERE (is_active = true)`).
fn session_is_active_expr() -> sea_orm::sea_query::SimpleExpr {
    Expr::cust("sessions.is_active = TRUE")
}

pub async fn get_active(pool: &PgPool) -> DbResult<Vec<SessionRow>> {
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
pub async fn get_active_by_id(pool: &PgPool, id: &str) -> DbResult<Option<SessionRow>> {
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
pub async fn get_active_by_device(pool: &PgPool, device_id: &str) -> DbResult<Vec<SessionRow>> {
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
) -> DbResult<Option<SessionRow>> {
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
) -> DbResult<Option<SessionRow>> {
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

#[derive(Clone, Copy, Default)]
pub struct SessionDevice<'a> {
    pub id: &'a str,
    pub name: Option<&'a str>,
    pub client: Option<&'a str>,
    pub version: Option<&'a str>,
    pub remote: Option<&'a str>,
}

fn session_upsert(
    session_id: &str,
    api_key_id: Option<i64>,
    user_id: Option<Uuid>,
    device: SessionDevice<'_>,
    app_version: Option<&str>,
    capabilities: &JsonValue,
) -> sea_orm::Insert<ActiveModel> {
    let model = ActiveModel {
        id: Set(session_id.to_owned()),
        api_key_id: Set(api_key_id),
        user_id: Set(user_id),
        device_id: Set(device.id.to_owned()),
        device_name: Set(device.name.map(str::to_owned)),
        client_name: Set(device.client.map(str::to_owned)),
        client_version: Set(device.version.map(str::to_owned)),
        app_version: Set(app_version.map(str::to_owned)),
        remote_end_point: Set(device.remote.map(str::to_owned)),
        is_active: Set(true),
        capabilities: Set(capabilities.clone()),
        ..Default::default()
    };

    Sessions::insert(model).on_conflict(
        OnConflict::column(Column::Id)
            .update_column(Column::ApiKeyId)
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
            .value(Column::Capabilities, ordinary_activity_capabilities())
            .value(Column::LastActivityDate, Expr::current_timestamp())
            .value(Column::IsActive, Expr::val(true))
            .to_owned(),
    )
}

pub async fn upsert_api_key_session(
    pool: &PgPool,
    session_id: &str,
    key: &crate::models::ApiKeyRow,
    device: SessionDevice<'_>,
) -> DbResult<()> {
    session_upsert(
        session_id,
        Some(key.id),
        key.user_id.filter(|id| !id.is_nil()),
        device,
        device.version,
        &serde_json::json!({}),
    )
    .exec(&orm_db(pool))
    .await
    .map_err(orm_err)?;
    Ok(())
}

/// A mutation always acquires its parent (when needed), then session rows
/// in primary-key order, then tokens. Reading a token for lookup is not a lock.
enum SessionAction<'a> {
    Login {
        user: Uuid,
        device: &'a str,
    },
    Logout(&'a str),
    Revoke {
        user: Uuid,
        keep: Option<&'a str>,
        allowed_devices: Option<&'a [String]>,
    },
    DeleteDevice(&'a str),
}

async fn lock_user(tx: &DatabaseTransaction, id: Uuid) -> DbResult<()> {
    if !lock_id_exists(tx, users::Entity, users::Column::Id, id, LockType::Update).await? {
        return Err(DbError::NotFound(format!("User {id} not found")));
    }
    Ok(())
}

async fn lock_sessions(
    tx: &DatabaseTransaction,
    action: SessionAction<'_>,
) -> DbResult<Vec<String>> {
    let query = Sessions::find().select_only().column(Column::Id);
    let query = match action {
        SessionAction::Login { user, device } => {
            if device == "unknown" {
                return Ok(Vec::new());
            }
            query
                .filter(Column::UserId.eq(user))
                .filter(Column::DeviceId.eq(device))
                .filter(Column::ApiKeyId.is_null())
                .filter(session_is_active_expr())
                .order_by_desc(Column::LastActivityDate)
                .limit(1)
        }
        SessionAction::Logout(token) => {
            let id = SessionAccessTokens::find_by_id(token)
                .select_only()
                .column(TokenColumn::SessionId)
                .into_tuple::<String>()
                .one(tx)
                .await
                .map_err(orm_err)?;
            let Some(id) = id else {
                return Ok(Vec::new());
            };
            query.filter(Column::Id.eq(id))
        }
        SessionAction::Revoke {
            user,
            keep,
            allowed_devices,
        } => {
            let mut query = query.filter(Column::UserId.eq(user));
            if let Some(id) = keep {
                query = query.filter(Column::Id.ne(id));
            }
            if let Some(devices) = allowed_devices
                && !devices.is_empty()
            {
                query = query.filter(Column::DeviceId.is_not_in(devices.to_vec()));
            }
            query
        }
        SessionAction::DeleteDevice(device) => query.filter(Column::DeviceId.eq(device)),
    };
    query
        .order_by_asc(Column::Id)
        .lock_exclusive()
        .into_tuple::<String>()
        .all(tx)
        .await
        .map_err(orm_err)
}

pub struct IssuedSession {
    pub row: SessionRow,
    pub token: String,
    pub internal_device_id: Option<i64>,
}

/// Caller holds the user lock. None means a disabled device, requiring rollback.
/// Resolve reuse under the same locks that protect the write. A logout
/// committed while waiting cannot supply either a session ID or a token.
pub async fn login_tx(
    tx: &crate::DbTransaction,
    user: &crate::models::UserRow,
    device: SessionDevice<'_>,
) -> DbResult<Option<IssuedSession>> {
    let device_id = device.id;
    let tx = tx.conn();
    let user_id = user.id;
    let internal_id = if device_id == "unknown" {
        None
    } else {
        let options = match device.remote {
            Some(ip) => serde_json::json!({ "IpAddress": ip }),
            None => serde_json::json!({}),
        };
        let device = super::devices::upsert_session_device_on(
            tx,
            device_id,
            device.name,
            device.client,
            device.version,
            Some(user_id),
            Some(&user.name),
            &options,
            true,
            true,
        )
        .await?;
        if device.is_disabled {
            return Ok(None);
        }
        Some(device.internal_id)
    };
    let mut ids = lock_sessions(
        tx,
        SessionAction::Login {
            user: user_id,
            device: device_id,
        },
    )
    .await?;
    let (session_id, token) = match ids.pop() {
        Some(id) => {
            let token = SessionAccessTokens::find()
                .select_only()
                .column(TokenColumn::Token)
                .filter(TokenColumn::SessionId.eq(&id))
                .order_by_asc(TokenColumn::CreatedAt)
                .order_by_asc(TokenColumn::Token)
                .into_tuple::<String>()
                .one(tx)
                .await
                .map_err(orm_err)?;
            (id, token)
        }
        None => (Uuid::new_v4().simple().to_string(), None),
    };
    let row = session_upsert(
        &session_id,
        None,
        Some(user_id),
        device,
        device.version,
        &serde_json::json!({}),
    )
    .exec_with_returning(tx)
    .await
    .map_err(orm_err)?;
    // Reuse was resolved under the session lock. Logout and revocation take
    // that lock before removing the token, so its mapping is already stable.
    let token = match token {
        Some(token) => token,
        None => {
            let token = Uuid::new_v4().simple().to_string();
            write_access_token(tx, &session_id, &token).await?;
            token
        }
    };
    Ok(Some(IssuedSession {
        row: model_to_row(row),
        token,
        internal_device_id: internal_id,
    }))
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
) -> DbResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    if let Some(id) = user_id {
        lock_user(&tx, id).await?;
    }
    session_upsert(
        session_id,
        None,
        user_id,
        SessionDevice {
            id: device_id,
            name: device_name,
            client: client_name,
            version: client_version,
            remote: remote_end_point,
        },
        app_version,
        capabilities,
    )
    .exec_without_returning(&tx)
    .await
    .map_err(orm_err)?;
    write_access_token(&tx, session_id, token).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

async fn write_access_token(
    tx: &DatabaseTransaction,
    session_id: &str,
    token: &str,
) -> DbResult<()> {
    let token_model = TokenActiveModel {
        token: Set(token.to_owned()),
        session_id: Set(session_id.to_owned()),
        ..Default::default()
    };
    SessionAccessTokens::insert(token_model)
        .on_conflict(
            OnConflict::column(TokenColumn::Token)
                .update_column(TokenColumn::SessionId)
                .action_and_where(
                    Expr::col((SessionAccessTokens, TokenColumn::SessionId))
                        .ne(Expr::col(("excluded", TokenColumn::SessionId))),
                )
                .to_owned(),
        )
        .exec_without_returning(tx)
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub const PLAYBACK_ACTIVITY_AT_MS_KEY: &str = "PlaybackActivityAtMs";
const PLAYBACK_PATH: &str = "'{LinlangSessionState,PlaybackActivityAtMs}'";
const PREVIOUS_ACTIVITY_MS: &str =
    "FLOOR(EXTRACT(EPOCH FROM sessions.last_activity_date) * 1000)::bigint";

// SQL fragments below take only internal expressions. Bind all request data.
// jsonb_set does not create missing intermediate objects.
fn set_playback_activity_sql(caps: &str, at_ms: &str) -> String {
    format!(
        "jsonb_set(
            CASE WHEN jsonb_typeof({caps}) = 'object'
                THEN {caps} ELSE '{{}}'::jsonb END,
            '{{LinlangSessionState}}',
            CASE WHEN jsonb_typeof({caps} -> 'LinlangSessionState') = 'object'
                THEN {caps} -> 'LinlangSessionState' ELSE '{{}}'::jsonb END
            || jsonb_build_object('{PLAYBACK_ACTIVITY_AT_MS_KEY}', {at_ms})
        )"
    )
}

fn strip_playback_activity_sql() -> String {
    format!(
        "CASE WHEN jsonb_typeof(sessions.capabilities -> 'LinlangSessionState') = 'object'
                   AND sessions.capabilities #> {PLAYBACK_PATH} IS NOT NULL
              THEN sessions.capabilities #- {PLAYBACK_PATH}
              ELSE sessions.capabilities END"
    )
}

// CASE also guards the numeric cast for malformed legacy documents.
fn playback_before_sql(at_ms: &str, fallback: &str) -> String {
    format!(
        "CASE WHEN jsonb_typeof(sessions.capabilities #> {PLAYBACK_PATH}) = 'number'
              THEN (sessions.capabilities #>> {PLAYBACK_PATH})::numeric < {at_ms}
              ELSE {fallback} END"
    )
}

// Both batch touches and login/API-key upserts advance HTTP activity. Every
// SET expression sees the old row, so capture its original time exactly once.
fn ordinary_activity_capabilities() -> Expr {
    let strip = strip_playback_activity_sql();
    let snapshot = set_playback_activity_sql("sessions.capabilities", PREVIOUS_ACTIVITY_MS);
    Expr::cust(format!(
        "CASE WHEN sessions.now_playing_item_id IS NULL THEN {strip}
              WHEN jsonb_typeof(sessions.capabilities #> {PLAYBACK_PATH}) = 'number'
                  THEN sessions.capabilities
              ELSE {snapshot} END"
    ))
}

fn playback_touch(session_id: &str, at_ms: i64) -> sea_orm::UpdateMany<Sessions> {
    Sessions::update_many()
        .col_expr(
            Column::Capabilities,
            Expr::cust_with_values(
                set_playback_activity_sql("sessions.capabilities", "$1::bigint"),
                [at_ms],
            ),
        )
        .filter(Column::Id.eq(session_id))
        .filter(session_is_active_expr())
        .filter(Column::NowPlayingItemId.is_not_null())
        .filter(Expr::cust_with_values(
            playback_before_sql("$1::bigint", "TRUE"),
            [at_ms],
        ))
}

pub async fn touch_playback_activity(
    pool: &PgPool,
    session_id: &str,
    at: DateTime<Utc>,
) -> DbResult<bool> {
    let result = playback_touch(session_id, at.timestamp_millis())
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected > 0)
}

/// A report can clear the player independently of the sessions repository.
/// A delayed cleanup must not strip a new player's heartbeat.
pub async fn clear_idle_playback_activity(pool: &PgPool, session_id: &str) -> DbResult<bool> {
    let result = Sessions::update_many()
        .col_expr(
            Column::Capabilities,
            Expr::cust(strip_playback_activity_sql()),
        )
        .filter(Column::Id.eq(session_id))
        .filter(Column::NowPlayingItemId.is_null())
        .filter(Expr::cust(format!(
            "sessions.capabilities #> {PLAYBACK_PATH} IS NOT NULL"
        )))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(result.rows_affected > 0)
}

pub async fn update_now_playing(
    pool: &PgPool,
    session_id: &str,
    item_id: Option<i64>,
    position_ticks: Option<i64>,
) -> DbResult<()> {
    let capabilities = if item_id.is_some() {
        Expr::cust_with_values(
            set_playback_activity_sql("sessions.capabilities", "$1::bigint"),
            [Utc::now().timestamp_millis()],
        )
    } else {
        Expr::cust(strip_playback_activity_sql())
    };
    Sessions::update_many()
        .col_expr(Column::Capabilities, capabilities)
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
) -> DbResult<bool> {
    let mut upd = Sessions::update_many()
        .col_expr(
            Column::Capabilities,
            Expr::cust(strip_playback_activity_sql()),
        )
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
) -> DbResult<u64> {
    if updates.is_empty() {
        return Ok(0);
    }

    let session_ids: Vec<String> = updates.iter().map(|(sid, _, _)| sid.clone()).collect();
    let item_ids: Vec<i64> = updates.iter().map(|(_, iid, _)| *iid).collect();
    let positions: Vec<i64> = updates.iter().map(|(_, _, pos)| *pos).collect();

    let advance = playback_before_sql("$4::bigint", "TRUE");
    let stamp = set_playback_activity_sql("sessions.capabilities", "$4::bigint");
    // arch-guard: allow-raw-sql(PG19 3-array UNNEST batch update guarded by live now_playing_item_id)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        format!(
            r#"WITH updates AS (
                SELECT *
                FROM UNNEST($1::text[], $2::bigint[], $3::bigint[])
                    AS incoming(session_id, item_id, position_ticks)
            )
            UPDATE sessions
            SET now_playing_position_ticks = updates.position_ticks,
                capabilities = CASE WHEN {advance} THEN {stamp} ELSE sessions.capabilities END
            FROM updates
            WHERE sessions.id = updates.session_id
              AND sessions.now_playing_item_id = updates.item_id"#
        ),
        [
            session_ids.into(),
            item_ids.into(),
            positions.into(),
            Utc::now().timestamp_millis().into(),
        ],
    );
    let res = orm_db(pool).execute_raw(stmt).await.map_err(orm_err)?;
    Ok(res.rows_affected())
}

pub async fn clear_stale_now_playing(
    pool: &PgPool,
    older_than: DateTime<Utc>,
) -> DbResult<Vec<String>> {
    let update = Query::update()
        .table(Sessions)
        .value(
            Column::Capabilities,
            Expr::cust(strip_playback_activity_sql()),
        )
        .value(Column::NowPlayingItemId, Option::<i64>::None)
        .value(Column::NowPlayingPositionTicks, Option::<i64>::None)
        .and_where(Column::NowPlayingItemId.is_not_null())
        .and_where(Expr::cust_with_exprs(
            playback_before_sql("$1::bigint", "sessions.last_activity_date < $2"),
            [
                Expr::val(older_than.timestamp_millis()),
                Expr::val(older_than.fixed_offset()),
            ],
        ))
        .returning_col(Column::Id)
        .take();
    orm_db(pool)
        .query_all(&update)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_by_index(0).map_err(orm_err))
        .collect()
}

/// Revoke the token and deactivate its session atomically, in login lock order.
pub async fn logout_by_access_token(pool: &PgPool, token: &str) -> DbResult<()> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let mut ids = lock_sessions(&tx, SessionAction::Logout(token)).await?;
    if let Some(id) = ids.pop() {
        // Recheck token ownership after waiting for the session row.
        let deleted = SessionAccessTokens::delete_many()
            .filter(TokenColumn::SessionId.eq(&id))
            .filter(TokenColumn::Token.eq(token))
            .exec(&tx)
            .await
            .map_err(orm_err)?;
        if deleted.rows_affected != 0 {
            Sessions::update_many()
                .col_expr(Column::IsActive, Expr::val(false))
                .col_expr(Column::LastActivityDate, Expr::current_timestamp())
                .filter(Column::Id.eq(id))
                .exec(&tx)
                .await
                .map_err(orm_err)?;
        }
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

pub(super) async fn delete_for_device_tx(
    tx: &DatabaseTransaction,
    device: &str,
) -> DbResult<Vec<String>> {
    let ids = lock_sessions(tx, SessionAction::DeleteDevice(device)).await?;
    if !ids.is_empty() {
        Sessions::delete_many()
            .filter(col_eq_any(Column::Id, ids.clone()))
            .exec(tx)
            .await
            .map_err(orm_err)?;
    }
    Ok(ids)
}

/// Caller holds the user row. Policy changes and password revocations use
/// the same locked set for token deletion and session deactivation.
pub(super) async fn revoke_user_tx(
    tx: &DatabaseTransaction,
    user: Uuid,
    keep: Option<&str>,
    allowed_devices: Option<&[String]>,
) -> DbResult<Vec<(String, Option<String>)>> {
    let ids = lock_sessions(
        tx,
        SessionAction::Revoke {
            user,
            keep,
            allowed_devices,
        },
    )
    .await?;
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let delete = Query::delete()
        .from_table(SessionAccessTokens)
        .and_where(col_eq_any(TokenColumn::SessionId, ids.clone()))
        .returning(Query::returning().columns([TokenColumn::SessionId, TokenColumn::Token]))
        .take();
    let mut revoked = Vec::new();
    let mut with_token = std::collections::HashSet::new();
    for row in tx.query_all(&delete).await.map_err(orm_err)? {
        let (id, token) = row
            .try_get_many_by_index::<(String, String)>()
            .map_err(orm_err)?;
        with_token.insert(id.clone());
        revoked.push((id, Some(token)));
    }
    let update = Query::update()
        .table(Sessions)
        .value(Column::IsActive, false)
        .value(
            Column::Capabilities,
            Expr::cust(strip_playback_activity_sql()),
        )
        .value(Column::NowPlayingItemId, Option::<i64>::None)
        .value(Column::NowPlayingPositionTicks, Option::<i64>::None)
        .value(Column::LastActivityDate, Expr::current_timestamp())
        .and_where(col_eq_any(Column::Id, ids))
        .cond_where(
            Condition::any()
                .add(session_is_active_expr())
                .add(col_eq_any(
                    Column::Id,
                    with_token.iter().cloned().collect::<Vec<_>>(),
                )),
        )
        .returning_col(Column::Id)
        .take();
    for row in tx.query_all(&update).await.map_err(orm_err)? {
        let id: String = row.try_get_by_index(0).map_err(orm_err)?;
        if !with_token.contains(&id) {
            revoked.push((id, None));
        }
    }
    Ok(revoked)
}

/// Batch-touch `sessions.last_activity_date` and monotonically advance owning
/// `users.last_activity_at` in canonical `users (ORDER BY id) -> sessions` lock order.
pub async fn touch_batch(pool: &PgPool, session_ids: &[String]) -> DbResult<()> {
    if session_ids.is_empty() {
        return Ok(());
    }
    let now = Utc::now().fixed_offset();
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let owners = Query::select()
        .column(Column::UserId)
        .from(Sessions)
        .and_where(col_eq_any(Column::Id, session_ids.to_vec()))
        .and_where(session_is_active_expr())
        .take();
    let mut locked = users::Entity::find()
        .select_only()
        .column(users::Column::Id)
        .filter(users::Column::Id.in_subquery(owners))
        .order_by_asc(users::Column::Id)
        .lock_exclusive()
        .into_tuple::<Uuid>()
        .all(&tx)
        .await
        .map_err(orm_err)?;

    // A logout can commit while we wait for user locks. Only advance owners
    // of sessions that still accepted this heartbeat.
    let update = Query::update()
        .table(Sessions)
        .value(Column::Capabilities, ordinary_activity_capabilities())
        .value(Column::LastActivityDate, now)
        .and_where(col_eq_any(Column::Id, session_ids.to_vec()))
        .and_where(session_is_active_expr())
        .and_where(Column::LastActivityDate.lt(now))
        .returning_col(Column::UserId)
        .take();
    let mut touched = std::collections::HashSet::new();
    for row in tx.query_all(&update).await.map_err(orm_err)? {
        if let Some(id) = row.try_get_by_index::<Option<Uuid>>(0).map_err(orm_err)? {
            touched.insert(id);
        }
    }
    locked.retain(|id| touched.contains(id));
    if !locked.is_empty() {
        users::Entity::update_many()
            .col_expr(users::Column::LastActivityAt, Expr::val(now))
            .filter(col_eq_any(users::Column::Id, locked))
            .filter(
                Condition::any()
                    .add(users::Column::LastActivityAt.is_null())
                    .add(users::Column::LastActivityAt.lt(now)),
            )
            .exec(&tx)
            .await
            .map_err(orm_err)?;
    }
    tx.commit().await.map_err(orm_err)?;
    Ok(())
}

pub async fn delete_old(pool: &PgPool, older_than: DateTime<Utc>) -> DbResult<u64> {
    let res = Sessions::delete_many()
        .filter(Column::LastActivityDate.lt(older_than.fixed_offset()))
        .filter(Column::IsActive.eq(false))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(res.rows_affected)
}

pub async fn timeout_inactive(pool: &PgPool, cutoff: DateTime<Utc>) -> DbResult<Vec<String>> {
    let update = Query::update()
        .table(Sessions)
        .value(Column::IsActive, false)
        .and_where(session_is_active_expr())
        .and_where(Column::LastActivityDate.lt(cutoff.fixed_offset()))
        .returning_col(Column::Id)
        .take();
    orm_db(pool)
        .query_all(&update)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|row| row.try_get_by_index(0).map_err(orm_err))
        .collect()
}

// Control edits read the document before writing it. The progress worker
// may have advanced the heartbeat (or cleanup removed it) in the meantime.
fn edited_capabilities(capabilities: &JsonValue) -> Expr {
    let stamp = set_playback_activity_sql(
        "incoming.caps",
        &format!("sessions.capabilities #> {PLAYBACK_PATH}"),
    );
    Expr::cust_with_values(
        format!(
            "(SELECT CASE WHEN sessions.now_playing_item_id IS NOT NULL
                            AND jsonb_typeof(sessions.capabilities #> {PLAYBACK_PATH}) = 'number'
                     THEN {stamp} ELSE incoming.caps #- {PLAYBACK_PATH} END
              FROM (VALUES ($1::jsonb)) AS incoming(caps))"
        ),
        [capabilities.clone()],
    )
}

pub async fn update_capabilities(
    pool: &PgPool,
    session_id: &str,
    capabilities: &JsonValue,
) -> DbResult<()> {
    let result = Sessions::update_many()
        .col_expr(Column::Capabilities, edited_capabilities(capabilities))
        .filter(Column::Id.eq(session_id))
        .filter(session_is_active_expr())
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    if result.rows_affected == 0 {
        return Err(DbError::NotFound("Session not found".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::QueryTrait;

    #[test]
    fn playback_touch_is_monotonic_and_never_writes_http_activity() {
        let query = playback_touch("session", 123).build(DbBackend::Postgres);
        assert!(!query.sql.contains("last_activity_date"));
        assert!(query.sql.contains("sessions.is_active = TRUE"));
        assert!(query.sql.contains("now_playing_item_id\" IS NOT NULL"));
        assert!(query.sql.contains("::numeric < $3::bigint"));
        assert!(
            query
                .sql
                .contains("jsonb_build_object('PlaybackActivityAtMs', $1::bigint)")
        );
    }

    #[test]
    fn ordinary_activity_snapshots_the_previous_timestamp_only_as_a_fallback() {
        let query = Sessions::update_many()
            .col_expr(Column::Capabilities, ordinary_activity_capabilities())
            .build(DbBackend::Postgres);
        let sql = query.sql;
        assert!(sql.contains("sessions.now_playing_item_id IS NULL"));
        assert!(sql.contains("sessions.capabilities #-"));
        assert!(sql.contains("= 'number'"));
        assert!(sql.contains(PREVIOUS_ACTIVITY_MS));
        assert!(!sql.contains("CURRENT_TIMESTAMP"));
    }
}
