//! Repository for `users` table.

use std::collections::HashMap;

use chrono::Utc;
use emby_core::error::AppResult;
use sea_orm::{
    ActiveValue::{NotSet, Set},
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, DerivePartialModel, EntityTrait,
    PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, Statement, TransactionTrait,
    sea_query::Expr,
};
use serde_json::Value as JsonValue;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::{
        collections, images, user_images,
        users::{ActiveModel, Column, Entity as Users, Model},
    },
    models::UserRow,
    orm::{col_eq_any, orm_db, orm_err},
};

fn model_to_row(m: Model) -> UserRow {
    UserRow {
        id: m.id,
        name: m.name,
        password_hash: m.password_hash,
        policy: m.policy,
        configuration: m.configuration,
        is_disabled: m.is_disabled,
        created_at: m.created_at.with_timezone(&Utc),
        last_login_at: m.last_login_at.map(|dt| dt.with_timezone(&Utc)),
        last_activity_at: m.last_activity_at.map(|dt| dt.with_timezone(&Utc)),
    }
}

fn policy_is_disabled_flag(policy: &JsonValue) -> bool {
    policy
        .get("IsDisabled")
        .and_then(JsonValue::as_bool)
        .unwrap_or(false)
}

pub async fn get_by_id(pool: &PgPool, id: Uuid) -> AppResult<Option<UserRow>> {
    let row = Users::find_by_id(id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

/// Returns only the fields needed when rendering a batch of related records.
/// Avoid loading password hashes and policy JSON for session-list display.
pub async fn get_names_by_ids(pool: &PgPool, ids: &[Uuid]) -> AppResult<Vec<(Uuid, String)>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    Users::find()
        .select_only()
        .columns([Column::Id, Column::Name])
        .filter(col_eq_any(Column::Id, ids.to_vec()))
        .into_tuple::<(Uuid, String)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn get_by_name(pool: &PgPool, name: &str) -> AppResult<Option<UserRow>> {
    let row = Users::find()
        .filter(Expr::cust_with_values(
            "LOWER(name) = LOWER($1)",
            [name.to_owned()],
        ))
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

pub async fn get_all(pool: &PgPool) -> AppResult<Vec<UserRow>> {
    let rows = Users::find()
        .order_by_asc(Column::Name)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

pub async fn get_public(pool: &PgPool) -> AppResult<Vec<UserRow>> {
    let rows = Users::find()
        .filter(Column::IsDisabled.eq(false))
        .filter(Expr::cust(
            "COALESCE(policy->'IsHidden', 'false'::jsonb) <> 'true'::jsonb",
        ))
        .order_by_asc(Column::Name)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

pub async fn name_exists(pool: &PgPool, name: &str) -> AppResult<bool> {
    let count = Users::find()
        .filter(Expr::cust_with_values(
            "LOWER(name) = LOWER($1)",
            [name.to_owned()],
        ))
        .count(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(count > 0)
}

query_result! {
    #[derive(Debug, Clone)]
    pub struct MigrationTargetUserRow {
        pub id: Uuid,
        pub name: String,
        pub policy: JsonValue,
        pub is_disabled: bool,
        pub source_server_id: Option<String>,
        pub source_user_id: Option<String>,
    }

    #[derive(DerivePartialModel)]
    #[sea_orm(entity = "Users")]
    struct MigrationTargetUserQueryRow;
}

pub async fn list_migration_targets(pool: &PgPool) -> AppResult<Vec<MigrationTargetUserRow>> {
    Users::find()
        .order_by_asc(Column::Name)
        .into_partial_model::<MigrationTargetUserQueryRow>()
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

pub async fn find_by_source_identity(
    pool: &PgPool,
    source_server_id: &str,
    source_user_id: &str,
) -> AppResult<Option<UserRow>> {
    let row = Users::find()
        .filter(Column::SourceServerId.eq(source_server_id))
        .filter(Column::SourceUserId.eq(source_user_id))
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

pub async fn find_ids_by_source_identities(
    pool: &PgPool,
    source_server_id: &str,
    source_user_ids: &[String],
) -> AppResult<HashMap<String, Uuid>> {
    if source_user_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = Users::find()
        .select_only()
        .columns([Column::SourceUserId, Column::Id])
        .filter(Column::SourceServerId.eq(source_server_id))
        .filter(col_eq_any(Column::SourceUserId, source_user_ids.to_vec()))
        .into_tuple::<(Option<String>, Uuid)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows
        .into_iter()
        .filter_map(|(src, uid)| Some((src?, uid)))
        .collect())
}

pub async fn insert_imported(
    pool: &PgPool,
    name: &str,
    password_hash: &str,
    policy: &JsonValue,
    configuration: &JsonValue,
    source_server_id: &str,
    source_user_id: &str,
) -> AppResult<Uuid> {
    let id = Uuid::new_v4();
    let model = ActiveModel {
        id: Set(id),
        name: Set(name.to_owned()),
        password_hash: Set(password_hash.to_owned()),
        policy: Set(policy.clone()),
        configuration: Set(configuration.clone()),
        is_disabled: Set(policy_is_disabled_flag(policy)),
        created_at: NotSet,
        last_login_at: NotSet,
        last_activity_at: NotSet,
        source_server_id: Set(Some(source_server_id.to_owned())),
        source_user_id: Set(Some(source_user_id.to_owned())),
    };
    let inserted = Users::insert(model)
        .exec_with_returning(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(inserted.id)
}

async fn insert_user_row<C: ConnectionTrait>(
    conn: &C,
    name: &str,
    password_hash: &str,
    policy: &JsonValue,
    configuration: &JsonValue,
) -> AppResult<UserRow> {
    let model = ActiveModel {
        id: Set(Uuid::new_v4()),
        name: Set(name.to_owned()),
        password_hash: Set(password_hash.to_owned()),
        policy: Set(policy.clone()),
        configuration: Set(configuration.clone()),
        is_disabled: Set(policy_is_disabled_flag(policy)),
        created_at: NotSet,
        last_login_at: NotSet,
        last_activity_at: NotSet,
        source_server_id: NotSet,
        source_user_id: NotSet,
    };
    let saved = Users::insert(model)
        .exec_with_returning(conn)
        .await
        .map_err(orm_err)?;
    Ok(model_to_row(saved))
}

pub async fn insert(
    pool: &PgPool,
    name: &str,
    password_hash: &str,
    policy: &JsonValue,
    configuration: &JsonValue,
) -> AppResult<Uuid> {
    Ok(
        insert_user_row(&orm_db(pool), name, password_hash, policy, configuration)
            .await?
            .id,
    )
}

/// Atomically create a user and optionally copy `user_item_data` playstate
/// from another user in a single transaction.
pub async fn create_with_optional_playstate_copy(
    pool: &PgPool,
    name: &str,
    password_hash: &str,
    policy: &JsonValue,
    configuration: &JsonValue,
    copy_playstate_from: Option<Uuid>,
) -> AppResult<UserRow> {
    let db = orm_db(pool);
    let Some(source_user_id) = copy_playstate_from else {
        return insert_user_row(&db, name, password_hash, policy, configuration).await;
    };
    let tx = db.begin().await.map_err(orm_err)?;
    let row = insert_user_row(&tx, name, password_hash, policy, configuration).await?;
    // arch-guard: allow-raw-sql(server-side INSERT INTO user_item_data SELECT playstate clone without transferring 150k rows)
    let stmt = Statement::from_sql_and_values(
        DbBackend::Postgres,
        r#"INSERT INTO user_item_data (
                user_id, data_key, playback_position_ticks, play_count,
                is_favorite, played, last_played_date, rating, hide_from_resume,
                playback_position_updated_at
            )
            SELECT $2, data_key, playback_position_ticks, play_count,
                   is_favorite, played, last_played_date, rating, hide_from_resume,
                   playback_position_updated_at
            FROM user_item_data
            WHERE user_id = $1"#,
        [source_user_id.into(), row.id.into()],
    );
    tx.execute_raw(stmt).await.map_err(orm_err)?;
    tx.commit().await.map_err(orm_err)?;
    Ok(row)
}

pub async fn update_password(pool: &PgPool, id: Uuid, password_hash: &str) -> AppResult<()> {
    Users::update_many()
        .col_expr(Column::PasswordHash, Expr::val(password_hash.to_owned()))
        .filter(Column::Id.eq(id))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

pub async fn update_policy(pool: &PgPool, id: Uuid, policy: &JsonValue) -> AppResult<()> {
    persist_user_json(&orm_db(pool), id, UserJsonUpdate::Policy(policy))
        .await
        .map(|_| ())
}

/// Atomically set `policy.AuthenticationProviderId` in PostgreSQL without
/// overwriting any other concurrent `policy` JSONB fields.
pub async fn ensure_authentication_provider_id(
    pool: &PgPool,
    id: Uuid,
    provider_id: &str,
) -> AppResult<Option<UserRow>> {
    let updated = Users::update_many()
        .col_expr(
            Column::Policy,
            Expr::cust_with_values(
                "jsonb_set( \
                    CASE WHEN jsonb_typeof(policy) = 'object' THEN policy ELSE '{}'::jsonb END, \
                    '{AuthenticationProviderId}', \
                    to_jsonb($1::text), \
                    true \
                )",
                [provider_id.to_owned()],
            ),
        )
        .filter(Column::Id.eq(id))
        .filter(Expr::cust_with_values(
            "(jsonb_typeof(policy) <> 'object' \
              OR policy->>'AuthenticationProviderId' IS DISTINCT FROM $1)",
            [provider_id.to_owned()],
        ))
        .exec_with_returning(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(updated.into_iter().next().map(model_to_row))
}

enum UserJsonUpdate<'a> {
    Policy(&'a JsonValue),
    Configuration(&'a JsonValue, Option<&'a str>),
}

async fn persist_user_json<C: ConnectionTrait>(
    conn: &C,
    id: Uuid,
    update: UserJsonUpdate<'_>,
) -> AppResult<Option<UserRow>> {
    let mut upd = Users::update_many().filter(Column::Id.eq(id));
    match update {
        UserJsonUpdate::Policy(policy) => {
            upd = upd
                .col_expr(Column::Policy, Expr::val(policy.clone()))
                .col_expr(
                    Column::IsDisabled,
                    Expr::val(policy_is_disabled_flag(policy)),
                );
        }
        UserJsonUpdate::Configuration(config, name) => {
            upd = upd.col_expr(Column::Configuration, Expr::val(config.clone()));
            if let Some(name) = name {
                upd = upd.col_expr(Column::Name, Expr::val(name.to_owned()));
            }
        }
    }
    let updated = upd.exec_with_returning(conn).await.map_err(orm_err)?;
    Ok(updated.into_iter().next().map(model_to_row))
}

pub enum UpdateUserPolicyResult {
    Updated(UserRow),
    NotFound,
    LastActiveAdmin,
}

pub enum DeleteUserResult {
    Deleted(Vec<String>),
    NotFound,
    LastActiveAdmin,
}

const INITIAL_ADMIN_LOCK_ID: i64 = 5_274_103_641_991;

async fn begin_admin_transaction(pool: &PgPool) -> AppResult<DatabaseTransaction> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    super::lock_int_advisory_orm(&tx, INITIAL_ADMIN_LOCK_ID).await?;
    Ok(tx)
}

async fn locked_user_policy(
    tx: &DatabaseTransaction,
    id: Uuid,
) -> AppResult<Option<(bool, JsonValue)>> {
    Users::find_by_id(id)
        .select_only()
        .columns([Column::IsDisabled, Column::Policy])
        .lock_exclusive()
        .into_tuple::<(bool, JsonValue)>()
        .one(tx)
        .await
        .map_err(orm_err)
}

fn user_is_active_admin(is_disabled: bool, policy: &JsonValue) -> bool {
    let policy_disabled = policy_is_disabled_flag(policy);
    let policy_admin = policy
        .get("IsAdministrator")
        .and_then(JsonValue::as_bool)
        .unwrap_or(false);
    !is_disabled && !policy_disabled && policy_admin
}

async fn has_other_active_admin(
    tx: &DatabaseTransaction,
    excluded_user_id: Uuid,
) -> AppResult<bool> {
    let count = Users::find()
        .filter(Column::Id.ne(excluded_user_id))
        .filter(Column::IsDisabled.eq(false))
        .filter(Expr::cust(
            "COALESCE(policy->'IsDisabled', 'false'::jsonb) <> 'true'::jsonb \
             AND COALESCE(policy->'IsAdministrator', 'false'::jsonb) = 'true'::jsonb",
        ))
        .count(tx)
        .await
        .map_err(orm_err)?;
    Ok(count > 0)
}

async fn apply_policy_and_revoke_sessions_in_tx(
    tx: &DatabaseTransaction,
    id: Uuid,
    policy: &JsonValue,
    revoke_all_tokens: bool,
    enabled_devices: Option<&[String]>,
) -> AppResult<Option<UserRow>> {
    let Some(row) = persist_user_json(tx, id, UserJsonUpdate::Policy(policy)).await? else {
        return Ok(None);
    };

    if revoke_all_tokens {
        // arch-guard: allow-raw-sql(atomic DELETE USING + UPDATE CTE revoking all user session tokens)
        let stmt = Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"WITH revoked AS (
                   DELETE FROM session_access_tokens AS tokens
                   USING sessions
                   WHERE tokens.session_id = sessions.id
                     AND sessions.user_id = $1
                   RETURNING tokens.session_id
               )
               UPDATE sessions
               SET is_active = FALSE,
                   now_playing_item_id = NULL,
                   now_playing_position_ticks = NULL
               WHERE user_id = $1
                  OR id IN (SELECT session_id FROM revoked)"#,
            [id.into()],
        );
        tx.execute_raw(stmt).await.map_err(orm_err)?;
    } else if let Some(allowed_devices) = enabled_devices {
        // arch-guard: allow-raw-sql(atomic DELETE USING + UPDATE CTE revoking disallowed device session tokens)
        let stmt = Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"WITH revoked AS (
                   DELETE FROM session_access_tokens AS tokens
                   USING sessions
                   WHERE tokens.session_id = sessions.id
                     AND sessions.user_id = $1
                     AND NOT (sessions.device_id = ANY($2))
                   RETURNING tokens.session_id
               )
               UPDATE sessions
               SET is_active = FALSE,
                   now_playing_item_id = NULL,
                   now_playing_position_ticks = NULL
               WHERE (user_id = $1 AND NOT (device_id = ANY($2)))
                  OR id IN (SELECT session_id FROM revoked)"#,
            [id.into(), allowed_devices.to_vec().into()],
        );
        tx.execute_raw(stmt).await.map_err(orm_err)?;
    }
    Ok(Some(row))
}

/// Atomically persist a policy update while guaranteeing the server never loses
/// its last remaining active administrator under concurrent updates.
pub async fn update_policy_and_revoke_sessions_guarded(
    pool: &PgPool,
    id: Uuid,
    policy: &JsonValue,
    revoke_all_tokens: bool,
    enabled_devices: Option<&[String]>,
) -> AppResult<UpdateUserPolicyResult> {
    let tx = begin_admin_transaction(pool).await?;
    let Some((current_disabled, current_policy)) = locked_user_policy(&tx, id).await? else {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(UpdateUserPolicyResult::NotFound);
    };

    let currently_active_admin = user_is_active_admin(current_disabled, &current_policy);
    let next_is_active_admin = user_is_active_admin(false, policy);
    if currently_active_admin && !next_is_active_admin && !has_other_active_admin(&tx, id).await? {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(UpdateUserPolicyResult::LastActiveAdmin);
    }

    let Some(row) =
        apply_policy_and_revoke_sessions_in_tx(&tx, id, policy, revoke_all_tokens, enabled_devices)
            .await?
    else {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(UpdateUserPolicyResult::NotFound);
    };
    tx.commit().await.map_err(orm_err)?;
    Ok(UpdateUserPolicyResult::Updated(row))
}

/// Atomically read, mutate, and persist a user's `configuration` JSONB under a
/// `FOR UPDATE` row lock.
pub async fn update_configuration_with<F>(pool: &PgPool, id: Uuid, mutate: F) -> AppResult<bool>
where
    F: FnOnce(&mut JsonValue),
{
    update_name_and_configuration_with(pool, id, None, mutate).await
}

/// Atomically update a user's optional display name and configuration under a
/// `FOR UPDATE` row lock. Returns `Ok(false)` if the user does not exist.
pub async fn update_name_and_configuration_with<F>(
    pool: &PgPool,
    id: Uuid,
    name: Option<&str>,
    mutate: F,
) -> AppResult<bool>
where
    F: FnOnce(&mut JsonValue),
{
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let Some(mut configuration) = Users::find_by_id(id)
        .select_only()
        .column(Column::Configuration)
        .lock_exclusive()
        .into_tuple::<JsonValue>()
        .one(&tx)
        .await
        .map_err(orm_err)?
    else {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(false);
    };
    mutate(&mut configuration);
    let updated =
        persist_user_json(&tx, id, UserJsonUpdate::Configuration(&configuration, name)).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(updated.is_some())
}

pub async fn touch_login(pool: &PgPool, id: Uuid) -> AppResult<()> {
    Users::update_many()
        .col_expr(Column::LastLoginAt, Expr::current_timestamp())
        .col_expr(Column::LastActivityAt, Expr::current_timestamp())
        .filter(Column::Id.eq(id))
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(())
}

async fn delete_user_and_images_in_tx(
    tx: &DatabaseTransaction,
    id: Uuid,
    user_already_locked: bool,
) -> AppResult<Vec<String>> {
    // Take FOR UPDATE before collections to serialize with the user KEY SHARE
    // locks in merge_content_keys_in_tx and new collection FK checks.
    // delete_guarded already holds this lock from locked_user_policy.
    if !user_already_locked
        && Users::find_by_id(id)
            .select_only()
            .column(Column::Id)
            .lock_exclusive()
            .into_tuple::<Uuid>()
            .one(tx)
            .await
            .map_err(orm_err)?
            .is_none()
    {
        return Ok(Vec::new());
    }
    // Collection artwork writers lock their owner before touching images.
    // Take every owner lock in a stable order before deleting either kind of image.
    let collection_ids = collections::Entity::find()
        .select_only()
        .column(collections::Column::Id)
        .filter(collections::Column::UserId.eq(id))
        .order_by_asc(collections::Column::Id)
        .lock_exclusive()
        .into_tuple::<i64>()
        .all(tx)
        .await
        .map_err(orm_err)?;

    let mut removed_images: Vec<String> = user_images::Entity::delete_many()
        .filter(user_images::Column::UserId.eq(id))
        .exec_with_returning(tx)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|m| m.path)
        .collect();

    let removed_collection_images = images::Entity::delete_many()
        .filter(images::Column::OwnerType.eq("Collection"))
        .filter(col_eq_any(images::Column::OwnerId, collection_ids))
        .exec_with_returning(tx)
        .await
        .map_err(orm_err)?
        .into_iter()
        .map(|m| m.path);
    removed_images.extend(removed_collection_images);

    Users::delete_many()
        .filter(Column::Id.eq(id))
        .exec(tx)
        .await
        .map_err(orm_err)?;
    Ok(removed_images)
}

/// Atomically delete a user and its polymorphic `images` rows, returning the
/// removed image paths for post-commit unreferenced file cleanup.
pub async fn delete(pool: &PgPool, id: Uuid) -> AppResult<Vec<String>> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let removed_images = delete_user_and_images_in_tx(&tx, id, false).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(removed_images)
}

/// Atomically delete a user and its polymorphic `images` rows while refusing to
/// remove the server's last remaining active administrator.
pub async fn delete_guarded(pool: &PgPool, id: Uuid) -> AppResult<DeleteUserResult> {
    let tx = begin_admin_transaction(pool).await?;
    let Some((is_disabled, policy)) = locked_user_policy(&tx, id).await? else {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(DeleteUserResult::NotFound);
    };
    if user_is_active_admin(is_disabled, &policy) && !has_other_active_admin(&tx, id).await? {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(DeleteUserResult::LastActiveAdmin);
    }
    let removed_images = delete_user_and_images_in_tx(&tx, id, true).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(DeleteUserResult::Deleted(removed_images))
}

pub enum InitialAdminCreateResult {
    Created(Uuid),
    AlreadyInitialized,
    DuplicateUsername,
}

pub async fn get_policy(pool: &PgPool, id: Uuid) -> AppResult<Option<JsonValue>> {
    Users::find_by_id(id)
        .select_only()
        .column(Column::Policy)
        .into_tuple::<JsonValue>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn get_name_by_id(pool: &PgPool, id: Uuid) -> AppResult<Option<String>> {
    Users::find_by_id(id)
        .select_only()
        .column(Column::Name)
        .into_tuple::<String>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}

async fn lock_forgot_password_pin_tx(pool: &PgPool) -> AppResult<DatabaseTransaction> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    super::lock_text_advisory_orm(&tx, "forgot_password_pin").await?;
    Ok(tx)
}

/// Read, evaluate, and update the persisted `forgot_password_pin` JSON payload
/// under a transaction-scoped advisory lock so concurrent requests cannot race.
pub async fn update_password_reset_pin_state<F>(pool: &PgPool, updater: F) -> AppResult<String>
where
    F: FnOnce(Option<String>) -> AppResult<String>,
{
    let tx = lock_forgot_password_pin_tx(pool).await?;
    let existing = super::settings::get_locked_on(&tx, "forgot_password_pin").await?;
    let encoded = updater(existing)?;
    super::settings::set_on(&tx, "forgot_password_pin", &encoded).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(encoded)
}

pub enum PasswordResetRedeemDecision {
    InvalidDelete,
    FailedUpdate(String),
    ClearPasswords(Vec<Uuid>),
}

pub enum PasswordResetRedeemResult {
    NoActivePin,
    DeletedInvalidOrExhausted,
    FailedAttemptRecorded,
    ResetUsers(Vec<String>),
}

/// Atomically evaluate a password-reset PIN submission under the advisory lock.
pub async fn redeem_password_reset_pin_state<F>(
    pool: &PgPool,
    evaluator: F,
) -> AppResult<PasswordResetRedeemResult>
where
    F: FnOnce(String) -> AppResult<PasswordResetRedeemDecision>,
{
    let tx = lock_forgot_password_pin_tx(pool).await?;
    let raw = super::settings::get_locked_on(&tx, "forgot_password_pin").await?;
    let Some(raw) = raw else {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(PasswordResetRedeemResult::NoActivePin);
    };

    match evaluator(raw)? {
        PasswordResetRedeemDecision::InvalidDelete => {
            super::settings::delete_on(&tx, "forgot_password_pin").await?;
            tx.commit().await.map_err(orm_err)?;
            Ok(PasswordResetRedeemResult::DeletedInvalidOrExhausted)
        }
        PasswordResetRedeemDecision::FailedUpdate(encoded) => {
            super::settings::set_on(&tx, "forgot_password_pin", &encoded).await?;
            tx.commit().await.map_err(orm_err)?;
            Ok(PasswordResetRedeemResult::FailedAttemptRecorded)
        }
        PasswordResetRedeemDecision::ClearPasswords(user_ids) => {
            let mut reset_names = Vec::new();
            if !user_ids.is_empty() {
                let found: Vec<(Uuid, String)> = Users::find()
                    .select_only()
                    .columns([Column::Id, Column::Name])
                    .filter(crate::orm::col_eq_any(Column::Id, user_ids.clone()))
                    .into_tuple::<(Uuid, String)>()
                    .all(&tx)
                    .await
                    .map_err(orm_err)?;
                if !found.is_empty() {
                    let target_ids: Vec<Uuid> = found.iter().map(|(uid, _)| *uid).collect();
                    Users::update_many()
                        .col_expr(Column::PasswordHash, Expr::val(String::new()))
                        .filter(crate::orm::col_eq_any(Column::Id, target_ids))
                        .exec(&tx)
                        .await
                        .map_err(orm_err)?;
                    let by_id: std::collections::HashMap<Uuid, String> =
                        found.into_iter().collect();
                    for uid in user_ids {
                        if let Some(name) = by_id.get(&uid) {
                            reset_names.push(name.clone());
                        }
                    }
                }
            }
            super::settings::delete_on(&tx, "forgot_password_pin").await?;
            tx.commit().await.map_err(orm_err)?;
            Ok(PasswordResetRedeemResult::ResetUsers(reset_names))
        }
    }
}

pub async fn exists_any(pool: &PgPool) -> AppResult<bool> {
    let first = Users::find()
        .select_only()
        .column(Column::Id)
        .into_tuple::<Uuid>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(first.is_some())
}

/// Atomically create the first administrator account under a transaction-scoped
/// advisory lock so concurrent first-run setup calls cannot create two admins.
pub async fn create_initial_admin(
    pool: &PgPool,
    username: &str,
    password_hash: &str,
    policy: &JsonValue,
    configuration: &JsonValue,
) -> AppResult<InitialAdminCreateResult> {
    let tx = begin_admin_transaction(pool).await?;
    let existing = Users::find()
        .select_only()
        .column(Column::Id)
        .into_tuple::<Uuid>()
        .one(&tx)
        .await
        .map_err(orm_err)?;
    if existing.is_some() {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(InitialAdminCreateResult::AlreadyInitialized);
    }
    let duplicate = Users::find()
        .select_only()
        .column(Column::Id)
        .filter(Expr::cust_with_values(
            "LOWER(name) = LOWER($1)",
            [username.to_owned()],
        ))
        .into_tuple::<Uuid>()
        .one(&tx)
        .await
        .map_err(orm_err)?;
    if duplicate.is_some() {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(InitialAdminCreateResult::DuplicateUsername);
    }
    let created = insert_user_row(&tx, username, password_hash, policy, configuration).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(InitialAdminCreateResult::Created(created.id))
}
