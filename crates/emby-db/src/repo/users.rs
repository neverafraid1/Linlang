//! Repository for `users` table.

use std::collections::HashMap;

use crate::error::DbResult;
use chrono::Utc;
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, ExprTrait, FromQueryResult,
    PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, QueryTrait, SelectExt, TransactionTrait,
    sea_query::{Expr, Func, LockType},
};
use serde_json::Value as JsonValue;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    entities::{
        collections,
        user_images::{Column as ImageCol, Entity as UserImages},
        users::{ActiveModel, Column, Entity as Users, Model},
    },
    models::UserRow,
    orm::{col_eq_any, orm_db, orm_err},
    repo::{images, locks::lock_id_exists},
};

// SeaORM excludes PostgreSQL generated columns from writable models.
#[derive(Clone, Copy, sea_orm::DeriveIden)]
pub(crate) enum UserComputed {
    IsDisabled,
}

pub(super) fn active_user() -> sea_orm::sea_query::Expr {
    Expr::col((Users, UserComputed::IsDisabled)).eq(false)
}

fn model_to_row(m: Model) -> UserRow {
    UserRow {
        id: m.id,
        name: m.name,
        password_hash: m.password_hash,
        is_disabled: policy_is_disabled_flag(&m.policy),
        policy: m.policy,
        configuration: m.configuration,
        created_at: m.created_at.with_timezone(&Utc),
        last_login_at: m.last_login_at.map(|dt| dt.with_timezone(&Utc)),
        last_activity_at: m.last_activity_at.map(|dt| dt.with_timezone(&Utc)),
    }
}

pub fn policy_is_disabled_flag(policy: &JsonValue) -> bool {
    policy.get("IsDisabled") == Some(&JsonValue::Bool(true))
}

pub async fn get_by_id(pool: &PgPool, id: Uuid) -> DbResult<Option<UserRow>> {
    let row = Users::find_by_id(id)
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(row.map(model_to_row))
}

/// Returns only the fields needed when rendering a batch of related records.
pub async fn list_names(pool: &PgPool) -> DbResult<Vec<(Uuid, String)>> {
    Users::find()
        .select_only()
        .columns([Column::Id, Column::Name])
        .order_by_asc(Column::Name)
        .into_tuple::<(Uuid, String)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

/// A report row uses the name and at most the primary image tag, never the account.
pub async fn names_with_primary_tags(
    pool: &PgPool,
    ids: &[Uuid],
) -> DbResult<Vec<(Uuid, String, Option<String>)>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let tag = UserImages::find()
        .select_only()
        .column(ImageCol::Tag)
        .filter(Expr::col((UserImages, ImageCol::UserId)).equals((Users, Column::Id)))
        .filter(images::primary_user_image())
        .order_by_asc(ImageCol::ImageType)
        .limit(1)
        .into_query();
    Users::find()
        .select_only()
        .columns([Column::Id, Column::Name])
        .column_as(Expr::SubQuery(None, Box::new(tag.into())), "primary_tag")
        .filter(col_eq_any(Column::Id, ids.to_vec()))
        .into_tuple::<(Uuid, String, Option<String>)>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

/// Avoid loading password hashes and policy JSON for session-list display.
pub async fn get_names_by_ids(pool: &PgPool, ids: &[Uuid]) -> DbResult<Vec<(Uuid, String)>> {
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

pub async fn get_by_name(pool: &PgPool, name: &str) -> DbResult<Option<UserRow>> {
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

pub async fn get_all(pool: &PgPool) -> DbResult<Vec<UserRow>> {
    let rows = Users::find()
        .order_by_asc(Column::Name)
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().map(model_to_row).collect())
}

#[derive(Default)]
pub struct UserFilter {
    pub start_index: Option<i32>,
    pub limit: Option<i32>,
    pub is_hidden: Option<bool>,
    pub is_disabled: Option<bool>,
    pub name_starts_with_or_greater: Option<String>,
    pub sort_order: Option<String>,
}

fn filtered_users(filter: &UserFilter) -> sea_orm::Select<Users> {
    let mut query = Users::find();
    if let Some(disabled) = filter.is_disabled {
        query = query.filter(Expr::col((Users, UserComputed::IsDisabled)).eq(disabled));
    }
    if let Some(hidden) = filter.is_hidden {
        query = query.filter(Expr::cust_with_values(
            "COALESCE(policy->'IsHidden' = 'true'::jsonb, false) = $1",
            [hidden],
        ));
    }
    if let Some(prefix) = filter
        .name_starts_with_or_greater
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        query =
            query.filter(Func::lower(Expr::col(Column::Name)).gte(Func::lower(Expr::val(prefix))));
    }
    query
}

query_result! {
    /// Public sign-in tiles need the presence of a password, never its hash,
    /// the account configuration or its policy document.
    pub struct PublicUser {
        pub id: Uuid,
        pub name: String,
        pub has_password: bool,
        pub created_at: chrono::DateTime<Utc>,
        pub last_login_at: Option<chrono::DateTime<Utc>>,
        pub last_activity_at: Option<chrono::DateTime<Utc>>,
    }

    #[derive(Debug, FromQueryResult)]
    struct PublicUserPartial;
}

pub async fn get_public(pool: &PgPool, is_lan: bool) -> DbResult<Vec<PublicUser>> {
    let mut query = filtered_users(&UserFilter {
        is_disabled: Some(false),
        is_hidden: Some(false),
        ..Default::default()
    });
    if !is_lan {
        query = query.filter(Expr::cust(
            "COALESCE(policy->'IsHiddenRemotely', 'true'::jsonb) = 'false'::jsonb",
        ));
    }
    query
        .select_only()
        .columns([
            Column::Id,
            Column::Name,
            Column::CreatedAt,
            Column::LastLoginAt,
            Column::LastActivityAt,
        ])
        .column_as(Column::PasswordHash.ne(""), "has_password")
        .order_by_asc(Column::Name)
        .into_model::<PublicUserPartial>()
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

pub async fn query(pool: &PgPool, filter: &UserFilter) -> DbResult<super::PagedResult<UserRow>> {
    let db = orm_db(pool);
    let offset = Ord::max(filter.start_index.unwrap_or_default(), 0) as u64;
    let limit = filter.limit.map(|limit| Ord::max(limit, 0) as u64);
    let order = super::SortDirection::parse_first(filter.sort_order.as_deref()).sea_order();
    let query = filtered_users(filter);
    let rows = query
        .clone()
        .order_by(Func::lower(Expr::col(Column::Name)), order)
        .offset(offset)
        .limit(limit)
        .all(&db)
        .await
        .map_err(orm_err)?;
    let total_count = match super::pagination::derived_total_from_page(
        offset as i64,
        limit.map(|n| n as i64),
        rows.len(),
    ) {
        Some(total) => total,
        None => super::pagination::saturating_count(query.count(&db).await.map_err(orm_err)?),
    };
    Ok(super::PagedResult {
        items: rows.into_iter().map(model_to_row).collect(),
        total_count,
    })
}

/// Prefixes describe the whole filtered directory, not the current page.
pub async fn initials(pool: &PgPool, filter: &UserFilter) -> DbResult<Vec<String>> {
    filtered_users(filter)
        .select_only()
        .distinct()
        .column_as(Expr::cust("left(name, 1)"), "initial")
        .into_tuple::<String>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn name_exists(pool: &PgPool, name: &str) -> DbResult<bool> {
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

    #[derive(FromQueryResult)]
    struct MigrationTargetUserQueryRow;
}

pub async fn list_migration_targets(pool: &PgPool) -> DbResult<Vec<MigrationTargetUserRow>> {
    Users::find()
        .select_only()
        .columns([
            Column::Id,
            Column::Name,
            Column::Policy,
            Column::SourceServerId,
            Column::SourceUserId,
        ])
        .column_as(Expr::col(UserComputed::IsDisabled), "is_disabled")
        .order_by_asc(Column::Name)
        .into_model::<MigrationTargetUserQueryRow>()
        .all(&orm_db(pool))
        .await
        .map(|rows| rows.into_iter().map(Into::into).collect())
        .map_err(orm_err)
}

pub async fn find_by_source_identity(
    pool: &PgPool,
    source_server_id: &str,
    source_user_id: &str,
) -> DbResult<Option<UserRow>> {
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
) -> DbResult<HashMap<String, Uuid>> {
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

fn new_user(
    name: &str,
    password_hash: &str,
    policy: &JsonValue,
    configuration: &JsonValue,
) -> ActiveModel {
    ActiveModel {
        id: Set(Uuid::new_v4()),
        name: Set(name.to_owned()),
        password_hash: Set(password_hash.to_owned()),
        policy: Set(policy.clone()),
        configuration: Set(configuration.clone()),
        ..Default::default()
    }
}

async fn insert_user_id(conn: &impl ConnectionTrait, model: ActiveModel) -> DbResult<Uuid> {
    let inserted = Users::insert(model).exec(conn).await.map_err(orm_err)?;
    Ok(inserted.last_insert_id)
}

pub fn is_import_identity_conflict(error: &crate::DbError) -> bool {
    error.sqlstate_code().as_deref() == Some("23505")
        && matches!(
            error.constraint_name(),
            Some("users_name_key" | "idx_users_name_lower_unique" | "users_source_identity_unique")
        )
}

pub async fn insert_imported(
    pool: &PgPool,
    name: &str,
    password_hash: &str,
    policy: &JsonValue,
    configuration: &JsonValue,
    source_server_id: &str,
    source_user_id: &str,
) -> DbResult<Uuid> {
    let model = ActiveModel {
        source_server_id: Set(Some(source_server_id.to_owned())),
        source_user_id: Set(Some(source_user_id.to_owned())),
        ..new_user(name, password_hash, policy, configuration)
    };
    insert_user_id(&orm_db(pool), model).await
}

pub async fn insert(
    pool: &PgPool,
    name: &str,
    password_hash: &str,
    policy: &JsonValue,
    configuration: &JsonValue,
) -> DbResult<Uuid> {
    let model = new_user(name, password_hash, policy, configuration);
    insert_user_id(&orm_db(pool), model).await
}

// The unique indexes arbitrate concurrent creates and renames, including
// case-only collisions. Never classify an unrelated database failure as a name conflict.
fn user_write_error(error: sea_orm::DbErr, name: Option<&str>) -> crate::DbError {
    let error = orm_err(error);
    if error.constraint_name() == Some("users_policy_shape") {
        return crate::DbError::ValidationError("Invalid user policy or device list".into());
    }
    if let Some(name) = name
        && error.sqlstate_code().as_deref() == Some("23505")
        && matches!(
            error.constraint_name(),
            Some("idx_users_name_lower_unique" | "users_name_key")
        )
    {
        return crate::DbError::ValidationError(format!("User '{name}' already exists"));
    }
    error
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
) -> DbResult<UserRow> {
    let tx = crate::begin_tx(pool).await?;
    let row = create_tx(
        &tx,
        name,
        password_hash,
        policy,
        configuration,
        copy_playstate_from,
    )
    .await?;
    tx.commit().await?;
    Ok(row)
}

pub async fn create_tx(
    tx: &crate::DbTransaction,
    name: &str,
    password_hash: &str,
    policy: &JsonValue,
    configuration: &JsonValue,
    copy_playstate_from: Option<Uuid>,
) -> DbResult<UserRow> {
    let row = Users::insert(new_user(name, password_hash, policy, configuration))
        .exec_with_returning(tx.conn())
        .await
        .map_err(|err| user_write_error(err, Some(name)))?;
    if let Some(source_user_id) = copy_playstate_from {
        super::playstate::copy::copy_tx(tx.conn(), source_user_id, row.id).await?;
    }
    Ok(model_to_row(row))
}

pub struct PasswordChange {
    pub revoked: Vec<(String, Option<String>)>,
    pub reset_removed: bool,
}

pub async fn update_password(pool: &PgPool, id: Uuid, password_hash: &str) -> DbResult<()> {
    let tx = crate::begin_tx(pool).await?;
    change_password_tx(&tx, id, None, password_hash, None).await?;
    tx.commit().await
}

/// Verify the password snapshot in the write itself, then revoke every
/// affected session before committing the credential change.
pub async fn change_password_tx(
    tx: &crate::DbTransaction,
    id: Uuid,
    expected_hash: Option<&str>,
    password_hash: &str,
    keep_session_id: Option<&str>,
) -> DbResult<PasswordChange> {
    let tx = tx.conn();
    let reset_removed = remove_account_reset(tx, id).await?;
    let mut update = Users::update_many()
        .col_expr(Column::PasswordHash, Expr::val(password_hash.to_owned()))
        .filter(Column::Id.eq(id));
    if let Some(expected) = expected_hash {
        update = update.filter(Column::PasswordHash.eq(expected));
    }
    let changed = update.exec(tx).await.map_err(orm_err)?;
    if changed.rows_affected != 1 {
        return Err(crate::DbError::Conflict(
            "User or credentials changed during password update".into(),
        ));
    }
    let revoked = super::sessions::revoke_user_tx(tx, id, keep_session_id, None).await?;
    Ok(PasswordChange {
        revoked,
        reset_removed,
    })
}

pub enum UpdateUserPolicyResult {
    Updated { name: String },
    Unchanged,
    NotFound,
    LastActiveAdmin,
}

pub enum DeleteUserResult {
    Deleted {
        name: String,
        images: Vec<String>,
        reset_removed: bool,
    },
    NotFound,
    LastActiveAdmin,
}

const INITIAL_ADMIN_LOCK_ID: i64 = 5_274_103_641_991;

async fn begin_admin_transaction(pool: &PgPool) -> DbResult<DatabaseTransaction> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    super::lock_int_advisory_orm(&tx, INITIAL_ADMIN_LOCK_ID).await?;
    Ok(tx)
}

// Policy changes and deletion must identify the same owner in their
// administrator check, activity log and webhook even after a rename.
async fn locked_user_profile(
    tx: &DatabaseTransaction,
    id: Uuid,
) -> DbResult<Option<UserAccessProfileQueryRow>> {
    Users::find_by_id(id)
        .lock_exclusive()
        .into_partial_model::<UserAccessProfileQueryRow>()
        .one(tx)
        .await
        .map_err(orm_err)
}

fn user_is_active_admin(policy: &JsonValue) -> bool {
    !policy_is_disabled_flag(policy)
        && policy.get("IsAdministrator") == Some(&JsonValue::Bool(true))
}

async fn has_other_active_admin(
    tx: &DatabaseTransaction,
    excluded_user_id: Uuid,
) -> DbResult<bool> {
    Users::find()
        .filter(Column::Id.ne(excluded_user_id))
        .filter(active_user())
        .filter(Expr::cust("policy->'IsAdministrator' = 'true'::jsonb"))
        .exists(tx)
        .await
        .map_err(orm_err)
}

/// The same policy drives both persistence and session revocation.
pub async fn update_policy(
    pool: &PgPool,
    id: Uuid,
    policy: &JsonValue,
) -> DbResult<UpdateUserPolicyResult> {
    let tx = crate::begin_tx(pool).await?;
    let result = update_policy_tx(&tx, id, policy).await?;
    tx.commit().await?;
    Ok(result)
}

pub async fn update_policy_tx(
    tx: &crate::DbTransaction,
    id: Uuid,
    policy: &JsonValue,
) -> DbResult<UpdateUserPolicyResult> {
    let tx = tx.conn();
    super::lock_int_advisory_orm(tx, INITIAL_ADMIN_LOCK_ID).await?;
    let Some(current) = locked_user_profile(tx, id).await? else {
        return Ok(UpdateUserPolicyResult::NotFound);
    };
    if &current.policy == policy {
        return Ok(UpdateUserPolicyResult::Unchanged);
    }
    if user_is_active_admin(&current.policy)
        && !user_is_active_admin(policy)
        && !has_other_active_admin(tx, id).await?
    {
        return Ok(UpdateUserPolicyResult::LastActiveAdmin);
    }
    Users::update_many()
        .filter(Column::Id.eq(id))
        .col_expr(Column::Policy, Expr::val(policy.clone()))
        .exec(tx)
        .await
        .map_err(|err| user_write_error(err, None))?;
    if policy_is_disabled_flag(policy) {
        super::sessions::revoke_user_tx(tx, id, None, None).await?;
    } else if policy.get("EnableAllDevices") == Some(&JsonValue::Bool(false)) {
        let allowed: Vec<String> = policy
            .get("EnabledDevices")
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()
            .map_err(|error| {
                crate::DbError::ValidationError(format!("Invalid EnabledDevices: {error}"))
            })?
            .unwrap_or_default();
        super::sessions::revoke_user_tx(tx, id, None, Some(&allowed)).await?;
    }
    Ok(UpdateUserPolicyResult::Updated { name: current.name })
}

/// Read only the configuration document, never credentials or policy.
pub async fn configuration(pool: &PgPool, id: Uuid) -> DbResult<JsonValue> {
    Users::find_by_id(id)
        .select_only()
        .column(Column::Configuration)
        .into_tuple::<JsonValue>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?
        .ok_or_else(|| crate::DbError::NotFound(format!("User {id} not found")))
}

/// Fetch a single configuration entry inside a JSON object section.
/// SQL NULL means the section or key is absent, while JSON `null` is an
/// explicit leaf value. A missing account returns `NotFound`, and a present
/// non-object `configuration` or `section` container fails closed.
pub async fn configuration_entry(
    pool: &PgPool,
    id: Uuid,
    section: &str,
    key: &str,
) -> DbResult<Option<JsonValue>> {
    let Some((root_type, section_type, entry)) = Users::find_by_id(id)
        .select_only()
        .column_as(Expr::cust("jsonb_typeof(configuration)"), "root_type")
        .column_as(
            Expr::cust_with_values(
                "jsonb_typeof(configuration -> $1::text)",
                [section.to_owned()],
            ),
            "section_type",
        )
        .column_as(
            Expr::cust_with_values(
                "configuration -> $1::text -> $2::text",
                [section.to_owned(), key.to_owned()],
            ),
            "entry",
        )
        .into_tuple::<(Option<String>, Option<String>, Option<JsonValue>)>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)?
    else {
        return Err(crate::DbError::NotFound(format!("User {id} not found")));
    };
    validate_configuration_container_types(
        id,
        section,
        root_type.as_deref(),
        section_type.as_deref(),
    )?;
    Ok(entry)
}

fn validate_configuration_container_types(
    id: Uuid,
    section: &str,
    root_type: Option<&str>,
    section_type: Option<&str>,
) -> DbResult<()> {
    if root_type != Some("object") {
        return Err(crate::DbError::InternalError(format!(
            "Invalid user configuration JSON for user {id}"
        )));
    }
    match section_type {
        None | Some("object") => Ok(()),
        Some(_) => Err(crate::DbError::InternalError(format!(
            "Invalid {section} configuration section for user {id}"
        ))),
    }
}

pub enum SettingChange {
    Link(JsonValue),
    Unlink,
    SetTyped(String, JsonValue),
}

/// These independent field edits can be applied to the current document
/// directly. Only a skipped write needs to disambiguate a missing account
/// or a malformed JSON container.
pub async fn change_setting(pool: &PgPool, id: Uuid, change: SettingChange) -> DbResult<()> {
    let section_guard = matches!(&change, SettingChange::SetTyped(_, _)).then_some("TypedSettings");
    let (update, changed, container_guard) = match change {
        SettingChange::Link(link) => (
            Expr::cust_with_values(
                "configuration || $1::jsonb",
                [serde_json::json!({"ConnectLink":link})],
            ),
            Expr::cust_with_values(
                "(configuration->'ConnectLink') IS DISTINCT FROM $1::jsonb",
                [link],
            ),
            Expr::cust("jsonb_typeof(configuration) = 'object'"),
        ),
        SettingChange::Unlink => (
            Expr::cust("configuration - ARRAY['ConnectLink','ConnectUserId','ConnectUserName']"),
            Expr::cust(
                "jsonb_exists_any(configuration, ARRAY['ConnectLink','ConnectUserId','ConnectUserName'])",
            ),
            Expr::cust("jsonb_typeof(configuration) = 'object'"),
        ),
        SettingChange::SetTyped(key, value) => (
            Expr::cust_with_values(
                "jsonb_set(configuration, '{TypedSettings}', COALESCE(configuration->'TypedSettings', '{}'::jsonb) || $1::jsonb)",
                [serde_json::json!({(key.clone()):value})],
            ),
            Expr::cust_with_values(
                "(configuration->'TypedSettings'->$1::text) IS DISTINCT FROM $2::jsonb",
                [key.into(), sea_orm::Value::from(value)],
            ),
            Expr::cust(
                "jsonb_typeof(configuration) = 'object' \
                 AND (configuration -> 'TypedSettings' IS NULL \
                      OR jsonb_typeof(configuration -> 'TypedSettings') = 'object')",
            ),
        ),
    };
    let result = Users::update_many()
        .filter(Column::Id.eq(id))
        .filter(container_guard)
        .filter(changed)
        .col_expr(Column::Configuration, update)
        .exec(&orm_db(pool))
        .await
        .map_err(orm_err)?;
    if result.rows_affected == 0 {
        let Some((root_type, section_type)) = Users::find_by_id(id)
            .select_only()
            .column_as(Expr::cust("jsonb_typeof(configuration)"), "root_type")
            .column_as(
                match section_guard {
                    Some(section) => Expr::cust_with_values(
                        "jsonb_typeof(configuration -> $1::text)",
                        [section.to_owned()],
                    ),
                    None => Expr::cust("NULL::text"),
                },
                "section_type",
            )
            .into_tuple::<(Option<String>, Option<String>)>()
            .one(&orm_db(pool))
            .await
            .map_err(orm_err)?
        else {
            return Err(crate::DbError::NotFound(format!("User {id} not found")));
        };
        validate_configuration_container_types(
            id,
            section_guard.unwrap_or("configuration"),
            root_type.as_deref(),
            section_type.as_deref(),
        )?;
    }
    Ok(())
}

/// Atomically read, mutate, and persist a user's `configuration` JSONB under a
/// `FOR UPDATE` row lock.
pub async fn update_configuration_with<F>(pool: &PgPool, id: Uuid, mutate: F) -> DbResult<bool>
where
    F: FnOnce(&mut JsonValue) -> DbResult<()>,
{
    Ok(matches!(
        update_name_and_configuration_with(pool, id, None, mutate).await?,
        ConfigurationWrite::Changed | ConfigurationWrite::Unchanged
    ))
}

pub enum ConfigurationWrite {
    Missing,
    Unchanged,
    Changed,
}

/// Compare against the same locked snapshot used to apply the patch. An
/// unchanged configuration is still a successful edit of an existing user.
pub async fn update_name_and_configuration_with<F>(
    pool: &PgPool,
    id: Uuid,
    name: Option<&str>,
    mutate: F,
) -> DbResult<ConfigurationWrite>
where
    F: FnOnce(&mut JsonValue) -> DbResult<()>,
{
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let Some((current_name, current)) = Users::find_by_id(id)
        .select_only()
        .columns([Column::Name, Column::Configuration])
        .lock_exclusive()
        .into_tuple::<(String, JsonValue)>()
        .one(&tx)
        .await
        .map_err(orm_err)?
    else {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(ConfigurationWrite::Missing);
    };
    if !current.is_object() {
        tx.rollback().await.map_err(orm_err)?;
        return Err(crate::DbError::InternalError(format!(
            "Invalid user configuration JSON for user {id}"
        )));
    }
    let mut configuration = current.clone();
    mutate(&mut configuration)?;
    if !configuration.is_object() {
        tx.rollback().await.map_err(orm_err)?;
        return Err(crate::DbError::InternalError(format!(
            "User configuration mutation produced non-object JSON for user {id}"
        )));
    }
    let name = name.filter(|n| *n != current_name);
    if name.is_none() && configuration == current {
        tx.commit().await.map_err(orm_err)?;
        return Ok(ConfigurationWrite::Unchanged);
    }
    let mut update = Users::update_many().filter(Column::Id.eq(id));
    if configuration != current {
        update = update.col_expr(Column::Configuration, Expr::val(configuration));
    }
    if let Some(name) = name {
        update = update.col_expr(Column::Name, Expr::val(name.to_owned()));
    }
    update
        .exec(&tx)
        .await
        .map_err(|err| user_write_error(err, name))?;
    tx.commit().await.map_err(orm_err)?;
    Ok(ConfigurationWrite::Changed)
}

/// Reload the verified account under the first lock in the login transaction.
pub async fn lock_for_login(tx: &crate::DbTransaction, id: Uuid) -> DbResult<Option<UserRow>> {
    Users::find_by_id(id)
        .lock_exclusive()
        .one(tx.conn())
        .await
        .map(|row| row.map(model_to_row))
        .map_err(orm_err)
}

/// The caller decides whether this login also initializes the provider.
pub async fn touch_login_tx(
    tx: &crate::DbTransaction,
    id: Uuid,
    policy: Option<&JsonValue>,
) -> DbResult<chrono::DateTime<Utc>> {
    // The row is already locked by lock_for_login. Use a single statement
    // timestamp for both columns and return the exact value sent to the client.
    let mut update = sea_orm::sea_query::Query::update();
    update
        .table(Users)
        .value(Column::LastLoginAt, Expr::cust("statement_timestamp()"))
        .value(Column::LastActivityAt, Expr::cust("statement_timestamp()"))
        .and_where(Column::Id.eq(id))
        .returning_col(Column::LastLoginAt);
    if let Some(policy) = policy {
        update.value(Column::Policy, Expr::val(policy.clone()));
    }
    tx.conn()
        .query_one(&update)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| crate::DbError::NotFound(format!("User {id} not found")))?
        .try_get_by_index(0)
        .map_err(orm_err)
}

async fn delete_user_and_images_in_tx(
    tx: &DatabaseTransaction,
    id: Uuid,
    user_already_locked: bool,
) -> DbResult<Vec<String>> {
    // Take FOR UPDATE before collections to serialize with the user KEY SHARE
    // locks in merge_content_keys_in_tx and new collection FK checks.
    // delete_guarded already holds this lock from the administrator check.
    if !user_already_locked && !lock_id_exists(tx, Users, Column::Id, id, LockType::Update).await? {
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

    let mut removed_images = images::delete_user_avatar_paths_on(tx, id).await?;
    removed_images
        .extend(images::delete_owner_image_paths_on(tx, "Collection", &collection_ids).await?);

    Users::delete_many()
        .filter(Column::Id.eq(id))
        .exec(tx)
        .await
        .map_err(orm_err)?;
    Ok(removed_images)
}

/// Atomically delete a user and its polymorphic `images` rows, returning the
/// removed image paths for post-commit unreferenced file cleanup.
pub async fn delete(pool: &PgPool, id: Uuid) -> DbResult<Vec<String>> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    let removed_images = delete_user_and_images_in_tx(&tx, id, false).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(removed_images)
}

/// Atomically delete a user and its polymorphic `images` rows while refusing to
/// remove the server's last remaining active administrator.
pub async fn delete_guarded_tx(tx: &crate::DbTransaction, id: Uuid) -> DbResult<DeleteUserResult> {
    let tx = tx.conn();
    super::lock_int_advisory_orm(tx, INITIAL_ADMIN_LOCK_ID).await?;
    let reset_removed = remove_account_reset(tx, id).await?;
    let Some(user) = locked_user_profile(tx, id).await? else {
        return Ok(DeleteUserResult::NotFound);
    };
    if user_is_active_admin(&user.policy) && !has_other_active_admin(tx, id).await? {
        return Ok(DeleteUserResult::LastActiveAdmin);
    }
    let removed_images = delete_user_and_images_in_tx(tx, id, true).await?;
    Ok(DeleteUserResult::Deleted {
        name: user.name,
        images: removed_images,
        reset_removed,
    })
}

query_result! {
    /// Tokens only need the display name and device/role policy. Never load
    /// password hashes or client configuration when checking an existing token.
    pub struct UserAccessProfile {
        pub name: String,
        pub policy: JsonValue,
    }

    #[derive(sea_orm::DerivePartialModel)]
    #[sea_orm(entity = "Users")]
    struct UserAccessProfileQueryRow;
}

pub async fn access_profile(pool: &PgPool, id: Uuid) -> DbResult<Option<UserAccessProfile>> {
    Users::find_by_id(id)
        .into_partial_model::<UserAccessProfileQueryRow>()
        .one(&orm_db(pool))
        .await
        .map(|row| row.map(Into::into))
        .map_err(orm_err)
}

pub async fn cover_policies_tx(
    tx: &crate::DbTransaction,
    ids: &[Uuid],
) -> DbResult<HashMap<Uuid, JsonValue>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = Users::find()
        .select_only()
        .columns([Column::Id, Column::Policy])
        .filter(col_eq_any(Column::Id, ids.to_vec()))
        .into_tuple::<(Uuid, JsonValue)>()
        .all(tx.conn())
        .await
        .map_err(orm_err)?;
    Ok(rows.into_iter().collect())
}

pub async fn get_policy(pool: &PgPool, id: Uuid) -> DbResult<Option<JsonValue>> {
    get_policy_on(&orm_db(pool), id).await
}

pub async fn get_policy_tx(tx: &crate::DbTransaction, id: Uuid) -> DbResult<Option<JsonValue>> {
    get_policy_on(tx.conn(), id).await
}

async fn get_policy_on(db: &impl ConnectionTrait, id: Uuid) -> DbResult<Option<JsonValue>> {
    Users::find_by_id(id)
        .select_only()
        .column(Column::Policy)
        .into_tuple::<JsonValue>()
        .one(db)
        .await
        .map_err(orm_err)
}

/// Loads a user's `policy` JSONB and every library's `(id, is_system_boxsets)`
/// pair in a single PostgreSQL statement so both come from one MVCC snapshot.
pub async fn get_policy_and_library_scopes(
    pool: &PgPool,
    id: Uuid,
) -> DbResult<Option<(JsonValue, Vec<(i64, bool)>)>> {
    let sql = format!(
        "SELECT u.policy, \
         COALESCE(l.library_ids, ARRAY[]::bigint[]) AS library_ids, \
         COALESCE(l.is_system_boxsets, ARRAY[]::boolean[]) AS is_system_boxsets \
         FROM public.users u \
         LEFT JOIN LATERAL ( \
             SELECT ARRAY_AGG(libraries.id ORDER BY libraries.name ASC, libraries.id ASC) AS library_ids, \
                    ARRAY_AGG(({}) ORDER BY libraries.name ASC, libraries.id ASC) AS is_system_boxsets \
             FROM public.libraries \
         ) l ON TRUE \
         WHERE u.id = $1",
        super::libraries::IS_SYSTEM_BOXSETS,
    );
    // arch-guard: allow-raw-sql(Single-statement MVCC snapshot loading user policy and library scopes together)
    let stmt =
        sea_orm::Statement::from_sql_and_values(sea_orm::DbBackend::Postgres, sql, [id.into()]);
    let Some(row) = orm_db(pool).query_one_raw(stmt).await.map_err(orm_err)? else {
        return Ok(None);
    };
    let (policy, ids, flags): (JsonValue, Vec<i64>, Vec<bool>) =
        row.try_get_many_by_index().map_err(orm_err)?;
    Ok(Some((policy, ids.into_iter().zip(flags).collect())))
}

/// Keep the grant fields in the same snapshot as the policy. Folder IDs
/// accept both Emby strings and numbers and are decoded by the catalog.
pub struct CoverUserPolicy {
    pub user_id: Uuid,
    pub policy: JsonValue,
}

impl CoverUserPolicy {
    pub fn enabled_folders(&self) -> Option<&JsonValue> {
        self.policy.get("EnabledFolders")
    }
}

pub async fn list_active_non_admin_cover_policies(pool: &PgPool) -> DbResult<Vec<CoverUserPolicy>> {
    list_active_non_admin_cover_policies_on(&orm_db(pool)).await
}

pub async fn list_active_non_admin_cover_policies_tx(
    tx: &crate::DbTransaction,
) -> DbResult<Vec<CoverUserPolicy>> {
    list_active_non_admin_cover_policies_on(tx.conn()).await
}

async fn list_active_non_admin_cover_policies_on(
    db: &impl ConnectionTrait,
) -> DbResult<Vec<CoverUserPolicy>> {
    let rows = Users::find()
        .select_only()
        .columns([Column::Id, Column::Policy])
        .filter(active_user())
        // Only a literal boolean true establishes an administrator exemption.
        .filter(Expr::cust(
            "policy->'IsAdministrator' IS DISTINCT FROM 'true'::jsonb",
        ))
        .into_tuple::<(Uuid, JsonValue)>()
        .all(db)
        .await
        .map_err(orm_err)?;
    Ok(rows
        .into_iter()
        .map(|(user_id, policy)| CoverUserPolicy { user_id, policy })
        .collect())
}

pub async fn list_active_policies(pool: &PgPool) -> DbResult<Vec<JsonValue>> {
    Users::find()
        .select_only()
        .column(Column::Policy)
        .filter(active_user())
        .into_tuple::<JsonValue>()
        .all(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn exists(pool: &PgPool, id: Uuid) -> DbResult<bool> {
    Users::find_by_id(id)
        .exists(&orm_db(pool))
        .await
        .map_err(orm_err)
}

pub async fn get_name_by_id(pool: &PgPool, id: Uuid) -> DbResult<Option<String>> {
    Users::find_by_id(id)
        .select_only()
        .column(Column::Name)
        .into_tuple::<String>()
        .one(&orm_db(pool))
        .await
        .map_err(orm_err)
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct StoredPasswordResetPin {
    pub pin: String,
    pub user_ids: [Uuid; 1],
    pub expiration_date: chrono::DateTime<chrono::Utc>,
    #[serde(default)]
    pub failed_attempts: u8,
}

impl StoredPasswordResetPin {
    pub fn decode(raw: &str) -> DbResult<Self> {
        let invalid = || crate::DbError::InternalError("Invalid password reset record".into());
        let entry: Self = serde_json::from_str(raw).map_err(|_| invalid())?;
        if entry.pin.len() != 6
            || !entry.pin.bytes().all(|b| b.is_ascii_digit())
            || entry.user_ids[0].is_nil()
        {
            return Err(invalid());
        }
        Ok(entry)
    }
}

// Match redemption order: reset record, user, sessions. A different account's
// pending reset must survive both password changes and account removal.
async fn remove_account_reset(tx: &DatabaseTransaction, id: Uuid) -> DbResult<bool> {
    let Some(raw) = super::settings::get_locked_on(tx, "forgot_password_pin").await? else {
        return Ok(false);
    };
    if StoredPasswordResetPin::decode(&raw)?.user_ids != [id] {
        return Ok(false);
    }
    super::settings::delete_on(tx, "forgot_password_pin").await?;
    Ok(true)
}

async fn lock_forgot_password_pin_tx(pool: &PgPool) -> DbResult<DatabaseTransaction> {
    let tx = orm_db(pool).begin().await.map_err(orm_err)?;
    super::lock_text_advisory_orm(&tx, "forgot_password_pin").await?;
    Ok(tx)
}

/// Read, evaluate, and update the persisted `forgot_password_pin` JSON payload
/// under a transaction-scoped advisory lock so concurrent requests cannot race.
pub async fn update_password_reset_pin_state<F, E: From<crate::DbError>>(
    pool: &PgPool,
    updater: F,
) -> Result<String, E>
where
    F: FnOnce(Option<String>) -> Result<String, E>,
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
    ClearPassword(Uuid),
}

pub enum PasswordResetRedeemResult {
    NoActivePin,
    DeletedInvalidOrExhausted,
    FailedAttemptRecorded,
    ResetUser(String),
}

/// Atomically evaluate a password-reset PIN submission under the advisory lock.
pub async fn redeem_password_reset_pin_state<F, E: From<crate::DbError>>(
    pool: &PgPool,
    evaluator: F,
) -> Result<PasswordResetRedeemResult, E>
where
    F: FnOnce(String) -> Result<PasswordResetRedeemDecision, E>,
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
        PasswordResetRedeemDecision::ClearPassword(id) => {
            let reset = Users::update_many()
                .col_expr(Column::PasswordHash, Expr::val(String::new()))
                .filter(Column::Id.eq(id))
                .exec_with_returning(&tx)
                .await
                .map_err(orm_err)?;
            let result = if let Some(user) = reset.into_iter().next() {
                super::sessions::revoke_user_tx(&tx, id, None, None).await?;
                PasswordResetRedeemResult::ResetUser(user.name)
            } else {
                PasswordResetRedeemResult::DeletedInvalidOrExhausted
            };
            super::settings::delete_on(&tx, "forgot_password_pin").await?;
            tx.commit().await.map_err(orm_err)?;
            Ok(result)
        }
    }
}

pub async fn exists_any(pool: &PgPool) -> DbResult<bool> {
    has_users(&orm_db(pool)).await
}

async fn has_users(conn: &impl ConnectionTrait) -> DbResult<bool> {
    let first = Users::find()
        .select_only()
        .column(Column::Id)
        .into_tuple::<Uuid>()
        .one(conn)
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
) -> DbResult<Option<Uuid>> {
    let tx = begin_admin_transaction(pool).await?;
    if has_users(&tx).await? {
        tx.rollback().await.map_err(orm_err)?;
        return Ok(None);
    }
    let model = new_user(username, password_hash, policy, configuration);
    let id = insert_user_id(&tx, model).await?;
    tx.commit().await.map_err(orm_err)?;
    Ok(Some(id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::DbBackend;

    #[test]
    fn configuration_container_validation_distinguishes_missing_object_and_corrupt() {
        let uid = Uuid::nil();
        assert!(
            validate_configuration_container_types(uid, "DisplayPreferences", Some("object"), None)
                .is_ok()
        );
        assert!(
            validate_configuration_container_types(
                uid,
                "DisplayPreferences",
                Some("object"),
                Some("object")
            )
            .is_ok()
        );
        for bad_root in [
            None,
            Some("null"),
            Some("array"),
            Some("string"),
            Some("number"),
        ] {
            assert!(matches!(
                validate_configuration_container_types(uid, "DisplayPreferences", bad_root, None),
                Err(crate::DbError::InternalError(_))
            ));
        }
        for bad_section in ["null", "array", "string", "number", "boolean"] {
            assert!(matches!(
                validate_configuration_container_types(
                    uid,
                    "DisplayPreferences",
                    Some("object"),
                    Some(bad_section)
                ),
                Err(crate::DbError::InternalError(_))
            ));
        }
    }

    #[test]
    fn configuration_entry_query_binds_distinct_parameters_for_section_and_key() {
        let id = Uuid::nil();
        let stmt = Users::find_by_id(id)
            .select_only()
            .column_as(Expr::cust("jsonb_typeof(configuration)"), "root_type")
            .column_as(
                Expr::cust_with_values(
                    "jsonb_typeof(configuration -> $1::text)",
                    ["DisplayPreferences".to_owned()],
                ),
                "section_type",
            )
            .column_as(
                Expr::cust_with_values(
                    "configuration -> $1::text -> $2::text",
                    ["DisplayPreferences".to_owned(), "__emby__".to_owned()],
                ),
                "entry",
            )
            .build(DbBackend::Postgres);
        assert!(stmt.sql.contains("$1::text"), "{}", stmt.sql);
        assert!(stmt.sql.contains("$2::text -> $3::text"), "{}", stmt.sql);
        assert!(stmt.sql.contains("$4"), "{}", stmt.sql);
    }
}
