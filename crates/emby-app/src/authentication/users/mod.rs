//! Account administration and credential lifecycle.
mod login;
mod policy;
mod reset;
use super::{Accounts, limits::LoginRateLimiter};
use crate::{
    AppError, AppResult,
    image_store::ImageStore,
    runtime::JobRuntime,
    scrobble::{ScrobbleContext, ScrobbleState},
    sessions::SessionUpdates,
    user_helpers::{ConfigurationUpdate, update_configuration},
    webhooks::WebhookService,
};
use emby_catalog::presentation::{emby_date, ensure_json_object};
use emby_core::{concurrency::DynamicGate, webhook::UserWebhookKind};
pub use login::{login, logout};
use policy::*;
pub use reset::{
    ForgotPasswordBody, ForgotPasswordPinBody, forgot_password, redeem_forgot_password_pin,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc};
use uuid::Uuid;

#[derive(Clone)]
pub struct Users {
    pub accounts: Accounts,
    jobs: JobRuntime,
    updates: Arc<SessionUpdates>,
    password_gate: Arc<DynamicGate>,
    login_rate_limiter: Arc<LoginRateLimiter>,
    data_dir: std::path::PathBuf,
    images: ImageStore,
    scrobble: Arc<ScrobbleState>,
    scrobble_context: ScrobbleContext,
    webhooks: Arc<WebhookService>,
    reset_owner: Arc<tokio::sync::Semaphore>,
}

impl crate::runtime::ServiceFactory {
    pub fn users(
        &self,
        updates: Arc<SessionUpdates>,
        password_gate: Arc<DynamicGate>,
        login_rate_limiter: Arc<LoginRateLimiter>,
        scrobble: Arc<ScrobbleState>,
        webhooks: Arc<WebhookService>,
    ) -> Users {
        Users {
            accounts: self.accounts(),
            jobs: self.jobs.clone(),
            updates,
            password_gate,
            login_rate_limiter,
            data_dir: self.config.data_dir.clone(),
            images: self.image_store(),
            scrobble,
            scrobble_context: self.scrobble_context(),
            webhooks,
            reset_owner: Arc::new(tokio::sync::Semaphore::new(1)),
        }
    }
}

pub struct Avatar {
    pub path: String,
    pub tag: String,
    pub size: Option<i64>,
    pub format: Option<String>,
}
pub async fn avatar(
    state: &Users,
    uid: Uuid,
    kind: &str,
    index: i32,
) -> AppResult<(Option<String>, Option<Avatar>)> {
    let name = state.accounts.user_name(uid).await?;
    let row = emby_db::repo::images::get_user_image(&state.accounts.db, uid, kind, index).await?;
    Ok((
        name,
        row.map(|row| Avatar {
            path: row.path,
            format: row.format,
            size: row.size,
            tag: row.tag,
        }),
    ))
}
pub async fn delete_avatar(
    state: &Users,
    uid: Uuid,
    kind: &str,
    index: Option<i32>,
) -> AppResult<()> {
    let paths =
        emby_db::repo::images::delete_user_images(&state.accounts.db, uid, kind, index).await?;
    crate::image_store::remove_unreferenced_image_paths(&state.images, &paths).await;
    Ok(())
}

pub async fn public_users(state: Users) -> AppResult<Vec<Value>> {
    let rows = emby_db::repo::users::get_public(&state.accounts.db).await?;
    let items = user_rows_to_emby_json(&state, &rows, false).await?;
    Ok(items)
}

pub async fn all_users(state: Users) -> AppResult<Vec<Value>> {
    let rows = emby_db::repo::users::get_all(&state.accounts.db).await?;
    let items = user_rows_to_emby_json(&state, &rows, true).await?;
    Ok(items)
}

pub struct UserFilter {
    pub start_index: Option<i32>,
    pub limit: Option<i32>,
    pub is_hidden: Option<bool>,
    pub is_disabled: Option<bool>,
    pub name_starts_with_or_greater: Option<String>,
    pub sort_order: Option<String>,
}
pub async fn item_exists(state: &Users, id: i64) -> AppResult<bool> {
    Ok(emby_db::repo::items::get_by_id(&state.accounts.db, id)
        .await?
        .is_some())
}

pub(super) fn user_hidden(row: &emby_db::models::UserRow) -> bool {
    row.policy
        .get("IsHidden")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

use crate::authentication::user_is_disabled as user_disabled;

pub(super) fn filter_user_rows(
    mut rows: Vec<emby_db::models::UserRow>,
    q: &UserFilter,
) -> Vec<emby_db::models::UserRow> {
    if let Some(hidden) = q.is_hidden {
        rows.retain(|row| user_hidden(row) == hidden);
    }
    if let Some(disabled) = q.is_disabled {
        rows.retain(|row| user_disabled(row) == disabled);
    }
    if let Some(prefix) = q
        .name_starts_with_or_greater
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_ascii_lowercase)
    {
        rows.retain(|row| {
            let name = row.name.to_ascii_lowercase();
            name.as_str() >= prefix.as_str()
        });
    }
    let descending =
        emby_db::repo::items::SortDirection::parse_first(q.sort_order.as_deref()).is_descending();
    rows.sort_by(|left, right| {
        let ordering = left
            .name
            .to_ascii_lowercase()
            .cmp(&right.name.to_ascii_lowercase());
        if descending {
            ordering.reverse()
        } else {
            ordering
        }
    });
    rows
}

pub(super) fn page_user_rows<T: Clone>(items: &[T], q: &UserFilter) -> Vec<T> {
    let start = q.start_index.unwrap_or(0).max(0) as usize;
    let limit = q
        .limit
        .unwrap_or((items.len().saturating_sub(start)) as i32);
    let limit = limit.max(0) as usize;
    items.iter().skip(start).take(limit).cloned().collect()
}

pub async fn query(state: Users, params: UserFilter) -> AppResult<Value> {
    let rows = filter_user_rows(
        emby_db::repo::users::get_all(&state.accounts.db).await?,
        &params,
    );
    let total = rows.len();
    let rows = page_user_rows(&rows, &params);
    let items = user_rows_to_emby_json(&state, &rows, true).await?;
    Ok(json!({
        "Items": items,
        "TotalRecordCount": total
    }))
}

pub async fn prefixes(state: Users, params: UserFilter) -> AppResult<Vec<Value>> {
    let rows = filter_user_rows(
        emby_db::repo::users::get_all(&state.accounts.db).await?,
        &params,
    );
    let mut prefixes: Vec<Value> = rows
        .iter()
        .filter_map(|row| user_prefix(&row.name))
        .map(|prefix| json!({ "Name": prefix, "Id": prefix }))
        .collect();
    prefixes.sort_by(|left, right| {
        left.get("Name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .cmp(
                right
                    .get("Name")
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
            )
    });
    prefixes.dedup_by(|left, right| left.get("Name") == right.get("Name"));
    Ok(prefixes)
}

async fn hash_password_off_thread(state: &Users, password: &str) -> AppResult<String> {
    if password.is_empty() {
        return Ok(String::new());
    }
    let permit = state.password_gate.acquire().await;
    let password = password.to_owned();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        password_hash_for(&password)
    })
    .await
    .map_err(|error| AppError::InternalError(format!("Password hashing task failed: {error}")))?
}

async fn evict_revoked_sessions(
    state: &Users,
    user_id: Uuid,
    keep_session_id: &str,
    revoked: Vec<(String, Option<String>)>,
) {
    let mut revoked_session_ids = Vec::with_capacity(revoked.len());
    for (session_id, token) in revoked {
        if let Some(token) = token {
            state
                .accounts
                .session_cache
                .remove_cached_session(&token)
                .await;
        }
        if !revoked_session_ids.contains(&session_id) {
            revoked_session_ids.push(session_id);
        }
    }
    state
        .accounts
        .session_cache
        .evict_cached_sessions_by_ids(&revoked_session_ids)
        .await;
    state
        .accounts
        .session_cache
        .evict_user_sessions_except(user_id, Some(keep_session_id))
        .await;
    state.updates.invalidate();
}

pub async fn get(state: Users, uid: Uuid, user_id: String) -> AppResult<Value> {
    let row = emby_db::repo::users::get_by_id(&state.accounts.db, uid)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("User {user_id} not found")))?;
    let fields = UserFields::private(&state).await?;
    let images = user_primary_images(&state, &[uid]).await?;
    let user = user_row_to_emby_json(&row, &state.accounts.server_id, &fields, images.get(&uid));
    Ok(user)
}

pub async fn update(
    state: Users,
    uid: Uuid,
    user_id: String,
    name: Option<String>,
    configuration: Value,
) -> AppResult<()> {
    let new_name = match name {
        Some(name) => {
            let name = name.trim().to_string();
            if name.is_empty() {
                return Err(AppError::ValidationError("Name is required".into()));
            }
            if emby_db::repo::users::get_by_name(&state.accounts.db, &name)
                .await?
                .is_some_and(|user| user.id != uid)
            {
                return Err(AppError::ValidationError(format!(
                    "User '{name}' already exists"
                )));
            }
            Some(name)
        }
        None => None,
    };
    if !update_configuration(
        &state.accounts,
        uid,
        new_name.as_deref(),
        ConfigurationUpdate::Replace(&configuration),
    )
    .await?
    {
        return Err(AppError::NotFound(format!("User {user_id} not found")));
    }
    Ok(())
}

pub async fn delete(state: Users, uid: Uuid, user_id: String) -> AppResult<()> {
    let row = emby_db::repo::users::get_by_id(&state.accounts.db, uid)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("User {user_id} not found")))?;
    state
        .jobs
        .clone()
        .run_owned(async move {
            use emby_db::repo::users::DeleteUserResult;
            let result = emby_db::repo::users::delete_guarded(&state.accounts.db, uid).await;
            if matches!(result, Ok(DeleteUserResult::LastActiveAdmin)) {
                return Err(AppError::ValidationError(
                    "There must be at least one active administrator".into(),
                ));
            }
            // A lost commit acknowledgement can also mean the user is already gone.
            evict_cached_user_sessions(&state, uid).await;
            let DeleteUserResult::Deleted(removed_images) = result? else {
                return Err(AppError::NotFound(format!("User {user_id} not found")));
            };
            state.scrobble.cleanup_user(uid);
            crate::image_store::remove_unreferenced_image_paths(&state.images, &removed_images)
                .await;
            if let Err(error) = state.webhooks.reload().await {
                tracing::warn!(%error, "Failed to reload webhook cache after user deletion");
            }
            if let Err(error) = state.scrobble.reload(&state.scrobble_context).await {
                tracing::warn!(%error, "Failed to reload scrobble cache after user deletion");
            }
            let activity = state
                .accounts
                .activity_log()
                .record_user_deleted(row.id, &row.name)
                .await;
            state
                .accounts
                .emit_user_change(UserWebhookKind::Deleted, row.id, row.name);
            activity?;
            Ok(())
        })
        .await
}

async fn evict_cached_user_sessions(state: &Users, user_id: Uuid) {
    state.updates.invalidate();
    state
        .accounts
        .invalidate_user_authorization_cache(user_id)
        .await;
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct CreateUserBody {
    pub name: Option<String>,
    pub copy_from_user_id: Option<String>,
    pub user_copy_options: Option<Vec<String>>,
}

pub(super) fn user_copy_option_requested(options: &[String], expected: &str) -> bool {
    options
        .iter()
        .any(|option| option.trim().eq_ignore_ascii_case(expected))
}

async fn validate_new_user_name<'a>(state: &Users, name: Option<&'a str>) -> AppResult<&'a str> {
    let name = name.ok_or_else(|| AppError::ValidationError("Name is required".into()))?;
    let name = name.trim();
    if name.is_empty() {
        return Err(AppError::ValidationError("Name is required".into()));
    }
    if emby_db::repo::users::name_exists(&state.accounts.db, name).await? {
        return Err(AppError::ValidationError(format!(
            "User '{name}' already exists"
        )));
    }
    Ok(name)
}

async fn finish_user_creation(
    state: &Users,
    name: &str,
    hash: &str,
    policy: &Value,
    configuration: &Value,
    copy_from: Option<Uuid>,
) -> AppResult<Value> {
    let fields = UserFields::private(state).await?;
    let row = emby_db::repo::users::create_with_optional_playstate_copy(
        &state.accounts.db,
        name,
        hash,
        policy,
        configuration,
        copy_from,
    )
    .await?;
    state
        .accounts
        .activity_log()
        .record_user_created(row.id, &row.name)
        .await?;
    state
        .accounts
        .emit_user_change(UserWebhookKind::Created, row.id, row.name.clone());
    // Creation copies configuration and playstate only, never an avatar.
    let user = user_row_to_emby_json(&row, &state.accounts.server_id, &fields, None);
    Ok(user)
}

pub async fn create(state: Users, body: CreateUserBody) -> AppResult<Value> {
    let name = validate_new_user_name(&state, body.name.as_deref()).await?;
    let copy_options = body.user_copy_options.unwrap_or_default();
    let source_user = match body
        .copy_from_user_id
        .as_deref()
        .filter(|id| !id.is_empty())
    {
        Some(source_user_id) => {
            let source_user_id =
                Uuid::parse_str(source_user_id).map_err(|_| AppError::InvalidMediaId)?;
            // Emby ignores a well-formed but missing copy source and creates a
            // normal user. Keep that distinction from a malformed GUID.
            emby_db::repo::users::get_by_id(&state.accounts.db, source_user_id).await?
        }
        None => None,
    };
    let hash = String::new();
    let policy = source_user
        .as_ref()
        .filter(|_| user_copy_option_requested(&copy_options, "UserPolicy"))
        .map(|user| user.policy.clone())
        .unwrap_or_else(default_user_policy);
    let configuration = source_user
        .as_ref()
        .filter(|_| user_copy_option_requested(&copy_options, "UserConfiguration"))
        .map(|user| user.configuration.clone())
        .unwrap_or_else(default_user_configuration);
    let copy_playstate_from = user_copy_option_requested(&copy_options, "UserData")
        .then(|| source_user.as_ref().map(|user| user.id))
        .flatten();
    finish_user_creation(
        &state,
        name,
        &hash,
        &policy,
        &configuration,
        copy_playstate_from,
    )
    .await
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct CreateLinlangUserBody {
    #[serde(alias = "name")]
    pub name: Option<String>,
    #[serde(alias = "password")]
    pub password: Option<String>,
}

pub async fn create_with_password(state: Users, body: CreateLinlangUserBody) -> AppResult<Value> {
    let name = validate_new_user_name(&state, body.name.as_deref()).await?;
    let hash = match body.password.as_deref() {
        Some(pw) if !pw.is_empty() => hash_password_off_thread(&state, pw).await?,
        _ => String::new(),
    };
    if !hash.is_empty() && emby_db::repo::users::name_exists(&state.accounts.db, name).await? {
        return Err(AppError::ValidationError(format!(
            "User '{name}' already exists"
        )));
    }
    let policy = default_user_policy();
    let configuration = default_user_configuration();
    finish_user_creation(&state, name, &hash, &policy, &configuration, None).await
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct ChangePasswordBody {
    pub(super) current_pw: Option<String>,
    pub(super) new_pw: Option<String>,
    pub(super) current_password: Option<String>,
    pub(super) new_password: Option<String>,
    pub(super) reset_password: Option<bool>,
}

pub async fn change_password(
    state: Users,
    uid: Uuid,
    user_id: String,
    is_admin: bool,
    actor: Uuid,
    session_id: String,
    body: ChangePasswordBody,
) -> AppResult<()> {
    let row = emby_db::repo::users::get_by_id(&state.accounts.db, uid)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("User {user_id} not found")))?;

    // Non-admins must verify current password
    if !is_admin {
        let current = body
            .current_pw
            .as_deref()
            .or(body.current_password.as_deref())
            .unwrap_or("");
        if !verify_password_off_thread(&state, current, &row.password_hash).await? {
            return Err(AppError::Unauthorized(
                "Current password is incorrect".into(),
            ));
        }
    }

    let new_pw = if body.reset_password == Some(true) {
        ""
    } else {
        body.new_pw
            .as_deref()
            .or(body.new_password.as_deref())
            .unwrap_or("")
    };
    let hash = hash_password_off_thread(&state, new_pw).await?;
    state
        .jobs
        .clone()
        .run_owned(async move {
            let keep_session =
                (body.reset_password != Some(true) && actor == uid && !session_id.is_empty())
                    .then_some(session_id.as_str());
            let result = emby_db::repo::users::change_password(
                &state.accounts.db,
                uid,
                (!is_admin).then_some(row.password_hash.as_str()),
                &hash,
                keep_session,
            )
            .await;
            match (keep_session, result) {
                (Some(keep), Ok(revoked)) => {
                    evict_revoked_sessions(&state, uid, keep, revoked).await
                }
                (_, result) => {
                    evict_cached_user_sessions(&state, uid).await;
                    result?;
                }
            }
            state
                .accounts
                .activity_log()
                .record_user_password_changed(row.id, &row.name)
                .await?;
            state
                .accounts
                .emit_user_change(UserWebhookKind::PasswordChanged, row.id, row.name);
            Ok(())
        })
        .await
}

pub async fn update_policy(
    state: Users,
    uid: Uuid,
    user_id: String,
    mut body: Value,
) -> AppResult<()> {
    if let Some(policy) = body.as_object_mut() {
        policy.insert("EnableLiveTvManagement".into(), Value::Bool(false));
        policy.insert("EnableLiveTvAccess".into(), Value::Bool(false));
        normalize_access_schedule_hours(policy);
    }
    let revoke_all_tokens = body
        .get("IsDisabled")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let enabled_devices = (!revoke_all_tokens
        && !body
            .get("EnableAllDevices")
            .and_then(Value::as_bool)
            .unwrap_or(true))
    .then(|| {
        body.get("EnabledDevices")
            .and_then(Value::as_array)
            .map(|devices| {
                devices
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    });
    state
        .jobs
        .clone()
        .run_owned(async move {
            use emby_db::repo::users::UpdateUserPolicyResult;
            let result = emby_db::repo::users::update_policy_and_revoke_sessions_guarded(
                &state.accounts.db,
                uid,
                &body,
                revoke_all_tokens,
                enabled_devices.as_deref(),
            )
            .await;
            if matches!(result, Ok(UpdateUserPolicyResult::LastActiveAdmin)) {
                return Err(AppError::ValidationError(
                    "There must be at least one active administrator".into(),
                ));
            }
            evict_cached_user_sessions(&state, uid).await;
            let UpdateUserPolicyResult::Updated(row) = result? else {
                return Err(AppError::NotFound(format!("User {user_id} not found")));
            };
            if let Err(error) = state.scrobble.reload(&state.scrobble_context).await {
                tracing::warn!(%error, "Failed to reload scrobble cache after user policy update");
            }
            state
                .accounts
                .activity_log()
                .record_user_policy_updated(row.id, &row.name)
                .await?;
            state
                .accounts
                .emit_user_change(UserWebhookKind::PolicyUpdated, row.id, row.name);
            Ok(())
        })
        .await
}

pub(super) fn normalize_access_schedule_hours(policy: &mut serde_json::Map<String, Value>) {
    let Some(schedules) = policy
        .get_mut("AccessSchedules")
        .and_then(Value::as_array_mut)
    else {
        return;
    };

    for schedule in schedules {
        let Some(schedule) = schedule.as_object_mut() else {
            continue;
        };
        for field in ["StartHour", "EndHour"] {
            let Some(value) = schedule.get_mut(field) else {
                continue;
            };
            let Some(hour) = value.as_f64() else {
                continue;
            };
            if hour.fract() == 0.0 && hour >= i64::MIN as f64 && hour <= i64::MAX as f64 {
                *value = Value::Number((hour as i64).into());
            }
        }
    }
}

impl Accounts {
    pub fn server_id(&self) -> &str {
        &self.server_id
    }
    pub async fn configuration(&self, uid: Uuid) -> AppResult<Value> {
        let row = emby_db::repo::users::get_by_id(&self.db, uid)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("User {uid} not found")))?;
        if !row.configuration.is_object() {
            return Err(AppError::InternalError(
                "Invalid stored user configuration".into(),
            ));
        }
        Ok(row.configuration)
    }
    pub async fn edit_configuration(
        &self,
        uid: Uuid,
        edit: impl FnOnce(&mut Value),
    ) -> AppResult<()> {
        let updated = emby_db::repo::users::update_configuration_with(&self.db, uid, edit).await?;
        if !updated {
            return Err(AppError::NotFound(format!("User {uid} not found")));
        }
        Ok(())
    }
}
pub async fn link(state: Users, uid: Uuid, body: Value) -> AppResult<()> {
    state
        .accounts
        .edit_configuration(uid, |value| {
            let config = ensure_json_object(value);
            config.insert("ConnectLink".into(), body);
        })
        .await
}

pub async fn unlink(state: Users, uid: Uuid) -> AppResult<()> {
    state
        .accounts
        .edit_configuration(uid, |value| {
            let config = ensure_json_object(value);
            config.remove("ConnectLink");
            config.remove("ConnectUserId");
            config.remove("ConnectUserName");
        })
        .await
}

pub async fn clear_tracks(
    state: Users,
    uid: Uuid,
    user_id: String,
    track_type: String,
) -> AppResult<()> {
    if emby_db::repo::users::get_by_id(&state.accounts.db, uid)
        .await?
        .is_none()
    {
        return Err(AppError::NotFound(format!("User {user_id} not found")));
    }
    let track_filter = match track_type.to_ascii_lowercase().as_str() {
        "audio" => Some("audio"),
        "subtitle" | "subtitles" => Some("subtitle"),
        _ => None,
    };
    emby_db::repo::track_selections::delete_for_user(&state.accounts.db, uid, track_filter).await?;
    Ok(())
}

pub async fn typed_setting(state: Users, uid: Uuid, key: String) -> AppResult<Value> {
    let config = state.accounts.configuration(uid).await?;
    let value = config
        .get("TypedSettings")
        .and_then(Value::as_object)
        .and_then(|settings| settings.get(&key))
        .cloned()
        .unwrap_or_else(|| json!({}));
    Ok(value)
}

pub async fn set_typed_setting(
    state: Users,
    uid: Uuid,
    key: String,
    setting_value: Value,
) -> AppResult<()> {
    state
        .accounts
        .edit_configuration(uid, |value| {
            let config = ensure_json_object(value);
            let settings = config.entry("TypedSettings").or_insert(Value::Null);
            ensure_json_object(settings).insert(key, setting_value);
        })
        .await
}

#[cfg(test)]
#[test]
fn access_schedule_whole_hours_use_embys_integer_json_representation()
-> Result<(), Box<dyn std::error::Error>> {
    let mut policy: Value = serde_json::from_value(json!({
        "AccessSchedules": [
            { "DayOfWeek": "Everyday", "StartHour": 0.0, "EndHour": 1.0 },
            { "DayOfWeek": "Monday", "StartHour": 1.5, "EndHour": 23.99 }
        ]
    }))?;

    normalize_access_schedule_hours(policy.as_object_mut().ok_or("policy")?);

    assert_eq!(policy["AccessSchedules"][0]["StartHour"], json!(0));
    assert_eq!(policy["AccessSchedules"][0]["EndHour"], json!(1));
    assert_eq!(policy["AccessSchedules"][1]["StartHour"], json!(1.5));
    assert_eq!(policy["AccessSchedules"][1]["EndHour"], json!(23.99));
    Ok(())
}
