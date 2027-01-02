//! Account administration and credential lifecycle.
mod login;
mod policy;
mod reset;
use super::{Accounts, limits::LoginRateLimiter, revocation::revoke_sessions};
use crate::{
    AppError, AppResult,
    image_store::ImageStore,
    scrobble::{ScrobbleContext, ScrobbleState},
    sessions::SessionUpdates,
    user_helpers::{ConfigurationUpdate, update_configuration},
    webhooks::WebhookService,
};
use emby_catalog::presentation::emby_date;
use emby_core::{concurrency::DynamicGate, webhook::UserWebhookKind};
use emby_db::models::UserImageRow;
use emby_db::repo::users::{self as user_repo, SettingChange};
pub use login::{login, logout};
use policy::*;
pub use reset::{
    ForgotPasswordBody, ForgotPasswordPinBody, forgot_password, redeem_forgot_password_pin,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc};
use uuid::Uuid;

#[derive(Clone)]
pub struct Users {
    pub accounts: Accounts,
    updates: Arc<SessionUpdates>,
    transcode_manager: Arc<emby_media::transcode::TranscodeManager>,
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
        transcode_manager: Arc<emby_media::transcode::TranscodeManager>,
        password_gate: Arc<DynamicGate>,
        login_rate_limiter: Arc<LoginRateLimiter>,
        scrobble: Arc<ScrobbleState>,
        webhooks: Arc<WebhookService>,
    ) -> Users {
        Users {
            accounts: self.accounts(),
            updates,
            transcode_manager,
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

pub async fn avatar(
    state: &Users,
    uid: Uuid,
    kind: &str,
    index: i32,
) -> AppResult<Option<(String, Option<UserImageRow>)>> {
    let kind = crate::image_store::canonical_image_type(kind);
    Ok(
        emby_db::repo::images::get_user_image_with_name(&state.accounts.db, uid, &kind, index)
            .await?,
    )
}
pub async fn delete_avatar(
    state: &Users,
    uid: Uuid,
    kind: &str,
    index: Option<i32>,
) -> AppResult<()> {
    let kind = crate::image_store::canonical_image_type(kind);
    let paths =
        emby_db::repo::images::delete_user_images(&state.accounts.db, uid, &kind, index).await?;
    crate::image_store::remove_unreferenced_image_paths(&state.images, &paths).await;
    Ok(())
}

pub async fn public_users(state: Users, is_lan: bool) -> AppResult<Vec<Value>> {
    let rows = emby_db::repo::users::get_public(&state.accounts.db, is_lan).await?;
    let ids: Vec<_> = rows.iter().map(|user| user.id).collect();
    let images = user_primary_images(&state, &ids).await?;
    Ok(rows
        .iter()
        .map(|user| public_user_to_emby_json(user, &state.accounts.server_id, images.get(&user.id)))
        .collect())
}

pub async fn all_users(state: Users) -> AppResult<Vec<Value>> {
    let rows = emby_db::repo::users::get_all(&state.accounts.db).await?;
    user_rows_to_emby_json(&state, &rows).await
}

pub use emby_db::repo::users::UserFilter;

pub async fn item_exists(state: &Users, id: i64) -> AppResult<bool> {
    Ok(
        emby_db::repo::items::entity_id_for_version(&state.accounts.db, id)
            .await?
            .is_some(),
    )
}

pub async fn query(state: Users, params: UserFilter) -> AppResult<Value> {
    let page = emby_db::repo::users::query(&state.accounts.db, &params).await?;
    let items = user_rows_to_emby_json(&state, &page.items).await?;
    Ok(json!({"Items": items, "TotalRecordCount": page.total_count}))
}

pub async fn prefixes(state: Users, params: UserFilter) -> AppResult<Vec<Value>> {
    let initials = emby_db::repo::users::initials(&state.accounts.db, &params).await?;
    let prefixes = initials
        .iter()
        .filter_map(|name| user_prefix(name))
        .collect::<std::collections::BTreeSet<_>>();
    Ok(prefixes
        .into_iter()
        .map(|prefix| json!({"Name": prefix, "Id": prefix}))
        .collect())
}

pub(crate) async fn hash_password_off_thread(state: &Users, password: &str) -> AppResult<String> {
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
    let cache = &state.accounts.session_cache;
    let mut ids = Vec::with_capacity(revoked.len());
    for (session_id, token) in revoked {
        if let Some(token) = token {
            ids.extend(cache.remove_cached_session_returning_ids(&token).await);
        }
        ids.push(session_id);
    }
    cache
        .evict_user_sessions_except(user_id, Some(keep_session_id))
        .await;
    state.transcode_manager.cancel_by_user_except_session(
        user_id,
        (!keep_session_id.is_empty()).then_some(keep_session_id),
    );
    revoke_sessions(
        cache,
        &state.updates,
        &state.transcode_manager,
        ids,
        Some(keep_session_id),
    )
    .await;
}

pub async fn get(state: Users, uid: Uuid, user_id: String) -> AppResult<Value> {
    let row = emby_db::repo::users::get_by_id(&state.accounts.db, uid)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("User {user_id} not found")))?;
    let mode = subtitle_mode(&state).await?;
    let images = user_primary_images(&state, &[uid]).await?;
    user_row_to_emby_json(&row, &state.accounts.server_id, &mode, images.get(&uid))
}

/// Enforce that only administrators can rename users, while allowing Emby
/// clients that echo an unchanged `UserDto.Name` when saving configuration.
fn resolve_user_rename<'a>(
    is_admin: bool,
    requested: Option<&'a str>,
    current_name: Option<&str>,
) -> AppResult<Option<&'a str>> {
    let Some(raw) = requested else {
        return Ok(None);
    };
    let trimmed = user_name(raw)?;
    if is_admin {
        return Ok(Some(trimmed));
    }
    match current_name {
        Some(existing) if existing == trimmed => Ok(None),
        _ => Err(AppError::Forbidden(
            "Only administrators can rename users".into(),
        )),
    }
}

pub async fn update(
    state: Users,
    uid: Uuid,
    user_id: String,
    is_admin: bool,
    name: Option<String>,
    configuration: Value,
) -> AppResult<()> {
    let new_name = if let Some(requested) = name.as_deref() {
        let trimmed = user_name(requested)?;
        if is_admin {
            Some(trimmed)
        } else {
            let current_name = emby_db::repo::users::get_name_by_id(&state.accounts.db, uid)
                .await?
                .ok_or_else(|| AppError::NotFound(format!("User {user_id} not found")))?;
            resolve_user_rename(false, Some(trimmed), Some(&current_name))?
        }
    } else {
        None
    };
    if !update_configuration(
        &state.accounts,
        uid,
        new_name,
        ConfigurationUpdate::Replace(&configuration),
    )
    .await?
    {
        return Err(AppError::NotFound(format!("User {user_id} not found")));
    }
    Ok(())
}

pub async fn delete(state: Users, uid: Uuid, user_id: String) -> AppResult<()> {
    state
        .accounts
        .jobs
        .clone()
        .run_owned(async move {
            use emby_db::repo::users::DeleteUserResult;
            let audit = state.accounts.activity_log().activity_context().await?;
            let owner = reset::owner(&state).await?;
            let publication = state.webhooks.begin_publication().await?;
            let tx = emby_db::begin_tx(&state.accounts.db).await?;
            let (name, removed_images, reset_removed) =
                match emby_db::repo::users::delete_guarded_tx(&tx, uid).await? {
                    DeleteUserResult::Deleted {
                        name,
                        images,
                        reset_removed,
                    } => (name, images, reset_removed),
                    DeleteUserResult::LastActiveAdmin => {
                        return Err(AppError::ValidationError(
                            "There must be at least one active administrator".into(),
                        ));
                    }
                    DeleteUserResult::NotFound => {
                        return Err(AppError::NotFound(format!("User {user_id} not found")));
                    }
                };
            audit.record_user_deleted_tx(&tx, uid, &name).await?;
            // A lost commit acknowledgement can also mean the user is already gone.
            let committed = state
                .webhooks
                .commit_owner_deletion(uid, async {
                    let result = tx.commit().await;
                    evict_cached_user_sessions(&state, uid).await;
                    state.accounts.media_cache.clear_media_resource_kinds();
                    state
                        .accounts
                        .media_cache
                        .invalidate_media_read_cache()
                        .await;
                    result
                })
                .await;
            drop(publication);
            committed?;
            if reset_removed {
                reset::remove_password_reset_file(&state).await;
            }
            drop(owner);
            state
                .scrobble
                .cleanup_user(&state.scrobble_context, uid)
                .await;
            crate::image_store::remove_unreferenced_image_paths(&state.images, &removed_images)
                .await;
            state
                .accounts
                .emit_user_change(UserWebhookKind::Deleted, uid, name);
            Ok(())
        })
        .await
}

async fn evict_cached_user_sessions(state: &Users, user_id: Uuid) {
    state.updates.clear_session_capabilities();
    state.updates.invalidate();
    state
        .accounts
        .invalidate_user_authorization_cache(user_id)
        .await;
    state.transcode_manager.cancel_by_user(user_id);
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

fn user_name(name: &str) -> AppResult<&str> {
    let name = name.trim();
    (!name.is_empty())
        .then_some(name)
        .ok_or_else(|| AppError::ValidationError("Name is required".into()))
}

async fn finish_user_creation(
    state: &Users,
    name: &str,
    hash: &str,
    policy: &Value,
    configuration: &Value,
    copy_from: Option<Uuid>,
) -> AppResult<Value> {
    crate::user_helpers::validate_stored_configuration(configuration)?;
    let mode = subtitle_mode(state).await?;
    let audit = state.accounts.activity_log().activity_context().await?;
    let tx = emby_db::begin_tx(&state.accounts.db).await?;
    let row =
        emby_db::repo::users::create_tx(&tx, name, hash, policy, configuration, copy_from).await?;
    audit.record_user_created_tx(&tx, row.id, &row.name).await?;
    tx.commit().await?;
    state
        .accounts
        .emit_user_change(UserWebhookKind::Created, row.id, row.name.clone());
    // Neither creation endpoint copies the avatar.
    user_row_to_emby_json(&row, &state.accounts.server_id, &mode, None)
}

pub async fn create(state: Users, body: CreateUserBody) -> AppResult<Value> {
    let name = user_name(body.name.as_deref().unwrap_or_default())?;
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
    let mut policy = default_user_policy();
    let mut configuration = default_user_configuration();
    let mut copy_playstate_from = None;
    if let Some(user) = source_user {
        if user_copy_option_requested(&copy_options, "UserPolicy") {
            emby_catalog::user_policy::ParsedUserPolicy::parse(&user.policy)?;
            policy = user.policy;
        }
        if user_copy_option_requested(&copy_options, "UserConfiguration") {
            configuration = crate::user_helpers::copy_user_configuration(user.configuration)?;
        }
        if user_copy_option_requested(&copy_options, "UserData") {
            copy_playstate_from = Some(user.id);
        }
    }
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
#[serde(rename_all = "PascalCase", default, deny_unknown_fields)]
pub struct CreateLinlangUserBody {
    #[serde(alias = "name")]
    pub name: Option<String>,
    #[serde(alias = "password")]
    pub password: Option<String>,
    #[serde(alias = "copyFromUserId")]
    pub copy_from_user_id: Option<String>,
    #[serde(alias = "userCopyOptions")]
    pub user_copy_options: Vec<String>,
}

pub async fn create_with_password(state: Users, body: CreateLinlangUserBody) -> AppResult<Value> {
    let name = user_name(body.name.as_deref().unwrap_or_default())?;
    let policy = match (body.copy_from_user_id, body.user_copy_options.as_slice()) {
        (None, []) => default_user_policy(),
        (None, _) | (Some(_), []) => {
            return Err(AppError::ValidationError(
                "请选择权限来源和至少一组权限".into(),
            ));
        }
        (Some(id), options) => {
            let id = Uuid::parse_str(&id)
                .map_err(|_| AppError::ValidationError("权限来源用户 ID 无效".into()))?;
            let source = user_repo::get_policy(&state.accounts.db, id)
                .await?
                .ok_or_else(|| AppError::NotFound("权限来源用户不存在".into()))?;
            initial_policy(&source, options)?
        }
    };
    let hash =
        hash_password_off_thread(&state, body.password.as_deref().unwrap_or_default()).await?;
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
            .ok_or_else(|| AppError::ValidationError("NewPw or ResetPassword is required".into()))?
    };
    let hash = hash_password_off_thread(&state, new_pw).await?;
    state
        .accounts
        .jobs
        .clone()
        .run_owned(async move {
            let keep_session =
                (body.reset_password != Some(true) && actor == uid && !session_id.is_empty())
                    .then_some(session_id.as_str());
            let audit = state.accounts.activity_log().activity_context().await?;
            let owner = reset::owner(&state).await?;
            let tx = emby_db::begin_tx(&state.accounts.db).await?;
            let change = emby_db::repo::users::change_password_tx(
                &tx,
                uid,
                (!is_admin).then_some(row.password_hash.as_str()),
                &hash,
                keep_session,
            )
            .await?;
            audit
                .record_user_password_changed_tx(&tx, uid, &row.name)
                .await?;
            let committed = tx.commit().await;
            if committed.is_ok() && change.reset_removed {
                reset::remove_password_reset_file(&state).await;
            }
            drop(owner);
            match (keep_session, committed) {
                (Some(keep), Ok(())) => {
                    evict_revoked_sessions(&state, uid, keep, change.revoked).await
                }
                (_, result) => {
                    evict_cached_user_sessions(&state, uid).await;
                    result?;
                }
            }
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
    emby_catalog::user_policy::ParsedUserPolicy::parse(&body)?;
    if let Some(policy) = body.as_object_mut() {
        policy.insert("EnableLiveTvManagement".into(), Value::Bool(false));
        policy.insert("EnableLiveTvAccess".into(), Value::Bool(false));
        normalize_access_schedule_hours(policy);
    }
    state
        .accounts
        .jobs
        .clone()
        .run_owned(async move {
            use emby_db::repo::users::UpdateUserPolicyResult;
            let audit = state.accounts.activity_log().activity_context().await?;
            let tx = emby_db::begin_tx(&state.accounts.db).await?;
            let name = match emby_db::repo::users::update_policy_tx(&tx, uid, &body).await? {
                UpdateUserPolicyResult::Unchanged => {
                    tx.commit().await?;
                    return Ok(());
                }
                UpdateUserPolicyResult::LastActiveAdmin => {
                    return Err(AppError::ValidationError(
                        "There must be at least one active administrator".into(),
                    ));
                }
                UpdateUserPolicyResult::NotFound => {
                    return Err(AppError::NotFound(format!("User {user_id} not found")));
                }
                UpdateUserPolicyResult::Updated { name } => name,
            };
            audit.record_user_policy_updated_tx(&tx, uid, &name).await?;
            let committed = tx.commit().await;
            evict_cached_user_sessions(&state, uid).await;
            committed?;
            if let Err(error) = state
                .scrobble
                .reload_user(&state.scrobble_context, uid)
                .await
            {
                tracing::warn!(%error, "Failed to reload scrobble cache after user policy update");
            }
            state
                .accounts
                .emit_user_change(UserWebhookKind::PolicyUpdated, uid, name);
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
}

pub async fn link(state: Users, uid: Uuid, body: Value) -> AppResult<()> {
    user_repo::change_setting(&state.accounts.db, uid, SettingChange::Link(body)).await?;
    Ok(())
}

pub async fn unlink(state: Users, uid: Uuid) -> AppResult<()> {
    user_repo::change_setting(&state.accounts.db, uid, SettingChange::Unlink).await?;
    Ok(())
}

pub async fn clear_tracks(
    state: Users,
    uid: Uuid,
    user_id: String,
    track_type: String,
) -> AppResult<()> {
    if !emby_db::repo::users::exists(&state.accounts.db, uid).await? {
        return Err(AppError::NotFound(format!("User {user_id} not found")));
    }
    let track_filter = match track_type.to_ascii_lowercase().as_str() {
        "audio" => Some("audio"),
        "subtitle" | "subtitles" => Some("subtitle"),
        "all" => None,
        _ => return Err(AppError::ValidationError("Unknown track type".into())),
    };
    emby_db::repo::track_selections::delete_for_user(&state.accounts.db, uid, track_filter).await?;
    Ok(())
}

pub async fn typed_setting(state: Users, uid: Uuid, key: String) -> AppResult<Value> {
    let entry =
        user_repo::configuration_entry(&state.accounts.db, uid, "TypedSettings", &key).await?;
    Ok(entry.unwrap_or_else(|| json!({})))
}

pub async fn set_typed_setting(
    state: Users,
    uid: Uuid,
    key: String,
    setting_value: Value,
) -> AppResult<()> {
    crate::user_helpers::validate_typed_setting_entry(&key, &setting_value)?;
    let updated = user_repo::update_configuration_with(&state.accounts.db, uid, |config| {
        crate::user_helpers::apply_typed_setting(config, &key, setting_value)
    })
    .await?;
    if !updated {
        return Err(AppError::NotFound(format!("User {uid} not found")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn non_admin_user_update_allows_unchanged_name_and_blocks_rename() {
        assert_eq!(
            resolve_user_rename(false, None, Some("alice")).unwrap(),
            None
        );
        assert_eq!(
            resolve_user_rename(false, Some("alice"), Some("alice")).unwrap(),
            None
        );
        assert_eq!(
            resolve_user_rename(false, Some("  alice  "), Some("alice")).unwrap(),
            None
        );
        assert!(matches!(
            resolve_user_rename(false, Some("Alice"), Some("alice")),
            Err(AppError::Forbidden(_))
        ));
        assert!(matches!(
            resolve_user_rename(false, Some("admin"), Some("alice")),
            Err(AppError::Forbidden(_))
        ));
        assert!(matches!(
            resolve_user_rename(false, Some("   "), Some("alice")),
            Err(AppError::ValidationError(_))
        ));
        assert_eq!(
            resolve_user_rename(true, Some("  bob  "), Some("alice")).unwrap(),
            Some("bob")
        );
    }
}
