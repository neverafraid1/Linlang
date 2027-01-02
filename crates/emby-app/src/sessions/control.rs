//! Control permissions and writes to the same session document as playback.
use super::*;
use crate::{AppError, AppResult};
use emby_db::{
    models::SessionRow,
    repo::{sessions, users},
};
use serde_json::json;

pub const MAX_CAPABILITY_LIST_ITEMS: usize = 128;
pub const MAX_CAPABILITY_ITEM_LEN: usize = 64;
pub const MAX_CAPABILITY_URL_LEN: usize = 512;
pub const MAX_CAPABILITIES_SERIALIZED_BYTES: usize = 32 * 1024;
pub const MAX_ADDITIONAL_USERS: usize = 64;

#[derive(Clone, Copy)]
pub struct SessionActor<'a> {
    pub user_id: Uuid,
    pub session_id: &'a str,
    pub is_admin: bool,
}

pub enum SessionAction {
    Patch(Map<String, Value>),
    Replace(Value),
    AddUser(Uuid),
    RemoveUser(Uuid),
}

pub fn additional_users_contains(capabilities: &Value, user_id: Uuid) -> bool {
    additional_user_ids(capabilities).any(|id| id == user_id)
}

fn policy_allows_remote_control_other_users(policy: Option<&Value>) -> bool {
    policy
        .and_then(|p| p.get("EnableRemoteControlOfOtherUsers"))
        .and_then(Value::as_bool)
        == Some(true)
}

fn target_user_is_disabled(policy: &Value) -> bool {
    let Some(obj) = policy.as_object() else {
        return true;
    };
    match obj.get("IsDisabled") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(disabled)) => *disabled,
        Some(_) => true,
    }
}

pub(super) fn policy_grants_global_remote_control(policy: &Value) -> bool {
    !target_user_is_disabled(policy)
        && (policy.get("IsAdministrator").and_then(Value::as_bool) == Some(true)
            || policy_allows_remote_control_other_users(Some(policy)))
}

impl SessionActor<'_> {
    /// Strict session ownership/management check. Never grants write access to
    /// `AdditionalUsers` members or `EnableRemoteControlOfOtherUsers` delegates.
    pub fn can_manage(&self, row: &SessionRow) -> bool {
        self.is_admin || self.session_id == row.id || row.user_id == Some(self.user_id)
    }

    /// Only session owners and administrators may observe `RemoteEndPoint`.
    pub fn can_view_endpoint(&self, row: &SessionRow) -> bool {
        self.can_manage(row)
    }

    pub fn can_access(&self, row: &SessionRow) -> bool {
        self.can_manage(row) || additional_users_contains(&row.capabilities, self.user_id)
    }

    pub fn require_manage(&self, row: &SessionRow) -> AppResult<()> {
        if self.can_manage(row) {
            return Ok(());
        }
        Err(AppError::Forbidden(
            "Session management is not permitted".into(),
        ))
    }

    pub fn can_remote_control(&self, row: &SessionRow, policy: Option<&Value>) -> bool {
        self.can_manage(row) || policy_allows_remote_control_other_users(policy)
    }

    pub async fn require_control(&self, pool: &PgPool, session_id: &str) -> AppResult<()> {
        let row = sessions::get_active_by_id(pool, session_id)
            .await?
            .ok_or_else(|| AppError::NotFound("Session not found".into()))?;
        if self.can_manage(&row) {
            return Ok(());
        }
        let policy = users::get_policy(pool, self.user_id).await?;
        if self.can_remote_control(&row, policy.as_ref()) {
            return Ok(());
        }
        Err(AppError::Forbidden(
            "Remote control of this session is not permitted".into(),
        ))
    }
}

impl SessionUpdates {
    pub async fn apply(
        self: &Arc<Self>,
        pool: &PgPool,
        jobs: &crate::runtime::JobRuntime,
        actor: SessionActor<'_>,
        id: &str,
        action: SessionAction,
    ) -> AppResult<()> {
        if matches!(action, SessionAction::AddUser(_)) && !actor.is_admin {
            return Err(AppError::Forbidden(
                "Only administrators can add additional users to a session".into(),
            ));
        }
        let lock = self.session_runtime_lock(id);
        let guard = lock.lock_owned().await;
        let Some(row) = sessions::get_active_by_id(pool, id).await? else {
            return match action {
                SessionAction::Patch(_) | SessionAction::Replace(_) => Ok(()),
                _ => Err(AppError::NotFound("Session not found".into())),
            };
        };
        actor.require_manage(&row)?;
        let mut caps = row.capabilities.clone();
        match action {
            SessionAction::Patch(fields) => patch_capabilities(&mut caps, fields)?,
            SessionAction::Replace(body) => replace_capabilities(&mut caps, body)?,
            SessionAction::AddUser(target_id) => {
                let Some(profile) = users::access_profile(pool, target_id).await? else {
                    return Err(AppError::NotFound("User not found".into()));
                };
                if target_user_is_disabled(&profile.policy) {
                    return Err(AppError::Forbidden(
                        "Cannot add a disabled user to a session".into(),
                    ));
                }
                if row.user_id.is_none() || row.user_id == Some(target_id) {
                    return Ok(());
                }
                change_member(&mut caps, target_id, true)?;
            }
            SessionAction::RemoveUser(target_id) => change_member(&mut caps, target_id, false)?,
        }
        if caps != row.capabilities {
            let updates = self.clone();
            let pool = pool.clone();
            let id = id.to_owned();
            return jobs
                .run_owned(async move {
                    let _guard = guard;
                    sessions::update_capabilities(&pool, &id, &caps).await?;
                    updates.cache_session_capabilities(&id, caps.into());
                    updates.invalidate();
                    Ok(())
                })
                .await;
        }
        Ok(())
    }
}

fn canonical_capability_key(key: &str) -> Option<&'static str> {
    match key.to_ascii_lowercase().as_str() {
        "playablemediatypes" => Some("PlayableMediaTypes"),
        "supportedcommands" => Some("SupportedCommands"),
        "queueablemediatypes" => Some("QueueableMediaTypes"),
        "supportsmediacontrol" => Some("SupportsMediaControl"),
        "supportssync" => Some("SupportsSync"),
        "supportspersistentidentifier" => Some("SupportsPersistentIdentifier"),
        "supportscontentuploading" => Some("SupportsContentUploading"),
        "iconurl" => Some("IconUrl"),
        "appstoreurl" => Some("AppStoreUrl"),
        _ => None,
    }
}

fn normalize_capability_string_list(key: &str, value: &Value) -> AppResult<Value> {
    let mut normalized = Vec::new();
    match value {
        Value::Array(items) => {
            if items.len() > MAX_CAPABILITY_LIST_ITEMS {
                return Err(AppError::ValidationError(format!(
                    "{key} exceeds maximum of {MAX_CAPABILITY_LIST_ITEMS} items"
                )));
            }
            for item in items {
                match item {
                    Value::String(raw) => push_capability_token(&mut normalized, key, raw)?,
                    Value::Null => {}
                    _ => {
                        return Err(AppError::ValidationError(format!(
                            "{key} items must be strings"
                        )));
                    }
                }
            }
        }
        Value::String(raw) => {
            for part in raw.split(',') {
                if normalized.len() >= MAX_CAPABILITY_LIST_ITEMS && !part.trim().is_empty() {
                    return Err(AppError::ValidationError(format!(
                        "{key} exceeds maximum of {MAX_CAPABILITY_LIST_ITEMS} items"
                    )));
                }
                push_capability_token(&mut normalized, key, part)?;
            }
        }
        _ => {
            return Err(AppError::ValidationError(format!(
                "{key} must be a list of strings"
            )));
        }
    }
    Ok(Value::Array(normalized))
}

fn push_capability_token(out: &mut Vec<Value>, key: &str, raw: &str) -> AppResult<()> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    if trimmed.len() > MAX_CAPABILITY_ITEM_LEN || trimmed.chars().any(char::is_control) {
        return Err(AppError::ValidationError(format!(
            "{key} entries must be at most {MAX_CAPABILITY_ITEM_LEN} non-control bytes"
        )));
    }
    out.push(Value::String(trimmed.to_owned()));
    Ok(())
}

fn normalize_capability_value(canonical: &str, value: &Value) -> AppResult<Option<Value>> {
    if value.is_null() {
        return Ok(None);
    }
    match canonical {
        "PlayableMediaTypes" | "SupportedCommands" | "QueueableMediaTypes" => {
            normalize_capability_string_list(canonical, value).map(Some)
        }
        "SupportsMediaControl"
        | "SupportsSync"
        | "SupportsPersistentIdentifier"
        | "SupportsContentUploading" => value
            .as_bool()
            .map(|flag| Some(Value::Bool(flag)))
            .ok_or_else(|| AppError::ValidationError(format!("{canonical} must be a boolean"))),
        "IconUrl" | "AppStoreUrl" => {
            let raw = value.as_str().ok_or_else(|| {
                AppError::ValidationError(format!("{canonical} must be a string"))
            })?;
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            if trimmed.len() > MAX_CAPABILITY_URL_LEN || trimmed.chars().any(char::is_control) {
                return Err(AppError::ValidationError(format!(
                    "{canonical} must be at most {MAX_CAPABILITY_URL_LEN} non-control bytes"
                )));
            }
            Ok(Some(Value::String(trimmed.to_owned())))
        }
        _ => Ok(None),
    }
}

fn normalize_capability_map(fields: &Map<String, Value>) -> AppResult<Map<String, Value>> {
    let mut normalized = Map::new();
    for (key, value) in fields {
        let Some(canonical) = canonical_capability_key(key) else {
            continue;
        };
        if let Some(clean) = normalize_capability_value(canonical, value)? {
            normalized.insert(canonical.to_owned(), clean);
        }
    }
    enforce_client_capabilities_size(&normalized)?;
    Ok(normalized)
}

fn enforce_client_capabilities_size(client_caps: &Map<String, Value>) -> AppResult<()> {
    match crate::user_helpers::ensure_serialized_len_within(
        client_caps,
        MAX_CAPABILITIES_SERIALIZED_BYTES,
    ) {
        Ok(_) => Ok(()),
        Err(crate::user_helpers::SerializedLenError::LimitExceeded) => {
            Err(AppError::ValidationError(format!(
                "Session capabilities exceed maximum size of {MAX_CAPABILITIES_SERIALIZED_BYTES} bytes"
            )))
        }
        Err(crate::user_helpers::SerializedLenError::Serialize(err)) => Err(
            AppError::InternalError(format!("Cannot serialize capabilities: {err}")),
        ),
    }
}

fn patch_capabilities(caps: &mut Value, fields: Map<String, Value>) -> AppResult<()> {
    let existing = caps
        .as_object()
        .ok_or_else(|| AppError::InternalError("Invalid session capabilities".into()))?;
    let runtime = existing.get(SESSION_STATE_KEY).cloned();
    let mut merged = Map::new();
    for (key, value) in existing {
        if let Some(canonical) = canonical_capability_key(key) {
            merged.insert(canonical.to_owned(), value.clone());
        }
    }
    for (key, value) in fields {
        let Some(canonical) = canonical_capability_key(&key) else {
            continue;
        };
        if matches!(
            canonical,
            "PlayableMediaTypes" | "SupportedCommands" | "SupportsMediaControl" | "SupportsSync"
        ) && let Some(clean) = normalize_capability_value(canonical, &value)?
        {
            merged.insert(canonical.to_owned(), clean);
        }
    }
    enforce_client_capabilities_size(&merged)?;
    if let Some(runtime) = runtime {
        merged.insert(SESSION_STATE_KEY.into(), runtime);
    }
    *caps = Value::Object(merged);
    Ok(())
}

// Clients may replace their device capabilities, never the server-owned
// playback queue, player state or additional users (even on first write).
fn replace_capabilities(caps: &mut Value, body: Value) -> AppResult<()> {
    let fields = body
        .as_object()
        .ok_or_else(|| AppError::ValidationError("Expected a capabilities object".into()))?;
    let mut normalized = normalize_capability_map(fields)?;
    if let Some(runtime) = caps.get(SESSION_STATE_KEY) {
        normalized.insert(SESSION_STATE_KEY.into(), runtime.clone());
    }
    *caps = Value::Object(normalized);
    Ok(())
}

fn change_member(caps: &mut Value, id: Uuid, add: bool) -> AppResult<()> {
    if additional_users_contains(caps, id) == add {
        return Ok(());
    }
    let users = session_state_object_mut(caps)?
        .entry(ADDITIONAL_USERS_STATE_KEY)
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .ok_or_else(|| AppError::InternalError("Invalid additional users".into()))?;
    if add {
        if users.len() >= MAX_ADDITIONAL_USERS {
            return Err(AppError::ValidationError(format!(
                "Session cannot exceed {MAX_ADDITIONAL_USERS} additional users"
            )));
        }
        users.push(json!({"UserId": id.simple().to_string()}));
    } else {
        users.retain(|entry| additional_user_id(entry) != Some(id));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn sample_session(id: &str, owner: Option<Uuid>, caps: Value) -> SessionRow {
        SessionRow {
            id: id.into(),
            user_id: owner,
            device_id: "dev-1".into(),
            device_name: Some("Living Room".into()),
            client_name: Some("Web".into()),
            client_version: Some("1.0".into()),
            app_version: Some("1.0".into()),
            remote_end_point: Some("192.168.1.50".into()),
            is_active: true,
            last_activity_date: Utc::now(),
            now_playing_item_id: None,
            now_playing_position_ticks: None,
            capabilities: caps,
            created_at: Utc::now(),
        }
    }

    #[test]
    fn full_capabilities_strips_unknown_fields_and_preserves_server_state() {
        let mut caps = json!({});
        let replacement = json!({
            SESSION_STATE_KEY: {ADDITIONAL_USERS_STATE_KEY: [{"UserId": "injected"}]},
            "SupportsMediaControl": true,
            "playableMediaTypes": ["Video", "Audio"],
            "DeviceProfile": {"Huge": "x".repeat(4096)},
            "ArbitraryClientBlob": true,
            "IconUrl": null,
        });
        replace_capabilities(&mut caps, replacement.clone()).unwrap();
        assert_eq!(
            caps,
            json!({
                "SupportsMediaControl": true,
                "PlayableMediaTypes": ["Video", "Audio"],
            })
        );
        let member = Uuid::new_v4();
        change_member(&mut caps, member, true).unwrap();
        assert_eq!(
            caps[SESSION_STATE_KEY][ADDITIONAL_USERS_STATE_KEY],
            json!([{"UserId": member.simple().to_string()}])
        );
        caps[SESSION_STATE_KEY][PLAYER_STATE_KEY] = json!({"VolumeLevel": 9});
        let prior = caps.clone();
        replace_capabilities(&mut caps, replacement).unwrap();
        assert_eq!(caps, prior);
        change_member(&mut caps, member, false).unwrap();
        assert!(!additional_users_contains(&caps, member));
        assert_eq!(caps[SESSION_STATE_KEY][PLAYER_STATE_KEY]["VolumeLevel"], 9);
    }

    #[test]
    fn capabilities_reject_oversized_lists_and_entries() {
        let mut caps = json!({});
        let too_many: Vec<String> = (0..=MAX_CAPABILITY_LIST_ITEMS)
            .map(|i| format!("Cmd{i}"))
            .collect();
        assert!(matches!(
            replace_capabilities(&mut caps, json!({"SupportedCommands": too_many})),
            Err(AppError::ValidationError(_))
        ));

        let too_long_entry = "a".repeat(MAX_CAPABILITY_ITEM_LEN + 1);
        assert!(matches!(
            replace_capabilities(&mut caps, json!({"SupportedCommands": [too_long_entry]})),
            Err(AppError::ValidationError(_))
        ));

        let too_long_url = format!(
            "https://example.invalid/{}",
            "x".repeat(MAX_CAPABILITY_URL_LEN)
        );
        assert!(matches!(
            replace_capabilities(&mut caps, json!({"IconUrl": too_long_url})),
            Err(AppError::ValidationError(_))
        ));

        let mut patch = Map::new();
        patch.insert(
            "SupportedCommands".into(),
            json!(["x".repeat(MAX_CAPABILITY_ITEM_LEN + 1)]),
        );
        assert!(matches!(
            patch_capabilities(&mut caps, patch),
            Err(AppError::ValidationError(_))
        ));
    }

    #[test]
    fn session_actor_splits_management_from_remote_control_and_additional_users() {
        let owner = Uuid::new_v4();
        let remote_controller = Uuid::new_v4();
        let additional = Uuid::new_v4();
        let admin = Uuid::new_v4();

        let mut caps = json!({});
        change_member(&mut caps, additional, true).unwrap();
        let row = sample_session("victim-session", Some(owner), caps);

        let remote_policy = json!({"EnableRemoteControlOfOtherUsers": true});
        let controller_actor = SessionActor {
            user_id: remote_controller,
            session_id: "attacker-session",
            is_admin: false,
        };
        assert!(!controller_actor.can_manage(&row));
        assert!(!controller_actor.can_access(&row));
        assert!(!controller_actor.can_view_endpoint(&row));
        assert!(matches!(
            controller_actor.require_manage(&row),
            Err(AppError::Forbidden(_))
        ));
        assert!(controller_actor.can_remote_control(&row, Some(&remote_policy)));
        assert!(!controller_actor.can_remote_control(&row, Some(&json!({}))));

        let additional_actor = SessionActor {
            user_id: additional,
            session_id: "member-session",
            is_admin: false,
        };
        assert!(additional_actor.can_access(&row));
        assert!(!additional_actor.can_manage(&row));
        assert!(!additional_actor.can_view_endpoint(&row));
        assert!(matches!(
            additional_actor.require_manage(&row),
            Err(AppError::Forbidden(_))
        ));
        assert!(!additional_actor.can_remote_control(&row, Some(&json!({}))));

        let owner_actor = SessionActor {
            user_id: owner,
            session_id: "other-owner-session",
            is_admin: false,
        };
        assert!(owner_actor.can_manage(&row));
        assert!(owner_actor.can_view_endpoint(&row));
        assert!(owner_actor.require_manage(&row).is_ok());

        let admin_actor = SessionActor {
            user_id: admin,
            session_id: "admin-session",
            is_admin: true,
        };
        assert!(admin_actor.can_manage(&row));
        assert!(admin_actor.can_view_endpoint(&row));
        assert!(admin_actor.require_manage(&row).is_ok());
    }

    #[test]
    fn target_user_disabled_check_is_fail_closed() {
        assert!(!target_user_is_disabled(&json!({})));
        assert!(!target_user_is_disabled(&json!({"IsDisabled": false})));
        assert!(!target_user_is_disabled(&json!({"IsDisabled": null})));
        assert!(target_user_is_disabled(&json!({"IsDisabled": true})));
        assert!(target_user_is_disabled(&json!({"IsDisabled": "false"})));
        assert!(target_user_is_disabled(&json!("corrupted")));
    }

    #[test]
    fn additional_users_list_is_bounded() {
        let mut caps = json!({});
        for _ in 0..MAX_ADDITIONAL_USERS {
            change_member(&mut caps, Uuid::new_v4(), true).unwrap();
        }
        assert!(matches!(
            change_member(&mut caps, Uuid::new_v4(), true),
            Err(AppError::ValidationError(_))
        ));
    }
}
