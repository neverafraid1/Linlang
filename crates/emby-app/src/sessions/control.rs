//! Control permissions and writes to the same session document as playback.
use super::*;
use crate::{AppError, AppResult};
use emby_db::{
    models::SessionRow,
    repo::{sessions, users},
};
use serde_json::json;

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
    additional_users_from_capabilities(capabilities)
        .iter()
        .any(|user| {
            user.get("UserId")
                .and_then(Value::as_str)
                .and_then(|value| Uuid::parse_str(value).ok())
                == Some(user_id)
        })
}

impl SessionActor<'_> {
    pub fn can_access(&self, row: &SessionRow) -> bool {
        self.is_admin
            || self.session_id == row.id
            || row.user_id == Some(self.user_id)
            || additional_users_contains(&row.capabilities, self.user_id)
    }

    pub async fn require_control(&self, pool: &PgPool, session_id: &str) -> AppResult<()> {
        let row = sessions::get_active_by_id(pool, session_id)
            .await?
            .ok_or_else(|| AppError::NotFound("Session not found".into()))?;
        self.authorize(pool, &row).await
    }

    async fn authorize(&self, pool: &PgPool, row: &SessionRow) -> AppResult<()> {
        if self.can_access(row)
            || users::get_by_id(pool, self.user_id)
                .await?
                .is_some_and(|user| {
                    user.policy
                        .get("EnableRemoteControlOfOtherUsers")
                        .and_then(Value::as_bool)
                        == Some(true)
                })
        {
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
        let lock = self.session_runtime_lock(id);
        let guard = lock.lock_owned().await;
        let Some(row) = sessions::get_active_by_id(pool, id).await? else {
            return match action {
                SessionAction::Patch(_) | SessionAction::Replace(_) => Ok(()),
                _ => Err(AppError::NotFound("Session not found".into())),
            };
        };
        actor.authorize(pool, &row).await?;
        let mut caps = row.capabilities.clone();
        match action {
            SessionAction::Patch(fields) => {
                let root = caps.as_object_mut().ok_or_else(|| {
                    AppError::InternalError("Invalid session capabilities".into())
                })?;
                for key in [
                    "PlayableMediaTypes",
                    "SupportedCommands",
                    "SupportsMediaControl",
                    "SupportsSync",
                ] {
                    if let Some(value) = fields.get(key) {
                        root.insert(key.into(), value.clone());
                    }
                }
            }
            SessionAction::Replace(body) => replace_capabilities(&mut caps, body)?,
            SessionAction::AddUser(id) => {
                let user = users::get_by_id(pool, id)
                    .await?
                    .ok_or_else(|| AppError::NotFound("User not found".into()))?;
                if row.user_id.is_none() || row.user_id == Some(id) {
                    return Ok(());
                }
                change_member(&mut caps, id, Some(user.name))?;
            }
            SessionAction::RemoveUser(id) => change_member(&mut caps, id, None)?,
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

// Clients may replace their device capabilities, never the server-owned
// playback queue, player state or additional users (even on first write).
fn replace_capabilities(caps: &mut Value, mut body: Value) -> AppResult<()> {
    let fields = body
        .as_object_mut()
        .ok_or_else(|| AppError::ValidationError("Expected a capabilities object".into()))?;
    fields.remove(SESSION_STATE_KEY);
    if let Some(runtime) = caps.get(SESSION_STATE_KEY) {
        fields.insert(SESSION_STATE_KEY.into(), runtime.clone());
    }
    *caps = body;
    Ok(())
}

fn change_member(caps: &mut Value, id: Uuid, name: Option<String>) -> AppResult<()> {
    let users = session_state_object_mut(caps)?
        .entry(ADDITIONAL_USERS_STATE_KEY)
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .ok_or_else(|| AppError::InternalError("Invalid additional users".into()))?;
    users.retain(|entry| {
        entry
            .get("UserId")
            .and_then(Value::as_str)
            .and_then(|v| Uuid::parse_str(v).ok())
            != Some(id)
    });
    if let Some(name) = name {
        let user_id = id.simple().to_string();
        users.push(
            json!({"UserId":user_id,"UserName":name,"UserInternalId":stable_numeric_id(&user_id)}),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_capabilities_cannot_assign_additional_users_or_overwrite_playback() {
        let mut caps = json!({});
        let replacement = json!({SESSION_STATE_KEY: {ADDITIONAL_USERS_STATE_KEY:[{"UserId":"injected"}]},"Client":true});
        replace_capabilities(&mut caps, replacement.clone()).unwrap();
        assert_eq!(caps, json!({"Client":true}));
        let member = Uuid::new_v4();
        change_member(&mut caps, member, Some("guest".into())).unwrap();
        caps[SESSION_STATE_KEY][PLAYER_STATE_KEY] = json!({"VolumeLevel":9});
        let prior = caps.clone();
        replace_capabilities(&mut caps, replacement).unwrap();
        assert_eq!(caps, prior);
        change_member(&mut caps, member, None).unwrap();
        assert!(!additional_users_contains(&caps, member));
        assert_eq!(caps[SESSION_STATE_KEY][PLAYER_STATE_KEY]["VolumeLevel"], 9);
    }
}
