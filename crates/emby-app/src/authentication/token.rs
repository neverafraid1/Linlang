//! Token authentication shares policy validation across keys and stored sessions.
use super::{Accounts, AuthenticatedUser, SessionCache, user_policy_allows_device};
use crate::{AppError, AppResult};
use serde_json::json;
use uuid::Uuid;
#[derive(Debug, Clone)]
pub struct RequestDeviceInfo {
    pub device_id: String,
    pub client_name: Option<String>,
    pub device_name: Option<String>,
    pub version: Option<String>,
    pub remote_end_point: Option<String>,
    pub has_client_identity: bool,
    pub has_client_endpoint: bool,
}

fn fnv1a64(seed: u64, input: &[u8]) -> u64 {
    let mut hash = seed;
    for byte in input {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100_0000_01b3);
    }
    hash
}

// Use the key row and device as the identity, keeping password logins on
// the same device separate from API key sessions.
fn api_key_session_id(key_id: i64, device_id: &str) -> String {
    let input = format!("linlang-api-key-device:{key_id}:{device_id}");
    let first = fnv1a64(0xcbf2_9ce4_8422_2325, input.as_bytes());
    let second = fnv1a64(0xaf63_bd4c_8601_b7df, input.as_bytes());
    format!("{first:016x}{second:016x}")
}

pub async fn device_is_disabled(state: &Accounts, device_id: &str) -> AppResult<bool> {
    if device_id == "unknown" {
        return Ok(false);
    }
    if let Some(disabled) = state.session_cache.cached_device_disabled(device_id).await {
        return Ok(disabled);
    }
    let epoch = state.session_cache.auth_cache_epoch();
    let disabled = emby_db::repo::devices::is_disabled(&state.db, device_id).await?;
    state
        .session_cache
        .cache_device_disabled_if_current(device_id.to_string(), disabled, epoch)
        .await;
    Ok(disabled)
}

async fn upsert_device_info(
    state: &Accounts,
    user_id: Uuid,
    user_name: Option<&str>,
    device: &RequestDeviceInfo,
) -> AppResult<()> {
    if device.device_id == "unknown" {
        return Ok(());
    }
    let user_id = (!user_id.is_nil()).then_some(user_id);
    let options = match device.remote_end_point.as_deref() {
        Some(ip) => json!({ "IpAddress": ip }),
        None => json!({}),
    };
    emby_db::repo::devices::upsert_session_device(
        &state.db,
        &device.device_id,
        device.device_name.as_deref(),
        device.client_name.as_deref(),
        device.version.as_deref(),
        user_id,
        user_name,
        &options,
        device.has_client_identity,
        device.has_client_endpoint,
    )
    .await?;
    Ok(())
}

#[derive(Debug)]
pub enum TokenError {
    Invalid,
    DeviceDisabled,
    UserDisabled,
    MissingKeyOwner,
    MissingSessionOwner,
    Service(AppError),
}
impl From<AppError> for TokenError {
    fn from(err: AppError) -> Self {
        Self::Service(err)
    }
}
impl From<emby_db::DbError> for TokenError {
    fn from(err: emby_db::DbError) -> Self {
        Self::Service(err.into())
    }
}

impl Accounts {
    async fn cached_token<'a>(
        &self,
        token: &str,
        device_id: impl FnOnce() -> &'a str,
    ) -> Result<Option<SessionCache>, TokenError> {
        let cached = match self.session_cache.cached_session(token).await {
            Some(s) if s.is_api_key => {
                let req_device_id = device_id();
                if req_device_id == s.device_id {
                    Some(s)
                } else {
                    self.session_cache
                        .cached_api_key_session(token, req_device_id)
                        .await
                }
            }
            None => {
                self.session_cache
                    .cached_api_key_session(token, device_id())
                    .await
            }
            other => other,
        };

        if let Some(session) = &cached {
            if device_is_disabled(self, &session.device_id).await? {
                return Err(TokenError::DeviceDisabled);
            }
            if !session.is_api_key || session.device_id != "unknown" {
                let _ = self
                    .session_cache
                    .activity_tx
                    .try_send(session.session_id.clone());
            }
        }
        Ok(cached)
    }
    pub async fn authenticate_token(
        &self,
        token: &str,
        device_id: impl FnOnce() -> Option<String>,
        device: impl FnOnce(bool, &[String]) -> RequestDeviceInfo,
    ) -> Result<SessionCache, TokenError> {
        // Password sessions on the hot path need no request header parsing.
        let device_id =
            std::sync::LazyLock::new(|| device_id().unwrap_or_else(|| "unknown".into()));
        if let Some(session) = self.cached_token(token, || device_id.as_str()).await? {
            return Ok(session);
        }
        // Waiters re-read the live cache, including device and revocation checks.
        // API keys can authenticate several distinct devices concurrently.
        let _load = self.session_cache.lock_token_load(token, &device_id).await;
        if let Some(session) = self.cached_token(token, || device_id.as_str()).await? {
            return Ok(session);
        }
        let epoch = self.session_cache.auth_cache_epoch();
        let key = emby_db::repo::api_keys::get_by_key(&self.db, token).await?;
        let stored = if key.is_none() {
            let session = emby_db::repo::sessions::get_by_token(&self.db, token)
                .await?
                .filter(|s| s.is_active)
                .ok_or(TokenError::Invalid)?;
            Some(session)
        } else {
            None
        };
        let owner = key
            .as_ref()
            .and_then(|key| key.user_id)
            .filter(|id| !id.is_nil())
            .or_else(|| stored.as_ref().and_then(|s| s.user_id));
        let user = if let Some(id) = owner {
            Some(
                emby_db::repo::users::access_profile(&self.db, id)
                    .await?
                    .ok_or(if key.is_some() {
                        TokenError::MissingKeyOwner
                    } else {
                        TokenError::MissingSessionOwner
                    })?,
            )
        } else {
            None
        };
        if user
            .as_ref()
            .is_some_and(|user| emby_db::repo::users::policy_is_disabled_flag(&user.policy))
        {
            return Err(TokenError::UserDisabled);
        }
        let admin = (key.is_some() && owner.is_none())
            || user.as_ref().is_some_and(|u| super::is_admin(&u.policy));
        let network = self.network_settings().await?;
        let mut request_device = device(network.is_behind_proxy, &network.local_networks);
        let raw_req_device_id = request_device.device_id.clone();
        if let Some(api_key) = &key {
            if request_device.device_id == "unknown"
                && let Some(reported_device_id) = api_key.reported_device_id.as_deref()
            {
                request_device.device_id = reported_device_id.to_string();
            }
            if request_device.client_name.is_none() {
                request_device.client_name = Some(api_key.name.clone());
            }
            if request_device.device_name.is_none() {
                request_device.device_name = api_key.device_name.clone();
            }
            if request_device.version.is_none() {
                request_device.version = Some(api_key.app_version.clone());
            }
            if request_device.remote_end_point.is_none() && !api_key.ip_address.is_empty() {
                request_device.remote_end_point = Some(api_key.ip_address.clone());
            }
        } else if let Some(session_row) = &stored {
            request_device.device_id = session_row.device_id.clone();
            if request_device.client_name.is_none() {
                request_device.client_name = session_row.client_name.clone();
            }
            if request_device.device_name.is_none() {
                request_device.device_name = session_row.device_name.clone();
            }
            if request_device.version.is_none() {
                request_device.version = session_row
                    .app_version
                    .clone()
                    .or_else(|| session_row.client_version.clone());
            }
            if request_device.remote_end_point.is_none() {
                request_device.remote_end_point = session_row.remote_end_point.clone();
            }
        }
        let allowed = user
            .as_ref()
            .is_none_or(|u| user_policy_allows_device(&u.policy, &request_device.device_id));
        if !allowed && stored.is_some() {
            return Err(TokenError::Invalid);
        }
        if device_is_disabled(self, &request_device.device_id).await? {
            return Err(TokenError::DeviceDisabled);
        }
        if !allowed {
            return Err(TokenError::Invalid);
        }
        let user_id = owner.unwrap_or_else(Uuid::nil);
        let user_name = user.map(|u| u.name);
        upsert_device_info(self, user_id, user_name.as_deref(), &request_device).await?;
        let mut session = if let Some(row) = stored {
            let _ = self.session_cache.activity_tx.try_send(row.id.clone());
            SessionCache {
                session_id: row.id,
                user_id,
                user_name,
                is_admin: admin,
                is_api_key: false,
                client_name: row.client_name,
                device_name: row.device_name,
                device_id: row.device_id,
            }
        } else {
            let key = key.as_ref().ok_or(TokenError::Invalid)?;
            let session_id = api_key_session_id(key.id, &request_device.device_id);
            if request_device.device_id != "unknown" {
                emby_db::repo::sessions::upsert_api_key_session(
                    &self.db,
                    &session_id,
                    key,
                    emby_db::repo::sessions::SessionDevice {
                        id: &request_device.device_id,
                        name: request_device.device_name.as_deref(),
                        client: request_device.client_name.as_deref(),
                        version: request_device.version.as_deref(),
                        remote: request_device.remote_end_point.as_deref(),
                    },
                )
                .await?;
            }
            if !emby_db::repo::api_keys::touch_last_used(&self.db, key).await? {
                return Err(TokenError::Invalid);
            }
            SessionCache {
                session_id,
                user_id,
                user_name,
                is_admin: admin,
                is_api_key: true,
                device_id: request_device.device_id,
                client_name: request_device.client_name.clone(),
                device_name: request_device.device_name,
            }
        };
        self.session_cache
            .cache_session_if_current(token, session.clone(), epoch)
            .await;
        if session.is_api_key {
            self.session_cache
                .cache_api_key_session_if_current(token, &session.device_id, session.clone(), epoch)
                .await;
            if raw_req_device_id != session.device_id {
                self.session_cache
                    .cache_api_key_session_if_current(
                        token,
                        &raw_req_device_id,
                        session.clone(),
                        epoch,
                    )
                    .await;
            }
        }
        session.client_name = session.client_name.or(request_device.client_name);
        Ok(session)
    }

    pub async fn user_name(&self, id: Uuid) -> AppResult<Option<String>> {
        Ok(emby_db::repo::users::get_name_by_id(&self.db, id).await?)
    }
    pub async fn network_settings(&self) -> AppResult<crate::runtime::ClientNetworkConfig> {
        if let Some(cached) = self.runtime_config.read().await.client_network.clone() {
            return Ok(cached);
        }
        let _update = self.runtime_config.lock_updates().await;
        if let Some(cached) = self.runtime_config.read().await.client_network.clone() {
            return Ok(cached);
        }
        let settings = emby_db::repo::settings::get_values(
            &self.db,
            &crate::runtime::ClientNetworkConfig::KEYS,
        )
        .await?;
        let config = crate::runtime::ClientNetworkConfig::from_settings(&settings)?;
        self.runtime_config.write().await.client_network = Some(config.clone());
        Ok(config)
    }
}

impl Accounts {
    /// Revalidate the identity after registering the revocation receiver.
    pub async fn socket_active(
        &self,
        auth: &AuthenticatedUser,
        device_id: &str,
    ) -> AppResult<bool> {
        let token = &auth.token;
        let user_id = auth.user_id;
        if token.is_empty()
            || device_is_disabled(self, device_id).await?
            || (device_id != auth.device_id && device_is_disabled(self, &auth.device_id).await?)
        {
            return Ok(false);
        }
        let cached = if auth.is_api_key {
            self.session_cache
                .cached_api_key_session(token, device_id)
                .await
        } else {
            self.session_cache.cached_session(token).await
        };
        if let Some(cached) = cached.filter(|entry| entry.device_id == device_id) {
            return Ok(cached.user_id == user_id
                && cached.is_admin == auth.is_admin
                && cached.is_api_key == auth.is_api_key
                && (auth.is_api_key || cached.session_id == auth.session_id));
        }

        let session;
        let allowed_device = if auth.is_api_key {
            let Some(key) = emby_db::repo::api_keys::get_by_key(&self.db, token).await? else {
                return Ok(false);
            };
            if key.user_id.unwrap_or_else(Uuid::nil) != user_id {
                return Ok(false);
            }
            device_id
        } else {
            let Some(row) = emby_db::repo::sessions::get_by_token(&self.db, token).await? else {
                return Ok(false);
            };
            if !row.is_active || row.id != auth.session_id || row.user_id != Some(user_id) {
                return Ok(false);
            }
            session = row;
            &session.device_id
        };
        if user_id.is_nil() {
            return Ok(auth.is_api_key && auth.is_admin);
        }
        let policy = emby_db::repo::users::get_policy(&self.db, user_id).await?;
        Ok(policy.is_some_and(|policy| {
            !emby_db::repo::users::policy_is_disabled_flag(&policy)
                && super::is_admin(&policy) == auth.is_admin
                && user_policy_allows_device(&policy, allowed_device)
                && user_policy_allows_device(&policy, device_id)
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cold_token_waiters_use_live_session_and_device_state_after_load() {
        let accounts = crate::runtime::tests::test_state().accounts();
        // A second database lookup after a successful fill would fail.
        accounts.db.close().await;
        let cache = &accounts.session_cache;
        let session = SessionCache {
            session_id: "phone-session".into(),
            user_id: Uuid::new_v4(),
            user_name: None,
            device_id: "phone".into(),
            is_admin: false,
            is_api_key: true,
            client_name: None,
            device_name: None,
        };
        let request = || {
            accounts.authenticate_token(
                "key",
                || Some("phone".into()),
                |_, _| panic!("unexpected second device write"),
            )
        };
        for (revoked, disabled) in [(false, false), (false, true), (true, false)] {
            cache.remove_cached_session("key").await;
            let leader = cache.lock_token_load("key", "phone").await;
            let mut waiter = std::pin::pin!(request());
            assert!(futures_util::poll!(&mut waiter).is_pending());
            let mut other = std::pin::pin!(cache.lock_token_load("key", "tv"));
            assert!(futures_util::poll!(&mut other).is_ready());
            cache.cache_session("key".into(), session.clone()).await;
            cache.cache_device_disabled("phone".into(), disabled).await;
            if revoked {
                cache.remove_cached_session("key").await;
            }
            drop(leader);
            let result = waiter.await;
            if revoked {
                assert!(matches!(result, Err(TokenError::Service(_))));
            } else if disabled {
                assert!(matches!(result, Err(TokenError::DeviceDisabled)));
            } else {
                assert_eq!(result.unwrap().session_id, session.session_id);
            }
        }
    }
}
