//! Token authentication shares policy validation across keys and stored sessions.
use super::{Accounts, AuthenticatedUser, SessionCache, user_policy_allows_device};
use crate::{AppError, AppResult};
use emby_db::{
    models::ApiKeyRow,
    repo::{sessions::TokenSession, users::UserAccessProfile},
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::net::IpAddr;
use std::sync::Arc;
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

impl RequestDeviceInfo {
    // Check before merging stored device defaults. Only the request endpoint
    // identifies this caller, including on a cache hit.
    fn check_remote_ip(&self, network: &crate::runtime::ClientNetworkPolicy) -> AppResult<()> {
        let ip = self
            .remote_end_point
            .as_deref()
            .and_then(|addr| addr.parse().ok());
        if !network.permits_ip(ip) {
            return Err(AppError::Forbidden("Remote access is disabled.".into()));
        }
        Ok(())
    }
}

enum ResolvedCredential {
    ApiKey(ApiKeyRow),
    Session(TokenSession),
}

impl ResolvedCredential {
    fn owner_id(&self) -> Option<Uuid> {
        match self {
            Self::ApiKey(key) => key.user_id.filter(|id| !id.is_nil()),
            Self::Session(row) => row.user_id,
        }
    }
}

fn merge_request_device_defaults(
    request_device: &mut RequestDeviceInfo,
    credential: &ResolvedCredential,
) {
    match credential {
        ResolvedCredential::ApiKey(api_key) => {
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
        }
        ResolvedCredential::Session(session_row) => {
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
    }
}

/// Derive a deterministic, offline-unguessable session ID per `(api_key, device_id)`,
/// keyed by the secret API key value alongside `key_id` and `device_id` with
/// length-prefixed framing to eliminate delimiter ambiguity.
fn api_key_session_id(key_id: i64, key_secret: &str, device_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"linlang-api-key-device-v2:");
    hasher.update(key_id.to_be_bytes());
    hasher.update((key_secret.len() as u64).to_be_bytes());
    hasher.update(key_secret.as_bytes());
    hasher.update((device_id.len() as u64).to_be_bytes());
    hasher.update(device_id.as_bytes());
    let digest = hasher.finalize();
    hex::encode(&digest[..16])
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
    pub fn auth_cache_epoch(&self) -> u64 {
        self.session_cache.auth_cache_epoch()
    }

    async fn cached_token<'a>(
        &self,
        token: &str,
        device_id: impl FnOnce() -> &'a str,
    ) -> Option<SessionCache> {
        match self.session_cache.cached_session(token).await {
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
        }
    }

    async fn accept_cached_token(
        &self,
        session: SessionCache,
        device: impl FnOnce(bool, &[crate::runtime::ParsedNetwork]) -> RequestDeviceInfo,
    ) -> Result<SessionCache, TokenError> {
        if device_is_disabled(self, &session.device_id).await? {
            return Err(TokenError::DeviceDisabled);
        }
        let network = self.network_settings().await?;
        if !network.remote_ip_filter.is_empty() {
            let current = device(network.is_behind_proxy, &network.local_networks);
            current.check_remote_ip(&network)?;
        }
        if !session.is_api_key || session.device_id != "unknown" {
            let _ = self
                .session_cache
                .activity_tx
                .try_send(session.session_id.clone());
        }
        Ok(session)
    }

    pub async fn authenticate_token(
        &self,
        token: &str,
        device_id: impl FnOnce() -> Option<String>,
        device: impl FnOnce(bool, &[crate::runtime::ParsedNetwork]) -> RequestDeviceInfo,
    ) -> Result<SessionCache, TokenError> {
        self.authenticate_token_with_epoch(token, device_id, device)
            .await
            .map(|(session, _)| session)
    }

    pub async fn authenticate_token_with_epoch(
        &self,
        token: &str,
        device_id: impl FnOnce() -> Option<String>,
        device: impl FnOnce(bool, &[crate::runtime::ParsedNetwork]) -> RequestDeviceInfo,
    ) -> Result<(SessionCache, u64), TokenError> {
        // Cached password sessions need device headers only for an active IP filter.
        let device_id =
            std::sync::LazyLock::new(|| device_id().unwrap_or_else(|| "unknown".into()));
        let fast_epoch = self.session_cache.auth_cache_epoch();
        if let Some(session) = self.cached_token(token, || device_id.as_str()).await {
            let accepted = self.accept_cached_token(session, device).await?;
            return Ok((accepted, fast_epoch));
        }
        // Waiters re-read the live cache, including device and revocation checks.
        // API keys can authenticate several distinct devices concurrently.
        let _load = self.session_cache.lock_token_load(token, &device_id).await;
        let wait_epoch = self.session_cache.auth_cache_epoch();
        if let Some(session) = self.cached_token(token, || device_id.as_str()).await {
            let accepted = self.accept_cached_token(session, device).await?;
            return Ok((accepted, wait_epoch));
        }

        let mut lazy_device_fn = Some(device);
        let mut resolved_base_device: Option<(RequestDeviceInfo, String)> = None;

        for _ in 0..3 {
            let epoch = self.session_cache.auth_cache_epoch();
            let credential = self.load_credential(token).await?;
            let user = self.resolve_credential_owner(&credential).await?;
            if resolved_base_device.is_none()
                && let Some(device_fn) = lazy_device_fn.take()
            {
                let network = self.network_settings().await?;
                let base = device_fn(network.is_behind_proxy, &network.local_networks);
                base.check_remote_ip(&network)?;
                let raw_id = base.device_id.clone();
                resolved_base_device = Some((base, raw_id));
            }
            let Some((base_request_device, raw_req_device_id)) = resolved_base_device.as_ref()
            else {
                return Err(TokenError::Invalid);
            };
            let mut request_device = base_request_device.clone();
            merge_request_device_defaults(&mut request_device, &credential);
            self.validate_device_access(&credential, user.as_ref(), &request_device.device_id)
                .await?;
            if self.session_cache.auth_cache_epoch() != epoch {
                continue;
            }
            let Some(mut session) = self
                .establish_session(token, credential, user, &request_device, epoch)
                .await?
            else {
                continue;
            };
            self.publish_authenticated_session(token, raw_req_device_id, &session, epoch)
                .await;
            session.client_name = session.client_name.or(request_device.client_name);
            return Ok((session, epoch));
        }
        // If revocations continuously advance the epoch across three back-to-back
        // checks, verify liveness one final time without writing stale cache entries.
        let epoch = self.session_cache.auth_cache_epoch();
        let credential = self.load_credential(token).await?;
        let user = self.resolve_credential_owner(&credential).await?;
        let (mut request_device, _) = match resolved_base_device {
            Some(pair) => pair,
            None => {
                let Some(device_fn) = lazy_device_fn.take() else {
                    return Err(TokenError::Invalid);
                };
                let network = self.network_settings().await?;
                let base = device_fn(network.is_behind_proxy, &network.local_networks);
                base.check_remote_ip(&network)?;
                let raw_id = base.device_id.clone();
                (base, raw_id)
            }
        };
        merge_request_device_defaults(&mut request_device, &credential);
        self.validate_device_access(&credential, user.as_ref(), &request_device.device_id)
            .await?;
        let mut session = self
            .establish_session_verified(token, credential, user, &request_device, epoch, false)
            .await?
            .ok_or(TokenError::Invalid)?;
        session.client_name = session.client_name.or(request_device.client_name);
        Ok((session, epoch))
    }

    async fn load_credential(&self, token: &str) -> Result<ResolvedCredential, TokenError> {
        if let Some(key) = emby_db::repo::api_keys::get_by_key(&self.db, token).await? {
            return Ok(ResolvedCredential::ApiKey(key));
        }
        emby_db::repo::sessions::get_by_token(&self.db, token)
            .await?
            .filter(|session| session.is_active)
            .map(ResolvedCredential::Session)
            .ok_or(TokenError::Invalid)
    }

    async fn resolve_credential_owner(
        &self,
        credential: &ResolvedCredential,
    ) -> Result<Option<UserAccessProfile>, TokenError> {
        let Some(id) = credential.owner_id() else {
            return Ok(None);
        };
        let user = emby_db::repo::users::access_profile(&self.db, id)
            .await?
            .ok_or(match credential {
                ResolvedCredential::ApiKey(_) => TokenError::MissingKeyOwner,
                ResolvedCredential::Session(_) => TokenError::MissingSessionOwner,
            })?;
        if emby_db::repo::users::policy_is_disabled_flag(&user.policy) {
            return Err(TokenError::UserDisabled);
        }
        Ok(Some(user))
    }

    async fn validate_device_access(
        &self,
        credential: &ResolvedCredential,
        user: Option<&UserAccessProfile>,
        device_id: &str,
    ) -> Result<(), TokenError> {
        let allowed = user.is_none_or(|u| user_policy_allows_device(&u.policy, device_id));
        if !allowed && matches!(credential, ResolvedCredential::Session(_)) {
            return Err(TokenError::Invalid);
        }
        if device_is_disabled(self, device_id).await? {
            return Err(TokenError::DeviceDisabled);
        }
        if !allowed {
            return Err(TokenError::Invalid);
        }
        Ok(())
    }

    async fn establish_session(
        &self,
        token: &str,
        credential: ResolvedCredential,
        user: Option<UserAccessProfile>,
        device: &RequestDeviceInfo,
        epoch: u64,
    ) -> Result<Option<SessionCache>, TokenError> {
        self.establish_session_verified(token, credential, user, device, epoch, true)
            .await
    }

    async fn establish_session_verified(
        &self,
        token: &str,
        credential: ResolvedCredential,
        user: Option<UserAccessProfile>,
        device: &RequestDeviceInfo,
        epoch: u64,
        require_stable_epoch: bool,
    ) -> Result<Option<SessionCache>, TokenError> {
        if require_stable_epoch && self.session_cache.auth_cache_epoch() != epoch {
            return Ok(None);
        }
        match credential {
            ResolvedCredential::Session(row) => {
                self.establish_password_session(
                    token,
                    row,
                    user,
                    device,
                    epoch,
                    require_stable_epoch,
                )
                .await
            }
            ResolvedCredential::ApiKey(key) => {
                self.establish_api_key_session(key, user, device, epoch, require_stable_epoch)
                    .await
            }
        }
    }

    async fn establish_password_session(
        &self,
        token: &str,
        row: TokenSession,
        _initial_user: Option<UserAccessProfile>,
        device: &RequestDeviceInfo,
        epoch: u64,
        require_stable_epoch: bool,
    ) -> Result<Option<SessionCache>, TokenError> {
        let live_row = emby_db::repo::sessions::get_by_token(&self.db, token)
            .await?
            .filter(|live| {
                live.is_active
                    && live.id == row.id
                    && live.user_id == row.user_id
                    && live.device_id == row.device_id
            })
            .ok_or(TokenError::Invalid)?;
        let cred = ResolvedCredential::Session(live_row);
        let live_user = self.resolve_credential_owner(&cred).await?;
        self.validate_device_access(&cred, live_user.as_ref(), &device.device_id)
            .await?;
        if require_stable_epoch && self.session_cache.auth_cache_epoch() != epoch {
            return Ok(None);
        }
        let ResolvedCredential::Session(live_row) = cred else {
            return Err(TokenError::Invalid);
        };
        let user_id = live_row.user_id.unwrap_or_else(Uuid::nil);
        let is_admin = live_user
            .as_ref()
            .is_some_and(|u| super::is_admin(&u.policy));
        let user_name = if let Some(profile) = live_user {
            self.authorization
                .cache_user_policy_if_current(user_id, profile.policy, epoch)
                .await;
            Some(profile.name)
        } else {
            None
        };
        if !require_stable_epoch || self.session_cache.auth_cache_epoch() == epoch {
            upsert_device_info(self, user_id, user_name.as_deref(), device).await?;
        }
        let _ = self.session_cache.activity_tx.try_send(live_row.id.clone());
        Ok(Some(SessionCache {
            session_id: live_row.id,
            user_id,
            user_name,
            is_admin,
            is_api_key: false,
            client_name: live_row.client_name,
            device_name: live_row.device_name,
            device_id: live_row.device_id,
        }))
    }

    async fn establish_api_key_session(
        &self,
        key: ApiKeyRow,
        _initial_user: Option<UserAccessProfile>,
        device: &RequestDeviceInfo,
        epoch: u64,
        require_stable_epoch: bool,
    ) -> Result<Option<SessionCache>, TokenError> {
        if !emby_db::repo::api_keys::touch_last_used(&self.db, &key).await? {
            return Err(TokenError::Invalid);
        }
        let cred = ResolvedCredential::ApiKey(key);
        let live_user = self.resolve_credential_owner(&cred).await?;
        self.validate_device_access(&cred, live_user.as_ref(), &device.device_id)
            .await?;
        if require_stable_epoch && self.session_cache.auth_cache_epoch() != epoch {
            return Ok(None);
        }
        let user_id = cred.owner_id().unwrap_or_else(Uuid::nil);
        let is_admin = live_user.is_none()
            || live_user
                .as_ref()
                .is_some_and(|u| super::is_admin(&u.policy));
        let ResolvedCredential::ApiKey(key) = cred else {
            return Err(TokenError::Invalid);
        };
        let session_id = api_key_session_id(key.id, &key.key, &device.device_id);
        if device.device_id != "unknown" {
            self.upsert_verified_api_key_session(&session_id, &key, device)
                .await?;
        }
        let user_name = if let Some(profile) = live_user {
            self.authorization
                .cache_user_policy_if_current(user_id, profile.policy, epoch)
                .await;
            Some(profile.name)
        } else {
            None
        };
        if !require_stable_epoch || self.session_cache.auth_cache_epoch() == epoch {
            upsert_device_info(self, user_id, user_name.as_deref(), device).await?;
        }
        Ok(Some(SessionCache {
            session_id,
            user_id,
            user_name,
            is_admin,
            is_api_key: true,
            device_id: device.device_id.clone(),
            client_name: device.client_name.clone(),
            device_name: device.device_name.clone(),
        }))
    }

    async fn upsert_verified_api_key_session(
        &self,
        session_id: &str,
        key: &ApiKeyRow,
        device: &RequestDeviceInfo,
    ) -> Result<(), TokenError> {
        let result = emby_db::repo::sessions::upsert_api_key_session(
            &self.db,
            session_id,
            key,
            emby_db::repo::sessions::SessionDevice {
                id: &device.device_id,
                name: device.device_name.as_deref(),
                client: device.client_name.as_deref(),
                version: device.version.as_deref(),
                remote: device.remote_end_point.as_deref(),
            },
        )
        .await;
        match result {
            Ok(()) => Ok(()),
            Err(err) if err.sqlstate_code().as_deref() == Some("23503") => {
                if emby_db::repo::api_keys::get_by_key(&self.db, &key.key)
                    .await?
                    .is_none()
                {
                    return Err(TokenError::Invalid);
                }
                if let Some(uid) = key.user_id.filter(|id| !id.is_nil())
                    && emby_db::repo::users::access_profile(&self.db, uid)
                        .await?
                        .is_none()
                {
                    return Err(TokenError::MissingKeyOwner);
                }
                Err(TokenError::Invalid)
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn publish_authenticated_session(
        &self,
        token: &str,
        raw_req_device_id: &str,
        session: &SessionCache,
        epoch: u64,
    ) {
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
                        raw_req_device_id,
                        session.clone(),
                        epoch,
                    )
                    .await;
            }
        }
    }

    pub async fn user_name(&self, id: Uuid) -> AppResult<Option<String>> {
        Ok(emby_db::repo::users::get_name_by_id(&self.db, id).await?)
    }
    pub async fn network_settings(&self) -> AppResult<crate::runtime::ClientNetworkPolicy> {
        self.runtime_config.client_network(&self.db).await
    }

    pub async fn cached_remote_client_bitrate_limit(&self) -> Option<u64> {
        self.runtime_config
            .cached_remote_client_bitrate_limit()
            .await
    }

    pub async fn remote_client_bitrate_limit(&self) -> AppResult<u64> {
        self.runtime_config
            .remote_client_bitrate_limit(&self.db)
            .await
    }

    pub async fn cached_remote_access_enabled(&self) -> Option<bool> {
        self.runtime_config.cached_enable_remote_access().await
    }

    pub async fn remote_access_enabled(&self) -> AppResult<bool> {
        self.runtime_config.enable_remote_access(&self.db).await
    }

    pub async fn cached_user_remote_access_enabled(&self, user_id: Uuid) -> Option<bool> {
        if user_id.is_nil() {
            return Some(true);
        }
        self.authorization
            .cached_parsed_policy(user_id)
            .await
            .map(|policy| policy.enable_remote_access)
    }

    pub async fn user_remote_access_enabled(&self, user_id: Uuid) -> AppResult<bool> {
        if user_id.is_nil() {
            return Ok(true);
        }
        if let Some(policy) = self.authorization.cached_parsed_policy(user_id).await {
            return Ok(policy.enable_remote_access);
        }
        let epoch = self.authorization.auth_cache_epoch();
        let Some(raw) = emby_db::repo::users::get_policy(&self.db, user_id).await? else {
            return Ok(false);
        };
        let parsed = Arc::new(emby_catalog::user_policy::ParsedUserPolicy::parse(&raw)?);
        let enabled = parsed.enable_remote_access;
        self.authorization
            .cache_parsed_policy_if_current(user_id, parsed, epoch)
            .await;
        Ok(enabled)
    }
}

impl Accounts {
    /// Revalidate an already-authenticated request identity when `auth_cache_epoch`
    /// has advanced after middleware authentication (for example right after
    /// registering an active `StreamPermit` or transcode handle).
    pub async fn revalidate_active_auth(&self, auth: &AuthenticatedUser) -> AppResult<()> {
        let invalid_token = || AppError::Unauthorized("Access token is invalid or expired.".into());
        if auth.token.is_empty() {
            return Err(invalid_token());
        }
        if device_is_disabled(self, &auth.device_id).await? {
            return Err(AppError::Forbidden("This device has been disabled.".into()));
        }
        if let Some(cached) = self.cached_revalidation_session(auth).await {
            if cached {
                return Ok(());
            }
            return Err(invalid_token());
        }
        self.revalidate_active_auth_from_db(auth).await
    }

    async fn cached_revalidation_session(&self, auth: &AuthenticatedUser) -> Option<bool> {
        let cached = if auth.is_api_key {
            self.session_cache
                .cached_api_key_session(&auth.token, &auth.device_id)
                .await
        } else {
            self.session_cache.cached_session(&auth.token).await
        }?;
        let rt = self.runtime_config.read().await;
        if matches!(rt.enable_remote_access, Some(Err(_)))
            || !rt.client_network.as_ref()?.permits_ip(None)
        {
            return None;
        }
        drop(rt);
        Some(
            cached.device_id == auth.device_id
                && cached.user_id == auth.user_id
                && cached.is_admin == auth.is_admin
                && cached.is_api_key == auth.is_api_key
                && (auth.is_api_key || cached.session_id == auth.session_id),
        )
    }

    async fn revalidate_active_auth_from_db(&self, auth: &AuthenticatedUser) -> AppResult<()> {
        let invalid_token = || AppError::Unauthorized("Access token is invalid or expired.".into());
        let remote_ip = if auth.is_api_key {
            self.revalidate_api_key_from_db(auth).await?
        } else {
            let Some(row) = emby_db::repo::sessions::get_by_token(&self.db, &auth.token).await?
            else {
                return Err(invalid_token());
            };
            if !row.is_active
                || row.id != auth.session_id
                || row.user_id != Some(auth.user_id)
                || row.device_id != auth.device_id
            {
                return Err(invalid_token());
            }
            row.remote_end_point
                .as_deref()
                .and_then(|value| value.parse::<IpAddr>().ok())
        };
        let user_remote_ok = if auth.user_id.is_nil() {
            if !(auth.is_api_key && auth.is_admin) {
                return Err(invalid_token());
            }
            true
        } else {
            let missing_msg = if auth.is_api_key {
                "The API key user no longer exists."
            } else {
                "The session user no longer exists."
            };
            let Some(profile) =
                emby_db::repo::users::access_profile(&self.db, auth.user_id).await?
            else {
                return Err(AppError::Unauthorized(missing_msg.into()));
            };
            if emby_db::repo::users::policy_is_disabled_flag(&profile.policy) {
                return Err(AppError::Forbidden("User account is disabled.".into()));
            }
            if super::is_admin(&profile.policy) != auth.is_admin
                || !user_policy_allows_device(&profile.policy, &auth.device_id)
            {
                return Err(invalid_token());
            }
            emby_catalog::user_policy::enable_remote_access(&profile.policy)?
        };
        self.revalidate_remote_ip_policy(remote_ip, user_remote_ok)
            .await
    }

    async fn revalidate_api_key_from_db(
        &self,
        auth: &AuthenticatedUser,
    ) -> AppResult<Option<IpAddr>> {
        let invalid_token = || AppError::Unauthorized("Access token is invalid or expired.".into());
        let Some(key) = emby_db::repo::api_keys::get_by_key(&self.db, &auth.token).await? else {
            return Err(invalid_token());
        };
        let owner_id = key
            .user_id
            .filter(|id| !id.is_nil())
            .unwrap_or_else(Uuid::nil);
        if owner_id != auth.user_id {
            return Err(invalid_token());
        }
        if auth.device_id != "unknown" {
            let Some(session) =
                emby_db::repo::sessions::get_active_by_id(&self.db, &auth.session_id).await?
            else {
                return Err(invalid_token());
            };
            if session.device_id != auth.device_id {
                return Err(invalid_token());
            }
            if let Some(ip) = session
                .remote_end_point
                .as_deref()
                .and_then(|value| value.parse::<IpAddr>().ok())
            {
                return Ok(Some(ip));
            }
        }
        Ok((!key.ip_address.is_empty())
            .then(|| key.ip_address.parse::<IpAddr>().ok())
            .flatten())
    }

    async fn revalidate_remote_ip_policy(
        &self,
        remote_ip: Option<IpAddr>,
        user_remote_ok: bool,
    ) -> AppResult<()> {
        let network = self.network_settings().await?;
        if let Some(ip) = remote_ip {
            if !network.permits_ip(Some(ip)) {
                return Err(AppError::Forbidden("Remote access is disabled.".into()));
            }
            if !network.is_local_ip(Some(ip))
                && (!self.remote_access_enabled().await? || !user_remote_ok)
            {
                return Err(AppError::Forbidden("Remote access is disabled.".into()));
            }
        } else if !network.permits_ip(None) {
            return Err(AppError::Forbidden("Remote access is disabled.".into()));
        }
        Ok(())
    }

    /// Revalidate the identity after registering the revocation receiver.
    pub async fn socket_active(
        &self,
        auth: &AuthenticatedUser,
        device_id: &str,
    ) -> AppResult<bool> {
        if let Some(upgrade) = self.session_cache.take_registered_upgrade() {
            let settings = self.network_settings().await?;
            let ip = upgrade.client_ip(&settings);
            if !settings.permits_ip(ip) {
                return Ok(false);
            }
            let active = self
                .socket_active_inner(auth, device_id, Some(settings.is_local_ip(ip)))
                .await?;
            return Ok(active && upgrade.still_registered(&self.session_cache));
        }
        // Standalone identity checks have no HTTP upgrade or original peer.
        self.socket_active_inner(auth, device_id, None).await
    }

    /// Revalidate the identity with explicit LAN/WAN classification for the
    /// WebSocket connection, enforcing server-wide and per-user `EnableRemoteAccess`.
    pub async fn socket_active_for_network(
        &self,
        auth: &AuthenticatedUser,
        device_id: &str,
        is_lan: bool,
    ) -> AppResult<bool> {
        // A caller with only a WAN classification cannot prove an IP match.
        if !is_lan && !self.network_settings().await?.permits_ip(None) {
            return Ok(false);
        }
        self.socket_active_inner(auth, device_id, Some(is_lan))
            .await
    }

    async fn socket_remote_access_allowed(
        &self,
        known_is_lan: Option<bool>,
        user_remote_ok: bool,
        session_remote_ip: Option<IpAddr>,
    ) -> AppResult<bool> {
        if known_is_lan == Some(true) {
            return Ok(true);
        }
        if known_is_lan.is_none() {
            let network = self.network_settings().await?;
            if !network.permits_ip(session_remote_ip) {
                return Ok(false);
            }
            if network.is_local_ip(session_remote_ip) {
                return Ok(true);
            }
        }
        Ok(self.remote_access_enabled().await? && user_remote_ok)
    }

    async fn socket_active_inner(
        &self,
        auth: &AuthenticatedUser,
        device_id: &str,
        known_is_lan: Option<bool>,
    ) -> AppResult<bool> {
        if auth.token.is_empty()
            || device_is_disabled(self, device_id).await?
            || (device_id != auth.device_id && device_is_disabled(self, &auth.device_id).await?)
        {
            return Ok(false);
        }
        if known_is_lan == Some(false)
            && (!self.remote_access_enabled().await?
                || !self.user_remote_access_enabled(auth.user_id).await?)
        {
            return Ok(false);
        }
        if let Some(active) = self
            .socket_active_from_cache(auth, device_id, known_is_lan)
            .await
        {
            return Ok(active);
        }
        self.socket_active_from_db(auth, device_id, known_is_lan)
            .await
    }

    async fn socket_active_from_cache(
        &self,
        auth: &AuthenticatedUser,
        device_id: &str,
        known_is_lan: Option<bool>,
    ) -> Option<bool> {
        let cached = if auth.is_api_key {
            self.session_cache
                .cached_api_key_session(&auth.token, device_id)
                .await
        } else {
            self.session_cache.cached_session(&auth.token).await
        };
        let cached = cached.filter(|entry| entry.device_id == device_id)?;
        if known_is_lan.is_none() {
            let rt = self.runtime_config.read().await;
            if matches!(rt.enable_remote_access, Some(Err(_))) {
                return Some(false);
            }
            if !rt.client_network.as_ref()?.permits_ip(None) {
                // Only the persisted session contains endpoint evidence.
                return None;
            }
        }
        Some(
            cached.user_id == auth.user_id
                && cached.is_admin == auth.is_admin
                && cached.is_api_key == auth.is_api_key
                && (auth.is_api_key || cached.session_id == auth.session_id),
        )
    }

    async fn socket_active_from_db(
        &self,
        auth: &AuthenticatedUser,
        device_id: &str,
        known_is_lan: Option<bool>,
    ) -> AppResult<bool> {
        let user_id = auth.user_id;
        let Some((allowed_device, session_remote_ip)) =
            self.load_socket_session_from_db(auth, device_id).await?
        else {
            return Ok(false);
        };
        if user_id.is_nil() {
            if !(auth.is_api_key && auth.is_admin) {
                return Ok(false);
            }
            return self
                .socket_remote_access_allowed(known_is_lan, true, session_remote_ip)
                .await;
        }
        let Some(policy) = emby_db::repo::users::get_policy(&self.db, user_id).await? else {
            return Ok(false);
        };
        let identity_ok = !emby_db::repo::users::policy_is_disabled_flag(&policy)
            && super::is_admin(&policy) == auth.is_admin
            && user_policy_allows_device(&policy, &allowed_device)
            && user_policy_allows_device(&policy, device_id);
        if !identity_ok {
            return Ok(false);
        }
        let user_remote_ok = emby_catalog::user_policy::enable_remote_access(&policy)?;
        self.socket_remote_access_allowed(known_is_lan, user_remote_ok, session_remote_ip)
            .await
    }

    async fn load_socket_session_from_db(
        &self,
        auth: &AuthenticatedUser,
        device_id: &str,
    ) -> AppResult<Option<(String, Option<IpAddr>)>> {
        if auth.is_api_key {
            let Some(key) = emby_db::repo::api_keys::get_by_key(&self.db, &auth.token).await?
            else {
                return Ok(None);
            };
            if key.user_id.unwrap_or_else(Uuid::nil) != auth.user_id {
                return Ok(None);
            }
            let ip = (!key.ip_address.is_empty())
                .then(|| key.ip_address.parse::<IpAddr>().ok())
                .flatten();
            return Ok(Some((device_id.to_owned(), ip)));
        }
        let Some(row) = emby_db::repo::sessions::get_by_token(&self.db, &auth.token).await? else {
            return Ok(None);
        };
        if !row.is_active || row.id != auth.session_id || row.user_id != Some(auth.user_id) {
            return Ok(None);
        }
        let ip = row
            .remote_end_point
            .as_deref()
            .and_then(|value| value.parse::<IpAddr>().ok());
        Ok(Some((row.device_id, ip)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cold_token_waiters_use_live_session_and_device_state_after_load() {
        let accounts = crate::runtime::tests::test_state().accounts();
        accounts.runtime_config.write().await.client_network = Some(Default::default());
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

    #[test]
    fn api_key_session_id_is_deterministic_keyed_sha256_and_frame_safe() {
        let a = api_key_session_id(1, "secret-key-a", "device-1");
        let a_repeat = api_key_session_id(1, "secret-key-a", "device-1");
        assert_eq!(a, a_repeat);
        assert_eq!(a.len(), 32);
        assert!(a.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));

        // Different secret key material, key ID, or device ID must yield distinct IDs.
        assert_ne!(a, api_key_session_id(1, "secret-key-b", "device-1"));
        assert_ne!(a, api_key_session_id(2, "secret-key-a", "device-1"));
        assert_ne!(a, api_key_session_id(1, "secret-key-a", "device-2"));

        // Length-prefixed framing prevents delimiter ambiguity.
        assert_ne!(
            api_key_session_id(1, "a:b", "c"),
            api_key_session_id(1, "a", "b:c")
        );
    }

    #[tokio::test]
    async fn socket_active_for_network_enforces_global_and_user_remote_access_flags() {
        let state = crate::runtime::tests::test_state();
        let accounts = state.accounts();
        accounts.db.close().await;
        let user_id = Uuid::new_v4();
        let auth = AuthenticatedUser {
            user_id,
            user_name: Some("alice".into()),
            is_admin: false,
            is_api_key: false,
            device_id: "phone".into(),
            client_name: None,
            token: "tok-1".into(),
            session_id: "sess-1".into(),
        };
        accounts
            .session_cache
            .cache_device_disabled("phone".into(), false)
            .await;
        accounts
            .session_cache
            .cache_session(
                "tok-1".into(),
                SessionCache {
                    session_id: "sess-1".into(),
                    user_id,
                    user_name: Some("alice".into()),
                    device_id: "phone".into(),
                    is_admin: false,
                    is_api_key: false,
                    client_name: None,
                    device_name: None,
                },
            )
            .await;
        state.runtime_config.write().await.client_network = Some(Default::default());
        state.runtime_config.write().await.enable_remote_access = Some(Ok(true));
        state
            .authorization
            .cache_user_policy(user_id, json!({ "EnableRemoteAccess": true }))
            .await;
        assert!(
            accounts
                .socket_active_for_network(&auth, "phone", false)
                .await
                .unwrap()
        );

        // User-level EnableRemoteAccess=false blocks WAN while keeping LAN active.
        state
            .authorization
            .cache_user_policy(user_id, json!({ "EnableRemoteAccess": false }))
            .await;
        assert!(
            !accounts
                .socket_active_for_network(&auth, "phone", false)
                .await
                .unwrap()
        );
        assert!(
            accounts
                .socket_active_for_network(&auth, "phone", true)
                .await
                .unwrap()
        );

        // Server-wide EnableRemoteAccess=false blocks WAN while keeping LAN active.
        state
            .authorization
            .cache_user_policy(user_id, json!({ "EnableRemoteAccess": true }))
            .await;
        state.runtime_config.write().await.enable_remote_access = Some(Ok(false));
        assert!(
            !accounts
                .socket_active_for_network(&auth, "phone", false)
                .await
                .unwrap()
        );
        assert!(
            accounts
                .socket_active_for_network(&auth, "phone", true)
                .await
                .unwrap()
        );

        // Corrupt server-wide EnableRemoteAccess fails closed on WAN.
        state.runtime_config.write().await.enable_remote_access = Some(Err(
            emby_core::DomainError::InvalidConfiguration("corrupt".into()),
        ));
        assert!(
            accounts
                .socket_active_for_network(&auth, "phone", false)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn establish_session_aborts_before_db_writes_when_auth_epoch_advances() {
        let state = crate::runtime::tests::test_state();
        let accounts = state.accounts();
        // Pool is closed: any attempt to write devices or sessions would error.
        accounts.db.close().await;
        let stale_epoch = accounts.auth_cache_epoch();
        accounts
            .session_cache
            .remove_cached_session("revoked")
            .await;
        assert_ne!(accounts.auth_cache_epoch(), stale_epoch);

        let device = RequestDeviceInfo {
            device_id: "tv".into(),
            client_name: Some("Emby".into()),
            device_name: Some("Living Room".into()),
            version: Some("1.0".into()),
            remote_end_point: Some("127.0.0.1".into()),
            has_client_identity: true,
            has_client_endpoint: true,
        };
        let key = ApiKeyRow {
            id: 1,
            key: "revoked".into(),
            name: "Automation".into(),
            user_id: None,
            created_at: chrono::Utc::now(),
            last_used_at: None,
            app_version: "1.0".into(),
            reported_device_id: Some("tv".into()),
            device_id: Some(1),
            device_name: Some("TV".into()),
            ip_address: "127.0.0.1".into(),
        };
        let result = accounts
            .establish_session(
                "revoked",
                ResolvedCredential::ApiKey(key),
                None,
                &device,
                stale_epoch,
            )
            .await
            .expect("stale epoch must return Ok(None) before touching closed DB");
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn revalidate_active_auth_accepts_unrevoked_cached_session_and_rejects_disabled_device() {
        let state = crate::runtime::tests::test_state();
        let accounts = state.accounts();
        accounts.db.close().await;
        state.runtime_config.write().await.client_network = Some(Default::default());
        state.runtime_config.write().await.enable_remote_access = Some(Ok(true));

        let user_id = Uuid::new_v4();
        let auth = AuthenticatedUser {
            user_id,
            user_name: Some("alice".into()),
            is_admin: false,
            is_api_key: false,
            device_id: "phone".into(),
            client_name: None,
            token: "tok-live".into(),
            session_id: "sess-live".into(),
        };
        accounts
            .session_cache
            .cache_device_disabled("phone".into(), false)
            .await;
        accounts
            .session_cache
            .cache_session(
                "tok-live".into(),
                SessionCache {
                    session_id: "sess-live".into(),
                    user_id,
                    user_name: Some("alice".into()),
                    device_id: "phone".into(),
                    is_admin: false,
                    is_api_key: false,
                    client_name: None,
                    device_name: None,
                },
            )
            .await;
        assert!(accounts.revalidate_active_auth(&auth).await.is_ok());

        accounts
            .session_cache
            .cache_device_disabled("phone".into(), true)
            .await;
        assert!(matches!(
            accounts.revalidate_active_auth(&auth).await,
            Err(AppError::Forbidden(_))
        ));

        let empty_token = AuthenticatedUser {
            token: String::new(),
            ..auth
        };
        assert!(matches!(
            accounts.revalidate_active_auth(&empty_token).await,
            Err(AppError::Unauthorized(_))
        ));
    }
}
