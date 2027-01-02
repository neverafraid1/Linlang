//! Password authentication and issuance of an Emby session.
use crate::{
    AppError,
    runtime::{LibraryEvents, RuntimeConfigStore, SessionCache, SessionRegistry},
    user_helpers::{dummy_password_hash, verify_password},
};
use emby_core::{
    concurrency::DynamicGatePermit,
    webhook::{UserWebhookKind, WebhookEvent},
};
use emby_db::{
    models::UserRow,
    repo::{images, sessions, users as user_repo},
};
use serde_json::Value;
use std::time::Duration;
use uuid::Uuid;
/// Explicit caller identity distinguishing authenticated users, unbound
/// administrator API keys, and unauthenticated image requests without
/// overloading `Uuid::nil()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessPrincipal {
    User(Uuid),
    UnboundAdminApiKey,
    AnonymousImage,
}

/// Auth-cache epoch observed when a request passed authentication middleware.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestAuthEpoch(pub u64);

/// Information about the authenticated user, injected into request extensions.
#[derive(Debug, Clone)]
pub struct AuthenticatedUser {
    pub user_id: uuid::Uuid,
    pub user_name: Option<String>,
    pub is_admin: bool,
    pub is_api_key: bool,
    pub device_id: String,
    pub client_name: Option<String>,
    pub token: String,
    pub session_id: String,
}

impl AuthenticatedUser {
    pub fn principal(&self) -> AccessPrincipal {
        if !self.user_id.is_nil() {
            AccessPrincipal::User(self.user_id)
        } else if self.is_api_key && self.is_admin {
            AccessPrincipal::UnboundAdminApiKey
        } else {
            AccessPrincipal::AnonymousImage
        }
    }

    pub fn is_anonymous_image(&self) -> bool {
        matches!(self.principal(), AccessPrincipal::AnonymousImage)
    }

    /// Authoritative transcode ownership identity derived strictly from the
    /// authenticated session/token (never from untrusted query `?DeviceId=`).
    /// Device-less API keys (`is_api_key && device_id == "unknown"`) bind
    /// ownership to `session_id` so start, reuse, stop, play-method reporting,
    /// and non-admin cancellation all agree.
    pub fn stream_owner_device_id(&self) -> &str {
        if self.is_api_key && self.device_id == "unknown" {
            &self.session_id
        } else {
            &self.device_id
        }
    }
}

fn is_admin(policy: &Value) -> bool {
    policy.get("IsAdministrator").and_then(Value::as_bool) == Some(true)
}

pub fn require_admin(auth: &AuthenticatedUser) -> crate::AppResult<()> {
    if !auth.is_admin {
        return Err(crate::AppError::Forbidden("Admin access required".into()));
    }
    Ok(())
}

/// Emby's device and key directories both report zero past the end.
/// A short page gives the total directly. Limit=0 asks only for the count.
async fn admin_page<T>(
    db: &emby_db::PgPool,
    (start, limit, reports_total): (usize, usize, bool),
    list: impl AsyncFnOnce(&emby_db::PgPool, i64, i64) -> emby_db::DbResult<Vec<T>>,
    count: impl AsyncFnOnce(&emby_db::PgPool) -> emby_db::DbResult<i64>,
    render: impl Fn(&T) -> Value,
) -> crate::AppResult<Value> {
    let rows = match limit {
        0 => Vec::new(),
        _ => list(db, start as i64, limit as i64).await?,
    };
    let total = match (reports_total, rows.len()) {
        (false, _) => 0,
        (true, n) if n == limit => {
            let total = count(db).await?;
            if total > start as i64 { total } else { 0 }
        }
        (true, 0) => 0,
        (true, n) => (start + n) as i64,
    };
    let items: Vec<_> = rows.iter().map(render).collect();
    Ok(serde_json::json!({"Items":items,"TotalRecordCount":total}))
}

pub mod devices;
pub mod keys;
pub mod limits;
pub mod preferences;
mod revocation;
mod token;
pub mod users;
pub use token::{RequestDeviceInfo, TokenError, device_is_disabled};
#[derive(Clone)]
pub struct Accounts {
    jobs: crate::runtime::JobRuntime,
    server_id: String,
    pub(crate) db: emby_db::PgPool,
    pub(crate) runtime_config: std::sync::Arc<RuntimeConfigStore>,
    pub(crate) events: LibraryEvents,
    pub(crate) session_cache: SessionRegistry,
    pub(crate) media_cache: emby_catalog::MediaReadCache,
    authorization: emby_catalog::AuthorizationCache,
}
impl crate::runtime::ServiceFactory {
    pub fn accounts(&self) -> Accounts {
        Accounts {
            jobs: self.jobs.clone(),
            server_id: self.config.server_id.clone(),
            db: self.db.clone(),
            runtime_config: self.runtime_config.clone(),
            events: self.library_events(),
            session_cache: self.session_cache.clone(),
            media_cache: self.media_cache.clone(),
            authorization: self.authorization.clone(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct LoginDeviceInfo {
    pub device_id: String,
    pub device_name: Option<String>,
    pub client_name: Option<String>,
    pub version: Option<String>,
    pub remote_end_point: Option<String>,
}

pub fn user_policy_allows_device(policy: &Value, device_id: &str) -> bool {
    if policy
        .get("EnableAllDevices")
        .and_then(Value::as_bool)
        .unwrap_or(true)
    {
        return true;
    }

    policy
        .get("EnabledDevices")
        .and_then(Value::as_array)
        .is_some_and(|devices| {
            devices
                .iter()
                .filter_map(Value::as_str)
                .any(|enabled| enabled == device_id)
        })
}

pub enum LoginIdentity {
    Name(String),
    Id(Uuid, String),
}

pub struct Login {
    pub user: UserRow,
    pub session: sessions::IssuedSession,
    pub subtitle_mode: String,
    pub primary_image: Option<images::UserPrimaryImageRow>,
}

#[derive(Debug)]
pub enum LoginError {
    Limited(Duration),
    MissingUser,
    InvalidPassword,
    DisabledUser,
    DisabledDevice,
    DeviceDenied,
    RemoteAccessDenied,
    Service(AppError),
}

impl From<AppError> for LoginError {
    fn from(error: AppError) -> Self {
        Self::Service(error)
    }
}

impl From<emby_db::DbError> for LoginError {
    fn from(error: emby_db::DbError) -> Self {
        Self::Service(error.into())
    }
}

impl LoginDeviceInfo {
    fn emit(&self, state: &Accounts, kind: UserWebhookKind, id: Option<Uuid>, name: &str) {
        state.events.emit_webhook(WebhookEvent::User {
            kind,
            user_id: id,
            user_name: name.to_owned(),
            device_name: self.device_name.clone(),
            client_name: self.client_name.clone(),
            device_id: Some(self.device_id.clone()),
            remote_end_point: self.remote_end_point.clone(),
        });
    }
}

/// Verify on a blocking worker and keep its permit until Argon2 has returned,
/// including when the requesting connection is dropped.
pub async fn verify_password_off_thread(
    permit: DynamicGatePermit,
    password: String,
    hash: Option<String>,
) -> crate::AppResult<bool> {
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        verify_password(
            &password,
            hash.as_deref().unwrap_or_else(|| dummy_password_hash()),
        )
    })
    .await
    .map_err(|error| AppError::InternalError(format!("Password verification task failed: {error}")))
}

/// The transport supplies its IP limiter. ID-based login also checks the same
/// account bucket as name-based login before any password verification.
pub async fn authenticate(
    state: &Accounts,
    identity: LoginIdentity,
    password: String,
    device: &LoginDeviceInfo,
    is_lan: bool,
    permit: DynamicGatePermit,
    mut check_account: impl FnMut(&str) -> Result<(), Duration>,
) -> Result<Login, LoginError> {
    let account = match identity {
        LoginIdentity::Name(name) => {
            check_account(&name.to_lowercase()).map_err(LoginError::Limited)?;
            let Some(row) = user_repo::get_by_name(&state.db, &name).await? else {
                // Match the cost of rejecting an existing username.
                verify_password_off_thread(permit, password, None).await?;
                device.emit(state, UserWebhookKind::AuthenticationFailed, None, &name);
                return Err(LoginError::MissingUser);
            };
            row
        }
        LoginIdentity::Id(id, supplied) => {
            check_account(&id.simple().to_string()).map_err(LoginError::Limited)?;
            let Some(row) = user_repo::get_by_id(&state.db, id).await? else {
                device.emit(
                    state,
                    UserWebhookKind::AuthenticationFailed,
                    None,
                    &supplied,
                );
                return Err(LoginError::MissingUser);
            };
            check_account(&row.name.to_lowercase()).map_err(LoginError::Limited)?;
            row
        }
    };
    let result = verify_and_issue(state, &account, password, device, is_lan, permit).await;
    if matches!(
        result,
        Err(LoginError::InvalidPassword
            | LoginError::DisabledUser
            | LoginError::DisabledDevice
            | LoginError::DeviceDenied
            | LoginError::RemoteAccessDenied)
    ) {
        device.emit(
            state,
            UserWebhookKind::AuthenticationFailed,
            Some(account.id),
            &account.name,
        );
    }
    result
}

fn initialize_provider(policy: &mut Value) -> crate::AppResult<bool> {
    const PROVIDER: &str = "Emby.Server.Implementations.Library.DefaultAuthenticationProvider";
    let object = policy
        .as_object_mut()
        .ok_or_else(|| AppError::InternalError("Invalid stored user policy".into()))?;
    if object
        .get("AuthenticationProviderId")
        .and_then(Value::as_str)
        == Some(PROVIDER)
    {
        return Ok(false);
    }
    object.insert(
        "AuthenticationProviderId".into(),
        Value::String(PROVIDER.into()),
    );
    Ok(true)
}

fn validate_login(
    user: &UserRow,
    verified: &UserRow,
    device: &LoginDeviceInfo,
    is_lan: bool,
) -> Result<(), LoginError> {
    if user.password_hash != verified.password_hash {
        return Err(LoginError::InvalidPassword);
    }
    if user.is_disabled {
        return Err(LoginError::DisabledUser);
    }
    if !is_lan && !emby_catalog::user_policy::enable_remote_access(&user.policy)? {
        return Err(LoginError::RemoteAccessDenied);
    }
    if !user_policy_allows_device(&user.policy, &device.device_id) {
        return Err(LoginError::DeviceDenied);
    }
    Ok(())
}

async fn verify_and_issue(
    state: &Accounts,
    account: &UserRow,
    password: String,
    device: &LoginDeviceInfo,
    is_lan: bool,
    permit: DynamicGatePermit,
) -> Result<Login, LoginError> {
    if account.is_disabled {
        return Err(LoginError::DisabledUser);
    }
    if !verify_password_off_thread(permit, password, Some(account.password_hash.clone())).await? {
        return Err(LoginError::InvalidPassword);
    }
    // Prepare response and audit data before taking locks. No second pool
    // connection or runtime lock may be required inside the transaction.
    let subtitle_mode = state
        .runtime_config
        .read()
        .await
        .playback_track_preferences
        .as_ref()
        .map_err(|error| AppError::from(error.clone()))?
        .subtitle_mode
        .clone();
    let primary_image = images::list_user_primary_images(&state.db, &[account.id])
        .await?
        .pop();
    let context = state.activity_log().activity_context().await?;
    let epoch = state.session_cache.auth_cache_epoch();
    let tx = emby_db::begin_tx(&state.db).await?;
    let mut user = user_repo::lock_for_login(&tx, account.id)
        .await?
        .ok_or(LoginError::InvalidPassword)?;
    validate_login(&user, account, device, is_lan)?;
    crate::user_helpers::validate_stored_configuration(&user.configuration)?;
    let initialized = initialize_provider(&mut user.policy)?;
    let logged_in_at =
        user_repo::touch_login_tx(&tx, user.id, initialized.then_some(&user.policy)).await?;
    user.last_login_at = Some(logged_in_at);
    user.last_activity_at = Some(logged_in_at);
    let session = sessions::login_tx(
        &tx,
        &user,
        sessions::SessionDevice {
            id: &device.device_id,
            name: device.device_name.as_deref(),
            client: device.client_name.as_deref(),
            version: device.version.as_deref(),
            remote: device.remote_end_point.as_deref(),
        },
    )
    .await?
    .ok_or(LoginError::DisabledDevice)?;
    context
        .record_login_tx(&tx, &user, device, initialized)
        .await?;
    tx.commit().await?;

    // A later revocation owns its own transaction. An epoch change suppresses
    // stale publication without revoking a token another request may now own.
    publish_login(state, &user, device, &session, initialized, epoch).await;
    Ok(Login {
        user,
        session,
        subtitle_mode,
        primary_image,
    })
}

async fn publish_login(
    state: &Accounts,
    user: &UserRow,
    device: &LoginDeviceInfo,
    session: &sessions::IssuedSession,
    initialized: bool,
    epoch: u64,
) {
    if initialized {
        state
            .authorization
            .cache_user_policy_if_current(user.id, user.policy.clone(), epoch)
            .await;
    }
    state
        .session_cache
        .cache_session_if_current(
            &session.token,
            SessionCache {
                session_id: session.row.id.clone(),
                user_id: user.id,
                user_name: Some(user.name.clone()),
                device_id: session.row.device_id.clone(),
                is_admin: is_admin(&user.policy),
                is_api_key: false,
                client_name: session.row.client_name.clone(),
                device_name: session.row.device_name.clone(),
            },
            epoch,
        )
        .await;
    device.emit(
        state,
        UserWebhookKind::Authenticated,
        Some(user.id),
        &user.name,
    );
    if initialized {
        state.emit_user_change(UserWebhookKind::PolicyUpdated, user.id, user.name.clone());
    }
}

impl Accounts {
    pub async fn invalidate_user_authorization_cache(&self, user_id: Uuid) {
        self.authorization.invalidate_user(user_id);
        self.session_cache.remove_cached_user_sessions(user_id);
        self.media_cache
            .invalidate_user_media_read_cache(user_id)
            .await;
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_initialization_is_lossless_and_audited_once() {
        let mut policy =
            serde_json::json!({ "IsAdministrator": true, "EnabledDevices": ["phone"] });
        assert!(initialize_provider(&mut policy).unwrap());
        let initialized = policy.clone();
        assert!(!initialize_provider(&mut policy).unwrap());
        assert_eq!(policy, initialized);
        assert_eq!(policy["EnabledDevices"], serde_json::json!(["phone"]));
        assert_eq!(policy["IsAdministrator"], true);
        let mut malformed = serde_json::json!([]);
        assert!(initialize_provider(&mut malformed).is_err());
        assert_eq!(malformed, serde_json::json!([]));
    }

    #[test]
    fn principal_distinguishes_user_unbound_admin_key_and_anonymous_image() {
        let uid = Uuid::new_v4();
        let base = AuthenticatedUser {
            user_id: uid,
            user_name: Some("alice".into()),
            is_admin: false,
            is_api_key: false,
            device_id: "dev".into(),
            client_name: None,
            token: "tok".into(),
            session_id: "sid".into(),
        };
        assert_eq!(base.principal(), AccessPrincipal::User(uid));
        assert!(!base.is_anonymous_image());

        let unbound_admin_key = AuthenticatedUser {
            user_id: Uuid::nil(),
            is_admin: true,
            is_api_key: true,
            ..base.clone()
        };
        assert_eq!(
            unbound_admin_key.principal(),
            AccessPrincipal::UnboundAdminApiKey
        );
        assert!(!unbound_admin_key.is_anonymous_image());

        let anonymous = AuthenticatedUser {
            user_id: Uuid::nil(),
            is_admin: false,
            is_api_key: false,
            ..base
        };
        assert_eq!(anonymous.principal(), AccessPrincipal::AnonymousImage);
        assert!(anonymous.is_anonymous_image());
    }

    #[test]
    fn validate_login_enforces_user_remote_access_only_on_wan_and_fails_closed() {
        let now = chrono::Utc::now();
        let mk_user = |policy: Value| UserRow {
            id: Uuid::new_v4(),
            name: "alice".into(),
            password_hash: "hash".into(),
            is_disabled: false,
            policy,
            configuration: serde_json::json!({}),
            created_at: now,
            last_login_at: None,
            last_activity_at: None,
        };
        let device = LoginDeviceInfo {
            device_id: "dev-1".into(),
            device_name: None,
            client_name: None,
            version: None,
            remote_end_point: Some("203.0.113.5".into()),
        };

        let lan_only = mk_user(serde_json::json!({ "EnableRemoteAccess": false }));
        assert!(validate_login(&lan_only, &lan_only, &device, true).is_ok());
        assert!(matches!(
            validate_login(&lan_only, &lan_only, &device, false),
            Err(LoginError::RemoteAccessDenied)
        ));

        let default_user = mk_user(serde_json::json!({}));
        assert!(validate_login(&default_user, &default_user, &device, false).is_ok());

        let corrupt = mk_user(serde_json::json!({ "EnableRemoteAccess": "yes" }));
        assert!(matches!(
            validate_login(&corrupt, &corrupt, &device, false),
            Err(LoginError::Service(_))
        ));
    }
}
