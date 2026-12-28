use super::*;
use axum::extract::ConnectInfo;
use std::net::{IpAddr, SocketAddr};

use emby_app::authentication::{self, LoginDeviceInfo, LoginError, LoginIdentity};

pub(super) fn login_query_value(query: &HashMap<String, String>, names: &[&str]) -> Option<String> {
    query.iter().find_map(|(key, value)| {
        names
            .iter()
            .any(|name| key.eq_ignore_ascii_case(name))
            .then(|| value.trim())
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    })
}

pub(super) fn stable_login_device_id(parts: &[Option<String>]) -> String {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    let mut hasher = DefaultHasher::new();
    "linlang-login-device".hash(&mut hasher);
    for value in parts.iter().flatten() {
        value.hash(&mut hasher);
    }
    format!("linlang-{:016x}", hasher.finish())
}

pub(super) fn stable_internal_device_id(value: &str) -> i64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    (hasher.finish() & 0x7fff_ffff) as i64
}

pub(super) fn login_device_info(
    headers: &HeaderMap,
    query: &HashMap<String, String>,
    remote_end_point: Option<String>,
) -> LoginDeviceInfo {
    let auth = parse_emby_auth_headers(headers);
    let header_device_id = crate::middleware::auth::header_value(
        headers,
        &["X-Emby-Device-Id", "X-MediaBrowser-Device-Id"],
    );
    let header_device_name = crate::middleware::auth::header_value(
        headers,
        &["X-Emby-Device-Name", "X-MediaBrowser-Device-Name"],
    );
    let header_client =
        crate::middleware::auth::header_value(headers, &["X-Emby-Client", "X-MediaBrowser-Client"]);
    let header_version = crate::middleware::auth::header_value(
        headers,
        &["X-Emby-Client-Version", "X-MediaBrowser-Client-Version"],
    );
    let query_device_id = login_query_value(
        query,
        &["X-Emby-Device-Id", "X-MediaBrowser-Device-Id", "DeviceId"],
    );
    let query_device_name = login_query_value(
        query,
        &[
            "X-Emby-Device-Name",
            "X-MediaBrowser-Device-Name",
            "DeviceName",
        ],
    );
    let query_client =
        login_query_value(query, &["X-Emby-Client", "X-MediaBrowser-Client", "Client"]);
    let query_version = login_query_value(
        query,
        &[
            "X-Emby-Client-Version",
            "X-MediaBrowser-Client-Version",
            "Version",
        ],
    );

    let device_name = auth
        .device
        .filter(|v| !v.trim().is_empty())
        .or(header_device_name)
        .or(query_device_name);
    let client_name = auth
        .client
        .filter(|v| !v.trim().is_empty())
        .or(header_client)
        .or(query_client);
    let version = auth
        .version
        .filter(|v| !v.trim().is_empty())
        .or(header_version)
        .or(query_version);
    let device_id = auth
        .device_id
        .filter(|v| !v.trim().is_empty())
        .or(header_device_id)
        .or(query_device_id)
        .unwrap_or_else(|| {
            if client_name.is_some() || device_name.is_some() || version.is_some() {
                stable_login_device_id(&[
                    client_name.clone(),
                    device_name.clone(),
                    version.clone(),
                    remote_end_point.clone(),
                ])
            } else {
                "unknown".into()
            }
        });

    LoginDeviceInfo {
        device_id,
        device_name,
        client_name,
        version,
        remote_end_point,
    }
}

pub(super) fn login_session_info_json(
    state: &ApiState,
    row: &emby_db::models::UserRow,
    session_id: &str,
    internal_device_id: i64,
    device: &LoginDeviceInfo,
) -> Value {
    let device_name = device
        .device_name
        .clone()
        .or_else(|| device.client_name.clone())
        .unwrap_or_default();
    json!({
        "PlayState": {
            "CanSeek": false,
            "IsPaused": false,
            "IsMuted": false,
            "RepeatMode": "RepeatNone",
            "SleepTimerMode": "None",
            "SubtitleOffset": 0,
            "Shuffle": false,
            "PlaybackRate": 1
        },
        "AdditionalUsers": [],
        "RemoteEndPoint": device.remote_end_point.clone().unwrap_or_default(),
        "Protocol": "HTTP/1.1",
        "PlayableMediaTypes": [],
        "PlaylistIndex": 0,
        "PlaylistLength": 0,
        "Id": session_id,
        "ServerId": state.config.server_id.clone(),
        "UserId": row.id.simple().to_string(),
        "UserName": row.name,
        "Client": device.client_name.clone().unwrap_or_default(),
        "LastActivityDate": emby_date(chrono::Utc::now()),
        "DeviceName": device_name,
        "InternalDeviceId": internal_device_id,
        "DeviceId": device.device_id,
        "ApplicationVersion": device.version.clone().unwrap_or_default(),
        "SupportedCommands": [],
        "SupportsRemoteControl": false
    })
}

fn login_rate_limit_error(retry_after: std::time::Duration) -> ApiError {
    let retry_after_secs = retry_after.as_secs().max(1);
    ApiError::TooManyRequests {
        message: format!(
            "Too many failed login attempts. Please try again in {retry_after_secs} seconds."
        ),
        retry_after_secs,
    }
}

async fn resolve_login_client(
    state: &ApiState,
    headers: &HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<(Option<String>, Option<IpAddr>)> {
    let peer_ip = connect_info.map(|Extension(ConnectInfo(addr))| addr.ip());
    let (client_ip, is_lan) = crate::access::resolve_client_network_checked(
        &state.db,
        &state.runtime_config,
        headers,
        peer_ip,
    )
    .await?;
    let remote_end_point = client_ip.map(|ip| ip.to_string());
    let rate_limit_ip = client_ip.filter(|_| !is_lan);
    Ok((remote_end_point, rate_limit_ip))
}

fn login_error(error: LoginError, id: Option<&str>) -> ApiError {
    match error {
        LoginError::Service(error) => error.into(),
        LoginError::Limited(retry_after) => login_rate_limit_error(retry_after),
        LoginError::MissingUser | LoginError::InvalidPassword => match id {
            Some(id) if matches!(error, LoginError::MissingUser) => {
                ApiError::NotFound(format!("User {id} not found"))
            }
            Some(_) => ApiError::Unauthorized("Invalid password".into()),
            None => ApiError::Unauthorized("Invalid username or password".into()),
        },
        LoginError::DisabledUser => ApiError::Forbidden("User account is disabled".into()),
        LoginError::DisabledDevice => ApiError::Forbidden("This device has been disabled".into()),
        LoginError::DeviceDenied => ApiError::PlainText {
            status: StatusCode::FORBIDDEN,
            message: DEVICE_ACCESS_DENIED_MESSAGE.into(),
        },
    }
}

async fn authenticate(
    state: ApiState,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    query: HashMap<String, String>,
    body: AuthenticateUserByName,
    user_id: Option<String>,
) -> ApiResult<Json<Value>> {
    let identity = match user_id.as_deref() {
        Some(id) => LoginIdentity::Id(parse_user_uuid(id)?, id.to_owned()),
        None => {
            let username = body.username.as_deref().unwrap_or_default().trim();
            if username.is_empty() {
                return Err(ApiError::ValidationError("Username is required".into()));
            }
            LoginIdentity::Name(username.to_owned())
        }
    };
    let (remote, rate_limit_ip) = resolve_login_client(&state, &headers, connect_info).await?;
    let device = login_device_info(&headers, &query, remote);
    let password = body.pw.or(body.password).unwrap_or_default();
    let permit = state.acquire_password_verification_permit().await?;
    state.jobs.clone().run_owned(async move {
        let mut account_key = String::new();
        let result = authentication::authenticate(
            &state, identity, password, &device, permit,
            |key| {
                key.clone_into(&mut account_key);
                rate_limit_ip.map_or(Ok(()), |ip| state.login_rate_limiter.check(ip, key))
            },
        ).await;
        if let Some(ip) = rate_limit_ip {
            match &result {
                Ok(_) => state.login_rate_limiter.record_success(ip, &account_key),
                Err(LoginError::Service(_) | LoginError::Limited(_)) => {}
                Err(_) => state.login_rate_limiter.record_failure(ip, &account_key),
            }
        }
        let login = result.map_err(|error| login_error(error, user_id.as_deref()))?;
        state.invalidate_active_sessions_snapshot();
        let internal_device_id = login.session.internal_device_id
            .unwrap_or_else(|| stable_internal_device_id(&device.device_id));
        let fields = UserFields::Private { subtitle_mode: login.subtitle_mode };
        let image = login.primary_image.map(UserPrimaryImage::from);
        Ok(Json(json!({
            "User": user_row_to_emby_json(&login.user, &state.config.server_id, &fields, image.as_ref()),
            "SessionInfo": login_session_info_json(&state, &login.user, &login.session.session_id, internal_device_id, &device),
            "AccessToken": login.session.token,
            "ServerId": state.config.server_id.clone()
        })))
    }).await
}

pub(super) async fn authenticate_by_name(
    State(state): State<ApiState>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Query(query): Query<HashMap<String, String>>,
    Json(body): Json<AuthenticateUserByName>,
) -> ApiResult<impl IntoResponse> {
    authenticate(state, headers, connect_info, query, body, None).await
}

pub(super) async fn logout(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    state
        .jobs
        .clone()
        .run_owned(async move {
            let result =
                emby_db::repo::sessions::logout_by_access_token(&state.db, &auth.token).await;
            state.invalidate_active_sessions_snapshot();
            state.session_cache.remove_cached_session(&auth.token).await;
            result?;
            Ok(StatusCode::NO_CONTENT)
        })
        .await
}

/// POST /Users/{user_id}/Authenticate — 通过 user_id 认证（与 AuthenticateByName 等价）
pub(super) async fn authenticate_user_by_id(
    State(state): State<ApiState>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Query(query): Query<HashMap<String, String>>,
    Path(user_id): Path<String>,
    Json(body): Json<AuthenticateUserByName>,
) -> ApiResult<impl IntoResponse> {
    authenticate(state, headers, connect_info, query, body, Some(user_id)).await
}
