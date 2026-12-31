use super::*;
use crate::middleware::auth::{
    CLIENT_HEADERS, DEVICE_ID_HEADERS, DEVICE_NAME_HEADERS, EmbyDeviceHeaders, VERSION_HEADERS,
};
use axum::extract::ConnectInfo;
use std::net::{IpAddr, SocketAddr};

use emby_app::authentication::{LoginDeviceInfo, LoginError, LoginIdentity};

fn login_query_value(
    query: &HashMap<String, String>,
    headers: &[&str],
    alias: &str,
) -> Option<String> {
    query.iter().find_map(|(key, value)| {
        (key.eq_ignore_ascii_case(alias)
            || headers.iter().any(|name| key.eq_ignore_ascii_case(name)))
        .then(|| value.trim())
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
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

pub(super) fn login_device_info(
    headers: &HeaderMap,
    query: &HashMap<String, String>,
    remote_end_point: Option<String>,
) -> LoginDeviceInfo {
    let device = EmbyDeviceHeaders::for_login(headers);
    let device_name = device
        .device_name
        .or_else(|| login_query_value(query, DEVICE_NAME_HEADERS, "DeviceName"));
    let client_name = device
        .client_name
        .or_else(|| login_query_value(query, CLIENT_HEADERS, "Client"));
    let version = device
        .version
        .or_else(|| login_query_value(query, VERSION_HEADERS, "Version"));
    let device_id = device
        .device_id
        .or_else(|| login_query_value(query, DEVICE_ID_HEADERS, "DeviceId"))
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
    state: &Users,
    headers: &HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<(Option<String>, Option<IpAddr>, bool)> {
    let peer_ip = connect_info.map(|Extension(ConnectInfo(addr))| addr.ip());
    let (client_ip, is_lan) =
        crate::access::resolve_client_network_checked(&state.accounts, headers, peer_ip).await?;
    let remote_end_point = client_ip.map(|ip| ip.to_string());
    let rate_limit_ip = client_ip.filter(|_| !is_lan);
    Ok((remote_end_point, rate_limit_ip, is_lan))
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
        LoginError::RemoteAccessDenied => {
            ApiError::Forbidden("Remote access is disabled for this user".into())
        }
    }
}

async fn authenticate(
    state: Users,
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
    let (remote, rate_limit_ip, is_lan) =
        resolve_login_client(&state, &headers, connect_info).await?;
    if !is_lan && !state.accounts.remote_access_enabled().await? {
        return Err(ApiError::Forbidden("Remote access is disabled".into()));
    }
    let device = login_device_info(&headers, &query, remote);
    let password = body.pw.or(body.password).unwrap_or_default();
    users::login(state, identity, password, device, rate_limit_ip, is_lan)
        .await
        .map(Json)
        .map_err(|error| login_error(error, user_id.as_deref()))
}

pub(super) async fn authenticate_by_name(
    State(state): State<Users>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Query(query): Query<HashMap<String, String>>,
    Json(body): Json<AuthenticateUserByName>,
) -> ApiResult<impl IntoResponse> {
    authenticate(state, headers, connect_info, query, body, None).await
}

pub(super) async fn logout(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    users::logout(state, auth).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// POST /Users/{user_id}/Authenticate — 通过 user_id 认证（与 AuthenticateByName 等价）
pub(super) async fn authenticate_user_by_id(
    State(state): State<Users>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Query(query): Query<HashMap<String, String>>,
    Path(user_id): Path<String>,
    Json(body): Json<AuthenticateUserByName>,
) -> ApiResult<impl IntoResponse> {
    authenticate(state, headers, connect_info, query, body, Some(user_id)).await
}
