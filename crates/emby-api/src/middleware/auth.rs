//! Authentication middleware for Emby API.
//!
//! Supports two authentication methods:
//! 1. `X-Emby-Authorization` header:
//!    `MediaBrowser Client="...", Device="...", DeviceId="...", Version="...", Token="..."`
//! 2. `api_key` query parameter
//!
//! Public endpoints (no auth required) are whitelisted.

use crate::error::ApiError;
use axum::{
    Json,
    body::Body,
    extract::State,
    http::{HeaderMap, Request, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};

use emby_app::authentication::{Accounts, RequestDeviceInfo, TokenError};
#[cfg(test)]
use emby_app::runtime::ServiceFactory;
use serde_json::json;
use tracing::debug;

pub use emby_app::authentication::{AccessPrincipal, AuthenticatedUser, RequestAuthEpoch};
/// Parsed Emby authorization header fields.
#[derive(Debug, Default, Clone)]
pub(crate) struct EmbyAuthHeader {
    pub(crate) token: Option<String>,
    pub(crate) device_id: Option<String>,
    pub(crate) client: Option<String>,
    pub(crate) device: Option<String>,
    pub(crate) version: Option<String>,
}

/// Endpoints that don't require authentication.
const PUBLIC_PATHS: &[&str] = &[
    "/System/Info/Public",
    "/System/Ping",
    "/Users/AuthenticateByName",
    "/Users/Public",
    "/Users/ForgotPassword",
    "/Users/ForgotPassword/Pin",
    "/Setup/Status",
    "/Setup/InitialAdmin",
    "/openapi",
    "/openapi.json",
    "/swagger",
    "/swagger.json",
    "/Branding/Configuration",
    "/Branding/Css",
    "/Branding/Css.css",
];

/// Path prefixes that are always public (static files, web UI).
const PUBLIC_PREFIXES: &[&str] = &[
    "/web/", // Web UI 静态文件（JS/CSS/HTML）及 /web 重定向
    "/",     // 根路径重定向
];

/// API handlers that live below `/web/` but are not static assets.
///
/// Emby's own WebAppService places these alongside the web bundle. They still
/// require user authentication, so they must be checked before the static-web
/// prefix allowlist below.
const AUTHENTICATED_WEB_API_PATHS: &[&str] = &[
    "/web/ConfigurationPage",
    "/web/ConfigurationPages",
    "/web/strings",
    "/web/stringset",
];

/// Strip an optional leading `/emby` or `/mediabrowser` prefix without allocating.
fn strip_emby_prefix(path: &str) -> &str {
    for prefix in ["/emby", "/mediabrowser"] {
        if path.len() >= prefix.len()
            && path.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
        {
            let rest = &path[prefix.len()..];
            if rest.is_empty() || rest.starts_with('/') {
                return rest;
            }
        }
    }
    path
}

fn is_public_user_authenticate_path(stripped: &str) -> bool {
    let mut segments = stripped.trim_start_matches('/').split('/');
    let Some(first) = segments.next() else {
        return false;
    };
    let Some(user_id) = segments.next() else {
        return false;
    };
    let Some(action) = segments.next() else {
        return false;
    };
    segments.next().is_none()
        && first.eq_ignore_ascii_case("Users")
        && !user_id.is_empty()
        && action.eq_ignore_ascii_case("Authenticate")
}

/// Check if a request path is a public endpoint.
fn is_public(path: &str) -> bool {
    let stripped = strip_emby_prefix(path);
    if AUTHENTICATED_WEB_API_PATHS
        .iter()
        .any(|candidate| stripped.eq_ignore_ascii_case(candidate))
    {
        return false;
    }

    // 精确匹配公开端点（零堆分配）
    if PUBLIC_PATHS
        .iter()
        .any(|p| stripped.eq_ignore_ascii_case(p))
        || is_public_user_authenticate_path(stripped)
    {
        return true;
    }
    // 前缀匹配（Web UI 静态资源）
    PUBLIC_PREFIXES.iter().any(|prefix| {
        if *prefix == "/" {
            path == "/"
        } else {
            path.starts_with(prefix) || path.eq_ignore_ascii_case(prefix.trim_end_matches('/'))
        }
    })
}

// This route authenticates a task credential in ArchiveService. It must never
// enter the public allowlist, which also skips the server's remote access policy.
fn is_archive_trigger(method: &axum::http::Method, path: &str) -> bool {
    method == axum::http::Method::POST
        && strip_emby_prefix(path)
            .strip_prefix("/Linlang/Archive/Tasks/")
            .and_then(|rest| rest.strip_suffix("/Trigger"))
            .is_some_and(|id| uuid::Uuid::try_parse(id).is_ok())
}

fn is_websocket_path(path: &str) -> bool {
    let stripped = strip_emby_prefix(path);
    stripped.eq_ignore_ascii_case("/socket")
        || stripped.eq_ignore_ascii_case("/embywebsocket")
        || stripped.eq_ignore_ascii_case("/hub")
}

fn websocket_query_device_id(uri: &axum::http::Uri) -> Option<String> {
    if !is_websocket_path(uri.path()) {
        return None;
    }
    let query = uri.query()?;
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && (k.eq_ignore_ascii_case("deviceid") || k.eq_ignore_ascii_case("device_id"))
            && !v.is_empty()
        {
            let decoded = urlencoding::decode(v)
                .map(|value| value.into_owned())
                .unwrap_or_else(|_| v.to_string());
            let trimmed = decoded.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    None
}

fn is_image_request_without_auth_allowed(req: &Request<Body>) -> bool {
    let method = req.method();
    if method != axum::http::Method::GET && method != axum::http::Method::HEAD {
        return false;
    }

    let path = strip_emby_prefix(req.uri().path());
    let Some(rest) = path.strip_prefix('/') else {
        return false;
    };
    let segments: Vec<&str> = rest.split('/').collect();
    if segments.len() < 4
        || segments.iter().any(|segment| segment.is_empty())
        || !segments[2].eq_ignore_ascii_case("Images")
    {
        return false;
    }

    let root = segments[0];
    if root.eq_ignore_ascii_case("Items") {
        match segments.len() {
            4 => true,
            5 | 11 | 12 => segments[4].parse::<i32>().is_ok(),
            _ => false,
        }
    } else if root.eq_ignore_ascii_case("Genres")
        || root.eq_ignore_ascii_case("Studios")
        || root.eq_ignore_ascii_case("Persons")
    {
        match segments.len() {
            4 => true,
            5 => segments[4].parse::<i32>().is_ok(),
            _ => false,
        }
    } else {
        false
    }
}

/// Parse the `X-Emby-Authorization` header value.
///
/// Format: `MediaBrowser Client="Emby Web", Device="Chrome", DeviceId="abc", Version="4.7", Token="xyz"`
pub(crate) fn parse_emby_auth_header(value: &str) -> EmbyAuthHeader {
    let mut auth = EmbyAuthHeader::default();

    // Strip "MediaBrowser " prefix
    let body = value
        .trim_start_matches("MediaBrowser ")
        .trim_start_matches("Emby ");

    for part in split_auth_fields(body) {
        let part = part.trim();
        if let Some((key, val)) = part.split_once('=') {
            let key = key.trim();
            let slot = if key.eq_ignore_ascii_case("token") {
                &mut auth.token
            } else if key.eq_ignore_ascii_case("deviceid") {
                &mut auth.device_id
            } else if key.eq_ignore_ascii_case("client") {
                &mut auth.client
            } else if key.eq_ignore_ascii_case("device") {
                &mut auth.device
            } else if key.eq_ignore_ascii_case("version") {
                &mut auth.version
            } else {
                continue;
            };
            *slot = Some(val.trim().trim_matches('"').to_owned());
        }
    }

    auth
}

fn split_auth_fields(value: &str) -> impl Iterator<Item = &str> {
    let mut quoted = false;
    value.split(move |ch| {
        if ch == '"' {
            quoted = !quoted;
        }
        ch == ',' && !quoted
    })
}

pub(crate) fn parse_emby_auth_headers(headers: &HeaderMap) -> EmbyAuthHeader {
    headers
        .get("X-Emby-Authorization")
        .or_else(|| headers.get("Authorization"))
        .and_then(|v| v.to_str().ok())
        .map(parse_emby_auth_header)
        .unwrap_or_default()
}

pub(crate) fn header_value(headers: &HeaderMap, names: &[&str]) -> Option<String> {
    names.iter().find_map(|name| {
        headers
            .get(*name)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
    })
}

pub(crate) const DEVICE_ID_HEADERS: &[&str] = &["X-Emby-Device-Id", "X-MediaBrowser-Device-Id"];
pub(crate) const CLIENT_HEADERS: &[&str] = &["X-Emby-Client", "X-MediaBrowser-Client"];
pub(crate) const DEVICE_NAME_HEADERS: &[&str] =
    &["X-Emby-Device-Name", "X-MediaBrowser-Device-Name"];
pub(crate) const VERSION_HEADERS: &[&str] =
    &["X-Emby-Client-Version", "X-MediaBrowser-Client-Version"];

pub(crate) struct EmbyDeviceHeaders {
    pub(crate) device_id: Option<String>,
    pub(crate) client_name: Option<String>,
    pub(crate) device_name: Option<String>,
    pub(crate) version: Option<String>,
    has_identity: bool,
}

// Quoted auth fields keep their original spelling when non-blank.
fn non_empty_trimmed(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.trim().is_empty())
}

impl EmbyDeviceHeaders {
    fn auth_first(headers: &HeaderMap, auth: EmbyAuthHeader) -> Self {
        // A present but blank auth field still signals client identity to
        // device upserts. Only the ID falls through to lightweight headers.
        let reported_id = auth.device_id.is_some();
        let device_id =
            non_empty_trimmed(auth.device_id).or_else(|| header_value(headers, DEVICE_ID_HEADERS));
        let client_name = auth
            .client
            .or_else(|| header_value(headers, CLIENT_HEADERS));
        let device_name = auth
            .device
            .or_else(|| header_value(headers, DEVICE_NAME_HEADERS));
        let version = auth
            .version
            .or_else(|| header_value(headers, VERSION_HEADERS));
        let has_identity = reported_id
            || device_id.is_some()
            || client_name.is_some()
            || device_name.is_some()
            || version.is_some();
        Self {
            device_id,
            client_name,
            device_name,
            version,
            has_identity,
        }
    }

    pub(crate) fn for_login(headers: &HeaderMap) -> Self {
        let mut auth = parse_emby_auth_headers(headers);
        auth.client = non_empty_trimmed(auth.client);
        auth.device = non_empty_trimmed(auth.device);
        auth.version = non_empty_trimmed(auth.version);
        Self::auth_first(headers, auth)
    }

    pub(crate) fn playback_device_name(headers: &HeaderMap) -> Option<String> {
        // Playback selects the first present alias before checking its value.
        DEVICE_NAME_HEADERS
            .iter()
            .find_map(|name| headers.get(*name))
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .or_else(|| parse_emby_auth_headers(headers).device)
    }
}

/// Extract token from request (header or query param).
#[cfg(test)]
fn extract_token(req: &Request<Body>) -> Option<String> {
    request_token(req, &Default::default())
}

type ParsedHeader = std::sync::OnceLock<EmbyAuthHeader>;

pub(crate) fn is_token_query_key(k: &str) -> bool {
    [
        "api_key",
        "apikey",
        "token",
        "access_token",
        "accesstoken",
        "x-emby-token",
        "x-mediabrowser-token",
    ]
    .iter()
    .any(|candidate| k.eq_ignore_ascii_case(candidate))
}

fn request_token(req: &Request<Body>, header: &ParsedHeader) -> Option<String> {
    // 0. Many Emby clients use lightweight token headers for image/media requests.
    for header_name in ["X-Emby-Token", "X-MediaBrowser-Token"] {
        if let Some(token) = req
            .headers()
            .get(header_name)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            return Some(token.to_string());
        }
    }

    // 1. Try X-Emby-Authorization header
    let parsed = header.get_or_init(|| parse_emby_auth_headers(req.headers()));
    if let Some(token) = parsed.token.as_ref().filter(|token| !token.is_empty()) {
        return Some(token.clone());
    }

    // 2. Try query parameters used by browsers and several third-party clients.
    if let Some(query) = req.uri().query() {
        for pair in query.split('&') {
            if let Some((k, v)) = pair.split_once('=')
                && is_token_query_key(k)
                && !v.is_empty()
            {
                let decoded = urlencoding::decode(v)
                    .map(|value| value.into_owned())
                    .unwrap_or_else(|_| v.to_string());
                return Some(decoded);
            }
        }
    }

    None
}

/// Fast-path extraction of a caller's reported `DeviceId` without parsing IP
/// forwarding headers or allocating full device metadata.
#[cfg(test)]
fn extract_request_device_id(req: &Request<Body>) -> Option<String> {
    request_device_id(req.uri(), req.headers(), &Default::default())
}

fn request_device_id(
    uri: &axum::http::Uri,
    headers: &HeaderMap,
    header: &ParsedHeader,
) -> Option<String> {
    let auth = header.get_or_init(|| parse_emby_auth_headers(headers));
    non_empty_trimmed(auth.device_id.clone())
        .or_else(|| header_value(headers, DEVICE_ID_HEADERS))
        .or_else(|| websocket_query_device_id(uri))
}

/// Extract device info from Emby auth headers and lightweight client headers.
#[cfg(test)]
fn extract_device_info(req: &Request<Body>, is_behind_proxy: bool) -> RequestDeviceInfo {
    extract_device_info_with_networks(
        req.headers(),
        req.extensions()
            .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
            .map(|ci| ci.0.ip()),
        is_behind_proxy,
        &[],
        parse_emby_auth_headers(req.headers()),
        websocket_query_device_id(req.uri()),
    )
}

fn extract_device_info_with_networks(
    headers: &HeaderMap,
    peer_ip: Option<std::net::IpAddr>,
    is_behind_proxy: bool,
    local_networks: &[emby_app::runtime::ParsedNetwork],
    parsed: EmbyAuthHeader,
    query_device_id: Option<String>,
) -> RequestDeviceInfo {
    let device = EmbyDeviceHeaders::auth_first(headers, parsed);
    let remote_end_point = crate::access::resolve_client_ip_with_networks(
        headers,
        peer_ip,
        is_behind_proxy,
        local_networks,
    )
    .map(|ip| ip.to_canonical().to_string());
    let has_client_identity = device.has_identity || query_device_id.is_some();
    let has_client_endpoint = remote_end_point.is_some();
    RequestDeviceInfo {
        device_id: device
            .device_id
            .or(query_device_id)
            .unwrap_or_else(|| "unknown".into()),
        client_name: device.client_name,
        device_name: device.device_name,
        version: device.version,
        remote_end_point,
        has_client_identity,
        has_client_endpoint,
    }
}

fn disabled_device_response() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({
            "error_code": "Forbidden",
            "message": "This device has been disabled."
        })),
    )
        .into_response()
}

fn disabled_user_response() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({
            "error_code": "Forbidden",
            "message": "User account is disabled."
        })),
    )
        .into_response()
}

fn remote_access_disabled_response() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({
            "error_code": "Forbidden",
            "message": "Remote access is disabled."
        })),
    )
        .into_response()
}

async fn remote_access_denial(
    state: &Accounts,
    headers: &HeaderMap,
    peer_ip: Option<std::net::IpAddr>,
    user_id: Option<uuid::Uuid>,
) -> Option<Response> {
    let (_, is_lan) =
        match crate::access::resolve_client_network_checked(state, headers, peer_ip).await {
            Ok(network) => network,
            Err(error) => return Some(error.into_response()),
        };
    if is_lan {
        return None;
    }
    let global_cached_on = state.cached_remote_access_enabled().await == Some(true);
    let user_cached_on = match user_id {
        Some(uid) => state.cached_user_remote_access_enabled(uid).await == Some(true),
        None => true,
    };
    if global_cached_on && user_cached_on {
        return None;
    }
    match state.remote_access_enabled().await {
        Ok(true) => {}
        Ok(false) => return Some(remote_access_disabled_response()),
        Err(error) => return Some(ApiError::from(error).into_response()),
    }
    if let Some(uid) = user_id {
        match state.user_remote_access_enabled(uid).await {
            Ok(true) => {}
            Ok(false) => return Some(remote_access_disabled_response()),
            Err(error) => return Some(ApiError::from(error).into_response()),
        }
    }
    None
}

#[cfg(test)]
use emby_app::authentication::user_policy_allows_device;

pub(crate) const DEVICE_ACCESS_DENIED_MESSAGE: &str = "You've not been granted access to connect from this device. Please ask your server administrator to grant you the appropriate access.";

fn invalid_or_expired_access_token_response() -> Response {
    ApiError::PlainText {
        status: StatusCode::UNAUTHORIZED,
        message: "Access token is invalid or expired.".into(),
    }
    .into_response()
}

/// Capture only the original peer and forwarding chain. Preserve duplicate
/// headers and non-UTF8 bytes so the checked resolver sees exactly the same
/// evidence after an HTTP upgrade as it did at initial authentication.
struct WsNetworkEvidence {
    headers: HeaderMap,
    peer: Option<std::net::IpAddr>,
}

impl WsNetworkEvidence {
    fn capture(headers: &HeaderMap, peer: Option<std::net::IpAddr>) -> Self {
        let mut forwarded = HeaderMap::new();
        for name in ["x-forwarded-for", "forwarded", "x-real-ip", "x-client-ip"] {
            for value in headers.get_all(name) {
                forwarded.append(name, value.clone());
            }
        }
        Self {
            headers: forwarded,
            peer,
        }
    }

    fn client_ip(
        &self,
        network: &emby_app::runtime::ClientNetworkPolicy,
    ) -> Option<std::net::IpAddr> {
        crate::access::resolve_client_network_with_networks(
            &self.headers,
            self.peer,
            network.is_behind_proxy,
            &network.local_networks,
        )
        .ip
    }
}

pub async fn auth_middleware(
    State(state): State<Accounts>,
    mut req: Request<Body>,
    next: Next,
) -> Response {
    let peer_ip = req
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|ci| ci.0.ip());

    // Skip auth for public endpoints, while still enforcing server-wide remote
    // access controls (`EnableRemoteAccess` / `RemoteIPFilter`) fail-closed.
    if is_public(req.uri().path()) {
        if let Some(denied) = remote_access_denial(&state, req.headers(), peer_ip, None).await {
            return denied;
        }
        debug!("Public endpoint, skipping auth: {}", req.uri().path());
        return next.run(req).await;
    }

    if is_archive_trigger(req.method(), req.uri().path()) {
        for (name, value) in req.headers_mut().iter_mut() {
            if name == axum::http::header::AUTHORIZATION || name == "x-linlang-archive-secret" {
                value.set_sensitive(true);
            }
        }
        if let Some(denied) = remote_access_denial(&state, req.headers(), peer_ip, None).await {
            return denied;
        }
        return next.run(req).await;
    }

    // Extract token
    let parsed = ParsedHeader::new();
    let token = match request_token(&req, &parsed) {
        Some(t) => t,
        None => {
            if is_image_request_without_auth_allowed(&req) {
                let epoch = state.auth_cache_epoch();
                if let Some(denied) =
                    remote_access_denial(&state, req.headers(), peer_ip, None).await
                {
                    return denied;
                }
                req.extensions_mut().insert(AuthenticatedUser {
                    user_id: uuid::Uuid::nil(),
                    user_name: None,
                    is_admin: false,
                    is_api_key: false,
                    device_id: "anonymous-image-request".into(),
                    client_name: Some("ImageRequest".into()),
                    token: String::new(),
                    session_id: String::new(),
                });
                req.extensions_mut().insert(RequestAuthEpoch(epoch));
                return next.run(req).await;
            }
            return invalid_or_expired_access_token_response();
        }
    };

    tracing::debug!(path = %req.uri().path(), "auth_middleware: authenticating request");

    let uri = req.uri();
    let headers = req.headers();
    let result = state
        .authenticate_token_with_epoch(
            &token,
            || request_device_id(uri, headers, &parsed),
            |proxy, networks| {
                let auth = parsed
                    .get()
                    .cloned()
                    .unwrap_or_else(|| parse_emby_auth_headers(headers));
                extract_device_info_with_networks(
                    headers,
                    peer_ip,
                    proxy,
                    networks,
                    auth,
                    websocket_query_device_id(uri),
                )
            },
        )
        .await;
    let (session, epoch) = match result {
        Ok(authenticated) => authenticated,
        Err(TokenError::DeviceDisabled) => return disabled_device_response(),
        Err(TokenError::UserDisabled) => return disabled_user_response(),
        Err(TokenError::Invalid) => return invalid_or_expired_access_token_response(),
        Err(TokenError::Service(error)) => return ApiError::from(error).into_response(),
        Err(reason @ (TokenError::MissingKeyOwner | TokenError::MissingSessionOwner)) => {
            let message = if matches!(reason, TokenError::MissingKeyOwner) {
                "The API key user no longer exists."
            } else {
                "The session user no longer exists."
            };
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error_code":"Unauthorized","message":message})),
            )
                .into_response();
        }
    };
    if let Some(denied) =
        remote_access_denial(&state, req.headers(), peer_ip, Some(session.user_id)).await
    {
        return denied;
    }
    req.extensions_mut().insert(AuthenticatedUser {
        user_id: session.user_id,
        user_name: session.user_name,
        is_admin: session.is_admin,
        is_api_key: session.is_api_key,
        device_id: session.device_id,
        client_name: session.client_name,
        token,
        session_id: session.session_id,
    });
    req.extensions_mut().insert(RequestAuthEpoch(epoch));
    if is_websocket_path(req.uri().path())
        || req.headers().contains_key(axum::http::header::UPGRADE)
        || req.method() == axum::http::Method::CONNECT
    {
        let evidence = WsNetworkEvidence::capture(req.headers(), peer_ip);
        return emby_app::runtime::with_ws_network(
            move |network| evidence.client_ip(network),
            next.run(req),
        )
        .await;
    }
    next.run(req).await
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_standard_emby_header() {
        let header = r#"MediaBrowser Client="Emby Web", Device="Chrome", DeviceId="abc123", Version="4.7.0", Token="mytoken""#;
        let parsed = parse_emby_auth_header(header);
        assert_eq!(parsed.token.as_deref(), Some("mytoken"));
        assert_eq!(parsed.device_id.as_deref(), Some("abc123"));
        assert_eq!(parsed.client.as_deref(), Some("Emby Web"));
    }

    #[test]
    fn parse_header_preserves_commas_inside_quoted_values() {
        let header = r#"MediaBrowser Client="Test Client", Device="Phone, Living Room", DeviceId="abc123", Token="token""#;
        let parsed = parse_emby_auth_header(header);
        assert_eq!(parsed.device.as_deref(), Some("Phone, Living Room"));
        assert_eq!(parsed.device_id.as_deref(), Some("abc123"));
        assert_eq!(parsed.token.as_deref(), Some("token"));
    }

    #[test]
    fn parse_emby_prefix_variant() {
        let header = r#"Emby Token="tok456", DeviceId="dev1""#;
        let parsed = parse_emby_auth_header(header);
        assert_eq!(parsed.token.as_deref(), Some("tok456"));
    }

    #[test]
    fn extracts_lightweight_token_headers() {
        let req = Request::builder()
            .uri("/Items/abc/Images/Primary")
            .header("X-Emby-Token", "image-token")
            .body(Body::empty())
            .unwrap();
        assert_eq!(extract_token(&req).as_deref(), Some("image-token"));

        let req = Request::builder()
            .uri("/Items/abc/Images/Primary")
            .header("X-MediaBrowser-Token", "browser-token")
            .body(Body::empty())
            .unwrap();
        assert_eq!(extract_token(&req).as_deref(), Some("browser-token"));
    }

    #[test]
    fn device_precedence_is_auth_first_except_for_playback_name() -> Result<(), axum::http::Error> {
        let req = Request::builder()
            .uri("/socket?deviceId=query")
            .header(
                "X-Emby-Authorization",
                r#"Emby DeviceId="auth", Client="app", Device="TV", Version="1""#,
            )
            .header("X-Emby-Device-Id", "light")
            .header("X-Emby-Client", "other")
            .header("X-MediaBrowser-Device-Name", "alternate")
            .header("X-Emby-Device-Name", "  local  ")
            .header("X-MediaBrowser-Client-Version", "2")
            .body(Body::empty())?;
        let device = extract_device_info(&req, false);
        assert_eq!(extract_request_device_id(&req).as_deref(), Some("auth"));
        assert_eq!(device.device_id, "auth");
        assert_eq!(device.device_name.as_deref(), Some("TV"));
        assert_eq!(device.client_name.as_deref(), Some("app"));
        assert_eq!(device.version.as_deref(), Some("1"));
        assert_eq!(
            EmbyDeviceHeaders::for_login(req.headers()).device_name,
            device.device_name
        );
        assert_eq!(
            EmbyDeviceHeaders::playback_device_name(req.headers()).as_deref(),
            Some("local")
        );
        Ok(())
    }

    #[test]
    fn blank_auth_fields_preserve_middleware_identity_but_login_falls_through()
    -> Result<(), axum::http::Error> {
        let req = Request::builder()
            .header(
                "X-Emby-Authorization",
                r#"Emby DeviceId=" ", Client="", Device="TV""#,
            )
            .header("X-MediaBrowser-Device-Id", "dev")
            .header("X-MediaBrowser-Client", "web")
            .header("X-Emby-Device-Name", " ")
            .header("X-MediaBrowser-Device-Name", "alternate")
            .body(Body::empty())?;
        let device = extract_device_info(&req, false);
        assert_eq!(device.device_id, "dev");
        assert_eq!(device.client_name.as_deref(), Some(""));
        assert_eq!(
            EmbyDeviceHeaders::for_login(req.headers())
                .client_name
                .as_deref(),
            Some("web")
        );
        assert_eq!(
            EmbyDeviceHeaders::playback_device_name(req.headers()).as_deref(),
            Some("TV")
        );
        let blank = Request::builder()
            .header("X-Emby-Authorization", r#"Emby DeviceId=" ""#)
            .body(Body::empty())?;
        assert!(extract_device_info(&blank, false).has_client_identity);
        assert!(!extract_device_info(&Request::new(Body::empty()), false).has_client_identity);
        Ok(())
    }

    #[test]
    fn extracts_lightweight_device_headers() {
        let mut req = Request::builder()
            .uri("/emby/Sessions")
            .header("X-Emby-Device-Id", "dev-123")
            .header("X-Emby-Device-Name", "Living Room TV")
            .header("X-Emby-Client", "Sakura BOT")
            .header("X-Emby-Client-Version", "1.0.0")
            .header("X-Forwarded-For", "192.0.2.10, 10.0.0.1")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut()
            .insert(axum::extract::ConnectInfo(std::net::SocketAddr::from((
                [192, 168, 1, 50],
                54321,
            ))));

        // Direct mode ignores spoofed X-Forwarded-For and falls back to TCP peer IP.
        let direct = extract_device_info(&req, false);
        assert_eq!(direct.device_id, "dev-123");
        assert_eq!(direct.device_name.as_deref(), Some("Living Room TV"));
        assert_eq!(direct.client_name.as_deref(), Some("Sakura BOT"));
        assert_eq!(direct.version.as_deref(), Some("1.0.0"));
        assert_eq!(direct.remote_end_point.as_deref(), Some("192.168.1.50"));

        // Proxy mode honors X-Forwarded-For.
        let proxied = extract_device_info(&req, true);
        assert_eq!(proxied.remote_end_point.as_deref(), Some("192.0.2.10"));
    }

    #[tokio::test]
    async fn auth_middleware_handles_multibyte_utf8_token_without_panicking() {
        use axum::{Router, middleware, routing::get};
        use emby_core::config::AppConfig;
        use tower::ServiceExt;

        let config = AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 2,
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: "ffmpeg".into(),
            ffprobe_path: "ffprobe".into(),
            transcode_dir: std::env::temp_dir(),
            cache_dir: std::env::temp_dir(),
            config_dir: std::env::temp_dir(),
            data_dir: std::env::temp_dir(),
            server_id: "auth-test".into(),
            web_dir: None,
        };
        // A closed pool gives a deterministic database error without a live server.
        let state = ServiceFactory::isolated(config).unwrap();
        state.db.close().await;
        let app = Router::new()
            .route("/Items", get(|| async { StatusCode::OK }))
            .layer(middleware::from_fn_with_state(
                state.accounts(),
                auth_middleware,
            ));

        let token = "密钥测试令牌";
        let request = Request::builder()
            .uri(format!("/Items?api_key={}", urlencoding::encode(token)))
            .body(Body::empty())
            .unwrap();
        assert_eq!(extract_token(&request).as_deref(), Some(token));
        assert!(!token.is_char_boundary(8));

        // Exercise the debug event that previously sliced the token at byte 8.
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(std::io::sink)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn extracts_token_from_emby_query_parameters() {
        let req = Request::builder()
            .uri("/emby/Users/u/Views?X-Emby-Token=query-token")
            .body(Body::empty())
            .unwrap();
        assert_eq!(extract_token(&req).as_deref(), Some("query-token"));

        let req = Request::builder()
            .uri("/emby/Users/u/Views?X-MediaBrowser-Token=browser-query-token")
            .body(Body::empty())
            .unwrap();
        assert_eq!(extract_token(&req).as_deref(), Some("browser-query-token"));
    }

    #[test]
    fn image_get_and_head_can_be_served_without_auth() {
        let get_req = Request::builder()
            .method("GET")
            .uri("/emby/Items/item-id/Images/Primary?tag=abc")
            .body(Body::empty())
            .unwrap();
        assert!(is_image_request_without_auth_allowed(&get_req));

        let head_req = Request::builder()
            .method("HEAD")
            .uri("/Items/item-id/Images/Backdrop/0")
            .body(Body::empty())
            .unwrap();
        assert!(is_image_request_without_auth_allowed(&head_req));

        let post_req = Request::builder()
            .method("POST")
            .uri("/Items/item-id/Images/Primary")
            .body(Body::empty())
            .unwrap();
        assert!(!is_image_request_without_auth_allowed(&post_req));
    }

    #[tokio::test]
    async fn archive_trigger_alone_skips_session_and_still_checks_remote_access()
    -> Result<(), Box<dyn std::error::Error>> {
        use axum::{Router, extract::ConnectInfo, http::Method, middleware, routing::any};
        use std::net::SocketAddr;
        use tower::ServiceExt;

        let root = tempfile::tempdir()?;
        let state = crate::test_state(root.path());
        state.db.close().await;
        state.runtime_config.write().await.client_network = Some(Default::default());
        state.runtime_config.write().await.enable_remote_access = Some(Ok(false));
        let app = Router::new()
            .route("/{*path}", any(|| async { StatusCode::OK }))
            .layer(middleware::from_fn_with_state(
                state.accounts(),
                auth_middleware,
            ));
        let lan: SocketAddr = "127.0.0.1:1234".parse()?;
        let wan: SocketAddr = "203.0.113.5:1234".parse()?;
        let send = |method: Method, uri: &str, peer| {
            let app = app.clone();
            let req = Request::builder()
                .method(method)
                .uri(uri)
                .extension(ConnectInfo(peer))
                .header("Authorization", "Bearer task-credential")
                .body(Body::empty());
            async move { Ok::<_, Box<dyn std::error::Error>>(app.oneshot(req?).await?.status()) }
        };
        let id = uuid::Uuid::new_v4();
        let base = format!("/Linlang/Archive/Tasks/{id}");
        let path = format!("{base}/Trigger");
        assert!(!is_public(&path));
        assert_eq!(send(Method::POST, &path, lan).await?, StatusCode::OK);
        assert_eq!(
            send(Method::POST, &format!("/emby{path}"), lan).await?,
            StatusCode::OK
        );
        assert_eq!(send(Method::POST, &path, wan).await?, StatusCode::FORBIDDEN);
        assert_eq!(
            send(Method::GET, &path, lan).await?,
            StatusCode::UNAUTHORIZED
        );
        for other in [
            format!("{base}/Run"),
            format!("{base}/DryRun"),
            format!("{path}/more"),
            format!("{base}/more/Trigger"),
            format!("/Linlang/Archive/Jobs/{id}/Trigger"),
            "/Linlang/Archive/Tasks//Trigger".into(),
            "/Linlang/Archive/Tasks/bad/Trigger".into(),
            "/Linlang/Archive/Tasks".into(),
        ] {
            assert_eq!(
                send(Method::POST, &other, lan).await?,
                StatusCode::UNAUTHORIZED,
                "{other}"
            );
        }
        Ok(())
    }

    #[test]
    fn public_paths_recognized() {
        assert!(is_public("/System/Info/Public"));
        assert!(is_public("/System/Ping"));
        assert!(is_public("/Users/AuthenticateByName"));
        assert!(is_public(
            "/Users/0e2a5770617b4ba2ae981f2462c14076/Authenticate"
        ));
        assert!(is_public(
            "/emby/Users/0e2a5770617b4ba2ae981f2462c14076/authenticate"
        ));
        assert!(!is_public("/Users//Authenticate"));
        assert!(!is_public("/Users/123/Authenticate/Extra"));
        assert!(!is_public("/Users/123/Password"));
        assert!(is_public("/openapi.json"));
        assert!(is_public("/web/index.html"));
        assert!(is_public("/web/"));
        assert!(is_public("/web"));
        assert!(is_public("/WEB"));
        assert!(!is_public("/webhooks"));
        assert!(!is_public("/webhooks/test"));
        assert!(!is_public("/emby/webhooks/test"));
        assert!(!is_public("/webdav"));
        assert!(!is_public("/web/ConfigurationPages"));
        assert!(!is_public("/web/strings"));
        assert!(is_public("/"));
        assert!(!is_public("/Items"));
        assert!(!is_public("/Users/123/Items"));
    }

    #[test]
    fn fast_path_request_device_id_extracts_auth_and_lightweight_headers() {
        let auth_req = Request::builder()
            .uri("/Items")
            .header(
                "X-Emby-Authorization",
                r#"MediaBrowser Client="Bot", DeviceId="bot-a", Token="k1""#,
            )
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            extract_request_device_id(&auth_req).as_deref(),
            Some("bot-a")
        );

        let header_req = Request::builder()
            .uri("/Items")
            .header("X-Emby-Device-Id", "bot-b")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            extract_request_device_id(&header_req).as_deref(),
            Some("bot-b")
        );

        let empty_req = Request::builder()
            .uri("/Items")
            .header("X-Emby-Authorization", r#"MediaBrowser DeviceId="   ""#)
            .body(Body::empty())
            .unwrap();
        assert_eq!(extract_request_device_id(&empty_req), None);
    }

    #[test]
    fn image_without_auth_strips_mixed_case_emby_and_mediabrowser_prefixes() {
        let emby_req = Request::builder()
            .method("GET")
            .uri("/Emby/Items/item-id/Images/Primary")
            .body(Body::empty())
            .unwrap();
        assert!(is_image_request_without_auth_allowed(&emby_req));

        let mb_req = Request::builder()
            .method("HEAD")
            .uri("/MediaBrowser/Persons/person-id/Images/Primary")
            .body(Body::empty())
            .unwrap();
        assert!(is_image_request_without_auth_allowed(&mb_req));
    }

    #[test]
    fn user_device_policy_defaults_to_all_devices_and_honors_allowlist() {
        assert!(user_policy_allows_device(&json!({}), "any-device"));
        assert!(user_policy_allows_device(
            &json!({ "EnableAllDevices": true, "EnabledDevices": [] }),
            "any-device"
        ));
        assert!(!user_policy_allows_device(
            &json!({ "EnableAllDevices": false, "EnabledDevices": [] }),
            "any-device"
        ));
        assert!(user_policy_allows_device(
            &json!({ "EnableAllDevices": false, "EnabledDevices": ["living-room"] }),
            "living-room"
        ));
        assert!(!user_policy_allows_device(
            &json!({ "EnableAllDevices": false, "EnabledDevices": ["living-room"] }),
            "unknown"
        ));
    }

    #[test]
    fn image_without_auth_uses_strict_route_shapes_and_blocks_subtitle_bypass() {
        for allowed in [
            "/Items/42/Images/Primary",
            "/Items/42/Images/Backdrop/0",
            "/Items/42/Images/Primary/0/tag123/jpg/300/450/0/0",
            "/Items/42/Images/Primary/0/tag123/jpg/300/450/0/0/50",
            "/Genres/Action/Images/Primary",
            "/Genres/Action/Images/Primary/0",
            "/Studios/Pixar/Images/Primary",
            "/Studios/Pixar/Images/Primary/0",
            "/Persons/Actor/Images/Primary",
            "/Persons/Actor/Images/Primary/0",
            "/emby/Items/42/Images/Primary/0",
        ] {
            let req = Request::builder()
                .method("GET")
                .uri(allowed)
                .body(Body::empty())
                .unwrap();
            assert!(
                is_image_request_without_auth_allowed(&req),
                "expected allowed image route: {allowed}"
            );
        }

        for rejected in [
            "/Items/42/Images/Subtitles/0/Stream.vtt",
            "/Items/42/Images/Subtitles/0/1000/Stream.vtt",
            "/emby/Items/42/Images/Subtitles/0/Stream.vtt",
            "/Items/42/Images",
            "/Items/42/Images/Primary/not-an-index",
            "/Items/42/Images/Primary/0/Delete",
            "/Items//Images/Primary",
            "/Genres/Action/Images/Primary/0/extra",
            "/Users/123/Images/Primary",
        ] {
            let req = Request::builder()
                .method("GET")
                .uri(rejected)
                .body(Body::empty())
                .unwrap();
            assert!(
                !is_image_request_without_auth_allowed(&req),
                "expected auth-required route: {rejected}"
            );
        }
    }

    #[test]
    fn websocket_paths_fallback_to_query_device_id_while_non_ws_paths_ignore_it() {
        let ws_req = Request::builder()
            .uri("/socket?api_key=k&deviceId=devA")
            .body(Body::empty())
            .unwrap();
        assert_eq!(extract_request_device_id(&ws_req).as_deref(), Some("devA"));
        assert_eq!(extract_device_info(&ws_req, false).device_id, "devA");

        let emby_ws_req = Request::builder()
            .uri("/emby/embywebsocket?api_key=k&device_id=devB")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            extract_request_device_id(&emby_ws_req).as_deref(),
            Some("devB")
        );

        let hub_req = Request::builder()
            .uri("/hub?DeviceId=devC")
            .body(Body::empty())
            .unwrap();
        assert_eq!(extract_request_device_id(&hub_req).as_deref(), Some("devC"));

        // Explicit header DeviceId still takes precedence over query ?deviceId=.
        let header_wins = Request::builder()
            .uri("/socket?api_key=k&deviceId=query-dev")
            .header("X-Emby-Device-Id", "header-dev")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            extract_request_device_id(&header_wins).as_deref(),
            Some("header-dev")
        );

        // Non-WS endpoints MUST ignore untrusted query ?deviceId=.
        for non_ws in [
            "/Items?api_key=k&deviceId=devA",
            "/Videos/42/stream?api_key=k&deviceId=devA",
        ] {
            let req = Request::builder().uri(non_ws).body(Body::empty()).unwrap();
            assert_eq!(extract_request_device_id(&req), None, "{non_ws}");
            assert_eq!(extract_device_info(&req, false).device_id, "unknown");
        }
    }

    #[tokio::test]
    async fn auth_middleware_enforces_server_wide_and_per_user_remote_access_on_wan_only() {
        use axum::{Router, middleware, routing::get};
        use emby_app::runtime::{ClientNetworkConfig, SessionCache};
        use emby_core::config::AppConfig;
        use std::net::SocketAddr;
        use tower::ServiceExt;

        let config = AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 2,
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: "ffmpeg".into(),
            ffprobe_path: "ffprobe".into(),
            transcode_dir: std::env::temp_dir(),
            cache_dir: std::env::temp_dir(),
            config_dir: std::env::temp_dir(),
            data_dir: std::env::temp_dir(),
            server_id: "remote-access-test".into(),
            web_dir: None,
        };
        let state = ServiceFactory::isolated(config).unwrap();
        state.db.close().await;
        state.runtime_config.write().await.client_network = Some(ClientNetworkConfig::default());
        state.runtime_config.write().await.enable_remote_access = Some(Ok(true));

        let user_id = uuid::Uuid::new_v4();
        state
            .session_cache
            .cache_device_disabled("dev-1".into(), false)
            .await;
        state
            .session_cache
            .cache_session(
                "tok-1".into(),
                SessionCache {
                    session_id: "sess-1".into(),
                    user_id,
                    user_name: Some("alice".into()),
                    device_id: "dev-1".into(),
                    is_admin: false,
                    is_api_key: false,
                    client_name: None,
                    device_name: None,
                },
            )
            .await;
        state
            .authorization
            .cache_user_policy(user_id, json!({ "EnableRemoteAccess": true }))
            .await;

        let app = Router::new()
            .route("/Items", get(|| async { StatusCode::OK }))
            .route("/socket", get(|| async { StatusCode::OK }))
            .route("/System/Ping", get(|| async { StatusCode::OK }))
            .route("/System/Info/Public", get(|| async { StatusCode::OK }))
            .route("/Setup/Status", get(|| async { StatusCode::OK }))
            .route("/Users/ForgotPassword", get(|| async { StatusCode::OK }))
            .route("/web/index.html", get(|| async { StatusCode::OK }))
            .route(
                "/Items/{id}/Images/{image_type}",
                get(|| async { StatusCode::OK }),
            )
            .layer(middleware::from_fn_with_state(
                state.accounts(),
                auth_middleware,
            ));

        let send = |uri: &str, token: Option<&str>, peer: SocketAddr| {
            let app = app.clone();
            let mut builder = Request::builder().uri(uri);
            if let Some(tok) = token {
                builder = builder.header("X-Emby-Token", tok);
            }
            let mut req = builder.body(Body::empty()).unwrap();
            req.extensions_mut()
                .insert(axum::extract::ConnectInfo(peer));
            async move { app.oneshot(req).await.unwrap().status() }
        };

        let lan: SocketAddr = "127.0.0.1:12345".parse().unwrap();
        let wan: SocketAddr = "203.0.113.5:54321".parse().unwrap();
        let public_paths = [
            "/System/Ping",
            "/System/Info/Public",
            "/Setup/Status",
            "/Users/ForgotPassword",
            "/web/index.html",
        ];

        // Both global & user enabled -> WAN & LAN allowed.
        assert_eq!(send("/Items", Some("tok-1"), wan).await, StatusCode::OK);
        assert_eq!(send("/socket", Some("tok-1"), wan).await, StatusCode::OK);
        for path in public_paths {
            assert_eq!(send(path, None, wan).await, StatusCode::OK, "{path}");
            assert_eq!(send(path, None, lan).await, StatusCode::OK, "{path}");
        }

        state.runtime_config.write().await.client_network = Some(ClientNetworkConfig {
            remote_ip_filter: vec!["198.51.100.0/24".into()],
            ..Default::default()
        });
        for (path, token) in [
            ("/Items", Some("tok-1")),
            ("/socket", Some("tok-1")),
            ("/Items/42/Images/Primary", None),
        ] {
            assert_eq!(send(path, token, wan).await, StatusCode::FORBIDDEN);
            assert_eq!(send(path, token, lan).await, StatusCode::OK);
        }
        for path in public_paths {
            assert_eq!(send(path, None, wan).await, StatusCode::FORBIDDEN, "{path}");
            assert_eq!(send(path, None, lan).await, StatusCode::OK, "{path}");
        }
        state.runtime_config.write().await.client_network = Some(ClientNetworkConfig::default());

        // Per-user EnableRemoteAccess=false -> WAN 403, LAN 200.
        state
            .authorization
            .cache_user_policy(user_id, json!({ "EnableRemoteAccess": false }))
            .await;
        assert_eq!(
            send("/Items", Some("tok-1"), wan).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send("/socket", Some("tok-1"), wan).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(send("/Items", Some("tok-1"), lan).await, StatusCode::OK);

        // Server-wide EnableRemoteAccess=false -> WAN 403 (even with user=true), LAN 200.
        state
            .authorization
            .cache_user_policy(user_id, json!({ "EnableRemoteAccess": true }))
            .await;
        state.runtime_config.write().await.enable_remote_access = Some(Ok(false));
        assert_eq!(
            send("/Items", Some("tok-1"), wan).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send("/socket", Some("tok-1"), wan).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send("/Items/42/Images/Primary", None, wan).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(send("/Items", Some("tok-1"), lan).await, StatusCode::OK);
        assert_eq!(
            send("/Items/42/Images/Primary", None, lan).await,
            StatusCode::OK
        );
        for path in public_paths {
            assert_eq!(send(path, None, wan).await, StatusCode::FORBIDDEN, "{path}");
            assert_eq!(send(path, None, lan).await, StatusCode::OK, "{path}");
        }

        if let Err(error) = assert_upgrade_reclassification(&state, user_id).await {
            panic!("upgrade test failed: {error}");
        }

        // Corrupt server-wide EnableRemoteAccess fails closed on WAN (500), allows LAN (200).
        state.runtime_config.write().await.enable_remote_access = Some(Err(
            emby_core::DomainError::InvalidConfiguration("corrupt".into()),
        ));
        assert_eq!(
            send("/Items", Some("tok-1"), wan).await,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert_eq!(send("/Items", Some("tok-1"), lan).await, StatusCode::OK);
        for path in public_paths {
            assert_eq!(
                send(path, None, wan).await,
                StatusCode::INTERNAL_SERVER_ERROR,
                "{path}"
            );
            assert_eq!(send(path, None, lan).await, StatusCode::OK, "{path}");
        }
    }

    async fn assert_upgrade_reclassification(
        state: &ServiceFactory,
        user_id: uuid::Uuid,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use emby_app::runtime::{ClientNetworkConfig, WsConnectionKind, with_ws_network};
        let mut headers = HeaderMap::new();
        headers.append("x-forwarded-for", "203.0.113.20".parse()?);
        headers.append("x-forwarded-for", "10.0.0.1".parse()?);
        headers.insert("x-real-ip", "127.0.0.1".parse()?);
        let peer = Some("127.0.0.1".parse()?);
        for kind in [WsConnectionKind::Session, WsConnectionKind::LogStream] {
            for (trust_proxy, revoke, filter, expected) in [
                (false, false, false, true),
                (true, false, false, false),
                (false, true, false, false),
                (true, false, true, false),
                (false, false, true, true),
            ] {
                let evidence = WsNetworkEvidence::capture(&headers, peer);
                assert_eq!(
                    evidence.headers.get_all("x-forwarded-for").iter().count(),
                    2
                );
                let mut permit = with_ws_network(move |cfg| evidence.client_ip(cfg), async {
                    state
                        .session_cache
                        .try_admit_ws_connection(user_id, kind)
                        .unwrap_or_else(|error| panic!("socket admission: {error:?}"))
                })
                .await;
                {
                    let mut rt = state.runtime_config.write().await;
                    // With both access flags enabled, the newly published
                    // blacklist alone must reject the original WAN peer.
                    rt.enable_remote_access = Some(Ok(filter));
                    rt.client_network = Some(ClientNetworkConfig {
                        is_behind_proxy: trust_proxy,
                        is_remote_ip_filter_blacklist: filter,
                        remote_ip_filter: if filter {
                            vec!["203.0.113.0/24".into()]
                        } else {
                            Vec::new()
                        },
                        ..Default::default()
                    });
                }
                let cache = state.session_cache.clone();
                let accounts = state.accounts();
                let result = tokio::spawn(async move {
                    let auth = AuthenticatedUser {
                        user_id,
                        user_name: Some("alice".into()),
                        is_admin: false,
                        is_api_key: false,
                        device_id: "dev-1".into(),
                        client_name: None,
                        token: "tok-1".into(),
                        session_id: "sess-1".into(),
                    };
                    let Some(_receiver) = permit.register("upgrade".into(), &auth, "dev-1") else {
                        panic!("socket registration failed");
                    };
                    if revoke {
                        cache.ws_connections.clear();
                    }
                    crate::access::is_ws_auth_still_active(&accounts, &auth, "dev-1").await
                })
                .await?;
                assert_eq!(result, expected, "{kind:?}");
                state.runtime_config.write().await.client_network =
                    Some(ClientNetworkConfig::default());
            }
        }
        headers.insert(
            "x-forwarded-for",
            axum::http::HeaderValue::from_bytes(b"\xff")?,
        );
        let evidence = WsNetworkEvidence::capture(&headers, peer);
        assert!(
            evidence
                .client_ip(
                    &ClientNetworkConfig {
                        is_behind_proxy: true,
                        ..Default::default()
                    }
                    .to_policy()
                )
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn middleware_injects_request_auth_epoch_on_authenticated_and_anonymous_image_requests() {
        use axum::{Extension, Router, middleware, routing::get};
        use emby_app::runtime::{ClientNetworkConfig, SessionCache};
        use emby_core::config::AppConfig;
        use std::net::SocketAddr;
        use tower::ServiceExt;

        let config = AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 2,
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: "ffmpeg".into(),
            ffprobe_path: "ffprobe".into(),
            transcode_dir: std::env::temp_dir(),
            cache_dir: std::env::temp_dir(),
            config_dir: std::env::temp_dir(),
            data_dir: std::env::temp_dir(),
            server_id: "auth-epoch-test".into(),
            web_dir: None,
        };
        let state = ServiceFactory::isolated(config).unwrap();
        state.db.close().await;
        state.runtime_config.write().await.client_network = Some(ClientNetworkConfig::default());
        state.runtime_config.write().await.enable_remote_access = Some(Ok(true));

        let user_id = uuid::Uuid::new_v4();
        state
            .session_cache
            .cache_device_disabled("dev-ep".into(), false)
            .await;
        state
            .session_cache
            .cache_session(
                "tok-ep".into(),
                SessionCache {
                    session_id: "sess-ep".into(),
                    user_id,
                    user_name: Some("alice".into()),
                    device_id: "dev-ep".into(),
                    is_admin: false,
                    is_api_key: false,
                    client_name: None,
                    device_name: None,
                },
            )
            .await;
        let expected_epoch = state.session_cache.auth_cache_epoch();

        let app = Router::new()
            .route(
                "/Items",
                get(
                    |Extension(_auth): Extension<AuthenticatedUser>,
                     Extension(epoch): Extension<RequestAuthEpoch>| async move {
                        epoch.0.to_string()
                    },
                ),
            )
            .route(
                "/Items/{id}/Images/{image_type}",
                get(
                    |Extension(_auth): Extension<AuthenticatedUser>,
                     Extension(epoch): Extension<RequestAuthEpoch>| async move {
                        epoch.0.to_string()
                    },
                ),
            )
            .layer(middleware::from_fn_with_state(
                state.accounts(),
                auth_middleware,
            ));

        let peer: SocketAddr = "127.0.0.1:12345".parse().unwrap();
        for (uri, tok) in [
            ("/Items", Some("tok-ep")),
            ("/Items/42/Images/Primary", None),
        ] {
            let mut builder = Request::builder().uri(uri);
            if let Some(t) = tok {
                builder = builder.header("X-Emby-Token", t);
            }
            let mut req = builder.body(Body::empty()).unwrap();
            req.extensions_mut()
                .insert(axum::extract::ConnectInfo(peer));
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(resp.into_body(), 64).await.unwrap();
            assert_eq!(
                std::str::from_utf8(&bytes).unwrap(),
                expected_epoch.to_string()
            );
        }
    }
}
