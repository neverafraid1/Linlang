//! Emby user ID parsing, shared access checks and client network classification.

use emby_app::authentication::Accounts;
#[cfg(test)]
use emby_app::runtime::ClientNetworkConfig;
use std::net::IpAddr;

use crate::error::{ApiError, ApiResult};
use axum::http::{HeaderMap, StatusCode};
use uuid::Uuid;

use crate::middleware::auth::AuthenticatedUser;

use axum::http::header;
use axum::response::{IntoResponse, Response};
pub use emby_catalog::access::*;

/// Close the HTTP upgrade window for both session and live-log sockets.
pub(crate) async fn is_ws_auth_still_active(
    accounts: &Accounts,
    auth: &AuthenticatedUser,
    device_id: &str,
) -> bool {
    match accounts.socket_active(auth, device_id).await {
        Ok(active) => active,
        Err(error) => {
            tracing::warn!(%error,"WebSocket authorization check failed");
            false
        }
    }
}

pub(crate) async fn feature_policy_denial(
    access: emby_catalog::access::AccessService<'_>,
    auth: &AuthenticatedUser,
    permissions: &MediaPermissions,
    policy_field: &str,
    feature_name: &str,
) -> Option<Response> {
    let denied_response = |user_name: &str| {
        (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_TYPE, "text/plain")],
            format!("User {user_name} does not have access to {feature_name} feature."),
        )
            .into_response()
    };
    match permissions
        .denied_user_name(access, auth.user_id, policy_field)
        .await
    {
        Ok(Some(user_name)) => Some(denied_response(&user_name)),
        Ok(None) => None,
        Err(error) => {
            if !auth.user_id.is_nil()
                && let Some(cached) = access
                    .authorization
                    .cached_parsed_policy(auth.user_id)
                    .await
                && !cached.allows(policy_field)
            {
                let name = auth
                    .user_name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("user");
                return Some(denied_response(name));
            }
            Some(crate::ApiError::from(emby_app::AppError::from(error)).into_response())
        }
    }
}

pub(crate) async fn media_playback_denial(
    access: emby_catalog::access::AccessService<'_>,
    auth: &AuthenticatedUser,
    permissions: &MediaPermissions,
) -> Option<Response> {
    feature_policy_denial(
        access,
        auth,
        permissions,
        "EnableMediaPlayback",
        "MediaPlayback",
    )
    .await
}

pub(crate) fn parse_user_uuid(value: &str) -> ApiResult<Uuid> {
    Uuid::parse_str(value).map_err(|_| ApiError::ValidationError("Invalid user ID".into()))
}

pub(crate) fn require_user_scope(
    auth: &AuthenticatedUser,
    uid: Uuid,
    action: &str,
) -> ApiResult<()> {
    if auth.is_admin || auth.user_id == uid {
        Ok(())
    } else {
        Err(ApiError::Forbidden(format!(
            "Cannot {action} another user's data"
        )))
    }
}

pub(crate) async fn require_server_feature(
    state: &Accounts,
    auth: &AuthenticatedUser,
    feature: &str,
) -> ApiResult<()> {
    if auth.is_admin {
        return Ok(());
    }
    let name = state
        .user_name(auth.user_id)
        .await?
        .unwrap_or_else(|| "Unknown".into());
    Err(ApiError::PlainText {
        status: StatusCode::FORBIDDEN,
        message: server_feature_denied_message(&name, feature),
    })
}

pub(crate) fn server_feature_denied_message(name: &str, feature: &str) -> String {
    format!("User {name} does not have access to {feature} feature.")
}

pub fn require_admin(auth: &AuthenticatedUser) -> ApiResult<()> {
    emby_app::authentication::require_admin(auth).map_err(Into::into)
}

/// Request-parts extractor that verifies administrator access before Axum reads
/// or buffers any request body (`Bytes`, `Json`, `Multipart`).
pub(crate) struct AdminUser(pub AuthenticatedUser);

impl<S: Send + Sync> axum::extract::FromRequestParts<S> for AdminUser {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        let Some(auth) = parts.extensions.get::<AuthenticatedUser>().cloned() else {
            return Err(ApiError::Unauthorized(
                "Access token is invalid or expired.".into(),
            ));
        };
        require_admin(&auth)?;
        Ok(Self(auth))
    }
}

/// Route-level middleware that enforces administrator privileges before any
/// path, query, or body extractor runs on an admin-only router or sub-router.
pub(crate) async fn require_admin_layer(
    _admin: AdminUser,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    next.run(request).await
}

fn parse_ip_header_bytes(
    headers: &HeaderMap,
    header_name: &str,
    local_networks: &[String],
) -> (bool, Option<IpAddr>) {
    let mut present = false;
    let mut parsed = Vec::new();
    for value in headers.get_all(header_name) {
        present = true;
        for raw_token in value.as_bytes().split(|&b| b == b',') {
            let trimmed = raw_token.trim_ascii();
            if let Ok(token) = std::str::from_utf8(trimmed)
                && let Some(ip) = parse_forwarded_ip_token(token)
            {
                parsed.push(ip);
            }
        }
    }
    (
        present,
        select_client_ip_from_chain(&parsed, local_networks),
    )
}

fn parse_rfc7239_forwarded_bytes(
    headers: &HeaderMap,
    local_networks: &[String],
) -> (bool, Option<IpAddr>) {
    let mut present = false;
    let mut parsed = Vec::new();
    for value in headers.get_all("Forwarded") {
        present = true;
        for element in value.as_bytes().split(|&b| b == b',') {
            for part in element.split(|&b| b == b';') {
                let trimmed = part.trim_ascii();
                let Some(eq_pos) = trimmed.iter().position(|&b| b == b'=') else {
                    continue;
                };
                let key = trimmed[..eq_pos].trim_ascii();
                if !key.eq_ignore_ascii_case(b"for") {
                    continue;
                }
                let raw_val = trimmed[eq_pos + 1..].trim_ascii();
                if let Ok(val) = std::str::from_utf8(raw_val)
                    && let Some(ip) = parse_forwarded_ip_token(val)
                {
                    parsed.push(ip);
                }
            }
        }
    }
    (
        present,
        select_client_ip_from_chain(&parsed, local_networks),
    )
}

fn parse_forwarded_ip_token(value: &str) -> Option<IpAddr> {
    let unquoted = value.trim().trim_matches('"').trim();
    let host = if let Some(rest) = unquoted.strip_prefix('[') {
        // RFC 7239 bracketed IPv6, with optional `:port` after `]`.
        rest.split_once(']')?.0
    } else if let Some((addr, port)) = unquoted.rsplit_once(':')
        && !addr.contains(':')
        && !port.is_empty()
        && port.chars().all(|c| c.is_ascii_digit())
    {
        addr
    } else {
        unquoted
    };
    host.parse::<IpAddr>().ok()
}

fn select_client_ip_from_chain(chain: &[IpAddr], local_networks: &[String]) -> Option<IpAddr> {
    // Standard reverse proxies (Nginx `$proxy_add_x_forwarded_for`, Caddy,
    // Traefik, HAProxy) append each peer IP on the right. Walk right-to-left
    // skipping local/private/CGNAT and configured `local_networks` proxy hops
    // so a client-spoofed leftmost address (e.g. `127.0.0.1, 203.0.113.55`)
    // cannot masquerade as LAN. When every hop is local (a LAN client behind
    // local proxies), preserve the leftmost client address.
    chain
        .iter()
        .rev()
        .copied()
        .find(|ip| !is_in_local_network(Some(*ip), local_networks))
        .or_else(|| chain.first().copied())
}

/// Preserve the address family for Emby's /System/Endpoint response.
pub(crate) fn resolve_client_ip(
    headers: &HeaderMap,
    peer_ip: Option<IpAddr>,
    is_behind_proxy: bool,
) -> Option<IpAddr> {
    resolve_client_ip_with_networks(headers, peer_ip, is_behind_proxy, &[])
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ResolvedClientNetwork {
    pub ip: Option<IpAddr>,
    pub is_lan: bool,
}

/// Resolves the client IP while refusing forwarded headers from untrusted WAN
/// peers (`peer_ip` must be `None` for in-process callers or match built-in
/// loopback/LAN/CGNAT or configured `local_networks`).
///
/// Fail-Closed: when `is_behind_proxy` is enabled and the peer is a trusted
/// proxy, any present-but-unparseable `X-Forwarded-For` / `Forwarded` /
/// `X-Real-IP` / `X-Client-IP` header returns `None` (classified non-LAN)
/// instead of falling through to spoofable headers or the proxy's LAN `peer_ip`.
pub(crate) fn resolve_client_ip_with_networks(
    headers: &HeaderMap,
    peer_ip: Option<IpAddr>,
    is_behind_proxy: bool,
    local_networks: &[String],
) -> Option<IpAddr> {
    if !is_behind_proxy {
        return peer_ip;
    }
    let peer_is_trusted_proxy = match peer_ip {
        None => true,
        Some(peer) => is_in_local_network(Some(peer), local_networks),
    };
    if !peer_is_trusted_proxy {
        return peer_ip;
    }
    let (xff_present, xff_ip) = parse_ip_header_bytes(headers, "X-Forwarded-For", local_networks);
    if xff_present {
        return xff_ip;
    }
    let (fwd_present, fwd_ip) = parse_rfc7239_forwarded_bytes(headers, local_networks);
    if fwd_present {
        return fwd_ip;
    }
    for header_name in ["X-Real-IP", "X-Client-IP"] {
        let (present, ip) = parse_ip_header_bytes(headers, header_name, local_networks);
        if present {
            return ip;
        }
    }
    peer_ip
}

pub(crate) fn resolve_client_network_with_networks(
    headers: &HeaderMap,
    peer_ip: Option<IpAddr>,
    is_behind_proxy: bool,
    local_networks: &[String],
) -> ResolvedClientNetwork {
    let ip = resolve_client_ip_with_networks(headers, peer_ip, is_behind_proxy, local_networks)
        .map(|addr| addr.to_canonical());
    let is_lan = is_in_local_network(ip, local_networks);
    ResolvedClientNetwork { ip, is_lan }
}

pub(crate) async fn network_settings(state: &Accounts) -> ApiResult<(bool, Vec<String>)> {
    let config = state.network_settings().await?;
    Ok((config.is_behind_proxy, config.local_networks))
}
pub(crate) async fn resolve_request_ip_string(
    state: &Accounts,
    headers: &HeaderMap,
    peer_ip: Option<IpAddr>,
) -> Option<String> {
    let (is_behind_proxy, local_networks) =
        network_settings(state).await.unwrap_or((false, Vec::new()));
    resolve_client_ip_with_networks(headers, peer_ip, is_behind_proxy, &local_networks)
        .map(|ip| ip.to_canonical().to_string())
}

pub(crate) async fn resolve_client_network(
    state: &Accounts,
    headers: &HeaderMap,
    peer_ip: Option<IpAddr>,
) -> (Option<IpAddr>, bool) {
    // Best-effort classification only, never used to authorize a request.
    match network_settings(state).await {
        Ok((proxy, networks)) => {
            let resolved = resolve_client_network_with_networks(headers, peer_ip, proxy, &networks);
            (resolved.ip, resolved.is_lan)
        }
        Err(error) => {
            tracing::warn!(%error, "Using socket peer for diagnostic network context");
            let ip = peer_ip.map(|ip| ip.to_canonical());
            (ip, is_in_local_network(ip, &[]))
        }
    }
}

pub(crate) async fn resolve_client_network_checked(
    state: &Accounts,
    headers: &HeaderMap,
    peer_ip: Option<IpAddr>,
) -> ApiResult<(Option<IpAddr>, bool)> {
    let network = state.network_settings().await?;
    let resolved = resolve_client_network_with_networks(
        headers,
        peer_ip,
        network.is_behind_proxy,
        &network.local_networks,
    );
    if !network.permits_ip(resolved.ip) {
        return Err(ApiError::Forbidden("Remote access is disabled.".into()));
    }
    Ok((resolved.ip, resolved.is_lan))
}

/// Fail-closed effective remote bitrate cap (bps) shared across streaming and
/// `/Items/{Id}/File`. Returns `Ok(None)` for LAN callers or when both user and
/// global limits are known to be unlimited (`0`), and fails closed for WAN
/// callers if the persisted global limit is corrupt or unavailable.
pub(crate) async fn resolve_remote_bitrate_cap(
    accounts: &Accounts,
    permissions: &MediaPermissions,
    headers: &HeaderMap,
    connect_info: Option<&axum::extract::ConnectInfo<std::net::SocketAddr>>,
) -> ApiResult<Option<u64>> {
    let user_limit = permissions.remote_client_bitrate_limit();
    if user_limit == 0 && accounts.cached_remote_client_bitrate_limit().await == Some(0) {
        return Ok(None);
    }
    let peer_ip = connect_info.map(|axum::extract::ConnectInfo(addr)| addr.ip());
    let (_, is_lan) = resolve_client_network_checked(accounts, headers, peer_ip).await?;
    if is_lan {
        return Ok(None);
    }
    let global_limit = accounts.remote_client_bitrate_limit().await?;
    Ok(emby_core::media_info::effective_remote_bitrate_cap(
        user_limit,
        global_limit,
    ))
}

/// Emby treats IPv4-mapped addresses as IPv6 for both built-in and configured ranges.
pub(super) fn is_in_endpoint_network(client_ip: Option<IpAddr>, local_networks: &[String]) -> bool {
    matches_local_networks(client_ip, local_networks, NetworkMatch::SameFamily)
}

/// Direct links use IPv4 LAN rules for mapped clients on dual-stack sockets.
pub(crate) fn is_in_local_network(client_ip: Option<IpAddr>, local_networks: &[String]) -> bool {
    matches_local_networks(
        client_ip.map(|ip| ip.to_canonical()),
        local_networks,
        NetworkMatch::AllowMappedIpv4,
    )
}

#[derive(Clone, Copy)]
enum NetworkMatch {
    SameFamily,
    AllowMappedIpv4,
}

fn matches_local_networks(
    client_ip: Option<IpAddr>,
    local_networks: &[String],
    mode: NetworkMatch,
) -> bool {
    client_ip.is_some_and(|ip| {
        is_local_network_address(ip)
            || local_networks
                .iter()
                .any(|network| ip_matches_network(ip, network, mode))
    })
}

fn is_cgnat_ipv4(ip: std::net::Ipv4Addr) -> bool {
    let octets = ip.octets();
    octets[0] == 100 && (octets[1] & 0b1100_0000) == 64
}

fn is_local_network_address(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            ip.is_private() || ip.is_loopback() || ip.is_link_local() || is_cgnat_ipv4(ip)
        }
        IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local() || ip.is_unicast_link_local(),
    }
}

fn ip_matches_network(ip: IpAddr, configured: &str, mode: NetworkMatch) -> bool {
    let (network, prefix) = configured.split_once('/').unwrap_or((configured, ""));
    let Ok(network) = network.trim().parse::<IpAddr>() else {
        return false;
    };
    // Only direct links compare canonical IPv4 clients with explicitly mapped
    // IPv6 networks. Keep the network's original 128-bit prefix length.
    let ip = match (mode, ip, network) {
        (NetworkMatch::AllowMappedIpv4, IpAddr::V4(ip), IpAddr::V6(net))
            if net.to_ipv4_mapped().is_some() =>
        {
            IpAddr::V6(ip.to_ipv6_mapped())
        }
        _ => ip,
    };
    if prefix.is_empty() {
        return ip == network;
    }
    let Ok(prefix) = prefix.parse::<u32>() else {
        return false;
    };

    // The common prefix can never exceed the address width.
    let common_bits = match (ip, network) {
        (IpAddr::V4(ip), IpAddr::V4(network)) => (ip.to_bits() ^ network.to_bits()).leading_zeros(),
        (IpAddr::V6(ip), IpAddr::V6(network)) => (ip.to_bits() ^ network.to_bits()).leading_zeros(),
        _ => return false,
    };
    prefix <= common_bits
}

pub fn emby_guid_format_error() -> ApiError {
    ApiError::PlainText {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: "Unrecognized Guid format.".into(),
    }
}

pub fn emby_object_ref_error() -> ApiError {
    ApiError::PlainText {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: "Object reference not set to an instance of an object.".into(),
    }
}

/// Parses an optional `UserId` query value with the observable Emby rules.
///
/// An explicit empty value is treated exactly like an omitted one. A nonempty
/// value that is not a GUID reaches Emby's GUID parser and produces its plain
/// text 500 rather than the API validation envelope.
pub fn parse_emby_query_user_id(requested: Option<&str>) -> ApiResult<Option<Uuid>> {
    emby_app::browse::access::parse_emby_query_user_id(requested).map_err(Into::into)
}

/// Parses a required user identifier from an Emby URL path.
pub fn parse_emby_path_user_id(value: &str) -> ApiResult<Uuid> {
    emby_app::browse::access::parse_emby_path_user_id(value).map_err(Into::into)
}

pub fn authorized_item_path_user_id(
    auth: &AuthenticatedUser,
    raw_user_id: &str,
) -> ApiResult<Uuid> {
    emby_app::browse::access::authorized_item_path_user_id(auth, raw_user_id).map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use std::{error::Error, net::AddrParseError};

    #[test]
    fn forwarding_headers_require_proxy_mode_and_use_the_first_client() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            HeaderValue::from_static("203.0.113.9, 10.0.0.1"),
        );
        headers.insert("x-real-ip", HeaderValue::from_static("198.51.100.7"));
        let peer = Some(IpAddr::from([192, 168, 1, 50]));
        assert_eq!(resolve_client_ip(&headers, peer, false), peer);
        assert_eq!(resolve_client_ip(&headers, None, false), None);
        assert_eq!(
            resolve_client_ip(&headers, peer, true),
            Some(IpAddr::from([203, 0, 113, 9]))
        );
    }

    #[test]
    fn forwarded_headers_resist_leftmost_spoofing_and_parse_bracketed_ipv6_ports()
    -> Result<(), AddrParseError> {
        let peer = Some(IpAddr::from([127, 0, 0, 1]));

        // Nginx appends the real remote peer to the right of any client-supplied
        // X-Forwarded-For value. A spoofed loopback/LAN leftmost entry must not
        // override the rightmost public hop.
        let mut spoofed = HeaderMap::new();
        spoofed.insert(
            "x-forwarded-for",
            HeaderValue::from_static("127.0.0.1, 203.0.113.55"),
        );
        assert_eq!(
            resolve_client_ip(&spoofed, peer, true),
            Some(IpAddr::from([203, 0, 113, 55]))
        );

        // Multi-hop local proxies after a spoofed prefix still resolve the real public client.
        let mut multi_hop = HeaderMap::new();
        multi_hop.insert(
            "x-forwarded-for",
            HeaderValue::from_static("192.168.1.9, 203.0.113.55, 10.0.0.1"),
        );
        assert_eq!(
            resolve_client_ip(&multi_hop, peer, true),
            Some(IpAddr::from([203, 0, 113, 55]))
        );

        // Unparseable leftmost token must not fall back to the local proxy peer.
        let mut garbage_prefix = HeaderMap::new();
        garbage_prefix.insert(
            "x-forwarded-for",
            HeaderValue::from_static("unknown, 203.0.113.77"),
        );
        assert_eq!(
            resolve_client_ip(&garbage_prefix, peer, true),
            Some(IpAddr::from([203, 0, 113, 77]))
        );

        // All-LAN chains preserve the leftmost LAN client instead of the inner proxy.
        let mut all_lan = HeaderMap::new();
        all_lan.insert(
            "x-forwarded-for",
            HeaderValue::from_static("192.168.1.25, 10.0.0.1"),
        );
        assert_eq!(
            resolve_client_ip(&all_lan, peer, true),
            Some(IpAddr::from([192, 168, 1, 25]))
        );

        // RFC 7239 Forwarded with bracketed IPv6 + port and leftmost spoofed hop.
        let mut forwarded_v6 = HeaderMap::new();
        forwarded_v6.insert(
            "forwarded",
            HeaderValue::from_static(
                r#"for=127.0.0.1, for="[2001:db8:cafe::17]:4711";proto=https, for=10.0.0.2"#,
            ),
        );
        assert_eq!(
            resolve_client_ip(&forwarded_v6, peer, true),
            Some("2001:db8:cafe::17".parse()?)
        );
        Ok(())
    }

    #[test]
    fn proxy_fallbacks_preserve_header_order_and_address_family() -> Result<(), AddrParseError> {
        let mut headers = HeaderMap::new();
        let peer = Some(IpAddr::from([10, 0, 0, 1]));

        // Fail-closed: an unparseable X-Forwarded-For from a trusted proxy must
        // NOT fall back to the proxy's LAN peer or spoofable X-Client-IP.
        headers.insert("x-forwarded-for", HeaderValue::from_static("unknown"));
        assert_eq!(resolve_client_ip(&headers, peer, true), None);
        assert_eq!(
            resolve_client_network_with_networks(&headers, peer, true, &[]),
            ResolvedClientNetwork {
                ip: None,
                is_lan: false,
            }
        );
        headers.insert("x-client-ip", HeaderValue::from_static("198.51.100.7"));
        assert_eq!(resolve_client_ip(&headers, peer, true), None);

        // When X-Forwarded-For / Forwarded are absent, preserve X-Real-IP > X-Client-IP
        // precedence and IPv4-mapped IPv6 address family.
        headers.remove("x-forwarded-for");
        assert_eq!(
            resolve_client_ip(&headers, peer, true),
            Some(IpAddr::from([198, 51, 100, 7]))
        );
        headers.insert("x-real-ip", HeaderValue::from_static("::ffff:192.168.1.50"));
        assert_eq!(
            resolve_client_ip(&headers, peer, true),
            Some("::ffff:192.168.1.50".parse()?)
        );
        Ok(())
    }

    #[test]
    fn obs_text_and_malformed_forwarding_headers_fail_closed_and_preserve_proxy_hops()
    -> Result<(), Box<dyn Error>> {
        let peer = Some(IpAddr::from([127, 0, 0, 1]));

        // Non-ASCII obs-text byte in leftmost client-supplied token must NOT discard
        // the proxy-appended right-hand public IP.
        let mut xff_obs = HeaderMap::new();
        xff_obs.insert(
            "x-forwarded-for",
            HeaderValue::from_bytes(b"\x80, 203.0.113.5")?,
        );
        assert_eq!(
            resolve_client_network_with_networks(&xff_obs, peer, true, &[]),
            ResolvedClientNetwork {
                ip: Some(IpAddr::from([203, 0, 113, 5])),
                is_lan: false,
            }
        );

        // Non-ASCII-only X-Forwarded-For plus spoofed X-Client-IP must fail closed as non-LAN.
        let mut xff_spoof = HeaderMap::new();
        xff_spoof.insert("x-forwarded-for", HeaderValue::from_bytes(b"\x80")?);
        xff_spoof.insert("x-client-ip", HeaderValue::from_static("127.0.0.1"));
        assert_eq!(
            resolve_client_network_with_networks(&xff_spoof, peer, true, &[]),
            ResolvedClientNetwork {
                ip: None,
                is_lan: false,
            }
        );

        // RFC 7239 Forwarded with non-ASCII obs-text in left element preserves right-hand WAN IP.
        let mut fwd_obs = HeaderMap::new();
        fwd_obs.insert(
            "forwarded",
            HeaderValue::from_bytes(b"for=\"\x80\", for=198.51.100.7")?,
        );
        assert_eq!(
            resolve_client_network_with_networks(&fwd_obs, peer, true, &[]),
            ResolvedClientNetwork {
                ip: Some(IpAddr::from([198, 51, 100, 7])),
                is_lan: false,
            }
        );

        // Malformed Forwarded header alone fails closed instead of falling through to X-Client-IP.
        let mut fwd_spoof = HeaderMap::new();
        fwd_spoof.insert("forwarded", HeaderValue::from_bytes(b"for=\"\x80\"")?);
        fwd_spoof.insert("x-client-ip", HeaderValue::from_static("127.0.0.1"));
        assert_eq!(
            resolve_client_network_with_networks(&fwd_spoof, peer, true, &[]),
            ResolvedClientNetwork {
                ip: None,
                is_lan: false,
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn admin_user_extractor_rejects_non_admin_before_reading_body()
    -> Result<(), Box<dyn Error>> {
        use axum::{
            Router,
            body::{Body, Bytes},
            extract::DefaultBodyLimit,
            http::Request,
            routing::post,
        };
        use tower::ServiceExt;

        async fn upload(_admin: AdminUser, body: Bytes) -> StatusCode {
            let _ = body;
            StatusCode::OK
        }

        let app = Router::new()
            .route("/upload", post(upload))
            .layer(DefaultBodyLimit::max(4));

        let non_admin = AuthenticatedUser {
            user_id: Uuid::new_v4(),
            user_name: Some("viewer".into()),
            is_admin: false,
            is_api_key: false,
            device_id: "dev".into(),
            client_name: None,
            token: "tok".into(),
            session_id: "sid".into(),
        };
        // Body exceeds DefaultBodyLimit (100 > 4); if `Bytes` ran first it would return 413.
        let mut req = Request::post("/upload").body(Body::from(vec![b'x'; 100]))?;
        req.extensions_mut().insert(non_admin.clone());
        let resp = app.clone().oneshot(req).await?;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);

        // Missing auth extension rejects with 401 before buffering body.
        let unauth = Request::post("/upload").body(Body::from(vec![b'x'; 100]))?;
        assert_eq!(
            app.clone().oneshot(unauth).await?.status(),
            StatusCode::UNAUTHORIZED
        );

        // Admin passes `AdminUser`, then `Bytes` enforces body limit (413 for 100 bytes, 200 for 4 bytes).
        let admin = AuthenticatedUser {
            is_admin: true,
            ..non_admin
        };
        let mut admin_big = Request::post("/upload").body(Body::from(vec![b'x'; 100]))?;
        admin_big.extensions_mut().insert(admin.clone());
        assert_eq!(
            app.clone().oneshot(admin_big).await?.status(),
            StatusCode::PAYLOAD_TOO_LARGE
        );
        let mut admin_small = Request::post("/upload").body(Body::from(vec![b'x'; 4]))?;
        admin_small.extensions_mut().insert(admin);
        assert_eq!(app.oneshot(admin_small).await?.status(), StatusCode::OK);
        Ok(())
    }

    #[tokio::test]
    async fn require_admin_layer_rejects_before_json_parsing_and_body_buffering()
    -> Result<(), Box<dyn Error>> {
        use axum::{
            Json, Router,
            body::Body,
            extract::DefaultBodyLimit,
            http::{Request, header},
            middleware::from_fn,
            routing::post,
        };
        use tower::ServiceExt;

        async fn mutate(Json(_body): Json<serde_json::Value>) -> StatusCode {
            StatusCode::NO_CONTENT
        }

        let app = Router::new()
            .route("/admin", post(mutate))
            .route_layer(from_fn(require_admin_layer))
            .layer(DefaultBodyLimit::max(4));

        let non_admin = AuthenticatedUser {
            user_id: Uuid::new_v4(),
            user_name: Some("viewer".into()),
            is_admin: false,
            is_api_key: false,
            device_id: "dev".into(),
            client_name: None,
            token: "tok".into(),
            session_id: "sid".into(),
        };
        let mut req = Request::post("/admin")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{"))?;
        req.extensions_mut().insert(non_admin.clone());
        assert_eq!(
            app.clone().oneshot(req).await?.status(),
            StatusCode::FORBIDDEN
        );

        let unauth = Request::post("/admin")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{"))?;
        assert_eq!(
            app.clone().oneshot(unauth).await?.status(),
            StatusCode::UNAUTHORIZED
        );

        let mut admin_req = Request::post("/admin")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))?;
        admin_req.extensions_mut().insert(AuthenticatedUser {
            is_admin: true,
            ..non_admin
        });
        assert_eq!(
            app.oneshot(admin_req).await?.status(),
            StatusCode::NO_CONTENT
        );
        Ok(())
    }

    #[test]
    fn mapped_ipv4_peers_use_ipv4_lan_and_cidr_rules() -> Result<(), Box<dyn std::error::Error>> {
        let headers = HeaderMap::new();
        let lan = Some("::ffff:192.168.1.50".parse()?);
        let wan = Some("::ffff:203.0.113.9".parse()?);
        assert_eq!(resolve_client_ip(&headers, lan, false), lan);
        assert!(is_in_local_network(lan, &[]));
        assert!(!is_in_local_network(wan, &[]));
        assert!(!is_in_local_network(wan, &["::/0".into()]));
        assert!(!is_in_local_network(None, &[]));

        let settings = std::collections::HashMap::from([
            ("local_network_addresses".into(), " 198.51.100.7 ".into()),
            ("local_network_subnets".into(), "203.0.113.0/24, ::1".into()),
        ]);
        let networks = ClientNetworkConfig::from_settings(&settings)?.local_networks;
        assert_eq!(networks, ["198.51.100.7", "203.0.113.0/24", "::1"]);
        let trailing_empty = std::collections::HashMap::from([(
            "local_network_addresses".into(),
            " 198.51.100.7, ".into(),
        )]);
        assert!(ClientNetworkConfig::from_settings(&trailing_empty).is_err());
        assert!(is_in_local_network(wan, &networks));
        assert!(is_in_local_network(wan, &["::ffff:203.0.113.0/120".into()]));
        assert!(is_in_local_network(wan, &["::ffff:203.0.113.9".into()]));
        Ok(())
    }

    #[tokio::test]
    async fn resolve_client_network_canonicalizes_peers() -> Result<(), Box<dyn Error>> {
        use emby_app::runtime::ServiceFactory;
        use emby_core::config::AppConfig;

        let config = AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 1,
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: "ffmpeg".into(),
            ffprobe_path: "ffprobe".into(),
            transcode_dir: std::env::temp_dir(),
            cache_dir: std::env::temp_dir(),
            config_dir: std::env::temp_dir(),
            data_dir: std::env::temp_dir(),
            server_id: "client-network-test".into(),
            web_dir: None,
        };
        let app = ServiceFactory::isolated(config).unwrap();
        app.db.close().await;
        let state = app;
        let headers = HeaderMap::new();
        for (peer, canonical, is_lan) in [
            ("::ffff:192.168.1.50", "192.168.1.50", true),
            ("::ffff:203.0.113.9", "203.0.113.9", false),
        ] {
            assert_eq!(
                resolve_client_network(&state.accounts(), &headers, Some(peer.parse()?)).await,
                (Some(canonical.parse()?), is_lan)
            );
        }
        Ok(())
    }

    #[test]
    fn configured_networks_support_exact_and_cidr_addresses() -> Result<(), AddrParseError> {
        let v4 = "192.168.50.10".parse()?;
        let other_subnet = "192.168.51.10".parse()?;
        let v6 = "2001:db8::1".parse()?;
        let matches = |ip, network| ip_matches_network(ip, network, NetworkMatch::SameFamily);
        assert!(matches(v4, "192.168.50.10"));
        assert!(matches(v4, "192.168.50.0/24"));
        assert!(!matches(other_subnet, "192.168.50.0/24"));
        assert!(matches(v6, "2001:db8::/64"));
        assert!(matches(v4, "0.0.0.0/0"));
        assert!(matches(v6, "::/0"));
        assert!(!matches(v4, "::/0"));
        assert!(!matches(v4, "192.168.50.10/33"));
        assert!(!matches(v6, "2001:db8::1/129"));
        Ok(())
    }

    #[test]
    fn query_user_id_matches_emby_empty_and_invalid_value_rules() {
        assert_eq!(parse_emby_query_user_id(None).unwrap(), None);
        assert_eq!(parse_emby_query_user_id(Some("")).unwrap(), None);
        assert_eq!(
            parse_emby_query_user_id(Some("0e2a5770617b4ba2ae981f2462c14076")).unwrap(),
            Some(Uuid::parse_str("0e2a5770-617b-4ba2-ae98-1f2462c14076").unwrap())
        );

        match parse_emby_query_user_id(Some("not-an-id")).unwrap_err() {
            ApiError::PlainText { status, message } => {
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
                assert_eq!(message, "Unrecognized Guid format.");
            }
            error => panic!("expected Emby GUID error, got {error:?}"),
        }
    }

    #[test]
    fn path_user_id_matches_emby_invalid_value_rule() {
        match parse_emby_path_user_id("not-an-id").unwrap_err() {
            ApiError::PlainText { status, message } => {
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
                assert_eq!(message, "Unrecognized Guid format.");
            }
            error => panic!("expected Emby GUID error, got {error:?}"),
        }
    }

    #[test]
    fn item_paths_allow_the_owner_or_an_admin_after_parsing() -> ApiResult<()> {
        let mut auth = AuthenticatedUser {
            user_id: Uuid::new_v4(),
            user_name: None,
            is_admin: false,
            is_api_key: false,
            device_id: String::new(),
            client_name: None,
            token: String::new(),
            session_id: String::new(),
        };
        let own = auth.user_id.simple().to_string();
        let other = Uuid::new_v4();
        let path = other.to_string();
        assert_eq!(authorized_item_path_user_id(&auth, &own)?, auth.user_id);
        assert!(matches!(
            authorized_item_path_user_id(&auth, "invalid"),
            Err(ApiError::PlainText { .. })
        ));
        assert!(matches!(
            authorized_item_path_user_id(&auth, &path),
            Err(ApiError::Forbidden(message)) if message == "Cannot access another user's items"
        ));
        assert!(matches!(
            require_admin(&auth),
            Err(ApiError::Forbidden(message)) if message == "Admin access required"
        ));
        auth.is_admin = true;
        require_admin(&auth)?;
        assert_eq!(authorized_item_path_user_id(&auth, &path)?, other);
        Ok(())
    }

    #[test]
    fn cgnat_and_trusted_proxy_networks_control_forwarded_header_trust()
    -> Result<(), AddrParseError> {
        // RFC 6598 CGNAT (100.64.0.0/10, e.g. Tailscale / Carrier NAT) is local.
        assert!(is_in_local_network(Some("100.64.0.1".parse()?), &[]));
        assert!(is_in_local_network(Some("100.127.255.254".parse()?), &[]));
        assert!(is_in_local_network(
            Some("::ffff:100.100.42.9".parse()?),
            &[]
        ));
        assert!(!is_in_local_network(Some("100.63.255.255".parse()?), &[]));
        assert!(!is_in_local_network(Some("100.128.0.0".parse()?), &[]));

        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            HeaderValue::from_static("127.0.0.1, 198.51.100.44, 203.0.113.5"),
        );

        // Untrusted WAN socket peer must NOT spoof X-Forwarded-For even when IsBehindProxy=true.
        let untrusted_wan_peer = Some("198.51.100.99".parse()?);
        assert_eq!(
            resolve_client_ip_with_networks(&headers, untrusted_wan_peer, true, &[]),
            untrusted_wan_peer
        );

        // In-process callers (`peer_ip == None`) and Tailscale/CGNAT peers remain trusted proxies.
        assert_eq!(
            resolve_client_ip_with_networks(&headers, None, true, &[]),
            Some("203.0.113.5".parse()?)
        );
        assert_eq!(
            resolve_client_ip_with_networks(&headers, Some("100.64.0.2".parse()?), true, &[]),
            Some("203.0.113.5".parse()?)
        );

        // Configured `local_networks` both authorize proxy peers and skip right-hand proxy hops.
        let trusted_proxy_nets = vec!["203.0.113.0/24".to_string()];
        assert_eq!(
            resolve_client_ip_with_networks(
                &headers,
                Some("203.0.113.10".parse()?),
                true,
                &trusted_proxy_nets,
            ),
            Some("198.51.100.44".parse()?)
        );
        Ok(())
    }
}
