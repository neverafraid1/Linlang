//! Validated read-only outbound HTTP transport, DNS policy enforcement,
//! redirect hop checking, and bounded response streaming.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use crate::error::{MetadataError, ProviderResult};
use emby_core::concurrency::until_cancelled;
use emby_core::outbound::OutboundPolicy;
use reqwest::header::{HeaderMap, HeaderName, LOCATION};
use reqwest::{Client, Method, Response, StatusCode};
use tokio::sync::watch;

pub const MAX_ARTWORK_REDIRECTS: usize = 5;
pub(super) const DNS_POLICY_BLOCKED_MSG: &str = "DNS resolution targeted a non-public IP address";

/// Typed error attached to DNS and hostname policy rejections so transport
/// layers can distinguish SSRF/policy blocks from upstream network failures.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct DisallowedOutboundAddressError(pub String);

pub fn find_disallowed_outbound_address_error<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a DisallowedOutboundAddressError> {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(err) = current {
        if let Some(found) = err.downcast_ref::<DisallowedOutboundAddressError>() {
            return Some(found);
        }
        if let Some(io_err) = err.downcast_ref::<std::io::Error>()
            && let Some(inner) = io_err.get_ref()
            && let Some(found) = inner.downcast_ref::<DisallowedOutboundAddressError>()
        {
            return Some(found);
        }
        current = err.source();
    }
    None
}

fn strip_ipv6_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
}

pub fn validate_outbound_hostname(
    bare_host: &str,
    policy: OutboundPolicy,
) -> Result<(), DisallowedOutboundAddressError> {
    let synthetic_url = if bare_host.contains(':') {
        format!("http://[{bare_host}]/")
    } else {
        format!("http://{bare_host}/")
    };
    emby_core::outbound::validate_outbound_http_url(&synthetic_url, policy).map_err(|_| {
        DisallowedOutboundAddressError(
            "Outbound URL resolves to a private or reserved address".into(),
        )
    })?;
    Ok(())
}

/// Filter resolved socket addresses against `policy`, failing closed when the
/// resolution is empty or contains any non-allowed IP address.
pub fn filter_resolved_outbound_addrs(
    addrs: impl IntoIterator<Item = SocketAddr>,
    policy: OutboundPolicy,
) -> std::io::Result<Vec<SocketAddr>> {
    let mut allowed = Vec::new();
    for addr in addrs {
        if !emby_core::outbound::is_allowed_outbound_ip(addr.ip(), policy) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                DisallowedOutboundAddressError(DNS_POLICY_BLOCKED_MSG.into()),
            ));
        }
        allowed.push(addr);
    }
    if allowed.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AddrNotAvailable,
            DisallowedOutboundAddressError("DNS resolution returned no addresses".into()),
        ));
    }
    Ok(allowed)
}

/// Validate a hostname (or literal IP) against `policy` before performing any
/// DNS query, then resolve and validate all returned socket addresses.
pub async fn resolve_and_validate_outbound_host(
    host: &str,
    policy: OutboundPolicy,
) -> std::io::Result<Vec<SocketAddr>> {
    let bare_host = strip_ipv6_brackets(host);
    validate_outbound_hostname(bare_host, policy)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::PermissionDenied, err))?;
    if let Ok(ip) = bare_host.parse::<IpAddr>() {
        return filter_resolved_outbound_addrs([SocketAddr::new(ip, 0)], policy);
    }
    let resolved = tokio::net::lookup_host((bare_host, 0)).await?;
    filter_resolved_outbound_addrs(resolved, policy)
}

/// `reqwest` DNS resolver that validates both the target hostname and every
/// resolved socket address against an [`OutboundPolicy`], preventing DNS
/// rebinding TOCTOU between URL validation and TCP connection establishment.
#[derive(Debug, Clone, Copy)]
pub struct ValidatingDnsResolver {
    policy: OutboundPolicy,
}

impl ValidatingDnsResolver {
    pub const fn new(policy: OutboundPolicy) -> Self {
        Self { policy }
    }

    pub const fn public_only() -> Self {
        Self::new(OutboundPolicy::PublicOnly)
    }

    pub const fn policy(&self) -> OutboundPolicy {
        self.policy
    }
}

impl Default for ValidatingDnsResolver {
    fn default() -> Self {
        Self::public_only()
    }
}

impl reqwest::dns::Resolve for ValidatingDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        let policy = self.policy;
        Box::pin(async move {
            let allowed = resolve_and_validate_outbound_host(&host, policy).await?;
            let addrs: reqwest::dns::Addrs = Box::new(allowed.into_iter());
            Ok(addrs)
        })
    }
}

/// Configure a [`reqwest::ClientBuilder`] for manual-redirect outbound fetching.
/// Disables automatic redirect following (`Policy::none()`) and, in direct mode
/// (`!has_proxy`), disables ambient environment proxies and installs a
/// [`ValidatingDnsResolver`] enforcing `policy`.
pub fn configure_outbound_client_builder(
    mut builder: reqwest::ClientBuilder,
    has_proxy: bool,
    timeout: Duration,
    policy: OutboundPolicy,
) -> reqwest::ClientBuilder {
    builder = builder
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none());
    if !has_proxy {
        let resolver: Arc<dyn reqwest::dns::Resolve> = Arc::new(ValidatingDnsResolver::new(policy));
        builder = builder.no_proxy().dns_resolver(resolver);
    }
    builder
}

// A connect error may indicate a certificate or configuration failure.
// Inspect the transport cause instead of retrying all connect failures.
pub(super) fn transient_transport(error: &reqwest::Error) -> bool {
    let mut cause = std::error::Error::source(error);
    while let Some(source) = cause {
        if let Some(io) = source.downcast_ref::<std::io::Error>()
            && crate::error::is_transient_io(io.kind())
        {
            return true;
        }
        cause = source.source();
    }
    false
}

pub(super) fn is_dns_policy_rejection(error: &reqwest::Error) -> bool {
    if find_disallowed_outbound_address_error(error).is_some() {
        return true;
    }
    let mut cause = std::error::Error::source(error);
    while let Some(source) = cause {
        if let Some(io) = source.downcast_ref::<std::io::Error>()
            && io.kind() == std::io::ErrorKind::PermissionDenied
            && io.to_string().contains(DNS_POLICY_BLOCKED_MSG)
        {
            return true;
        }
        cause = source.source();
    }
    false
}

/// Structured transport error classification for read-only outbound requests
/// and bounded response body reads.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OutboundHttpError {
    /// Invalid HTTP method, malformed URL, disallowed host/IP/DNS target,
    /// malformed redirect URL, or redirect hop limit exceeded.
    #[error("{0}")]
    Validation(String),
    /// Redirect response omitted a valid non-empty `Location` header.
    #[error("{0}")]
    InvalidRedirectLocation(String),
    /// Request send or response body stream timed out.
    #[error("{0}")]
    Timeout(String),
    /// Upstream TCP/TLS connection establishment failed.
    #[error("{message}")]
    Connect { message: String, transient: bool },
    /// Upstream HTTP transport or body stream failed after connection.
    #[error("{message}")]
    Transport { message: String, transient: bool },
    /// Response body exceeded the configured `max_bytes` limit.
    #[error("{message}")]
    ResponseTooLarge { max_bytes: usize, message: String },
    /// Cancelled by a cooperative cancellation receiver.
    #[error("{0}")]
    Cancelled(String),
}

impl OutboundHttpError {
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Timeout(_) => true,
            Self::Connect { transient, .. } | Self::Transport { transient, .. } => *transient,
            Self::Validation(_)
            | Self::InvalidRedirectLocation(_)
            | Self::ResponseTooLarge { .. }
            | Self::Cancelled(_) => false,
        }
    }

    pub fn into_metadata_error(self, provider_name: &str) -> MetadataError {
        match self {
            Self::Validation(msg) => MetadataError::ValidationError(msg),
            Self::InvalidRedirectLocation(msg) => MetadataError::BadGateway(msg),
            Self::Timeout(_) => MetadataError::GatewayTimeout(format!(
                "请求 {provider_name} 超时，请检查网络或代理设置"
            )),
            Self::Connect { transient, .. } => {
                let message = format!("无法连接 {provider_name}，请检查网络或代理设置");
                if transient {
                    MetadataError::TransientGateway(message)
                } else {
                    MetadataError::BadGateway(message)
                }
            }
            Self::Transport { transient, .. } => {
                let message = format!("读取 {provider_name} 响应数据中断，请稍后重试");
                if transient {
                    MetadataError::TransientGateway(message)
                } else {
                    MetadataError::BadGateway(message)
                }
            }
            Self::ResponseTooLarge { message, .. } => MetadataError::ValidationError(message),
            Self::Cancelled(_) => MetadataError::Cancelled(format!("{provider_name} 请求已取消")),
        }
    }
}

pub fn validate_outbound_url(
    raw: &str,
    policy: OutboundPolicy,
) -> Result<reqwest::Url, OutboundHttpError> {
    let validated =
        emby_core::outbound::validate_outbound_http_url(raw, policy).map_err(|reason| {
            OutboundHttpError::Validation(format!("Invalid outbound URL: {reason}"))
        })?;
    reqwest::Url::parse(validated.as_str())
        .map_err(|_| OutboundHttpError::Validation("Invalid outbound URL".into()))
}

fn is_followable_redirect(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    )
}

fn is_sensitive_redirect_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "authorization"
            | "proxy-authorization"
            | "cookie"
            | "x-api-key"
            | "x-emby-token"
            | "x-mediabrowser-token"
            | "api-key"
            | "apikey"
    )
}

fn strip_sensitive_headers_on_origin_change(
    headers: &mut HeaderMap,
    from: &reqwest::Url,
    to: &reqwest::Url,
) {
    if from.origin() == to.origin() {
        return;
    }
    let to_remove: Vec<_> = headers
        .keys()
        .filter(|name| is_sensitive_redirect_header(name))
        .cloned()
        .collect();
    for name in to_remove {
        headers.remove(&name);
    }
}

fn classify_outbound_send_error(label: &str, error: reqwest::Error) -> OutboundHttpError {
    if let Some(disallowed) = find_disallowed_outbound_address_error(&error) {
        return OutboundHttpError::Validation(disallowed.0.clone());
    }
    let blocked_dns = is_dns_policy_rejection(&error);
    let is_timeout = error.is_timeout();
    let is_connect = error.is_connect();
    let transient = transient_transport(&error);
    tracing::warn!(
        target = label,
        error = %error.without_url(),
        "Outbound HTTP request failed"
    );
    if blocked_dns {
        OutboundHttpError::Validation(format!("{label} 目标地址解析到不允许的内网或保留 IP"))
    } else if is_timeout {
        OutboundHttpError::Timeout(format!("请求 {label} 超时"))
    } else if is_connect {
        OutboundHttpError::Connect {
            message: format!("无法连接 {label}"),
            transient,
        }
    } else {
        OutboundHttpError::Transport {
            message: format!("{label} 传输失败"),
            transient,
        }
    }
}

fn classify_outbound_body_error(label: &str, error: reqwest::Error) -> OutboundHttpError {
    if let Some(disallowed) = find_disallowed_outbound_address_error(&error) {
        return OutboundHttpError::Validation(disallowed.0.clone());
    }
    let is_timeout = error.is_timeout();
    let transient = transient_transport(&error) || error.is_body();
    tracing::warn!(
        target = label,
        error = %error.without_url(),
        "Outbound HTTP response body read failed"
    );
    if is_timeout {
        OutboundHttpError::Timeout(format!("读取 {label} 响应超时"))
    } else {
        OutboundHttpError::Transport {
            message: format!("读取 {label} 响应数据中断"),
            transient,
        }
    }
}

/// Send a read-only (`GET` or `HEAD`) HTTP request while manually validating
/// every redirect hop against `policy` (up to `max_redirects`) and stripping
/// sensitive headers whenever the origin changes.
pub async fn send_readonly_outbound_request(
    client: &Client,
    method: Method,
    initial_url: &str,
    mut headers: HeaderMap,
    policy: OutboundPolicy,
    max_redirects: usize,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> Result<Response, OutboundHttpError> {
    if !matches!(method, Method::GET | Method::HEAD) {
        return Err(OutboundHttpError::Validation(format!(
            "Unsupported outbound method {method}: only GET and HEAD are allowed"
        )));
    }
    if cancel_rx.is_some_and(|rx| *rx.borrow()) {
        return Err(OutboundHttpError::Cancelled(
            "Outbound HTTP request cancelled".into(),
        ));
    }
    let mut current = validate_outbound_url(initial_url, policy)?;
    for hop in 0..=max_redirects {
        let mut request = client.request(method.clone(), current.clone());
        if !headers.is_empty() {
            request = request.headers(headers.clone());
        }
        let sent = until_cancelled(cancel_rx, request.send())
            .await
            .ok_or_else(|| {
                OutboundHttpError::Cancelled("Outbound HTTP request cancelled".into())
            })?;
        let response = sent.map_err(|err| classify_outbound_send_error("Outbound", err))?;
        if !is_followable_redirect(response.status()) {
            return Ok(response);
        }
        if hop == max_redirects {
            return Err(OutboundHttpError::Validation(format!(
                "Outbound request exceeded maximum redirects ({max_redirects})"
            )));
        }
        let location = response
            .headers()
            .get(LOCATION)
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                OutboundHttpError::InvalidRedirectLocation(
                    "Outbound redirect response is missing a valid Location header".into(),
                )
            })?;
        let resolved = current.join(location).map_err(|_| {
            OutboundHttpError::Validation("Outbound redirect target URL is invalid".into())
        })?;
        let next = validate_outbound_url(resolved.as_str(), policy)?;
        strip_sensitive_headers_on_origin_change(&mut headers, &current, &next);
        current = next;
    }
    Err(OutboundHttpError::Validation(format!(
        "Outbound request exceeded maximum redirects ({max_redirects})"
    )))
}

/// Stream an HTTP response body into memory while enforcing a hard `max_bytes`
/// limit against both declared `Content-Length` and chunked transfer payloads.
pub async fn read_outbound_bytes(
    mut response: Response,
    max_bytes: usize,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> Result<Vec<u8>, OutboundHttpError> {
    if response
        .content_length()
        .is_some_and(|declared| declared > max_bytes as u64)
    {
        return Err(OutboundHttpError::ResponseTooLarge {
            max_bytes,
            message: format!("Remote response exceeds the {max_bytes}-byte limit"),
        });
    }
    let capacity = response
        .content_length()
        .and_then(|n| usize::try_from(n).ok())
        .map_or(0, |n| n.min(max_bytes).min(64 * 1024));
    let mut bytes = Vec::with_capacity(capacity);
    loop {
        let next = until_cancelled(cancel_rx, response.chunk())
            .await
            .ok_or_else(|| {
                OutboundHttpError::Cancelled("Outbound response body read cancelled".into())
            })?;
        let Some(chunk) = next.map_err(|error| classify_outbound_body_error("Outbound", error))?
        else {
            break;
        };
        if bytes
            .len()
            .checked_add(chunk.len())
            .is_none_or(|total| total > max_bytes)
        {
            return Err(OutboundHttpError::ResponseTooLarge {
                max_bytes,
                message: format!("Remote response exceeds the {max_bytes}-byte limit"),
            });
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// Stream an HTTP response body into memory while enforcing a hard byte limit
/// and mapping failures to [`MetadataError`].
pub async fn read_bounded_bytes(
    provider_name: &str,
    response: Response,
    max_bytes: usize,
    cancel_rx: Option<&watch::Receiver<bool>>,
    too_large_error: impl FnOnce(usize) -> MetadataError,
) -> ProviderResult<Vec<u8>> {
    match read_outbound_bytes(response, max_bytes, cancel_rx).await {
        Ok(bytes) => Ok(bytes),
        Err(OutboundHttpError::ResponseTooLarge { max_bytes, .. }) => {
            Err(too_large_error(max_bytes))
        }
        Err(other) => Err(other.into_metadata_error(provider_name)),
    }
}
