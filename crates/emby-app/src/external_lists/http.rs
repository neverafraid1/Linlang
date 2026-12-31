use super::*;

// ── Outbound SSRF Guard, Atomic Proxy Snapshot & Secret Redaction ─────────────

pub fn is_public_ipv4(address: Ipv4Addr) -> bool {
    emby_core::outbound::is_public_ip(IpAddr::V4(address))
}

pub fn is_public_ipv6(address: Ipv6Addr) -> bool {
    emby_core::outbound::is_public_ip(IpAddr::V6(address))
}

#[derive(Debug)]
pub(super) struct DisallowedExternalListAddressError(String);

impl std::fmt::Display for DisallowedExternalListAddressError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DisallowedExternalListAddressError {}

#[derive(Debug)]
struct TransientExternalListDnsError(String);

impl std::fmt::Display for TransientExternalListDnsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for TransientExternalListDnsError {}

fn find_transient_dns_error<'a>(
    mut err: &'a (dyn std::error::Error + 'static),
) -> Option<&'a TransientExternalListDnsError> {
    loop {
        if let Some(found) = err.downcast_ref::<TransientExternalListDnsError>() {
            return Some(found);
        }
        err = err.source()?;
    }
}

fn has_unreachable_network_cause(mut err: &(dyn std::error::Error + 'static)) -> bool {
    loop {
        if let Some(io_err) = err.downcast_ref::<std::io::Error>()
            && matches!(
                io_err.kind(),
                std::io::ErrorKind::HostUnreachable | std::io::ErrorKind::NetworkUnreachable
            )
        {
            return true;
        }
        let Some(next) = err.source() else {
            return false;
        };
        err = next;
    }
}

pub(super) fn find_disallowed_address_error<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a DisallowedExternalListAddressError> {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(err) = current {
        if let Some(found) = err.downcast_ref::<DisallowedExternalListAddressError>() {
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

pub(super) fn validate_resolved_addrs(
    addrs: impl IntoIterator<Item = SocketAddr>,
) -> Result<Vec<SocketAddr>, DisallowedExternalListAddressError> {
    let mut validated = Vec::new();
    for addr in addrs {
        if !emby_core::outbound::is_public_ip(addr.ip()) {
            return Err(DisallowedExternalListAddressError(
                "外部榜单地址解析为私有或保留网段，已拒绝访问".into(),
            ));
        }
        validated.push(addr);
    }
    if validated.is_empty() {
        return Err(DisallowedExternalListAddressError(
            "外部榜单主机未解析出任何可用地址".into(),
        ));
    }
    Ok(validated)
}

fn dns_failure(error: std::io::Error) -> Box<dyn std::error::Error + Send + Sync> {
    use std::io::ErrorKind;
    // getaddrinfo may erase the EAI code. Never infer retryability from localized text.
    #[cfg(target_os = "linux")]
    let temporary_gai = matches!(
        error.raw_os_error(),
        Some(libc::EAI_AGAIN | libc::EAI_MEMORY)
    );
    #[cfg(not(target_os = "linux"))]
    let temporary_gai = false;
    if temporary_gai
        || matches!(
            error.kind(),
            ErrorKind::TimedOut
                | ErrorKind::Interrupted
                | ErrorKind::WouldBlock
                | ErrorKind::ConnectionReset
                | ErrorKind::NetworkUnreachable
                | ErrorKind::HostUnreachable
                | ErrorKind::OutOfMemory
        )
    {
        Box::new(TransientExternalListDnsError(error.to_string()))
    } else {
        Box::new(DisallowedExternalListAddressError(format!(
            "外部榜单主机解析失败: {error}"
        )))
    }
}

pub(super) fn transient_provider_message(message: &str) -> bool {
    matches!(
        message.trim().to_ascii_lowercase().as_str(),
        "rate limit exceeded"
            | "too many requests"
            | "temporarily unavailable"
            | "service temporarily unavailable"
            | "server busy"
            | "source unavailable"
    )
}

pub(super) async fn resolve_and_validate_host(
    host: &str,
) -> Result<Vec<SocketAddr>, Box<dyn std::error::Error + Send + Sync>> {
    let bare_host = strip_ipv6_brackets(host);
    let synthetic_url = if bare_host.contains(':') {
        format!("http://[{bare_host}]/")
    } else {
        format!("http://{bare_host}/")
    };
    emby_core::outbound::validate_public_http_url(&synthetic_url).map_err(|_| {
        Box::new(DisallowedExternalListAddressError(
            "外部榜单地址指向本机、内网或保留地址，已拒绝访问".into(),
        )) as Box<dyn std::error::Error + Send + Sync>
    })?;
    if let Ok(ip) = bare_host.parse::<IpAddr>() {
        return validate_resolved_addrs([SocketAddr::new(ip, 0)])
            .map_err(|err| Box::new(err) as Box<dyn std::error::Error + Send + Sync>);
    }
    let resolved = tokio::net::lookup_host((bare_host, 0))
        .await
        .map_err(dns_failure)?;
    validate_resolved_addrs(resolved)
        .map_err(|err| Box::new(err) as Box<dyn std::error::Error + Send + Sync>)
}

struct ExternalListValidatingDnsResolver;

impl reqwest::dns::Resolve for ExternalListValidatingDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let validated = resolve_and_validate_host(&host).await?;
            let addrs: reqwest::dns::Addrs = Box::new(validated.into_iter());
            Ok(addrs)
        })
    }
}

pub(super) fn validate_outbound_url_syntax(
    url: &reqwest::Url,
) -> Result<(String, u16, bool), String> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err("外部榜单地址仅支持 http 或 https 协议".into());
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("外部榜单地址不允许包含认证凭据".into());
    }
    let port = url
        .port_or_known_default()
        .ok_or_else(|| "外部榜单地址缺少有效端口".to_string())?;
    let host = url
        .host_str()
        .ok_or_else(|| "外部榜单地址缺少主机名".to_string())?;
    emby_core::outbound::validate_public_http_url(url.as_str()).map_err(|reason| {
        if reason.contains("IP") {
            "外部榜单地址解析为私有或保留网段，已拒绝访问".to_string()
        } else {
            "外部榜单地址指向本机或内网保留域名，已拒绝访问".to_string()
        }
    })?;
    let bare_host = strip_ipv6_brackets(host);
    let is_literal_ip = bare_host.parse::<IpAddr>().is_ok();
    Ok((bare_host.to_owned(), port, is_literal_ip))
}

/// Validate an outbound external-list URL against SSRF (scheme, embedded
/// credentials, local/metadata hostnames, and non-public literal IPv4/IPv6).
///
/// In direct mode (`!has_proxy`), `ExternalListValidatingDnsResolver` performs
/// the single authoritative DNS lookup at connect time and returns only
/// validated `SocketAddr`s, eliminating DNS-rebinding TOCTOU between check and
/// connect. In explicit proxy mode (`has_proxy`), domain DNS happens on the
/// proxy side while syntax, host, and literal IP checks remain enforced here.
pub async fn validate_outbound_url(url: &reqwest::Url, _has_proxy: bool) -> AppResult<()> {
    let _ = validate_outbound_url_syntax(url).map_err(AppError::ValidationError)?;
    Ok(())
}

#[cfg(test)]
pub(super) fn is_official_tmdb_api_host(url: &reqwest::Url) -> bool {
    url.host_str()
        .map(|h| h.trim_end_matches('.'))
        .is_some_and(|h| h.eq_ignore_ascii_case(OFFICIAL_TMDB_API_HOST))
}

fn normalized_url_host(url: &reqwest::Url) -> Option<String> {
    url.host_str()
        .map(|host| host.trim_end_matches('.').to_ascii_lowercase())
}

fn url_matches_pinned_origin(url: &reqwest::Url, pinned: &reqwest::Url) -> bool {
    url.scheme() == pinned.scheme()
        && url.port_or_known_default() == pinned.port_or_known_default()
        && match (normalized_url_host(url), normalized_url_host(pinned)) {
            (Some(actual), Some(expected)) => actual == expected,
            _ => false,
        }
}

pub(super) fn parse_pinned_tmdb_base_url(
    tmdb_api_base_override: Option<&str>,
) -> AppResult<reqwest::Url> {
    let raw_base = resolve_tmdb_api_base(tmdb_api_base_override);
    let parsed = reqwest::Url::parse(&raw_base)
        .map_err(|_| AppError::ValidationError("TMDB API 地址格式无效".into()))?;
    let _ = validate_outbound_url_syntax(&parsed).map_err(AppError::ValidationError)?;
    Ok(parsed)
}

#[cfg(test)]
pub(super) async fn resolve_pinned_tmdb_base_url(
    tmdb_api_base_override: Option<&str>,
    _has_proxy: bool,
) -> AppResult<reqwest::Url> {
    parse_pinned_tmdb_base_url(tmdb_api_base_override)
}

fn redact_query_param_case_insensitive(input: &str, param_name: &str) -> String {
    let lower_param = param_name.to_ascii_lowercase();
    let needle = format!("{lower_param}=");
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while !rest.is_empty() {
        let lower_rest = rest.to_ascii_lowercase();
        let Some(pos) = lower_rest.find(&needle) else {
            out.push_str(rest);
            break;
        };
        let boundary_ok = pos == 0
            || matches!(
                rest.as_bytes()[pos - 1],
                b'?' | b'&' | b' ' | b';' | b'"' | b'\'' | b'(' | b'['
            );
        out.push_str(&rest[..pos]);
        if !boundary_ok {
            out.push_str(&rest[pos..pos + needle.len()]);
            rest = &rest[pos + needle.len()..];
            continue;
        }
        out.push_str(&rest[pos..pos + needle.len()]);
        out.push_str("[REDACTED]");
        let after_eq = &rest[pos + needle.len()..];
        let end = after_eq
            .find(['&', ' ', '\t', '\r', '\n', '"', '\'', ')', ']'])
            .unwrap_or(after_eq.len());
        rest = &after_eq[end..];
    }
    out
}

pub fn redact_error_secrets(message: &str, secrets: &[&str]) -> String {
    let mut sanitized = message.to_owned();
    for secret in secrets {
        let trimmed = secret.trim();
        if trimmed.is_empty() {
            continue;
        }
        sanitized = sanitized.replace(trimmed, "[REDACTED]");
        let encoded = urlencoding::encode(trimmed);
        if encoded.as_ref() != trimmed {
            sanitized = sanitized.replace(encoded.as_ref(), "[REDACTED]");
        }
    }
    for param in ["api_key", "apikey", "access_token", "token", "password"] {
        sanitized = redact_query_param_case_insensitive(&sanitized, param);
    }
    sanitized
}

pub(super) fn push_url_secrets(raw_url: &str, out: &mut Vec<String>) {
    let trimmed = raw_url.trim();
    if trimmed.is_empty() {
        return;
    }
    let Ok(parsed) = reqwest::Url::parse(trimmed) else {
        return;
    };
    if !parsed.username().is_empty() {
        out.push(parsed.username().to_owned());
    }
    if let Some(password) = parsed.password().filter(|p| !p.is_empty()) {
        out.push(password.to_owned());
    }
    for (key, value) in parsed.query_pairs() {
        let key_lower = key.to_ascii_lowercase();
        if matches!(
            key_lower.as_str(),
            "api_key" | "apikey" | "access_token" | "token" | "password"
        ) && !value.trim().is_empty()
        {
            out.push(value.into_owned());
        }
    }
}

/// Atomically obtain a matching `(client, has_proxy, proxy_url)` snapshot so
/// direct-mode DNS validation, proxy routing, and error redaction always agree.
pub(super) async fn http_client_snapshot(state: &LibraryAdmin) -> AppResult<HttpClientSnapshot> {
    EXTERNAL_LIST_HTTP_CLIENT
        .get_or_init(ProxyHttpClientCache::new)
        .get_or_build_snapshot(&state.runtime_config, |mut builder, has_proxy| {
            builder = builder
                .timeout(Duration::from_secs(HTTP_TIMEOUT_SECS))
                .redirect(reqwest::redirect::Policy::none())
                .user_agent("Linlang/1.0");
            if !has_proxy {
                builder = builder
                    .no_proxy()
                    .dns_resolver(Arc::new(ExternalListValidatingDnsResolver));
            }
            builder
        })
        .await
        .map_err(AppError::from)
}

pub(super) fn classify_http_error(
    context: &str,
    err: reqwest::Error,
    secrets: &[&str],
) -> SyncFailure {
    if let Some(disallowed) = find_disallowed_address_error(&err) {
        return SyncFailure::permanent(AppError::ValidationError(disallowed.0.clone()));
    }
    let is_timeout = err.is_timeout();
    let is_transient = crate::error::transient_http_transport(&err)
        || find_transient_dns_error(&err).is_some()
        || has_unreachable_network_cause(&err);
    let sanitized = redact_error_secrets(&err.without_url().to_string(), secrets);
    if is_timeout {
        SyncFailure::transient(AppError::GatewayTimeout(format!(
            "{context}请求超时: {sanitized}"
        )))
    } else if is_transient {
        SyncFailure::transient(AppError::BadGateway(format!(
            "{context}请求失败: {sanitized}"
        )))
    } else {
        SyncFailure::permanent(AppError::BadGateway(format!(
            "{context}请求失败: {sanitized}"
        )))
    }
}

pub(super) fn classify_http_status(
    context: &str,
    status: reqwest::StatusCode,
    custom_message: Option<String>,
) -> SyncFailure {
    let message = custom_message
        .unwrap_or_else(|| format!("{context}返回异常状态码（HTTP {}）", status.as_u16()));
    if crate::error::transient_http_status(status) {
        SyncFailure::transient(AppError::BadGateway(message))
    } else {
        SyncFailure::permanent(AppError::BadGateway(message))
    }
}

/// Perform an SSRF-safe GET request with manual per-hop redirect validation
/// (`reqwest::redirect::Policy::none()`) and cooperative cancellation.
/// When `pinned_tmdb_origin` is set, EVERY hop is pinned to the validated TMDB
/// base origin `(scheme, host, port)` before attaching `tmdb_api_key`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn send_ssrf_safe_get_cancelable(
    client: &reqwest::Client,
    initial_url: &str,
    query_params: &[(&str, &str)],
    _has_proxy: bool,
    tmdb_api_key: Option<&str>,
    pinned_tmdb_origin: Option<&reqwest::Url>,
    context: &str,
    secrets: &[&str],
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> Result<reqwest::Response, SyncStepError> {
    let mut current = reqwest::Url::parse(initial_url).map_err(|_| {
        SyncStepError::Failed(SyncFailure::permanent(AppError::ValidationError(format!(
            "{context}请求地址格式无效"
        ))))
    })?;
    if !query_params.is_empty() {
        let mut pairs = current.query_pairs_mut();
        for (k, v) in query_params {
            pairs.append_pair(k, v);
        }
    }

    for redirect_count in 0..=MAX_EXTERNAL_LIST_REDIRECTS {
        if is_cancelled(cancel_rx) {
            return Err(SyncStepError::Cancelled);
        }
        let _ = validate_outbound_url_syntax(&current).map_err(|msg| {
            SyncStepError::Failed(SyncFailure::permanent(AppError::ValidationError(msg)))
        })?;
        if let Some(pinned) = pinned_tmdb_origin
            && !url_matches_pinned_origin(&current, pinned)
        {
            let expected_host = pinned.host_str().unwrap_or(OFFICIAL_TMDB_API_HOST);
            return Err(SyncStepError::Failed(SyncFailure::permanent(
                AppError::ValidationError(format!(
                    "TMDB 请求仅允许访问已配置的目标源 ({expected_host})，已拒绝跨源请求或重定向"
                )),
            )));
        }

        let mut req = client.get(current.clone());
        if pinned_tmdb_origin.is_some() {
            req = apply_tmdb_auth(req, tmdb_api_key);
        }
        let Some(sent) = until_cancelled(cancel_rx, req.send()).await else {
            return Err(SyncStepError::Cancelled);
        };
        let response =
            sent.map_err(|err| SyncStepError::Failed(classify_http_error(context, err, secrets)))?;
        if !response.status().is_redirection() {
            return Ok(response);
        }
        if redirect_count == MAX_EXTERNAL_LIST_REDIRECTS {
            return Err(SyncStepError::Failed(SyncFailure::permanent(
                AppError::ValidationError(format!("{context}重定向次数过多")),
            )));
        }
        let location = response
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| {
                SyncStepError::Failed(SyncFailure::permanent(AppError::ValidationError(format!(
                    "{context}重定向响应缺少有效的 Location 头"
                ))))
            })?;
        current = current.join(location).map_err(|_| {
            SyncStepError::Failed(SyncFailure::permanent(AppError::ValidationError(format!(
                "{context}重定向目标地址无效"
            ))))
        })?;
    }
    unreachable!("redirect loop has a bounded return path")
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) async fn send_ssrf_safe_get(
    client: &reqwest::Client,
    initial_url: &str,
    query_params: &[(&str, &str)],
    has_proxy: bool,
    tmdb_api_key: Option<&str>,
    pinned_tmdb_origin: Option<&reqwest::Url>,
    context: &str,
) -> AppResult<reqwest::Response> {
    let mut secrets = Vec::new();
    if let Some(key) = tmdb_api_key {
        secrets.push(key);
    }
    match send_ssrf_safe_get_cancelable(
        client,
        initial_url,
        query_params,
        has_proxy,
        tmdb_api_key,
        pinned_tmdb_origin,
        context,
        &secrets,
        None,
    )
    .await
    {
        Ok(resp) => Ok(resp),
        Err(SyncStepError::Failed(failure)) => Err(failure.error),
        Err(SyncStepError::Cancelled) => {
            Err(AppError::ServiceUnavailable("Request cancelled".into()))
        }
    }
}

pub(super) async fn read_response_text_limited_cancelable(
    mut response: reqwest::Response,
    context: &str,
    secrets: &[&str],
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> Result<String, SyncStepError> {
    if response
        .content_length()
        .is_some_and(|len| len > MAX_RESPONSE_BODY_BYTES as u64)
    {
        return Err(SyncStepError::Failed(SyncFailure::permanent(
            AppError::BadGateway(format!("{context}响应体过大，超过限制")),
        )));
    }
    let mut buf = Vec::new();
    loop {
        let Some(next) = until_cancelled(cancel_rx, response.chunk()).await else {
            return Err(SyncStepError::Cancelled);
        };
        let Some(chunk) =
            next.map_err(|err| SyncStepError::Failed(classify_http_error(context, err, secrets)))?
        else {
            break;
        };
        if buf.len().saturating_add(chunk.len()) > MAX_RESPONSE_BODY_BYTES {
            return Err(SyncStepError::Failed(SyncFailure::permanent(
                AppError::BadGateway(format!("{context}响应体过大，超过限制")),
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    String::from_utf8(buf).map_err(|_| {
        SyncStepError::Failed(SyncFailure::permanent(AppError::BadGateway(format!(
            "{context}响应不是有效的 UTF-8 文本"
        ))))
    })
}

pub(crate) async fn read_response_text_limited(
    response: reqwest::Response,
    context: &str,
) -> AppResult<String> {
    match read_response_text_limited_cancelable(response, context, &[], None).await {
        Ok(text) => Ok(text),
        Err(SyncStepError::Failed(failure)) => Err(failure.error),
        Err(SyncStepError::Cancelled) => Err(AppError::ServiceUnavailable(
            "Response read cancelled".into(),
        )),
    }
}

#[cfg(test)]
mod dns_tests {
    use super::*;
    use std::io::ErrorKind;

    #[test]
    fn only_explicit_temporary_dns_errors_are_retried() {
        for kind in [
            ErrorKind::InvalidInput,
            ErrorKind::NotFound,
            ErrorKind::Other,
        ] {
            assert!(dns_failure(kind.into()).is::<DisallowedExternalListAddressError>());
        }
        for kind in [
            ErrorKind::TimedOut,
            ErrorKind::Interrupted,
            ErrorKind::WouldBlock,
        ] {
            assert!(dns_failure(kind.into()).is::<TransientExternalListDnsError>());
        }
        #[cfg(target_os = "linux")]
        for code in [libc::EAI_AGAIN, libc::EAI_MEMORY] {
            assert!(
                dns_failure(std::io::Error::from_raw_os_error(code))
                    .is::<TransientExternalListDnsError>()
            );
        }
        #[cfg(target_os = "linux")]
        for code in [libc::EAI_NONAME, libc::EAI_FAIL, libc::EAI_SERVICE] {
            assert!(
                dns_failure(std::io::Error::from_raw_os_error(code))
                    .is::<DisallowedExternalListAddressError>()
            );
        }
    }
}
