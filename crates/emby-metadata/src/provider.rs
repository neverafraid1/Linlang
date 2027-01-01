//! MetadataProvider trait — the plugin interface for all metadata sources.
//!
//! Implement this trait to add a new metadata provider (TMDB, TVDB, Douban, etc.).
//! The caller supplies shared provider resources and per-job configuration.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, OnceLock, RwLock};
use std::time::Duration;

use crate::error::{MetadataError, ProviderResult};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use emby_core::concurrency::until_cancelled;
pub use emby_core::outbound::OutboundPolicy;
use reqwest::header::{HeaderMap, HeaderName, LOCATION, RETRY_AFTER};
use reqwest::{Client, Method, RequestBuilder, Response, StatusCode};
use serde::de::DeserializeOwned;
use tokio::sync::{SemaphorePermit, watch};
use unicode_normalization::{UnicodeNormalization, char::is_combining_mark};

mod cache;
mod limiter;
mod resources;
use cache::ProviderResponseCache;
pub(crate) use cache::get_artwork_response_with_policy;
pub use limiter::ProviderRateLimiter;
pub use resources::{ProviderBundle, ProviderConfig, ProviderResources, TvdbTokenCache};

static RESPONSE_CACHE: LazyLock<Arc<ProviderResponseCache>> = LazyLock::new(Arc::default);

pub(crate) const MAX_METADATA_JSON_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const MAX_TVDB_LOGIN_JSON_BYTES: usize = 64 * 1024;
pub(crate) const MAX_ARTWORK_REDIRECTS: usize = 5;
const DNS_POLICY_BLOCKED_MSG: &str = "DNS resolution targeted a non-public IP address";

/// Validate that a provider external identifier is strictly ASCII digits so
/// untrusted input cannot inject path traversal (`..`, `/`) or query/fragment
/// characters into upstream metadata API URLs carrying server credentials.
pub(crate) fn validate_numeric_external_id<'a>(
    external_id: &'a str,
    provider_name: &str,
) -> ProviderResult<&'a str> {
    let trimmed = external_id.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return Err(MetadataError::ValidationError(format!(
            "Invalid {provider_name} external id"
        )));
    }
    Ok(trimmed)
}

fn filter_resolved_outbound_addrs(
    addrs: impl IntoIterator<Item = std::net::SocketAddr>,
    policy: OutboundPolicy,
) -> std::io::Result<Vec<std::net::SocketAddr>> {
    let mut allowed = Vec::new();
    for addr in addrs {
        if !emby_core::outbound::is_allowed_outbound_ip(addr.ip(), policy) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                DNS_POLICY_BLOCKED_MSG,
            ));
        }
        allowed.push(addr);
    }
    if allowed.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AddrNotAvailable,
            "DNS resolution returned no addresses",
        ));
    }
    Ok(allowed)
}

#[derive(Debug, Clone, Copy)]
struct ValidatingDnsResolver {
    policy: OutboundPolicy,
}

impl reqwest::dns::Resolve for ValidatingDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        let policy = self.policy;
        Box::pin(async move {
            let resolved = tokio::net::lookup_host((host.as_str(), 0)).await?;
            let allowed = filter_resolved_outbound_addrs(resolved, policy)?;
            let addrs: reqwest::dns::Addrs = Box::new(allowed.into_iter());
            Ok(addrs)
        })
    }
}

fn client_init_error() -> MetadataError {
    // The underlying reqwest error can contain proxy credentials.
    MetadataError::InternalError(
        "Cannot initialize metadata HTTP client. Check the proxy configuration.".into(),
    )
}

/// Reuse connection pools across scans and short-lived manual refresh
/// providers. Metadata-provider credentials remain on individual requests;
/// the cache stores only the proxy/timeout/policy transport configuration.
///
/// Always disables automatic redirects (`Policy::none()`). When no explicit
/// HTTP proxy is configured, bypasses ambient proxy environment variables
/// (`.no_proxy()`) and validates resolved IPs via [`ValidatingDnsResolver`] so
/// DNS resolution and actual TCP connect cannot diverge.
pub fn shared_http_client(proxy_url: Option<&str>, timeout: Duration) -> ProviderResult<Client> {
    shared_http_client_with_policy(proxy_url, timeout, OutboundPolicy::PublicOnly)
}

/// Variant of [`shared_http_client`] that accepts an explicit [`OutboundPolicy`].
/// Production callers must use [`shared_http_client`] (`OutboundPolicy::PublicOnly`);
/// [`OutboundPolicy::AllowLoopbackForTests`] exists solely for local mock HTTP
/// servers in tests.
pub fn shared_http_client_with_policy(
    proxy_url: Option<&str>,
    timeout: Duration,
    policy: OutboundPolicy,
) -> ProviderResult<Client> {
    type ClientCache = RwLock<HashMap<(String, Duration, OutboundPolicy), Client>>;
    static CLIENTS: OnceLock<ClientCache> = OnceLock::new();

    let proxy = proxy_url.map(str::trim).filter(|value| !value.is_empty());
    let key = (proxy.unwrap_or_default().to_string(), timeout, policy);
    let clients = CLIENTS.get_or_init(|| RwLock::new(HashMap::new()));
    {
        let read_guard = clients
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(client) = read_guard.get(&key) {
            return Ok(client.clone());
        }
    }

    let mut builder = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .connect_timeout(Duration::from_secs(10))
        .tcp_keepalive(Duration::from_secs(30))
        .pool_idle_timeout(Duration::from_secs(20));
    if let Some(proxy) = proxy {
        let proxy = reqwest::Proxy::all(proxy).map_err(|_| client_init_error())?;
        builder = builder.proxy(proxy);
    } else {
        let resolver: Arc<dyn reqwest::dns::Resolve> = Arc::new(ValidatingDnsResolver { policy });
        builder = builder.no_proxy().dns_resolver(resolver);
    }
    let client = builder.build().map_err(|_| client_init_error())?;
    let mut write_guard = clients
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(existing) = write_guard.get(&key) {
        return Ok(existing.clone());
    }
    if write_guard.len() >= 16 {
        write_guard.clear();
    }
    write_guard.insert(key, client.clone());
    Ok(client)
}

/// Map an upstream metadata provider HTTP error status to a non-500 API error.
/// Upstream 401/403 map to 400 ValidationError (never 401, which would clear
/// the caller's Linlang session).
pub(crate) fn classify_upstream_http_status(
    provider_name: &str,
    status: reqwest::StatusCode,
) -> MetadataError {
    if matches!(
        status,
        reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
    ) {
        return MetadataError::ValidationError(format!(
            "{provider_name} 认证失败（HTTP {}），请检查 API Key 配置",
            status.as_u16()
        ));
    }
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return MetadataError::RateLimited(format!(
            "{provider_name} 请求触发限流（HTTP 429），请稍后重试"
        ));
    }
    let message = format!("{provider_name} 返回异常状态（HTTP {status}）");
    match status {
        StatusCode::REQUEST_TIMEOUT
        | StatusCode::INTERNAL_SERVER_ERROR
        | StatusCode::BAD_GATEWAY
        | StatusCode::SERVICE_UNAVAILABLE
        | StatusCode::GATEWAY_TIMEOUT => MetadataError::TransientGateway(message),
        _ => MetadataError::BadGateway(message),
    }
}

// A connect error may indicate a certificate or configuration failure.
// Inspect the transport cause instead of retrying all connect failures.
fn transient_transport(error: &reqwest::Error) -> bool {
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

fn is_dns_policy_rejection(error: &reqwest::Error) -> bool {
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

/// Map an upstream metadata provider transport error without exposing URL query
/// secrets (such as TMDB/FanArt `api_key=...`).
pub(crate) fn classify_upstream_request_error(
    provider_name: &str,
    error: reqwest::Error,
) -> MetadataError {
    let is_timeout = error.is_timeout();
    let transient = transient_transport(&error);
    let blocked_dns = is_dns_policy_rejection(&error);
    tracing::warn!(
        provider = provider_name,
        error = %error.without_url(),
        "Metadata provider request failed"
    );
    if blocked_dns {
        MetadataError::ValidationError(format!(
            "{provider_name} 目标地址解析到不允许的内网或保留 IP"
        ))
    } else if is_timeout {
        MetadataError::GatewayTimeout(format!("请求 {provider_name} 超时，请检查网络或代理设置"))
    } else {
        let message = format!("无法连接 {provider_name}，请检查网络或代理设置");
        if transient {
            MetadataError::TransientGateway(message)
        } else {
            MetadataError::BadGateway(message)
        }
    }
}

fn classify_upstream_body_error(provider_name: &str, error: reqwest::Error) -> MetadataError {
    let is_timeout = error.is_timeout();
    let transient = transient_transport(&error) || error.is_body();
    tracing::warn!(
        provider = provider_name,
        error = %error.without_url(),
        "Metadata provider response body read failed"
    );
    if is_timeout {
        MetadataError::GatewayTimeout(format!("请求 {provider_name} 超时，请检查网络或代理设置"))
    } else {
        let message = format!("读取 {provider_name} 响应数据中断，请稍后重试");
        if transient {
            MetadataError::TransientGateway(message)
        } else {
            MetadataError::BadGateway(message)
        }
    }
}

/// Stream an HTTP response body into memory while enforcing a hard byte limit.
/// Checks any declared `Content-Length` upfront and enforces the cumulative
/// byte limit chunk-by-chunk so responses without `Content-Length` (chunked
/// transfer encoding) cannot exhaust memory.
pub(crate) async fn read_bounded_bytes(
    provider_name: &str,
    mut response: Response,
    max_bytes: usize,
    cancel_rx: Option<&watch::Receiver<bool>>,
    too_large_error: impl FnOnce(usize) -> MetadataError,
) -> ProviderResult<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|declared| declared > max_bytes as u64)
    {
        return Err(too_large_error(max_bytes));
    }
    let capacity = response
        .content_length()
        .and_then(|n| usize::try_from(n).ok())
        .map_or(0, |n| n.min(max_bytes).min(64 * 1024));
    let mut bytes = Vec::with_capacity(capacity);
    loop {
        let next = until_cancelled(cancel_rx, response.chunk())
            .await
            .ok_or_else(|| MetadataError::Cancelled(format!("{provider_name} 请求已取消")))?;
        let Some(chunk) =
            next.map_err(|error| classify_upstream_body_error(provider_name, error))?
        else {
            break;
        };
        if bytes
            .len()
            .checked_add(chunk.len())
            .is_none_or(|total| total > max_bytes)
        {
            return Err(too_large_error(max_bytes));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn validate_outbound_url(raw: &str, policy: OutboundPolicy) -> ProviderResult<reqwest::Url> {
    let validated =
        emby_core::outbound::validate_outbound_http_url(raw, policy).map_err(|reason| {
            MetadataError::ValidationError(format!("Invalid outbound URL: {reason}"))
        })?;
    reqwest::Url::parse(validated.as_str())
        .map_err(|_| MetadataError::ValidationError("Invalid outbound URL".into()))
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

/// Send an HTTP GET request while manually validating every redirect hop
/// against `policy` (up to [`MAX_ARTWORK_REDIRECTS`]). Preserves legitimate
/// `http -> https` CDN upgrades and strips sensitive headers across origin
/// boundaries. POST / login requests must never call this helper.
pub(crate) async fn send_get_with_redirects(
    provider_name: &str,
    client: &Client,
    initial_url: &str,
    mut headers: HeaderMap,
    policy: OutboundPolicy,
) -> ProviderResult<Response> {
    let mut current = validate_outbound_url(initial_url, policy)?;
    for hop in 0..=MAX_ARTWORK_REDIRECTS {
        let mut request = client.get(current.clone());
        if !headers.is_empty() {
            request = request.headers(headers.clone());
        }
        let response = request
            .send()
            .await
            .map_err(|error| classify_upstream_request_error(provider_name, error))?;
        if !is_followable_redirect(response.status()) {
            return Ok(response);
        }
        if hop == MAX_ARTWORK_REDIRECTS {
            return Err(MetadataError::ValidationError(format!(
                "{provider_name} 重定向次数超过上限（{MAX_ARTWORK_REDIRECTS} 次）"
            )));
        }
        let location = response
            .headers()
            .get(LOCATION)
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                MetadataError::BadGateway(format!(
                    "{provider_name} 重定向响应缺少有效的 Location 头"
                ))
            })?;
        let resolved = current.join(location).map_err(|_| {
            MetadataError::ValidationError(format!("{provider_name} 重定向目标 URL 无效"))
        })?;
        let next = validate_outbound_url(resolved.as_str(), policy)?;
        strip_sensitive_headers_on_origin_change(&mut headers, &current, &next);
        current = next;
    }
    Err(MetadataError::ValidationError(format!(
        "{provider_name} 重定向次数超过上限（{MAX_ARTWORK_REDIRECTS} 次）"
    )))
}

const MAX_RETRIES: u32 = 3;
const MAX_RETRY_AFTER: Duration = Duration::from_secs(30);

fn parse_retry_after(value: &str, now: DateTime<Utc>) -> Option<Duration> {
    let value = value.trim();
    let delay = if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) {
        // An all-digit value too large for u64 also exceeds our cap.
        Duration::from_secs(value.parse().unwrap_or(u64::MAX))
    } else {
        let date = DateTime::parse_from_rfc2822(value).ok()?;
        let remaining = date.with_timezone(&Utc) - now;
        remaining.to_std().unwrap_or_default()
    };
    Some(delay.min(MAX_RETRY_AFTER))
}

fn retry_backoff(attempt: u32) -> Duration {
    // Keep the final 429's shared cooldown bounded by the last retry interval.
    let base = Duration::from_secs(1 << attempt.min(MAX_RETRIES - 1));
    let jitter_ms = (uuid::Uuid::new_v4().as_u128() % 250) as u64;
    base + Duration::from_millis(jitter_ms)
}

/// The limiter is shared across jobs. The cancellation signal belongs to this job.
#[derive(Clone)]
pub(crate) struct ProviderHttp {
    name: &'static str,
    base_url: String,
    client: Client,
    cache: Arc<ProviderResponseCache>,
    pub(crate) rate_limiter: Arc<ProviderRateLimiter>,
    pub(crate) cancel_rx: Option<watch::Receiver<bool>>,
    pub(crate) bypass_cache: bool,
}

impl ProviderHttp {
    pub(crate) fn new(
        name: &'static str,
        base_url: &str,
        client: Client,
        rate_limiter: Arc<ProviderRateLimiter>,
    ) -> Self {
        Self {
            cache: RESPONSE_CACHE.clone(),
            name,
            base_url: base_url.to_owned(),
            client,
            rate_limiter,
            cancel_rx: None,
            bypass_cache: false,
        }
    }

    pub(crate) fn for_background_enrichment(&mut self, cancel_rx: watch::Receiver<bool>) {
        self.bypass_cache = false;
        if self.cache.has_task_cache() {
            self.cache = Arc::new(self.cache.without_task_cache());
        }
        self.cancel_rx = Some(cancel_rx);
    }

    fn cancelled(&self) -> MetadataError {
        MetadataError::Cancelled(format!("{} 请求已取消", self.name))
    }

    pub(crate) async fn cancellable<T>(&self, work: impl Future<Output = T>) -> ProviderResult<T> {
        until_cancelled(self.cancel_rx.as_ref(), work)
            .await
            .ok_or_else(|| self.cancelled())
    }

    /// Rebuild credentials, query parameters and any JSON body on every attempt.
    /// Other statuses remain available for TVDB's single token refresh.
    pub(crate) async fn send_with_rate_limit_retry(
        &self,
        method: Method,
        path: &str,
        mut configure: impl FnMut(RequestBuilder) -> RequestBuilder,
    ) -> ProviderResult<ProviderResponse<'_>> {
        let url = format!("{}{path}", self.base_url);
        let mut attempt = 0;
        loop {
            let permit = self
                .rate_limiter
                .acquire(self.cancel_rx.as_ref())
                .await
                .ok_or_else(|| self.cancelled())?;
            let request = configure(self.client.request(method.clone(), &url));
            let response = self
                .cancellable(request.send())
                .await?
                .map_err(|error| classify_upstream_request_error(self.name, error))?;
            if response.status() != StatusCode::TOO_MANY_REQUESTS {
                return Ok(ProviderResponse {
                    http: self,
                    response,
                    _permit: permit,
                });
            }

            let delay = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|value| parse_retry_after(value.to_str().ok()?, Utc::now()))
                .unwrap_or_else(|| retry_backoff(attempt));
            // Exercise the same retry schedule on a millisecond scale in HTTP tests.
            #[cfg(test)]
            let delay = delay / 100;
            // Publish the shared cooldown before releasing capacity so a queued
            // worker cannot acquire the permit and recheck before seeing it.
            self.rate_limiter.record_rate_limit(delay);
            drop(permit);
            tracing::warn!(
                provider = self.name,
                attempt = attempt + 1,
                delay_ms = delay.as_millis() as u64,
                "Metadata provider returned HTTP 429"
            );
            if attempt == MAX_RETRIES {
                return Err(classify_upstream_http_status(self.name, response.status()));
            }
            attempt += 1;
            // Reacquiring sleeps until the shared deadline, including any
            // extension by a sibling. No permit is held during that wait.
        }
    }
}

/// Keep the request in flight through body consumption. Dropping a rejected
/// response frees capacity before TVDB logs in again.
pub(crate) struct ProviderResponse<'a> {
    http: &'a ProviderHttp,
    response: Response,
    _permit: SemaphorePermit<'a>,
}

impl ProviderResponse<'_> {
    pub(crate) fn status(&self) -> StatusCode {
        self.response.status()
    }

    pub(crate) async fn decode_json<T: DeserializeOwned>(
        self,
        max_bytes: usize,
    ) -> ProviderResult<T> {
        if !self.status().is_success() {
            return Err(classify_upstream_http_status(self.http.name, self.status()));
        }
        let name = self.http.name;
        let bytes = read_bounded_bytes(
            name,
            self.response,
            max_bytes,
            self.http.cancel_rx.as_ref(),
            |limit| MetadataError::BadGateway(format!("{name} 响应体超过上限（{limit} 字节）")),
        )
        .await?;
        serde_json::from_slice(&bytes)
            .map_err(|_| MetadataError::BadGateway(format!("{name} 返回了无效的响应数据")))
    }
}

pub(crate) fn metadata_http_client(proxy_url: Option<&str>) -> ProviderResult<Client> {
    shared_http_client(proxy_url, Duration::from_secs(30))
}

pub(crate) fn provider_year(year: Option<&str>, date: Option<&str>) -> Option<i32> {
    year.and_then(|year| year.parse().ok())
        .or_else(|| date?.split('-').next()?.parse().ok())
}

pub(crate) fn normalized_search_key(value: &str) -> String {
    emby_core::chinese::normalize_simplified(value)
        .replace('：', ":")
        .nfd()
        .filter(|ch| !is_combining_mark(*ch))
        .map(|ch| {
            if ch.is_alphanumeric() {
                ch.to_ascii_lowercase()
            } else {
                ' '
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Degrade the query in order, keeping the most specific version first.
pub fn title_search_candidates(cleaned_title: &str) -> Vec<String> {
    static SUFFIX: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?i)(?:(?:[\s._-]+(?:season|part|s)\s*|[\s_-]+)[0-9]{1,3}|[\s._-]*第[0-9零〇一二三四五六七八九十百两兩]+[季部篇])$",
        ).ok()
    });
    static WORDS: LazyLock<Option<regex::Regex>> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?P<cjk>[\p{Han}\p{Hiragana}\p{Katakana}\p{Hangul}]+)|(?P<latin>\p{Latin}+)|[0-9]+",
        )
        .ok()
    });

    let title = cleaned_title.trim();
    let base = SUFFIX
        .as_ref()
        .and_then(|re| re.find(title))
        .map_or(title, |suffix| title[..suffix.start()].trim());
    let mut candidates = Vec::new();
    let mut add = |value: &str| {
        if !value.is_empty() && !candidates.iter().any(|v: &String| v == value) {
            candidates.push(value.to_owned());
        }
    };
    add(title);
    add(base);
    if let Some(words) = WORDS.as_ref() {
        let (cjk, latin) = split_bilingual_title(base, words);
        if !cjk.is_empty() && !latin.is_empty() {
            add(&cjk);
            add(&latin);
        }
    }
    candidates
}

fn split_bilingual_title(title: &str, words: &regex::Regex) -> (String, String) {
    let mut cjk = String::new();
    let mut latin = Vec::new();
    let mut has_cjk = false;
    for word in words.captures_iter(title) {
        if let Some(value) = word.name("latin") {
            latin.push(value.as_str());
        } else {
            has_cjk |= word.name("cjk").is_some();
            cjk.push_str(&word[0]);
        }
    }
    if !has_cjk {
        cjk.clear();
    }
    (cjk, latin.join(" "))
}

pub const MIN_AUTO_MATCH_SCORE: i32 = 600;

fn title_score(query: &str, name: &str) -> i32 {
    if query.is_empty() || name.is_empty() {
        return 0;
    }
    if query == name {
        return 1000;
    }
    let (short, long) = if query.len() <= name.len() {
        (query, name)
    } else {
        (name, query)
    };
    let length = short.chars().count();
    if let Some(tail) = long.strip_prefix(short)
        && ((length >= 3 && tail.starts_with(' ') && !matches!(short, "the" | "and"))
            || (length >= 2 && emby_core::chinese::contains_hanzi(short)))
    {
        return 700;
    }
    // Bound the quadratic fuzzy comparison for user-supplied titles.
    if length >= 4 && long.len() <= 512 {
        let similarity = strsim::normalized_levenshtein(query, name);
        if similarity >= 0.8 {
            return (similarity * 900.0) as i32;
        }
    }
    0
}

pub fn score_search_result(query: &MetadataSearchQuery, result: &MetadataSearchResult) -> i32 {
    let key = normalized_search_key(&query.name);
    let title = [
        result.name.as_str(),
        result.original_name.as_deref().unwrap_or_default(),
    ]
    .into_iter()
    .chain(result.alternate_names.iter().map(String::as_str))
    .map(|name| title_score(&key, &normalized_search_key(name)))
    .max()
    .unwrap_or_default();
    let year = result
        .year
        .or_else(|| provider_year(None, result.premiere_date.as_deref()));
    match query.year.zip(year).map(|(a, b)| a.abs_diff(b)) {
        Some(0) if title > 0 => title + 150,
        Some(1) if title > 0 => title + 75,
        Some(2..) => title - 500,
        _ => title,
    }
}

pub(crate) fn sort_search_results(
    query: &MetadataSearchQuery,
    results: &mut Vec<MetadataSearchResult>,
) {
    let mut scored: Vec<_> = results
        .drain(..)
        .map(|hit| (score_search_result(query, &hit), hit))
        .collect();
    scored.sort_by(|(a, left), (b, right)| b.cmp(a).then_with(|| left.name.cmp(&right.name)));
    results.extend(scored.into_iter().map(|(_, hit)| hit));
}

/// The type of media being scraped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaType {
    Movie,
    Series,
    Season,
    Episode,
    Person,
}

/// Query parameters for searching metadata.
#[derive(Debug, Clone, Default)]
pub struct MetadataSearchQuery {
    pub name: String,
    pub year: Option<i32>,
    pub media_type: Option<MediaType>,
    /// External IDs to match (e.g. {"Imdb": "tt0468569"})
    pub provider_ids: HashMap<String, String>,

    pub language: Option<String>,
    /// Whether to include adult content when searching (EnableAdultMetadata).
    pub include_adult: bool,
}

/// A search result from a metadata provider.
#[derive(Debug, Clone, Default)]
pub struct MetadataSearchResult {
    pub provider_name: String,
    pub external_id: String,
    pub name: String,
    pub original_name: Option<String>,
    pub alternate_names: Vec<String>,
    pub year: Option<i32>,
    pub premiere_date: Option<String>,
    pub overview: Option<String>,
    pub image_url: Option<String>,
    pub provider_ids: HashMap<String, String>,
}

/// Movie/series evidence for pre-ingestion decisions. Keep the raw provider
/// values separate from localized names and from the manual search DTO.
#[derive(Debug, Clone, Default)]
pub struct WorkSearchResult {
    pub hit: MetadataSearchResult,
    pub genre_ids: Vec<i32>,
    pub original_language: Option<String>,
    pub origin_countries: Vec<String>,
    pub vote_average: Option<f32>,
    pub backdrop_url: Option<String>,
}

pub(crate) fn provider_id_ci<'a>(ids: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    ids.iter().find_map(|(name, id)| {
        let id = id.trim();
        (name.eq_ignore_ascii_case(key) && !id.is_empty()).then_some(id)
    })
}

pub(crate) fn direct_search_result(
    provider: &str,
    key: &str,
    requested_id: &str,
    meta: MetadataResult,
) -> MetadataSearchResult {
    MetadataSearchResult {
        provider_name: provider.into(),
        external_id: provider_id_ci(&meta.provider_ids, key)
            .unwrap_or(requested_id)
            .to_owned(),
        name: meta.title.unwrap_or_default(),
        original_name: meta.original_title,
        alternate_names: Vec::new(),
        year: meta.year,
        premiere_date: meta.premiere_date,
        overview: meta.overview,
        image_url: meta.primary_image_url,
        provider_ids: meta.provider_ids,
    }
}

/// Full metadata result from a provider.
#[derive(Debug, Clone, Default)]
pub struct MetadataResult {
    /// Imported sidecar locks apply to lower-priority providers and future refreshes.
    pub lock_data: bool,
    pub locked_fields: Vec<String>,

    // Core fields
    pub title: Option<String>,
    pub original_title: Option<String>,
    pub sort_title: Option<String>,
    pub overview: Option<String>,
    pub tagline: Option<String>,
    pub year: Option<i32>,
    pub premiere_date: Option<String>,
    pub end_date: Option<String>,
    pub status: Option<String>,
    pub runtime_minutes: Option<i32>,

    // Ratings
    pub community_rating: Option<f32>,
    pub official_rating: Option<String>,

    // Classification
    pub genres: Vec<String>,
    pub genre_ids: Vec<i32>,
    pub original_language: Option<String>,
    pub origin_countries: Vec<String>,
    /// Production ISO codes are distinct from origin codes and localized location names.
    pub production_countries: Vec<String>,
    pub tags: Vec<String>,
    pub studios: Vec<String>,
    pub production_locations: Vec<String>,

    // People
    pub directors: Vec<PersonInfo>,
    pub writers: Vec<PersonInfo>,
    pub actors: Vec<PersonInfo>,

    // External IDs
    pub provider_ids: HashMap<String, String>,

    // Collection membership (TMDB belongs_to_collection for movies)
    pub collection_id: Option<String>,
    pub collection_name: Option<String>,

    /// A person portrait or an episode still supplied with the metadata.
    pub primary_image_url: Option<String>,
    pub backdrop_url: Option<String>,

    // Season-specific
    pub season_number: Option<i32>,

    // Episode-specific
    pub episode_number: Option<i32>,
}

/// A remote episode discovered while loading a complete series catalogue.
///
/// This is deliberately separate from [`MetadataResult`]: a library scan
/// persists only media files, while Emby's Missing and Upcoming endpoints also
/// need episodes which have no local file yet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EpisodeCatalogEntry {
    pub season_number: i32,
    pub episode_number: i32,
    pub name: Option<String>,
    pub overview: Option<String>,
    /// Provider date in `YYYY-MM-DD` form.
    pub premiere_date: Option<String>,
    pub production_year: Option<i32>,
}

/// A person (actor, director, etc.) from metadata.
#[derive(Debug, Clone, Default)]
pub struct PersonInfo {
    pub name: String,
    pub role: Option<String>,
    pub order: Option<i32>,
    pub image_url: Option<String>,
    pub provider_ids: HashMap<String, String>,
}

/// Remote image information from a provider.
#[derive(Debug, Clone)]
pub struct RemoteImageResult {
    pub url: String,
    pub thumbnail_url: Option<String>,
    pub image_type: String, // "Primary", "Backdrop", "Logo", etc.
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub language: Option<String>,
    pub provider_name: String,
    pub rating: Option<f64>,
    pub vote_count: Option<u32>,
}

/// The core trait that all metadata providers must implement.
#[async_trait]
pub trait MetadataProvider: Send + Sync {
    /// Provider display name (e.g. "TheMovieDb")
    fn name(&self) -> &str;

    /// Provider priority — lower number = higher priority in merge chain.
    /// NFO = 0, manual edit = 1, TMDB = 2, TVDB = 3, Douban = 10
    fn priority(&self) -> u32;

    /// Whether this provider supports the given media type.
    fn supports(&self, media_type: MediaType) -> bool;

    fn posterizarr(&self) -> Option<&crate::posterizarr::PosterizarrImageFetcher> {
        None
    }

    /// Reuse the originating client for TMDB's separate collection endpoints.
    fn tmdb_collection_provider(&self) -> Option<&crate::tmdb::TmdbProvider> {
        None
    }

    /// Cooperative cancellation signal attached to this provider instance, if any.
    fn cancel_rx(&self) -> Option<&tokio::sync::watch::Receiver<bool>> {
        None
    }

    /// Search for matching items by name/year.
    async fn search(
        &self,
        query: &MetadataSearchQuery,
    ) -> ProviderResult<Vec<MetadataSearchResult>>;

    /// Fetch full metadata for a specific external ID.
    async fn get_metadata(
        &self,
        external_id: &str,
        media_type: MediaType,
        language: Option<&str>,
    ) -> ProviderResult<MetadataResult>;

    /// Fetch available images for a specific external ID.
    async fn get_images(
        &self,
        external_id: &str,
        media_type: MediaType,
    ) -> ProviderResult<Vec<RemoteImageResult>>;

    /// Load a full remote episode catalogue for a series.
    ///
    /// Most providers do not expose episode catalogues, so the default keeps
    /// those providers out of the Missing/Upcoming persistence path. Series
    /// providers that do support it return all numbered episodes, including
    /// specials when their remote service provides them.
    async fn get_episode_catalog(
        &self,
        _external_id: &str,
        _language: Option<&str>,
    ) -> ProviderResult<Vec<EpisodeCatalogEntry>> {
        Ok(Vec::new())
    }
}

/// Work-level search retains classification evidence even for tied candidates
/// that should not cause a fan-out of additional detail requests.
#[async_trait]
pub trait WorkProvider: MetadataProvider {
    async fn search_works(
        &self,
        query: &MetadataSearchQuery,
    ) -> ProviderResult<Vec<WorkSearchResult>> {
        Ok(self
            .search(query)
            .await?
            .into_iter()
            .map(|hit| WorkSearchResult {
                hit,
                ..Default::default()
            })
            .collect())
    }
}

impl WorkProvider for crate::tvdb::TvdbProvider {}

/// A borrowed view of the providers with movie and series IDs. It shares
/// the configured clients, rate limits, cancellation and response caches.
#[derive(Default)]
pub struct ProviderRegistry<'a> {
    pub tmdb: Option<&'a dyn WorkProvider>,
    pub tvdb: Option<&'a dyn WorkProvider>,
}

impl<'a> From<&'a ProviderBundle> for ProviderRegistry<'a> {
    fn from(bundle: &'a ProviderBundle) -> Self {
        Self {
            tmdb: bundle.tmdb.as_deref().map(|p| p as &dyn WorkProvider),
            tvdb: bundle.tvdb.as_deref().map(|p| p as &dyn WorkProvider),
        }
    }
}

#[cfg(test)]
mod retry_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_lookup_uses_canonical_result_id_or_requested_fallback() {
        let meta = MetadataResult {
            provider_ids: HashMap::from([
                ("tVdB".into(), " 42 ".into()),
                ("Imdb".into(), " ".into()),
            ]),
            title: Some("Series".into()),
            primary_image_url: Some("poster".into()),
            ..Default::default()
        };
        assert_eq!(provider_id_ci(&meta.provider_ids, "IMDB"), None);
        let hit = direct_search_result("TheTvDb", "Tvdb", "7", meta);
        assert_eq!(hit.external_id, "42");
        assert_eq!(hit.name, "Series");
        assert_eq!(hit.image_url.as_deref(), Some("poster"));
        let fallback = direct_search_result("Bangumi", "Bangumi", "7", MetadataResult::default());
        assert_eq!(fallback.external_id, "7");
    }

    #[test]
    fn fallback_queries_are_ordered_and_deduplicated() {
        for suffix in [" 2", " 第二季", "第二部", " Season 2", " S2", " Part 2"] {
            let title = format!("进击的巨人{suffix}");
            assert_eq!(
                title_search_candidates(&title),
                [title.as_str(), "进击的巨人"]
            );
        }
        assert_eq!(
            title_search_candidates("沙丘 Dune"),
            ["沙丘 Dune", "沙丘", "Dune"]
        );
        assert_eq!(
            title_search_candidates("沙丘2 Dune Part Two S2"),
            [
                "沙丘2 Dune Part Two S2",
                "沙丘2 Dune Part Two",
                "沙丘2",
                "Dune Part Two"
            ]
        );
        for title in [
            "Blade Runner 2049",
            "99.9",
            "0.5的男人",
            "2001 A Space Odyssey",
        ] {
            assert_eq!(title_search_candidates(title), [title]);
        }
        assert!(title_search_candidates("  ").is_empty());
    }

    #[test]
    fn confidence_requires_a_similar_title_and_compatible_release_year() {
        let query = MetadataSearchQuery {
            name: "Inception".into(),
            year: Some(2010),
            ..Default::default()
        };
        let score = |name: &str, year| {
            score_search_result(
                &query,
                &MetadataSearchResult {
                    name: name.into(),
                    year,
                    original_name: None,
                    alternate_names: Vec::new(),
                    provider_name: "test".into(),
                    external_id: "1".into(),
                    premiere_date: None,
                    overview: None,
                    image_url: None,
                    provider_ids: HashMap::new(),
                },
            )
        };
        for title in ["Inception", "Inception: Extended", "Incepton"] {
            for year in [None, Some(2009), Some(2010), Some(2011)] {
                assert!(score(title, year) >= MIN_AUTO_MATCH_SCORE);
            }
        }
        for title in ["", "Other Film", "The Inception Files"] {
            assert!(score(title, Some(2010)) < MIN_AUTO_MATCH_SCORE);
        }
        assert!(score("Inception", Some(1980)) < MIN_AUTO_MATCH_SCORE);
    }

    #[test]
    fn search_scoring_normalizes_traditional_chinese_and_alternate_names() {
        assert_eq!(normalized_search_key("進擊的巨人"), "进击的巨人");
        assert_eq!(normalized_search_key("全面啟動"), "全面启动");
        let query = MetadataSearchQuery {
            name: "全面启动".into(),
            year: Some(2010),
            ..Default::default()
        };
        let result = MetadataSearchResult {
            provider_name: "TheMovieDb".into(),
            external_id: "27205".into(),
            name: "盗梦空间".into(),
            original_name: Some("Inception".into()),
            alternate_names: vec!["全面啟動".into()],
            year: Some(2010),
            ..Default::default()
        };
        assert!(score_search_result(&query, &result) >= MIN_AUTO_MATCH_SCORE);
    }

    #[test]
    fn parse_retry_after_seconds_and_invalid_values() {
        let now = Utc::now();
        for (value, seconds) in [
            ("5", 5),
            ("0", 0),
            (" 30 ", 30),
            ("86400", 30),
            ("999999999999999999999999", 30),
        ] {
            let expected = Duration::from_secs(seconds);
            assert_eq!(parse_retry_after(value, now), Some(expected));
        }
        for value in ["", "-1", "+1", "0.5", "later", "5 seconds"] {
            assert_eq!(parse_retry_after(value, now), None);
        }
    }

    #[test]
    fn parse_retry_after_clamps_future_and_past_http_dates() {
        let now = DateTime::parse_from_rfc3339("1994-11-06T08:49:30Z")
            .unwrap()
            .with_timezone(&Utc);
        for (value, seconds) in [
            ("Sun, 06 Nov 1994 08:49:37 GMT", 7),
            ("Sun, 06 Nov 1994 08:49:29 GMT", 0),
            ("Sun, 06 Nov 1994 09:49:30 GMT", 30),
        ] {
            let expected = Duration::from_secs(seconds);
            assert_eq!(parse_retry_after(value, now), Some(expected));
        }
    }

    #[test]
    fn retry_backoff_bounds_exponential_delay_and_jitter() {
        for (attempt, seconds) in [(0, 1), (1, 2), (2, 4), (3, 4)] {
            let base = Duration::from_secs(seconds);
            let range = base..base + Duration::from_millis(250);
            assert!(range.contains(&retry_backoff(attempt)));
        }
    }

    #[test]
    fn provider_year_prefers_parseable_years_and_accepts_partial_dates() {
        assert_eq!(provider_year(Some("2022"), Some("2021-01-01")), Some(2022));
        assert_eq!(provider_year(Some("bad"), Some("2021-01")), Some(2021));
        assert_eq!(provider_year(None, Some("42")), Some(42));
        assert_eq!(provider_year(Some(" 2022"), Some("unknown")), None);
    }

    #[test]
    fn only_explicitly_transient_failures_are_retryable() {
        for code in 400..=599 {
            let status = StatusCode::from_u16(code).unwrap();
            assert_eq!(
                classify_upstream_http_status("TMDB", status).is_retryable(),
                matches!(code, 408 | 429 | 500 | 502 | 503 | 504),
                "{code}"
            );
        }
        assert!(MetadataError::GatewayTimeout("timeout".into()).is_retryable());
        assert!(!MetadataError::BadGateway("bad payload".into()).is_retryable());
        assert!(!MetadataError::ServiceUnavailable("disabled".into()).is_retryable());
        assert!(
            MetadataError::from(std::io::Error::from(std::io::ErrorKind::BrokenPipe))
                .is_retryable()
        );
        assert!(
            !MetadataError::from(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
                .is_retryable()
        );
    }

    #[test]
    fn upstream_http_status_classification_avoids_500_and_401_logout() {
        let unauth = classify_upstream_http_status("TMDB", StatusCode::UNAUTHORIZED);
        assert!(matches!(unauth, MetadataError::ValidationError(_)));
        assert!(unauth.to_string().contains("401"));

        let forbidden = classify_upstream_http_status("TVDB", StatusCode::FORBIDDEN);
        assert!(matches!(forbidden, MetadataError::ValidationError(_)));

        let rate_limited = classify_upstream_http_status("TMDB", StatusCode::TOO_MANY_REQUESTS);
        assert!(matches!(rate_limited, MetadataError::RateLimited(_)));

        let bad_gw = classify_upstream_http_status("FanArt", StatusCode::INTERNAL_SERVER_ERROR);
        assert!(matches!(bad_gw, MetadataError::TransientGateway(_)));

        let not_found = classify_upstream_http_status("TMDB", StatusCode::NOT_FOUND);
        assert!(matches!(not_found, MetadataError::BadGateway(_)));
    }

    #[test]
    fn shared_http_client_redacts_proxy_credentials_on_init_failure() {
        let err = shared_http_client(
            Some("http://user:top-secret-pass@["),
            Duration::from_secs(5),
        )
        .unwrap_err();
        assert!(matches!(err, MetadataError::InternalError(_)));
        let msg = err.to_string();
        assert!(msg.contains("proxy"));
        assert!(!msg.contains("top-secret-pass"));
    }

    #[test]
    fn validating_dns_filter_blocks_non_public_and_empty_results() {
        use std::net::{IpAddr, SocketAddr};

        let addr = |ip: &str| SocketAddr::new(ip.parse::<IpAddr>().unwrap(), 443);
        assert!(filter_resolved_outbound_addrs([], OutboundPolicy::PublicOnly).is_err());
        assert!(
            filter_resolved_outbound_addrs(
                [addr("1.1.1.1"), addr("10.0.0.1")],
                OutboundPolicy::PublicOnly,
            )
            .is_err()
        );
        assert!(
            filter_resolved_outbound_addrs([addr("127.0.0.1")], OutboundPolicy::PublicOnly)
                .is_err()
        );
        assert_eq!(
            filter_resolved_outbound_addrs(
                [addr("1.1.1.1"), addr("198.18.0.1")],
                OutboundPolicy::PublicOnly,
            )
            .unwrap()
            .len(),
            2
        );
        assert_eq!(
            filter_resolved_outbound_addrs(
                [addr("127.0.0.1")],
                OutboundPolicy::AllowLoopbackForTests,
            )
            .unwrap()
            .len(),
            1
        );
        assert!(
            filter_resolved_outbound_addrs(
                [addr("169.254.169.254")],
                OutboundPolicy::AllowLoopbackForTests,
            )
            .is_err()
        );
    }

    async fn read_test_http_head(stream: &mut tokio::net::TcpStream) -> String {
        use tokio::io::{AsyncBufReadExt, BufReader};

        let mut reader = BufReader::new(stream);
        let mut req = String::new();
        while !req.ends_with("\r\n\r\n") {
            assert_ne!(reader.read_line(&mut req).await.unwrap(), 0);
        }
        req
    }

    async fn write_bounded_test_response(stream: &mut tokio::net::TcpStream, mode: &str) {
        use tokio::io::AsyncWriteExt;

        let _ = read_test_http_head(stream).await;
        match mode {
            "declared" => {
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2048\r\nConnection: close\r\n\r\n",
                    )
                    .await;
            }
            "chunked" => {
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                let chunk = vec![b'a'; 600];
                let header = format!("{:x}\r\n", chunk.len());
                for _ in 0..3 {
                    let ok = stream.write_all(header.as_bytes()).await.is_ok()
                        && stream.write_all(&chunk).await.is_ok()
                        && stream.write_all(b"\r\n").await.is_ok();
                    if !ok {
                        break;
                    }
                }
                let _ = stream.write_all(b"0\r\n\r\n").await;
            }
            _ => {
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n5\r\nhello\r\n0\r\n\r\n",
                    )
                    .await;
            }
        }
    }

    #[tokio::test]
    async fn send_get_with_redirects_validates_hops_and_strips_cross_origin_secrets()
    -> anyhow::Result<()> {
        use reqwest::header::{ACCEPT, AUTHORIZATION, COOKIE, HeaderValue};
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let origin_a = TcpListener::bind("127.0.0.1:0").await?;
        let origin_b = TcpListener::bind("127.0.0.1:0").await?;
        let addr_a = origin_a.local_addr()?;
        let addr_b = origin_b.local_addr()?;

        let server_a = tokio::spawn(async move {
            let mut recorded = Vec::new();
            for _ in 0..2 {
                let (mut stream, _) = origin_a.accept().await.unwrap();
                let req = read_test_http_head(&mut stream).await;
                let path = req.split_whitespace().nth(1).unwrap_or_default().to_owned();
                let location = if path == "/start" {
                    "/same-origin".to_owned()
                } else {
                    format!("http://{addr_b}/final")
                };
                recorded.push(req);
                let reply = format!(
                    "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                stream.write_all(reply.as_bytes()).await.unwrap();
            }
            recorded
        });

        let server_b = tokio::spawn(async move {
            let (mut stream, _) = origin_b.accept().await.unwrap();
            let req = read_test_http_head(&mut stream).await;
            let reply = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
            stream.write_all(reply.as_bytes()).await.unwrap();
            req
        });

        let client = shared_http_client_with_policy(
            None,
            Duration::from_secs(5),
            OutboundPolicy::AllowLoopbackForTests,
        )?;
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer secret-jwt"));
        headers.insert(COOKIE, HeaderValue::from_static("sid=secret-cookie"));
        headers.insert(
            HeaderName::from_static("x-api-key"),
            HeaderValue::from_static("secret-api-key"),
        );
        headers.insert(ACCEPT, HeaderValue::from_static("image/png"));

        let resp = send_get_with_redirects(
            "Artwork",
            &client,
            &format!("http://{addr_a}/start"),
            headers,
            OutboundPolicy::AllowLoopbackForTests,
        )
        .await?;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.text().await?, "ok");

        let reqs_a = server_a.await?;
        let req_b = server_b.await?;
        let same_origin_lower = reqs_a[1].to_ascii_lowercase();
        for expected in [
            "authorization: bearer secret-jwt",
            "cookie: sid=secret-cookie",
            "x-api-key: secret-api-key",
            "accept: image/png",
        ] {
            assert!(same_origin_lower.contains(expected));
        }

        let cross_origin_lower = req_b.to_ascii_lowercase();
        for stripped in ["authorization:", "cookie:", "x-api-key:", "secret-"] {
            assert!(!cross_origin_lower.contains(stripped));
        }
        assert!(cross_origin_lower.contains("accept: image/png"));
        Ok(())
    }

    #[tokio::test]
    async fn send_get_with_redirects_blocks_private_target_and_enforces_hop_limit()
    -> anyhow::Result<()> {
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move {
            // 1 request redirected to cloud IMDS, plus MAX_ARTWORK_REDIRECTS + 1 looping hops.
            for i in 0..(1 + MAX_ARTWORK_REDIRECTS + 1) {
                let (mut stream, _) = listener.accept().await.unwrap();
                let _ = read_test_http_head(&mut stream).await;
                let location = if i == 0 {
                    "http://169.254.169.254/latest/meta-data/".to_owned()
                } else {
                    format!("/hop-{i}")
                };
                let reply = format!(
                    "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                stream.write_all(reply.as_bytes()).await.unwrap();
            }
        });

        let client = shared_http_client_with_policy(
            None,
            Duration::from_secs(5),
            OutboundPolicy::AllowLoopbackForTests,
        )?;
        for path in ["/to-imds", "/loop"] {
            let err = send_get_with_redirects(
                "Artwork",
                &client,
                &format!("http://{addr}{path}"),
                HeaderMap::new(),
                OutboundPolicy::AllowLoopbackForTests,
            )
            .await
            .unwrap_err();
            assert!(matches!(err, MetadataError::ValidationError(_)));
        }

        server.await?;
        Ok(())
    }

    #[tokio::test]
    async fn read_bounded_bytes_enforces_declared_and_chunked_limits() -> anyhow::Result<()> {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move {
            for mode in ["declared", "chunked", "ok"] {
                let (mut stream, _) = listener.accept().await.unwrap();
                write_bounded_test_response(&mut stream, mode).await;
            }
        });

        let client = shared_http_client_with_policy(
            None,
            Duration::from_secs(5),
            OutboundPolicy::AllowLoopbackForTests,
        )?;
        for path in ["/declared", "/chunked"] {
            let resp = client.get(format!("http://{addr}{path}")).send().await?;
            let err = read_bounded_bytes("Test", resp, 1024, None, |limit| {
                MetadataError::BadGateway(format!("limit {limit}"))
            })
            .await
            .unwrap_err();
            assert!(matches!(err, MetadataError::BadGateway(msg) if msg.contains("1024")));
        }

        let resp = client.get(format!("http://{addr}/ok")).send().await?;
        let bytes = read_bounded_bytes("Test", resp, 1024, None, |limit| {
            MetadataError::BadGateway(format!("limit {limit}"))
        })
        .await?;
        assert_eq!(bytes, b"hello");

        server.await?;
        Ok(())
    }
}
