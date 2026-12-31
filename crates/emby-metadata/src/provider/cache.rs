//! Shared public GET responses. No request headers or authentication parameters
//! are stored. A short synchronous lock protects bookkeeping only.
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::error::{MetadataError, ProviderResult};
use emby_core::concurrency::lock_unpoisoned;
use reqwest::{StatusCode, Url};
use serde::de::DeserializeOwned;
use tokio::sync::watch;
use tokio::time::Instant;

use super::{
    MAX_METADATA_JSON_BYTES, OutboundPolicy, ProviderHttp, ProviderResponse,
    classify_upstream_http_status, read_bounded_bytes, send_get_with_redirects,
};

const BUDGET: usize = 16 * 1024 * 1024;
const MAX_CACHE_ENTRY_BYTES: usize = 4 * 1024 * 1024;
const NOT_FOUND_TTL: Duration = Duration::from_secs(10 * 60);
const TRANSIENT_TTL: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CacheKind {
    Search,
    Details,
    ExternalIds,
}

impl CacheKind {
    fn for_path(path: &str) -> Self {
        let path = path.split('?').next().unwrap_or_default().trim_matches('/');
        if path.starts_with("find/") || path.ends_with("/external_ids") {
            Self::ExternalIds
        } else if path == "search" || path.starts_with("search/") {
            Self::Search
        } else {
            Self::Details
        }
    }

    fn ttl(self) -> Duration {
        match self {
            Self::Search => Duration::from_secs(5 * 60),
            Self::Details => Duration::from_secs(24 * 3600),
            Self::ExternalIds => Duration::from_secs(7 * 24 * 3600),
        }
    }
}

fn cache_key(http: &ProviderHttp, path: &str, params: &[(&str, &str)]) -> ProviderResult<Arc<str>> {
    let mut url = Url::parse(&format!("{}{path}", http.base_url))
        .map_err(|_| MetadataError::ValidationError("Invalid provider URL".into()))?;
    url.query_pairs_mut().extend_pairs(params.iter().copied());
    Ok(normalized_key(http.name, url))
}

fn normalized_key(provider: &str, mut url: Url) -> Arc<str> {
    let mut pairs: Vec<_> = url
        .query_pairs()
        .filter(|(name, _)| {
            matches!(
                name.as_ref(),
                "language"
                    | "query"
                    | "year"
                    | "first_air_date_year"
                    | "include_adult"
                    | "type"
                    | "meta"
                    | "page"
                    | "short"
                    | "season"
                    | "episodeNumber"
                    | "append_to_response"
                    | "external_source"
                    | "remote_id"
                    | "id"
                    | "size"
                    | "width"
                    | "height"
            )
        })
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect();
    pairs.sort();
    url.set_query(None);
    if !pairs.is_empty() {
        url.query_pairs_mut().extend_pairs(pairs);
    }
    let query = url.query().unwrap_or_default();
    format!(
        "{}:{}{}?{}",
        provider,
        url.origin().ascii_serialization(),
        url.path().trim_end_matches('/'),
        query
    )
    .into()
}

fn is_secret_artwork_query_param(name: &str) -> bool {
    matches!(
        name.trim().to_ascii_lowercase().as_str(),
        "api_key"
            | "apikey"
            | "api-key"
            | "token"
            | "access_token"
            | "refresh_token"
            | "auth"
            | "auth_token"
            | "authorization"
            | "secret"
            | "client_secret"
            | "password"
            | "passwd"
            | "x-emby-token"
    )
}

fn artwork_cache_key(mut url: Url) -> Arc<str> {
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_fragment(None);
    let mut pairs: Vec<_> = url
        .query_pairs()
        .filter(|(name, _)| !is_secret_artwork_query_param(name))
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect();
    pairs.sort();
    url.set_query(None);
    if !pairs.is_empty() {
        url.query_pairs_mut().extend_pairs(pairs);
    }
    let query = url.query().unwrap_or_default();
    format!(
        "artwork:{}{}?{}",
        url.origin().ascii_serialization(),
        url.path().trim_end_matches('/'),
        query
    )
    .into()
}

/// Successful image bodies stream to the blob store. Only negative responses
/// occupy the shared response cache; identical-URL in-flight coalescing is
/// performed by `images.rs` on the full (unstripped) URL hash so distinct
/// authorization query parameters never block or share bytes with each other.
pub(crate) async fn get_artwork_response_with_policy(
    client: &reqwest::Client,
    url: &str,
    policy: OutboundPolicy,
) -> ProviderResult<reqwest::Response> {
    let validated =
        emby_core::outbound::validate_outbound_http_url(url, policy).map_err(|reason| {
            MetadataError::ValidationError(format!("Invalid artwork URL: {reason}"))
        })?;
    let parsed = Url::parse(validated.as_str())
        .map_err(|_| MetadataError::ValidationError("Invalid artwork URL".into()))?;
    let key = artwork_cache_key(parsed);
    if let Some(body) = super::RESPONSE_CACHE.lookup_negative(&key) {
        let _ = body.into_result()?;
        return Err(MetadataError::NotFound("Artwork HTTP 404 Not Found".into()));
    }
    let response = match send_get_with_redirects(
        "Artwork",
        client,
        validated.as_str(),
        reqwest::header::HeaderMap::new(),
        policy,
    )
    .await
    {
        Ok(response) => response,
        Err(error) => {
            if let Some(body) = negative_body_from_error(&error) {
                super::RESPONSE_CACHE.store_negative(key, body, TRANSIENT_TTL);
            }
            return Err(error);
        }
    };
    let status = response.status();
    if matches!(status, StatusCode::NOT_FOUND | StatusCode::GONE) {
        super::RESPONSE_CACHE.store_negative(key, Body::Missing, NOT_FOUND_TTL);
        return Err(MetadataError::NotFound(format!("Artwork HTTP {status}")));
    }
    if !status.is_success() {
        let error = classify_upstream_http_status("Artwork", status);
        if let Some(body) = negative_body_from_error(&error) {
            super::RESPONSE_CACHE.store_negative(key, body, TRANSIENT_TTL);
        }
        return Err(error);
    }
    Ok(response)
}

// Cache only sanitized, reproducible upstream failures. Cancellation and
// credentials belong to individual callers and must never poison a key.
#[derive(Clone)]
enum Body {
    Json(Arc<[u8]>),
    Missing,
    Timeout(Arc<str>),
    Gateway(Arc<str>),
    RateLimited(Arc<str>),
}

impl Body {
    fn len(&self) -> usize {
        match self {
            Self::Json(bytes) => bytes.len(),
            Self::Missing => 0,
            Self::Timeout(message) | Self::Gateway(message) | Self::RateLimited(message) => {
                message.len()
            }
        }
    }

    fn into_result(self) -> ProviderResult<Option<Arc<[u8]>>> {
        match self {
            Self::Json(bytes) => Ok(Some(bytes)),
            Self::Missing => Ok(None),
            Self::Timeout(message) => Err(MetadataError::GatewayTimeout(message.to_string())),
            Self::Gateway(message) => Err(MetadataError::TransientGateway(message.to_string())),
            Self::RateLimited(message) => Err(MetadataError::RateLimited(message.to_string())),
        }
    }
}

struct Entry {
    body: Body,
    expires: Instant,
    cost: usize,
}

#[derive(Default)]
struct State {
    entries: HashMap<Arc<str>, Entry>,
    oldest: VecDeque<Arc<str>>,
    bytes: usize,
    flights: HashMap<Arc<str>, watch::Sender<Option<Body>>>,
}

impl State {
    fn remove(&mut self, key: &str) {
        if let Some(entry) = self.entries.remove(key) {
            self.bytes -= entry.cost;
        }
    }

    fn lookup(&mut self, key: &str) -> Option<Body> {
        let entry = self.entries.get(key)?;
        if entry.expires > Instant::now() {
            return Some(entry.body.clone());
        }
        self.remove(key);
        self.oldest.retain(|old| old.as_ref() != key);
        None
    }

    fn insert(&mut self, key: Arc<str>, body: Body, ttl: Duration) {
        self.remove(&key);
        self.oldest.retain(|old| old.as_ref() != key.as_ref());
        let cost = key.len() + body.len() + size_of::<Entry>() + 2 * size_of::<Arc<str>>() + 64;
        if cost > MAX_CACHE_ENTRY_BYTES || cost > BUDGET {
            return;
        }
        while self.bytes + cost > BUDGET {
            let Some(old) = self.oldest.pop_front() else {
                return;
            };
            self.remove(&old);
        }
        self.oldest.push_back(key.clone());
        self.bytes += cost;
        self.entries.insert(
            key,
            Entry {
                body,
                expires: Instant::now() + ttl,
                cost,
            },
        );
    }
}

#[derive(Default)]
pub(super) struct ProviderResponseCache(Mutex<State>);

enum Lookup<'a> {
    Hit(Body),
    Leader(Inflight<'a>),
}

struct Inflight<'a> {
    cache: &'a ProviderResponseCache,
    key: Arc<str>,
    outcome: Option<(Body, Duration)>,
}

impl Drop for Inflight<'_> {
    fn drop(&mut self) {
        let mut state = lock_unpoisoned(&self.cache.0);
        let sender = state.flights.remove(&self.key);
        if let Some((body, ttl)) = self.outcome.take() {
            // A transient failure during a forced refresh should be reported
            // to its callers without discarding a still-valid normal response.
            if matches!(body, Body::Json(_) | Body::Missing)
                || !matches!(state.lookup(&self.key), Some(Body::Json(_) | Body::Missing))
            {
                state.insert(self.key.clone(), body.clone(), ttl);
            }
            drop(state);
            if let Some(sender) = sender {
                let _ = sender.send(Some(body));
            }
        }
    }
}

impl ProviderResponseCache {
    fn lookup_negative(&self, key: &str) -> Option<Body> {
        lock_unpoisoned(&self.0).lookup(key)
    }

    fn store_negative(&self, key: Arc<str>, body: Body, ttl: Duration) {
        lock_unpoisoned(&self.0).insert(key, body, ttl);
    }

    async fn acquire(&self, key: Arc<str>, bypass: bool) -> Lookup<'_> {
        loop {
            let mut waiting = {
                let mut state = lock_unpoisoned(&self.0);
                if let Some(sender) = state.flights.get(&key) {
                    sender.subscribe()
                } else {
                    if !bypass && let Some(body) = state.lookup(&key) {
                        return Lookup::Hit(body);
                    }
                    state.flights.insert(key.clone(), watch::channel(None).0);
                    return Lookup::Leader(Inflight {
                        cache: self,
                        key,
                        outcome: None,
                    });
                }
            };
            // Bypass skips past entries but shares a live fetch, including
            // its result. A cancelled leader closes the channel with no value.
            if waiting.changed().await.is_ok()
                && let Some(body) = waiting.borrow_and_update().clone()
            {
                return Lookup::Hit(body);
            }
        }
    }
}

fn negative_body_from_error(error: &MetadataError) -> Option<Body> {
    match error {
        MetadataError::GatewayTimeout(message) => Some(Body::Timeout(message.as_str().into())),
        MetadataError::TransientGateway(message) => Some(Body::Gateway(message.as_str().into())),
        MetadataError::RateLimited(message) => Some(Body::RateLimited(message.as_str().into())),
        _ => None,
    }
}

impl Inflight<'_> {
    fn store(&mut self, body: Body, ttl: Duration) {
        self.outcome = Some((body, ttl));
    }

    fn cooldown(&mut self, error: &MetadataError) {
        if let Some(body) = negative_body_from_error(error) {
            self.store(body, TRANSIENT_TTL);
        }
    }
}

impl ProviderHttp {
    /// The request future is lazy, so only the leader acquires a rate-limit
    /// permit or authenticates. Followers can independently cancel their wait.
    pub(crate) async fn cached_get<'a, T: DeserializeOwned>(
        &'a self,
        path: &str,
        params: &[(&str, &str)],
        fetch: impl Future<Output = ProviderResult<ProviderResponse<'a>>>,
    ) -> ProviderResult<T> {
        let key = cache_key(self, path, params)?;
        let mut flight = match self
            .cancellable(self.cache.acquire(key, self.bypass_cache))
            .await?
        {
            Lookup::Hit(body) => {
                return match body.into_result()? {
                    Some(bytes) => self.parse_bytes(&bytes),
                    None => Err(self.missing()),
                };
            }
            Lookup::Leader(flight) => flight,
        };
        let response = fetch.await.inspect_err(|error| flight.cooldown(error))?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            flight.store(Body::Missing, NOT_FOUND_TTL);
            return Err(self.missing());
        }
        if !status.is_success() {
            let error = classify_upstream_http_status(self.name, status);
            flight.cooldown(&error);
            return Err(error);
        }
        let name = self.name;
        let bytes = read_bounded_bytes(
            name,
            response.response,
            MAX_METADATA_JSON_BYTES,
            self.cancel_rx.as_ref(),
            |limit| MetadataError::BadGateway(format!("{name} 响应体超过上限（{limit} 字节）")),
        )
        .await
        .inspect_err(|error| flight.cooldown(error))?;
        let parsed = self.parse_bytes(&bytes)?;
        flight.store(
            Body::Json(Arc::from(bytes)),
            CacheKind::for_path(path).ttl(),
        );
        Ok(parsed)
    }

    fn parse_bytes<T: DeserializeOwned>(&self, bytes: &[u8]) -> ProviderResult<T> {
        serde_json::from_slice(bytes)
            .map_err(|_| MetadataError::BadGateway(format!("{} 返回了无效的响应数据", self.name)))
    }

    fn missing(&self) -> MetadataError {
        MetadataError::NotFound(format!("{} HTTP 404 Not Found", self.name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_normalized_and_exclude_credentials() -> ProviderResult<()> {
        let http = ProviderHttp::new(
            "test",
            "https://example.test/v3",
            reqwest::Client::new(),
            Arc::new(crate::provider::ProviderRateLimiter::new(1, Duration::ZERO)),
        );
        let a = cache_key(
            &http,
            "/search/movie?query=A%20B&api_key=private",
            &[("year", "2020"), ("token", "private"), ("language", "en")],
        )?;
        let b = cache_key(&http, "/search/movie/?language=en&year=2020&query=A+B", &[])?;
        assert_eq!(a, b);
        assert!(!a.contains("private"));
        assert_ne!(
            a,
            cache_key(&http, "/search/movie?language=zh&year=2020&query=A+B", &[])?
        );
        Ok(())
    }

    #[test]
    fn cache_tiers_and_expiration() {
        for (path, seconds) in [
            ("/search?query=test", 300),
            ("/search/tv", 300),
            ("/tv/12/season/3", 86400),
            ("/movie/42/images", 86400),
            ("/find/tt123", 604800),
            ("/tv/1/external_ids", 604800),
        ] {
            assert_eq!(CacheKind::for_path(path).ttl().as_secs(), seconds);
        }
        assert_eq!(NOT_FOUND_TTL.as_secs(), 600);
        assert_eq!(TRANSIENT_TTL.as_secs(), 60);
        let mut state = State::default();
        for body in [
            Body::Json(Arc::from(&b"{}"[..])),
            Body::Missing,
            Body::Timeout("timeout".into()),
        ] {
            state.insert("key".into(), body, Duration::ZERO);
            assert!(state.lookup("key").is_none());
            assert_eq!(state.bytes, 0);
            assert!(state.oldest.is_empty());
        }
    }

    #[test]
    fn evicts_oldest_and_bounds_negative_entries_too() {
        let mut state = State::default();
        let body: Arc<[u8]> = vec![0; MAX_CACHE_ENTRY_BYTES - 512].into();
        state.insert("missing".into(), Body::Missing, NOT_FOUND_TTL);
        for key in ["one", "two", "three", "four", "five"] {
            state.insert(key.into(), Body::Json(body.clone()), NOT_FOUND_TTL);
        }
        assert!(state.lookup("missing").is_none());
        assert!(state.lookup("one").is_none());
        assert!(state.lookup("five").is_some());
        assert!(state.bytes <= BUDGET);
    }

    #[test]
    fn oversized_single_entry_is_rejected_without_evicting_existing_cache() {
        let mut state = State::default();
        let kept: Arc<[u8]> = vec![7; 1024].into();
        state.insert("keep".into(), Body::Json(kept), NOT_FOUND_TTL);
        let bytes_before = state.bytes;

        let giant: Arc<[u8]> = vec![9; MAX_CACHE_ENTRY_BYTES + 1].into();
        state.insert("giant".into(), Body::Json(giant), NOT_FOUND_TTL);

        assert!(state.lookup("giant").is_none());
        assert!(state.lookup("keep").is_some());
        assert_eq!(state.bytes, bytes_before);
    }

    #[test]
    fn overwriting_existing_key_keeps_byte_accounting_exact() {
        let mut state = State::default();
        let small: Arc<[u8]> = vec![1; 128].into();
        let large: Arc<[u8]> = vec![2; 1024].into();
        state.insert("same".into(), Body::Json(small), NOT_FOUND_TTL);
        let first_bytes = state.bytes;
        state.insert("same".into(), Body::Json(large.clone()), NOT_FOUND_TTL);
        assert_eq!(state.entries.len(), 1);
        assert_eq!(state.oldest.len(), 1);
        assert_eq!(state.bytes - first_bytes, large.len() - 128);
        state.remove("same");
        assert_eq!(state.bytes, 0);
    }

    #[tokio::test]
    async fn timeout_is_shared_until_expiration_then_a_new_leader_fetches() -> ProviderResult<()> {
        let mut http = ProviderHttp::new(
            "Bangumi",
            "https://example.test",
            reqwest::Client::new(),
            Arc::new(crate::provider::ProviderRateLimiter::new(1, Duration::ZERO)),
        );
        http.cache = Arc::default();
        let path = "/v0/episodes";
        let params = [("id", "621073"), ("page", "0")];
        let key = cache_key(&http, path, &params)?;
        let start = Instant::now();
        let leader = http.cached_get::<serde_json::Value>(path, &params, async {
            Err(MetadataError::GatewayTimeout("upstream timeout".into()))
        });
        assert!(matches!(
            leader.await,
            Err(MetadataError::GatewayTimeout(_))
        ));
        let cached = http
            .cached_get::<serde_json::Value>(path, &params, async {
                panic!("cooldown must not acquire a permit or send a request")
            })
            .await;
        assert!(
            matches!(cached, Err(MetadataError::GatewayTimeout(message)) if message == "upstream timeout")
        );
        {
            let mut state = lock_unpoisoned(&http.cache.0);
            let entry = state.entries.get_mut(&key).unwrap();
            assert!(entry.expires >= start + TRANSIENT_TTL);
            entry.expires = Instant::now();
        }
        let after = http
            .cached_get::<serde_json::Value>(path, &params, async {
                Err(MetadataError::ValidationError("credentials".into()))
            })
            .await;
        assert!(matches!(after, Err(MetadataError::ValidationError(_))));
        assert!(lock_unpoisoned(&http.cache.0).entries.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn dropping_leader_releases_waiter_even_without_a_result() {
        let cache = ProviderResponseCache::default();
        let leader = cache.acquire("test".into(), false).await;
        let waiter = cache.acquire("test".into(), false);
        tokio::pin!(waiter);
        assert!(futures_util::poll!(&mut waiter).is_pending());
        drop(leader);
        let result = tokio::time::timeout(Duration::from_secs(1), waiter).await;
        assert!(matches!(result, Ok(Lookup::Leader(_))));
    }

    #[test]
    fn artwork_keys_preserve_distinct_query_params_while_redacting_secrets() {
        let img_a = Url::parse(
            "https://user:pass@images.example.test/proxy?file=poster_a.jpg&api_key=secret1&token=tok1#frag",
        )
        .unwrap();
        let img_b = Url::parse(
            "https://images.example.test/proxy?file=poster_b.jpg&APIKEY=secret2&X-Emby-Token=tok2",
        )
        .unwrap();
        let img_a_same =
            Url::parse("https://images.example.test/proxy/?access_token=other&file=poster_a.jpg")
                .unwrap();

        let key_a = artwork_cache_key(img_a);
        let key_b = artwork_cache_key(img_b);
        let key_a_same = artwork_cache_key(img_a_same);

        assert_ne!(
            key_a, key_b,
            "distinct query-addressed artwork URLs must never share a 404 negative-cache key"
        );
        assert_eq!(key_a, key_a_same);
        for leaked in [
            "secret1", "secret2", "tok1", "tok2", "other", "user", "pass", "frag",
        ] {
            assert!(!key_a.contains(leaked), "leaked {leaked} in {key_a}");
            assert!(!key_b.contains(leaked), "leaked {leaked} in {key_b}");
        }
        assert!(key_a.contains("file=poster_a.jpg"));
        assert!(key_b.contains("file=poster_b.jpg"));
    }

    async fn write_oversized_json_response(stream: &mut tokio::net::TcpStream, chunked: bool) {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let mut reader = BufReader::new(&mut *stream);
        let mut req = String::new();
        while !req.ends_with("\r\n\r\n") {
            assert_ne!(reader.read_line(&mut req).await.unwrap(), 0);
        }
        if !chunked {
            let declared = MAX_METADATA_JSON_BYTES + 1;
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {declared}\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(head.as_bytes()).await;
            return;
        }
        let _ = stream
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
            )
            .await;
        let block = vec![b' '; 256 * 1024];
        let chunk_head = format!("{:x}\r\n", block.len());
        // 33 * 256 KiB = 8.25 MiB > MAX_METADATA_JSON_BYTES (8 MiB).
        for _ in 0..33 {
            let write_ok = stream.write_all(chunk_head.as_bytes()).await.is_ok()
                && stream.write_all(&block).await.is_ok()
                && stream.write_all(b"\r\n").await.is_ok();
            if !write_ok {
                break;
            }
        }
        let _ = stream.write_all(b"0\r\n\r\n").await;
    }

    #[tokio::test]
    async fn cached_get_rejects_declared_and_chunked_responses_over_8mib_without_cooldown()
    -> anyhow::Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let base_url = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            for chunked in [false, true] {
                let (mut stream, _) = listener.accept().await.unwrap();
                write_oversized_json_response(&mut stream, chunked).await;
            }
        });

        let mut http = ProviderHttp::new(
            "TMDB",
            &base_url,
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(5))
                .build()?,
            Arc::new(crate::provider::ProviderRateLimiter::new(1, Duration::ZERO)),
        );
        http.cache = Arc::default();

        for path in ["/movie/1", "/movie/2"] {
            let err = http
                .cached_get::<serde_json::Value>(
                    path,
                    &[],
                    http.send_with_rate_limit_retry(reqwest::Method::GET, path, |r| r),
                )
                .await
                .unwrap_err();
            assert!(matches!(err, MetadataError::BadGateway(_)), "{err:?}");
            assert!(!err.is_retryable());
        }
        assert!(
            lock_unpoisoned(&http.cache.0).entries.is_empty(),
            "oversized response must not poison transient cooldown cache"
        );
        server.await?;
        Ok(())
    }
}
