//! Shared public GET responses. No request headers or authentication parameters
//! are stored. A short synchronous lock protects bookkeeping only.
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::error::{MetadataError, ProviderResult};
use emby_core::concurrency::{lock_unpoisoned, until_cancelled};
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
const TASK_CACHE_MAX_ENTRIES: usize = 128;
const TASK_CACHE_BUDGET: usize = 16 * 1024 * 1024;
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

/// Derive the artwork negative-cache key from the exact same fragment-free,
/// full-URL SHA-256 digest and [`OutboundPolicy`] used by `ARTWORK_FLIGHTS`.
/// Credentials never appear in plaintext keys or logs, and distinct auth tokens
/// or path spellings never poison each other's negative cache entries.
fn artwork_cache_key(url: &Url, policy: OutboundPolicy) -> Arc<str> {
    crate::images::ArtworkFlightKey::from_url(url, policy).negative_cache_key()
}

/// Successful image bodies stream to the blob store. Only negative responses
/// occupy the shared response cache, keyed identically to `ARTWORK_FLIGHTS`
/// on the full fragment-free URL hash and outbound policy so distinct
/// authorization query parameters never block, share bytes, or poison misses
/// across each other.
pub(crate) async fn get_artwork_response_with_policy(
    client: &reqwest::Client,
    url: &str,
    policy: OutboundPolicy,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> ProviderResult<reqwest::Response> {
    if cancel_rx.is_some_and(|rx| *rx.borrow()) {
        return Err(MetadataError::Cancelled("Artwork 请求已取消".into()));
    }
    let validated =
        emby_core::outbound::validate_outbound_http_url(url, policy).map_err(|reason| {
            MetadataError::ValidationError(format!("Invalid artwork URL: {reason}"))
        })?;
    let parsed = Url::parse(validated.as_str())
        .map_err(|_| MetadataError::ValidationError("Invalid artwork URL".into()))?;
    let key = artwork_cache_key(&parsed, policy);
    if let Some(body) = super::RESPONSE_CACHE.lookup_negative(&key) {
        let _ = body.into_result()?;
        return Err(MetadataError::NotFound("Artwork HTTP 404 Not Found".into()));
    }
    let response = match until_cancelled(
        cancel_rx,
        send_get_with_redirects(
            "Artwork",
            client,
            validated.as_str(),
            reqwest::header::HeaderMap::new(),
            policy,
        ),
    )
    .await
    .ok_or_else(|| MetadataError::Cancelled("Artwork 请求已取消".into()))?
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
        let existed = self.entries.remove(&key);
        if let Some(entry) = existed {
            self.bytes -= entry.cost;
            self.oldest.retain(|existing| existing != &key);
        }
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

#[derive(Clone)]
enum TaskBody {
    Json(Arc<[u8]>),
    Missing,
}

impl TaskBody {
    fn len(&self) -> usize {
        match self {
            Self::Json(bytes) => bytes.len(),
            Self::Missing => 0,
        }
    }
}

struct TaskEntry {
    body: TaskBody,
    cost: usize,
}

#[derive(Default)]
struct TaskCacheState {
    entries: HashMap<Arc<str>, TaskEntry>,
    oldest: VecDeque<Arc<str>>,
    bytes: usize,
}

/// Bounded read-only response reuse map scoped to a single batch Refresh /
/// Identify / Catch-up task. Dropped automatically when the task's
/// `ProviderBundle` is dropped and never written back to the shared cache.
pub(super) struct TaskResponseCache {
    state: Mutex<TaskCacheState>,
    max_entries: usize,
    budget: usize,
    max_entry_bytes: usize,
}

impl Default for TaskResponseCache {
    fn default() -> Self {
        Self::with_limits(
            TASK_CACHE_MAX_ENTRIES,
            TASK_CACHE_BUDGET,
            MAX_CACHE_ENTRY_BYTES,
        )
    }
}

impl TaskResponseCache {
    fn with_limits(max_entries: usize, budget: usize, max_entry_bytes: usize) -> Self {
        Self {
            state: Mutex::new(TaskCacheState::default()),
            max_entries: max_entries.max(1),
            budget,
            max_entry_bytes,
        }
    }

    fn lookup(&self, key: &str) -> Option<TaskBody> {
        lock_unpoisoned(&self.state)
            .entries
            .get(key)
            .map(|entry| entry.body.clone())
    }

    fn insert(&self, key: Arc<str>, body: TaskBody) {
        let mut state = lock_unpoisoned(&self.state);
        let existed = state.entries.remove(&key);
        if let Some(entry) = existed {
            state.bytes -= entry.cost;
            state.oldest.retain(|existing| existing != &key);
        }
        let cost = key.len() + body.len() + size_of::<TaskEntry>() + 2 * size_of::<Arc<str>>() + 64;
        if cost > self.max_entry_bytes || cost > self.budget {
            return;
        }
        while state.entries.len() >= self.max_entries || state.bytes + cost > self.budget {
            let Some(old) = state.oldest.pop_front() else {
                return;
            };
            if let Some(entry) = state.entries.remove(&old) {
                state.bytes -= entry.cost;
            }
        }
        state.oldest.push_back(key.clone());
        state.bytes += cost;
        state.entries.insert(key, TaskEntry { body, cost });
    }
}

#[derive(Default)]
pub(super) struct ProviderResponseCache {
    shared: Arc<Mutex<State>>,
    task: Option<Arc<TaskResponseCache>>,
}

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
        let mut state = lock_unpoisoned(&self.cache.shared);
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
    pub(super) fn with_task_cache(&self, task: Arc<TaskResponseCache>) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
            task: Some(task),
        }
    }

    pub(super) fn without_task_cache(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
            task: None,
        }
    }

    pub(super) fn has_task_cache(&self) -> bool {
        self.task.is_some()
    }

    #[cfg(test)]
    pub(super) fn shares_backing_store(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }

    #[cfg(test)]
    pub(super) fn shares_task_cache(&self, other: &Self) -> bool {
        match (&self.task, &other.task) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }

    fn lookup_task(&self, key: &str) -> Option<TaskBody> {
        self.task.as_ref()?.lookup(key)
    }

    fn store_task(&self, key: Arc<str>, body: TaskBody) {
        if let Some(task) = &self.task {
            task.insert(key, body);
        }
    }

    fn lookup_negative(&self, key: &str) -> Option<Body> {
        lock_unpoisoned(&self.shared).lookup(key)
    }

    fn store_negative(&self, key: Arc<str>, body: Body, ttl: Duration) {
        lock_unpoisoned(&self.shared).insert(key, body, ttl);
    }

    async fn acquire(&self, key: Arc<str>, bypass: bool) -> Lookup<'_> {
        loop {
            let mut waiting = {
                let mut state = lock_unpoisoned(&self.shared);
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
        if let Some(body) = self.cache.lookup_task(&key) {
            if self.cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                return Err(self.cancelled());
            }
            return self.decode_task_body(body);
        }
        let mut flight = match self
            .cancellable(self.cache.acquire(Arc::clone(&key), self.bypass_cache))
            .await?
        {
            Lookup::Hit(body) => return self.finish_shared_hit(key, body),
            Lookup::Leader(flight) => flight,
        };
        let response = fetch.await.inspect_err(|error| flight.cooldown(error))?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            flight.store(Body::Missing, NOT_FOUND_TTL);
            self.cache.store_task(key, TaskBody::Missing);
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
        let shared_bytes: Arc<[u8]> = Arc::from(bytes);
        flight.store(
            Body::Json(Arc::clone(&shared_bytes)),
            CacheKind::for_path(path).ttl(),
        );
        self.cache.store_task(key, TaskBody::Json(shared_bytes));
        Ok(parsed)
    }

    fn decode_task_body<T: DeserializeOwned>(&self, body: TaskBody) -> ProviderResult<T> {
        match body {
            TaskBody::Json(bytes) => self.parse_bytes(&bytes),
            TaskBody::Missing => Err(self.missing()),
        }
    }

    fn finish_shared_hit<T: DeserializeOwned>(
        &self,
        key: Arc<str>,
        body: Body,
    ) -> ProviderResult<T> {
        match body.into_result()? {
            Some(bytes) => {
                let parsed = self.parse_bytes(&bytes)?;
                self.cache.store_task(key, TaskBody::Json(bytes));
                Ok(parsed)
            }
            None => {
                self.cache.store_task(key, TaskBody::Missing);
                Err(self.missing())
            }
        }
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
            let mut state = lock_unpoisoned(&http.cache.shared);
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
        assert!(lock_unpoisoned(&http.cache.shared).entries.is_empty());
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
    fn artwork_keys_hash_full_fragment_free_url_and_policy_without_leaking_secrets() {
        let expired = Url::parse(
            "https://user:pass@images.example.test/proxy?file=poster_a.jpg&api_key=secret1&token=expired_tok#frag1",
        )
        .unwrap();
        let expired_other_frag = Url::parse(
            "https://user:pass@images.example.test/proxy?file=poster_a.jpg&api_key=secret1&token=expired_tok#frag2",
        )
        .unwrap();
        let valid_replacement = Url::parse(
            "https://user:pass@images.example.test/proxy?file=poster_a.jpg&api_key=secret1&token=valid_tok",
        )
        .unwrap();
        let trailing_slash = Url::parse(
            "https://user:pass@images.example.test/proxy/?file=poster_a.jpg&api_key=secret1&token=expired_tok",
        )
        .unwrap();
        let other_file = Url::parse(
            "https://images.example.test/proxy?file=poster_b.jpg&APIKEY=secret2&X-Emby-Token=tok2",
        )
        .unwrap();

        let key_expired = artwork_cache_key(&expired, OutboundPolicy::PublicOnly);
        let key_expired_frag = artwork_cache_key(&expired_other_frag, OutboundPolicy::PublicOnly);
        let key_valid = artwork_cache_key(&valid_replacement, OutboundPolicy::PublicOnly);
        let key_trailing_slash = artwork_cache_key(&trailing_slash, OutboundPolicy::PublicOnly);
        let key_other_file = artwork_cache_key(&other_file, OutboundPolicy::PublicOnly);
        let key_loopback_policy =
            artwork_cache_key(&expired, OutboundPolicy::AllowLoopbackForTests);

        assert_eq!(
            key_expired, key_expired_frag,
            "only #fragment is ignored so negative cache matches singleflight identity"
        );
        assert_ne!(
            key_expired, key_valid,
            "distinct auth query tokens must produce distinct negative-cache keys"
        );
        assert_ne!(
            key_expired, key_trailing_slash,
            "distinct URL paths (trailing slash) must produce distinct negative-cache keys"
        );
        assert_ne!(
            key_expired, key_other_file,
            "distinct query-addressed artwork URLs must never share a 404 negative-cache key"
        );
        assert_ne!(
            key_expired, key_loopback_policy,
            "distinct outbound policies must never share a negative-cache key"
        );

        for key in [&key_expired, &key_valid, &key_other_file] {
            assert!(key.starts_with("artwork:public:"));
            for leaked in [
                "secret1",
                "secret2",
                "expired_tok",
                "valid_tok",
                "tok2",
                "user",
                "pass",
                "frag1",
                "frag2",
                "poster_a.jpg",
                "poster_b.jpg",
            ] {
                assert!(!key.contains(leaked), "leaked {leaked} in {key}");
            }
        }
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
            lock_unpoisoned(&http.cache.shared).entries.is_empty(),
            "oversized response must not poison transient cooldown cache"
        );
        server.await?;
        Ok(())
    }

    #[test]
    fn provider_response_cache_new_key_overwrite_and_expiry_keep_exact_bytes_and_fifo_order() {
        let mut state = State::default();
        let p_a: Arc<[u8]> = vec![1; 200].into();
        let p_b: Arc<[u8]> = vec![2; 300].into();
        let p_c: Arc<[u8]> = vec![3; 400].into();
        state.insert("a".into(), Body::Json(p_a), NOT_FOUND_TTL);
        state.insert("b".into(), Body::Json(p_b), NOT_FOUND_TTL);
        state.insert("c".into(), Body::Json(p_c), NOT_FOUND_TTL);
        assert_eq!(state.entries.len(), 3);
        let order: Vec<&str> = state.oldest.iter().map(std::ops::Deref::deref).collect();
        assert_eq!(order, ["a", "b", "c"]);
        let expected_sum: usize = state.entries.values().map(|e| e.cost).sum();
        assert_eq!(state.bytes, expected_sum);

        // Overwrite existing key "b": removes old cost, refreshes FIFO position.
        let p_b_large: Arc<[u8]> = vec![4; 1300].into();
        let before_overwrite = state.bytes;
        state.insert("b".into(), Body::Json(p_b_large), NOT_FOUND_TTL);
        assert_eq!(state.entries.len(), 3);
        assert_eq!(state.oldest.len(), 3);
        let order: Vec<&str> = state.oldest.iter().map(std::ops::Deref::deref).collect();
        assert_eq!(order, ["a", "c", "b"]);
        assert_eq!(state.bytes - before_overwrite, 1000);
        assert_eq!(
            state.bytes,
            state.entries.values().map(|e| e.cost).sum::<usize>()
        );

        // Expire "a" and verify lookup cleans both entries, oldest, and byte accounting.
        if let Some(entry) = state.entries.get_mut("a") {
            entry.expires = Instant::now();
        }
        assert!(state.lookup("a").is_none());
        let order: Vec<&str> = state.oldest.iter().map(std::ops::Deref::deref).collect();
        assert_eq!(order, ["c", "b"]);
        assert_eq!(
            state.bytes,
            state.entries.values().map(|e| e.cost).sum::<usize>()
        );

        // Fill budget so FIFO eviction drops "c" before the overwritten "b".
        let big: Arc<[u8]> = vec![5; MAX_CACHE_ENTRY_BYTES - 512].into();
        for key in ["big1", "big2", "big3", "big4"] {
            state.insert(key.into(), Body::Json(Arc::clone(&big)), NOT_FOUND_TTL);
        }
        assert!(state.lookup("c").is_none());
        assert!(state.bytes <= BUDGET);
        assert_eq!(
            state.bytes,
            state.entries.values().map(|e| e.cost).sum::<usize>()
        );
    }

    #[test]
    fn task_response_cache_enforces_entry_and_byte_caps_with_fifo_eviction() {
        let entry_capped = TaskResponseCache::with_limits(3, 1024 * 1024, 1024 * 1024);
        entry_capped.insert("k1".into(), TaskBody::Json(Arc::from(&b"1"[..])));
        entry_capped.insert("k2".into(), TaskBody::Missing);
        entry_capped.insert("k3".into(), TaskBody::Json(Arc::from(&b"3"[..])));
        // Overwriting "k1" refreshes FIFO order so "k2" becomes oldest.
        entry_capped.insert("k1".into(), TaskBody::Json(Arc::from(&b"111"[..])));
        entry_capped.insert("k4".into(), TaskBody::Json(Arc::from(&b"4"[..])));
        assert!(entry_capped.lookup("k2").is_none());
        assert!(matches!(
            entry_capped.lookup("k1"),
            Some(TaskBody::Json(bytes)) if bytes.as_ref() == b"111".as_slice()
        ));
        assert!(entry_capped.lookup("k3").is_some());
        assert!(entry_capped.lookup("k4").is_some());
        {
            let state = lock_unpoisoned(&entry_capped.state);
            assert_eq!(state.entries.len(), 3);
            assert_eq!(state.oldest.len(), 3);
            assert_eq!(
                state.bytes,
                state.entries.values().map(|e| e.cost).sum::<usize>()
            );
        }

        // Byte cap evicts oldest entries and rejects oversized single entries without evicting.
        let byte_capped = TaskResponseCache::with_limits(128, 1024, 600);
        let chunk: Arc<[u8]> = vec![b'a'; 350].into();
        byte_capped.insert("a".into(), TaskBody::Json(Arc::clone(&chunk)));
        byte_capped.insert("b".into(), TaskBody::Json(Arc::clone(&chunk)));
        assert!(byte_capped.lookup("a").is_some());
        assert!(byte_capped.lookup("b").is_some());
        let bytes_before_oversized = lock_unpoisoned(&byte_capped.state).bytes;

        let giant: Arc<[u8]> = vec![b'z'; 601].into();
        byte_capped.insert("giant".into(), TaskBody::Json(giant));
        assert!(byte_capped.lookup("giant").is_none());
        assert!(byte_capped.lookup("a").is_some());
        assert!(byte_capped.lookup("b").is_some());
        assert_eq!(
            lock_unpoisoned(&byte_capped.state).bytes,
            bytes_before_oversized
        );

        byte_capped.insert("c".into(), TaskBody::Json(chunk));
        assert!(byte_capped.lookup("a").is_none());
        assert!(byte_capped.lookup("b").is_some());
        assert!(byte_capped.lookup("c").is_some());
        let state = lock_unpoisoned(&byte_capped.state);
        assert!(state.bytes <= 1024);
        assert_eq!(
            state.bytes,
            state.entries.values().map(|e| e.cost).sum::<usize>()
        );
    }

    #[tokio::test]
    async fn task_scoped_cache_and_bypass_work_without_clock_dependence_or_clobbering_global() {
        let global = ProviderResponseCache::default();
        {
            let mut state = lock_unpoisoned(&global.shared);
            state.insert(
                "season:1".into(),
                Body::Json(Arc::from(&b"{\"v\":0}"[..])),
                Duration::from_secs(3600),
            );
        }

        let task_a = global.with_task_cache(Arc::new(TaskResponseCache::default()));
        let task_b = global.with_task_cache(Arc::new(TaskResponseCache::default()));

        // Task A misses task cache, bypasses global v0 under frozen clock, publishes v1.
        assert!(task_a.lookup_task("season:1").is_none());
        match task_a.acquire("season:1".into(), true).await {
            Lookup::Leader(mut flight) => {
                let v1: Arc<[u8]> = Arc::from(&b"{\"v\":1}"[..]);
                flight.store(Body::Json(Arc::clone(&v1)), Duration::from_secs(3600));
                task_a.store_task("season:1".into(), TaskBody::Json(v1));
            }
            Lookup::Hit(_) => panic!("task A bypass must not hit stale v0"),
        }
        for _ in 0..10 {
            assert!(matches!(
                task_a.lookup_task("season:1"),
                Some(TaskBody::Json(bytes)) if bytes.as_ref() == b"{\"v\":1}".as_slice()
            ));
        }

        // Independent Task B immediately bypasses global v1 at the exact same Instant and publishes v2.
        assert!(task_b.lookup_task("season:1").is_none());
        match task_b.acquire("season:1".into(), true).await {
            Lookup::Leader(mut flight) => {
                let v2: Arc<[u8]> = Arc::from(&b"{\"v\":2}"[..]);
                flight.store(Body::Json(Arc::clone(&v2)), Duration::from_secs(3600));
                task_b.store_task("season:1".into(), TaskBody::Json(v2));
            }
            Lookup::Hit(_) => panic!("task B bypass must refetch even under frozen clock"),
        }

        // Task A late read still sees v1 from its task map and NEVER overwrites global v2.
        assert!(matches!(
            task_a.lookup_task("season:1"),
            Some(TaskBody::Json(bytes)) if bytes.as_ref() == b"{\"v\":1}".as_slice()
        ));
        assert!(matches!(
            global.acquire("season:1".into(), false).await,
            Lookup::Hit(Body::Json(bytes)) if bytes.as_ref() == b"{\"v\":2}".as_slice()
        ));
    }
}
