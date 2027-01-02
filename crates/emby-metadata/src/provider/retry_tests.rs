use std::time::Instant;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::*;
use crate::fanart::FanartProvider;
use crate::tmdb::TmdbProvider;
use crate::tvdb::TvdbProvider;

// Status, optional Retry-After seconds, JSON body.
type Reply = (u16, Option<u64>, &'static str);
const BUSY: Reply = (429, None, "");
const RETRY_IN_FIVE: Reply = (429, Some(5), "");
const COLLECTION: Reply = (200, None, r#"{"id":1,"name":"Example"}"#);
const TIMEOUT: Duration = Duration::from_millis(500);

struct Request {
    at: Instant,
    raw: String,
}

async fn read_request(socket: &mut TcpStream) -> Request {
    let mut reader = BufReader::new(socket);
    let mut raw = String::new();
    let mut length = 0;
    loop {
        let offset = raw.len();
        assert_ne!(reader.read_line(&mut raw).await.unwrap(), 0);
        let line = &raw[offset..];
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).await.unwrap();
    raw.push_str(std::str::from_utf8(&body).unwrap());
    Request {
        at: Instant::now(),
        raw,
    }
}

struct MockServer {
    url: String,
    limiter: Arc<ProviderRateLimiter>,
    cache: Arc<ProviderResponseCache>,
    requests: JoinHandle<Vec<Request>>,
}

impl MockServer {
    async fn start<const N: usize, B: AsRef<str> + Send + 'static>(
        replies: [(u16, Option<u64>, B); N],
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = tokio::spawn(async move {
            let mut received = Vec::new();
            for (status, retry_after, body) in replies {
                let (mut socket, _) = listener.accept().await.unwrap();
                received.push(read_request(&mut socket).await);
                let header = retry_after
                    .map(|seconds| format!("Retry-After: {seconds}\r\n"))
                    .unwrap_or_default();
                let body = body.as_ref();
                let response = format!(
                    "HTTP/1.1 {status} Status\r\n{header}Connection: close\r\n\
                     Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
            received
        });
        Self {
            url,
            cache: Arc::default(),
            limiter: Arc::new(ProviderRateLimiter::new(1, Duration::from_millis(1))),
            requests,
        }
    }

    fn connect(&self, http: &mut ProviderHttp) {
        http.base_url.clone_from(&self.url);
        http.cache = self.cache.clone();
    }

    fn client(&self) -> Client {
        Client::builder()
            .no_proxy()
            .timeout(TIMEOUT)
            .build()
            .unwrap()
    }

    fn tmdb(&self) -> TmdbProvider {
        let mut provider = TmdbProvider::new("key".into(), self.client(), self.limiter.clone());
        self.connect(&mut provider.http);
        provider
    }

    async fn finish(self) -> Vec<Request> {
        timeout(TIMEOUT, self.requests).await.unwrap().unwrap()
    }
}

#[tokio::test]
async fn tmdb_retries_after_header_and_preserves_query() {
    let server = MockServer::start([RETRY_IN_FIVE, COLLECTION]).await;
    let tmdb = server.tmdb();
    let result = tmdb.get_collection_metadata("1", Some("en")).await.unwrap();
    assert_eq!(result.title.as_deref(), Some("Example"));
    let requests = server.finish().await;
    assert!(requests[1].at - requests[0].at >= Duration::from_millis(50));
    for request in requests {
        assert!(request.raw.starts_with("GET /collection/1?"));
        assert!(request.raw.contains("api_key=key"));
        assert!(request.raw.contains("language=en"));
    }
}

#[tokio::test]
async fn fanart_retries_with_exponential_backoff_without_header() {
    let images = r#"{"movieposter":[{"url":"poster"}]}"#;
    let replies = [BUSY, BUSY, BUSY, (200, None, images)];
    let server = MockServer::start(replies).await;
    let mut provider = FanartProvider::new("key".into(), server.client(), server.limiter.clone());
    server.connect(&mut provider.http);
    let result = provider.get_images("1", MediaType::Movie).await.unwrap();
    assert_eq!(result[0].url, "poster");
    let requests = server.finish().await;
    for (pair, millis) in requests.windows(2).zip([10, 20, 40]) {
        assert!(pair[1].at - pair[0].at >= Duration::from_millis(millis));
    }
}

#[tokio::test]
async fn four_429s_return_service_unavailable() {
    let server = MockServer::start([BUSY; 4]).await;
    let tmdb = server.tmdb();
    let error = tmdb.get_collection_metadata("1", None).await.unwrap_err();
    assert!(matches!(error, MetadataError::RateLimited(_)));
    let expected = "TMDB 请求触发限流（HTTP 429），请稍后重试";
    assert_eq!(error.to_string(), expected);
    let cached = tmdb.get_collection_metadata("1", None).await.unwrap_err();
    assert!(matches!(cached, MetadataError::RateLimited(_)));
    assert_eq!(cached.to_string(), expected);
    assert_eq!(server.finish().await.len(), 4);
}

#[tokio::test]
async fn queued_sibling_observes_429_cooldown_before_retry() {
    let replies = [RETRY_IN_FIVE, COLLECTION, COLLECTION];
    let server = MockServer::start(replies).await;
    let first = server.tmdb();
    let sibling = server.tmdb();
    // The second client queues for the only permit while the first is in flight.
    let result = timeout(TIMEOUT, async {
        tokio::try_join!(
            biased;
            first.get_collection_metadata("1", None),
            sibling.get_collection_metadata("2", None)
        )
    })
    .await
    .unwrap();
    result.unwrap();
    let requests = server.finish().await;
    assert!(requests[0].raw.starts_with("GET /collection/1?"));
    assert!(requests[1].raw.starts_with("GET /collection/2?"));
    assert!(requests[1].at - requests[0].at >= Duration::from_millis(50));
    assert!(requests[2].raw.starts_with("GET /collection/1?"));
}

#[tokio::test]
async fn tvdb_login_does_not_hold_cache_write_lock_and_cancelled_leader_yields()
-> anyhow::Result<()> {
    let server = MockServer::start([
        (200, None, r#"{"data":{"token":"shared"}}"#),
        (200, None, r#"{"data":[]}"#),
    ])
    .await;
    let cache = TvdbTokenCache::default();
    let mut provider = TvdbProvider::new(
        "key".into(),
        server.client(),
        server.limiter.clone(),
        cache.clone(),
    );
    server.connect(&mut provider.http);
    let mut leader = provider.clone();
    let (tx, rx) = watch::channel(false);
    leader.http.cancel_rx = Some(rx);
    let permit = server
        .limiter
        .acquire(None)
        .await
        .ok_or_else(|| anyhow::anyhow!("closed limiter"))?;
    let query = MetadataSearchQuery {
        name: "Shared login".into(),
        ..Default::default()
    };
    let other = MetadataSearchQuery {
        name: "Independent search".into(),
        ..Default::default()
    };
    let first = leader.search(&query);
    let second = provider.search(&other);
    tokio::pin!(first, second);
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(
        cache.try_write().is_ok(),
        "login must not lock the token cache during HTTP"
    );
    assert!(futures_util::poll!(&mut second).is_pending());
    tx.send(true)?;
    assert!(matches!(first.await, Err(MetadataError::Cancelled(_))));
    drop(permit);
    timeout(TIMEOUT, second).await??;
    let requests = server.finish().await;
    assert!(requests[0].raw.starts_with("POST /login "));
    assert!(
        requests[1]
            .raw
            .to_ascii_lowercase()
            .contains("authorization: bearer shared")
    );
    Ok(())
}

#[tokio::test]
async fn tvdb_retries_429_on_get_login_and_refreshed_get() {
    let server = MockServer::start([
        (200, None, r#"{"data":{"token":"old"}}"#),
        BUSY,
        (401, None, ""),
        BUSY,
        (200, None, r#"{"data":{"token":"fresh"}}"#),
        BUSY,
        (200, None, r#"{"data":[{"tvdb_id":"42","name":"Example"}]}"#),
    ])
    .await;
    let mut provider = TvdbProvider::new(
        "key".into(),
        server.client(),
        server.limiter.clone(),
        Default::default(),
    );
    server.connect(&mut provider.http);
    let query = MetadataSearchQuery {
        name: "Example".into(),
        ..Default::default()
    };
    let search = provider.search(&query);
    let result = timeout(TIMEOUT, search).await.unwrap().unwrap();
    assert_eq!(result[0].external_id, "42");
    let requests = server.finish().await;
    for i in [0, 3, 4] {
        assert!(requests[i].raw.starts_with("POST /login "));
        assert!(requests[i].raw.ends_with(r#"{"apikey":"key"}"#));
    }
    for (i, token) in [(1, "old"), (2, "old"), (5, "fresh"), (6, "fresh")] {
        let request = requests[i].raw.to_ascii_lowercase();
        assert!(request.starts_with("get /search?"));
        assert!(request.contains(&format!("authorization: bearer {token}")));
    }
}

#[tokio::test]
async fn tvdb_refreshes_only_once_on_repeated_401() {
    let login = (200, None, r#"{"data":{"token":"token"}}"#);
    let rejected = (401, None, "");
    let server = MockServer::start([login, rejected, login, rejected]).await;
    let mut provider = TvdbProvider::new(
        "key".into(),
        server.client(),
        server.limiter.clone(),
        Default::default(),
    );
    server.connect(&mut provider.http);
    let query = MetadataSearchQuery::default();
    let error = provider.search(&query).await.unwrap_err();
    assert!(matches!(error, MetadataError::ValidationError(_)));
    assert!(error.to_string().contains("401"));
    assert_eq!(server.finish().await.len(), 4);
}

#[tokio::test]
async fn non_429_errors_are_not_retried() {
    let statuses = [400, 401, 403, 404, 500, 503];
    let replies = statuses.map(|status| (status, None, ""));
    let server = MockServer::start(replies).await;
    let tmdb = server.tmdb();
    for status in statuses {
        let error = tmdb
            .get_collection_metadata(&status.to_string(), None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(&format!("HTTP {status}")));
    }
    assert_eq!(server.finish().await.len(), statuses.len());
}

#[tokio::test]
async fn cancellation_aborts_429_wait_and_preserves_shared_cooldown() {
    let server = MockServer::start([(429, Some(30), "")]).await;
    let (tx, rx) = watch::channel(false);
    let bundle = ProviderBundle {
        tmdb: Some(Arc::new(server.tmdb())),
        ..Default::default()
    };
    let job = bundle.clone().with_cancellation(rx);
    let provider = job
        .available()
        .next()
        .unwrap()
        .tmdb_collection_provider()
        .unwrap();
    let sibling = bundle.tmdb.unwrap();
    assert!(sibling.http.cancel_rx.is_none());

    let mut req_fut = std::pin::pin!(provider.get_collection_metadata("1", None));
    // Wake solely on socket readiness until the client records the shared 429 cooldown.
    timeout(
        TIMEOUT,
        std::future::poll_fn(|cx| {
            assert!(req_fut.as_mut().poll(cx).is_pending());
            if sibling.http.rate_limiter.cooldown_remaining().is_some() {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        }),
    )
    .await
    .unwrap();
    assert_eq!(server.finish().await.len(), 1);
    tx.send(true).unwrap();
    let error = timeout(Duration::from_millis(100), req_fut)
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.is_cancelled());
    assert!(!error.is_retryable());
    assert!(error.to_string().contains("取消"));
    assert!(sibling.http.rate_limiter.cooldown_remaining().is_some());
    let acquire = sibling.http.rate_limiter.acquire(None);
    assert!(timeout(Duration::from_millis(10), acquire).await.is_err());
}

#[tokio::test]
async fn simultaneous_clients_share_one_successful_get() -> ProviderResult<()> {
    let server = MockServer::start([COLLECTION]).await;
    let a = server.tmdb();
    let b = server.tmdb();
    let (one, two, three) = tokio::try_join!(
        a.get_collection_metadata("1", Some("en")),
        b.get_collection_metadata("1", Some("en")),
        a.get_collection_metadata("1", Some("en")),
    )?;
    for result in [one, two, three] {
        assert_eq!(result.title.as_deref(), Some("Example"));
    }
    assert_eq!(server.finish().await.len(), 1);
    Ok(())
}

#[tokio::test]
async fn bangumi_episode_cooldown_is_scoped_to_subject_type_page_and_auth() -> ProviderResult<()> {
    use crate::bangumi::BangumiProvider;

    let page = serde_json::json!({
        "total": 101,
        "data": vec![serde_json::json!({"id":1,"ep":99}); 100]
    });
    let server = MockServer::start([
        (503, None, String::new()),
        (200, None, page.to_string()),
        (504, None, String::new()),
        (502, None, String::new()),
        (500, None, String::new()),
    ])
    .await;
    let mut public = BangumiProvider::new(None, server.client(), server.limiter.clone());
    server.connect(&mut public.http);
    for episode in 1..=12 {
        let id = format!("621073:1:{episode}");
        let error = public
            .get_metadata(&id, MediaType::Episode, None)
            .await
            .unwrap_err();
        assert!(matches!(error, MetadataError::TransientGateway(_)));
        assert!(error.to_string().contains("503"));
    }

    let mut authenticated = BangumiProvider::new(
        Some("token".into()),
        server.client(),
        server.limiter.clone(),
    );
    server.connect(&mut authenticated.http);
    for (provider, id, status) in [
        (&public, "621074:1:1", "504"),
        (&public, "621074:1:2", "504"),
        (&public, "621073:0:1", "502"),
        (&authenticated, "621073:1:1", "500"),
    ] {
        let error = provider
            .get_metadata(id, MediaType::Episode, None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(status), "{error}");
    }

    let requests = server.finish().await;
    assert_eq!(requests.len(), 5);
    for (request, query) in requests.iter().zip([
        "subject_id=621073&type=0&limit=100&offset=0",
        "subject_id=621074&type=0&limit=100&offset=0",
        "subject_id=621074&type=0&limit=100&offset=100",
        "subject_id=621073&type=1&limit=100&offset=0",
        "subject_id=621073&type=0&limit=100&offset=0",
    ]) {
        assert!(
            request
                .raw
                .starts_with(&format!("GET /v0/episodes?{query} "))
        );
    }
    Ok(())
}

#[tokio::test]
async fn simultaneous_forced_refreshes_share_one_fetch_and_clear_cooldown() -> ProviderResult<()> {
    let server = MockServer::start([(503, None, ""), COLLECTION, (502, None, "")]).await;
    let normal = server.tmdb();
    let mut forced = server.tmdb();
    forced.http.bypass_cache = true;
    for _ in 0..2 {
        let error = normal.get_collection_metadata("1", None).await.unwrap_err();
        assert!(matches!(error, MetadataError::TransientGateway(_)));
    }

    let permit = server.limiter.acquire(None).await;
    let leader = forced.get_collection_metadata("1", None);
    let follower = forced.get_collection_metadata("1", None);
    tokio::pin!(leader, follower);
    assert!(futures_util::poll!(&mut leader).is_pending());
    assert!(futures_util::poll!(&mut follower).is_pending());
    drop(permit);
    let (first, second) = tokio::try_join!(leader, follower)?;
    for item in [
        first,
        second,
        normal.get_collection_metadata("1", None).await?,
    ] {
        assert_eq!(item.title.as_deref(), Some("Example"));
    }
    // A failed manual refresh must report its error and preserve valid data.
    assert!(matches!(
        forced.get_collection_metadata("1", None).await,
        Err(MetadataError::TransientGateway(_))
    ));
    assert_eq!(
        normal
            .get_collection_metadata("1", None)
            .await?
            .title
            .as_deref(),
        Some("Example")
    );
    assert_eq!(server.finish().await.len(), 3);
    Ok(())
}

#[tokio::test]
async fn permanent_upstream_failures_do_not_start_a_cooldown() -> ProviderResult<()> {
    let server = MockServer::start([(401, None, ""), (501, None, ""), COLLECTION]).await;
    let normal = server.tmdb();
    for code in [401, 501] {
        let error = normal.get_collection_metadata("1", None).await.unwrap_err();
        assert!(!error.is_retryable());
        assert!(error.to_string().contains(&code.to_string()));
    }
    normal.get_collection_metadata("1", None).await?;
    assert_eq!(server.finish().await.len(), 3);
    Ok(())
}

#[tokio::test]
async fn caches_missing_art_but_retries_invalid_json() -> ProviderResult<()> {
    let server = MockServer::start([(404, None, ""), (200, None, "{"), COLLECTION]).await;
    let tmdb = server.tmdb();
    for _ in 0..3 {
        let result = tmdb.get_images("1", MediaType::Movie).await;
        assert!(matches!(result, Err(MetadataError::NotFound(_))));
    }
    assert!(tmdb.get_collection_metadata("1", None).await.is_err());
    tmdb.get_collection_metadata("1", None).await?;
    assert_eq!(server.finish().await.len(), 3);
    Ok(())
}

#[tokio::test]
async fn cancelling_waiter_leaves_leader_and_its_cache_entry_intact() -> anyhow::Result<()> {
    let server = MockServer::start([COLLECTION]).await;
    let provider = server.tmdb();
    let mut other = server.tmdb();
    let (tx, rx) = watch::channel(false);
    other.http.cancel_rx = Some(rx);
    let permit = server.limiter.acquire(None).await;
    let leader = provider.get_collection_metadata("1", Some("en"));
    let waiter = other.get_collection_metadata("1", Some("en"));
    tokio::pin!(leader, waiter);
    assert!(futures_util::poll!(&mut leader).is_pending());
    assert!(futures_util::poll!(&mut waiter).is_pending());
    tx.send(true)?;
    assert!(matches!(
        timeout(TIMEOUT, waiter).await?,
        Err(MetadataError::Cancelled(_))
    ));
    drop(permit);
    assert_eq!(leader.await?.title.as_deref(), Some("Example"));
    provider.get_collection_metadata("1", Some("en")).await?;
    assert_eq!(server.finish().await.len(), 1);
    Ok(())
}

#[tokio::test]
async fn tmdb_three_episodes_share_full_season_details() -> ProviderResult<()> {
    let season = r#"{"season_number":1,"episodes":[
        {"id":11,"season_number":1,"episode_number":1,"name":"First","overview":"Intro",
         "air_date":"2023-06-07","runtime":45,"vote_average":8.5,"still_path":"/still.jpg",
         "guest_stars":[{"id":50,"name":"Guest","character":"Doctor"}],
         "crew":[{"id":51,"job":"Director","name":"Director"},{"id":52,"job":"Writer","name":"Writer"}]},
        {"id":12,"season_number":1,"episode_number":2,"name":"Second","overview":"Middle"},
        {"id":13,"season_number":1,"episode_number":3,"name":"Third","overview":"End"}
    ]}"#;
    let server = MockServer::start([(200, None, season)]).await;
    let tmdb = server.tmdb();
    let first = tmdb
        .get_metadata("42:1:1", MediaType::Episode, Some("en"))
        .await?;
    assert_eq!(first.title.as_deref(), Some("First"));
    assert_eq!(first.overview.as_deref(), Some("Intro"));
    assert_eq!(first.premiere_date.as_deref(), Some("2023-06-07"));
    assert_eq!(first.runtime_minutes, Some(45));
    assert_eq!(first.community_rating, Some(8.5));
    assert!(
        first
            .primary_image_url
            .as_deref()
            .is_some_and(|url| url.ends_with("/still.jpg"))
    );
    assert_eq!(first.actors[0].name, "Guest");
    assert_eq!(first.actors[0].role.as_deref(), Some("Doctor"));
    assert_eq!(first.directors[0].provider_ids["Tmdb"], "51");
    assert_eq!(first.writers[0].name, "Writer");
    assert_eq!(first.provider_ids["TmdbSeries"], "42");
    for (id, title) in [("42:1:2", "Second"), ("42:1:3", "Third")] {
        let detail = tmdb
            .get_metadata(id, MediaType::Episode, Some("en"))
            .await?;
        assert_eq!(detail.title.as_deref(), Some(title));
    }
    let requests = server.finish().await;
    assert_eq!(requests.len(), 1);
    assert!(requests[0].raw.starts_with("GET /tv/42/season/1?"));
    assert!(requests[0].raw.contains("language=en"));
    Ok(())
}

#[tokio::test]
async fn tmdb_language_fallback_is_cached_per_season_and_fills_only_blanks() -> ProviderResult<()> {
    let localized = r#"{"episodes":[
        {"id":11,"episode_number":1,"name":"Uno","overview":""},
        {"id":12,"episode_number":2,"name":"","overview":"Texto"}]}"#;
    let fallback = r#"{"episodes":[
        {"id":11,"episode_number":1,"name":"First","overview":"Intro"},
        {"id":12,"episode_number":2,"name":"Second","overview":"Middle"}]}"#;
    let server = MockServer::start([(200, None, localized), (200, None, fallback)]).await;
    let tmdb = server.tmdb();
    for (id, title, text) in [("42:1:1", "Uno", "Intro"), ("42:1:2", "Second", "Texto")] {
        let detail = tmdb
            .get_metadata(id, MediaType::Episode, Some("es"))
            .await?;
        assert_eq!(detail.title.as_deref(), Some(title));
        assert_eq!(detail.overview.as_deref(), Some(text));
    }
    let requests = server.finish().await;
    assert_eq!(requests.len(), 2);
    assert!(requests[0].raw.contains("language=es"));
    assert!(requests[1].raw.contains("language=en-US"));
    Ok(())
}

#[tokio::test]
async fn cancelled_leader_hands_request_to_waiter() -> anyhow::Result<()> {
    let server = MockServer::start([COLLECTION]).await;
    let mut first = server.tmdb();
    let second = server.tmdb();
    let (tx, rx) = watch::channel(false);
    first.http.cancel_rx = Some(rx);
    let permit = server.limiter.acquire(None).await;
    let leader = first.get_collection_metadata("1", None);
    let waiter = second.get_collection_metadata("1", None);
    tokio::pin!(leader, waiter);
    assert!(futures_util::poll!(&mut leader).is_pending());
    assert!(futures_util::poll!(&mut waiter).is_pending());
    tx.send(true)?;
    assert!(matches!(
        timeout(TIMEOUT, leader).await?,
        Err(MetadataError::Cancelled(_))
    ));
    drop(permit);
    let result = timeout(TIMEOUT, waiter).await??;
    assert_eq!(result.title.as_deref(), Some("Example"));
    assert_eq!(server.finish().await.len(), 1);
    Ok(())
}

#[tokio::test]
async fn cached_tvdb_search_skips_reauthentication_and_separates_years() -> ProviderResult<()> {
    let login = (200, None, r#"{"data":{"token":"session"}}"#);
    let hits = (200, None, r#"{"data":[{"tvdb_id":"42","name":"Example"}]}"#);
    let server = MockServer::start([login, hits, login, hits]).await;
    let mut query = MetadataSearchQuery {
        name: "Example".into(),
        year: Some(2020),
        ..Default::default()
    };
    for year in [2020, 2020, 2021] {
        query.year = Some(year);
        let mut provider = TvdbProvider::new(
            "key".into(),
            server.client(),
            server.limiter.clone(),
            Default::default(),
        );
        server.connect(&mut provider.http);
        let results = provider.search(&query).await?;
        assert_eq!(results[0].external_id, "42");
    }
    let requests = server.finish().await;
    assert_eq!(requests.len(), 4);
    assert!(requests[1].raw.contains("year=2020"));
    assert!(requests[3].raw.contains("year=2021"));
    Ok(())
}

#[tokio::test]
async fn without_response_cache_bypasses_reads_and_refreshes_shared_cache() -> ProviderResult<()> {
    let first_reply = (200, None, r#"{"id":1,"name":"Stale"}"#);
    let fresh_reply = (200, None, r#"{"id":1,"name":"Fresh"}"#);
    let server = MockServer::start([first_reply, fresh_reply]).await;
    let bundle = ProviderBundle {
        tmdb: Some(Arc::new(server.tmdb())),
        ..Default::default()
    };
    let cached = bundle.tmdb.as_ref().unwrap();
    assert_eq!(
        cached
            .get_collection_metadata("1", Some("en"))
            .await?
            .title
            .as_deref(),
        Some("Stale")
    );
    let bypassed = bundle.clone().without_response_cache();
    assert_eq!(
        bypassed
            .tmdb
            .as_ref()
            .unwrap()
            .get_collection_metadata("1", Some("en"))
            .await?
            .title
            .as_deref(),
        Some("Fresh")
    );
    // Subsequent normal readers observe the refreshed value without another hit.
    assert_eq!(
        cached
            .get_collection_metadata("1", Some("en"))
            .await?
            .title
            .as_deref(),
        Some("Fresh")
    );
    assert_eq!(server.finish().await.len(), 2);
    Ok(())
}

#[tokio::test]
async fn tmdb_cross_language_and_alias_searches_clear_auto_match_threshold() -> ProviderResult<()> {
    let zh_spirited = (
        200,
        None,
        r#"{"results":[{"id":129,"title":"千与千寻","original_title":"千と千尋の神隠し","release_date":"2001-07-20"}]}"#,
    );
    let en_spirited = (
        200,
        None,
        r#"{"results":[{"id":129,"title":"Spirited Away","original_title":"千と千尋の神隠し","release_date":"2001-07-20"}]}"#,
    );
    let zh_inception = (
        200,
        None,
        r#"{"results":[{"id":27205,"title":"盗梦空间","original_title":"Inception","release_date":"2010-07-15"}]}"#,
    );
    let tw_inception = (
        200,
        None,
        r#"{"results":[{"id":27205,"title":"全面啟動","original_title":"Inception","release_date":"2010-07-15"}]}"#,
    );
    let alt_inception = (
        200,
        None,
        r#"{"id":27205,"titles":[{"iso_3166_1":"HK","title":"潛行凶間"}]}"#,
    );
    let unrelated = (
        200,
        None,
        r#"{"results":[{"id":999,"title":"Completely Different","original_title":"Completely Different","release_date":"2020-01-01"}]}"#,
    );
    let empty_alt = (200, None, r#"{"id":999,"titles":[]}"#);

    let server = MockServer::start([
        zh_spirited,
        en_spirited,
        zh_inception,
        tw_inception,
        zh_inception,
        tw_inception,
        alt_inception,
        unrelated,
        unrelated,
        empty_alt,
    ])
    .await;
    let tmdb = server.tmdb();

    // 1. English filename on zh-CN library -> matched via en-US search
    let q_en = MetadataSearchQuery {
        name: "Spirited Away".into(),
        year: Some(2001),
        media_type: Some(MediaType::Movie),
        language: Some("zh-CN".into()),
        ..Default::default()
    };
    let hits_en = tmdb.search(&q_en).await?;
    assert_eq!(hits_en[0].external_id, "129");
    assert_eq!(hits_en[0].name, "千与千寻");
    assert!(score_search_result(&q_en, &hits_en[0]) >= MIN_AUTO_MATCH_SCORE);

    // 2. Taiwan title in Simplified Chinese -> matched via zh-TW + fast2s
    let q_tw = MetadataSearchQuery {
        name: "全面启动".into(),
        year: Some(2010),
        media_type: Some(MediaType::Movie),
        language: Some("zh-CN".into()),
        ..Default::default()
    };
    let hits_tw = tmdb.search(&q_tw).await?;
    assert_eq!(hits_tw[0].external_id, "27205");
    assert!(score_search_result(&q_tw, &hits_tw[0]) >= MIN_AUTO_MATCH_SCORE);

    // 3. Hong Kong alias -> matched via /alternative_titles
    let q_hk = MetadataSearchQuery {
        name: "潜行凶间".into(),
        year: Some(2010),
        media_type: Some(MediaType::Movie),
        language: Some("zh-CN".into()),
        ..Default::default()
    };
    let hits_hk = tmdb.search(&q_hk).await?;
    assert_eq!(hits_hk[0].external_id, "27205");
    assert!(score_search_result(&q_hk, &hits_hk[0]) >= MIN_AUTO_MATCH_SCORE);

    // 4. Truly unrelated search hit stays below threshold even after alias checks
    let q_miss = MetadataSearchQuery {
        name: "Missing Title".into(),
        year: Some(2020),
        media_type: Some(MediaType::Movie),
        language: Some("zh-CN".into()),
        ..Default::default()
    };
    let hits_miss = tmdb.search(&q_miss).await?;
    assert!(score_search_result(&q_miss, &hits_miss[0]) < MIN_AUTO_MATCH_SCORE);

    let requests = server.finish().await;
    assert_eq!(requests.len(), 10);
    assert!(requests[1].raw.contains("language=en-US"));
    assert!(requests[3].raw.contains("language=zh-TW"));
    assert!(
        requests[6]
            .raw
            .starts_with("GET /movie/27205/alternative_titles?")
    );
    Ok(())
}

#[tokio::test]
async fn tvdb_search_matches_chinese_translations_aliases_and_preserves_remote_ids()
-> ProviderResult<()> {
    let login = (200, None, r#"{"data":{"token":"session"}}"#);
    let hits = (
        200,
        None,
        r#"{"data":[{
            "tvdb_id":"267440",
            "name":"Attack on Titan",
            "name_translated":"進擊的巨人",
            "translations":{"zho":"进击的巨人","jpn":"進撃の巨人"},
            "aliases":["Shingeki no Kyojin"],
            "remote_ids":[{"sourceName":"TheMovieDB.com","id":"1429"},{"sourceName":"IMDB","id":"tt2560140"}],
            "year":"2013"
        }]}"#,
    );
    let server = MockServer::start([login, hits]).await;
    let mut tvdb = TvdbProvider::new(
        "key".into(),
        server.client(),
        server.limiter.clone(),
        Default::default(),
    );
    server.connect(&mut tvdb.http);

    let query = MetadataSearchQuery {
        name: "进击的巨人".into(),
        year: Some(2013),
        media_type: Some(MediaType::Series),
        ..Default::default()
    };
    let results = tvdb.search(&query).await?;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].external_id, "267440");
    assert_eq!(
        results[0].provider_ids.get("Tmdb").map(String::as_str),
        Some("1429")
    );
    assert_eq!(
        results[0].provider_ids.get("Imdb").map(String::as_str),
        Some("tt2560140")
    );
    assert!(score_search_result(&query, &results[0]) >= MIN_AUTO_MATCH_SCORE);
    assert_eq!(server.finish().await.len(), 2);
    Ok(())
}

#[tokio::test]
async fn tmdb_alias_search_preserves_ties_in_both_result_orders() -> ProviderResult<()> {
    let query = MetadataSearchQuery {
        name: "Shared Alias".into(),
        year: Some(2025),
        media_type: Some(MediaType::Movie),
        language: Some("en-US".into()),
        ..Default::default()
    };
    for ids in [[30, 20, 10, 10], [10, 10, 20, 30]] {
        let results = ids.map(|id| {
            serde_json::json!({
                "id": id, "title": "Unrelated", "release_date": "2025-01-01"
            })
        });
        let page = serde_json::json!({"results": results}).to_string();
        let alias = r#"{"titles":[{"title":"Shared Alias"}]}"#;
        let server = MockServer::start([
            (200, None, page),
            (200, None, alias.to_owned()),
            (200, None, alias.to_owned()),
        ])
        .await;
        let hits = server.tmdb().search(&query).await?;
        let best = score_search_result(&query, &hits[0]);
        assert!(best >= MIN_AUTO_MATCH_SCORE);
        let mut tied: Vec<_> = hits
            .iter()
            .filter(|hit| score_search_result(&query, hit) == best)
            .map(|hit| hit.external_id.as_str())
            .collect();
        tied.sort_unstable();
        assert_eq!(tied, ["10", "20"]);
        let requests = server.finish().await;
        assert!(
            requests[1]
                .raw
                .starts_with("GET /movie/10/alternative_titles?")
        );
        assert!(
            requests[2]
                .raw
                .starts_with("GET /movie/20/alternative_titles?")
        );
    }
    Ok(())
}

#[tokio::test]
async fn tmdb_incomplete_alias_search_does_not_return_an_unmatched_candidate() {
    let weak_hit = (
        200,
        None,
        r#"{"results":[{"id":999,"title":"Completely Different"}]}"#,
    );
    for (language, expected) in [
        ("zh-CN", "language=en-US"),
        ("en-US", "/movie/999/alternative_titles"),
    ] {
        let server = MockServer::start([weak_hit, (503, None, "{}")]).await;
        let query = MetadataSearchQuery {
            name: "Missing Title".into(),
            media_type: Some(MediaType::Movie),
            language: Some(language.into()),
            ..Default::default()
        };
        let result = server.tmdb().search(&query).await;
        assert!(matches!(result, Err(error) if error.is_retryable()));
        assert!(server.finish().await[1].raw.contains(expected));
    }
}

#[tokio::test]
async fn tvdb_rejects_empty_and_whitespace_login_tokens_without_caching() -> anyhow::Result<()> {
    for body in [
        r#"{"data":{"token":""}}"#,
        r#"{"data":{"token":"   \t\n "}}"#,
    ] {
        let server = MockServer::start([(200, None, body)]).await;
        let cache = TvdbTokenCache::default();
        let mut provider = TvdbProvider::new(
            "key".into(),
            server.client(),
            server.limiter.clone(),
            cache.clone(),
        );
        server.connect(&mut provider.http);

        let err = provider
            .search(&MetadataSearchQuery::default())
            .await
            .unwrap_err();
        assert!(matches!(err, MetadataError::BadGateway(_)), "{err:?}");
        assert!(
            cache
                .read()
                .await
                .as_ref()
                .is_none_or(|(_, slot)| slot.get().is_none()),
            "empty or whitespace token must never be cached in OnceCell"
        );
        assert_eq!(server.finish().await.len(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn tvdb_login_failure_backoff_prevents_hammering_and_isolates_api_key_change()
-> anyhow::Result<()> {
    let server = MockServer::start([
        (401, None, ""),
        (200, None, r#"{"data":{"token":"fresh-jwt"}}"#),
        (200, None, r#"{"data":[{"tvdb_id":"7","name":"Ok"}]}"#),
    ])
    .await;
    let token_cache = TvdbTokenCache::default();
    let backoff = Arc::new(crate::tvdb::TvdbLoginBackoff::default());
    let query = MetadataSearchQuery {
        name: "Ok".into(),
        ..Default::default()
    };

    let make_provider = |api_key: &str| {
        let mut p = TvdbProvider::with_login_backoff(
            api_key.into(),
            server.client(),
            server.limiter.clone(),
            token_cache.clone(),
            backoff.clone(),
        );
        server.connect(&mut p.http);
        p
    };

    // First broken-key attempt hits /login once; subsequent items fail fast without hitting /login.
    for _ in 0..3 {
        let err = make_provider("broken-key")
            .search(&query)
            .await
            .unwrap_err();
        assert!(matches!(err, MetadataError::ValidationError(_)), "{err:?}");
    }
    assert!(
        server.limiter.cooldown_remaining().is_none(),
        "permanent 401 login failure must not trigger shared transient rate-limiter cooldown"
    );

    // Switching API keys immediately isolates and clears the previous key's failure backoff.
    let hits = make_provider("working-key").search(&query).await?;
    assert_eq!(hits[0].external_id, "7");

    let requests = server.finish().await;
    assert_eq!(requests.len(), 3);
    assert!(requests[0].raw.starts_with("POST /login "));
    assert!(requests[0].raw.ends_with(r#"{"apikey":"broken-key"}"#));
    assert!(requests[1].raw.starts_with("POST /login "));
    assert!(requests[1].raw.ends_with(r#"{"apikey":"working-key"}"#));
    assert!(
        requests[2]
            .raw
            .to_ascii_lowercase()
            .contains("authorization: bearer fresh-jwt")
    );
    Ok(())
}

async fn serve_oversized_tvdb_login(listener: TcpListener) {
    for chunked in [false, true] {
        let (mut socket, _) = listener.accept().await.unwrap();
        let _ = read_request(&mut socket).await;
        if !chunked {
            let declared = MAX_TVDB_LOGIN_JSON_BYTES + 128;
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {declared}\r\nConnection: close\r\n\r\n"
            );
            let _ = socket.write_all(head.as_bytes()).await;
            continue;
        }
        let _ = socket
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
            )
            .await;
        let block = vec![b'x'; 16 * 1024];
        let head = format!("{:x}\r\n", block.len());
        // 5 * 16 KiB = 80 KiB > MAX_TVDB_LOGIN_JSON_BYTES (64 KiB).
        for _ in 0..5 {
            let ok = socket.write_all(head.as_bytes()).await.is_ok()
                && socket.write_all(&block).await.is_ok()
                && socket.write_all(b"\r\n").await.is_ok();
            if !ok {
                break;
            }
        }
        let _ = socket.write_all(b"0\r\n\r\n").await;
    }
}

#[tokio::test]
async fn tvdb_login_rejects_oversized_64kib_response_body() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let base_url = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(serve_oversized_tvdb_login(listener));
    let client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(5))
        .build()?;

    for key in ["key-declared", "key-chunked"] {
        let cache = TvdbTokenCache::default();
        let mut provider = TvdbProvider::new(
            key.into(),
            client.clone(),
            Arc::new(ProviderRateLimiter::new(1, Duration::ZERO)),
            cache.clone(),
        );
        provider.http.base_url.clone_from(&base_url);
        provider.http.cache = Arc::default();

        let err = provider
            .search(&MetadataSearchQuery::default())
            .await
            .unwrap_err();
        assert!(matches!(err, MetadataError::BadGateway(_)), "{err:?}");
        assert!(
            cache
                .read()
                .await
                .as_ref()
                .is_none_or(|(_, slot)| slot.get().is_none())
        );
    }
    server.await?;
    Ok(())
}

fn season_json(version: &str) -> String {
    let episodes: Vec<_> = (1..=10)
        .map(|ep| {
            serde_json::json!({
                "id": 100 + ep,
                "season_number": 1,
                "episode_number": ep,
                "name": format!("Ep{ep}-{version}"),
                "overview": format!("Overview {ep} {version}")
            })
        })
        .collect();
    serde_json::json!({
        "season_number": 1,
        "episodes": episodes,
    })
    .to_string()
}

#[tokio::test]
async fn task_scoped_refresh_reuses_season_within_task_isolates_tasks_and_preserves_global_cache()
-> ProviderResult<()> {
    let server = MockServer::start([
        (200, None, season_json("V1")),
        (200, None, season_json("V2")),
    ])
    .await;
    let bundle = ProviderBundle {
        tmdb: Some(Arc::new(server.tmdb())),
        ..Default::default()
    };
    let task_a = bundle.clone().with_task_scoped_refresh();
    let task_b = bundle.clone().with_task_scoped_refresh();

    let tmdb_a = task_a
        .tmdb
        .as_ref()
        .ok_or_else(|| MetadataError::InternalError("missing tmdb".into()))?;
    let tmdb_b = task_b
        .tmdb
        .as_ref()
        .ok_or_else(|| MetadataError::InternalError("missing tmdb".into()))?;
    let normal = bundle
        .tmdb
        .as_ref()
        .ok_or_else(|| MetadataError::InternalError("missing tmdb".into()))?;

    // Task A fetches Season 1 once and reuses it across 10 sequential episode calls.
    for ep in 1..=10 {
        let detail = tmdb_a
            .get_metadata(&format!("42:1:{ep}"), MediaType::Episode, Some("en"))
            .await?;
        assert_eq!(detail.title.as_deref(), Some(format!("Ep{ep}-V1").as_str()));
    }

    // Independent Task B immediately refetches fresh V2 without waiting for any clock advance.
    for ep in 1..=2 {
        let detail = tmdb_b
            .get_metadata(&format!("42:1:{ep}"), MediaType::Episode, Some("en"))
            .await?;
        assert_eq!(detail.title.as_deref(), Some(format!("Ep{ep}-V2").as_str()));
    }

    // Task A's late read still sees V1 from its own task map and never overwrites global V2.
    let late_a = tmdb_a
        .get_metadata("42:1:1", MediaType::Episode, Some("en"))
        .await?;
    assert_eq!(late_a.title.as_deref(), Some("Ep1-V1"));

    let global_normal = normal
        .get_metadata("42:1:1", MediaType::Episode, Some("en"))
        .await?;
    assert_eq!(global_normal.title.as_deref(), Some("Ep1-V2"));

    assert_eq!(server.finish().await.len(), 2);
    Ok(())
}

#[tokio::test]
async fn task_scoped_refresh_reuses_404_and_never_caches_502_or_cancelled() -> anyhow::Result<()> {
    let server = MockServer::start([
        (404, None, ""),
        (502, None, ""),
        (200, None, r#"{"id":502,"name":"Recovered"}"#),
        (200, None, r#"{"id":999,"name":"AfterCancel"}"#),
    ])
    .await;
    let bundle = ProviderBundle {
        tmdb: Some(Arc::new(server.tmdb())),
        ..Default::default()
    };

    // 404 Missing reuses within the same task; 502 never populates the task map.
    let task_a = bundle.clone().with_task_scoped_refresh();
    let tmdb_a = task_a
        .tmdb
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("missing tmdb"))?;
    for _ in 0..2 {
        assert!(matches!(
            tmdb_a.get_collection_metadata("404", None).await,
            Err(MetadataError::NotFound(_))
        ));
    }
    assert!(matches!(
        tmdb_a.get_collection_metadata("502", None).await,
        Err(MetadataError::TransientGateway(_))
    ));
    for _ in 0..2 {
        assert_eq!(
            tmdb_a
                .get_collection_metadata("502", None)
                .await?
                .title
                .as_deref(),
            Some("Recovered")
        );
    }

    // Cancelled never populates task cache, and still aborts even after cache fill.
    let (tx, rx) = watch::channel(true);
    let task_cancel = bundle
        .clone()
        .with_cancellation(rx)
        .with_task_scoped_refresh();
    let tmdb_cancel = task_cancel
        .tmdb
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("missing tmdb"))?;
    assert!(matches!(
        tmdb_cancel.get_collection_metadata("999", None).await,
        Err(MetadataError::Cancelled(_))
    ));
    tx.send(false)?;
    assert_eq!(
        tmdb_cancel
            .get_collection_metadata("999", None)
            .await?
            .title
            .as_deref(),
        Some("AfterCancel")
    );
    tx.send(true)?;
    assert!(matches!(
        tmdb_cancel.get_collection_metadata("999", None).await,
        Err(MetadataError::Cancelled(_))
    ));

    assert_eq!(server.finish().await.len(), 4);
    Ok(())
}

#[tokio::test]
async fn task_scoped_refresh_coalesces_concurrent_in_flight_requests_then_reuses_in_task()
-> ProviderResult<()> {
    let server = MockServer::start([(200, None, season_json("Coalesced"))]).await;
    let bundle = ProviderBundle {
        tmdb: Some(Arc::new(server.tmdb())),
        ..Default::default()
    };
    let task = bundle.with_task_scoped_refresh();
    let tmdb = task
        .tmdb
        .as_ref()
        .ok_or_else(|| MetadataError::InternalError("missing tmdb".into()))?;

    let permit = server.limiter.acquire(None).await;
    let ep1 = tmdb.get_metadata("42:1:1", MediaType::Episode, Some("en"));
    let ep2 = tmdb.get_metadata("42:1:2", MediaType::Episode, Some("en"));
    tokio::pin!(ep1, ep2);
    assert!(futures_util::poll!(&mut ep1).is_pending());
    assert!(futures_util::poll!(&mut ep2).is_pending());
    drop(permit);

    let (first, second) = tokio::try_join!(ep1, ep2)?;
    assert_eq!(first.title.as_deref(), Some("Ep1-Coalesced"));
    assert_eq!(second.title.as_deref(), Some("Ep2-Coalesced"));

    let third = tmdb
        .get_metadata("42:1:3", MediaType::Episode, Some("en"))
        .await?;
    assert_eq!(third.title.as_deref(), Some("Ep3-Coalesced"));
    assert_eq!(server.finish().await.len(), 1);
    Ok(())
}
