use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use crate::error::{MetadataError, ProviderResult};
use emby_core::concurrency::{lock_unpoisoned, until_cancelled};
use reqwest::header::HeaderValue;
use reqwest::{Client, Response, StatusCode};
use tokio::sync::watch;

use crate::provider::{
    MediaType, MetadataProvider, MetadataResult, MetadataSearchQuery, MetadataSearchResult,
    RemoteImageResult,
};

const LIMIT: usize = 25 * 1024 * 1024;
const MAX_CACHED_CLIENTS: usize = 16;

static SHARED_CLIENTS: OnceLock<Mutex<HashMap<u64, Client>>> = OnceLock::new();

pub struct PosterizarrClientConfig<'a> {
    pub server_url: &'a str,
    pub api_key: &'a str,
    pub timeout_ms: u64,
}

#[derive(Clone)]
pub struct PosterizarrImageFetcher {
    server_url: String,
    client: Client,
    api_key: Option<HeaderValue>,
    pub(crate) cancel_rx: Option<watch::Receiver<bool>>,
}

#[derive(Debug)]
pub enum PosterizarrFetchResult {
    Hit {
        bytes: Vec<u8>,
        content_type: &'static str,
    },
    Miss,
    Cancelled(String),
    Error(String),
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct AssetIds {
    pub tmdb: Option<u64>,
    pub tvdb: Option<u64>,
    pub season: Option<i32>,
    pub episode: Option<i32>,
}

fn normalized_timeout_ms(timeout_ms: u64) -> u64 {
    timeout_ms.clamp(1000, 30000)
}

fn api_key_header(key: &str) -> Result<Option<HeaderValue>, &'static str> {
    if key.is_empty() {
        return Ok(None);
    }
    let mut value = HeaderValue::from_str(key).map_err(|_| "Invalid API key")?;
    value.set_sensitive(true);
    Ok(Some(value))
}

fn base_client_builder(timeout_ms: u64) -> reqwest::ClientBuilder {
    Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_millis(timeout_ms))
        .connect_timeout(Duration::from_secs(10))
        .tcp_keepalive(Duration::from_secs(30))
        .pool_idle_timeout(Duration::from_secs(20))
}

/// Reuse keyless HTTP connection pools keyed only by normalized timeout so
/// per-job `PosterizarrImageFetcher` creation and API key rotation never
/// rebuild or flush transport pools. Preserves LAN self-hosted access,
/// `.no_proxy()`, and `.redirect(Policy::none())`.
pub fn shared_http_client(timeout_ms: u64) -> Result<Client, &'static str> {
    let clamped = normalized_timeout_ms(timeout_ms);
    let cache = SHARED_CLIENTS.get_or_init(|| Mutex::new(HashMap::new()));
    if let Some(existing) = lock_unpoisoned(cache).get(&clamped).cloned() {
        return Ok(existing);
    }
    let built = base_client_builder(clamped)
        .build()
        .map_err(|_| "Cannot initialize HTTP client")?;
    let mut guard = lock_unpoisoned(cache);
    if let Some(existing) = guard.get(&clamped) {
        return Ok(existing.clone());
    }
    if guard.len() >= MAX_CACHED_CLIENTS {
        guard.clear();
    }
    guard.insert(clamped, built.clone());
    Ok(built)
}

pub fn http_client(timeout_ms: u64, key: &str) -> Result<Client, &'static str> {
    if key.is_empty() {
        return shared_http_client(timeout_ms);
    }
    let mut headers = reqwest::header::HeaderMap::new();
    if let Some(value) = api_key_header(key)? {
        headers.insert("x-api-key", value);
    }
    base_client_builder(normalized_timeout_ms(timeout_ms))
        .default_headers(headers)
        .build()
        .map_err(|_| "Cannot initialize HTTP client")
}

fn signature(data: &[u8]) -> Option<&'static str> {
    if data.starts_with(b"\xff\xd8\xff") {
        Some("image/jpeg")
    } else if data.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if data.starts_with(b"RIFF") && data.get(8..12) == Some(b"WEBP") {
        Some("image/webp")
    } else if data.starts_with(b"GIF87a") || data.starts_with(b"GIF89a") {
        Some("image/gif")
    } else {
        None
    }
}

fn is_non_image_content_type(content_type: Option<&str>) -> bool {
    let Some(raw) = content_type else {
        return false;
    };
    let mime = raw
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    mime.starts_with("text/")
        || matches!(
            mime.as_str(),
            "application/json"
                | "application/problem+json"
                | "application/xml"
                | "application/xhtml+xml"
                | "application/javascript"
        )
}

pub async fn read_asset(mut response: Response) -> Result<(Vec<u8>, &'static str), &'static str> {
    if response.status() != StatusCode::OK {
        return Err("Asset request failed");
    }
    if response.content_length().is_some_and(|n| n > LIMIT as u64) {
        return Err("Asset too large");
    }
    let non_image_content_type = is_non_image_content_type(
        response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| "Asset read failed")? {
        if chunk.len() > LIMIT - bytes.len() {
            return Err("Asset too large");
        }
        bytes.extend_from_slice(&chunk);
    }
    let mime = match signature(&bytes) {
        Some(mime) => mime,
        None if non_image_content_type => return Err("Asset response is not an image"),
        None => return Err("Invalid raster image"),
    };
    Ok((bytes, mime))
}

fn asset(media: MediaType, kind: &str) -> Option<(&'static str, &'static str)> {
    match (media, kind) {
        (MediaType::Movie, "Primary") => Some(("movie", "poster")),
        (MediaType::Movie, "Backdrop") => Some(("movie", "background")),
        (MediaType::Series, "Primary") => Some(("show", "poster")),
        (MediaType::Series, "Backdrop") => Some(("show", "background")),
        (MediaType::Season, "Primary") => Some(("show", "season")),
        (MediaType::Episode, "Primary") => Some(("show", "titlecard")),
        _ => None,
    }
}

impl PosterizarrImageFetcher {
    pub fn new(config: PosterizarrClientConfig<'_>) -> Result<Self, &'static str> {
        let api_key = api_key_header(config.api_key)?;
        let client = shared_http_client(config.timeout_ms)?;
        Ok(Self {
            server_url: config.server_url.to_owned(),
            client,
            api_key,
            cancel_rx: None,
        })
    }

    pub async fn fetch_existing_asset(
        &self,
        media: MediaType,
        kind: &str,
        ids: &AssetIds,
        library: Option<&str>,
    ) -> PosterizarrFetchResult {
        use PosterizarrFetchResult::{Error, Hit, Miss};
        let Some((media_name, asset_type)) = asset(media, kind) else {
            return Error("Unsupported image type".into());
        };
        if (matches!(media, MediaType::Season | MediaType::Episode) && ids.season.is_none())
            || (media == MediaType::Episode && ids.episode.is_none())
        {
            return Error("Missing episode coordinates".into());
        }
        let (provider, id) = match (ids.tmdb, ids.tvdb) {
            (Some(id), _) => ("tmdb", id),
            (_, Some(id)) => ("tvdb", id),
            _ => return Miss,
        };
        let url = format!(
            "{}/api/provider/v1/asset/{media_name}/{id}",
            self.server_url
        );
        let request = |scope: Option<&str>| {
            let mut builder = self
                .client
                .get(&url)
                .query(&[
                    ("asset_type", asset_type),
                    ("provider", provider),
                    ("create", "false"),
                ])
                .query(&[("tmdb_id", ids.tmdb), ("tvdb_id", ids.tvdb)])
                .query(&[
                    ("season_number", ids.season),
                    ("episode_number", ids.episode),
                ])
                .query(&[("library", scope)]);
            if let Some(ref key) = self.api_key {
                builder = builder.header("x-api-key", key.clone());
            }
            builder.send()
        };
        let work = async {
            let mut response = request(None).await.map_err(|_| "Asset request failed")?;
            if response.status() == StatusCode::CONFLICT && library.is_some() {
                response = request(library)
                    .await
                    .map_err(|_| "Scoped asset request failed")?;
            }
            if matches!(
                response.status(),
                StatusCode::NOT_FOUND | StatusCode::NO_CONTENT
            ) {
                return Ok(Miss);
            }
            let (bytes, content_type) = read_asset(response).await?;
            Ok::<_, &'static str>(Hit {
                bytes,
                content_type,
            })
        };
        match until_cancelled(self.cancel_rx.as_ref(), work).await {
            None => PosterizarrFetchResult::Cancelled("Posterizarr request cancelled".into()),
            Some(Ok(result)) => result,
            Some(Err(e)) => Error(e.into()),
        }
    }
}

// Image-only provider. Artwork needs both parent IDs and coordinates, so it
// uses the dedicated hook instead of exposing an authenticated image URL.
#[async_trait::async_trait]
impl MetadataProvider for PosterizarrImageFetcher {
    fn name(&self) -> &str {
        "Posterizarr"
    }
    fn priority(&self) -> u32 {
        4
    }
    fn supports(&self, _: MediaType) -> bool {
        false
    }
    fn posterizarr(&self) -> Option<&PosterizarrImageFetcher> {
        Some(self)
    }
    fn cancel_rx(&self) -> Option<&tokio::sync::watch::Receiver<bool>> {
        self.cancel_rx.as_ref()
    }
    async fn search(&self, _: &MetadataSearchQuery) -> ProviderResult<Vec<MetadataSearchResult>> {
        Ok(Vec::new())
    }
    async fn get_metadata(
        &self,
        _: &str,
        _: MediaType,
        _: Option<&str>,
    ) -> ProviderResult<MetadataResult> {
        Err(MetadataError::NotFound("Image-only provider".into()))
    }
    async fn get_images(&self, _: &str, _: MediaType) -> ProviderResult<Vec<RemoteImageResult>> {
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    async fn run(statuses: &[u16]) -> anyhow::Result<PosterizarrFetchResult> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let fetcher = PosterizarrImageFetcher::new(PosterizarrClientConfig {
            server_url: &format!("http://{}", listener.local_addr()?),
            api_key: "test-key",
            timeout_ms: 2000,
        })
        .map_err(anyhow::Error::msg)?;
        let server = async {
            for (i, status) in statuses.iter().enumerate() {
                let (mut stream, _) = listener.accept().await?;
                let mut reader = BufReader::new(&mut stream);
                let mut headers = String::new();
                while !headers.ends_with("\r\n\r\n") {
                    assert_ne!(reader.read_line(&mut headers).await?, 0);
                }
                let url = headers.lines().next().unwrap_or_default();
                assert!(url.starts_with("GET /api/provider/v1/asset/show/12?"));
                assert!(url.contains("asset_type=titlecard") && url.contains("create=false"));
                assert!(url.contains("season_number=0") && url.contains("episode_number=4"));
                assert!(!url.contains("test-key"));
                assert!(headers.to_lowercase().contains("x-api-key: test-key"));
                assert_eq!(url.contains("library=TV+%26+HD"), i == 1);
                stream.write_all(format!("HTTP/1.1 {status} Reply\r\nContent-Length: 6\r\nConnection: close\r\n\r\nGIF89a").as_bytes()).await?;
            }
            Ok::<_, std::io::Error>(())
        };
        let ids = AssetIds {
            tmdb: Some(12),
            tvdb: Some(20),
            season: Some(0),
            episode: Some(4),
        };
        let fetch =
            fetcher.fetch_existing_asset(MediaType::Episode, "Primary", &ids, Some("TV & HD"));
        let (served, result) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(server, fetch)
        })
        .await?;
        served?;
        Ok(result)
    }

    #[tokio::test]
    async fn hits_misses_and_scoped_retry() -> anyhow::Result<()> {
        use PosterizarrFetchResult::*;
        assert!(matches!(
            run(&[200]).await?,
            Hit {
                content_type: "image/gif",
                ..
            }
        ));
        assert!(matches!(run(&[404]).await?, Miss));
        assert!(matches!(run(&[409, 200]).await?, Hit { .. }));
        assert!(matches!(run(&[409, 409]).await?, Error(_)));
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_wins_before_send() -> anyhow::Result<()> {
        let mut client = PosterizarrImageFetcher::new(PosterizarrClientConfig {
            server_url: "http://127.0.0.1:1",
            api_key: "",
            timeout_ms: 2000,
        })
        .map_err(anyhow::Error::msg)?;
        let (_tx, rx) = watch::channel(true);
        client.cancel_rx = Some(rx);
        let ids = AssetIds {
            tmdb: Some(12),
            ..Default::default()
        };
        let result = client
            .fetch_existing_asset(MediaType::Movie, "Primary", &ids, None)
            .await;
        assert!(matches!(result, PosterizarrFetchResult::Cancelled(_)));
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_mid_flight_returns_cancelled_variant() -> anyhow::Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let mut client = PosterizarrImageFetcher::new(PosterizarrClientConfig {
            server_url: &format!("http://{}", listener.local_addr()?),
            api_key: "",
            timeout_ms: 5000,
        })
        .map_err(anyhow::Error::msg)?;
        let (cancel_tx, cancel_rx) = watch::channel(false);
        client.cancel_rx = Some(cancel_rx);
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();

        let server = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await?;
            let _ = cancel_tx.send(true);
            let _ = release_rx.await;
            Ok::<_, std::io::Error>(())
        });

        let ids = AssetIds {
            tmdb: Some(12),
            ..Default::default()
        };
        let result = client
            .fetch_existing_asset(MediaType::Movie, "Primary", &ids, None)
            .await;
        let _ = release_tx.send(());
        let _ = server.await;
        assert!(matches!(result, PosterizarrFetchResult::Cancelled(_)));
        Ok(())
    }

    #[test]
    fn raster_signatures_and_kinds() {
        assert_eq!(signature(b"RIFF1234WEBP"), Some("image/webp"));
        assert_eq!(signature(b"\x89PNG\r\n\x1a\n"), Some("image/png"));
        assert_eq!(signature(b"\xff\xd8\xff"), Some("image/jpeg"));
        assert_eq!(signature(b"<html>"), None);
        assert_eq!(asset(MediaType::Season, "Backdrop"), None);
        assert_eq!(
            asset(MediaType::Series, "Backdrop"),
            Some(("show", "background"))
        );
        assert!(is_non_image_content_type(Some("text/html; charset=utf-8")));
        assert!(is_non_image_content_type(Some("application/json")));
        assert!(!is_non_image_content_type(Some("image/jpeg")));
        assert!(!is_non_image_content_type(Some("application/octet-stream")));
        assert!(!is_non_image_content_type(None));
    }

    #[tokio::test]
    async fn read_asset_rejects_html_spa_fallback_with_clear_error() -> anyhow::Result<()> {
        let cases: &[(&str, &[u8], Result<&'static str, &'static str>)] = &[
            (
                "text/html; charset=utf-8",
                b"<!doctype html><html><body>SPA</body></html>",
                Err("Asset response is not an image"),
            ),
            (
                "application/octet-stream",
                b"not-a-raster-image",
                Err("Invalid raster image"),
            ),
            ("text/plain", b"GIF89a", Ok("image/gif")),
        ];
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/asset", listener.local_addr()?);
        let client = http_client(2000, "").map_err(anyhow::Error::msg)?;

        for &(content_type, body, expected) in cases {
            let server = async {
                let (mut stream, _) = listener.accept().await?;
                let mut reader = BufReader::new(&mut stream);
                let mut headers = String::new();
                while !headers.ends_with("\r\n\r\n") {
                    assert_ne!(reader.read_line(&mut headers).await?, 0);
                }
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all(head.as_bytes()).await?;
                stream.write_all(body).await?;
                Ok::<_, std::io::Error>(())
            };
            let fetch = async {
                let response = client.get(&url).send().await?;
                Ok::<_, reqwest::Error>(read_asset(response).await)
            };
            let (served, outcome) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(server, fetch)
            })
            .await?;
            served?;
            assert_eq!(outcome?.map(|(_, mime)| mime), expected);
        }
        Ok(())
    }

    async fn serve_header_isolation_step(
        listener: &tokio::net::TcpListener,
        redirect: bool,
    ) -> std::io::Result<Option<String>> {
        let (mut stream, _) = listener.accept().await?;
        let mut reader = BufReader::new(&mut stream);
        let mut headers = String::new();
        while !headers.ends_with("\r\n\r\n") {
            assert_ne!(reader.read_line(&mut headers).await?, 0);
        }
        let api_key = headers.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("x-api-key")
                .then(|| value.trim().to_owned())
        });
        let reply = if redirect {
            "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:9/evil\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        } else {
            "HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\nGIF89a"
        };
        stream.write_all(reply.as_bytes()).await?;
        Ok(api_key)
    }

    #[tokio::test]
    async fn shared_client_reuses_transport_across_api_keys_and_isolates_headers_and_no_redirect()
    -> anyhow::Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let base_url = format!("http://{}", listener.local_addr()?);

        // Distinct normalized timeouts & rotated API keys must not flush or
        // duplicate the keyless transport bucket.
        let fetcher_a = PosterizarrImageFetcher::new(PosterizarrClientConfig {
            server_url: &base_url,
            api_key: "key-alpha",
            timeout_ms: 400, // clamps to 1000ms
        })
        .map_err(anyhow::Error::msg)?;
        let fetcher_b = PosterizarrImageFetcher::new(PosterizarrClientConfig {
            server_url: &base_url,
            api_key: "key-beta",
            timeout_ms: 1000, // same 1000ms bucket
        })
        .map_err(anyhow::Error::msg)?;
        let fetcher_empty = PosterizarrImageFetcher::new(PosterizarrClientConfig {
            server_url: &base_url,
            api_key: "",
            timeout_ms: 1000,
        })
        .map_err(anyhow::Error::msg)?;
        assert!(
            SHARED_CLIENTS
                .get()
                .is_some_and(|cache| lock_unpoisoned(cache).contains_key(&1000))
        );

        let err = PosterizarrImageFetcher::new(PosterizarrClientConfig {
            server_url: &base_url,
            api_key: "bad-secret\r\n",
            timeout_ms: 1000,
        })
        .err()
        .unwrap();
        assert_eq!(err, "Invalid API key");
        assert!(!err.contains("bad-secret"));

        let server = async {
            let mut seen_keys = Vec::new();
            for redirect in [false, false, false, true] {
                seen_keys.push(serve_header_isolation_step(&listener, redirect).await?);
            }
            Ok::<_, std::io::Error>(seen_keys)
        };

        let ids = AssetIds {
            tmdb: Some(99),
            ..Default::default()
        };
        let client_work = async {
            let a = fetcher_a
                .fetch_existing_asset(MediaType::Movie, "Primary", &ids, None)
                .await;
            let b = fetcher_b
                .fetch_existing_asset(MediaType::Movie, "Primary", &ids, None)
                .await;
            let empty = fetcher_empty
                .fetch_existing_asset(MediaType::Movie, "Primary", &ids, None)
                .await;
            let redirected = fetcher_a
                .fetch_existing_asset(MediaType::Movie, "Primary", &ids, None)
                .await;
            (a, b, empty, redirected)
        };

        let (seen_keys, (a, b, empty, redirected)) =
            tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(server, client_work)
            })
            .await?;
        let seen_keys = seen_keys?;
        assert_eq!(
            seen_keys,
            vec![
                Some("key-alpha".to_owned()),
                Some("key-beta".to_owned()),
                None,
                Some("key-alpha".to_owned()),
            ]
        );
        assert!(matches!(a, PosterizarrFetchResult::Hit { .. }));
        assert!(matches!(b, PosterizarrFetchResult::Hit { .. }));
        assert!(matches!(empty, PosterizarrFetchResult::Hit { .. }));
        assert!(matches!(redirected, PosterizarrFetchResult::Error(_)));
        Ok(())
    }
}
