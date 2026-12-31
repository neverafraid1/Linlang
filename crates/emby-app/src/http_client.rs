use crate::error::AppError;
use crate::runtime::RuntimeConfigStore;
use tokio::sync::RwLock;

struct CachedHttpClient {
    proxy: Option<String>,
    client: reqwest::Client,
}

#[derive(Debug)]
pub enum ProxyClientBuildError {
    InvalidProxy(String),
    Build(String),
}

impl From<ProxyClientBuildError> for AppError {
    fn from(error: ProxyClientBuildError) -> Self {
        match error {
            ProxyClientBuildError::InvalidProxy(msg) => AppError::ValidationError(msg),
            ProxyClientBuildError::Build(msg) => AppError::InternalError(msg),
        }
    }
}

#[derive(Clone)]
pub struct HttpClientSnapshot {
    pub client: reqwest::Client,
    pub has_proxy: bool,
    pub proxy_url: Option<String>,
}

#[derive(Default)]
pub struct ProxyHttpClientCache {
    cached: RwLock<Option<CachedHttpClient>>,
}

impl ProxyHttpClientCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn get_or_build(
        &self,
        runtime: &RuntimeConfigStore,
        configure: impl FnOnce(reqwest::ClientBuilder) -> reqwest::ClientBuilder,
    ) -> Result<reqwest::Client, ProxyClientBuildError> {
        self.get_or_build_snapshot(runtime, |builder, _| configure(builder))
            .await
            .map(|snapshot| snapshot.client)
    }

    /// Reads `http_proxy` once and returns both the matching `reqwest::Client`
    /// and its proxy-mode flag atomically so callers cannot observe a client
    /// built under one proxy setting paired with validation rules for another.
    pub async fn get_or_build_snapshot(
        &self,
        runtime: &RuntimeConfigStore,
        configure: impl FnOnce(reqwest::ClientBuilder, bool) -> reqwest::ClientBuilder,
    ) -> Result<HttpClientSnapshot, ProxyClientBuildError> {
        let proxy = runtime
            .read()
            .await
            .outbound_proxy()
            .map_err(|error| ProxyClientBuildError::Build(error.to_string()))?
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(str::to_owned);
        let has_proxy = proxy.is_some();
        {
            let cached = self.cached.read().await;
            if let Some(entry) = cached.as_ref().filter(|entry| entry.proxy == proxy) {
                return Ok(HttpClientSnapshot {
                    client: entry.client.clone(),
                    has_proxy,
                    proxy_url: entry.proxy.clone(),
                });
            }
        }
        let mut cached = self.cached.write().await;
        if let Some(entry) = cached.as_ref().filter(|entry| entry.proxy == proxy) {
            return Ok(HttpClientSnapshot {
                client: entry.client.clone(),
                has_proxy,
                proxy_url: entry.proxy.clone(),
            });
        }
        let client = build_proxy_client(
            proxy.as_deref(),
            configure(reqwest::Client::builder(), has_proxy),
        )?;
        *cached = Some(CachedHttpClient {
            proxy: proxy.clone(),
            client: client.clone(),
        });
        Ok(HttpClientSnapshot {
            client,
            has_proxy,
            proxy_url: proxy,
        })
    }
}

pub(crate) fn build_proxy_client(
    proxy: Option<&str>,
    mut builder: reqwest::ClientBuilder,
) -> Result<reqwest::Client, ProxyClientBuildError> {
    if let Some(proxy_url) = proxy.map(str::trim).filter(|proxy| !proxy.is_empty()) {
        let proxy_cfg = reqwest::Proxy::all(proxy_url).map_err(|error| {
            ProxyClientBuildError::InvalidProxy(format!("Invalid proxy URL: {error}"))
        })?;
        builder = builder.proxy(proxy_cfg);
    }
    builder.build().map_err(|error| {
        ProxyClientBuildError::Build(format!("Failed to build HTTP client: {error}"))
    })
}

pub(crate) const DEFAULT_TMDB_API_BASE: &str = "https://api.themoviedb.org";

pub(crate) fn resolve_tmdb_api_base(test_override: Option<&str>) -> String {
    test_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.trim_end_matches('/').to_owned())
        .unwrap_or_else(|| DEFAULT_TMDB_API_BASE.to_owned())
}

pub(crate) fn build_tmdb_endpoint(base: &str, path_after_v3: &str) -> String {
    let trimmed = base.trim_end_matches('/');
    if trimmed.ends_with("/3") {
        format!("{trimmed}/{path_after_v3}")
    } else {
        format!("{trimmed}/3/{path_after_v3}")
    }
}

pub(crate) fn apply_tmdb_auth(
    req: reqwest::RequestBuilder,
    api_key: Option<&str>,
) -> reqwest::RequestBuilder {
    let Some(key) = api_key.map(str::trim).filter(|k| !k.is_empty()) else {
        return req;
    };
    if key.starts_with("eyJ") {
        req.bearer_auth(key)
    } else {
        req.query(&[("api_key", key)])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn snapshot_reads_proxy_config_atomically_and_rebuilds_only_on_effective_change() {
        let runtime = RuntimeConfigStore::default();
        let cache = ProxyHttpClientCache::new();
        let builds = AtomicUsize::new(0);

        assert!(
            cache
                .get_or_build(&runtime, |builder| builder)
                .await
                .is_err()
        );
        runtime
            .write()
            .await
            .load_network_services(&Default::default())
            .unwrap();
        let direct = cache
            .get_or_build_snapshot(&runtime, |builder, has_proxy| {
                assert!(!has_proxy);
                builds.fetch_add(1, Ordering::SeqCst);
                builder.no_proxy()
            })
            .await
            .unwrap();
        assert!(!direct.has_proxy);
        assert!(direct.proxy_url.is_none());
        assert_eq!(builds.load(Ordering::SeqCst), 1);

        // Never reuse a previously cached direct client while policy is unknown.
        runtime.write().await.suspend_network_services();
        assert!(
            cache
                .get_or_build(&runtime, |builder| builder)
                .await
                .is_err()
        );
        assert!(
            runtime
                .write()
                .await
                .apply_setting("http_proxy", Some(" "))
                .is_err()
        );
        assert!(
            cache
                .get_or_build(&runtime, |builder| builder)
                .await
                .is_err()
        );
        runtime
            .write()
            .await
            .apply_setting("http_proxy", None)
            .unwrap();

        // Whitespace-only proxy behaves identically to unset direct mode.
        runtime.write().await.http_proxy = Some("   ".into());
        let still_direct = cache
            .get_or_build_snapshot(&runtime, |builder, _| {
                builds.fetch_add(1, Ordering::SeqCst);
                builder
            })
            .await
            .unwrap();
        assert!(!still_direct.has_proxy);
        assert!(still_direct.proxy_url.is_none());
        assert_eq!(builds.load(Ordering::SeqCst), 1);

        // Switching to an explicit proxy rebuilds atomically with has_proxy = true.
        runtime.write().await.http_proxy = Some(" http://127.0.0.1:8080 ".into());
        let proxied = cache
            .get_or_build_snapshot(&runtime, |builder, has_proxy| {
                assert!(has_proxy);
                builds.fetch_add(1, Ordering::SeqCst);
                builder
            })
            .await
            .unwrap();
        assert!(proxied.has_proxy);
        assert_eq!(proxied.proxy_url.as_deref(), Some("http://127.0.0.1:8080"));
        assert_eq!(builds.load(Ordering::SeqCst), 2);

        // Same trimmed proxy URL reuses the cached client.
        runtime.write().await.http_proxy = Some("http://127.0.0.1:8080".into());
        let proxied_again = cache
            .get_or_build_snapshot(&runtime, |builder, _| {
                builds.fetch_add(1, Ordering::SeqCst);
                builder
            })
            .await
            .unwrap();
        assert!(proxied_again.has_proxy);
        assert_eq!(
            proxied_again.proxy_url.as_deref(),
            Some("http://127.0.0.1:8080")
        );
        assert_eq!(builds.load(Ordering::SeqCst), 2);

        // Clearing proxy switches atomically back to direct mode.
        runtime.write().await.http_proxy = None;
        let back_to_direct = cache
            .get_or_build_snapshot(&runtime, |builder, has_proxy| {
                assert!(!has_proxy);
                builds.fetch_add(1, Ordering::SeqCst);
                builder.no_proxy()
            })
            .await
            .unwrap();
        assert!(!back_to_direct.has_proxy);
        assert!(back_to_direct.proxy_url.is_none());
        assert_eq!(builds.load(Ordering::SeqCst), 3);
    }
}
