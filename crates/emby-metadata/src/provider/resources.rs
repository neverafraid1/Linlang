use std::sync::Arc;

use crate::error::{MetadataError, ProviderResult};
use crate::provider::ProviderRateLimiter;
use tokio::sync::{OnceCell, RwLock, watch};

use super::metadata_http_client;
use crate::bangumi::BangumiProvider;
use crate::fanart::FanartProvider;
use crate::posterizarr::{PosterizarrClientConfig, PosterizarrImageFetcher};
use crate::tmdb::TmdbProvider;
use crate::tvdb::{TvdbLoginBackoff, TvdbProvider};

/// Per-job inputs. Credentials are borrowed and deliberately omitted from Debug.
pub struct ProviderConfig<'a> {
    pub tmdb_api_key: Option<&'a str>,
    pub tvdb_api_key: Option<&'a str>,
    pub fanart_api_key: Option<&'a str>,
    pub bangumi_access_token: Option<&'a str>,
    pub proxy_url: Option<&'a str>,
    pub language: &'a str,
    pub country_code: &'a str,
    pub posterizarr: Option<PosterizarrClientConfig<'a>>,
}

/// Each cached JWT is paired with the API key used to obtain it.
pub type TvdbTokenCache = Arc<RwLock<Option<(String, Arc<OnceCell<Arc<str>>>)>>>;

/// Process-wide handles. Cancellation and response-cache policy belong to a job.
#[derive(Clone)]
pub struct ProviderResources {
    pub tmdb: Arc<ProviderRateLimiter>,
    pub tvdb: Arc<ProviderRateLimiter>,
    pub fanart: Arc<ProviderRateLimiter>,
    pub bangumi: Arc<ProviderRateLimiter>,
    pub tvdb_token: TvdbTokenCache,
    pub(crate) tvdb_login_backoff: Arc<TvdbLoginBackoff>,
}

use std::time::Duration;
const TMDB_MIN_INTERVAL: Duration = Duration::from_millis(100);
const TVDB_MIN_INTERVAL: Duration = Duration::from_millis(200);
const FANART_MIN_INTERVAL: Duration = Duration::from_millis(200);
const BANGUMI_MIN_INTERVAL: Duration = Duration::from_millis(350);

impl Default for ProviderResources {
    fn default() -> Self {
        Self {
            tmdb: Arc::new(ProviderRateLimiter::new(5, TMDB_MIN_INTERVAL)),
            tvdb: Arc::new(ProviderRateLimiter::new(3, TVDB_MIN_INTERVAL)),
            fanart: Arc::new(ProviderRateLimiter::new(3, FANART_MIN_INTERVAL)),
            bangumi: Arc::new(ProviderRateLimiter::new(2, BANGUMI_MIN_INTERVAL)),
            tvdb_token: Arc::new(RwLock::new(None)),
            tvdb_login_backoff: Arc::new(TvdbLoginBackoff::default()),
        }
    }
}

fn credential(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|key| !key.is_empty())
        .map(str::to_owned)
}

#[derive(Clone, Default)]
pub struct ProviderBundle {
    pub posterizarr: Option<Arc<PosterizarrImageFetcher>>,
    pub tmdb: Option<Arc<TmdbProvider>>,
    pub tvdb: Option<Arc<TvdbProvider>>,
    pub fanart: Option<Arc<FanartProvider>>,
    pub bangumi: Option<Arc<BangumiProvider>>,
}

impl ProviderBundle {
    pub fn available(&self) -> impl Iterator<Item = &dyn crate::provider::MetadataProvider> {
        [
            self.tmdb
                .as_deref()
                .map(|p| p as &dyn crate::provider::MetadataProvider),
            self.tvdb
                .as_deref()
                .map(|p| p as &dyn crate::provider::MetadataProvider),
            self.fanart
                .as_deref()
                .map(|p| p as &dyn crate::provider::MetadataProvider),
            self.bangumi
                .as_deref()
                .map(|p| p as &dyn crate::provider::MetadataProvider),
            self.posterizarr
                .as_deref()
                .map(|p| p as &dyn crate::provider::MetadataProvider),
        ]
        .into_iter()
        .flatten()
    }

    pub fn new(config: ProviderConfig<'_>, resources: ProviderResources) -> ProviderResult<Self> {
        let client = metadata_http_client(config.proxy_url)?;
        let tmdb = credential(config.tmdb_api_key).map(|key| {
            Arc::new(
                TmdbProvider::new(key, client.clone(), resources.tmdb)
                    .with_language(config.language)
                    .with_country(config.country_code),
            )
        });
        let tvdb = credential(config.tvdb_api_key).map(|key| {
            Arc::new(TvdbProvider::with_login_backoff(
                key,
                client.clone(),
                resources.tvdb,
                resources.tvdb_token,
                resources.tvdb_login_backoff,
            ))
        });
        let fanart = credential(config.fanart_api_key)
            .map(|key| Arc::new(FanartProvider::new(key, client.clone(), resources.fanart)));
        // Public Bangumi queries support anonymous access. Library options decide opt-in.
        let bangumi = Some(Arc::new(BangumiProvider::new(
            credential(config.bangumi_access_token),
            client,
            resources.bangumi,
        )));
        let posterizarr = config
            .posterizarr
            .map(PosterizarrImageFetcher::new)
            .transpose()
            .map_err(|reason| {
                MetadataError::InternalError(format!("Cannot initialize Posterizarr. {reason}"))
            })?
            .map(Arc::new);
        Ok(Self {
            tmdb,
            tvdb,
            fanart,
            bangumi,
            posterizarr,
        })
    }

    /// Bind cancellation to this job without changing other users of the same
    /// rate limiters or token cache, even if the bundle was already cloned.
    pub fn with_cancellation(mut self, cancel_rx: watch::Receiver<bool>) -> Self {
        if let Some(tmdb) = &mut self.tmdb {
            Arc::make_mut(tmdb).http.cancel_rx = Some(cancel_rx.clone());
        }
        if let Some(tvdb) = &mut self.tvdb {
            Arc::make_mut(tvdb).http.cancel_rx = Some(cancel_rx.clone());
        }
        if let Some(bangumi) = &mut self.bangumi {
            Arc::make_mut(bangumi).http.cancel_rx = Some(cancel_rx.clone());
        }
        if let Some(fetcher) = &mut self.posterizarr {
            Arc::make_mut(fetcher).cancel_rx = Some(cancel_rx.clone());
        }
        if let Some(fanart) = &mut self.fanart {
            Arc::make_mut(fanart).http.cancel_rx = Some(cancel_rx);
        }
        self
    }

    /// Bypass reads from the shared response cache on explicit refreshes and
    /// catch-up runs while still populating the cache with the fresh response.
    pub fn without_response_cache(mut self) -> Self {
        if let Some(tmdb) = &mut self.tmdb {
            Arc::make_mut(tmdb).http.bypass_cache = true;
        }
        if let Some(tvdb) = &mut self.tvdb {
            Arc::make_mut(tvdb).http.bypass_cache = true;
        }
        if let Some(fanart) = &mut self.fanart {
            Arc::make_mut(fanart).http.bypass_cache = true;
        }
        if let Some(bangumi) = &mut self.bangumi {
            Arc::make_mut(bangumi).http.bypass_cache = true;
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn config() -> ProviderConfig<'static> {
        ProviderConfig {
            tmdb_api_key: Some(" tmdb "),
            tvdb_api_key: Some("tvdb"),
            fanart_api_key: Some("fanart"),
            bangumi_access_token: None,
            proxy_url: None,
            language: "ja-JP",
            country_code: "jp",
            posterizarr: Some(PosterizarrClientConfig {
                server_url: "http://127.0.0.1:1",
                api_key: "key",
                timeout_ms: 2000,
            }),
        }
    }

    fn resources() -> ProviderResources {
        let gate = || Arc::new(ProviderRateLimiter::new(1, Duration::ZERO));
        ProviderResources {
            tmdb: gate(),
            tvdb: gate(),
            fanart: gate(),
            bangumi: gate(),
            tvdb_token: Default::default(),
            tvdb_login_backoff: Default::default(),
        }
    }

    #[test]
    fn bundle_preserves_provider_order_and_shares_only_process_resources() -> anyhow::Result<()> {
        let resources = resources();
        let bundle = ProviderBundle::new(config(), resources.clone())?;
        let names: Vec<_> = bundle.available().map(|s| s.name()).collect();
        assert_eq!(
            names,
            ["TheMovieDb", "TheTvDb", "FanArt", "Bangumi", "Posterizarr"]
        );
        let (_tx, rx) = watch::channel(true);
        let job = bundle
            .clone()
            .with_cancellation(rx)
            .without_response_cache();

        macro_rules! check_provider {
            ($name:ident) => {{
                let original = &bundle
                    .$name
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("missing provider"))?
                    .http;
                let scoped = &job
                    .$name
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("missing provider"))?
                    .http;
                assert!(Arc::ptr_eq(&original.rate_limiter, &resources.$name));
                assert!(Arc::ptr_eq(&scoped.rate_limiter, &original.rate_limiter));
                assert!(original.cancel_rx.is_none() && !original.bypass_cache);
                assert!(scoped.cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()));
                assert!(scoped.bypass_cache);
            }};
        }
        check_provider!(tmdb);
        check_provider!(tvdb);
        check_provider!(fanart);
        check_provider!(bangumi);
        assert!(bundle.posterizarr.is_some_and(|p| p.cancel_rx.is_none()));
        assert!(job.posterizarr.is_some_and(|p| p.cancel_rx.is_some()));
        Ok(())
    }

    #[test]
    fn blank_keys_disable_keyed_sources_but_allow_anonymous_bangumi() -> ProviderResult<()> {
        let cfg = ProviderConfig {
            tmdb_api_key: Some("   "),
            tvdb_api_key: None,
            fanart_api_key: Some(""),
            posterizarr: None,
            ..config()
        };
        let bundle = ProviderBundle::new(cfg, resources())?;
        let sources: Vec<_> = bundle.available().collect();
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].name(), "Bangumi");
        Ok(())
    }

    #[test]
    fn invalid_transport_configuration_fails_without_disclosing_credentials() {
        let bad_proxy = ProviderConfig {
            proxy_url: Some("http://user:secret@["),
            ..config()
        };
        let bad_posterizarr = ProviderConfig {
            posterizarr: Some(PosterizarrClientConfig {
                server_url: "http://127.0.0.1:1",
                api_key: "secret\n",
                timeout_ms: 2000,
            }),
            ..config()
        };
        for (cfg, context) in [(bad_proxy, "proxy"), (bad_posterizarr, "Posterizarr")] {
            let Err(MetadataError::InternalError(message)) = ProviderBundle::new(cfg, resources())
            else {
                panic!("invalid {context} must fail initialization");
            };
            assert!(message.contains(context));
            assert!(!message.contains("secret"));
        }
    }
}
