use emby_metadata::posterizarr::PosterizarrClientConfig;
use emby_metadata::provider::{ProviderBundle, ProviderConfig, ProviderResources};
pub struct ScrapeSettings {
    pub providers: ProviderResources,
    pub country: String,
    pub enhancements: emby_core::settings::EnhancementConfig,
    pub posterizarr: Option<PosterizarrSettings>,
    pub tmdb_api_key: Option<String>,
    pub tvdb_api_key: Option<String>,
    pub fanart_api_key: Option<String>,
    pub bangumi_access_token: Option<String>,
    pub http_proxy: Option<String>,
    pub proxy_ready: bool,
    pub preferred_metadata_language: Option<String>,
}
pub struct PosterizarrSettings {
    pub server_url: String,
    pub api_key: String,
    pub timeout_ms: u64,
}
impl ScrapeSettings {
    pub fn provider_bundle(
        &self,
        language: &str,
        country_code: &str,
    ) -> Result<ProviderBundle, emby_metadata::MetadataError> {
        if !self.proxy_ready {
            return Err(emby_metadata::MetadataError::ServiceUnavailable(
                "Outbound proxy policy unavailable".into(),
            ));
        }
        ProviderBundle::new(
            ProviderConfig {
                tmdb_api_key: self.tmdb_api_key.as_deref(),
                tvdb_api_key: self.tvdb_api_key.as_deref(),
                fanart_api_key: self.fanart_api_key.as_deref(),
                bangumi_access_token: self.bangumi_access_token.as_deref(),
                proxy_url: self.http_proxy.as_deref(),
                language,
                country_code,
                posterizarr: self
                    .posterizarr
                    .as_ref()
                    .map(|posterizarr| PosterizarrClientConfig {
                        server_url: &posterizarr.server_url,
                        api_key: &posterizarr.api_key,
                        timeout_ms: posterizarr.timeout_ms,
                    }),
            },
            self.providers.clone(),
        )
    }
}
