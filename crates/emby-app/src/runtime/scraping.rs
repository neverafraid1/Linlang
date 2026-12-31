use super::{IndexingState, RuntimeConfig, RuntimeConfigStore, ServiceFactory};

use emby_metadata::provider::ProviderResources;
use emby_scraping::execution::{ScrapeHooks, ScrapeService};
use emby_scraping::settings::{PosterizarrSettings, ScrapeSettings};
use std::sync::Arc;

struct Hooks {
    runtime: Arc<RuntimeConfigStore>,
    providers: ProviderResources,
    cache: emby_catalog::MediaReadCache,
    indexing: IndexingState,
    events: super::LibraryEvents,
}
impl RuntimeConfig {
    pub fn scrape_settings(&self, providers: &ProviderResources) -> ScrapeSettings {
        ScrapeSettings {
            providers: providers.clone(),
            country: self.effective_metadata_country().to_owned(),
            enhancements: self.enhancements.clone(),
            posterizarr: self.posterizarr.enabled.then(|| PosterizarrSettings {
                server_url: self.posterizarr.server_url.clone(),
                api_key: self.posterizarr.api_key.clone(),
                timeout_ms: self.posterizarr.timeout_ms,
            }),
            tmdb_api_key: self.tmdb_api_key.clone(),
            tvdb_api_key: self.tvdb_api_key.clone(),
            fanart_api_key: self.fanart_api_key.clone(),
            bangumi_access_token: self.bangumi_access_token.clone(),
            http_proxy: self.http_proxy.clone(),
            proxy_ready: self.outbound_proxy().is_ok(),
            preferred_metadata_language: self.preferred_metadata_language.clone(),
        }
    }
}
#[async_trait::async_trait]
impl ScrapeHooks for Hooks {
    async fn settings(&self) -> ScrapeSettings {
        self.runtime.read().await.scrape_settings(&self.providers)
    }
    async fn invalidate(&self) {
        self.cache.invalidate_media_read_cache().await;
    }
    fn identified(&self, library_id: i64, ids: Vec<i64>, from_resume: bool) {
        if !from_resume || !self.indexing.is_library_import_active(library_id) {
            self.events.emit_scrobble_library_items(library_id, ids);
        }
    }
}
impl ServiceFactory {
    pub fn scraping(&self) -> ScrapeService {
        ScrapeService {
            db: self.db.clone(),
            cache_dir: self.config.cache_dir.clone(),
            gate: self.budget.metadata_scrape_gate.clone(),
            notify: self.indexing.scrape_queue_notify.clone(),
            shutdown: self.jobs.subscribe_job_shutdown(),
            actor_enrichment: self.actor_enrichment.clone(),
            dispatch: self.posterizarr_dispatch_tx.clone(),
            artwork: &crate::artwork::ArtworkStore,
            probe: Arc::new(crate::media_probe::ManualProbe {
                db: self.db.clone(),
                data_dir: self.config.data_dir.clone(),
                gate: self.budget.background_probe_gate.clone(),
                probe_semaphore: self.budget.probe_semaphore.clone(),
                cloud: self.indexing.cloud.clone(),
            }),
            hooks: Arc::new(Hooks {
                runtime: self.runtime_config.clone(),
                providers: self.providers.clone(),
                cache: self.media_cache.clone(),
                indexing: self.indexing.clone(),
                events: self.library_events(),
            }),
        }
    }
}
