use super::{IndexingState, RuntimeConfig, RuntimeConfigStore, ServiceFactory};

use emby_metadata::provider::ProviderResources;
use emby_scraping::execution::{ScrapeHooks, ScrapeService};
use emby_scraping::settings::{PosterizarrSettings, ScrapeSettings};
use std::collections::HashSet;
use std::sync::Arc;
use tokio::sync::broadcast;

struct Hooks {
    db: emby_db::PgPool,
    runtime: Arc<RuntimeConfigStore>,
    providers: ProviderResources,
    cache: emby_catalog::MediaReadCache,
    indexing: IndexingState,
    events: super::LibraryEvents,
    ws_broadcast_tx: Arc<broadcast::Sender<String>>,
}

impl Hooks {
    async fn emit_settled_new_items(&self, library_id: i64, newly_ready_items: &[(i64, String)]) {
        if newly_ready_items.is_empty()
            || self.events.webhook_tx.is_none()
            || self.indexing.is_library_import_active(library_id)
        {
            return;
        }
        let ready_version_ids: HashSet<i64> = newly_ready_items.iter().map(|(id, _)| *id).collect();
        let mut seen_entities = HashSet::new();
        let mut claimed_item_ids = Vec::new();
        for (item_id, item_type) in newly_ready_items {
            if !matches!(item_type.as_str(), "Movie" | "Episode") {
                continue;
            }
            let final_entity_id =
                match emby_db::repo::items::entity_id_for_version(&self.db, *item_id).await {
                    Ok(Some(entity_id)) => entity_id,
                    Ok(None) => continue,
                    Err(error) => {
                        tracing::warn!(
                            item_id,
                            %error,
                            "Failed to resolve final entity for deferred library.new webhook"
                        );
                        continue;
                    }
                };
            if !seen_entities.insert(final_entity_id) {
                continue;
            }
            if self
                .entity_has_only_new_versions(library_id, final_entity_id, &ready_version_ids)
                .await
            {
                claimed_item_ids.push(*item_id);
            }
        }
        if !claimed_item_ids.is_empty() {
            self.events
                .emit_webhook(emby_core::webhook::WebhookEvent::LibraryNew {
                    library_id,
                    item_ids: claimed_item_ids,
                });
        }
    }

    async fn entity_has_only_new_versions(
        &self,
        library_id: i64,
        entity_id: i64,
        ready_version_ids: &HashSet<i64>,
    ) -> bool {
        let versions =
            match emby_db::repo::items::version_paths_for_entity(&self.db, library_id, entity_id)
                .await
            {
                Ok(versions) if !versions.is_empty() => versions,
                Ok(_) => return false,
                Err(error) => {
                    tracing::warn!(
                        entity_id,
                        %error,
                        "Failed to inspect entity versions for deferred library.new webhook"
                    );
                    return false;
                }
            };
        for (vid, _) in versions {
            if ready_version_ids.contains(&vid) {
                continue;
            }
            let still_queued_new =
                match emby_db::repo::scrape_tracking::queue_row_snapshot(&self.db, vid).await {
                    Ok(Some(row)) => row.is_new,
                    Ok(None) | Err(_) => false,
                };
            if !still_queued_new {
                return false;
            }
        }
        true
    }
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
    async fn batch_settled(
        &self,
        library_id: i64,
        changed_version_ids: &[i64],
        newly_ready_items: &[(i64, String)],
    ) {
        if !changed_version_ids.is_empty() {
            let updated_ids = crate::indexing::library_changed_item_ids(
                changed_version_ids,
                changed_version_ids.len(),
            );
            super::broadcast_library_changed(
                &self.ws_broadcast_tx,
                &[],
                &[],
                &updated_ids,
                &[library_id.to_string()],
            );
        }
        self.emit_settled_new_items(library_id, newly_ready_items)
            .await;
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
                db: self.db.clone(),
                runtime: self.runtime_config.clone(),
                providers: self.providers.clone(),
                cache: self.media_cache.clone(),
                indexing: self.indexing.clone(),
                events: self.library_events(),
                ws_broadcast_tx: self.ws_broadcast_tx.clone(),
            }),
        }
    }
}
