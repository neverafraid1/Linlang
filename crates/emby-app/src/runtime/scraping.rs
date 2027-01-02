use super::{IndexingState, RuntimeConfig, RuntimeConfigStore, ServiceFactory};

use emby_core::concurrency::lock_unpoisoned;
use emby_metadata::provider::ProviderResources;
use emby_scraping::execution::{ScrapeHooks, ScrapeService};
use emby_scraping::settings::{PosterizarrSettings, ScrapeSettings};
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, LazyLock, Weak};
use tokio::sync::{Notify, broadcast};

const MAX_TRACKED_ENTITY_NOTIFICATIONS: usize = 16_384;

#[derive(Default)]
struct BoundedEntitySet {
    ids: HashSet<i64>,
    order: VecDeque<i64>,
}

impl BoundedEntitySet {
    fn insert(&mut self, entity_id: i64) -> bool {
        if !self.ids.insert(entity_id) {
            return false;
        }
        if self.order.len() >= MAX_TRACKED_ENTITY_NOTIFICATIONS
            && let Some(evicted) = self.order.pop_front()
        {
            self.ids.remove(&evicted);
        }
        self.order.push_back(entity_id);
        true
    }

    fn remove(&mut self, entity_id: i64) -> bool {
        self.ids.remove(&entity_id)
    }

    fn contains(&self, entity_id: i64) -> bool {
        self.ids.contains(&entity_id)
    }
}

#[derive(Default)]
struct EntityNotificationState {
    deferred_new: BoundedEntitySet,
    claimed: BoundedEntitySet,
}

impl EntityNotificationState {
    fn register_new(&mut self, entity_ids: &HashSet<i64>) {
        for &entity_id in entity_ids {
            if !self.claimed.contains(entity_id) {
                let _ = self.deferred_new.insert(entity_id);
            }
        }
    }

    fn finish_scan(&mut self, scan_new_entities: &HashSet<i64>, keep_deferred: bool) {
        if !keep_deferred {
            for &entity_id in scan_new_entities {
                let _ = self.deferred_new.remove(entity_id);
            }
        }
    }

    fn claim_for_scan(&mut self, entity_id: i64, scan_new_entities: &HashSet<i64>) -> bool {
        if !scan_new_entities.contains(&entity_id) {
            return false;
        }
        let _ = self.deferred_new.remove(entity_id);
        self.claimed.insert(entity_id)
    }

    fn mark_all_claimed(&mut self, entity_ids: &HashSet<i64>) {
        for &entity_id in entity_ids {
            let _ = self.deferred_new.remove(entity_id);
            let _ = self.claimed.insert(entity_id);
        }
    }

    fn try_claim_resumed(&mut self, entity_id: i64) -> Option<bool> {
        if self.claimed.contains(entity_id) {
            return Some(false);
        }
        if self.deferred_new.remove(entity_id) {
            let _ = self.claimed.insert(entity_id);
            return Some(true);
        }
        None
    }

    fn force_claim(&mut self, entity_id: i64) -> bool {
        let _ = self.deferred_new.remove(entity_id);
        self.claimed.insert(entity_id)
    }
}

type NotificationRegistry = Vec<(Weak<Notify>, Arc<std::sync::Mutex<EntityNotificationState>>)>;

static ENTITY_NOTIFICATIONS: LazyLock<std::sync::Mutex<NotificationRegistry>> =
    LazyLock::new(std::sync::Mutex::default);

fn notification_state_for(
    indexing: &IndexingState,
) -> Arc<std::sync::Mutex<EntityNotificationState>> {
    let mut registry = lock_unpoisoned(&ENTITY_NOTIFICATIONS);
    let mut matched = None;
    registry.retain(|(weak, state)| {
        let Some(strong) = weak.upgrade() else {
            return false;
        };
        if Arc::ptr_eq(&strong, &indexing.scrape_queue_notify) {
            matched = Some(Arc::clone(state));
        }
        true
    });
    if let Some(state) = matched {
        return state;
    }
    let state = Arc::new(std::sync::Mutex::new(EntityNotificationState::default()));
    registry.push((
        Arc::downgrade(&indexing.scrape_queue_notify),
        Arc::clone(&state),
    ));
    state
}

impl IndexingState {
    pub(crate) fn register_scan_new_entities(&self, entity_ids: &HashSet<i64>) {
        if entity_ids.is_empty() {
            return;
        }
        let tracker = notification_state_for(self);
        lock_unpoisoned(&tracker).register_new(entity_ids);
    }

    pub(crate) fn finish_scan_new_entities(
        &self,
        scan_new_entities: &HashSet<i64>,
        keep_deferred: bool,
    ) {
        if scan_new_entities.is_empty() {
            return;
        }
        let tracker = notification_state_for(self);
        lock_unpoisoned(&tracker).finish_scan(scan_new_entities, keep_deferred);
    }

    pub(crate) fn claim_scan_new_entity(
        &self,
        entity_id: i64,
        scan_new_entities: &HashSet<i64>,
    ) -> bool {
        let tracker = notification_state_for(self);
        lock_unpoisoned(&tracker).claim_for_scan(entity_id, scan_new_entities)
    }

    pub(crate) fn mark_new_entities_claimed(&self, entity_ids: &HashSet<i64>) {
        if entity_ids.is_empty() {
            return;
        }
        let tracker = notification_state_for(self);
        lock_unpoisoned(&tracker).mark_all_claimed(entity_ids);
    }

    pub(crate) fn try_claim_resumed_new_entity(&self, entity_id: i64) -> Option<bool> {
        let tracker = notification_state_for(self);
        lock_unpoisoned(&tracker).try_claim_resumed(entity_id)
    }

    pub(crate) fn force_claim_new_entity(&self, entity_id: i64) -> bool {
        let tracker = notification_state_for(self);
        lock_unpoisoned(&tracker).force_claim(entity_id)
    }
}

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
        let mut claimed_item_ids = Vec::new();
        for (item_id, item_type) in newly_ready_items {
            if !matches!(item_type.as_str(), "Movie" | "Episode") {
                continue;
            }
            if self
                .claim_resumed_item_notification(library_id, *item_id, &ready_version_ids)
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

    async fn claim_resumed_item_notification(
        &self,
        library_id: i64,
        item_id: i64,
        ready_version_ids: &HashSet<i64>,
    ) -> bool {
        let final_entity_id =
            match emby_db::repo::items::entity_id_for_version(&self.db, item_id).await {
                Ok(Some(entity_id)) => entity_id,
                Ok(None) => return false,
                Err(error) => {
                    tracing::warn!(
                        item_id,
                        %error,
                        "Failed to resolve final entity for deferred library.new webhook"
                    );
                    return false;
                }
            };
        if let Some(claimed) = self.indexing.try_claim_resumed_new_entity(final_entity_id) {
            return claimed;
        }
        if !self
            .entity_has_only_new_versions(library_id, final_entity_id, ready_version_ids)
            .await
        {
            return false;
        }
        self.indexing.force_claim_new_entity(final_entity_id)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn shared_entity_notification_tracker_deduplicates_across_scan_and_resume() {
        let state = crate::runtime::tests::test_state();
        state.db.close().await;
        let indexing = &state.indexing;

        let scan_new = HashSet::from([101_i64, 102_i64]);
        indexing.register_scan_new_entities(&scan_new);

        // Entity 101 settles in PostScan: claimed once, then rejected in both PostScan and resume.
        assert!(indexing.claim_scan_new_entity(101, &scan_new));
        assert!(!indexing.claim_scan_new_entity(101, &scan_new));
        assert_eq!(indexing.try_claim_resumed_new_entity(101), Some(false));

        // Pre-existing entity 999 (not in `scan_new`) cannot be claimed by PostScan.
        assert!(!indexing.claim_scan_new_entity(999, &scan_new));
        assert_eq!(indexing.try_claim_resumed_new_entity(999), None);

        // Entity 102 was deferred on 429 (`keep_deferred = true`): remains claimable by resume once.
        indexing.finish_scan_new_entities(&scan_new, true);
        assert_eq!(indexing.try_claim_resumed_new_entity(102), Some(true));
        assert_eq!(indexing.try_claim_resumed_new_entity(102), Some(false));
        assert!(!indexing.claim_scan_new_entity(102, &scan_new));
    }

    #[tokio::test]
    async fn finishing_scan_without_deferred_scrapes_prunes_unclaimed_temp_entities() {
        let state = crate::runtime::tests::test_state();
        state.db.close().await;
        let indexing = &state.indexing;

        let scan_new = HashSet::from([201_i64]);
        indexing.register_scan_new_entities(&scan_new);
        indexing.finish_scan_new_entities(&scan_new, false);
        assert_eq!(indexing.try_claim_resumed_new_entity(201), None);
    }
}
