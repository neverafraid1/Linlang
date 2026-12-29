//! Trakt & DuckLog (Trakt API v2 compatible) watch-tracking integration.

pub mod client;
pub mod dispatcher;
mod history;
mod matching;
pub mod media_specs;
mod oauth;
mod playback;
pub(crate) use playback::PlaybackObserver;
pub mod provider;
mod rate_limit;
mod response;
mod state;
pub mod sync;

pub use client::{DeviceCodeStartDto, DevicePollResultDto, ScrobbleClient, ScrobbleClientError};
pub use dispatcher::start_scrobble_dispatcher;
pub use history::EpisodeHistoryEntry;
pub use media_specs::{TraktCollectionMediaSpecs, extract_trakt_media_specs};
pub use provider::{
    DEFAULT_LIBRARY_SYNC_DEBOUNCE, DUCKLOG_API_BASE_URL, DUCKLOG_AUTH_BASE_URL,
    DUCKLOG_BUILTIN_CLIENT_ID, ExternalMediaIds, MAX_EPISODE_RANGE_SPAN, ScrobbleEndpointOverride,
    ScrobbleProvider, ScrobbleRuntimeOverrides, TRAKT_API_BASE_URL, TRAKT_AUTH_BASE_URL,
    TRAKT_BUILTIN_CLIENT_ID, extract_episode_own_ids, resolve_episode_range_end,
};
pub use state::{ScrobbleLogEntry, ScrobbleState};
pub use sync::{
    ExportSyncReport, ImportSyncReport, LibrarySyncBatch, SyncDirection, export_user,
    import_newly_identified_items, import_user, run_scheduled_provider_sync,
};

mod accounts;
pub use accounts::ScrobbleAccounts;
#[derive(Clone)]
pub struct ScrobbleContext {
    pub(crate) jobs: crate::runtime::JobRuntime,
    pub(crate) db: emby_db::PgPool,
    pub(crate) media_cache: emby_catalog::MediaReadCache,
    pub(crate) authorization: emby_catalog::AuthorizationCache,
    pub(crate) runtime_config: std::sync::Arc<crate::runtime::RuntimeConfigStore>,
    pub(crate) scrobble_active_users:
        std::sync::Arc<dashmap::DashMap<uuid::Uuid, PlaybackObserver>>,
}
impl ScrobbleContext {
    fn catalog_access(&self) -> emby_catalog::access::AccessService<'_> {
        emby_catalog::access::AccessService {
            db: &self.db,
            authorization: &self.authorization,
        }
    }
    fn set_user_active(&self, user_id: uuid::Uuid, active: bool) {
        if active {
            self.scrobble_active_users.entry(user_id).or_default();
        } else {
            self.scrobble_active_users.remove(&user_id);
        }
    }

    fn sync_scrobble_active_users(&self, user_ids: impl IntoIterator<Item = uuid::Uuid>) {
        let next: std::collections::HashSet<uuid::Uuid> = user_ids.into_iter().collect();
        self.scrobble_active_users
            .retain(|uid, _| next.contains(uid));
        for uid in next {
            self.scrobble_active_users.entry(uid).or_default();
        }
    }
}
