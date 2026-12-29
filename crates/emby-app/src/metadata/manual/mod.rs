use crate::runtime::WsMessage;
use emby_metadata::provider::MetadataSearchResult;
use emby_scraping::refresh::{metadata_provider_config, refresh_library_config};
use emby_scraping::scraper::{ScrapeOptions, fetcher_matches};
use emby_scraping::search::{item_library_options, media_type_from_item_type};

use crate::{
    AppError, AppResult,
    artwork::{
        assets::ImageOwner,
        remote::{ImageChange, RemoteImages},
    },
    runtime::{JobRuntime, RuntimeConfigStore},
};
use emby_catalog::{SearchSortFlags, metadata::MetadataReadResource, resource_ids::parse_media_id};
use emby_core::concurrency::{InflightClaimSet, InflightGuard};
use emby_scraping::execution::ScrapeService;
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::broadcast;
use uuid::Uuid;
mod refresh;
mod remote_images;
mod search;
use refresh::refresh_collection;
pub use refresh::{RefreshQuery, refresh, reset};
pub use remote_images::{DownloadOutcome, RemoteImagesFilter, download, images, providers};
pub use search::{apply, search_remote};

#[derive(Clone)]
pub struct Metadata {
    pub service: ScrapeService,
    pub remote: RemoteImages,
    db: emby_db::PgPool,
    authorization: emby_catalog::AuthorizationCache,
    media_cache: emby_catalog::MediaReadCache,
    runtime_config: Arc<RuntimeConfigStore>,
    jobs: JobRuntime,
    metadata_refresh_pending: Arc<InflightClaimSet<i64>>,
    metadata_refresh_semaphore: Arc<tokio::sync::Semaphore>,
    ws: Arc<broadcast::Sender<String>>,
    admin: Arc<broadcast::Sender<String>>,
}
impl crate::runtime::ServiceFactory {
    pub fn metadata(&self, remote: RemoteImages) -> Metadata {
        Metadata {
            service: self.scraping(),
            remote,
            db: self.db.clone(),
            authorization: self.authorization.clone(),
            media_cache: self.media_cache.clone(),
            runtime_config: self.runtime_config.clone(),
            jobs: self.jobs.clone(),
            metadata_refresh_pending: Arc::new(InflightClaimSet::new()),
            metadata_refresh_semaphore: Arc::new(tokio::sync::Semaphore::new(2)),
            ws: self.ws_broadcast_tx.clone(),
            admin: self.ws_admin_broadcast_tx.clone(),
        }
    }
}
impl Metadata {
    /// Admit the owner before any identity reset. HTTP waits for the commit,
    /// while the same tracked task retains the claim through remote enrichment.
    async fn start_refresh<T: Send + 'static, F: Future<Output = ()> + Send + 'static>(
        self,
        claim: InflightGuard<i64>,
        prepare: impl Future<Output = AppResult<Option<T>>> + Send + 'static,
        complete: impl FnOnce(Self, T) -> F + Send + 'static,
    ) -> AppResult<()> {
        let (accepted, result) = tokio::sync::oneshot::channel();
        self.jobs.clone().spawn_owned(async move {
            let _claim = claim;
            match prepare.await {
                Ok(job) => {
                    let _ = accepted.send(Ok(()));
                    if let Some(job) = job {
                        complete(self, job).await;
                    }
                }
                Err(error) => {
                    let _ = accepted.send(Err(error));
                }
            }
        })?;
        result.await.map_err(|error| {
            AppError::InternalError(format!(
                "Refresh owner stopped before acknowledgement: {error}"
            ))
        })?
    }

    pub async fn find(
        &self,
        user: Uuid,
        admin: bool,
        id: i64,
    ) -> AppResult<Option<MetadataReadResource>> {
        let access = emby_catalog::access::AccessService {
            db: &self.db,
            authorization: &self.authorization,
        };
        Ok(emby_catalog::metadata::find(access, user, admin, id).await?)
    }
    fn broadcast(&self, tx: &broadcast::Sender<String>, message: WsMessage) {
        match serde_json::to_string(&message) {
            Ok(msg) => {
                let _ = tx.send(msg);
            }
            Err(error) => tracing::warn!(%error,"Cannot encode metadata event"),
        }
    }
    pub(crate) async fn acquire_metadata_refresh_permit(
        &self,
    ) -> AppResult<tokio::sync::OwnedSemaphorePermit> {
        self.metadata_refresh_semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| AppError::ServiceUnavailable("元数据刷新队列暂不可用".into()))
    }

    pub(crate) fn try_claim_metadata_refresh(&self, item_id: i64) -> Option<InflightGuard<i64>> {
        self.metadata_refresh_pending.try_claim(item_id)
    }

    pub async fn search_sort_flags(&self) -> SearchSortFlags {
        let config = self.runtime_config.read().await;
        SearchSortFlags {
            enable_chinese_search: config.enhancements.enable_chinese_search,
            enable_pinyin_sort: config.enhancements.enable_pinyin_sort,
        }
    }
}
fn broadcast_refresh_failure(state: &Metadata, item_id: i64, error: &impl std::fmt::Display) {
    state.broadcast(
        &state.admin,
        WsMessage {
            message_type: "MetadataRefreshCompleted".into(),
            data: json!({
                "ItemId": item_id.to_string(),
                "Status": "Failed",
                "Error": error.to_string(),
            }),
            message_id: Uuid::new_v4().to_string(),
        },
    );
}

fn broadcast_refresh_success(state: &Metadata, item_id: i64, updated_ids: &[String]) {
    state.broadcast(
        &state.ws,
        WsMessage {
            message_type: "LibraryChanged".into(),
            data: json!({
                "ItemsAdded": [],
                "ItemsRemoved": [],
                "ItemsUpdated": updated_ids,
                "FoldersAddedTo": [],
                "FoldersRemovedFrom": [],
                "IsEmpty": false,
            }),
            message_id: Uuid::new_v4().to_string(),
        },
    );
    state.broadcast(
        &state.admin,
        WsMessage {
            message_type: "MetadataRefreshCompleted".into(),
            data: json!({
                "ItemId": item_id.to_string(),
                "Status": "Completed",
            }),
            message_id: Uuid::new_v4().to_string(),
        },
    );
}

#[cfg(test)]
mod tests;
