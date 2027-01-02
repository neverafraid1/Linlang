//! Shared subtitle and attachment storage, extraction and rendering.
mod attachments;
mod cache;
mod extraction;
mod management;
use crate::{AppError, AppResult, delivery::DeliverySource, temp_file::TempFileGuard};
pub use attachments::*;
pub use cache::read_resolved_subtitle;
#[cfg(any(test, feature = "test-support"))]
pub use cache::read_subtitle_payload;
use emby_core::concurrency::KeyedAsyncLocks;
use emby_core::concurrency::lock_unpoisoned;
use emby_media::subtitle::{
    HlsSubtitleSegment as HlsSubtitleWindow, IndexedSubtitleCues, SubtitleFormat, SubtitleWindow,
    apply_subtitle_window, apply_vtt_timestamp_map, convert_file, embedded_delivery_extension,
    subtitle_mime,
};
pub use extraction::*;
pub use management::*;
use serde_json::Value;
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, LazyLock, Mutex as StdMutex},
    time::SystemTime,
};
use tokio::sync::Mutex;
use uuid::Uuid;
pub enum SubtitleRequest {
    Direct {
        format: String,
        window: SubtitleWindow,
    },
    Hls(HlsSubtitleWindow),
}

impl SubtitleRequest {
    pub fn format(&self) -> &str {
        match self {
            Self::Direct { format, .. } => format,
            Self::Hls(_) => "vtt",
        }
    }

    fn render_direct(
        format: String,
        window: SubtitleWindow,
        path: &str,
        data: Vec<u8>,
    ) -> AppResult<(Vec<u8>, &'static str)> {
        let data = convert_file(data, path, &format)?;
        let data = apply_subtitle_window(data, &format, window);
        let data = apply_vtt_timestamp_map(data, &format, window);
        Ok((data, subtitle_mime(&format)))
    }
}

impl SubtitleRequest {
    pub fn segment(
        index: u64,
        length: i32,
        ticks: i64,
        clock: emby_core::timing::HlsClock,
    ) -> Option<Self> {
        HlsSubtitleWindow::at_clock(index, length, ticks, clock).map(Self::Hls)
    }
    pub fn mime(format: &str) -> &'static str {
        subtitle_mime(format)
    }
}
#[derive(Clone)]
pub struct SubtitleState {
    db: emby_db::PgPool,
    media_cache: emby_catalog::MediaReadCache,
    jobs: crate::runtime::JobRuntime,
    indexing: crate::runtime::IndexingState,
    access: emby_catalog::access::CatalogAccess,
    pub config: Arc<emby_core::config::AppConfig>,
    pub runtime_config: Arc<crate::runtime::RuntimeConfigStore>,
    pub delivery: crate::delivery::Delivery,
    media_extraction_locks: Arc<KeyedAsyncLocks<String>>,
    media_extraction_semaphore: Arc<tokio::sync::Semaphore>,
}

impl SubtitleState {
    pub fn catalog_access(&self) -> emby_catalog::access::AccessService<'_> {
        self.access.service()
    }
    pub fn media_extraction_lock(&self, key: String) -> Arc<Mutex<()>> {
        self.media_extraction_locks.lock_for(key)
    }
    pub async fn acquire_media_extraction_permit(
        &self,
    ) -> AppResult<tokio::sync::OwnedSemaphorePermit> {
        self.media_extraction_semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| AppError::ServiceUnavailable("媒体提取并发队列暂不可用".into()))
    }
}

impl crate::runtime::ServiceFactory {
    pub fn subtitles(&self, delivery: crate::delivery::Delivery) -> SubtitleState {
        SubtitleState {
            delivery,
            db: self.db.clone(),
            media_cache: self.media_cache.clone(),
            jobs: self.jobs.clone(),
            indexing: self.indexing.clone(),
            access: emby_catalog::access::CatalogAccess::new(
                self.db.clone(),
                self.authorization.clone(),
            ),
            config: self.config.clone(),
            runtime_config: self.runtime_config.clone(),
            media_extraction_locks: Arc::default(),
            media_extraction_semaphore: Arc::new(tokio::sync::Semaphore::new(
                std::thread::available_parallelism()
                    .map(|parallelism| parallelism.get().clamp(1, 4))
                    .unwrap_or(1),
            )),
        }
    }
}

#[cfg(test)]
mod tests;
