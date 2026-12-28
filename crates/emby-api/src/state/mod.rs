//! Extended application state for emby-api, wrapping AppState with TranscodeManager.

pub(crate) mod branding;

mod sessions;
pub(crate) use sessions::*;
mod images;

pub(crate) use images::*;

use crate::error::{ApiError, ApiResult};
use dashmap::{DashMap, mapref::entry::Entry};
pub use emby_app::http_client::{ProxyClientBuildError, ProxyHttpClientCache};
pub use emby_app::types::{BackupStatus, EMBY_COMPAT_VERSION, ServerControl, emby_date};
use emby_app::{runtime::AppState, sessions::SessionUpdates};
use emby_clouddrive::{CloudDriveConfig, CloudDriveService};
use emby_core::{
    concurrency::{DynamicGate, KeyedAsyncLocks, lock_unpoisoned},
    config::{
        MAX_PASSWORD_VERIFICATION_CONCURRENCY, MAX_RENDERED_IMAGE_MEM_ENTRY_BYTES,
        default_password_verification_concurrency, rendered_image_memory_cache_bytes,
    },
};
use emby_db::repo::images::MediaVersionImageTarget;
use emby_media::{strm::StrmRelayHandler, transcode::TranscodeManager};
use serde_json::Value;
use std::borrow::Cow;
use std::time::{Duration, Instant};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock},
};
use tokio::sync::{Mutex, watch};
use tracing_subscriber::{EnvFilter, Registry, reload};

pub(crate) struct SubtitleState {
    access: emby_catalog::access::CatalogAccess,
    pub config: Arc<emby_core::config::AppConfig>,
    pub runtime_config: Arc<emby_app::runtime::RuntimeConfigStore>,
    pub direct_link: Arc<emby_playback::direct_link::DirectLinkService>,
    pub clouddrive: Arc<CloudDriveService>,
    media_extraction_locks: Arc<KeyedAsyncLocks<String>>,
    media_extraction_semaphore: Arc<tokio::sync::Semaphore>,
}

impl axum::extract::FromRef<ApiState> for SubtitleState {
    fn from_ref(state: &ApiState) -> Self {
        Self {
            access: emby_catalog::access::CatalogAccess::new(
                state.db.clone(),
                state.authorization.clone(),
            ),
            config: state.config.clone(),
            runtime_config: state.runtime_config.clone(),
            direct_link: state.direct_link.clone(),
            clouddrive: state.clouddrive.clone(),
            media_extraction_locks: state.media_extraction_locks.clone(),
            media_extraction_semaphore: state.media_extraction_semaphore.clone(),
        }
    }
}
impl SubtitleState {
    pub fn catalog_access(&self) -> emby_catalog::access::AccessService<'_> {
        self.access.service()
    }
    pub fn media_extraction_lock(&self, key: String) -> Arc<Mutex<()>> {
        self.media_extraction_locks.lock_for(key)
    }
    pub(crate) async fn acquire_media_extraction_permit(
        &self,
    ) -> ApiResult<tokio::sync::OwnedSemaphorePermit> {
        self.media_extraction_semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| ApiError::ServiceUnavailable("媒体提取并发队列暂不可用".into()))
    }
}

pub(crate) const DEFAULT_IMAGE_DIMENSION_CACHE_LIMIT: usize = 16_384;
pub(crate) const DEFAULT_IMAGE_TARGET_CACHE_LIMIT: usize = 16_384;
const IMAGE_TARGET_CACHE_TTL: Duration = Duration::from_secs(60);
const RENDERED_IMAGE_DISK_WRITE_CONCURRENCY: usize = 8;
// Includes both active writers and renders waiting for a writer.
const RENDERED_IMAGE_DISK_WRITE_QUEUE_LIMIT: usize = 16;

use emby_app::authentication::limits::LoginRateLimiter;
pub type LogFilterHandle = reload::Handle<EnvFilter, Registry>;

pub fn normalize_log_level(value: &str) -> Result<&'static str, &'static str> {
    match value.trim().to_ascii_uppercase().as_str() {
        "ERROR" => Ok("error"),
        "WARN" | "WARNING" => Ok("warn"),
        "INFO" => Ok("info"),
        "DEBUG" => Ok("debug"),
        "TRACE" => Ok("trace"),
        _ => Err("LogLevel must be ERROR, WARN, INFO, DEBUG, or TRACE"),
    }
}

/// Extended state used by all emby-api route handlers.
/// Wraps the core AppState and adds the TranscodeManager.
#[derive(Clone)]
pub struct ApiState {
    /// Core application state (DB, config, sessions, etc.)
    pub inner: AppState,
    pub(crate) tasks: Option<emby_app::tasks::TaskService>,
    /// Transcode manager for FFmpeg operations
    pub transcode_manager: Arc<TranscodeManager>,
    /// Process-wide HTTP client for remote STRM relay.  Reqwest clients own
    /// their connection pool, so rebuilding one per Range request prevents
    /// keep-alive and TLS reuse during seeking.
    pub strm_relay: StrmRelayHandler,
    /// Built-in CloudDrive2 integration service (gRPC-Web client, change
    /// monitor status, and playback prefetch coordinator).
    pub clouddrive: Arc<CloudDriveService>,
    /// Shared resolver configuration, redirect cache and recent resolution logs.
    pub direct_link: Arc<emby_playback::direct_link::DirectLinkService>,
    pub posterizarr: Arc<emby_app::posterizarr::PosterizarrService>,
    pub(crate) posterizarr_config_update_lock: Arc<Mutex<()>>,
    /// Built-in Emby-compatible Webhook configuration cache, test sender, and
    /// recent delivery log.
    pub webhooks: Arc<crate::webhooks::WebhookService>,
    /// Shared Trakt & DuckLog OAuth/scrobble/sync state (shared with dispatcher
    /// and scheduled tasks).
    pub scrobble: Arc<crate::scrobble::ScrobbleState>,
    /// Shared Playback Reporting runtime configuration & serialized settings handle.
    pub playback_reporting: Arc<crate::playback_reporting::PlaybackReportingState>,
    /// Optional process-control channel installed by the server binary.
    /// Test routers and embedded callers deliberately leave this unset.
    pub(crate) server_control_tx: Option<watch::Sender<ServerControl>>,
    /// Runtime-reloadable tracing filter installed by the server binary.
    log_filter: Option<LogFilterHandle>,
    pub(crate) session_updates: Arc<SessionUpdates>,
    pub(crate) browse: emby_app::browse::Browse,
    pub(crate) images: Arc<ImageState>,
    /// Collapses concurrent extraction requests for the same cached subtitle
    /// or attachment. This avoids launching multiple FFmpeg processes for a
    /// single cache miss.
    media_extraction_locks: Arc<KeyedAsyncLocks<String>>,
    pub(crate) playback: Arc<emby_playback::PlaybackRuntime>,
    /// Limits auxiliary FFmpeg work (subtitle and attachment extraction) so
    /// bursts of metadata requests cannot compete with active playback.
    media_extraction_semaphore: Arc<tokio::sync::Semaphore>,
    /// Bounds CPU-bound Argon2 work so authentication bursts do not occupy
    /// every Tokio worker that serves media APIs. Dynamically resizable live.
    pub(crate) password_verification_gate: Arc<DynamicGate>,
    /// FFmpeg's encoder inventory is fixed for the lifetime of the container.
    /// Cache it after the first administrator opens the encoding page instead
    /// of spawning FFmpeg for each codec definition request.
    pub(crate) video_codec_info: Arc<tokio::sync::OnceCell<Vec<Value>>>,
    /// Cached per-codec software encoder parameters (`V-E-libx264` / `V-E-libx265`)
    /// tagged with `AppState::global_cache_epoch()` so HLS playlist refreshes avoid
    /// hitting PostgreSQL while full cache invalidations (e.g. backup restore) clear them.
    pub(crate) software_encoder_settings: Arc<crate::encoder::EncoderCache>,
    /// Full archive generation and recovery are filesystem and database-wide
    /// operations and therefore run one at a time.
    pub(crate) backup_operation: Arc<StdMutex<BackupStatus>>,
    /// Sliding-window login brute-force limiter for public-network clients.
    pub(crate) login_rate_limiter: Arc<LoginRateLimiter>,
}

impl axum::extract::FromRef<ApiState> for emby_app::browse::Browse {
    fn from_ref(state: &ApiState) -> Self {
        state.browse.clone()
    }
}
impl ApiState {
    pub fn new(inner: AppState, transcode_manager: Arc<TranscodeManager>) -> Self {
        Self {
            software_encoder_settings: Arc::new(crate::encoder::EncoderCache::new(
                inner.db.clone(),
            )),
            webhooks: Arc::new(crate::webhooks::WebhookService::new(&inner)),
            images: Arc::new(ImageState::new(inner.remote_images())),
            browse: inner.browse(),
            inner,
            tasks: None,
            transcode_manager,
            strm_relay: StrmRelayHandler::new(),
            clouddrive: CloudDriveService::new(CloudDriveConfig::default()),
            direct_link: Arc::new(emby_playback::direct_link::DirectLinkService::new()),
            posterizarr: Arc::default(),
            posterizarr_config_update_lock: Arc::default(),
            scrobble: Arc::new(crate::scrobble::ScrobbleState::new()),
            playback_reporting: Arc::new(
                crate::playback_reporting::PlaybackReportingState::default(),
            ),
            server_control_tx: None,
            log_filter: None,
            session_updates: Arc::default(),
            media_extraction_locks: Arc::new(KeyedAsyncLocks::default()),
            playback: Arc::default(),
            media_extraction_semaphore: Arc::new(tokio::sync::Semaphore::new(
                std::thread::available_parallelism()
                    .map(|parallelism| parallelism.get().clamp(1, 4))
                    .unwrap_or(1),
            )),
            password_verification_gate: Arc::new(DynamicGate::new(
                default_password_verification_concurrency(),
            )),

            video_codec_info: Arc::new(tokio::sync::OnceCell::new()),

            backup_operation: Arc::new(StdMutex::new(BackupStatus::default())),
            login_rate_limiter: Arc::new(LoginRateLimiter::default()),
        }
    }

    pub fn with_tasks(mut self, tasks: emby_app::tasks::TaskService) -> Self {
        self.tasks = Some(tasks);
        self
    }

    pub(crate) fn task_service(&self) -> ApiResult<&emby_app::tasks::TaskService> {
        self.tasks.as_ref().ok_or_else(|| {
            ApiError::ServiceUnavailable("Scheduled task service is unavailable".into())
        })
    }

    pub fn with_server_control(mut self, tx: watch::Sender<ServerControl>) -> Self {
        self.server_control_tx = Some(tx);
        self
    }

    pub fn with_log_filter(mut self, log_filter: LogFilterHandle) -> Self {
        self.log_filter = Some(log_filter);
        self
    }

    pub fn with_clouddrive(mut self, clouddrive: Arc<CloudDriveService>) -> Self {
        self.clouddrive = clouddrive;
        self
    }

    pub fn with_scrobble(mut self, scrobble: Arc<crate::scrobble::ScrobbleState>) -> Self {
        self.scrobble = scrobble;
        self
    }

    pub fn with_playback_reporting(
        mut self,
        playback_reporting: Arc<crate::playback_reporting::PlaybackReportingState>,
    ) -> Self {
        self.playback_reporting = playback_reporting;
        self
    }

    pub fn validate_log_level(&self, value: &str) -> Result<&'static str, String> {
        let level = normalize_log_level(value).map_err(str::to_string)?;
        if self.log_filter.is_none() {
            return Err("Runtime log filtering is unavailable".into());
        }
        Ok(level)
    }

    pub fn set_log_level(&self, value: &str) -> Result<&'static str, String> {
        let level = self.validate_log_level(value)?;
        let Some(filter) = &self.log_filter else {
            return Err("Runtime log filtering is unavailable".into());
        };
        filter
            .reload(EnvFilter::new(level))
            .map_err(|error| format!("Cannot update log level: {error}"))?;
        Ok(level)
    }

    pub fn can_control_server(&self) -> bool {
        self.server_control_tx.is_some()
    }

    /// Requests a process action from the hosting server.
    ///
    /// The watch sender remains valid even if no web handler is currently
    /// awaiting a request, so a successfully installed channel is enough to
    /// accept the command exactly once for the current server lifecycle.
    pub fn request_server_control(&self, action: ServerControl) -> bool {
        let Some(tx) = &self.server_control_tx else {
            return false;
        };
        tx.send_replace(action);
        true
    }

    pub(crate) fn media_extraction_lock(&self, cache_key: String) -> Arc<Mutex<()>> {
        self.media_extraction_locks.lock_for(cache_key)
    }

    pub fn set_item_dto_concurrency(&self, limit: usize) {
        self.browse.set_item_dto_concurrency(limit);
    }

    pub fn set_password_verification_concurrency(&self, limit: usize) {
        self.password_verification_gate
            .set_limit(limit.clamp(1, MAX_PASSWORD_VERIFICATION_CONCURRENCY));
    }
}

impl std::ops::Deref for ApiState {
    type Target = AppState;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[cfg(test)]
mod tests;
