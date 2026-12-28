//! Extended application state for emby-api, wrapping AppState with TranscodeManager.

mod sessions;
pub(crate) use sessions::*;
mod images;

pub(crate) use images::*;

use dashmap::{DashMap, mapref::entry::Entry};
pub use emby_app::http_client::{ProxyClientBuildError, ProxyHttpClientCache};
pub use emby_app::types::{BackupStatus, EMBY_COMPAT_VERSION, ServerControl, emby_date};
use emby_app::{runtime::AppState, sessions::SessionUpdates};
use emby_clouddrive::{CloudDriveConfig, CloudDriveService};
use emby_core::{
    concurrency::{DynamicGate, lock_unpoisoned},
    config::{
        MAX_PASSWORD_VERIFICATION_CONCURRENCY, MAX_RENDERED_IMAGE_MEM_ENTRY_BYTES,
        default_password_verification_concurrency, rendered_image_memory_cache_bytes,
    },
};
use emby_db::repo::images::MediaVersionImageTarget;
use emby_media::transcode::TranscodeManager;
use std::borrow::Cow;
use std::time::{Duration, Instant};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock},
};
use tokio::sync::watch;

pub(crate) use emby_app::subtitles::SubtitleState;
impl axum::extract::FromRef<ApiState> for SubtitleState {
    fn from_ref(state: &ApiState) -> Self {
        state.subtitles.clone()
    }
}
pub(crate) const DEFAULT_IMAGE_DIMENSION_CACHE_LIMIT: usize = 16_384;
pub(crate) const DEFAULT_IMAGE_TARGET_CACHE_LIMIT: usize = 16_384;
const IMAGE_TARGET_CACHE_TTL: Duration = Duration::from_secs(60);
const RENDERED_IMAGE_DISK_WRITE_CONCURRENCY: usize = 8;
// Includes both active writers and renders waiting for a writer.
const RENDERED_IMAGE_DISK_WRITE_QUEUE_LIMIT: usize = 16;

use emby_app::authentication::limits::LoginRateLimiter;
use emby_app::configuration::{LogControl, LogFilterHandle};
/// Extended state used by all emby-api route handlers.
/// Wraps the core AppState and adds the TranscodeManager.
#[derive(Clone)]
pub struct ApiState {
    /// Core application state (DB, config, sessions, etc.)
    pub inner: AppState,
    pub(crate) tasks: Option<emby_app::tasks::TaskService>,
    /// Transcode manager for FFmpeg operations
    pub transcode_manager: Arc<TranscodeManager>,
    pub(crate) delivery: emby_app::delivery::Delivery,
    /// Built-in CloudDrive2 integration service (gRPC-Web client, change
    /// monitor status, and playback prefetch coordinator).
    pub clouddrive: Arc<CloudDriveService>,
    /// Shared resolver configuration, redirect cache and recent resolution logs.
    pub direct_link: Arc<emby_playback::direct_link::DirectLinkService>,
    pub posterizarr: Arc<emby_app::posterizarr::PosterizarrService>,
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
    pub logging: LogControl,
    pub(crate) session_updates: Arc<SessionUpdates>,
    pub(crate) branding: emby_app::branding::Branding,
    pub(crate) browse: emby_app::browse::Browse,
    pub(crate) images: Arc<ImageState>,
    pub(crate) subtitles: SubtitleState,
    pub(crate) playback: Arc<emby_playback::PlaybackRuntime>,
    /// Bounds CPU-bound Argon2 work so authentication bursts do not occupy
    /// every Tokio worker that serves media APIs. Dynamically resizable live.
    pub(crate) password_verification_gate: Arc<DynamicGate>,
    pub(crate) encoders: Arc<emby_app::encoder::EncoderService>,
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
        let direct_link = Arc::new(emby_playback::direct_link::DirectLinkService::new());
        let clouddrive = CloudDriveService::new(CloudDriveConfig::default());
        let delivery = inner.delivery(direct_link.clone(), clouddrive.clone());
        Self {
            subtitles: inner.subtitles(delivery.clone()),
            delivery,
            encoders: inner.encoder_service(),
            webhooks: Arc::new(crate::webhooks::WebhookService::new(&inner)),
            images: Arc::new(ImageState::new(inner.remote_images())),
            branding: inner.branding(),
            browse: inner.browse(),
            inner,
            tasks: None,
            transcode_manager,
            direct_link,
            clouddrive,
            posterizarr: Arc::default(),
            scrobble: Arc::new(crate::scrobble::ScrobbleState::new()),
            playback_reporting: Arc::new(
                crate::playback_reporting::PlaybackReportingState::default(),
            ),
            server_control_tx: None,
            logging: LogControl::default(),
            session_updates: Arc::default(),

            playback: Arc::default(),
            password_verification_gate: Arc::new(DynamicGate::new(
                default_password_verification_concurrency(),
            )),

            backup_operation: Arc::new(StdMutex::new(BackupStatus::default())),
            login_rate_limiter: Arc::new(LoginRateLimiter::default()),
        }
    }

    pub fn with_tasks(mut self, tasks: emby_app::tasks::TaskService) -> Self {
        self.tasks = Some(tasks);
        self
    }

    pub fn with_server_control(mut self, tx: watch::Sender<ServerControl>) -> Self {
        self.server_control_tx = Some(tx);
        self
    }

    pub fn with_log_filter(mut self, log_filter: LogFilterHandle) -> Self {
        self.logging = LogControl::new(log_filter);
        self
    }

    pub fn with_clouddrive(mut self, clouddrive: Arc<CloudDriveService>) -> Self {
        self.delivery.set_clouddrive(clouddrive.clone());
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
