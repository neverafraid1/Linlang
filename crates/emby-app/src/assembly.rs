//! One-shot composition for HTTP. Only scoped services survive router assembly.
use crate::{
    authentication::limits::LoginRateLimiter,
    configuration::{LogControl, LogFilterHandle},
    runtime::ServiceFactory,
    sessions::SessionUpdates,
    types::ServerControl,
};
use emby_clouddrive::{CloudDriveConfig, CloudDriveService};
use emby_core::{
    concurrency::DynamicGate,
    config::{MAX_PASSWORD_VERIFICATION_CONCURRENCY, default_password_verification_concurrency},
};
use emby_media::transcode::TranscodeManager;
use std::sync::Arc;
use tokio::sync::watch;

pub struct ServiceWiring<'a> {
    app: &'a ServiceFactory,
    tasks: Option<crate::tasks::TaskService>,
    pub transcode_manager: Arc<TranscodeManager>,
    pub clouddrive: Arc<CloudDriveService>,
    pub direct_link: Arc<emby_playback::direct_link::DirectLinkService>,
    pub posterizarr: Arc<crate::posterizarr::PosterizarrService>,
    pub webhooks: Arc<crate::webhooks::WebhookService>,
    scrobble: Arc<crate::scrobble::ScrobbleState>,
    playback_reporting: Arc<crate::playback_reporting::PlaybackReportingState>,
    server_control_tx: Option<watch::Sender<ServerControl>>,
    pub logging: LogControl,
    pub playback: Arc<emby_playback::PlaybackRuntime>,
    pub session_updates: Arc<SessionUpdates>,
    remote: crate::artwork::remote::RemoteImages,
    artwork: crate::artwork::assets::Artwork,
    pub archive: crate::archive::ArchiveService,
    pub browse: crate::browse::Browse,
    password_verification_gate: Arc<DynamicGate>,
}
impl<'a> ServiceWiring<'a> {
    pub fn new(app: &'a ServiceFactory, transcode_manager: Arc<TranscodeManager>) -> Self {
        let remote = app.remote_images();
        let artwork = app.artwork(remote.clone());
        Self {
            app,
            transcode_manager,
            clouddrive: app
                .indexing
                .cloud
                .clone()
                .unwrap_or_else(|| CloudDriveService::new(CloudDriveConfig::default())),
            direct_link: Arc::new(emby_playback::direct_link::DirectLinkService::new()),
            posterizarr: Arc::default(),
            webhooks: Arc::new(app.webhooks_with_artwork(artwork.clone(), remote.clone())),
            scrobble: Arc::new(crate::scrobble::ScrobbleState::new()),
            playback_reporting: Arc::default(),
            tasks: None,
            server_control_tx: None,
            logging: LogControl::default(),
            playback: app.playback.clone(),
            session_updates: Arc::new(SessionUpdates::default()),
            remote,
            artwork,
            archive: app.archive(),
            browse: app.browse(),
            password_verification_gate: Arc::new(DynamicGate::new(
                default_password_verification_concurrency(),
            )),
        }
    }
    pub fn with_tasks(mut self, tasks: crate::tasks::TaskService) -> Self {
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

    pub fn set_image_render_concurrency(&self, limit: usize) {
        self.remote.set_image_render_concurrency(limit)
    }
    pub fn set_item_dto_concurrency(&self, limit: usize) {
        self.browse.set_item_dto_concurrency(limit);
    }

    pub fn set_password_verification_concurrency(&self, limit: usize) {
        self.password_verification_gate
            .set_limit(limit.clamp(1, MAX_PASSWORD_VERIFICATION_CONCURRENCY));
    }
    pub fn playback_activity(&self) -> impl Fn() -> bool + Send + 'static + use<> {
        let tasks = self.transcode_manager.active_tasks.clone();
        let playback = self.playback.clone();
        move || !tasks.is_empty() || playback.has_active_playback_at(std::time::Instant::now())
    }
    pub fn finish(self) -> HttpServices {
        let app = self.app;
        let updates = self.session_updates;
        let delivery = app.delivery(self.direct_link, self.clouddrive.clone());
        let encoders = app.encoder_service();
        let branding = app.branding();
        let tm = self.transcode_manager;
        let configuration = app.configuration(
            branding.clone(),
            crate::configuration::LiveLimits {
                logging: self.logging,
                transcode_manager: tm.clone(),
                images: self.remote.clone(),
                item_dto: self.browse.item_dto_gate(),
                passwords: self.password_verification_gate.clone(),
            },
        );
        let playback = app.playback_service(
            self.playback,
            updates.clone(),
            tm.clone(),
            self.clouddrive.clone(),
        );
        let users = app.users(
            updates.clone(),
            tm.clone(),
            self.password_verification_gate,
            Arc::new(LoginRateLimiter::default()),
            self.scrobble.clone(),
            self.webhooks.clone(),
        );
        HttpServices {
            maintenance: app.jobs.maintenance.clone(),
            configuration,
            playback,
            users,
            branding,
            sessions: app.sessions(updates.clone()),
            resources: app.resources(),
            accounts: app.accounts(),
            auth_keys: app.auth_keys(updates.clone(), tm.clone()),
            libraries: app.library_admin(),
            deletion: app.content_deletion(),
            artwork: self.artwork,
            metadata: app.metadata(self.remote),
            previews: app.preview_assets(),
            subtitles: app.subtitles(delivery.clone()),
            streams: app.streams(delivery.clone(), encoders.clone(), tm.clone()),
            segments: crate::streaming::HlsSegments::new(
                app.session_cache.streams.clone(),
                emby_catalog::access::CatalogAccess::new(app.db.clone(), app.authorization.clone()),
                app.media_cache.clone(),
                tm.clone(),
            ),
            playback_info: app.playback_info(delivery.clone(), self.browse.probes.clone()),
            encoders,
            delivery,
            archive: self.archive,
            browse: self.browse,
            config: app.config.clone(),
            runtime_config: app.runtime_config.clone(),
            tasks: self.tasks,
            session_cache: app.session_cache.clone(),
            log_broadcast_tx: app.log_broadcast_tx.clone(),
            enhancements: app.enhancements(),
            cloud: app.cloud_admin(self.clouddrive),
            posterizarr: app.posterizarr_admin(self.posterizarr),
            migration: app.migration_service(self.playback_reporting.clone()),
            backups: app.backups_with_transcode(
                Arc::default(),
                self.server_control_tx.clone(),
                Some(tm.clone()),
            ),
            server_control_tx: self.server_control_tx,
            lists: app.lists(),
            devices: app.devices(updates.clone(), tm.clone()),
            webhooks: self.webhooks,
            scrobble: crate::scrobble::ScrobbleAccounts {
                context: app.scrobble_context(),
                scrobble: self.scrobble,
            },
            reports: app.reports(self.playback_reporting, updates, tm),
            ws_broadcast_tx: app.ws_broadcast_tx.clone(),
            ws_admin_broadcast_tx: app.ws_admin_broadcast_tx.clone(),
        }
    }
}
/// Consumed by the HTTP composition root. No connection pool or engine handles.
pub struct HttpServices {
    pub maintenance: Arc<crate::runtime::MaintenanceAdmission>,
    pub configuration: crate::configuration::Configuration,
    pub playback: crate::playback::PlaybackService,
    pub users: crate::authentication::users::Users,
    pub branding: crate::branding::Branding,
    pub sessions: crate::sessions::projection::Sessions,
    pub resources: crate::resource_ids::ResourceLookup,
    pub accounts: crate::authentication::Accounts,
    pub auth_keys: crate::authentication::keys::AuthKeys,
    pub libraries: crate::library_admin::LibraryAdmin,
    pub deletion: crate::media_cleanup::ContentDeletion,
    pub artwork: crate::artwork::assets::Artwork,
    pub metadata: crate::metadata::manual::Metadata,
    pub previews: crate::bif::PreviewAssets,
    pub subtitles: crate::subtitles::SubtitleState,
    pub streams: crate::streaming::StreamState,
    pub segments: crate::streaming::HlsSegments,
    pub playback_info: crate::playback_info::PlaybackInfo,
    pub encoders: Arc<crate::encoder::EncoderService>,
    pub delivery: crate::delivery::Delivery,
    pub archive: crate::archive::ArchiveService,
    pub browse: crate::browse::Browse,
    pub config: Arc<emby_core::config::AppConfig>,
    pub runtime_config: Arc<crate::runtime::RuntimeConfigStore>,
    pub tasks: Option<crate::tasks::TaskService>,
    pub server_control_tx: Option<watch::Sender<ServerControl>>,
    pub session_cache: crate::runtime::SessionRegistry,
    pub log_broadcast_tx: Arc<tokio::sync::broadcast::Sender<String>>,
    pub enhancements: crate::enhancements::Enhancements,
    pub cloud: crate::clouddrive::admin::CloudDriveAdmin,
    pub posterizarr: crate::posterizarr::PosterizarrAdmin,
    pub migration: crate::emby_migration::MigrationService,
    pub backups: crate::backup::BackupContext,
    pub lists: crate::browse::lists::ListState,
    pub devices: crate::authentication::devices::Devices,
    pub webhooks: Arc<crate::webhooks::WebhookService>,
    pub scrobble: crate::scrobble::ScrobbleAccounts,
    pub reports: crate::playback_reporting::reports::Reports,
    pub ws_broadcast_tx: Arc<tokio::sync::broadcast::Sender<String>>,
    pub ws_admin_broadcast_tx: Arc<tokio::sync::broadcast::Sender<String>>,
}
