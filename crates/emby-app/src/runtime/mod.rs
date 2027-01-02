use dashmap::DashMap;
use emby_core::settings::EnhancementConfig;
use emby_core::state::FsEvent;
use emby_core::{
    concurrency::{DynamicGate, RemoteStrmThrottle},
    config::{
        AppConfig, DEFAULT_IO_SEMAPHORE_LIMIT, DEFAULT_SCAN_DELETE_PROTECT_MAX_RATIO_PERCENT,
        DEFAULT_SCAN_DELETE_PROTECT_MIN_ITEMS, auto_probe_concurrency, available_logical_cpus,
    },
    jobs::{
        ActiveJobGuard, ActiveJobTracker, CancelReason, JobCancelGuard, JobCancellationRegistry,
    },
};
use emby_db::PgPool;
use emby_playback::progress::PlaybackProgressUpdate;
use emby_playback::track_selection::{
    PLAYBACK_TRACK_PREFERENCES_SETTING_KEY, PlaybackTrackPreferences,
};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, RwLock, Semaphore, broadcast, mpsc, watch};
use uuid::Uuid;

mod settings;
pub use settings::{
    ClientNetworkPolicy, ParsedNetwork, RuntimeConfigStore, ScanDeleteSettings,
    is_endpoint_ip_in_networks, is_local_ip_in_networks, is_local_network_address,
};
pub(crate) use settings::{NETWORK_POLICY_SCOPE, network_policy_key, validate_proxy};
mod sessions;
pub use sessions::*;
mod jobs;
#[cfg(feature = "test-support")]
pub(crate) use crate::test_support::spawn_job;
pub use jobs::*;
#[cfg(not(feature = "test-support"))]
pub(crate) use tokio::spawn as spawn_job;
mod events;
pub use events::LibraryEvents;
mod scraping;
pub use events::*;

const LOCAL_SESSION_TTL: Duration = Duration::from_secs(600);
const LOCAL_SESSION_CACHE_LIMIT: usize = 16_384;
const LOCAL_DEVICE_DISABLED_CACHE_LIMIT: usize = 16_384;
const RECENTLY_DELETED_PATH_TTL: Duration = Duration::from_secs(60);
const RECENTLY_DELETED_PATH_LIMIT: usize = 4096;
const LOG_BROADCAST_CAPACITY: usize = 512;
/// Live per-session WebSocket registration. Keeping the only broadcast `Sender`
/// inside `ServiceFactory::ws_connections` (never cloned into the socket task) ensures
/// revoking a session, user, or device immediately closes the socket's receiver.
#[derive(Clone)]
pub struct WsSessionConnection {
    pub connection_id: u64,
    pub user_id: Uuid,
    // A routing key can be a log subscription or include a device alias.
    // Neither determines which session granted access.
    session_id: String,
    session_device_id: String,
    pub device_id: String,
    token_hash: [u8; 32],
    pub tx: broadcast::Sender<String>,
}

pub const ENHANCEMENTS_SETTING_KEY: &str = "linlang_enhancements_v1";
/// Trust forwarding headers, classify LAN clients and filter WAN addresses as one policy.
#[derive(Debug, Clone, Default)]
pub struct ClientNetworkConfig {
    pub is_behind_proxy: bool,
    pub local_networks: Vec<ParsedNetwork>,
    pub remote_ip_filter: Vec<ParsedNetwork>,
    pub is_remote_ip_filter_blacklist: bool,
    #[doc(hidden)]
    pub cached_policy: Option<ClientNetworkPolicy>,
}

impl PartialEq for ClientNetworkConfig {
    fn eq(&self, other: &Self) -> bool {
        self.is_behind_proxy == other.is_behind_proxy
            && self.local_networks == other.local_networks
            && self.remote_ip_filter == other.remote_ip_filter
            && self.is_remote_ip_filter_blacklist == other.is_remote_ip_filter_blacklist
    }
}

impl Eq for ClientNetworkConfig {}

/// 运行时可修改的配置（通过 API 写入数据库，热更新无需重启）
#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub posterizarr: emby_core::posterizarr::PosterizarrRuntimeConfig,
    pub tmdb_api_key: Option<String>,
    pub tvdb_api_key: Option<String>,
    pub fanart_api_key: Option<String>,
    pub bangumi_access_token: Option<String>,
    pub opensubtitles_api_key: Option<String>,
    pub opensubtitles_username: Option<String>,
    pub opensubtitles_password: Option<String>,
    pub server_name: Option<String>,
    /// None means the persisted culture has not been loaded yet.
    pub ui_culture: Option<String>,
    pub preferred_metadata_language: Option<String>,
    pub metadata_country_code: Option<String>,
    /// HTTP 代理地址，如 "http://127.0.0.1:7890"
    pub http_proxy: Option<String>,
    /// None until storage has been read. A malformed row disables all clients.
    pub(crate) proxy_status: Option<emby_core::DomainResult<()>>,
    /// 硬件转码偏好: none / auto / vaapi / qsv / nvenc
    pub hardware_acceleration: String,
    /// 硬解转码在首片/首字节前非零退出时自动回退软件转码（默认关闭，防止低功耗设备 CPU 飙升）
    pub allow_hw_transcode_software_fallback: bool,
    /// 允许服务端实时提取本地视频内嵌字幕（默认关闭，保护网盘挂载与降低 I/O）
    pub enable_subtitle_extraction: bool,
    /// 允许服务端实时提取本地视频内嵌字体等附件（默认关闭）
    pub enable_on_the_fly_attachment_extraction: bool,
    /// 反向代理与局域网白名单缓存（None 表示尚未从数据库加载）
    pub client_network: Option<ClientNetworkConfig>,
    /// 全局公网播放码率上限（bits/sec；None 表示尚未加载，Some(Ok(0)) 表示不限制，Some(Err(_)) 表示持久化配置损坏需 fail-closed）
    pub remote_client_bitrate_limit: Option<emby_core::DomainResult<u64>>,
    /// 全局远程访问开关（None 表示尚未加载，Some(Ok(true)) 默认允许，Some(Err(_)) 表示持久化配置损坏需 fail-closed）
    pub enable_remote_access: Option<emby_core::DomainResult<bool>>,
    /// 是否启用局域网 UDP 7359 自动发现
    pub discovery_enabled: Option<emby_core::DomainResult<bool>>,
    /// 局域网自动发现通告地址（留空时按路由表自动推导本机局域网 IP + 端口）
    pub discovery_advertise_url: Option<emby_core::DomainResult<Option<String>>>,
    /// True only after a complete, validated snapshot of the deletion policy.
    pub delete_settings_ready: bool,
    /// 挂载异常/大批量误删保护的最小基线条目数
    pub scan_delete_protect_min_items: usize,
    /// 单次全量扫描允许自动删除的最大占比（0-100，设为 100 关闭比例保护）
    pub scan_delete_protect_max_ratio_percent: u8,
    /// 全局媒体增强与后台自动化策略
    pub enhancements: EnhancementConfig,
    /// 全局默认音轨与字幕语言偏好策略
    pub playback_track_preferences: emby_core::DomainResult<PlaybackTrackPreferences>,
    /// Test-only TMDB API base override (never populated from production config, env, or routes).
    #[doc(hidden)]
    pub tmdb_api_base_override: Option<String>,
}

impl RuntimeConfig {
    pub fn effective_metadata_country(&self) -> &str {
        self.metadata_country_code
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or("US")
    }
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            posterizarr: Default::default(),
            tmdb_api_key: None,
            tvdb_api_key: None,
            fanart_api_key: None,
            bangumi_access_token: None,
            opensubtitles_api_key: None,
            opensubtitles_username: None,
            opensubtitles_password: None,
            server_name: None,
            ui_culture: None,
            preferred_metadata_language: None,
            metadata_country_code: None,
            http_proxy: None,
            proxy_status: None,
            hardware_acceleration: "none".to_string(),
            allow_hw_transcode_software_fallback: false,
            enable_subtitle_extraction: false,
            enable_on_the_fly_attachment_extraction: false,
            client_network: None,
            remote_client_bitrate_limit: None,
            enable_remote_access: None,
            discovery_enabled: None,
            discovery_advertise_url: None,
            delete_settings_ready: false,
            scan_delete_protect_min_items: DEFAULT_SCAN_DELETE_PROTECT_MIN_ITEMS,
            scan_delete_protect_max_ratio_percent: DEFAULT_SCAN_DELETE_PROTECT_MAX_RATIO_PERCENT,
            enhancements: EnhancementConfig::default(),
            playback_track_preferences: Ok(PlaybackTrackPreferences::default()),
            tmdb_api_base_override: None,
        }
    }
}

impl SessionRegistry {
    /// Evict all cached sessions and terminate live WebSocket connections
    /// (for example when global `EnableRemoteAccess` is disabled so existing
    /// remote sessions and sockets cannot linger).
    pub fn evict_all_cached_sessions_and_sockets(&self) {
        self.advance_auth_cache_epoch();
        self.sessions.clear();
        self.api_key_sessions.clear();
        self.ws_connections.clear();
        self.streams.clear();
    }
}

pub fn non_empty_config_value(value: Option<String>) -> Option<String> {
    value
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

#[derive(Clone)]
pub struct ResourceBudget {
    /// 文件 I/O 并发信号量（扫描时限流）
    pub io_semaphore: Arc<Semaphore>,

    /// 媒体探测底层并发信号量（按可用逻辑核数自适应收敛为 2..=16，避免小核容器创建过多并发探测线程）
    pub probe_semaphore: Arc<Semaphore>,

    /// 进程级后台重任务共享 CPU 预算信号量（可用逻辑核数一半、至少 1）：
    /// 统一约束后台扫描探测、BIF/章节抽帧 FFmpeg 与片头指纹 FFmpeg，
    /// 不约束前台 PlaybackInfo、转码、海报渲染及网盘限速睡眠。
    pub background_cpu_budget: Arc<Semaphore>,

    /// 进程级全局后台媒体信息探测并发门控（由「媒体增强」热更新，扫描/手动刷新共享）
    pub background_probe_gate: Arc<DynamicGate>,

    /// 进程级全局元数据刮削并发门控（由「媒体增强」热更新，扫描/追更/手动刷新共享）
    pub metadata_scrape_gate: Arc<DynamicGate>,

    /// 进程级全局片头片尾与视频缩略图分析并发门控（由「媒体增强」热更新，片头/缩略图共享）
    pub analysis_gate: Arc<DynamicGate>,

    /// 进程级远程 STRM 后台探测最小请求间隔限流器（跨扫描共享，取得执行许可后限流）
    pub remote_strm_throttle: Arc<RemoteStrmThrottle>,

    /// Only one whole-library marker analysis may run at a time. Individual
    /// FFmpeg work is additionally bounded by `io_semaphore`.
    pub intro_detection_semaphore: Arc<Semaphore>,
    /// Serializes scheduled and post-scan preview extraction so two library
    /// sweeps cannot compete for the same BIF/chapter cache files.
    pub video_preview_semaphore: Arc<Semaphore>,
}
#[derive(Clone)]
pub struct IndexingState {
    pub cloud: Option<Arc<emby_clouddrive::CloudDriveService>>,
    /// Shared by archive moves, watcher pairing, discovery and reconciliation.
    pub path_protection: emby_core::state::PathProtectionRegistry,
    /// Optional bounded tap for original CD2 arrivals, attached before bridge startup.
    pub archive_cloud_events_tx: Option<mpsc::Sender<emby_clouddrive::CloudFsChange>>,
    pub(crate) deletion_locks: Arc<emby_core::concurrency::KeyedAsyncLocks<std::path::PathBuf>>,
    /// A migration invokes its own index-only scan and then writes source
    /// metadata. Normal enrichment must not race those writes.
    active_library_imports: Arc<DashMap<i64, ()>>,

    /// Paths recently removed by Linlang's own delete endpoints (scoped per
    /// `(library_id, canonical_path)`) so the resulting CD2 / inotify `Deleted`
    /// echo is ignored only for the library that already removed the catalog row.
    recently_deleted_paths: Arc<DashMap<(i64, String), Instant>>,

    /// Per-library mutex serializing library scans with realtime TV orphan
    /// hierarchy pruning so newly created Series/Season rows are never deleted
    /// before their episodes are inserted.
    library_scan_locks: Arc<DashMap<i64, Arc<tokio::sync::Mutex<()>>>>,

    /// Libraries currently executing an active full or incremental scan
    /// (distinct from transient short mutation locks for realtime rename/delete).
    active_library_scans: Arc<DashMap<i64, usize>>,

    /// Wakes waiters (such as realtime TV orphan pruning) if an active library
    /// scan begins while they are waiting for a transient short mutation lock.
    pub library_scan_started_notify: Arc<Notify>,

    /// Flags libraries that deferred realtime TV orphan pruning because a scan
    /// was already running; the active scan drains this flag before finishing.
    pending_tv_orphan_prunes: Arc<DashMap<i64, ()>>,

    /// 文件系统事件发送端（有界通道，背压保护）
    pub fs_event_tx: mpsc::Sender<FsEvent>,

    /// Wakes the library filesystem watcher reconciler immediately whenever
    /// libraries or their realtime/auto-refresh options change.
    pub library_watchers_notify: Arc<Notify>,

    /// Dedicated invalidation signal for cached physical library roots in the
    /// CloudDrive2 bridge (never competes with `library_watchers_notify`).
    cloud_roots_tx: watch::Sender<u64>,

    /// Wakes the metadata scrape resume worker when new durable scrape rows
    /// are enqueued or deferred so an empty queue incurs zero idle wakeups.
    pub scrape_queue_notify: Arc<Notify>,
}
#[derive(Clone, Default)]
pub struct JobRuntime {
    job_cancellations: JobCancellationRegistry,
    restore_coordinators: ActiveJobTracker,
    pub maintenance: Arc<MaintenanceAdmission>,
    pub(crate) backup_owners: Arc<BackupOwners>,
}
/// Startup-only service factory. Handlers and workers own their scoped dependencies.
/// Only test fixtures can duplicate the factory to simulate restarts.
#[cfg_attr(any(test, feature = "test-support"), derive(Clone))]
pub struct ServiceFactory {
    /// PostgreSQL 连接池
    pub db: PgPool,

    /// 应用配置（只读，Arc 共享）
    pub config: Arc<AppConfig>,

    pub session_cache: SessionRegistry,
    pub authorization: emby_catalog::AuthorizationCache,
    pub media_cache: emby_catalog::MediaReadCache,
    pub budget: ResourceBudget,
    pub indexing: IndexingState,
    pub(crate) archive: Arc<crate::archive::ArchiveRuntime>,
    pub playback: Arc<emby_playback::PlaybackRuntime>,
    pub jobs: JobRuntime,
    pub actor_enrichment: emby_scraping::scraper::ActorEnrichmentRuntime,
    pub(crate) import_admission: Arc<crate::emby_migration::MigrationAdmission>,
    pub providers: emby_metadata::provider::ProviderResources,

    /// 防止手动/后台中文搜索索引重建并发重入
    pub search_index_rebuild_running: Arc<AtomicBool>,

    /// 播放进度上报通道。进度是高频、可合并的状态，后台只持久化每个
    /// 会话最新的位置，避免每个客户端心跳直接写 PostgreSQL。
    pub playback_progress_tx: mpsc::Sender<PlaybackProgressUpdate>,

    events: LibraryEvents,
    pub posterizarr_dispatch_tx:
        Option<mpsc::Sender<emby_core::posterizarr::PosterizarrDispatchEvent>>,

    /// Optional non-blocking coalescing queue feeding the asynchronous
    /// Playback Reporting worker. `None` when playback reporting is not
    /// attached (e.g. isolated unit tests).
    pub playback_reporting_queue: Option<crate::playback_reporting::PlaybackReportingQueue>,

    /// 全局 WebSocket 广播通道（向所有连接的客户端广播）
    pub ws_broadcast_tx: Arc<tokio::sync::broadcast::Sender<String>>,

    /// Administrative events such as metadata refreshes and migration progress.
    pub ws_admin_broadcast_tx: Arc<broadcast::Sender<String>>,

    /// Live tracing log lines broadcast in-process to admin log streams,
    /// avoiding per-connection disk polling on the active log file.
    pub log_broadcast_tx: Arc<broadcast::Sender<String>>,

    /// 运行时可修改配置（通过 API 写入，热更新无需重启）
    pub runtime_config: Arc<RuntimeConfigStore>,

    /// Shared real-time disk cache byte budget for rendered image variants.
    pub rendered_disk_budget: Arc<crate::workers::RenderedDiskCacheBudget>,
}

impl ServiceFactory {
    pub fn with_rendered_disk_budget(
        mut self,
        budget: Arc<crate::workers::RenderedDiskCacheBudget>,
    ) -> Self {
        self.rendered_disk_budget = budget;
        self
    }

    pub fn catalog_access(&self) -> emby_catalog::access::AccessService<'_> {
        emby_catalog::access::AccessService {
            db: &self.db,
            authorization: &self.authorization,
        }
    }

    pub fn library_admin(&self) -> crate::library_admin::LibraryAdmin {
        crate::library_admin::LibraryAdmin {
            jobs: self.jobs.clone(),
            db: self.db.clone(),
            authorization: self.authorization.clone(),
            media_cache: self.media_cache.clone(),
            images: self.image_store(),
            removals: self.removal_effects(),
            indexing: self.indexing.clone(),
            runtime_config: self.runtime_config.clone(),
            providers: self.providers.clone(),
            server_id: self.config.server_id.clone(),
        }
    }
    pub fn new(
        db: PgPool,
        config: AppConfig,
        fs_event_tx: mpsc::Sender<FsEvent>,
    ) -> (
        Self,
        mpsc::Receiver<String>,
        mpsc::Receiver<PlaybackProgressUpdate>,
    ) {
        let config = Arc::new(config);
        let (activity_tx, activity_rx) = mpsc::channel(8192);
        let (playback_progress_tx, playback_progress_rx) = emby_playback::progress::channel();
        let (ws_broadcast_tx, _) = broadcast::channel(256);
        let (ws_admin_broadcast_tx, _) = broadcast::channel(256);
        let (log_broadcast_tx, _) = broadcast::channel(LOG_BROADCAST_CAPACITY);
        let (cloud_roots_tx, _cloud_roots_rx) = watch::channel(0_u64);
        let defaults = EnhancementConfig::default();
        let runtime_config = Arc::new(RuntimeConfigStore::default());
        let auth_cache_epoch = Arc::new(AtomicU64::new(0));
        let jobs = JobRuntime::default();
        let actor_enrichment =
            emby_scraping::scraper::ActorEnrichmentRuntime::new(jobs.subscribe_job_shutdown());
        let (archive_tx, archive_rx) = mpsc::channel(1024);
        let state = Self {
            archive: Arc::new(crate::archive::ArchiveRuntime::new(archive_rx)),
            playback: Arc::default(),
            media_cache: emby_catalog::MediaReadCache::new(),
            authorization: emby_catalog::AuthorizationCache::new(auth_cache_epoch.clone()),
            providers: emby_metadata::provider::ProviderResources::default(),
            session_cache: SessionRegistry {
                streams: Default::default(),
                sessions: Arc::new(DashMap::new()),
                api_key_sessions: Arc::new(DashMap::new()),
                token_loads: Arc::default(),
                auth_cache_epoch,
                device_disabled: Arc::new(DashMap::new()),
                activity_tx,
                ws_connections: Arc::new(DashMap::new()),
                ws_connection_seq: Arc::new(AtomicU64::new(1)),
            },
            budget: ResourceBudget {
                io_semaphore: Arc::new(Semaphore::new(DEFAULT_IO_SEMAPHORE_LIMIT)),
                probe_semaphore: Arc::new(Semaphore::new(available_logical_cpus().clamp(2, 16))),
                background_cpu_budget: Arc::new(Semaphore::new(auto_probe_concurrency())),
                background_probe_gate: Arc::new(DynamicGate::new(defaults.media_info_concurrency)),
                metadata_scrape_gate: Arc::new(DynamicGate::new(
                    defaults.metadata_scrape_concurrency,
                )),
                analysis_gate: Arc::new(DynamicGate::new(defaults.marker_detection_concurrency)),
                remote_strm_throttle: Arc::new(RemoteStrmThrottle::new()),
                intro_detection_semaphore: Arc::new(Semaphore::new(1)),
                video_preview_semaphore: Arc::new(Semaphore::new(1)),
            },
            indexing: IndexingState {
                cloud: None,
                path_protection: emby_core::state::PathProtectionRegistry::new(),
                archive_cloud_events_tx: Some(archive_tx),
                deletion_locks: Arc::default(),
                active_library_imports: Arc::new(DashMap::new()),
                recently_deleted_paths: Arc::new(DashMap::new()),
                library_scan_locks: Arc::new(DashMap::new()),
                active_library_scans: Arc::new(DashMap::new()),
                library_scan_started_notify: Arc::new(Notify::new()),
                pending_tv_orphan_prunes: Arc::new(DashMap::new()),
                fs_event_tx,
                library_watchers_notify: Arc::new(Notify::new()),
                cloud_roots_tx,
                scrape_queue_notify: Arc::new(Notify::new()),
            },
            jobs,
            actor_enrichment,
            import_admission: Arc::default(),
            db,
            search_index_rebuild_running: Arc::new(AtomicBool::new(false)),
            config,
            playback_progress_tx,
            events: LibraryEvents::default(),
            posterizarr_dispatch_tx: None,
            playback_reporting_queue: None,
            ws_broadcast_tx: Arc::new(ws_broadcast_tx),
            ws_admin_broadcast_tx: Arc::new(ws_admin_broadcast_tx),
            log_broadcast_tx: Arc::new(log_broadcast_tx),
            runtime_config,
            rendered_disk_budget: Arc::new(crate::workers::RenderedDiskCacheBudget::new(
                crate::workers::DEFAULT_RENDERED_IMAGE_DISK_CACHE_BYTES,
            )),
        };
        (state, activity_rx, playback_progress_rx)
    }
}

#[cfg(any(test, feature = "test-support"))]
impl ServiceFactory {
    pub fn isolated(config: AppConfig) -> crate::AppResult<Self> {
        let pool =
            emby_db::PgPool::connect_lazy(&config.database_url).map_err(emby_db::DbError::from)?;
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let state = Self::new(pool, config, tx).0;
        // The offline fixture has no outbound proxy or discovery overrides.
        state
            .runtime_config
            .try_write()
            .map_err(|error| crate::AppError::InternalError(error.to_string()))?
            .load_network_services(&Default::default())?;
        Ok(state)
    }

    pub fn isolated_wiring(&self) -> crate::assembly::ServiceWiring<'_> {
        crate::assembly::ServiceWiring::new(
            self,
            Arc::new(emby_media::transcode::TranscodeManager::new(
                &self.config.ffmpeg_path,
                &self.config.transcode_dir,
            )),
        )
    }
}

#[cfg(test)]
pub(crate) mod tests;

pub use emby_library::reconcile::MAX_LIBRARY_CHANGED_ITEM_IDS;
pub fn broadcast_library_changed(
    tx: &tokio::sync::broadcast::Sender<String>,
    added: &[String],
    removed: &[String],
    updated: &[String],
    folders: &[String],
) {
    let msg = WsMessage {
        message_type: "LibraryChanged".into(),
        data: serde_json::json!({
            "ItemsAdded": added,
            "ItemsRemoved": removed,
            "ItemsUpdated": updated,
            "FoldersAddedTo": folders,
            "FoldersRemovedFrom": [],
            "IsEmpty": false,
        }),
        message_id: uuid::Uuid::new_v4().to_string(),
    };
    if let Ok(json) = serde_json::to_string(&msg) {
        let _ = tx.send(json);
    }
}
