//! Top-level [`CloudDriveService`] facade coordinating atomic live config
//! snapshots, client caching, the file-system change monitor, and playback prefetch.

use std::path::Path;
use std::sync::{Arc, Mutex as StdMutex};

use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, mpsc, watch};

use crate::{
    client::{CloudDriveClient, MountReadMode, Reconciliation},
    config::CloudDriveConfig,
    grpc_web::{GrpcStatus, GrpcWebError},
    models::{
        ChangeMonitorStatusDto, CloudAccountsDto, CloudDriveInfoDto, DirectPlaybackResultDto,
        NotifyFolderResultDto, PathMapping, PathMappingsDto, PrefetchStatusDto, ResolveResultDto,
    },
    monitor::{CloudFsChange, FileSystemChangeMonitor},
    path::{PathResolver, StorageRoute, parse_prefix_overrides},
    prefetch::{PlaybackInstanceKey, PlaybackPrefetchService},
    proto::{CloudDriveFile, CreateFolderResult, FileOperationResult, MoveFileConflictPolicy},
};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct TestConnectionResult {
    pub ok: bool,
    pub connected: bool,
    pub authenticated: bool,
    pub system_ready: bool,
    pub account_name: String,
    pub mount_count: usize,
    pub mappings: Vec<PathMapping>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Atomic runtime bundle published through a single `watch` channel so config,
/// HTTP client, and prefetch state never skew across live reloads.
pub(crate) struct RuntimeSnapshot {
    pub(crate) config: CloudDriveConfig,
    pub(crate) config_loaded: bool,
    pub(crate) client: Result<Arc<CloudDriveClient>, String>,
    pub(crate) prefetch: Arc<PlaybackPrefetchService>,
}

/// One operation's view of CloudDrive2. Reloads affect newly opened sessions
/// only. Mount discovery still reads live flags from the pinned server.
#[derive(Clone)]
pub struct CloudDriveWriteSession {
    snapshot: Arc<RuntimeSnapshot>,
}

/// Subscribes to live [`CloudDriveService::reconfigure`] updates without
/// exposing internal runtime snapshots.
pub struct ConfigReloadWatcher {
    snapshot_rx: watch::Receiver<Arc<RuntimeSnapshot>>,
}

impl ConfigReloadWatcher {
    /// Resolves with `true` when a new configuration snapshot is published,
    /// or `false` if the service was dropped.
    pub async fn changed(&mut self) -> bool {
        self.snapshot_rx.changed().await.is_ok()
    }
}

pub struct CloudDriveService {
    snapshot_tx: watch::Sender<Arc<RuntimeSnapshot>>,
    reconfigure_lock: StdMutex<()>,
    config_update_lock: AsyncMutex<()>,
    monitor: Arc<FileSystemChangeMonitor>,
    prefetch_activity: Arc<tokio::sync::Notify>,
}

fn build_client(config: &CloudDriveConfig) -> Result<Arc<CloudDriveClient>, String> {
    if !config.is_configured() {
        return Err("CloudDrive2 URL is not configured.".into());
    }
    CloudDriveClient::new(config.clone())
        .map(Arc::new)
        .map_err(|error| error.to_string())
}

impl CloudDriveService {
    pub fn new(config: CloudDriveConfig) -> Arc<Self> {
        Self::from_initial_config(Ok(config))
    }

    /// A failed initial read disables the client and retains a non-secret
    /// diagnostic until a successful reconfiguration.
    pub fn from_initial_config(config: Result<CloudDriveConfig, &'static str>) -> Arc<Self> {
        let config_loaded = config.is_ok();
        let (sanitized, initial_client) = match config {
            Ok(config) => {
                let config = config.sanitized();
                let client = build_client(&config);
                (config, client)
            }
            Err(reason) => (CloudDriveConfig::default(), Err(reason.to_owned())),
        };
        let prefetch_activity = Arc::new(tokio::sync::Notify::new());
        let initial_snapshot = Arc::new(RuntimeSnapshot {
            config: sanitized,
            config_loaded,
            client: initial_client,
            prefetch: Arc::new(PlaybackPrefetchService::with_activity_notify(Arc::clone(
                &prefetch_activity,
            ))),
        });
        let (snapshot_tx, _snapshot_rx) = watch::channel(initial_snapshot);
        Arc::new(Self {
            snapshot_tx,
            reconfigure_lock: StdMutex::new(()),
            config_update_lock: AsyncMutex::new(()),
            monitor: Arc::new(FileSystemChangeMonitor::default()),
            prefetch_activity,
        })
    }

    pub(crate) fn snapshot(&self) -> Arc<RuntimeSnapshot> {
        Arc::clone(&*self.snapshot_tx.borrow())
    }

    /// Serializes read-merge-persist-reconfigure updates from HTTP handlers.
    pub fn config_update_lock(&self) -> &AsyncMutex<()> {
        &self.config_update_lock
    }

    pub fn config(&self) -> CloudDriveConfig {
        self.snapshot().config.clone()
    }

    pub fn reconfigure(&self, config: CloudDriveConfig) {
        let sanitized = config.sanitized();

        let (old, released) = {
            let _guard = self
                .reconfigure_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let old = self.snapshot();
            let same_endpoint = sanitized.is_configured()
                && old.config.is_configured()
                && old.config.connection_identity() == sanitized.connection_identity();

            let reuse_client = same_endpoint
                && old.config.api_token == sanitized.api_token
                && old.config.username == sanitized.username
                && old.config.password == sanitized.password;
            let next_client = if reuse_client {
                old.client.clone()
            } else {
                build_client(&sanitized)
            };
            let retire_readers = !reuse_client
                || (old.config.enable_playback_prefetch && !sanitized.enable_playback_prefetch);
            // A reader belongs to a CloudDrive server and cloud path. Reuse
            // its path locks across credential, mapping and prefetch changes.
            let same_server = old.config.is_configured()
                && sanitized.is_configured()
                && old
                    .config
                    .url_origin()
                    .is_some_and(|origin| Some(origin) == sanitized.url_origin());
            let next_snapshot = Arc::new(RuntimeSnapshot {
                config: sanitized,
                config_loaded: true,
                client: next_client,
                prefetch: if same_server {
                    Arc::clone(&old.prefetch)
                } else {
                    Arc::new(PlaybackPrefetchService::with_activity_notify(Arc::clone(
                        &self.prefetch_activity,
                    )))
                },
            });
            let mut released = Vec::new();
            // Pair publication and detachment with the watch borrow held by
            // begin_start/progress. An old caller cannot attach after draining.
            self.snapshot_tx.send_modify(|snapshot| {
                if retire_readers {
                    released = old.prefetch.drain_all_cloud_paths();
                } else if old.config != next_snapshot.config {
                    old.prefetch.reset_failed_lookups();
                }
                *snapshot = next_snapshot;
            });
            (old, released)
        };
        self.prefetch_activity.notify_waiters();

        // Old readers must be closed with the old server and credentials.
        Self::spawn_cleanup(old, released);
    }

    pub fn start_monitor(
        self: &Arc<Self>,
        tx: mpsc::Sender<CloudFsChange>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let monitor = Arc::clone(&self.monitor);
        let snapshot_rx = self.snapshot_tx.subscribe();
        tokio::spawn(async move {
            monitor.run(snapshot_rx, tx, shutdown_rx).await;
        })
    }

    pub fn subscribe_config_reload(&self) -> ConfigReloadWatcher {
        ConfigReloadWatcher {
            snapshot_rx: self.snapshot_tx.subscribe(),
        }
    }

    pub fn monitor_status(&self) -> ChangeMonitorStatusDto {
        self.monitor.status()
    }

    pub fn prefetch_status(&self) -> PrefetchStatusDto {
        let snap = self.snapshot();
        snap.prefetch.status(&snap.config)
    }

    /// Returns a notification handle signalled whenever `instances` or `direct`
    /// transitions from empty (or acquires an earlier sweep deadline) or when
    /// [`Self::reconfigure`] publishes a new configuration.
    pub fn prefetch_activity_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.prefetch_activity)
    }

    /// Returns the earliest `tokio::time::Instant` at which an active playback
    /// prefetch instance or direct marker expires, or `None` when prefetch is
    /// disabled/unconfigured or both tables are empty.
    pub fn next_stale_prefetch_deadline(&self) -> Option<tokio::time::Instant> {
        let snap = self.snapshot_tx.borrow();
        if !snap.config.enable_playback_prefetch || !snap.config.is_configured() {
            return None;
        }
        snap.prefetch.next_stale_prefetch_deadline()
    }

    pub async fn get_info(&self, plugin_version: &str, server_kind: &str) -> CloudDriveInfoDto {
        let snap = self.snapshot();
        match &snap.client {
            Ok(client) => client.get_info(plugin_version, server_kind).await,
            Err(error) => CloudDriveInfoDto {
                plugin_version: plugin_version.to_string(),
                server_kind: server_kind.to_string(),
                cloud_drive_url: snap.config.redacted_url(),
                connected: false,
                authenticated: false,
                cloud_drive_version: String::new(),
                account_name: String::new(),
                error: Some(error.clone()),
            },
        }
    }

    pub async fn get_info_cached(
        &self,
        plugin_version: &str,
        server_kind: &str,
    ) -> CloudDriveInfoDto {
        let snap = self.snapshot();
        match &snap.client {
            Ok(client) => client.get_info_cached(plugin_version, server_kind).await,
            Err(_) => CloudDriveInfoDto {
                plugin_version: plugin_version.to_string(),
                server_kind: server_kind.to_string(),
                cloud_drive_url: String::new(),
                connected: false,
                authenticated: false,
                cloud_drive_version: String::new(),
                account_name: String::new(),
                error: Some(if snap.config.is_configured() {
                    "CloudDrive2 service is unavailable.".into()
                } else {
                    "CloudDrive2 URL is not configured.".into()
                }),
            },
        }
    }

    /// Return active mounted CloudDrive2 local server path prefixes for local
    /// STRM target root authorization using the TTL-cached mount list (with a
    /// bounded single-flight discovery RPC on cold start or cache expiry).
    pub async fn authorized_mount_roots(&self) -> Vec<String> {
        let snap = self.snapshot();
        match &snap.client {
            Ok(client) => client.authorized_mount_roots().await,
            Err(_) => Vec::new(),
        }
    }

    /// No mount discovery RPC on the scan path. The monitor may still be
    /// starting or reconnecting when the first local files arrive.
    pub async fn isolate_probe(&self, path: &str) -> bool {
        let snapshot = self.snapshot();
        match &snapshot.client {
            Ok(client) => client.isolate_probe(path).await,
            Err(_) => snapshot.config.is_configured(),
        }
    }

    /// Test-only helper to populate cached mount points without live gRPC I/O.
    #[doc(hidden)]
    pub async fn seed_mounts_for_test(&self, mounts: Vec<crate::proto::MountPoint>) {
        if let Ok(client) = self.snapshot().client.as_ref() {
            client.seed_mounts_for_test(mounts).await;
        }
    }

    /// A valid but empty configuration allows local files. With a working
    /// client, unknown mounts stay guarded by the client's discovery policy.
    pub async fn is_managed_media_path(&self, path: &str) -> Result<bool, &'static str> {
        let snap = self.snapshot();
        match &snap.client {
            Ok(client) => Ok(client.manages_path(path).await),
            Err(_) if snap.config_loaded && !snap.config.is_configured() => Ok(false),
            Err(_) => Err("CloudDrive2 configuration is unavailable"),
        }
    }

    pub async fn get_path_mappings(&self) -> PathMappingsDto {
        self.path_mappings(MountReadMode::Fresh).await
    }

    pub async fn get_path_mappings_cached(&self) -> PathMappingsDto {
        self.path_mappings(MountReadMode::Cached).await
    }

    async fn path_mappings(&self, mode: MountReadMode) -> PathMappingsDto {
        let snap = self.snapshot();
        match &snap.client {
            Ok(client) => client.path_mappings(mode).await,
            Err(error) => PathMappingsDto {
                mappings: Vec::new(),
                error: Some(error.clone()),
            },
        }
    }

    pub async fn get_cloud_accounts(&self) -> CloudAccountsDto {
        self.cloud_accounts(MountReadMode::Fresh).await
    }

    pub async fn get_cloud_accounts_cached(&self) -> CloudAccountsDto {
        self.cloud_accounts(MountReadMode::Cached).await
    }

    async fn cloud_accounts(&self, mode: MountReadMode) -> CloudAccountsDto {
        let snap = self.snapshot();
        match &snap.client {
            Ok(client) => client.cloud_accounts(mode).await,
            Err(error) => CloudAccountsDto {
                clouds: Vec::new(),
                error: Some(error.clone()),
            },
        }
    }

    /// Pin the current server, credentials and mappings for a whole operation.
    /// Keep this session from classification through the last write and any
    /// reconciliation. Separate service calls can observe different reloads.
    pub fn open_write_session(&self) -> CloudDriveWriteSession {
        CloudDriveWriteSession {
            snapshot: self.snapshot(),
        }
    }

    pub async fn resolve_path(&self, server_path: &str) -> ResolveResultDto {
        if server_path.trim().is_empty() {
            return ResolveResultDto::failed("Path is required.");
        }
        let snap = self.snapshot();
        match &snap.client {
            Ok(client) => client.resolve_path(server_path).await,
            Err(error) => ResolveResultDto::failed(error),
        }
    }

    /// Refresh only when a cached mount explicitly maps the local directory.
    pub async fn refresh_mounted_folder(&self, path: &str) -> Option<NotifyFolderResultDto> {
        let snapshot = self.snapshot();
        snapshot
            .client
            .as_ref()
            .ok()?
            .refresh_mounted_folder(path)
            .await
    }

    pub async fn notify_folder_changed(&self, path: &str) -> NotifyFolderResultDto {
        if path.trim().is_empty() {
            return NotifyFolderResultDto::failed("Path is required.");
        }
        let snap = self.snapshot();
        match &snap.client {
            Ok(client) => client.notify_folder_changed(path).await,
            Err(error) => NotifyFolderResultDto::failed(error),
        }
    }

    pub async fn notify_mounted_folder_changed(&self, path: &str) -> NotifyFolderResultDto {
        if path.trim().is_empty() {
            return NotifyFolderResultDto::failed("Path is required.");
        }
        let snap = self.snapshot();
        match &snap.client {
            Ok(client) => client.notify_mounted_folder_changed(path).await,
            Err(error) => NotifyFolderResultDto::failed(error),
        }
    }

    /// Publish session intent before the HTTP response. Once detached, reader
    /// cleanup belongs to the service even when the client disconnects.
    pub fn mark_direct(
        &self,
        auth_session_id: &str,
        server_path: &str,
        direct: bool,
    ) -> DirectPlaybackResultDto {
        let snap = self.snapshot_tx.borrow();
        let released = match snap
            .prefetch
            .begin_mark_direct(auth_session_id, server_path, direct)
        {
            Ok(released) => released,
            Err(error) => {
                return DirectPlaybackResultDto {
                    accepted: false,
                    direct,
                    error: Some(error.into()),
                };
            }
        };
        Self::spawn_cleanup(Arc::clone(&snap), released);
        DirectPlaybackResultDto {
            accepted: true,
            direct,
            error: None,
        }
    }

    /// Synchronously register a playback start on the current snapshot and spawn
    /// the network prefetch RPC without blocking the HTTP handler.
    pub fn spawn_playback_start(
        &self,
        auth_session_id: String,
        play_session_id: Option<String>,
        server_path: String,
    ) {
        let snap = self.snapshot_tx.borrow();
        if !snap.config.enable_playback_prefetch || !snap.config.is_configured() {
            return;
        }
        let Ok(client) = snap.client.as_ref().map(Arc::clone) else {
            return;
        };
        let Some(key) = PlaybackInstanceKey::try_new(auth_session_id, play_session_id.as_deref())
        else {
            return;
        };
        let Some(permit) = snap.prefetch.try_acquire_rpc_permit() else {
            tracing::debug!(
                "Dropping CloudDrive2 playback start prefetch: RPC concurrency limit reached"
            );
            return;
        };
        let Some(token) = snap.prefetch.begin_start(&snap.config, key, &server_path) else {
            return;
        };
        let snap = Arc::clone(&snap);
        tokio::spawn(async move {
            let _permit = permit;
            snap.prefetch
                .complete_start(&client, &snap.config, token)
                .await;
        });
    }

    /// Synchronously touch/register a playback progress heartbeat and spawn only
    /// when a resolve or >= 90% next-file prefetch is required.
    pub fn spawn_playback_progress(
        &self,
        auth_session_id: String,
        play_session_id: Option<String>,
        server_path: String,
        position_ticks: i64,
        run_time_ticks: Option<i64>,
    ) {
        let snap = self.snapshot_tx.borrow();
        if !snap.config.enable_playback_prefetch || !snap.config.is_configured() {
            return;
        }
        let Ok(client) = snap.client.as_ref().map(Arc::clone) else {
            return;
        };
        let Some(key) = PlaybackInstanceKey::try_new(auth_session_id, play_session_id.as_deref())
        else {
            return;
        };
        let Some(permit) = snap.prefetch.try_acquire_rpc_permit() else {
            snap.prefetch.touch_existing_instance(&key, &server_path);
            tracing::debug!(
                "Dropping CloudDrive2 playback progress prefetch: RPC concurrency limit reached"
            );
            return;
        };
        let Some(action) = snap.prefetch.begin_progress(
            &snap.config,
            key,
            &server_path,
            position_ticks,
            run_time_ticks,
        ) else {
            return;
        };
        let snap = Arc::clone(&snap);
        tokio::spawn(async move {
            let _permit = permit;
            snap.prefetch
                .complete_progress(&client, &snap.config, action)
                .await;
        });
    }

    /// Synchronously detach the stopped playback instance and spawn cloud reader
    /// cancellation/closure only for paths whose active refcount dropped to 0.
    pub fn spawn_playback_stopped(
        &self,
        auth_session_id: String,
        play_session_id: Option<String>,
        server_path: Option<String>,
    ) {
        let snap = self.snapshot_tx.borrow();
        let Some(key) = PlaybackInstanceKey::try_new(auth_session_id, play_session_id.as_deref())
        else {
            return;
        };
        let released = snap.prefetch.begin_stopped(&key, server_path.as_deref());
        Self::spawn_cleanup(Arc::clone(&snap), released);
    }

    fn spawn_cleanup(snap: Arc<RuntimeSnapshot>, released: Vec<String>) {
        if released.is_empty() {
            return;
        }
        let Ok(client) = snap.client.as_ref().map(Arc::clone) else {
            return;
        };
        tokio::spawn(async move {
            snap.prefetch.complete_stopped(&client, released).await;
        });
    }

    pub async fn sweep_stale_prefetch_sessions(&self) {
        let snap = self.snapshot();
        let client = snap.client.as_deref().ok();
        snap.prefetch.sweep_stale_sessions(client).await;
    }

    pub async fn test_connection(config: CloudDriveConfig) -> TestConnectionResult {
        let sanitized = config.sanitized();
        let client = match CloudDriveClient::new(sanitized) {
            Ok(client) => client,
            Err(error) => {
                return TestConnectionResult {
                    error: Some(error.to_string()),
                    ..Default::default()
                };
            }
        };

        let mut result = TestConnectionResult::default();
        match client.get_system_info().await {
            Ok(sys) => {
                result.connected = true;
                result.system_ready = sys.system_ready;
                result.account_name = sys.user_name;
            }
            Err(error) => {
                result.error = Some(error.to_string());
                return result;
            }
        }

        match client.get_mount_points_fresh().await {
            Ok(mounts) => {
                result.authenticated = true;
                result.ok = true;
                result.mount_count = mounts.len();
                result.mappings = client.map_mounts(mounts);
            }
            Err(error) => {
                result.error = Some(error.to_string());
            }
        }

        result
    }
}

impl CloudDriveWriteSession {
    /// Discover the backing mount without touching the target file. An
    /// unavailable configuration cannot establish that a path is local.
    pub async fn classify_route(&self, server_path: &Path) -> StorageRoute {
        self.try_classify_route(server_path)
            .await
            .unwrap_or_else(|error| {
                StorageRoute::unavailable(format!("CloudDrive2 mount discovery failed: {error}"))
            })
    }

    /// Retain typed mount discovery failures for callers with a retry policy.
    pub async fn try_classify_route(
        &self,
        server_path: &Path,
    ) -> Result<StorageRoute, GrpcWebError> {
        let Some(path) = server_path.to_str() else {
            return Ok(StorageRoute::unavailable("Server path is not valid UTF-8"));
        };
        let snap = &self.snapshot;
        Ok(match &snap.client {
            Ok(client) => {
                let mounts = client.get_mount_points_fresh().await?;
                PathResolver::classify_route(path, &mounts, client.overrides())
            }
            Err(_) if snap.config_loaded && !snap.config.is_configured() => {
                match parse_prefix_overrides(&snap.config.path_prefix_overrides) {
                    Ok(rules) => PathResolver::classify_route(path, &[], &rules),
                    Err(reason) => StorageRoute::unavailable(reason),
                }
            }
            Err(reason) => StorageRoute::unavailable(reason),
        })
    }

    fn file_client(&self) -> Result<&CloudDriveClient, GrpcWebError> {
        self.snapshot
            .client
            .as_deref()
            .map_err(|message| GrpcWebError::Grpc {
                status: GrpcStatus::FailedPrecondition,
                message: message.clone(),
                saw_data_frame: false,
            })
    }

    pub async fn stat_cloud_file(
        &self,
        cloud_path: &str,
    ) -> Result<Option<CloudDriveFile>, GrpcWebError> {
        self.file_client()?.stat_cloud_file(cloud_path).await
    }

    pub async fn list_sub_files(
        &self,
        cloud_dir: &str,
        force_refresh: bool,
    ) -> Result<Vec<CloudDriveFile>, GrpcWebError> {
        self.file_client()?
            .list_sub_files(cloud_dir, force_refresh)
            .await
    }

    pub async fn create_folder(
        &self,
        parent: &str,
        name: &str,
    ) -> Result<CreateFolderResult, GrpcWebError> {
        self.file_client()?.create_folder(parent, name).await
    }

    pub async fn move_file(
        &self,
        src: &str,
        dst_parent: &str,
        conflict: MoveFileConflictPolicy,
    ) -> Result<FileOperationResult, GrpcWebError> {
        self.file_client()?
            .move_file(src, dst_parent, conflict)
            .await
    }

    pub async fn rename_file(
        &self,
        src: &str,
        new_name: &str,
    ) -> Result<FileOperationResult, GrpcWebError> {
        self.file_client()?.rename_file(src, new_name).await
    }

    pub async fn delete_file(&self, path: &str) -> Result<FileOperationResult, GrpcWebError> {
        self.file_client()?.delete_file(path).await
    }

    /// Both authoritative reads use one runtime snapshot, even during reload.
    pub async fn reconcile_uncertain_move(
        &self,
        before: &CloudDriveFile,
        dst: &str,
    ) -> Result<Reconciliation, GrpcWebError> {
        self.file_client()?
            .reconcile_uncertain_move(before, dst)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use super::*;
    use crate::{
        proto::MountPoint,
        test_mock::{MockCloudFile, MockServer, MockState},
    };

    #[tokio::test]
    async fn classify_new_destination_from_mounts_only() {
        let state = MockState::new();
        let root = MountPoint {
            mount_path: "/cd".into(),
            source_dir: "/115/library".into(),
            is_mounted: true,
            ..Default::default()
        };
        state.mounts.lock().unwrap().extend([
            root.clone(),
            MountPoint {
                mount_path: "/cd/ro".into(),
                read_only: true,
                ..root.clone()
            },
            MountPoint {
                mount_path: "/cd/off".into(),
                is_mounted: false,
                ..root
            },
        ]);
        let server = MockServer::start(state.clone()).await;
        let service = CloudDriveService::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            path_prefix_overrides: "/cd=>/media".into(),
            ..Default::default()
        });
        let session = service.open_write_session();
        assert_eq!(
            session
                .classify_route(Path::new("/media/new/film.mkv"))
                .await,
            crate::StorageRoute::CloudDrive {
                cloud_path: "/115/library/new/film.mkv".into(),
                mount_root: "/media".into(),
                drive_key: "115".into(),
                read_only: false,
                is_mounted: true,
            }
        );
        assert!(matches!(
            session.classify_route(Path::new("/media/ro")).await,
            StorageRoute::CloudDrive {
                read_only: true,
                is_mounted: true,
                ..
            }
        ));
        assert!(matches!(
            session.classify_route(Path::new("/media/off/new")).await,
            StorageRoute::CloudDrive {
                is_mounted: false,
                ..
            }
        ));
        assert_eq!(
            session.classify_route(Path::new("/media2/new")).await,
            StorageRoute::Local
        );
        assert_eq!(state.find_file_calls.load(Ordering::SeqCst), 0);

        // Even inside the playback TTL, an outage must block writes.
        state.get_mount_points_fail_count.store(4, Ordering::SeqCst);
        assert!(matches!(
            session.classify_route(Path::new("/media/new")).await,
            StorageRoute::CloudDriveUnavailable { .. }
        ));
        assert!(service.get_path_mappings().await.error.is_some());
        assert!(!service.get_path_mappings_cached().await.mappings.is_empty());
        assert!(matches!(
            session.classify_route(Path::new("/media/new")).await,
            StorageRoute::CloudDriveUnavailable { .. }
        ));
    }

    #[tokio::test]
    async fn classify_route_fails_closed_for_missing_mounts_and_bad_configuration() {
        let path = Path::new("/media/new");
        let state = MockState::new();
        let server = MockServer::start(state.clone()).await;
        let config = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            path_prefix_overrides: "/cd=>/media".into(),
            ..Default::default()
        };
        let session = CloudDriveService::new(config.clone()).open_write_session();
        assert!(matches!(
            session.classify_route(path).await,
            StorageRoute::CloudDriveUnavailable { .. }
        ));
        state.get_mount_points_fail_count.store(5, Ordering::SeqCst);
        let session = CloudDriveService::new(config.clone()).open_write_session();
        assert!(
            matches!(session.classify_route(path).await, StorageRoute::CloudDriveUnavailable { reason } if !reason.is_empty())
        );
        assert_eq!(state.find_file_calls.load(Ordering::SeqCst), 0);
        let disabled = CloudDriveService::new(CloudDriveConfig {
            cloud_drive_url: String::new(),
            ..config
        })
        .open_write_session();
        assert!(matches!(
            disabled.classify_route(path).await,
            StorageRoute::CloudDriveUnavailable { .. }
        ));
        let failed = CloudDriveService::from_initial_config(Err("settings unavailable"))
            .open_write_session();
        assert!(matches!(
            failed.classify_route(path).await,
            StorageRoute::CloudDriveUnavailable { .. }
        ));
        assert!(failed.delete_file("/115/a").await.is_err());
        assert_eq!(
            CloudDriveService::new(CloudDriveConfig::default())
                .open_write_session()
                .classify_route(path)
                .await,
            StorageRoute::Local
        );
    }

    #[tokio::test]
    async fn write_session_keeps_classification_and_delete_on_the_same_server_after_reload()
    -> Result<(), GrpcWebError> {
        let a = MockState::new();
        let b = MockState::new();
        let file = MockState::file("/drive/a");
        for state in [&a, &b] {
            state.mounts.lock().unwrap().push(MountPoint {
                mount_path: "/cd".into(),
                source_dir: "/drive".into(),
                is_mounted: true,
                ..Default::default()
            });
            state.remote_files.lock().unwrap().push(file.clone());
        }
        let server_a = MockServer::start(a.clone()).await;
        let server_b = MockServer::start(b.clone()).await;
        let config = |server: &MockServer| CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            path_prefix_overrides: "/cd=>/media".into(),
            ..Default::default()
        };
        let service = CloudDriveService::new(config(&server_a));
        let session: crate::CloudDriveWriteSession = service.open_write_session();
        let StorageRoute::CloudDrive {
            cloud_path,
            is_mounted: true,
            read_only: false,
            ..
        } = session.classify_route(Path::new("/media/a")).await
        else {
            panic!("expected writable CloudDrive route");
        };
        assert_eq!(cloud_path, file.full_path_name);
        service.reconfigure(config(&server_b));

        assert!(session.delete_file(&cloud_path).await?.success);
        assert!(session.stat_cloud_file(&cloud_path).await?.is_none());
        let new_session = service.open_write_session();
        assert_eq!(new_session.stat_cloud_file(&cloud_path).await?, Some(file));
        assert_eq!(a.write_calls.lock().unwrap().len(), 1);
        assert!(b.write_calls.lock().unwrap().is_empty());
        assert_eq!(a.get_mount_points_calls.load(Ordering::SeqCst), 1);
        assert_eq!(b.get_mount_points_calls.load(Ordering::SeqCst), 0);
        Ok(())
    }

    #[tokio::test]
    async fn write_session_preserves_metadata_and_operation_results() -> Result<(), GrpcWebError> {
        let state = MockState::new();
        let server = MockServer::start(state.clone()).await;
        let service = CloudDriveService::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            ..Default::default()
        });
        let session = service.open_write_session();
        let before = MockState::file("/drive/in/a");
        state.remote_files.lock().unwrap().push(before.clone());
        assert_eq!(
            session.stat_cloud_file("/drive/in/a").await?,
            Some(before.clone())
        );
        let created = session.create_folder("/drive", "out").await?;
        assert!(
            created
                .folder_created
                .is_some_and(|file| file.is_directory && file.full_path_name == "/drive/out")
        );
        assert!(created.result.is_some_and(|result| result.success));
        assert!(
            session
                .move_file("/drive/in/a", "/drive/out", MoveFileConflictPolicy::Skip)
                .await?
                .success
        );
        assert_eq!(
            session
                .reconcile_uncertain_move(&before, "/drive/out/a")
                .await?,
            Reconciliation::Applied
        );
        let moved = session
            .list_sub_files("/drive/out", true)
            .await?
            .pop()
            .unwrap();
        assert_eq!(moved.id, before.id);
        assert_eq!(moved.write_time_unix_secs, before.write_time_unix_secs);
        assert_eq!(
            session
                .rename_file("/drive/out/a", "b")
                .await?
                .result_file_paths,
            ["/drive/out/b"]
        );
        assert_eq!(
            session
                .reconcile_uncertain_move(&moved, "/drive/out/b")
                .await?,
            Reconciliation::Applied
        );
        assert!(session.delete_file("/drive/out/b").await?.success);
        assert!(session.stat_cloud_file("/drive/out/b").await?.is_none());
        let missing = session.delete_file("/drive/out/b").await?;
        assert!(!missing.success && !missing.error_message.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn service_hot_reconfigure_connects_and_disables_monitor_and_tests_connection() {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![MountPoint {
            mount_path: "/CloudNAS".into(),
            source_dir: "/".into(),
            local_mount: true,
            read_only: false,
            is_mounted: true,
        }];
        let server = MockServer::start(state.clone()).await;

        let service = CloudDriveService::new(CloudDriveConfig::default());
        let (tx, _rx) = mpsc::channel(16);
        let (shut_tx, shut_rx) = watch::channel(false);
        let handle = service.start_monitor(tx, shut_rx);

        let info = service.get_info("0.1.0", "Emby").await;
        assert!(!info.connected);
        assert!(info.error.is_some());

        let live_cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            path_prefix_overrides: "/CloudNAS=>/media".into(),
            enable_library_refresh: true,
            enable_playback_prefetch: true,
            ..Default::default()
        };
        service.reconfigure(live_cfg.clone());

        service
            .monitor
            .wait_for_status(Duration::from_secs(2), |st, _| st.connected)
            .await;

        let mut disabled = live_cfg.clone();
        disabled.enable_library_refresh = false;
        service.reconfigure(disabled);

        service
            .monitor
            .wait_for_status(Duration::from_secs(2), |st, _| !st.connected && !st.running)
            .await;

        assert_eq!(service.get_path_mappings().await.mappings.len(), 1);
        state.mounts.lock().unwrap().extend([
            MountPoint {
                mount_path: "/missing-source".into(),
                ..Default::default()
            },
            MountPoint {
                mount_path: "/CloudNAS/Archive".into(),
                source_dir: "/archive".into(),
                is_mounted: false,
                ..Default::default()
            },
        ]);
        let tested = CloudDriveService::test_connection(live_cfg).await;
        assert!(tested.ok);
        assert!(tested.connected);
        assert!(tested.authenticated);
        assert_eq!(tested.mount_count, 3);
        assert_eq!(tested.mappings.len(), 2);
        assert_eq!(tested.mappings[0].server_prefix, "/media");
        assert_eq!(tested.mappings[1].server_prefix, "/media/Archive");
        assert!(!tested.mappings[1].is_mounted);
        assert_eq!(service.get_path_mappings().await.mappings, tested.mappings);

        let _ = shut_tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn reconfigure_switching_cd2_endpoint_closes_old_readers_on_old_server_only() {
        let state_a = MockState::new();
        *state_a.mounts.lock().unwrap() = vec![MountPoint {
            mount_path: "/CloudNAS".into(),
            source_dir: "/".into(),
            local_mount: true,
            read_only: false,
            is_mounted: true,
        }];
        state_a.files.lock().unwrap().push(MockCloudFile {
            name: "A.mkv".into(),
            full_path: "/115/Movies/A.mkv".into(),
            size: 50 * 1024 * 1024,
            is_dir: false,
            cloud_api: None,
        });
        let server_a = MockServer::start(state_a.clone()).await;

        let state_b = MockState::new();
        *state_b.mounts.lock().unwrap() = vec![MountPoint {
            mount_path: "/CloudNAS".into(),
            source_dir: "/".into(),
            local_mount: true,
            read_only: false,
            is_mounted: true,
        }];
        let server_b = MockServer::start(state_b.clone()).await;

        let service = CloudDriveService::new(CloudDriveConfig {
            cloud_drive_url: server_a.url.clone(),
            api_token: "valid-api-token".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        });

        service.spawn_playback_start(
            "sess-1".into(),
            Some("play-1".into()),
            "/CloudNAS/115/Movies/A.mkv".into(),
        );
        state_a
            .wait_until(Duration::from_secs(2), |s| {
                !s.prefetches.lock().unwrap().is_empty()
            })
            .await;
        assert_eq!(state_a.prefetches.lock().unwrap().len(), 1);

        // Switch service from Server A to Server B!
        service.reconfigure(CloudDriveConfig {
            cloud_drive_url: server_b.url.clone(),
            api_token: "valid-api-token".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        });

        // Old reader MUST be closed on Server A (async cleanup spawned during reconfigure)
        state_a
            .wait_until(Duration::from_secs(2), |s| {
                !s.closed_readers.lock().unwrap().is_empty()
            })
            .await;
        assert_eq!(
            state_a.closed_readers.lock().unwrap().as_slice(),
            &["/115/Movies/A.mkv".to_string()]
        );

        // Stopping the old session after switch MUST NOT send Server A's path to Server B!
        let key = PlaybackInstanceKey::new("sess-1", Some("play-1"));
        let paths = service
            .snapshot()
            .prefetch
            .begin_stopped(&key, Some("/CloudNAS/115/Movies/A.mkv"));
        assert!(paths.is_empty());
        assert!(
            state_b.cancelled_prefetches.lock().unwrap().is_empty()
                && state_b.closed_readers.lock().unwrap().is_empty(),
            "Server B must never receive cancel/close for old Server A paths"
        );
    }

    #[test]
    fn reconfigure_updates_config_even_without_active_monitor_subscriber() {
        let service = CloudDriveService::new(CloudDriveConfig::default());
        assert!(!service.config().is_configured());

        service.reconfigure(CloudDriveConfig {
            cloud_drive_url: "http://127.0.0.1:19798".into(),
            api_token: "tok-123".into(),
            prefetch_head_megabytes: 32,
            ..Default::default()
        });

        let updated = service.config();
        assert_eq!(updated.cloud_drive_url, "http://127.0.0.1:19798");
        assert_eq!(updated.api_token, "tok-123");
        assert_eq!(updated.prefetch_head_megabytes, 32);
    }

    #[test]
    fn reconfigure_reuses_prefetch_state_for_equivalent_url_origin_and_replaces_on_origin_change() {
        let service = CloudDriveService::new(CloudDriveConfig {
            cloud_drive_url: "http://cd2.local:80".into(),
            api_token: "tok-1".into(),
            ..Default::default()
        });
        let before = Arc::clone(&service.snapshot().prefetch);

        service.reconfigure(CloudDriveConfig {
            cloud_drive_url: "HTTP://CD2.LOCAL/".into(),
            api_token: "tok-2".into(),
            ..Default::default()
        });
        let same_origin = Arc::clone(&service.snapshot().prefetch);
        assert!(
            Arc::ptr_eq(&before, &same_origin),
            "equivalent normalized url_origin must preserve prefetch state and path locks"
        );

        service.reconfigure(CloudDriveConfig {
            cloud_drive_url: "http://cd2.local:19798".into(),
            api_token: "tok-2".into(),
            ..Default::default()
        });
        let different_port = Arc::clone(&service.snapshot().prefetch);
        assert!(
            !Arc::ptr_eq(&same_origin, &different_port),
            "changing port must isolate prefetch state"
        );
    }

    #[tokio::test]
    async fn spawn_playback_start_drops_when_rpc_semaphore_is_saturated() {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![MountPoint {
            mount_path: "/CloudNAS".into(),
            source_dir: "/".into(),
            local_mount: true,
            read_only: false,
            is_mounted: true,
        }];
        state.files.lock().unwrap().push(MockCloudFile {
            name: "Bounded.mkv".into(),
            full_path: "/115/Movies/Bounded.mkv".into(),
            size: 50 * 1024 * 1024,
            is_dir: false,
            cloud_api: None,
        });
        let server = MockServer::start(state.clone()).await;
        let service = CloudDriveService::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_playback_prefetch: true,
            ..Default::default()
        });

        let mut held = Vec::new();
        while let Some(permit) = service.snapshot().prefetch.try_acquire_rpc_permit() {
            held.push(permit);
        }
        assert_eq!(held.len(), crate::prefetch::MAX_CONCURRENT_PREFETCH_RPCS);

        // Saturated semaphore must drop non-critical start prefetch synchronously without hitting CloudDrive.
        service.spawn_playback_start(
            "sess-1".into(),
            Some("play-dropped".into()),
            "/CloudNAS/115/Movies/Bounded.mkv".into(),
        );
        assert!(service.next_stale_prefetch_deadline().is_none());
        assert_eq!(state.find_file_calls.load(Ordering::SeqCst), 0);

        // Releasing a permit allows new starts to proceed normally.
        held.pop();
        service.spawn_playback_start(
            "sess-1".into(),
            Some("play-allowed".into()),
            "/CloudNAS/115/Movies/Bounded.mkv".into(),
        );
        state
            .wait_until(Duration::from_secs(2), |s| {
                !s.prefetches.lock().unwrap().is_empty()
            })
            .await;
        assert_eq!(state.prefetches.lock().unwrap().len(), 1);
    }
}
