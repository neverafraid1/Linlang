//! Real-time CloudDrive2 `PushMessage` file-system change monitor.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::Utc;
use tokio::sync::{mpsc, watch};
use tracing::{debug, info, warn};

use crate::{
    client::CloudDriveClient,
    grpc_web::{GrpcStatus, GrpcWebError},
    models::ChangeMonitorStatusDto,
    path::PathResolver,
    proto::{FileSystemChange, FileSystemChangeType},
    service::RuntimeSnapshot,
};

pub const DEFAULT_INITIAL_BACKOFF: Duration = Duration::from_secs(5);
pub const DEFAULT_MAX_BACKOFF: Duration = Duration::from_secs(60);
pub const DEFAULT_STABLE_CONNECTION_DURATION: Duration = Duration::from_secs(30);
const MAX_RECENT_ENTRIES: usize = 20;
const MAX_RECENT_ENTRY_BYTES: usize = 512;

fn truncate_recent_entry(entry: &str) -> String {
    if entry.len() <= MAX_RECENT_ENTRY_BYTES {
        return entry.to_owned();
    }
    let mut end = MAX_RECENT_ENTRY_BYTES.saturating_sub(3);
    while end > 0 && !entry.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &entry[..end])
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloudFsChangeKind {
    Create,
    Delete,
    Rename,
}

impl CloudFsChangeKind {
    fn from_proto(value: FileSystemChangeType) -> Self {
        match value {
            FileSystemChangeType::Create => Self::Create,
            FileSystemChangeType::Delete => Self::Delete,
            FileSystemChangeType::Rename => Self::Rename,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Create => "Create",
            Self::Delete => "Delete",
            Self::Rename => "Rename",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudFsChange {
    pub kind: CloudFsChangeKind,
    pub is_directory: bool,
    pub server_paths: Vec<String>,
    pub new_server_paths: Vec<String>,
    /// Per-mount `(old_server_path, new_server_path)` pairs for `Rename` events
    /// where a single mount covers both source and destination.
    pub rename_pairs: Vec<(String, String)>,
}

#[derive(Default)]
struct MonitorState {
    enabled: bool,
    running: bool,
    connected: bool,
    changes_received: i64,
    paths_reported: i64,
    last_change_utc: Option<String>,
    last_error: Option<String>,
    recent: VecDeque<String>,
}

impl MonitorState {
    fn record(&mut self, entry: String) {
        let stamped = format!(
            "{}  {}",
            Utc::now().format("%H:%M:%S"),
            truncate_recent_entry(&entry)
        );
        self.recent.push_back(stamped);
        while self.recent.len() > MAX_RECENT_ENTRIES {
            self.recent.pop_front();
        }
    }
}

pub struct FileSystemChangeMonitor {
    state: Mutex<MonitorState>,
    initial_backoff: Duration,
    max_backoff: Duration,
    stable_connection_duration: Duration,
}

impl Default for FileSystemChangeMonitor {
    fn default() -> Self {
        Self::new(DEFAULT_INITIAL_BACKOFF, DEFAULT_MAX_BACKOFF)
    }
}

impl FileSystemChangeMonitor {
    pub fn new(initial_backoff: Duration, max_backoff: Duration) -> Self {
        Self {
            state: Mutex::new(MonitorState::default()),
            initial_backoff,
            max_backoff,
            stable_connection_duration: DEFAULT_STABLE_CONNECTION_DURATION,
        }
    }

    pub fn status(&self) -> ChangeMonitorStatusDto {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        ChangeMonitorStatusDto {
            enabled: guard.enabled,
            running: guard.running,
            connected: guard.connected,
            changes_received: guard.changes_received,
            paths_reported: guard.paths_reported,
            last_change_utc: guard.last_change_utc.clone(),
            last_error: guard.last_error.clone(),
            recent: guard.recent.iter().cloned().collect(),
        }
    }

    fn set_idle(&self, enabled: bool) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.enabled = enabled;
        guard.running = false;
        guard.connected = false;
        // Clear any stale error from a previously configured/enabled endpoint.
        guard.last_error = None;
    }

    fn set_connecting(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.enabled = true;
        guard.running = true;
        guard.connected = false;
    }

    fn set_connected(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.enabled = true;
        guard.running = true;
        guard.connected = true;
        guard.last_error = None;
    }

    fn set_disconnected(&self, error: Option<String>, retry: bool) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.connected = false;
        guard.running = retry;
        if let Some(err) = error {
            guard.last_error = Some(err);
        }
    }

    pub(crate) async fn run(
        self: Arc<Self>,
        mut snapshot_rx: watch::Receiver<Arc<RuntimeSnapshot>>,
        tx: mpsc::Sender<CloudFsChange>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        while !*shutdown_rx.borrow() {
            let snapshot = Arc::clone(&*snapshot_rx.borrow_and_update());
            // A reload cancels all work tied to the old endpoint, including a
            // mount lookup, a blocked event send or an in-progress backoff.
            let changed = async {
                tokio::select! {
                    _ = wait_shutdown(&mut shutdown_rx) => false,
                    changed = snapshot_rx.changed() => changed.is_ok(),
                }
            };
            tokio::pin!(changed);
            let reload = tokio::select! {
                reload = &mut changed => reload,
                // Disabled or permanently rejected configurations stay idle
                // until an explicit reload or shutdown.
                () = self.monitor_snapshot(&snapshot, &tx) => changed.await,
            };
            if !reload {
                break;
            }
        }
        self.set_disconnected(None, false);
    }

    async fn monitor_snapshot(&self, snapshot: &RuntimeSnapshot, tx: &mpsc::Sender<CloudFsChange>) {
        let cfg = &snapshot.config;
        if !cfg.enable_library_refresh || !cfg.is_configured() {
            self.set_idle(cfg.enable_library_refresh);
            return;
        }
        let mut delay = self.initial_backoff;
        let mut refreshed = false;
        loop {
            self.set_connecting();
            let client = match &snapshot.client {
                Ok(client) => client,
                Err(error) => {
                    self.set_disconnected(Some(error.clone()), false);
                    return;
                }
            };
            client.mark_mount_cache_stale().await;
            let result = self
                .monitor_stream(client, tx, &mut delay, &mut refreshed)
                .await;
            let retry = result.as_ref().err().is_none_or(GrpcWebError::is_transient);
            if let Err(error) = &result {
                warn!(%error, retry, url = %cfg.redacted_url(), "CloudDrive2 push stream failed");
            }
            self.set_disconnected(result.err().map(|err| err.to_string()), retry);
            if !retry {
                return;
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(self.max_backoff);
        }
    }

    async fn monitor_stream(
        &self,
        client: &CloudDriveClient,
        tx: &mpsc::Sender<CloudFsChange>,
        delay: &mut Duration,
        refreshed: &mut bool,
    ) -> Result<(), GrpcWebError> {
        let (mut stream, used_token) = client.open_push_stream().await?;
        self.set_connected();
        if let Err(error) = client.get_mount_points_cached().await {
            debug!(%error, "Initial mount refresh after CloudDrive2 push connect failed");
        }
        info!("Connected to CloudDrive2 file-system change stream");
        let connected_at = Instant::now();
        loop {
            let message = stream.next_message().await;
            // Headers alone do not establish a usable stream. Keep a bounded
            // JWT renewal budget across immediate trailer failures.
            if matches!(message, Ok(Some(_)))
                || connected_at.elapsed() >= self.stable_connection_duration
            {
                *delay = self.initial_backoff;
                *refreshed = false;
            }
            if matches!(
                message,
                Err(GrpcWebError::Grpc {
                    status: GrpcStatus::Unauthenticated,
                    ..
                })
            ) && !*refreshed
                && client.uses_password_auth()
            {
                client.invalidate_jwt_if_matches(&used_token).await;
                *refreshed = true;
                return Ok(());
            }
            let Some(push_msg) = message? else {
                return Ok(());
            };
            if push_msg.is_file_system_change()
                && let Some(change) = push_msg.file_system_change
            {
                self.handle_change(client, change, tx).await;
            }
        }
    }

    async fn handle_change(
        &self,
        client: &CloudDriveClient,
        change: FileSystemChange,
        tx: &mpsc::Sender<CloudFsChange>,
    ) {
        let kind = CloudFsChangeKind::from_proto(change.change_type);
        let mounts = match client.get_mount_points_cached().await {
            Ok(mounts) => mounts,
            Err(error) => {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.last_error = Some(format!("mount lookup failed: {error}"));
                return;
            }
        };

        let (server_paths, new_server_paths, rename_pairs) =
            match (kind, change.new_path.as_deref().filter(|p| !p.is_empty())) {
                (CloudFsChangeKind::Rename, Some(new_path)) => {
                    let mapping = PathResolver::cloud_rename_to_server_mapping(
                        &change.path,
                        new_path,
                        &mounts,
                        client.overrides(),
                    );
                    (mapping.old_paths, mapping.new_paths, mapping.pairs)
                }
                (_, maybe_new) => {
                    let old_paths = PathResolver::cloud_path_to_server_paths(
                        &change.path,
                        &mounts,
                        client.overrides(),
                    );
                    let new_paths = maybe_new
                        .map(|p| {
                            PathResolver::cloud_path_to_server_paths(p, &mounts, client.overrides())
                        })
                        .unwrap_or_default();
                    (old_paths, new_paths, Vec::new())
                }
            };

        let reported = (server_paths.len() + new_server_paths.len()) as i64;
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.changes_received += 1;
            guard.paths_reported += reported;
            guard.last_change_utc = Some(Utc::now().to_rfc3339());
            let summary = match (&kind, change.new_path.as_deref()) {
                (CloudFsChangeKind::Rename, Some(new_path)) => {
                    format!("Rename {} -> {}", change.path, new_path)
                }
                _ => format!("{} {}", kind.label(), change.path),
            };
            guard.record(summary);
        }

        if server_paths.is_empty() && new_server_paths.is_empty() {
            return;
        }

        let event = CloudFsChange {
            kind,
            is_directory: change.is_directory,
            server_paths,
            new_server_paths,
            rename_pairs,
        };
        if tx.send(event).await.is_err() {
            debug!("CloudDrive2 FS change consumer channel closed");
        }
    }
}

async fn wait_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    if *shutdown_rx.borrow() {
        return;
    }
    while shutdown_rx.changed().await.is_ok() {
        if *shutdown_rx.borrow() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::{
        config::CloudDriveConfig,
        prefetch::PlaybackPrefetchService,
        proto::{FileSystemChangeType, MountPoint},
        test_mock::{MockServer, MockState},
    };

    fn test_snapshot(cfg: CloudDriveConfig, client: Arc<CloudDriveClient>) -> Arc<RuntimeSnapshot> {
        Arc::new(RuntimeSnapshot {
            config: cfg,
            config_loaded: true,
            client: Ok(client),
            prefetch: Arc::new(PlaybackPrefetchService::new()),
        })
    }

    async fn wait_for_terminal_error(monitor: &FileSystemChangeMonitor) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let status = monitor.status();
            if !status.running && status.last_error.is_some() {
                assert!(!status.connected);
                return;
            }
            assert!(tokio::time::Instant::now() < deadline, "{status:?}");
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn monitor_stops_on_rejected_api_token() {
        let state = MockState::new();
        state.push_fail_auth_count.store(100, Ordering::SeqCst);
        let server = MockServer::start(state.clone()).await;

        let cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_library_refresh: true,
            ..Default::default()
        };
        let client = Arc::new(CloudDriveClient::new(cfg.clone()).unwrap());
        let monitor = Arc::new(FileSystemChangeMonitor::new(
            Duration::from_millis(60),
            Duration::from_millis(240),
        ));

        let (_snap_tx, snap_rx) = watch::channel(test_snapshot(cfg, client));
        let (shut_tx, shut_rx) = watch::channel(false);
        let (tx, _rx) = mpsc::channel(16);

        let handle = tokio::spawn({
            let monitor = Arc::clone(&monitor);
            async move {
                monitor.run(snap_rx, tx, shut_rx).await;
            }
        });

        wait_for_terminal_error(&monitor).await;
        assert_eq!(state.push_stream_calls.load(Ordering::SeqCst), 1);

        let _ = shut_tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn monitor_emits_typed_changes_using_cached_mounts() {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![MountPoint {
            mount_path: "/CloudNAS".into(),
            source_dir: "/".into(),
            local_mount: true,
            read_only: false,
            is_mounted: true,
        }];
        let server = MockServer::start(state.clone()).await;

        let cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_library_refresh: true,
            path_prefix_overrides: "/CloudNAS=>/media".into(),
            ..Default::default()
        };
        let client = Arc::new(CloudDriveClient::new(cfg.clone()).unwrap());
        let monitor = Arc::new(FileSystemChangeMonitor::new(
            Duration::from_millis(20),
            Duration::from_millis(100),
        ));

        let (_snap_tx, snap_rx) = watch::channel(test_snapshot(cfg, client));
        let (shut_tx, shut_rx) = watch::channel(false);
        let (tx, mut rx) = mpsc::channel(16);

        let handle = tokio::spawn({
            let monitor = Arc::clone(&monitor);
            async move {
                monitor.run(snap_rx, tx, shut_rx).await;
            }
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while !monitor.status().connected {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for monitor connect: {:?}",
                monitor.status()
            );
            tokio::task::yield_now().await;
        }

        {
            let push_tx = state.push_tx.lock().unwrap().clone().unwrap();
            push_tx
                .send(MockState::encode_fs_change_frame(
                    FileSystemChangeType::Create,
                    false,
                    "/115/Movies/a.mkv",
                    None,
                ))
                .unwrap();
            push_tx
                .send(MockState::encode_fs_change_frame(
                    FileSystemChangeType::Delete,
                    false,
                    "/115/Movies/b.mkv",
                    None,
                ))
                .unwrap();
            push_tx
                .send(MockState::encode_fs_change_frame(
                    FileSystemChangeType::Rename,
                    true,
                    "/115/Movies/OldDir",
                    Some("/115/Movies/NewDir"),
                ))
                .unwrap();
        }

        let e1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(e1.kind, CloudFsChangeKind::Create);
        assert!(!e1.is_directory);
        assert_eq!(e1.server_paths, vec!["/media/115/Movies/a.mkv"]);

        let e2 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(e2.kind, CloudFsChangeKind::Delete);
        assert_eq!(e2.server_paths, vec!["/media/115/Movies/b.mkv"]);

        let e3 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(e3.kind, CloudFsChangeKind::Rename);
        assert!(e3.is_directory);
        assert_eq!(e3.server_paths, vec!["/media/115/Movies/OldDir"]);
        assert_eq!(e3.new_server_paths, vec!["/media/115/Movies/NewDir"]);

        assert_eq!(
            state.get_mount_points_calls.load(Ordering::SeqCst),
            1,
            "mount table must be cached across multiple push events"
        );
        let status = monitor.status();
        assert_eq!(status.changes_received, 3);
        assert_eq!(status.paths_reported, 4);

        let _ = shut_tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn monitor_invalidates_jwt_and_backs_off_when_trailer_returns_unauthenticated() {
        let state = MockState::new();
        state.valid_tokens.lock().unwrap().clear();
        *state.minted_tokens.lock().unwrap() = vec!["jwt-1".into(), "jwt-2".into()];
        state
            .push_fail_auth_via_trailer_count
            .store(1, Ordering::SeqCst);
        let server = MockServer::start(state.clone()).await;

        let cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            username: "alice".into(),
            password: "secret".into(),
            enable_library_refresh: true,
            ..Default::default()
        };
        let client = Arc::new(CloudDriveClient::new(cfg.clone()).unwrap());
        let monitor = Arc::new(FileSystemChangeMonitor::new(
            Duration::from_millis(30),
            Duration::from_millis(120),
        ));

        let (_snap_tx, snap_rx) = watch::channel(test_snapshot(cfg, client));
        let (shut_tx, shut_rx) = watch::channel(false);
        let (tx, _rx) = mpsc::channel(16);

        let handle = tokio::spawn({
            let monitor = Arc::clone(&monitor);
            async move {
                monitor.run(snap_rx, tx, shut_rx).await;
            }
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while state.get_token_calls.load(Ordering::SeqCst) < 2 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "monitor must invalidate cached JWT on trailer Unauthenticated and re-mint (get_token_calls={}, push_calls={}, status={:?})",
                state.get_token_calls.load(Ordering::SeqCst),
                state.push_stream_calls.load(Ordering::SeqCst),
                monitor.status(),
            );
            tokio::task::yield_now().await;
        }

        let _ = shut_tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn monitor_stops_when_the_replacement_jwt_is_also_rejected() {
        let state = MockState::new();
        state
            .push_fail_auth_via_trailer_count
            .store(100, Ordering::SeqCst);
        let server = MockServer::start(state.clone()).await;

        let cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            username: "alice".into(),
            password: "secret".into(),
            enable_library_refresh: true,
            ..Default::default()
        };
        let client = Arc::new(CloudDriveClient::new(cfg.clone()).unwrap());
        let monitor = Arc::new(FileSystemChangeMonitor::new(
            Duration::from_millis(60),
            Duration::from_millis(240),
        ));

        let (_snap_tx, snap_rx) = watch::channel(test_snapshot(cfg, client));
        let (shut_tx, shut_rx) = watch::channel(false);
        let (tx, _rx) = mpsc::channel(16);

        let handle = tokio::spawn({
            let monitor = Arc::clone(&monitor);
            async move {
                monitor.run(snap_rx, tx, shut_rx).await;
            }
        });

        wait_for_terminal_error(&monitor).await;
        assert_eq!(state.get_token_calls.load(Ordering::SeqCst), 2);
        assert_eq!(state.push_stream_calls.load(Ordering::SeqCst), 2);

        let _ = shut_tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn monitor_retries_transient_failures_but_waits_for_reload_on_auth_errors() {
        let state = MockState::new();
        state.push_unavailable_count.store(100, Ordering::SeqCst);
        let server = MockServer::start(state.clone()).await;

        let bad_cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_library_refresh: true,
            ..Default::default()
        };
        let bad_client = Arc::new(CloudDriveClient::new(bad_cfg.clone()).unwrap());
        let monitor = Arc::new(FileSystemChangeMonitor::new(
            Duration::from_millis(80),
            Duration::from_millis(2_000),
        ));

        let (snap_tx, snap_rx) = watch::channel(test_snapshot(bad_cfg.clone(), bad_client));
        let (shut_tx, shut_rx) = watch::channel(false);
        let (tx, _rx) = mpsc::channel(16);

        let handle = tokio::spawn({
            let monitor = Arc::clone(&monitor);
            async move {
                monitor.run(snap_rx, tx, shut_rx).await;
            }
        });

        // Wait for 2 failures so backoff escalates beyond initial_backoff (80ms -> 160ms -> 320ms).
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while state.push_stream_calls.load(Ordering::SeqCst) < 2 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::task::yield_now().await;
        }
        assert!(monitor.status().last_error.is_some());

        // Reload interrupts transient backoff. A permanent error on the
        // replacement server waits for an explicit configuration update.
        let state2 = MockState::new();
        state2.push_fail_auth_count.store(100, Ordering::SeqCst);
        let server2 = MockServer::start(state2.clone()).await;
        let cfg2 = CloudDriveConfig {
            cloud_drive_url: server2.url.clone(),
            api_token: "valid-api-token".into(),
            enable_library_refresh: true,
            ..Default::default()
        };
        let client2 = Arc::new(CloudDriveClient::new(cfg2.clone()).unwrap());
        let _ = snap_tx.send(test_snapshot(cfg2, client2));

        wait_for_terminal_error(&monitor).await;
        assert_eq!(state2.push_stream_calls.load(Ordering::SeqCst), 1);

        // 2. Clearing CloudDriveUrl while EnableLibraryRefresh stays true must
        //    clear stale last_error in /CloudDrive/Status.
        let cleared_cfg = CloudDriveConfig {
            cloud_drive_url: String::new(),
            enable_library_refresh: true,
            ..Default::default()
        };
        let _ = snap_tx.send(Arc::new(RuntimeSnapshot {
            config: cleared_cfg,
            config_loaded: true,
            client: Err("CloudDrive2 URL is not configured.".into()),
            prefetch: Arc::new(PlaybackPrefetchService::new()),
        }));
        let clear_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while monitor.status().last_error.is_some() {
            assert!(tokio::time::Instant::now() < clear_deadline);
            tokio::task::yield_now().await;
        }
        assert_eq!(
            monitor.status().last_error,
            None,
            "clearing CloudDriveUrl must clear stale last_error even when EnableLibraryRefresh=true"
        );

        let _ = shut_tx.send(true);
        let _ = handle.await;
    }
}
