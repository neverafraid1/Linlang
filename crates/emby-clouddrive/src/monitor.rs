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
const MAX_MONITOR_JWT_REFRESHES_PER_CYCLE: u8 = 1;
const MAX_MOUNT_LOOKUP_RETRIES: u8 = 3;
const MAX_PENDING_MOUNT_RETRY_CHANGES: usize = 64;
const MAX_RECENT_ENTRIES: usize = 20;
const MAX_RECENT_ENTRY_BYTES: usize = 512;

/// Push-stream reconnect policy: retry generic transient errors AND server-sent
/// `GrpcStatus::Cancelled` (e.g. CloudDrive2 server restart), while keeping
/// `GrpcStatus::Cancelled` outside generic unary retry whitelists. Local
/// shutdown or config reload cancels `monitor_snapshot` via `select!` directly.
fn is_transient_push_error(error: &GrpcWebError) -> bool {
    error.is_transient()
        || matches!(
            error,
            GrpcWebError::Grpc {
                status: GrpcStatus::Cancelled,
                ..
            }
        )
}

struct PendingMountRetry {
    change: FileSystemChange,
    attempts: u8,
    retry_at: tokio::time::Instant,
}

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
    dropped_changes: u64,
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
    state_notify: tokio::sync::Notify,
    initial_backoff: Duration,
    max_backoff: Duration,
    stable_connection_duration: Duration,
    mount_retry_delay: Duration,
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
            state_notify: tokio::sync::Notify::new(),
            initial_backoff,
            max_backoff,
            stable_connection_duration: DEFAULT_STABLE_CONNECTION_DURATION,
            mount_retry_delay: crate::client::MOUNT_FAILURE_BACKOFF,
        }
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_status(
        &self,
        timeout: Duration,
        predicate: impl Fn(&ChangeMonitorStatusDto, u64) -> bool,
    ) {
        tokio::time::timeout(timeout, async {
            loop {
                let notified = self.state_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let status = self.status();
                let dropped = self.dropped_changes();
                if predicate(&status, dropped) {
                    return;
                }
                notified.await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "timed out waiting for monitor status: {:?} (dropped={})",
                self.status(),
                self.dropped_changes()
            )
        });
    }

    #[cfg(test)]
    fn with_mount_retry_delay(mut self, delay: Duration) -> Self {
        self.mount_retry_delay = delay;
        self
    }

    #[cfg(test)]
    fn dropped_changes(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .dropped_changes
    }

    fn record_dropped_changes(&self, count: usize) {
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.dropped_changes = guard.dropped_changes.saturating_add(count as u64);
        }
        self.state_notify.notify_waiters();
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
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.enabled = enabled;
            guard.running = false;
            guard.connected = false;
            // Clear any stale error from a previously configured/enabled endpoint.
            guard.last_error = None;
        }
        self.state_notify.notify_waiters();
    }

    fn set_connecting(&self) {
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.enabled = true;
            guard.running = true;
            guard.connected = false;
        }
        self.state_notify.notify_waiters();
    }

    fn set_connected(&self) {
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.enabled = true;
            guard.running = true;
            guard.connected = true;
            guard.last_error = None;
        }
        self.state_notify.notify_waiters();
    }

    fn set_disconnected(&self, error: Option<String>, retry: bool) {
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.connected = false;
            guard.running = retry;
            if let Some(err) = error {
                guard.last_error = Some(err);
            }
        }
        self.state_notify.notify_waiters();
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
        let mut jwt_refreshes_remaining = MAX_MONITOR_JWT_REFRESHES_PER_CYCLE;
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
                .monitor_stream(client, tx, &mut delay, &mut jwt_refreshes_remaining)
                .await;
            let retry = result.as_ref().err().is_none_or(is_transient_push_error);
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
        jwt_refreshes_remaining: &mut u8,
    ) -> Result<(), GrpcWebError> {
        let (mut stream, used_token) = client
            .open_push_stream_with_budget(jwt_refreshes_remaining)
            .await?;
        self.set_connected();
        if let Err(error) = client.get_mount_points_cached().await {
            debug!(%error, "Initial mount refresh after CloudDrive2 push connect failed");
        }
        self.state_notify.notify_waiters();
        info!("Connected to CloudDrive2 file-system change stream");
        let connected_at = Instant::now();
        let mut mount_retries: VecDeque<PendingMountRetry> = VecDeque::new();
        loop {
            let next_retry_at = mount_retries.iter().map(|item| item.retry_at).min();
            tokio::select! {
                _ = async {
                    if let Some(deadline) = next_retry_at {
                        tokio::time::sleep_until(deadline).await;
                    }
                }, if next_retry_at.is_some() => {
                    self.drain_due_mount_retries(client, tx, &mut mount_retries).await;
                }
                message = stream.next_message() => {
                    if matches!(message, Ok(Some(_)))
                        || connected_at.elapsed() >= self.stable_connection_duration
                    {
                        *delay = self.initial_backoff;
                    }
                    // Only replenish the password-auth JWT renewal budget after
                    // a genuinely sustained connection so immediate trailer
                    // rejections (even after a heartbeat/data frame) stay bounded.
                    if connected_at.elapsed() >= self.stable_connection_duration {
                        *jwt_refreshes_remaining = MAX_MONITOR_JWT_REFRESHES_PER_CYCLE;
                    }
                    if matches!(
                        message,
                        Err(GrpcWebError::Grpc {
                            status: GrpcStatus::Unauthenticated,
                            ..
                        })
                    ) && *jwt_refreshes_remaining > 0
                        && client.uses_password_auth()
                    {
                        client.invalidate_jwt_if_matches(&used_token).await;
                        *jwt_refreshes_remaining = jwt_refreshes_remaining.saturating_sub(1);
                        self.drop_pending_mount_retries(&mut mount_retries, "stream_reauth_reconnect");
                        return Ok(());
                    }
                    match message {
                        Ok(Some(push_msg)) => {
                            if push_msg.is_file_system_change()
                                && let Some(change) = push_msg.file_system_change
                            {
                                self.handle_change(client, change, 0, tx, &mut mount_retries)
                                    .await;
                            }
                        }
                        Ok(None) => {
                            self.drop_pending_mount_retries(&mut mount_retries, "stream_ended");
                            return Ok(());
                        }
                        Err(error) => {
                            self.drop_pending_mount_retries(&mut mount_retries, "stream_failed");
                            return Err(error);
                        }
                    }
                }
            }
        }
    }

    fn drop_pending_mount_retries(
        &self,
        mount_retries: &mut VecDeque<PendingMountRetry>,
        reason: &'static str,
    ) {
        let dropped_count = mount_retries.len();
        if dropped_count == 0 {
            return;
        }
        mount_retries.clear();
        self.record_dropped_changes(dropped_count);
        warn!(
            dropped_count,
            reason, "Dropping buffered CloudDrive2 push changes awaiting mount lookup retry"
        );
    }

    async fn drain_due_mount_retries(
        &self,
        client: &CloudDriveClient,
        tx: &mpsc::Sender<CloudFsChange>,
        mount_retries: &mut VecDeque<PendingMountRetry>,
    ) {
        let now = tokio::time::Instant::now();
        let mut due = Vec::new();
        let mut deferred = VecDeque::with_capacity(mount_retries.len());
        while let Some(item) = mount_retries.pop_front() {
            if item.retry_at <= now {
                due.push(item);
            } else {
                deferred.push_back(item);
            }
        }
        *mount_retries = deferred;
        for item in due {
            self.handle_change(client, item.change, item.attempts, tx, mount_retries)
                .await;
        }
    }

    fn enqueue_mount_retry(
        &self,
        mount_retries: &mut VecDeque<PendingMountRetry>,
        change: FileSystemChange,
        kind: CloudFsChangeKind,
        attempt: u8,
        error: &GrpcWebError,
    ) {
        if !error.is_transient() {
            self.record_dropped_changes(1);
            warn!(
                dropped_count = 1,
                reason = "permanent_mount_lookup_error",
                kind = kind.label(),
                path = %change.path,
                %error,
                "Dropping CloudDrive2 push change after permanent mount lookup failure"
            );
            return;
        }
        let next_attempt = attempt.saturating_add(1);
        if next_attempt > MAX_MOUNT_LOOKUP_RETRIES {
            self.record_dropped_changes(1);
            warn!(
                dropped_count = 1,
                reason = "mount_lookup_retries_exhausted",
                attempts = attempt,
                kind = kind.label(),
                path = %change.path,
                %error,
                "Dropping CloudDrive2 push change after exhausting bounded mount lookup retries"
            );
            return;
        }
        if mount_retries.len() >= MAX_PENDING_MOUNT_RETRY_CHANGES
            && let Some(evicted) = mount_retries.pop_front()
        {
            self.record_dropped_changes(1);
            warn!(
                dropped_count = 1,
                reason = "mount_retry_queue_full",
                queue_capacity = MAX_PENDING_MOUNT_RETRY_CHANGES,
                kind = CloudFsChangeKind::from_proto(evicted.change.change_type).label(),
                path = %evicted.change.path,
                "Evicting oldest CloudDrive2 push change from bounded mount retry queue"
            );
        }
        let retry_delay = self
            .mount_retry_delay
            .saturating_mul(u32::from(next_attempt));
        warn!(
            attempt = next_attempt,
            max_attempts = MAX_MOUNT_LOOKUP_RETRIES,
            kind = kind.label(),
            path = %change.path,
            %error,
            "Transient CloudDrive2 mount lookup failure; scheduling bounded retry for push change"
        );
        mount_retries.push_back(PendingMountRetry {
            change,
            attempts: next_attempt,
            retry_at: tokio::time::Instant::now() + retry_delay,
        });
    }

    async fn handle_change(
        &self,
        client: &CloudDriveClient,
        change: FileSystemChange,
        attempt: u8,
        tx: &mpsc::Sender<CloudFsChange>,
        mount_retries: &mut VecDeque<PendingMountRetry>,
    ) {
        let kind = CloudFsChangeKind::from_proto(change.change_type);
        let mounts = match client.get_mount_points_cached().await {
            Ok(mounts) => mounts,
            Err(error) => {
                {
                    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    guard.last_error = Some(format!("mount lookup failed: {error}"));
                }
                self.state_notify.notify_waiters();
                self.enqueue_mount_retry(mount_retries, change, kind, attempt, &error);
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
        self.state_notify.notify_waiters();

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
        monitor
            .wait_for_status(Duration::from_secs(3), |status, _| {
                !status.running && status.last_error.is_some()
            })
            .await;
        assert!(!monitor.status().connected);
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

        monitor
            .wait_for_status(Duration::from_secs(2), |st, _| st.connected)
            .await;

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

        state
            .wait_until(Duration::from_secs(2), |s| {
                s.get_token_calls.load(Ordering::SeqCst) >= 2
            })
            .await;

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
        state
            .wait_until(Duration::from_secs(2), |s| {
                s.push_stream_calls.load(Ordering::SeqCst) >= 2
            })
            .await;
        monitor
            .wait_for_status(Duration::from_secs(2), |st, _| st.last_error.is_some())
            .await;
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
        monitor
            .wait_for_status(Duration::from_secs(2), |st, _| st.last_error.is_none())
            .await;
        assert_eq!(
            monitor.status().last_error,
            None,
            "clearing CloudDriveUrl must clear stale last_error even when EnableLibraryRefresh=true"
        );

        let _ = shut_tx.send(true);
        let _ = handle.await;
    }

    fn raw_trailer_frame(status: i32, message: &str) -> Vec<u8> {
        let block = format!(
            "grpc-status:{status}\r\ngrpc-message:{}\r\n",
            urlencoding::encode(message)
        );
        let bytes = block.as_bytes();
        let mut out = Vec::with_capacity(5 + bytes.len());
        out.push(crate::grpc_web::TRAILER_FRAME_FLAG);
        out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        out.extend_from_slice(bytes);
        out
    }

    #[tokio::test]
    async fn monitor_reconnects_on_server_cancelled_push_trailer_while_preserving_mounts() {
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
            ..Default::default()
        };
        let client = Arc::new(CloudDriveClient::new(cfg.clone()).unwrap());
        let monitor = Arc::new(FileSystemChangeMonitor::new(Duration::ZERO, Duration::ZERO));

        let (_snap_tx, snap_rx) = watch::channel(test_snapshot(cfg, Arc::clone(&client)));
        let (shut_tx, shut_rx) = watch::channel(false);
        let (tx, _rx) = mpsc::channel(16);

        let handle = tokio::spawn({
            let monitor = Arc::clone(&monitor);
            async move {
                monitor.run(snap_rx, tx, shut_rx).await;
            }
        });

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let notified = monitor.state_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if monitor.status().connected && client.last_known_good_mounts().await.is_some() {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("timed out waiting for initial mount cache warm");
        assert!(client.last_known_good_mounts().await.is_some());

        // Server sends gRPC Cancelled trailer (code 1) on the push stream.
        {
            let push_tx = state.push_tx.lock().unwrap().take().unwrap();
            push_tx
                .send(raw_trailer_frame(1, "Server shutting down"))
                .unwrap();
        }

        // Monitor must reconnect instead of permanently stopping, and last_good mounts stay intact.
        state
            .wait_until(Duration::from_secs(2), |s| {
                s.push_stream_calls.load(Ordering::SeqCst) >= 2
            })
            .await;
        monitor
            .wait_for_status(Duration::from_secs(2), |st, _| st.connected)
            .await;
        assert!(client.last_known_good_mounts().await.is_some());

        let _ = shut_tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn monitor_bounds_jwt_refresh_budget_across_header_and_immediate_trailer_auth_failures() {
        let state = MockState::new();
        state.valid_tokens.lock().unwrap().clear();
        *state.minted_tokens.lock().unwrap() = vec!["jwt-1".into(), "jwt-2".into(), "jwt-3".into()];
        let server = MockServer::start(state.clone()).await;

        let cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            username: "alice".into(),
            password: "secret".into(),
            enable_library_refresh: true,
            ..Default::default()
        };
        let client = Arc::new(CloudDriveClient::new(cfg.clone()).unwrap());
        // Seed jwt-1 via an initial mount lookup, then force header Unauthenticated once
        // (consuming the 1-refresh budget inside open_push_stream_with_budget -> mints jwt-2),
        // followed immediately by a trailer Unauthenticated on that opened stream.
        let _ = client.get_mount_points_cached().await.unwrap();
        assert_eq!(state.get_token_calls.load(Ordering::SeqCst), 1);
        state.push_fail_auth_count.store(1, Ordering::SeqCst);
        state
            .push_fail_auth_via_trailer_count
            .store(100, Ordering::SeqCst);

        let monitor = Arc::new(FileSystemChangeMonitor::new(Duration::ZERO, Duration::ZERO));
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
        // Budget is strictly bounded: jwt-1 (initial) + jwt-2 (1 refresh), NEVER jwt-3!
        assert_eq!(state.get_token_calls.load(Ordering::SeqCst), 2);
        assert_eq!(state.push_stream_calls.load(Ordering::SeqCst), 2);

        let _ = shut_tx.send(true);
        let _ = handle.await;
    }

    #[tokio::test]
    async fn monitor_retries_transient_mount_lookup_and_counts_drops_when_exhausted() {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![MountPoint {
            mount_path: "/CloudNAS".into(),
            source_dir: "/".into(),
            local_mount: true,
            read_only: false,
            is_mounted: true,
        }];
        // Fail initial connect mount refresh (1) + first handle_change lookup (2), then succeed!
        state.get_mount_points_fail_count.store(2, Ordering::SeqCst);
        let server = MockServer::start(state.clone()).await;

        let cfg = CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            enable_library_refresh: true,
            path_prefix_overrides: "/CloudNAS=>/media".into(),
            ..Default::default()
        };
        let mut client = CloudDriveClient::new(cfg.clone()).unwrap();
        client.set_mount_failure_backoff_for_test(Duration::ZERO);
        let client = Arc::new(client);
        let monitor = Arc::new(
            FileSystemChangeMonitor::new(Duration::ZERO, Duration::ZERO)
                .with_mount_retry_delay(Duration::ZERO),
        );

        let (_snap_tx, snap_rx) = watch::channel(test_snapshot(cfg, Arc::clone(&client)));
        let (shut_tx, shut_rx) = watch::channel(false);
        let (tx, mut rx) = mpsc::channel(16);

        let handle = tokio::spawn({
            let monitor = Arc::clone(&monitor);
            async move {
                monitor.run(snap_rx, tx, shut_rx).await;
            }
        });

        state
            .wait_until(Duration::from_secs(2), |s| {
                s.get_mount_points_calls.load(Ordering::SeqCst) >= 1
            })
            .await;
        monitor
            .wait_for_status(Duration::from_secs(2), |st, _| st.connected)
            .await;

        // Emit a push change while mount lookup is transiently failing -> must retry and deliver!
        {
            let push_tx = state.push_tx.lock().unwrap().clone().unwrap();
            push_tx
                .send(MockState::encode_fs_change_frame(
                    FileSystemChangeType::Create,
                    false,
                    "/115/Movies/recovered.mkv",
                    None,
                ))
                .unwrap();
        }
        let delivered = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            delivered.server_paths,
            vec!["/media/115/Movies/recovered.mkv"]
        );
        assert_eq!(monitor.dropped_changes(), 0);

        // Now clear last_good and fail GetMountPoints permanently beyond retry cap -> must drop with count.
        client.invalidate_mount_cache().await;
        state
            .get_mount_points_fail_count
            .store(100, Ordering::SeqCst);
        {
            let push_tx = state.push_tx.lock().unwrap().clone().unwrap();
            push_tx
                .send(MockState::encode_fs_change_frame(
                    FileSystemChangeType::Create,
                    false,
                    "/115/Movies/dropped.mkv",
                    None,
                ))
                .unwrap();
        }
        monitor
            .wait_for_status(Duration::from_secs(2), |_, dropped| dropped >= 1)
            .await;
        assert_eq!(monitor.dropped_changes(), 1);
        assert!(rx.try_recv().is_err());

        let _ = shut_tx.send(true);
        let _ = handle.await;
    }

    #[derive(Default)]
    struct Retry503Mock {
        get_token_calls: std::sync::atomic::AtomicUsize,
        push_calls: std::sync::atomic::AtomicUsize,
    }

    async fn start_retry_503_server() -> (String, Arc<Retry503Mock>, tokio::task::JoinHandle<()>) {
        use axum::{
            Router,
            extract::State,
            http::{StatusCode, header},
            response::{IntoResponse, Response},
            routing::post,
        };

        use crate::{grpc_web::encode_data_frame, proto::ProtoWriter};

        async fn mock_get_token(State(state): State<Arc<Retry503Mock>>) -> Response {
            let n = state.get_token_calls.fetch_add(1, Ordering::SeqCst) + 1;
            let mut w = ProtoWriter::new();
            w.write_bool(1, true);
            w.write_string(3, &format!("jwt-{n}"));
            let mut body = encode_data_frame(&w.into_bytes());
            body.extend_from_slice(&raw_trailer_frame(0, ""));
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/grpc-web+proto")],
                body,
            )
                .into_response()
        }

        async fn mock_get_mounts() -> Response {
            let mut body = encode_data_frame(&[]);
            body.extend_from_slice(&raw_trailer_frame(0, ""));
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/grpc-web+proto")],
                body,
            )
                .into_response()
        }

        async fn mock_push(State(state): State<Arc<Retry503Mock>>) -> Response {
            match state.push_calls.fetch_add(1, Ordering::SeqCst) {
                // Attempt 1: force password-auth JWT refresh.
                0 => (
                    StatusCode::OK,
                    [
                        (header::CONTENT_TYPE, "application/grpc-web+proto"),
                        (header::HeaderName::from_static("grpc-status"), "16"),
                        (
                            header::HeaderName::from_static("grpc-message"),
                            "Expired%20token",
                        ),
                    ],
                    Vec::<u8>::new(),
                )
                    .into_response(),
                // Attempt 2 (retried with refreshed JWT): transient HTTP 503.
                1 => (StatusCode::SERVICE_UNAVAILABLE, "temporarily overloaded").into_response(),
                // Attempt 3 (next reconnect cycle): Unauthenticated must NOT mint another JWT.
                _ => (
                    StatusCode::OK,
                    [
                        (header::CONTENT_TYPE, "application/grpc-web+proto"),
                        (header::HeaderName::from_static("grpc-status"), "16"),
                        (
                            header::HeaderName::from_static("grpc-message"),
                            "Rejected%20after%20503",
                        ),
                    ],
                    Vec::<u8>::new(),
                )
                    .into_response(),
            }
        }

        let state = Arc::new(Retry503Mock::default());
        let app = Router::new()
            .route(
                "/clouddrive.CloudDriveFileSrv/GetToken",
                post(mock_get_token),
            )
            .route(
                "/clouddrive.CloudDriveFileSrv/GetMountPoints",
                post(mock_get_mounts),
            )
            .route("/clouddrive.CloudDriveFileSrv/PushMessage", post(mock_push))
            .with_state(Arc::clone(&state));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), state, server_handle)
    }

    #[tokio::test]
    async fn monitor_consumes_jwt_refresh_budget_when_retried_stream_open_returns_http_503() {
        // 1. Direct client check: budget is decremented even though open_push_stream_with_budget returns Err(503).
        let (url, state, server_handle) = start_retry_503_server().await;
        let cfg = CloudDriveConfig {
            cloud_drive_url: url,
            username: "alice".into(),
            password: "secret".into(),
            enable_library_refresh: true,
            ..Default::default()
        };
        let client = CloudDriveClient::new(cfg).unwrap();
        let _ = client.get_mount_points_cached().await.unwrap();
        assert_eq!(state.get_token_calls.load(Ordering::SeqCst), 1);

        let mut remaining = 1_u8;
        let Err(err) = client.open_push_stream_with_budget(&mut remaining).await else {
            panic!("expected HTTP 503 error on retried push stream open");
        };
        assert!(
            matches!(err, GrpcWebError::HttpStatus { status: 503, .. }),
            "expected HTTP 503 on retried open, got {err:?}"
        );
        assert_eq!(
            remaining, 0,
            "JWT refresh budget must decrement immediately after GetToken succeeds"
        );
        assert_eq!(state.get_token_calls.load(Ordering::SeqCst), 2);
        assert_eq!(state.push_calls.load(Ordering::SeqCst), 2);
        server_handle.abort();

        // 2. End-to-end monitor check: after 503 reconnect, subsequent Unauthenticated stops
        //    instead of entering an infinite JWT refresh loop.
        let (url, state, server_handle) = start_retry_503_server().await;
        let cfg = CloudDriveConfig {
            cloud_drive_url: url,
            username: "alice".into(),
            password: "secret".into(),
            enable_library_refresh: true,
            ..Default::default()
        };
        let client = Arc::new(CloudDriveClient::new(cfg.clone()).unwrap());
        let _ = client.get_mount_points_cached().await.unwrap();
        assert_eq!(state.get_token_calls.load(Ordering::SeqCst), 1);

        let monitor = Arc::new(FileSystemChangeMonitor::new(Duration::ZERO, Duration::ZERO));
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
        assert_eq!(
            state.get_token_calls.load(Ordering::SeqCst),
            2,
            "must mint jwt-1 (initial) + jwt-2 (1 refresh) only, never jwt-3"
        );
        assert_eq!(state.push_calls.load(Ordering::SeqCst), 3);

        let _ = shut_tx.send(true);
        let _ = handle.await;
        server_handle.abort();
    }
}
