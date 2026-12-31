//! Per-root registration, watcher lifetime and recovery signals.
use super::{
    FsEvent, FsEventKind, Path, PathBuf, WatcherEvent, events::map_notify_event_with_protection,
    full_refresh_event,
};
use emby_core::concurrency::{InflightClaimSet, lock_unpoisoned};
use emby_core::state::PathProtectionRegistry;
use notify::{
    Event as NotifyEvent, EventKind, RecommendedWatcher, RecursiveMode, Watcher, event::ModifyKind,
};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, mpsc};
use tracing::{debug, error, info, warn};

/// Classification of a native filesystem watcher registration failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchFailureKind {
    /// Transient failure such as a mount/directory not ready yet (`NotFound`),
    /// temporary I/O error, or timeout. Eligible for bounded backoff retry.
    Transient,
    /// Permanent or unknown failure, including resource exhaustion and permissions (`ENOSPC` / `MaxFilesWatch`,
    /// `EMFILE`/`ENFILE`, `PermissionDenied`, invalid config) where tight
    /// retries would spin uselessly. Log degraded warning and stop retrying
    /// until library configuration changes.
    Degraded,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedWatchRoot {
    pub path: PathBuf,
    pub kind: WatchFailureKind,
    pub reason: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WatchRegistrationReport {
    pub watched_roots: Vec<PathBuf>,
    pub failed_roots: Vec<FailedWatchRoot>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RootFsIdentity {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(not(unix))]
    created: Option<std::time::SystemTime>,
}

impl RootFsIdentity {
    fn read(metadata: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Self {
            #[cfg(unix)]
            dev: metadata.dev(),
            #[cfg(unix)]
            ino: metadata.ino(),
            #[cfg(not(unix))]
            created: metadata.created().ok(),
        }
    }
}

/// A callback can outlive removal of its native handle. Its flag belongs
/// exclusively to that registration, even when the path is reused.
struct RootStatus {
    invalid: AtomicBool,
    wake: Arc<Notify>,
}

impl RootStatus {
    fn invalidate(&self) {
        if !self.invalid.swap(true, Ordering::AcqRel) {
            self.wake.notify_one();
        }
    }

    fn observe(
        &self,
        library_id: i64,
        root: &Path,
        result: notify::Result<NotifyEvent>,
    ) -> Option<NotifyEvent> {
        if self.invalid.load(Ordering::Acquire) {
            return None;
        }
        match result {
            Err(error) => {
                self.invalidate();
                error!(library_id, root = %root.display(), %error, "Native watcher lost");
                None
            }
            // Losing the root is a watch failure, never evidence of a catalog delete.
            Ok(event) if root_disappeared(&event, root) => {
                self.invalidate();
                None
            }
            Ok(event) => {
                if event.need_rescan() {
                    self.invalidate();
                }
                Some(event)
            }
        }
    }
}

fn root_disappeared(event: &NotifyEvent, root: &Path) -> bool {
    match event.kind {
        EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(_)) => {
            event.paths.iter().any(|p| p == root)
        }
        _ => false,
    }
}

/// Owned native watcher handle for a single registered library root.
pub struct WatchedRootHandle {
    library_id: i64,
    path: PathBuf,
    _watcher: RecommendedWatcher,
    identity: RootFsIdentity,
    status: Arc<RootStatus>,
}

impl WatchedRootHandle {
    pub fn library_id(&self) -> i64 {
        self.library_id
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Outcome of an asynchronous single-root native watcher registration attempt.
pub enum RootWatchOutcome {
    Watched(WatchedRootHandle),
    Failed(FailedWatchRoot),
    Cancelled,
    AlreadyInFlight,
}

/// Only explicitly recoverable failures enter the automatic retry queue.
/// Degraded is the existing public, non-retryable outcome.
pub fn classify_io_watch_error(error: &std::io::Error) -> WatchFailureKind {
    use std::io::ErrorKind;
    if matches!(
        error.kind(),
        ErrorKind::NotFound
            | ErrorKind::TimedOut
            | ErrorKind::Interrupted
            | ErrorKind::WouldBlock
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::NotConnected
            | ErrorKind::BrokenPipe
            | ErrorKind::HostUnreachable
            | ErrorKind::NetworkUnreachable
            | ErrorKind::NetworkDown
            | ErrorKind::ResourceBusy
    ) {
        return WatchFailureKind::Transient;
    }
    // FUSE EIO and ESTALE lack portable ErrorKind equivalents.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    if matches!(error.raw_os_error(), Some(5 | 116)) {
        return WatchFailureKind::Transient;
    }
    #[cfg(any(
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    ))]
    if matches!(error.raw_os_error(), Some(5 | 70)) {
        return WatchFailureKind::Transient;
    }
    WatchFailureKind::Degraded
}

pub fn classify_notify_error(error: &notify::Error) -> WatchFailureKind {
    match &error.kind {
        notify::ErrorKind::PathNotFound => WatchFailureKind::Transient,
        notify::ErrorKind::Io(io_err) => classify_io_watch_error(io_err),
        _ => WatchFailureKind::Degraded,
    }
}

fn log_watch_root_failure(library_id: i64, failure: &FailedWatchRoot) {
    match failure.kind {
        WatchFailureKind::Degraded => warn!(
            library_id,
            path = %failure.path.display(),
            reason = %failure.reason,
            "Realtime watcher degraded for library root (non-retryable until config change). \
             Check permissions or fs.inotify.max_user_watches / max_user_instances, \
             or rely on scheduled scans / external push (CloudDrive2 or Webhook)."
        ),
        WatchFailureKind::Transient => warn!(
            library_id,
            path = %failure.path.display(),
            reason = %failure.reason,
            "Library root unavailable for realtime watching; will retry with bounded backoff"
        ),
    }
}

struct WatchRootRegistration {
    library_id: i64,
    path: PathBuf,
    roots: Arc<Mutex<Vec<PathBuf>>>,
    tx: mpsc::Sender<WatcherEvent>,
    overflowed_libraries: Arc<Mutex<HashSet<i64>>>,
    path_protection: Option<PathProtectionRegistry>,
    runtime: tokio::runtime::Handle,
    cancelled: Arc<AtomicBool>,
    status: Arc<RootStatus>,
}

// runtime-guard: allow-blocking(spawn_blocking-watcher-registration)
fn register_single_root_sync(reg: WatchRootRegistration) -> RootWatchOutcome {
    let WatchRootRegistration {
        library_id,
        path,
        roots,
        tx,
        overflowed_libraries,
        path_protection,
        runtime,
        cancelled,
        status,
    } = reg;
    if cancelled.load(Ordering::Acquire) {
        return RootWatchOutcome::Cancelled;
    }
    let identity = match std::fs::metadata(&path) {
        Ok(meta) if meta.is_dir() => RootFsIdentity::read(&meta),
        Ok(_) => {
            return RootWatchOutcome::Failed(FailedWatchRoot {
                path,
                kind: WatchFailureKind::Degraded,
                reason: "Library path is not a directory".into(),
            });
        }
        Err(error) => {
            return RootWatchOutcome::Failed(FailedWatchRoot {
                path,
                kind: classify_io_watch_error(&error),
                reason: error.to_string(),
            });
        }
    };
    if cancelled.load(Ordering::Acquire) {
        return RootWatchOutcome::Cancelled;
    }
    let callback_status = Arc::clone(&status);
    let callback_root = path.clone();
    let mut watcher = match notify::recommended_watcher(move |res: notify::Result<NotifyEvent>| {
        if let Some(event) = callback_status.observe(library_id, &callback_root, res) {
            let current_roots = lock_unpoisoned(&roots).clone();
            for event in map_notify_event_with_protection(
                library_id,
                &current_roots,
                event,
                path_protection.as_ref(),
            ) {
                enqueue_event_with_overflow_refresh(
                    &tx,
                    &overflowed_libraries,
                    &runtime,
                    library_id,
                    event,
                );
            }
        }
    }) {
        Ok(w) => w,
        Err(error) => {
            return RootWatchOutcome::Failed(FailedWatchRoot {
                path,
                kind: classify_notify_error(&error),
                reason: error.to_string(),
            });
        }
    };
    if let Err(error) = watcher.watch(&path, RecursiveMode::Recursive) {
        return RootWatchOutcome::Failed(FailedWatchRoot {
            path,
            kind: classify_notify_error(&error),
            reason: error.to_string(),
        });
    }
    if cancelled.load(Ordering::Acquire) {
        drop(watcher);
        return RootWatchOutcome::Cancelled;
    }
    RootWatchOutcome::Watched(WatchedRootHandle {
        library_id,
        path,
        _watcher: watcher,
        identity,
        status,
    })
}

async fn root_identity_matches(path: &Path, expected: RootFsIdentity, timeout: Duration) -> bool {
    match tokio::time::timeout(timeout, tokio::fs::metadata(path)).await {
        Ok(Ok(metadata)) => {
            metadata.file_type().is_dir() && RootFsIdentity::read(&metadata) == expected
        }
        _ => false,
    }
}

/// Manages native filesystem watchers for all registered library paths.
pub struct FsWatcherManager {
    /// Sender for scan trigger events (consumed by the scanner)
    event_tx: mpsc::Sender<WatcherEvent>,
    /// Active native watchers: library_id → (root_path → watcher).
    /// Keeping one watcher per root lets partial failures retry independently
    /// without tearing down healthy sibling watches.
    watchers: HashMap<i64, HashMap<PathBuf, WatchedRootHandle>>,
    invalidated: Arc<Notify>,
    /// Live configured root list per library shared with native callbacks so
    /// cross-root `RenameMode::Both` events stay recognized when roots change.
    library_roots: HashMap<i64, Arc<Mutex<Vec<PathBuf>>>>,
    /// Deduplicates concurrent registration attempts for the same `(library_id, root)`
    /// when an earlier hung mount registration was timed out or cancelled.
    in_flight_roots: Arc<InflightClaimSet<(i64, PathBuf)>>,
    /// A full refresh marker is queued once per library if the bounded raw
    /// event channel overflows. This preserves correctness without retaining
    /// a task or an event for every changed path.
    overflowed_libraries: Arc<Mutex<HashSet<i64>>>,
    /// Optional shared registry for registering RAII rename protection as soon
    /// as native rename events are observed.
    path_protection: Option<PathProtectionRegistry>,
}

impl FsWatcherManager {
    pub fn new(event_tx: mpsc::Sender<WatcherEvent>) -> Self {
        Self {
            event_tx,
            watchers: HashMap::new(),
            invalidated: Arc::new(Notify::new()),
            library_roots: HashMap::new(),
            in_flight_roots: Arc::new(InflightClaimSet::new()),
            overflowed_libraries: Arc::new(Mutex::new(HashSet::new())),
            path_protection: None,
        }
    }

    pub fn with_path_protection(
        event_tx: mpsc::Sender<WatcherEvent>,
        path_protection: PathProtectionRegistry,
    ) -> Self {
        Self {
            path_protection: Some(path_protection),
            ..Self::new(event_tx)
        }
    }

    /// Wait on this signal alongside registration deadlines. Notifications can
    /// coalesce because the per-handle flags remain set until removal.
    pub fn invalidation_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.invalidated)
    }

    pub fn take_invalidated_roots(&mut self) -> Vec<(i64, PathBuf)> {
        let mut removed = Vec::new();
        self.watchers.retain(|&library, roots| {
            roots.retain(|path, handle| {
                if handle.status.invalid.load(Ordering::Acquire) {
                    removed.push((library, path.clone()));
                    return false;
                }
                true
            });
            !roots.is_empty()
        });
        removed.sort_unstable();
        removed
    }

    /// Detect silent mount replacements even if no kernel event was delivered.
    /// Only a bounded wave of read-only metadata requests can be outstanding.
    pub async fn verify_root_identities(&mut self, timeout: Duration) -> Vec<(i64, PathBuf)> {
        const LIMIT: usize = 8;
        let probes: Vec<_> = self
            .watchers
            .values()
            .flat_map(|roots| roots.values())
            .filter(|handle| !handle.status.invalid.load(Ordering::Acquire))
            .map(|handle| {
                (
                    handle.path.clone(),
                    handle.identity,
                    Arc::clone(&handle.status),
                )
            })
            .collect();
        for wave in probes.chunks(LIMIT) {
            let mut tasks = tokio::task::JoinSet::new();
            let mut owners = HashMap::with_capacity(wave.len());
            for (path, identity, status) in wave {
                let path = path.clone();
                let identity = *identity;
                let task = tasks
                    .spawn(async move { root_identity_matches(&path, identity, timeout).await });
                owners.insert(task.id(), status);
            }
            while let Some(result) = tasks.join_next_with_id().await {
                let failed = match result {
                    Ok((_, true)) => continue,
                    Ok((id, false)) => id,
                    Err(error) => {
                        error!(%error, "Root verification task failed");
                        error.id()
                    }
                };
                owners[&failed].invalidate();
            }
        }
        self.take_invalidated_roots()
    }

    fn library_roots_handle(
        &mut self,
        library_id: i64,
        desired_roots: &[PathBuf],
    ) -> Arc<Mutex<Vec<PathBuf>>> {
        let entry = self
            .library_roots
            .entry(library_id)
            .or_insert_with(|| Arc::new(Mutex::new(Vec::new())));
        *lock_unpoisoned(entry) = desired_roots.to_vec();
        Arc::clone(entry)
    }

    /// Retain only active watches whose root paths remain in `desired_roots`,
    /// keeping healthy unchanged watches alive without tearing them down.
    pub fn retain_library_roots(&mut self, library_id: i64, desired_roots: &[PathBuf]) {
        if desired_roots.is_empty() {
            self.stop_library_watchers(library_id);
            return;
        }
        let _ = self.library_roots_handle(library_id, desired_roots);
        if let Some(lib_watchers) = self.watchers.get_mut(&library_id) {
            lib_watchers.retain(|root, _| desired_roots.iter().any(|desired| desired == root));
            if lib_watchers.is_empty() {
                self.watchers.remove(&library_id);
            }
        }
    }

    pub fn is_root_watched(&self, library_id: i64, path: &Path) -> bool {
        self.watchers
            .get(&library_id)
            .and_then(|roots| roots.get(path))
            .is_some_and(|handle| !handle.status.invalid.load(Ordering::Acquire))
    }

    pub fn watched_roots(&self, library_id: i64) -> Vec<PathBuf> {
        let mut roots: Vec<PathBuf> = self
            .watchers
            .get(&library_id)
            .map(|map| {
                map.values()
                    .filter(|handle| !handle.status.invalid.load(Ordering::Acquire))
                    .map(|handle| handle.path.clone())
                    .collect()
            })
            .unwrap_or_default();
        roots.sort();
        roots
    }

    pub fn install_watched_root(&mut self, handle: WatchedRootHandle) {
        // A callback can fire during registration, before the manager owns
        // the handle. Re-arm a notification that may already have been drained.
        if handle.status.invalid.load(Ordering::Acquire) {
            self.invalidated.notify_one();
        }
        info!(
            "Watching library {} path: {}",
            handle.library_id,
            handle.path.display()
        );
        self.watchers
            .entry(handle.library_id)
            .or_default()
            .insert(handle.path.clone(), handle);
    }

    /// Start registering a single root on Tokio's blocking pool and return an
    /// owned `'static` future so callers can run multiple root registrations
    /// concurrently with bounded timeouts and cancellation without borrowing
    /// `self` across `.await`.
    pub fn start_watch_root(
        &mut self,
        library_id: i64,
        path: PathBuf,
        all_library_roots: &[PathBuf],
        cancelled: Arc<AtomicBool>,
    ) -> impl Future<Output = RootWatchOutcome> + Send + 'static {
        let roots = self.library_roots_handle(library_id, all_library_roots);
        let claim = self.in_flight_roots.try_claim((library_id, path.clone()));
        let tx = self.event_tx.clone();
        let overflowed_libraries = Arc::clone(&self.overflowed_libraries);
        let path_protection = self.path_protection.clone();
        let runtime = tokio::runtime::Handle::current();
        let status = Arc::new(RootStatus {
            invalid: AtomicBool::new(false),
            wake: self.invalidation_notifier(),
        });

        async move {
            let Some(inflight_guard) = claim else {
                return RootWatchOutcome::AlreadyInFlight;
            };
            let path_for_err = path.clone();
            match tokio::task::spawn_blocking(move || {
                let _inflight = inflight_guard;
                register_single_root_sync(WatchRootRegistration {
                    library_id,
                    path,
                    roots,
                    tx,
                    overflowed_libraries,
                    path_protection,
                    runtime,
                    cancelled,
                    status,
                })
            })
            .await
            {
                Ok(outcome) => outcome,
                Err(error) => RootWatchOutcome::Failed(FailedWatchRoot {
                    path: path_for_err,
                    kind: WatchFailureKind::Degraded,
                    reason: format!("Blocking native watcher setup panicked: {error}"),
                }),
            }
        }
    }

    /// Register a library's paths for native watching while keeping unchanged
    /// healthy watches alive and reporting both watched and failed roots.
    pub async fn watch_library_async(
        &mut self,
        library_id: i64,
        paths: Vec<PathBuf>,
    ) -> WatchRegistrationReport {
        let mut unique_paths = Vec::with_capacity(paths.len());
        for path in paths {
            if !unique_paths.contains(&path) {
                unique_paths.push(path);
            }
        }
        self.retain_library_roots(library_id, &unique_paths);
        if unique_paths.is_empty() {
            return WatchRegistrationReport::default();
        }
        let mut report = WatchRegistrationReport::default();
        for path in &unique_paths {
            if self.is_root_watched(library_id, path) {
                report.watched_roots.push(path.clone());
                continue;
            }
            let outcome = self
                .start_watch_root(
                    library_id,
                    path.clone(),
                    &unique_paths,
                    Arc::new(AtomicBool::new(false)),
                )
                .await;
            match outcome {
                RootWatchOutcome::Watched(handle) => {
                    report.watched_roots.push(handle.path.clone());
                    self.install_watched_root(handle);
                }
                RootWatchOutcome::Failed(failure) => {
                    log_watch_root_failure(library_id, &failure);
                    report.failed_roots.push(failure);
                }
                RootWatchOutcome::Cancelled | RootWatchOutcome::AlreadyInFlight => {
                    report.failed_roots.push(FailedWatchRoot {
                        path: path.clone(),
                        kind: WatchFailureKind::Transient,
                        reason: "Watcher registration already in flight or cancelled".into(),
                    });
                }
            }
        }
        report
    }

    /// Unregister a library's watcher.
    pub fn unwatch_library(&mut self, library_id: i64) {
        self.stop_library_watchers(library_id);
        info!("Stopped watching library {library_id}");
    }

    fn stop_library_watchers(&mut self, library_id: i64) {
        self.watchers.remove(&library_id);
        self.library_roots.remove(&library_id);
    }

    /// Trigger a manual refresh for a specific path.
    /// Used by `POST /Library/Media/Updated` and `POST /Library/Refresh`.
    pub async fn trigger_manual_refresh(
        &self,
        library_id: Option<i64>,
        path: PathBuf,
    ) -> Result<(), mpsc::error::SendError<WatcherEvent>> {
        let event = FsEvent {
            library_id,
            path,
            kind: FsEventKind::ManualRefresh,
        };
        self.event_tx.send(event.into()).await
    }
}

fn enqueue_event_with_overflow_refresh(
    tx: &mpsc::Sender<WatcherEvent>,
    overflowed_libraries: &Arc<Mutex<HashSet<i64>>>,
    runtime: &tokio::runtime::Handle,
    library_id: i64,
    event: WatcherEvent,
) {
    match tx.try_send(event) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Closed(_)) => {
            debug!(library_id = %library_id, "FS event channel closed");
        }
        Err(mpsc::error::TrySendError::Full(_)) => {
            if !lock_unpoisoned(overflowed_libraries).insert(library_id) {
                return;
            }
            let tx = tx.clone();
            let overflowed_libraries = Arc::clone(overflowed_libraries);
            runtime.spawn(async move {
                // The reservation owns this marker across re-registration.
                // Clear it before publishing so a later overflow can schedule
                // another scan as soon as the receiver sees this refresh.
                let permit = tx.reserve().await;
                lock_unpoisoned(&overflowed_libraries).remove(&library_id);
                if let Ok(permit) = permit {
                    permit.send(full_refresh_event(Some(library_id)).into());
                } else {
                    debug!(library_id = %library_id, "Cannot enqueue filesystem overflow refresh");
                }
            });
        }
    }
}

#[cfg(test)]
#[path = "backend_tests.rs"]
mod tests;
