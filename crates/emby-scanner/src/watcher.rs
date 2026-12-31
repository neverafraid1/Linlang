//! Filesystem watcher — detects media library changes in real time.
//!
//! Strategy:
//! - Uses the `notify` crate (inotify on Linux, FSEvents on macOS) for
//!   kernel-level native filesystem events.
//! - Network/remote filesystems without kernel event support rely on
//!   scheduled library scans or external push notifications (e.g., CloudDrive2
//!   or Webhook API) rather than full-tree directory polling.
//!
//! Events are debounced to avoid triggering multiple scans during
//! batch file operations (e.g., copying a large library).

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use emby_core::concurrency::{InflightClaimSet, lock_unpoisoned};
use emby_core::state::{
    DebouncedFsEvent, FsEvent, FsEventKind, PathProtectionHandle, PathProtectionRegistry,
};
use notify::{
    Event as NotifyEvent, EventKind, RecommendedWatcher, RecursiveMode, Watcher,
    event::{CreateKind, ModifyKind, RemoveKind, RenameMode},
};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tracing::{debug, error, info, warn};

const TEMP_DOWNLOAD_EXTENSIONS: &[&str] = &[
    "part",
    "!qb",
    "tmp",
    "crdownload",
    "aria2",
    "partial",
    "filepart",
    "download",
    "downloading",
    "opdownload",
    "!ut",
    "bc!",
    "ytdl",
];

/// Returns `true` if `path` has an explicit temporary download/transfer file
/// extension (case-insensitive). Extensionless directories and normal media or
/// sidecar paths always return `false`.
pub fn has_temp_download_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| {
            TEMP_DOWNLOAD_EXTENSIONS
                .iter()
                .any(|candidate| ext.eq_ignore_ascii_case(candidate))
        })
}

/// Keep native rename cookies private to the watcher and its debounce queue.
/// Other producers (CloudDrive2, API, automatic library refreshes) already send FsEvents.
#[derive(Debug)]
pub struct WatcherEvent {
    event: FsEvent,
    tracker: Option<usize>,
    is_directory: bool,
    is_rename_half: bool,
    /// Set by the native `notify` callback via a pure in-memory lookup so the
    /// callback thread never executes blocking file I/O; verified asynchronously
    /// in the debounce worker before inserting into `DebounceState`.
    verify_self_write: bool,
    protection: Option<PathProtectionHandle>,
}

impl From<FsEvent> for WatcherEvent {
    fn from(event: FsEvent) -> Self {
        Self {
            event,
            tracker: None,
            is_directory: false,
            is_rename_half: false,
            verify_self_write: false,
            protection: None,
        }
    }
}

/// Classification of a native filesystem watcher registration failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchFailureKind {
    /// Transient failure such as a mount/directory not ready yet (`NotFound`),
    /// temporary I/O error, or timeout. Eligible for bounded backoff retry.
    Transient,
    /// Resource-exhaustion or permission failure (`ENOSPC` / `MaxFilesWatch`,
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

/// Owned native watcher handle for a single registered library root.
pub struct WatchedRootHandle {
    library_id: i64,
    path: PathBuf,
    watcher: RecommendedWatcher,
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

/// Classify a filesystem I/O error encountered while setting up a native watcher.
pub fn classify_io_watch_error(error: &std::io::Error) -> WatchFailureKind {
    use std::io::ErrorKind;
    if matches!(
        error.kind(),
        ErrorKind::PermissionDenied | ErrorKind::StorageFull
    ) {
        return WatchFailureKind::Degraded;
    }
    #[cfg(unix)]
    if matches!(error.raw_os_error(), Some(28 | 24 | 23)) {
        // ENOSPC (28: inotify watch limit / disk full), EMFILE (24), ENFILE (23)
        return WatchFailureKind::Degraded;
    }
    WatchFailureKind::Transient
}

/// Classify a `notify::Error` into retryable transient vs non-retryable degraded.
pub fn classify_notify_error(error: &notify::Error) -> WatchFailureKind {
    match &error.kind {
        notify::ErrorKind::MaxFilesWatch | notify::ErrorKind::InvalidConfig(_) => {
            WatchFailureKind::Degraded
        }
        notify::ErrorKind::PathNotFound => WatchFailureKind::Transient,
        notify::ErrorKind::Io(io_err) => classify_io_watch_error(io_err),
        notify::ErrorKind::Generic(msg) => {
            let lower = msg.to_ascii_lowercase();
            if lower.contains("no space left")
                || lower.contains("too many open files")
                || lower.contains("max_user_watches")
                || lower.contains("max_user_instances")
                || lower.contains("permission denied")
            {
                WatchFailureKind::Degraded
            } else {
                WatchFailureKind::Transient
            }
        }
        _ => WatchFailureKind::Transient,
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
    } = reg;
    if cancelled.load(Ordering::Acquire) {
        return RootWatchOutcome::Cancelled;
    }
    match std::fs::metadata(&path) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => {
            return RootWatchOutcome::Failed(FailedWatchRoot {
                path,
                kind: WatchFailureKind::Transient,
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
    }
    if cancelled.load(Ordering::Acquire) {
        return RootWatchOutcome::Cancelled;
    }
    let mut watcher =
        match notify::recommended_watcher(move |res: notify::Result<NotifyEvent>| match res {
            Ok(event) => {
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
            Err(e) => {
                error!("FS watcher error for library {library_id}: {e}");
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
        watcher,
    })
}

/// Manages native filesystem watchers for all registered library paths.
pub struct FsWatcherManager {
    /// Sender for scan trigger events (consumed by the scanner)
    event_tx: mpsc::Sender<WatcherEvent>,
    /// Active native watchers: library_id → (root_path → watcher).
    /// Keeping one watcher per root lets partial failures retry independently
    /// without tearing down healthy sibling watches.
    watchers: HashMap<i64, HashMap<PathBuf, RecommendedWatcher>>,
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
            event_tx,
            watchers: HashMap::new(),
            library_roots: HashMap::new(),
            in_flight_roots: Arc::new(InflightClaimSet::new()),
            overflowed_libraries: Arc::new(Mutex::new(HashSet::new())),
            path_protection: Some(path_protection),
        }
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
            .is_some_and(|roots| roots.contains_key(path))
    }

    pub fn watched_roots(&self, library_id: i64) -> Vec<PathBuf> {
        let mut roots: Vec<PathBuf> = self
            .watchers
            .get(&library_id)
            .map(|map| map.keys().cloned().collect())
            .unwrap_or_default();
        roots.sort();
        roots
    }

    pub fn install_watched_root(&mut self, handle: WatchedRootHandle) {
        info!(
            "Watching library {} path: {}",
            handle.library_id,
            handle.path.display()
        );
        self.watchers
            .entry(handle.library_id)
            .or_default()
            .insert(handle.path, handle.watcher);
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
                })
            })
            .await
            {
                Ok(outcome) => outcome,
                Err(error) => RootWatchOutcome::Failed(FailedWatchRoot {
                    path: path_for_err,
                    kind: WatchFailureKind::Transient,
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
        if let Ok(mut overflowed_libraries) = self.overflowed_libraries.lock() {
            overflowed_libraries.remove(&library_id);
        }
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
            let should_schedule = overflowed_libraries
                .lock()
                .map(|mut libraries| libraries.insert(library_id))
                .unwrap_or(false);
            if !should_schedule {
                return;
            }
            let tx = tx.clone();
            let overflowed_libraries = Arc::clone(overflowed_libraries);
            runtime.spawn(async move {
                // This waits behind the existing bounded queue rather than
                // blocking a notify callback. Once accepted, the full scan
                // subsumes every event dropped during overflow.
                if tx
                    .send(full_refresh_event(Some(library_id)).into())
                    .await
                    .is_err()
                {
                    debug!(library_id = %library_id, "Cannot enqueue filesystem overflow refresh");
                }
                if let Ok(mut libraries) = overflowed_libraries.lock() {
                    libraries.remove(&library_id);
                }
            });
        }
    }
}

/// Pure in-memory check (zero syscalls) on the native `notify` callback thread.
fn is_self_write_candidate(path: &Path, kind: &FsEventKind) -> bool {
    matches!(kind, FsEventKind::Created | FsEventKind::Modified)
        && (crate::formats::is_nfo_file(path) || crate::formats::is_image_file(path))
        && crate::has_recent_linlang_self_write_candidate(path)
}

#[cfg(test)]
fn map_notify_event(library_id: i64, roots: &[PathBuf], event: NotifyEvent) -> Vec<WatcherEvent> {
    map_notify_event_with_protection(library_id, roots, event, None)
}

fn map_native_both_rename(
    library_id: i64,
    roots: &[PathBuf],
    from: &Path,
    to: &Path,
    path_protection: Option<&PathProtectionRegistry>,
) -> Option<WatcherEvent> {
    let local = |path: &Path| roots.iter().any(|root| path.starts_with(root));
    let from_is_temp = crate::is_linlang_atomic_temp_path(from);
    let to_is_temp = crate::is_linlang_atomic_temp_path(to);
    if from_is_temp && to_is_temp {
        return None;
    }
    let (path, kind, protection) = if from_is_temp {
        if !local(to) {
            return None;
        }
        (to, FsEventKind::Modified, None)
    } else if to_is_temp {
        if !local(from) {
            return None;
        }
        (from, FsEventKind::Deleted, None)
    } else {
        match (local(from), local(to)) {
            (true, true) => {
                let protection = path_protection.map(|reg| {
                    PathProtectionHandle::from(reg.protect_pair(
                        Some(library_id),
                        from.to_path_buf(),
                        to.to_path_buf(),
                    ))
                });
                (
                    to,
                    FsEventKind::Renamed {
                        from: from.to_path_buf(),
                    },
                    protection,
                )
            }
            (true, false) => (from, FsEventKind::Deleted, None),
            (false, true) => (to, FsEventKind::Created, None),
            (false, false) => return None,
        }
    };
    let verify_self_write = is_self_write_candidate(path, &kind);
    Some(WatcherEvent {
        event: FsEvent {
            library_id: Some(library_id),
            path: path.to_path_buf(),
            kind,
        },
        tracker: None,
        is_directory: false,
        is_rename_half: false,
        verify_self_write,
        protection,
    })
}

/// One native watcher covers all roots of a single library. A backend reporting
/// both endpoints across a boundary contributes only the locally owned half.
fn map_notify_event_with_protection(
    library_id: i64,
    roots: &[PathBuf],
    event: NotifyEvent,
    path_protection: Option<&PathProtectionRegistry>,
) -> Vec<WatcherEvent> {
    // Kernel queue overflow may have neither a path nor a useful event kind.
    // Use the same per-library debounce key as a raw channel overflow.
    if event.need_rescan() {
        return vec![full_refresh_event(Some(library_id)).into()];
    }
    let is_directory = matches!(
        event.kind,
        EventKind::Create(CreateKind::Folder) | EventKind::Remove(RemoveKind::Folder)
    );
    let (kind, tracker, is_rename_half) = match event.kind {
        EventKind::Modify(ModifyKind::Name(RenameMode::Both)) if event.paths.len() == 2 => {
            return map_native_both_rename(
                library_id,
                roots,
                &event.paths[0],
                &event.paths[1],
                path_protection,
            )
            .into_iter()
            .collect();
        }
        EventKind::Modify(ModifyKind::Name(RenameMode::From)) => {
            (FsEventKind::Deleted, event.tracker(), true)
        }
        EventKind::Modify(ModifyKind::Name(RenameMode::To)) => {
            (FsEventKind::Created, event.tracker(), true)
        }
        other => match map_event_kind(&other) {
            Some(kind) => (kind, None, false),
            None => return Vec::new(),
        },
    };
    event
        .paths
        .into_iter()
        .filter(|path| !crate::is_linlang_atomic_temp_path(path))
        .map(|path| {
            let verify_self_write = is_self_write_candidate(&path, &kind);
            let protection = if is_rename_half {
                path_protection.map(|reg| {
                    PathProtectionHandle::from(reg.protect_path(Some(library_id), path.clone()))
                })
            } else {
                None
            };
            WatcherEvent {
                event: FsEvent {
                    library_id: Some(library_id),
                    path,
                    kind: kind.clone(),
                },
                tracker,
                is_directory,
                is_rename_half,
                verify_self_write,
                protection,
            }
        })
        .collect()
}

/// Map notify event kinds to our internal FsEventKind.
fn map_event_kind(kind: &EventKind) -> Option<FsEventKind> {
    match kind {
        EventKind::Create(_) => Some(FsEventKind::Created),
        EventKind::Modify(_) => Some(FsEventKind::Modified),
        EventKind::Remove(_) => Some(FsEventKind::Deleted),
        // Reading or playing a media file must not trigger a library rescan.
        EventKind::Access(_) => None,
        _ => Some(FsEventKind::Modified),
    }
}

struct PendingStructural {
    event: FsEvent,
    // In A -> B -> C the catalog source is A, but the native Both echo
    // for the last leg still names B.
    via: Option<PathBuf>,
    tracker: Option<usize>,
    is_directory: bool,
    is_rename_half: bool,
    protection: Option<PathProtectionHandle>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ManualIntent {
    None,
    DirectoryRefresh,
    FullRefresh,
}

impl ManualIntent {
    fn from_kind(kind: &FsEventKind) -> Option<Self> {
        match kind {
            FsEventKind::ManualDirectoryRefresh => Some(Self::DirectoryRefresh),
            FsEventKind::ManualRefresh => Some(Self::FullRefresh),
            _ => None,
        }
    }

    fn upgrade(&mut self, incoming: Self) {
        match (*self, incoming) {
            (Self::FullRefresh, _) | (_, Self::FullRefresh) => *self = Self::FullRefresh,
            (Self::DirectoryRefresh, _) | (_, Self::DirectoryRefresh) => {
                *self = Self::DirectoryRefresh;
            }
            (Self::None, Self::None) => {}
        }
    }

    fn into_kind(self) -> Option<FsEventKind> {
        match self {
            Self::None => None,
            Self::DirectoryRefresh => Some(FsEventKind::ManualDirectoryRefresh),
            Self::FullRefresh => Some(FsEventKind::ManualRefresh),
        }
    }
}

struct PendingEntry {
    structural: Option<PendingStructural>,
    manual: ManualIntent,
    first_seen: Instant,
    due_at: Instant,
}

impl PendingEntry {
    fn new_manual(manual: ManualIntent, now: Instant, quiet: Duration) -> Self {
        Self {
            structural: None,
            manual,
            first_seen: now,
            due_at: now + quiet,
        }
    }

    fn new_structural(structural: PendingStructural, now: Instant, quiet: Duration) -> Self {
        Self {
            structural: Some(structural),
            manual: ManualIntent::None,
            first_seen: now,
            due_at: now + quiet,
        }
    }

    fn touch(&mut self, due_at: Instant, max_wait: Duration) {
        self.due_at = due_at.min(self.first_seen + max_wait);
    }

    fn merge_manual(&mut self, incoming: ManualIntent, due_at: Instant, max_wait: Duration) {
        self.touch(due_at, max_wait);
        self.manual.upgrade(incoming);
    }

    fn merge_structural(
        &mut self,
        key_path: &Path,
        incoming: PendingStructural,
        due_at: Instant,
        max_wait: Duration,
        registry: Option<&PathProtectionRegistry>,
    ) -> Option<DisplacedDelete> {
        self.touch(due_at, max_wait);
        match self.structural.as_mut() {
            Some(existing) => existing.merge(key_path, incoming, registry),
            None => {
                self.structural = Some(incoming);
                None
            }
        }
    }

    fn push_drained_into(
        self,
        library_id: Option<i64>,
        key_path: PathBuf,
        out: &mut Vec<PendingFsEvent>,
    ) {
        let manual_kind = self.manual.into_kind();
        if let Some(structural) = self.structural {
            let preserve_with_manual = matches!(
                structural.event.kind,
                FsEventKind::Deleted | FsEventKind::Renamed { .. }
            );
            if manual_kind.is_none() || preserve_with_manual {
                out.push(PendingFsEvent {
                    event: structural.event,
                    is_directory: structural.is_directory,
                    protection: structural.protection,
                });
            }
        }
        if let Some(kind) = manual_kind {
            out.push(PendingFsEvent {
                event: FsEvent {
                    library_id,
                    path: key_path,
                    kind,
                },
                is_directory: false,
                protection: None,
            });
        }
    }
}

struct PendingFsEvent {
    event: FsEvent,
    is_directory: bool,
    protection: Option<PathProtectionHandle>,
}

struct DisplacedDelete {
    path: PathBuf,
    tracker: Option<usize>,
    is_rename_half: bool,
    protection: Option<PathProtectionHandle>,
}

struct ConsumedSource {
    is_directory: bool,
    protection: Option<PathProtectionHandle>,
}

/// A half-rename is a normal pending create/delete with a cookie. Its lifetime
/// and memory budget are exactly those of the path it represents.
struct DebounceState {
    pending: HashMap<(Option<i64>, PathBuf), PendingEntry>,
    overflowed: HashMap<Option<i64>, (Instant, Instant)>,
    path_protection: Option<PathProtectionRegistry>,
    quiet: Duration,
    max_wait: Duration,
    limit: usize,
}

impl DebounceState {
    fn new(
        quiet: Duration,
        max_wait: Duration,
        limit: usize,
        path_protection: Option<PathProtectionRegistry>,
    ) -> Self {
        let quiet = quiet.max(Duration::from_millis(1));
        Self {
            pending: HashMap::new(),
            overflowed: HashMap::new(),
            path_protection,
            quiet,
            max_wait: max_wait.max(quiet),
            limit: limit.max(1),
        }
    }

    fn protect_pending_paths(
        &self,
        library_id: Option<i64>,
        event: &FsEvent,
        via: Option<&Path>,
        is_rename_half: bool,
    ) -> Option<PathProtectionHandle> {
        let registry = self.path_protection.as_ref()?;
        match &event.kind {
            FsEventKind::Renamed { from } => {
                let mut sources = Vec::with_capacity(2);
                sources.push(from.clone());
                if let Some(via_path) = via {
                    sources.push(via_path.to_path_buf());
                }
                Some(PathProtectionHandle::from(registry.protect_rename(
                    library_id,
                    sources,
                    [event.path.clone()],
                )))
            }
            FsEventKind::Deleted if is_rename_half => Some(PathProtectionHandle::from(
                registry.protect_rename(library_id, [event.path.clone()], std::iter::empty()),
            )),
            FsEventKind::Created if is_rename_half => Some(PathProtectionHandle::from(
                registry.protect_rename(library_id, std::iter::empty(), [event.path.clone()]),
            )),
            _ => None,
        }
    }

    fn paired_rename(&self, incoming: &WatcherEvent, now: Instant) -> Option<FsEvent> {
        let tracker = incoming.tracker?;
        let event = &incoming.event;
        let library_id = event.library_id;
        self.pending.iter().find_map(|((_, path), entry)| {
            if entry.due_at <= now {
                return None;
            }
            let other = entry.structural.as_ref()?;
            if other.event.library_id != library_id || other.tracker != Some(tracker) {
                return None;
            }
            let (from, to) = match (&other.event.kind, &event.kind) {
                (FsEventKind::Deleted, FsEventKind::Created) => (path, &event.path),
                (FsEventKind::Created | FsEventKind::Renamed { .. }, FsEventKind::Deleted) => {
                    (&event.path, path)
                }
                _ => return None,
            };
            Some(FsEvent {
                library_id,
                path: to.clone(),
                kind: FsEventKind::Renamed { from: from.clone() },
            })
        })
    }

    fn is_rename_echo(&self, event: &FsEvent) -> bool {
        // A missing source reported as Modified is also treated as a deletion
        // by the scanner. Never dispatch either echo ahead of the migration.
        matches!(event.kind, FsEventKind::Deleted | FsEventKind::Modified)
            && self.pending.values().any(|entry| {
                entry.structural.as_ref().is_some_and(|pending| {
                    pending.event.library_id == event.library_id
                        && matches!(
                            &pending.event.kind,
                            FsEventKind::Renamed { from }
                                if from == &event.path || pending.via.as_ref() == Some(&event.path)
                        )
                })
            })
    }

    fn push(&mut self, incoming: WatcherEvent, now: Instant) {
        let library_id = incoming.event.library_id;
        if let Some((first_seen, due)) = self.overflowed.get_mut(&library_id) {
            *due = (now + self.quiet).min(*first_seen + self.max_wait);
            return;
        }
        if let Some(manual_intent) = ManualIntent::from_kind(&incoming.event.kind) {
            let key = (library_id, incoming.event.path);
            let due_at = now + self.quiet;
            if let Some(existing) = self.pending.get_mut(&key) {
                existing.merge_manual(manual_intent, due_at, self.max_wait);
            } else {
                self.insert_bounded(
                    key,
                    PendingEntry::new_manual(manual_intent, now, self.quiet),
                    now,
                );
            }
            return;
        }
        if self.is_rename_echo(&incoming.event) {
            return;
        }
        let paired = self.paired_rename(&incoming, now);
        let was_paired = paired.is_some();
        let incoming_guard = incoming.protection.clone();
        let incoming_is_directory = incoming.is_directory;
        let mut change = match paired {
            Some(paired_event) => WatcherEvent {
                event: paired_event,
                tracker: None,
                is_directory: incoming_is_directory,
                is_rename_half: false,
                verify_self_write: false,
                protection: None,
            },
            None => incoming,
        };
        let mut source_guard = None;
        let mut source_is_directory = false;
        let via = if let FsEventKind::Renamed { from } = &mut change.event.kind {
            let reported = from.clone();
            if let Some(consumed) = self.consume_source(library_id, from) {
                source_guard = consumed.protection;
                source_is_directory = consumed.is_directory;
            }
            (*from != reported).then_some(reported)
        } else {
            None
        };
        let protection = if was_paired || via.is_some() || change.protection.is_none() {
            self.protect_pending_paths(
                library_id,
                &change.event,
                via.as_deref(),
                change.is_rename_half,
            )
            .or(change.protection)
        } else {
            change.protection
        };
        // Release prior half-event / chain guards only after the combined guard
        // is active in the registry so concurrent scans never observe a gap.
        drop(source_guard);
        drop(incoming_guard);

        let key = (library_id, change.event.path.clone());
        let structural = PendingStructural {
            event: change.event,
            via,
            tracker: change.tracker,
            is_directory: change.is_directory || source_is_directory,
            is_rename_half: change.is_rename_half,
            protection,
        };
        let due_at = now + self.quiet;
        if let Some(previous) = self.pending.get_mut(&key) {
            if let Some(displaced) = previous.merge_structural(
                &key.1,
                structural,
                due_at,
                self.max_wait,
                self.path_protection.as_ref(),
            ) {
                self.relocate_displaced_delete(library_id, displaced, now);
            }
            return;
        }
        self.insert_bounded(
            key,
            PendingEntry::new_structural(structural, now, self.quiet),
            now,
        );
    }

    fn relocate_displaced_delete(
        &mut self,
        library_id: Option<i64>,
        displaced: DisplacedDelete,
        now: Instant,
    ) {
        let deleted = FsEvent {
            library_id,
            path: displaced.path,
            kind: FsEventKind::Deleted,
        };
        if self.is_rename_echo(&deleted) {
            return;
        }
        let key = (library_id, deleted.path.clone());
        let needs_protection = self
            .pending
            .get(&key)
            .is_none_or(|existing| existing.structural.is_none());
        let protection = if needs_protection {
            displaced.protection.or_else(|| {
                self.protect_pending_paths(library_id, &deleted, None, displaced.is_rename_half)
            })
        } else {
            displaced.protection
        };
        if let Some(existing) = self.pending.get_mut(&key) {
            match existing.structural.as_mut() {
                Some(structural) => {
                    // Never overwrite a newer live structural event (Created/Modified/Renamed)
                    // already recorded at the original path `A` with an older displaced Deleted(A).
                    if matches!(structural.event.kind, FsEventKind::Deleted) {
                        structural.tracker = structural.tracker.or(displaced.tracker);
                        structural.is_rename_half |= displaced.is_rename_half;
                        if structural.protection.is_none() {
                            structural.protection = protection;
                        }
                    }
                }
                None => {
                    existing.structural = Some(PendingStructural {
                        event: deleted,
                        via: None,
                        tracker: displaced.tracker,
                        is_directory: false,
                        is_rename_half: displaced.is_rename_half,
                        protection,
                    });
                    existing.touch(now + self.quiet, self.max_wait);
                }
            }
            return;
        }
        let entry = PendingEntry::new_structural(
            PendingStructural {
                event: deleted,
                via: None,
                tracker: displaced.tracker,
                is_directory: false,
                is_rename_half: displaced.is_rename_half,
                protection,
            },
            now,
            self.quiet,
        );
        self.insert_bounded(key, entry, now);
    }

    fn insert_bounded(&mut self, key: (Option<i64>, PathBuf), entry: PendingEntry, now: Instant) {
        let library_id = key.0;
        // A burst may exceed the raw queue size even when it drains promptly.
        // Collapse the noisiest library currently occupying `pending` to one
        // bounded full refresh so an innocent sibling library is never penalized.
        if self.pending.len() >= self.limit {
            let mut counts_by_lib = HashMap::<Option<i64>, (usize, Instant)>::new();
            for ((id, _), item) in &self.pending {
                counts_by_lib
                    .entry(*id)
                    .and_modify(|(count, earliest)| {
                        *count += 1;
                        if item.first_seen < *earliest {
                            *earliest = item.first_seen;
                        }
                    })
                    .or_insert((1, item.first_seen));
            }
            let (victim_lib_id, victim_first_seen) = counts_by_lib
                .into_iter()
                .max_by_key(|(id, (count, _))| (*count, *id == library_id))
                .map_or((library_id, now), |(id, (_, earliest))| (id, earliest));
            self.pending.retain(|(id, _), _| *id != victim_lib_id);
            let victim_due = (now + self.quiet).min(victim_first_seen + self.max_wait);
            self.overflowed
                .insert(victim_lib_id, (victim_first_seen, victim_due));
            if victim_lib_id == library_id {
                return;
            }
        }
        self.pending.insert(key, entry);
    }

    fn consume_source(
        &mut self,
        library_id: Option<i64>,
        from: &mut PathBuf,
    ) -> Option<ConsumedSource> {
        let key = (library_id, from.clone());
        let (source, remove_entry) = {
            let entry = self.pending.get_mut(&key)?;
            let source = entry.structural.take();
            let remove_entry = entry.manual == ManualIntent::None;
            (source, remove_entry)
        };
        if remove_entry {
            self.pending.remove(&key);
        }
        let source = source?;
        match source.event.kind {
            // Multiple moves in one quiet period still refer to the first row.
            FsEventKind::Renamed { from: original } => {
                *from = original;
                Some(ConsumedSource {
                    is_directory: source.is_directory,
                    protection: source.protection,
                })
            }
            FsEventKind::Deleted => {
                *from = source.event.path;
                Some(ConsumedSource {
                    is_directory: source.is_directory,
                    protection: source.protection,
                })
            }
            _ => Some(ConsumedSource {
                is_directory: source.is_directory,
                protection: source.protection,
            }),
        }
    }

    fn next_due(&self) -> Option<Instant> {
        self.pending
            .values()
            .map(|p| p.due_at)
            .chain(self.overflowed.values().map(|(_, due)| *due))
            .min()
    }

    fn drain_due_pending(&mut self, now: Option<Instant>) -> Vec<PendingFsEvent> {
        let mut drained = Vec::new();
        for ((library_id, key_path), entry) in self
            .pending
            .extract_if(|_, p| now.is_none_or(|t| p.due_at <= t))
        {
            entry.push_drained_into(library_id, key_path, &mut drained);
        }
        drained.extend(
            self.overflowed
                .extract_if(|_, (_, due)| now.is_none_or(|t| *due <= t))
                .map(|(id, _)| PendingFsEvent {
                    event: full_refresh_event(id),
                    is_directory: false,
                    protection: None,
                }),
        );
        drained
    }

    #[cfg(test)]
    fn drain_due(&mut self, now: Option<Instant>) -> Vec<FsEvent> {
        self.drain_due_protected(now)
            .into_iter()
            .map(|debounced| debounced.event)
            .collect()
    }

    #[cfg(test)]
    fn drain_due_protected(&mut self, now: Option<Instant>) -> Vec<DebouncedFsEvent> {
        let mut events: Vec<DebouncedFsEvent> = self
            .drain_due_pending(now)
            .into_iter()
            .filter_map(|pending| filter_pending_event(pending, false, false))
            .collect();
        events.sort_by_key(|debounced| flush_priority(&debounced.event.kind));
        events
    }
}

impl PendingStructural {
    fn merge(
        &mut self,
        key_path: &Path,
        mut incoming: Self,
        registry: Option<&PathProtectionRegistry>,
    ) -> Option<DisplacedDelete> {
        let mut displaced = None;
        // Keep the strongest event and its cookie through writes to the same
        // destination. Inotify may deliver Both before or after its two halves.
        match (&self.event.kind, &incoming.event.kind) {
            (FsEventKind::Renamed { .. }, FsEventKind::Modified) => return None,
            (FsEventKind::Renamed { .. }, FsEventKind::Created) => {
                // A second move may report To before From.
                self.tracker = incoming.tracker.or(self.tracker);
                self.is_rename_half |= incoming.is_rename_half;
                self.is_directory |= incoming.is_directory;
                return None;
            }
            (FsEventKind::Renamed { from }, FsEventKind::Renamed { from: next }) => {
                if from == next || self.via.as_ref() == Some(next) {
                    return None;
                }
                // A -> B, C -> B leaves C at B and removes A.
                displaced = Some(DisplacedDelete {
                    path: from.clone(),
                    tracker: None,
                    is_rename_half: false,
                    protection: None,
                });
            }
            (FsEventKind::Renamed { from }, FsEventKind::Deleted) => {
                // A -> B followed by From(B) or Delete(B) still refers to the
                // catalog at A. Keep B as the pending key for matching the next move.
                let origin = from.clone();
                incoming.event.path = origin.clone();
                if let Some(reg) =
                    registry.filter(|_| incoming.is_rename_half || incoming.tracker.is_some())
                {
                    incoming.protection = Some(PathProtectionHandle::from(reg.protect_pair(
                        incoming.event.library_id,
                        origin,
                        key_path.to_path_buf(),
                    )));
                } else if !incoming.is_rename_half && incoming.tracker.is_none() {
                    incoming.protection = self.protection.clone();
                }
            }
            (FsEventKind::Deleted, FsEventKind::Deleted) => {
                // Preserve displaced catalog source (A -> B + Delete(B) + Delete(B)/From(B))
                // and retain or upgrade any rename tracker cookie.
                self.tracker = incoming.tracker.or(self.tracker);
                self.is_rename_half |= incoming.is_rename_half;
                self.is_directory |= incoming.is_directory;
                if incoming.protection.is_some() && self.protection.is_none() {
                    self.protection = incoming.protection;
                }
                return None;
            }
            (_, FsEventKind::Modified) if self.tracker.is_some() => return None,
            (FsEventKind::Created, FsEventKind::Created)
                if self.tracker.is_some() && incoming.tracker.is_none() =>
            {
                self.is_directory |= incoming.is_directory;
                return None;
            }
            (FsEventKind::Deleted, _) if self.event.path != key_path => {
                // Key B currently holds Deleted(A) from Rename(A -> B) + Delete(B).
                // Relocate Deleted(A) back to key A so a subsequent event for B
                // never clobbers the pending deletion of A (preserving any tracker
                // cookie so an in-flight A -> B -> C chain still pairs).
                displaced = Some(DisplacedDelete {
                    path: self.event.path.clone(),
                    tracker: self.tracker,
                    is_rename_half: self.is_rename_half,
                    protection: self.protection.clone(),
                });
            }
            _ => {}
        }
        let preserve_dir = self.is_directory
            && self.event.path == incoming.event.path
            && matches!(incoming.event.kind, FsEventKind::Modified);
        self.event = incoming.event;
        self.via = incoming.via;
        self.tracker = incoming.tracker;
        self.is_directory = incoming.is_directory || preserve_dir;
        self.is_rename_half = incoming.is_rename_half;
        self.protection = incoming.protection;
        displaced
    }
}

fn filter_pending_event(
    pending: PendingFsEvent,
    target_exists_as_dir: bool,
    from_exists_as_dir: bool,
) -> Option<DebouncedFsEvent> {
    let PendingFsEvent {
        event,
        is_directory,
        protection,
    } = pending;
    let target_is_dir = is_directory || target_exists_as_dir;
    match event.kind {
        FsEventKind::ManualRefresh | FsEventKind::ManualDirectoryRefresh => {
            Some(DebouncedFsEvent {
                event,
                protection: None,
            })
        }
        FsEventKind::Renamed { from } => {
            let from_is_temp =
                !from_exists_as_dir && !target_is_dir && has_temp_download_extension(&from);
            let to_is_temp = !target_is_dir && has_temp_download_extension(&event.path);
            if from == event.path {
                return (!to_is_temp).then_some(DebouncedFsEvent {
                    event: FsEvent {
                        library_id: event.library_id,
                        path: event.path,
                        kind: FsEventKind::Modified,
                    },
                    protection: None,
                });
            }
            match (from_is_temp, to_is_temp) {
                (true, true) => None,
                (true, false) => Some(DebouncedFsEvent {
                    event: FsEvent {
                        library_id: event.library_id,
                        path: event.path,
                        kind: FsEventKind::Created,
                    },
                    protection: None,
                }),
                (false, true) => Some(DebouncedFsEvent {
                    event: FsEvent {
                        library_id: event.library_id,
                        path: from,
                        kind: FsEventKind::Deleted,
                    },
                    protection: None,
                }),
                (false, false) => Some(DebouncedFsEvent {
                    event: FsEvent {
                        library_id: event.library_id,
                        path: event.path,
                        kind: FsEventKind::Renamed { from },
                    },
                    protection,
                }),
            }
        }
        FsEventKind::Created | FsEventKind::Modified | FsEventKind::Deleted => {
            if !target_is_dir && has_temp_download_extension(&event.path) {
                None
            } else {
                Some(DebouncedFsEvent {
                    event,
                    protection: None,
                })
            }
        }
    }
}

async fn probe_is_existing_dir(path: &Path) -> bool {
    match tokio::time::timeout(
        Duration::from_millis(500),
        tokio::fs::symlink_metadata(path),
    )
    .await
    {
        Ok(Ok(meta)) => meta.is_dir(),
        _ => false,
    }
}

async fn filter_drained_events(drained: Vec<PendingFsEvent>) -> Vec<DebouncedFsEvent> {
    let mut events = Vec::with_capacity(drained.len());
    for pending in drained {
        let check_target_dir = !pending.is_directory
            && !matches!(
                pending.event.kind,
                FsEventKind::ManualRefresh | FsEventKind::ManualDirectoryRefresh
            )
            && (has_temp_download_extension(&pending.event.path)
                || matches!(
                    &pending.event.kind,
                    FsEventKind::Renamed { from } if has_temp_download_extension(from)
                ));
        let target_exists_as_dir =
            check_target_dir && probe_is_existing_dir(&pending.event.path).await;
        let from_exists_as_dir = match &pending.event.kind {
            FsEventKind::Renamed { from }
                if !pending.is_directory && has_temp_download_extension(from) =>
            {
                probe_is_existing_dir(from).await
            }
            _ => false,
        };
        if let Some(filtered) =
            filter_pending_event(pending, target_exists_as_dir, from_exists_as_dir)
        {
            events.push(filtered);
        }
    }
    events.sort_by_key(|debounced| flush_priority(&debounced.event.kind));
    events
}

/// Merge native and translated events in one bounded debounce window so
/// both inputs share the same per-library path ordering.
pub async fn run_debounce_loop(
    raw_rx: mpsc::Receiver<FsEvent>,
    watcher_rx: mpsc::Receiver<WatcherEvent>,
    debounced_tx: mpsc::Sender<FsEvent>,
    debounce_duration: Duration,
    max_pending_events: usize,
) {
    run_debounce_loop_until(
        raw_rx,
        watcher_rx,
        debounced_tx,
        debounce_duration,
        debounce_duration.saturating_mul(4),
        max_pending_events,
        std::future::pending(),
    )
    .await;
}

pub async fn run_debounce_loop_until(
    raw_rx: mpsc::Receiver<FsEvent>,
    watcher_rx: mpsc::Receiver<WatcherEvent>,
    debounced_tx: mpsc::Sender<FsEvent>,
    debounce_duration: Duration,
    max_wait: Duration,
    max_pending_events: usize,
    shutdown: impl Future<Output = ()>,
) {
    run_debounce_loop_core(
        raw_rx,
        watcher_rx,
        debounce_duration,
        max_wait,
        max_pending_events,
        None,
        shutdown,
        |events| flush_fs_events(&debounced_tx, events),
    )
    .await;
}

/// Debounce loop wired to a shared [`PathProtectionRegistry`] that registers
/// early RAII rename protection during pairing and transfers guard ownership
/// onto emitted [`DebouncedFsEvent`]s.
#[allow(clippy::too_many_arguments)]
pub async fn run_debounce_loop_with_protection(
    raw_rx: mpsc::Receiver<FsEvent>,
    watcher_rx: mpsc::Receiver<WatcherEvent>,
    debounced_tx: mpsc::Sender<DebouncedFsEvent>,
    debounce_duration: Duration,
    max_wait: Duration,
    max_pending_events: usize,
    path_protection: PathProtectionRegistry,
    shutdown: impl Future<Output = ()>,
) {
    run_debounce_loop_core(
        raw_rx,
        watcher_rx,
        debounce_duration,
        max_wait,
        max_pending_events,
        Some(path_protection),
        shutdown,
        |events| flush_debounced_events(&debounced_tx, events),
    )
    .await;
}

async fn should_drop_self_write(event: &WatcherEvent, state: &DebounceState, now: Instant) -> bool {
    if !event.verify_self_write || state.paired_rename(event, now).is_some() {
        return false;
    }
    crate::was_recently_written_by_linlang(&event.event.path).await
}

#[allow(clippy::too_many_arguments)]
async fn run_debounce_loop_core<Flush, FlushFut>(
    mut raw_rx: mpsc::Receiver<FsEvent>,
    mut watcher_rx: mpsc::Receiver<WatcherEvent>,
    debounce_duration: Duration,
    max_wait: Duration,
    max_pending_events: usize,
    path_protection: Option<PathProtectionRegistry>,
    shutdown: impl Future<Output = ()>,
    mut flush: Flush,
) where
    Flush: FnMut(Vec<DebouncedFsEvent>) -> FlushFut,
    FlushFut: Future<Output = bool>,
{
    tokio::pin!(shutdown);
    let mut closing = false;
    let mut state = DebounceState::new(
        debounce_duration,
        max_wait,
        max_pending_events,
        path_protection,
    );
    let mut raw_open = true;
    let mut watcher_open = true;
    while raw_open || watcher_open {
        let due = state.next_due();
        tokio::select! {
            _ = &mut shutdown, if !closing => {
                closing = true;
                raw_rx.close();
                watcher_rx.close();
            }
            event = raw_rx.recv(), if raw_open => match event {
                Some(event) => state.push(event.into(), Instant::now()),
                None => raw_open = false,
            },
            event = watcher_rx.recv(), if watcher_open => match event {
                Some(event) => {
                    let now = Instant::now();
                    if !should_drop_self_write(&event, &state, now).await {
                        state.push(event, Instant::now());
                    }
                }
                None => watcher_open = false,
            },
            _ = async {
                if let Some(deadline) = due {
                    tokio::time::sleep_until(deadline).await;
                }
            }, if due.is_some() => {
                let events = filter_drained_events(state.drain_due_pending(Some(Instant::now()))).await;
                if !flush(events).await {
                    return;
                }
            }
        }
    }
    let events = filter_drained_events(state.drain_due_pending(None)).await;
    flush(events).await;
}

async fn flush_fs_events(tx: &mpsc::Sender<FsEvent>, events: Vec<DebouncedFsEvent>) -> bool {
    for debounced in events {
        if tx.send(debounced.event).await.is_err() {
            return false;
        }
    }
    true
}

async fn flush_debounced_events(
    tx: &mpsc::Sender<DebouncedFsEvent>,
    events: Vec<DebouncedFsEvent>,
) -> bool {
    for debounced in events {
        if tx.send(debounced).await.is_err() {
            return false;
        }
    }
    true
}

fn flush_priority(kind: &FsEventKind) -> u8 {
    match kind {
        FsEventKind::Deleted => 0,
        FsEventKind::Renamed { .. } => 1,
        FsEventKind::Created | FsEventKind::Modified => 2,
        FsEventKind::ManualDirectoryRefresh => 3,
        FsEventKind::ManualRefresh => 4,
    }
}

fn full_refresh_event(library_id: Option<i64>) -> FsEvent {
    FsEvent {
        library_id,
        path: PathBuf::from("/"),
        kind: FsEventKind::ManualRefresh,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn access_events_do_not_schedule_scans() {
        assert!(map_event_kind(&EventKind::Access(notify::event::AccessKind::Any)).is_none());
    }

    const OLD: &str = "/media/one/old.mkv";
    const NEW: &str = "/media/two/new.mkv";
    const QUIET: Duration = Duration::from_secs(1);

    fn native_move(mode: RenameMode, paths: &[&str], tracker: usize) -> NotifyEvent {
        let event =
            NotifyEvent::new(EventKind::Modify(ModifyKind::Name(mode))).set_tracker(tracker);
        paths
            .iter()
            .fold(event, |event, path| event.add_path(PathBuf::from(*path)))
    }

    fn native_burst(events: impl IntoIterator<Item = NotifyEvent>) -> Vec<FsEvent> {
        let now = Instant::now();
        let mut state = DebounceState::new(QUIET, QUIET * 4, 16, None);
        let roots = [PathBuf::from("/media/one"), PathBuf::from("/media/two")];
        for event in events {
            for change in map_notify_event(10, &roots, event) {
                state.push(change, now);
            }
        }
        assert!(state.drain_due(Some(now)).is_empty());
        state.drain_due(Some(now + QUIET))
    }

    #[test]
    fn native_rescan_flags_coalesce_even_without_paths() {
        let overflow = NotifyEvent::new(EventKind::Other).set_flag(notify::event::Flag::Rescan);
        let events = native_burst([overflow.clone(), overflow.add_path(PathBuf::from(OLD))]);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].library_id, Some(10));
        assert!(matches!(events[0].kind, FsEventKind::ManualRefresh));
    }

    fn assert_one_rename(events: &[FsEvent]) {
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].library_id, Some(10));
        assert_eq!(events[0].path, Path::new(NEW));
        assert!(matches!(
            &events[0].kind,
            FsEventKind::Renamed { from } if from == Path::new(OLD)
        ));
    }

    #[test]
    fn native_both_suppresses_duplicate_from_and_to_in_either_order() {
        let from = native_move(RenameMode::From, &[OLD], 7);
        let to = native_move(RenameMode::To, &[NEW], 7);
        let both = native_move(RenameMode::Both, &[OLD, NEW], 7);
        assert_one_rename(&native_burst([both.clone()]));
        assert_one_rename(&native_burst([from.clone(), to.clone(), both.clone()]));
        assert_one_rename(&native_burst([both.clone(), from.clone(), to.clone()]));
        assert_one_rename(&native_burst([from, both, to]));
    }

    #[test]
    fn native_second_rename_onto_same_destination_retires_first_source() {
        let other = "/media/one/other.mkv";
        let first = native_move(RenameMode::Both, &[OLD, NEW], 7);
        let second = native_move(RenameMode::Both, &[other, NEW], 8);
        let from = native_move(RenameMode::From, &[other], 8);
        let to = native_move(RenameMode::To, &[NEW], 8);
        for events in [
            native_burst([first.clone(), second]),
            native_burst([first.clone(), from.clone(), to.clone()]),
            native_burst([first, to, from]),
        ] {
            assert_eq!(events.len(), 2, "{events:?}");
            assert_eq!(events[0].path, Path::new(OLD));
            assert!(matches!(events[0].kind, FsEventKind::Deleted));
            assert_eq!(events[1].path, Path::new(NEW));
            assert!(matches!(
                &events[1].kind,
                FsEventKind::Renamed { from } if from == Path::new(other)
            ));
        }
    }

    #[test]
    fn native_both_consumes_untracked_source_and_destination_echoes() {
        let removed = NotifyEvent::new(EventKind::Remove(notify::event::RemoveKind::Any))
            .add_path(PathBuf::from(OLD));
        let created = NotifyEvent::new(EventKind::Create(notify::event::CreateKind::Any))
            .add_path(PathBuf::from(NEW));
        let both = native_move(RenameMode::Both, &[OLD, NEW], 5);
        assert_one_rename(&native_burst([
            removed.clone(),
            created.clone(),
            both.clone(),
        ]));
        assert_one_rename(&native_burst([both, created, removed]));
    }

    #[test]
    fn native_matching_tracker_pairs_halves_in_either_order() {
        let from = native_move(RenameMode::From, &[OLD], 19);
        let to = native_move(RenameMode::To, &[NEW], 19);
        assert_one_rename(&native_burst([from.clone(), to.clone()]));
        assert_one_rename(&native_burst([to, from]));
    }

    #[test]
    fn native_unpaired_halves_expire_as_delete_and_create() {
        let events = native_burst([
            native_move(RenameMode::From, &[OLD], 1),
            native_move(RenameMode::To, &[NEW], 2),
        ]);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].path, Path::new(OLD));
        assert!(matches!(events[0].kind, FsEventKind::Deleted));
        assert_eq!(events[1].path, Path::new(NEW));
        assert!(matches!(events[1].kind, FsEventKind::Created));
    }

    #[test]
    fn native_moves_across_libraries_split_even_with_the_same_cookie() {
        let now = Instant::now();
        let both = native_move(RenameMode::Both, &[OLD, NEW], 42);
        for (source, target) in [
            (both.clone(), both),
            (
                native_move(RenameMode::From, &[OLD], 42),
                native_move(RenameMode::To, &[NEW], 42),
            ),
        ] {
            let mut state = DebounceState::new(QUIET, QUIET * 4, 16, None);
            for change in map_notify_event(10, &[PathBuf::from("/media/one")], source)
                .into_iter()
                .chain(map_notify_event(20, &[PathBuf::from("/media/two")], target))
            {
                state.push(change, now);
            }
            let events = state.drain_due(Some(now + QUIET));
            assert_eq!(events.len(), 2);
            assert_eq!(events[0].library_id, Some(10));
            assert_eq!(events[0].path, Path::new(OLD));
            assert!(matches!(events[0].kind, FsEventKind::Deleted));
            assert_eq!(events[1].library_id, Some(20));
            assert_eq!(events[1].path, Path::new(NEW));
            assert!(matches!(events[1].kind, FsEventKind::Created));
        }
    }

    #[test]
    fn native_rename_chain_keeps_original_catalog_path() {
        let middle = "/media/one/middle.mkv";
        assert_one_rename(&native_burst([
            native_move(RenameMode::Both, &[OLD, middle], 7),
            native_move(RenameMode::From, &[middle], 8),
            native_move(RenameMode::To, &[NEW], 8),
            native_move(RenameMode::Both, &[middle, NEW], 8),
        ]));
    }

    fn closed_watcher_rx() -> mpsc::Receiver<WatcherEvent> {
        let (_tx, rx) = mpsc::channel(1);
        rx
    }

    #[tokio::test]
    async fn debounce_flushes_pending_event_when_input_closes() {
        let (raw_tx, raw_rx) = mpsc::channel(2);
        let (debounced_tx, mut debounced_rx) = mpsc::channel(2);
        let library_id = 10_i64;
        raw_tx
            .send(FsEvent {
                library_id: Some(library_id),
                path: PathBuf::from("/media/movie.mkv"),
                kind: FsEventKind::Created,
            })
            .await
            .unwrap();
        drop(raw_tx);

        run_debounce_loop(
            raw_rx,
            closed_watcher_rx(),
            debounced_tx,
            Duration::from_secs(60),
            2,
        )
        .await;
        let event = debounced_rx.recv().await.unwrap();
        assert_eq!(event.library_id, Some(library_id));
        assert_eq!(event.path, PathBuf::from("/media/movie.mkv"));
        assert!(debounced_rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn shutdown_drains_both_inputs_even_with_live_senders() {
        let (raw_tx, raw_rx) = mpsc::channel(2);
        let (native_tx, native_rx) = mpsc::channel(2);
        let (tx, mut rx) = mpsc::channel(2);
        let event = |id| FsEvent {
            library_id: Some(id),
            path: PathBuf::from("/media/movie.mkv"),
            kind: FsEventKind::Created,
        };
        raw_tx.send(event(1)).await.unwrap();
        native_tx.send(WatcherEvent::from(event(2))).await.unwrap();
        run_debounce_loop_until(
            raw_rx,
            native_rx,
            tx,
            Duration::from_secs(30),
            Duration::from_secs(120),
            2,
            std::future::ready(()),
        )
        .await;
        assert!(raw_tx.is_closed() && native_tx.is_closed());
        let mut ids = Vec::new();
        while let Some(event) = rx.recv().await {
            ids.push(event.library_id);
        }
        ids.sort_unstable();
        assert_eq!(ids, vec![Some(1), Some(2)]);
    }

    #[tokio::test]
    async fn debounce_waits_for_the_latest_event_for_a_path() {
        let (raw_tx, raw_rx) = mpsc::channel(4);
        let (debounced_tx, mut debounced_rx) = mpsc::channel(4);
        let task = tokio::spawn(run_debounce_loop(
            raw_rx,
            closed_watcher_rx(),
            debounced_tx,
            Duration::from_millis(80),
            4,
        ));
        let path = PathBuf::from("/media/movie.mkv");

        raw_tx
            .send(FsEvent {
                library_id: None,
                path: path.clone(),
                kind: FsEventKind::Created,
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        raw_tx
            .send(FsEvent {
                library_id: None,
                path: path.clone(),
                kind: FsEventKind::Modified,
            })
            .await
            .unwrap();

        assert!(
            tokio::time::timeout(Duration::from_millis(50), debounced_rx.recv())
                .await
                .is_err()
        );
        let event = tokio::time::timeout(Duration::from_millis(100), debounced_rx.recv())
            .await
            .expect("the quiet period should eventually elapse")
            .expect("the debounced event should be delivered");
        assert_eq!(event.path, path);
        assert!(matches!(event.kind, FsEventKind::Modified));

        drop(raw_tx);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn debounce_overflow_coalesces_a_library_to_one_full_refresh() {
        let (raw_tx, raw_rx) = mpsc::channel(8);
        let (debounced_tx, mut debounced_rx) = mpsc::channel(4);
        let task = tokio::spawn(run_debounce_loop(
            raw_rx,
            closed_watcher_rx(),
            debounced_tx,
            Duration::from_millis(20),
            1,
        ));
        let library_id = 10_i64;
        for path in ["/media/one.mkv", "/media/two.mkv", "/media/three.mkv"] {
            raw_tx
                .send(FsEvent {
                    library_id: Some(library_id),
                    path: PathBuf::from(path),
                    kind: FsEventKind::Deleted,
                })
                .await
                .unwrap();
        }

        let event = tokio::time::timeout(Duration::from_millis(100), debounced_rx.recv())
            .await
            .expect("overflow should schedule one refresh")
            .expect("refresh event should be delivered");
        assert_eq!(event.library_id, Some(library_id));
        assert_eq!(event.path, PathBuf::from("/"));
        assert!(matches!(event.kind, FsEventKind::ManualRefresh));
        assert!(
            tokio::time::timeout(Duration::from_millis(30), debounced_rx.recv())
                .await
                .is_err()
        );

        drop(raw_tx);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn raw_queue_overflow_schedules_one_full_refresh() {
        let (tx, mut rx) = mpsc::channel(1);
        let library_id = 10_i64;
        let overflowed = Arc::new(Mutex::new(HashSet::new()));
        tx.try_send(
            FsEvent {
                library_id: Some(library_id),
                path: PathBuf::from("/media/queued.mkv"),
                kind: FsEventKind::Created,
            }
            .into(),
        )
        .unwrap();
        enqueue_event_with_overflow_refresh(
            &tx,
            &overflowed,
            &tokio::runtime::Handle::current(),
            library_id,
            FsEvent {
                library_id: Some(library_id),
                path: PathBuf::from("/media/dropped.mkv"),
                kind: FsEventKind::Deleted,
            }
            .into(),
        );
        assert!(overflowed.lock().unwrap().contains(&library_id));

        let _ = rx.recv().await;
        let refresh = tokio::time::timeout(Duration::from_millis(100), rx.recv())
            .await
            .expect("overflow fallback should be queued")
            .expect("refresh event should arrive");
        assert_eq!(refresh.event.library_id, Some(library_id));
        assert!(matches!(refresh.event.kind, FsEventKind::ManualRefresh));
        tokio::task::yield_now().await;
        assert!(!overflowed.lock().unwrap().contains(&library_id));
    }

    #[tokio::test]
    async fn watch_library_skips_missing_paths_and_manages_existing_native_watcher() {
        let (event_tx, _event_rx) = mpsc::channel(2);
        let mut manager = FsWatcherManager::new(event_tx);
        let library_id = 10_i64;

        let missing =
            std::env::temp_dir().join(format!("linlang-watcher-missing-{}", Uuid::new_v4()));
        manager
            .watch_library_async(library_id, vec![missing.clone()])
            .await;
        assert!(!manager.watchers.contains_key(&library_id));

        let existing =
            std::env::temp_dir().join(format!("linlang-watcher-existing-{}", Uuid::new_v4()));
        tokio::fs::create_dir_all(&existing).await.unwrap();
        manager
            .watch_library_async(library_id, vec![missing, existing.clone()])
            .await;
        assert!(manager.watchers.contains_key(&library_id));

        manager.unwatch_library(library_id);
        assert!(!manager.watchers.contains_key(&library_id));

        tokio::fs::remove_dir_all(&existing).await.unwrap();
    }

    #[tokio::test]
    async fn debounce_flushes_at_max_wait_under_continuous_burst() {
        let (raw_tx, raw_rx) = mpsc::channel(32);
        let (debounced_tx, mut debounced_rx) = mpsc::channel(8);
        let library_id = 10_i64;
        let dir = PathBuf::from("/media/TV/ShowA/Season 01");

        let task = tokio::spawn(run_debounce_loop_until(
            raw_rx,
            closed_watcher_rx(),
            debounced_tx,
            Duration::from_millis(60),
            Duration::from_millis(140),
            32,
            std::future::pending(),
        ));

        let sender_task = tokio::spawn({
            let dir = dir.clone();
            async move {
                for _ in 0..8 {
                    let _ = raw_tx
                        .send(FsEvent {
                            library_id: Some(library_id),
                            path: dir.clone(),
                            kind: FsEventKind::Created,
                        })
                        .await;
                    tokio::time::sleep(Duration::from_millis(35)).await;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        });

        let first = tokio::time::timeout(Duration::from_millis(220), debounced_rx.recv())
            .await
            .expect("debounce must flush at max_wait even under continuous events")
            .unwrap();
        assert_eq!(first.path, dir);

        sender_task.abort();
        task.abort();
    }

    #[tokio::test]
    async fn debounce_flushes_deletes_before_creates_on_rename_burst() {
        // Run multiple iterations to overcome HashMap random iteration order.
        for _ in 0..8 {
            let (raw_tx, raw_rx) = mpsc::channel(8);
            let (debounced_tx, mut debounced_rx) = mpsc::channel(8);
            let library_id = 10_i64;

            raw_tx
                .send(FsEvent {
                    library_id: Some(library_id),
                    path: PathBuf::from("/media/Movies/NewDir"),
                    kind: FsEventKind::Created,
                })
                .await
                .unwrap();
            raw_tx
                .send(FsEvent {
                    library_id: Some(library_id),
                    path: PathBuf::from("/media/Movies/OldDir/movie.mkv"),
                    kind: FsEventKind::Deleted,
                })
                .await
                .unwrap();
            drop(raw_tx);

            run_debounce_loop_until(
                raw_rx,
                closed_watcher_rx(),
                debounced_tx,
                Duration::from_millis(20),
                Duration::from_millis(100),
                16,
                std::future::pending(),
            )
            .await;

            let first = debounced_rx.recv().await.unwrap();
            let second = debounced_rx.recv().await.unwrap();
            assert!(
                matches!(first.kind, FsEventKind::Deleted),
                "expected Deleted before Created on rename burst, got {:?} then {:?}",
                first.kind,
                second.kind
            );
            assert!(matches!(second.kind, FsEventKind::Created));
        }
    }

    #[tokio::test]
    async fn debounce_preserves_renamed_source_when_modified_follows() {
        let (raw_tx, raw_rx) = mpsc::channel(8);
        let (debounced_tx, mut debounced_rx) = mpsc::channel(8);
        let library_id = 10_i64;

        raw_tx
            .send(FsEvent {
                library_id: Some(library_id),
                path: PathBuf::from("/media/Movies/New.mkv"),
                kind: FsEventKind::Renamed {
                    from: PathBuf::from("/media/Movies/Old.mkv"),
                },
            })
            .await
            .unwrap();
        raw_tx
            .send(FsEvent {
                library_id: Some(library_id),
                path: PathBuf::from("/media/Movies/New.mkv"),
                kind: FsEventKind::Modified,
            })
            .await
            .unwrap();
        drop(raw_tx);

        run_debounce_loop_until(
            raw_rx,
            closed_watcher_rx(),
            debounced_tx,
            Duration::from_millis(20),
            Duration::from_millis(100),
            16,
            std::future::pending(),
        )
        .await;

        let flushed = debounced_rx.recv().await.unwrap();
        assert_eq!(flushed.path, PathBuf::from("/media/Movies/New.mkv"));
        assert!(matches!(
            flushed.kind,
            FsEventKind::Renamed { from } if from == *"/media/Movies/Old.mkv"
        ));
    }

    #[tokio::test]
    async fn debounce_preserves_manual_refresh_when_modified_follows() {
        let (raw_tx, raw_rx) = mpsc::channel(8);
        let (debounced_tx, mut debounced_rx) = mpsc::channel(8);
        let library_id = 10_i64;

        raw_tx
            .send(FsEvent {
                library_id: Some(library_id),
                path: PathBuf::from("/media/Movies"),
                kind: FsEventKind::ManualRefresh,
            })
            .await
            .unwrap();
        raw_tx
            .send(FsEvent {
                library_id: Some(library_id),
                path: PathBuf::from("/media/Movies"),
                kind: FsEventKind::Modified,
            })
            .await
            .unwrap();
        drop(raw_tx);

        run_debounce_loop_until(
            raw_rx,
            closed_watcher_rx(),
            debounced_tx,
            Duration::from_millis(20),
            Duration::from_millis(100),
            16,
            std::future::pending(),
        )
        .await;

        let flushed = debounced_rx.recv().await.unwrap();
        assert_eq!(flushed.path, PathBuf::from("/media/Movies"));
        assert!(
            matches!(flushed.kind, FsEventKind::ManualRefresh),
            "ManualRefresh must not be downgraded to {:?} by a follow-up Modified event",
            flushed.kind
        );
    }

    #[test]
    fn noisy_library_overflow_never_forces_innocent_library_into_full_rescan() {
        let now = Instant::now();
        let mut state = DebounceState::new(QUIET, QUIET * 4, 4, None);

        // Library 1 fills the entire debounce capacity (4 distinct paths).
        for idx in 0..4 {
            state.push(
                FsEvent {
                    library_id: Some(1),
                    path: PathBuf::from(format!("/media/lib1/ep{idx}.mkv")),
                    kind: FsEventKind::Created,
                }
                .into(),
                now,
            );
        }
        assert_eq!(state.pending.len(), 4);

        // Innocent Library 2 emits a single incremental event.
        let lib2_path = PathBuf::from("/media/lib2/Inception (2010)/Inception.mkv");
        state.push(
            FsEvent {
                library_id: Some(2),
                path: lib2_path.clone(),
                kind: FsEventKind::Created,
            }
            .into(),
            now,
        );

        let drained = state.drain_due(Some(now + QUIET));
        assert_eq!(drained.len(), 2, "{drained:?}");

        let lib1_event = drained
            .iter()
            .find(|ev| ev.library_id == Some(1))
            .expect("noisy library 1 should coalesce to full refresh");
        assert_eq!(lib1_event.path, Path::new("/"));
        assert!(matches!(lib1_event.kind, FsEventKind::ManualRefresh));

        let lib2_event = drained
            .iter()
            .find(|ev| ev.library_id == Some(2))
            .expect("innocent library 2 must retain its exact incremental event");
        assert_eq!(lib2_event.path, lib2_path);
        assert!(matches!(lib2_event.kind, FsEventKind::Created));
    }

    #[tokio::test]
    async fn ignores_linlang_atomic_temp_files_and_suppresses_self_writes_without_hiding_external_edits()
     {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let roots = std::slice::from_ref(&root);
        let temp_path = root.join(".linlang-0123456789abcdef0123456789abcdef.tmp");
        let nfo_path = root.join("movie.nfo");

        // 1. Atomic temp file create / modify / rename-from events are ignored synchronously.
        let create_temp = NotifyEvent::new(EventKind::Create(notify::event::CreateKind::Any))
            .add_path(temp_path.clone());
        assert!(map_notify_event(10, roots, create_temp).is_empty());
        let from_temp = native_move(RenameMode::From, &[temp_path.to_str().unwrap()], 99);
        assert!(map_notify_event(10, roots, from_temp).is_empty());

        // 2. Self-written NFO via atomic_write_bytes is flagged non-blockingly on the callback
        //    thread (verify_self_write = true) and suppressed asynchronously in the debounce loop
        //    BEFORE inserting into DebounceState (even with capacity = 1!).
        let self_xml = b"<movie><year>2008</year></movie>";
        crate::atomic_write_bytes(&nfo_path, self_xml, "movie.nfo")
            .await
            .unwrap();

        let both_atomic = NotifyEvent::new(EventKind::Modify(ModifyKind::Name(RenameMode::Both)))
            .add_path(temp_path.clone())
            .add_path(nfo_path.clone());
        let mapped_both = map_notify_event(10, roots, both_atomic);
        assert_eq!(mapped_both.len(), 1);
        assert!(
            mapped_both[0].verify_self_write,
            "callback must defer file digest verification without blocking"
        );
        let modify_echo =
            NotifyEvent::new(EventKind::Modify(ModifyKind::Any)).add_path(nfo_path.clone());
        let mapped_modify = map_notify_event(10, roots, modify_echo);
        assert_eq!(mapped_modify.len(), 1);
        assert!(mapped_modify[0].verify_self_write);

        let (_raw_tx, raw_rx) = mpsc::channel(4);
        let (watcher_tx, watcher_rx) = mpsc::channel(8);
        let (debounced_tx, mut debounced_rx) = mpsc::channel(8);
        for ev in mapped_both.into_iter().chain(mapped_modify) {
            watcher_tx.send(ev).await.unwrap();
        }
        drop(watcher_tx);
        drop(_raw_tx);
        run_debounce_loop_until(
            raw_rx,
            watcher_rx,
            debounced_tx,
            Duration::from_secs(60),
            Duration::from_secs(120),
            1,
            std::future::pending(),
        )
        .await;
        assert!(
            debounced_rx.recv().await.is_none(),
            "self-write echoes must be suppressed asynchronously without overflowing DebounceState"
        );

        // 3. Immediate external edit via tokio::fs::write with IDENTICAL byte length is NEVER suppressed!
        let external_same_len = b"<movie><year>2009</year></movie>";
        assert_eq!(external_same_len.len(), self_xml.len());
        tokio::fs::write(&nfo_path, external_same_len)
            .await
            .unwrap();
        let external_modify =
            NotifyEvent::new(EventKind::Modify(ModifyKind::Any)).add_path(nfo_path.clone());
        let mapped = map_notify_event(10, roots, external_modify);
        assert_eq!(mapped.len(), 1);
        assert!(mapped[0].verify_self_write);

        let (_raw_tx, raw_rx) = mpsc::channel(4);
        let (watcher_tx, watcher_rx) = mpsc::channel(4);
        let (debounced_tx, mut debounced_rx) = mpsc::channel(4);
        for ev in mapped {
            watcher_tx.send(ev).await.unwrap();
        }
        drop(watcher_tx);
        drop(_raw_tx);
        run_debounce_loop_until(
            raw_rx,
            watcher_rx,
            debounced_tx,
            Duration::from_secs(60),
            Duration::from_secs(120),
            4,
            std::future::pending(),
        )
        .await;
        let delivered = debounced_rx
            .recv()
            .await
            .expect("external edit with identical byte length must NOT be suppressed");
        assert_eq!(delivered.path, nfo_path);
        assert!(matches!(delivered.kind, FsEventKind::Modified));
    }

    #[test]
    fn early_rename_protection_spans_debounce_pairing_and_transfers_on_drain() {
        let now = Instant::now();
        let registry = PathProtectionRegistry::new();
        let mut state = DebounceState::new(QUIET, QUIET * 4, 16, Some(registry.clone()));
        let roots = [PathBuf::from("/media/one"), PathBuf::from("/media/two")];

        // 1. Unpaired RenameMode::From registers early protection immediately.
        let from_dir = "/media/one/OldShow";
        let to_dir = "/media/two/NewShow";
        for ev in map_notify_event_with_protection(
            10,
            &roots,
            native_move(RenameMode::From, &[from_dir], 55),
            Some(&registry),
        ) {
            state.push(ev, now);
        }
        assert!(registry.is_protected(10, Path::new("/media/one/OldShow/Season 01/S01E01.mkv")));
        assert!(!registry.is_protected(10, Path::new("/media/one/OldShow2/S01E01.mkv")));

        // 2. Pairing with RenameMode::To keeps BOTH subtrees protected with zero gap.
        for ev in map_notify_event_with_protection(
            10,
            &roots,
            native_move(RenameMode::To, &[to_dir], 55),
            Some(&registry),
        ) {
            state.push(ev, now);
        }
        assert!(registry.is_protected(10, Path::new("/media/one/OldShow/S01E01.mkv")));
        assert!(registry.is_protected(10, Path::new("/media/two/NewShow/S01E01.mkv")));

        // 3. Drain transfers RAII guard onto DebouncedFsEvent so protection stays active
        //    across channel handoff until the guard is dropped.
        let drained = state.drain_due_protected(Some(now + QUIET));
        assert_eq!(drained.len(), 1);
        assert!(drained[0].protection.is_some());
        assert!(registry.is_protected(10, Path::new("/media/one/OldShow/S01E01.mkv")));
        assert!(registry.is_protected(10, Path::new("/media/two/NewShow/S01E01.mkv")));

        drop(drained);
        assert!(registry.is_empty());

        // 4. Unpaired half-rename protects while pending in debounce, then releases
        //    on flush as Deleted/Created so normal scanning/deletion is never blocked.
        for ev in map_notify_event_with_protection(
            10,
            &roots,
            native_move(RenameMode::To, &[NEW], 77),
            Some(&registry),
        ) {
            state.push(ev, now);
        }
        assert!(registry.is_protected(10, Path::new(NEW)));
        let drained = state.drain_due_protected(Some(now + QUIET));
        assert_eq!(drained.len(), 1);
        assert!(matches!(drained[0].event.kind, FsEventKind::Created));
        assert!(drained[0].protection.is_none());
        assert!(registry.is_empty());
    }

    #[test]
    fn rename_then_delete_then_subsequent_event_relocates_deleted_source_without_clobbering() {
        let now = Instant::now();
        let a = "/media/one/a.mkv";
        let b = "/media/one/b.mkv";
        let c = "/media/one/c.mkv";

        // 1. Rename(A -> B) + Delete(B) + Create(B) must emit BOTH Deleted(A) AND Created(B).
        let events = native_burst([
            native_move(RenameMode::Both, &[a, b], 1),
            NotifyEvent::new(EventKind::Remove(RemoveKind::Any)).add_path(PathBuf::from(b)),
            NotifyEvent::new(EventKind::Create(CreateKind::Any)).add_path(PathBuf::from(b)),
        ]);
        assert_eq!(events.len(), 2, "{events:?}");
        assert_eq!(events[0].path, Path::new(a));
        assert!(matches!(events[0].kind, FsEventKind::Deleted));
        assert_eq!(events[1].path, Path::new(b));
        assert!(matches!(events[1].kind, FsEventKind::Created));

        // 2. Rename(A -> B) + Delete(B) + duplicate Delete(B) preserves Deleted(A).
        let events = native_burst([
            native_move(RenameMode::Both, &[a, b], 2),
            NotifyEvent::new(EventKind::Remove(RemoveKind::Any)).add_path(PathBuf::from(b)),
            NotifyEvent::new(EventKind::Remove(RemoveKind::Any)).add_path(PathBuf::from(b)),
        ]);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].path, Path::new(a));
        assert!(matches!(events[0].kind, FsEventKind::Deleted));

        // 3. Rename(A -> B) + Delete(B) + Rename(C -> B) emits Deleted(A) and Renamed(C -> B).
        let events = native_burst([
            native_move(RenameMode::Both, &[a, b], 3),
            NotifyEvent::new(EventKind::Remove(RemoveKind::Any)).add_path(PathBuf::from(b)),
            native_move(RenameMode::Both, &[c, b], 4),
        ]);
        assert_eq!(events.len(), 2, "{events:?}");
        assert_eq!(events[0].path, Path::new(a));
        assert!(matches!(events[0].kind, FsEventKind::Deleted));
        assert_eq!(events[1].path, Path::new(b));
        assert!(matches!(
            &events[1].kind,
            FsEventKind::Renamed { from } if from == Path::new(c)
        ));

        // 4. Rename(A -> B) + From(B, t) + intervening Create(B) + To(C, t)
        //    preserves A -> C chain AND keeps Created(B).
        let events = native_burst([
            native_move(RenameMode::Both, &[a, b], 5),
            native_move(RenameMode::From, &[b], 6),
            NotifyEvent::new(EventKind::Create(CreateKind::Any)).add_path(PathBuf::from(b)),
            native_move(RenameMode::To, &[c], 6),
        ]);
        assert_eq!(events.len(), 2, "{events:?}");
        assert_eq!(events[0].path, Path::new(c));
        assert!(matches!(
            &events[0].kind,
            FsEventKind::Renamed { from } if from == Path::new(a)
        ));
        assert_eq!(events[1].path, Path::new(b));
        assert!(matches!(events[1].kind, FsEventKind::Created));

        // 5. Rename(A -> B) + Delete(B) + newer Created(A) + Created(B) must not
        //    let the older displaced Deleted(A) overwrite the newer Created(A).
        let mut state = DebounceState::new(QUIET, QUIET * 4, 16, None);
        let roots = [PathBuf::from("/media/one")];
        for ev in [
            native_move(RenameMode::Both, &[a, b], 7),
            NotifyEvent::new(EventKind::Remove(RemoveKind::Any)).add_path(PathBuf::from(b)),
            NotifyEvent::new(EventKind::Create(CreateKind::Any)).add_path(PathBuf::from(a)),
            NotifyEvent::new(EventKind::Create(CreateKind::Any)).add_path(PathBuf::from(b)),
        ] {
            for change in map_notify_event(10, &roots, ev) {
                state.push(change, now);
            }
        }
        let events = state.drain_due(Some(now + QUIET));
        assert_eq!(events.len(), 2, "{events:?}");
        assert!(
            events
                .iter()
                .all(|ev| matches!(ev.kind, FsEventKind::Created))
        );
        let paths: HashSet<&Path> = events.iter().map(|ev| ev.path.as_path()).collect();
        assert!(paths.contains(Path::new(a)) && paths.contains(Path::new(b)));
    }

    #[test]
    fn temp_download_filter_runs_after_rename_pairing_and_preserves_directories() {
        let temp_part = "/media/one/movie.mkv.part";
        let temp_qb = "/media/one/movie.mkv.!qB";
        let temp_cr = "/media/one/movie.mkv.crdownload";
        let temp_aria = "/media/one/movie.mkv.aria2";
        let media = "/media/one/movie.mkv";
        let other_media = "/media/two/movie_final.mkv";

        // 1. Standalone temp file events are suppressed.
        for temp_path in [temp_part, temp_qb, temp_cr, temp_aria] {
            let events = native_burst([
                NotifyEvent::new(EventKind::Create(CreateKind::File))
                    .add_path(PathBuf::from(temp_path)),
                NotifyEvent::new(EventKind::Modify(ModifyKind::Any))
                    .add_path(PathBuf::from(temp_path)),
            ]);
            assert!(
                events.is_empty(),
                "temp file {temp_path} should be filtered"
            );
        }

        // 2. temp -> media (Both, From+To, out-of-order To+From) becomes Created(media).
        for burst in [
            vec![native_move(RenameMode::Both, &[temp_part, media], 1)],
            vec![
                native_move(RenameMode::From, &[temp_qb], 2),
                native_move(RenameMode::To, &[media], 2),
            ],
            vec![
                native_move(RenameMode::To, &[media], 3),
                native_move(RenameMode::From, &[temp_cr], 3),
            ],
        ] {
            let events = native_burst(burst);
            assert_eq!(events.len(), 1, "{events:?}");
            assert_eq!(events[0].path, Path::new(media));
            assert!(matches!(events[0].kind, FsEventKind::Created));
        }

        // 3. media -> temp (Both, From+To, To+From) becomes Deleted(media).
        for burst in [
            vec![native_move(RenameMode::Both, &[media, temp_part], 4)],
            vec![
                native_move(RenameMode::From, &[media], 5),
                native_move(RenameMode::To, &[temp_qb], 5),
            ],
            vec![
                native_move(RenameMode::To, &[temp_aria], 6),
                native_move(RenameMode::From, &[media], 6),
            ],
        ] {
            let events = native_burst(burst);
            assert_eq!(events.len(), 1, "{events:?}");
            assert_eq!(events[0].path, Path::new(media));
            assert!(matches!(events[0].kind, FsEventKind::Deleted));
        }

        // 4. media -> temp -> media (same path) normalizes cleanly to Modified(media).
        let events = native_burst([
            native_move(RenameMode::Both, &[media, temp_part], 7),
            native_move(RenameMode::Both, &[temp_part, media], 8),
        ]);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].path, Path::new(media));
        assert!(matches!(events[0].kind, FsEventKind::Modified));

        // 5. media -> temp -> other_media collapses into atomic Renamed(media -> other_media).
        let events = native_burst([
            native_move(RenameMode::Both, &[media, temp_part], 9),
            native_move(RenameMode::Both, &[temp_part, other_media], 10),
        ]);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].path, Path::new(other_media));
        assert!(matches!(
            &events[0].kind,
            FsEventKind::Renamed { from } if from == Path::new(media)
        ));

        // 6. Extensionless directories and explicit Folder events ending in `.tmp` are NEVER stripped.
        let folder_events = native_burst([
            NotifyEvent::new(EventKind::Create(CreateKind::Folder))
                .add_path(PathBuf::from("/media/one/ShowDir")),
            NotifyEvent::new(EventKind::Create(CreateKind::Folder))
                .add_path(PathBuf::from("/media/one/RealFolder.tmp")),
        ]);
        assert_eq!(folder_events.len(), 2, "{folder_events:?}");
    }

    #[tokio::test]
    async fn debounce_loop_preserves_real_directory_ending_in_tmp() {
        let dir = tempfile::tempdir().unwrap();
        let real_tmp_dir = dir.path().join("Show.tmp");
        tokio::fs::create_dir_all(&real_tmp_dir).await.unwrap();
        let fake_tmp_file = dir.path().join("download.mkv.tmp");
        tokio::fs::write(&fake_tmp_file, b"partial").await.unwrap();

        let (raw_tx, raw_rx) = mpsc::channel(4);
        let (debounced_tx, mut debounced_rx) = mpsc::channel(4);
        let registry = PathProtectionRegistry::new();

        raw_tx
            .send(FsEvent {
                library_id: Some(10),
                path: real_tmp_dir.clone(),
                kind: FsEventKind::Created,
            })
            .await
            .unwrap();
        raw_tx
            .send(FsEvent {
                library_id: Some(10),
                path: fake_tmp_file,
                kind: FsEventKind::Created,
            })
            .await
            .unwrap();
        drop(raw_tx);

        run_debounce_loop_with_protection(
            raw_rx,
            closed_watcher_rx(),
            debounced_tx,
            Duration::from_secs(60),
            Duration::from_secs(120),
            16,
            registry,
            std::future::pending(),
        )
        .await;

        let delivered = debounced_rx
            .recv()
            .await
            .expect("real .tmp directory must not be stripped");
        assert_eq!(delivered.event.path, real_tmp_dir);
        assert!(matches!(delivered.event.kind, FsEventKind::Created));
        assert!(
            debounced_rx.recv().await.is_none(),
            "regular .tmp file must be filtered"
        );
    }

    #[tokio::test]
    async fn watch_library_reports_partial_failures_classifies_errors_and_keeps_healthy_roots_alive()
     {
        let dir = tempfile::tempdir().unwrap();
        let healthy = dir.path().join("healthy");
        let missing = dir.path().join("not-mounted-yet");
        tokio::fs::create_dir_all(&healthy).await.unwrap();

        let (event_tx, _event_rx) = mpsc::channel(4);
        let mut manager = FsWatcherManager::new(event_tx);
        let library_id = 42_i64;

        let report = manager
            .watch_library_async(library_id, vec![healthy.clone(), missing.clone()])
            .await;
        assert_eq!(report.watched_roots, vec![healthy.clone()]);
        assert_eq!(report.failed_roots.len(), 1);
        assert_eq!(report.failed_roots[0].path, missing);
        assert_eq!(report.failed_roots[0].kind, WatchFailureKind::Transient);
        assert!(manager.is_root_watched(library_id, &healthy));
        assert!(!manager.is_root_watched(library_id, &missing));

        // Reconciling again keeps `healthy` alive without tearing it down, and picks up
        // `missing` once the mount appears.
        tokio::fs::create_dir_all(&missing).await.unwrap();
        let second = manager
            .watch_library_async(library_id, vec![healthy.clone(), missing.clone()])
            .await;
        assert!(second.failed_roots.is_empty());
        assert_eq!(second.watched_roots, vec![healthy.clone(), missing.clone()]);
        assert_eq!(manager.watched_roots(library_id), vec![healthy, missing]);

        // Verify error classification for degraded vs transient OS/notify failures.
        assert_eq!(
            classify_notify_error(&notify::Error::new(notify::ErrorKind::MaxFilesWatch)),
            WatchFailureKind::Degraded
        );
        assert_eq!(
            classify_notify_error(&notify::Error::new(notify::ErrorKind::PathNotFound)),
            WatchFailureKind::Transient
        );
        assert_eq!(
            classify_io_watch_error(&std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "denied"
            )),
            WatchFailureKind::Degraded
        );
        assert_eq!(
            classify_io_watch_error(&std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "no space"
            )),
            WatchFailureKind::Degraded
        );
        assert_eq!(
            classify_io_watch_error(&std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "missing"
            )),
            WatchFailureKind::Transient
        );
        #[cfg(unix)]
        {
            assert_eq!(
                classify_io_watch_error(&std::io::Error::from_raw_os_error(28)),
                WatchFailureKind::Degraded
            );
            assert_eq!(
                classify_io_watch_error(&std::io::Error::from_raw_os_error(24)),
                WatchFailureKind::Degraded
            );
        }
    }

    #[tokio::test]
    async fn start_watch_root_respects_cancellation_and_deduplicates_inflight_claims() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("lib");
        tokio::fs::create_dir_all(&root).await.unwrap();

        let (event_tx, _event_rx) = mpsc::channel(4);
        let mut manager = FsWatcherManager::new(event_tx);
        let roots = std::slice::from_ref(&root);

        // Pre-cancelled registration returns Cancelled without watching.
        let cancelled = Arc::new(AtomicBool::new(true));
        let outcome = manager
            .start_watch_root(10, root.clone(), roots, cancelled)
            .await;
        assert!(matches!(outcome, RootWatchOutcome::Cancelled));
        assert!(!manager.is_root_watched(10, &root));

        // Existing in-flight claim prevents duplicate registration tasks.
        let guard = manager
            .in_flight_roots
            .try_claim((10, root.clone()))
            .expect("claim must succeed");
        let duplicate = manager
            .start_watch_root(10, root.clone(), roots, Arc::new(AtomicBool::new(false)))
            .await;
        assert!(matches!(duplicate, RootWatchOutcome::AlreadyInFlight));
        drop(guard);

        // Once released, registration succeeds and can be installed.
        let outcome = manager
            .start_watch_root(10, root.clone(), roots, Arc::new(AtomicBool::new(false)))
            .await;
        let RootWatchOutcome::Watched(handle) = outcome else {
            panic!("expected Watched outcome");
        };
        assert_eq!(handle.library_id(), 10);
        assert_eq!(handle.path(), root.as_path());
        manager.install_watched_root(handle);
        assert!(manager.is_root_watched(10, &root));
    }

    #[test]
    fn debounce_preserves_manual_directory_refresh_and_upgrades_on_full_manual_refresh() {
        let now = Instant::now();
        let mut state = DebounceState::new(QUIET, QUIET * 4, 16, None);
        let dir = PathBuf::from("/media/Movies/Action");

        // ManualDirectoryRefresh is NOT downgraded by follow-up Modified/Created/Deleted.
        state.push(
            FsEvent {
                library_id: Some(10),
                path: dir.clone(),
                kind: FsEventKind::ManualDirectoryRefresh,
            }
            .into(),
            now,
        );
        state.push(
            FsEvent {
                library_id: Some(10),
                path: dir.clone(),
                kind: FsEventKind::Modified,
            }
            .into(),
            now,
        );
        let drained = state.drain_due(Some(now + QUIET));
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].path, dir);
        assert!(matches!(
            drained[0].kind,
            FsEventKind::ManualDirectoryRefresh
        ));

        // Full ManualRefresh on same path upgrades ManualDirectoryRefresh, and reverse does not downgrade.
        state.push(
            FsEvent {
                library_id: Some(10),
                path: dir.clone(),
                kind: FsEventKind::ManualDirectoryRefresh,
            }
            .into(),
            now,
        );
        state.push(
            FsEvent {
                library_id: Some(10),
                path: dir.clone(),
                kind: FsEventKind::ManualRefresh,
            }
            .into(),
            now,
        );
        state.push(
            FsEvent {
                library_id: Some(10),
                path: dir.clone(),
                kind: FsEventKind::ManualDirectoryRefresh,
            }
            .into(),
            now,
        );
        let upgraded = state.drain_due(Some(now + QUIET));
        assert_eq!(upgraded.len(), 1);
        assert!(matches!(upgraded[0].kind, FsEventKind::ManualRefresh));
    }

    #[test]
    fn manual_directory_refresh_preserves_renamed_and_protection_handle_in_both_orders() {
        let now = Instant::now();
        let dir_a = PathBuf::from("/media/one/ShowA");
        let dir_b = PathBuf::from("/media/one/ShowB");
        let roots = [PathBuf::from("/media/one")];

        for rename_first in [true, false] {
            let registry = PathProtectionRegistry::new();
            let mut state = DebounceState::new(QUIET, QUIET * 4, 16, Some(registry.clone()));
            let rename_ev = map_notify_event_with_protection(
                10,
                &roots,
                native_move(
                    RenameMode::Both,
                    &[dir_a.to_str().unwrap(), dir_b.to_str().unwrap()],
                    31,
                ),
                Some(&registry),
            );
            let manual_ev = WatcherEvent::from(FsEvent {
                library_id: Some(10),
                path: dir_b.clone(),
                kind: FsEventKind::ManualDirectoryRefresh,
            });
            if rename_first {
                for ev in rename_ev {
                    state.push(ev, now);
                }
                state.push(manual_ev, now);
            } else {
                state.push(manual_ev, now);
                for ev in rename_ev {
                    state.push(ev, now);
                }
            }
            assert!(
                registry.is_protected(10, &dir_a.join("S01E01.mkv"))
                    && registry.is_protected(10, &dir_b.join("S01E01.mkv")),
                "rename protection must remain active while debounced (rename_first={rename_first})"
            );

            let drained = state.drain_due_protected(Some(now + QUIET));
            assert_eq!(
                drained.len(),
                2,
                "expected Renamed + ManualDirectoryRefresh (rename_first={rename_first}): {drained:?}"
            );
            assert_eq!(drained[0].event.path, dir_b);
            assert!(matches!(
                &drained[0].event.kind,
                FsEventKind::Renamed { from } if from == &dir_a
            ));
            assert!(
                drained[0].protection.is_some(),
                "PathProtectionHandle must transfer on Renamed event (rename_first={rename_first})"
            );
            assert!(
                registry.is_protected(10, &dir_a.join("S01E01.mkv"))
                    && registry.is_protected(10, &dir_b.join("S01E01.mkv"))
            );
            assert_eq!(drained[1].event.path, dir_b);
            assert!(matches!(
                drained[1].event.kind,
                FsEventKind::ManualDirectoryRefresh
            ));
            assert!(drained[1].protection.is_none());
            drop(drained);
            assert!(registry.is_empty());
        }
    }

    #[test]
    fn manual_directory_refresh_preserves_deleted_and_collapses_created_in_both_orders() {
        let now = Instant::now();
        let dir_b = PathBuf::from("/media/one/ShowB");
        let dir_d = PathBuf::from("/media/one/RemovedDir");

        // 1. ManualDirectoryRefresh(D) + Deleted(D) AND reverse order MUST flush BOTH
        //    with Deleted(0) < ManualDirectoryRefresh(3).
        for manual_first in [true, false] {
            let mut state = DebounceState::new(QUIET, QUIET * 4, 16, None);
            let manual_ev = WatcherEvent::from(FsEvent {
                library_id: Some(10),
                path: dir_d.clone(),
                kind: FsEventKind::ManualDirectoryRefresh,
            });
            let delete_ev = WatcherEvent::from(FsEvent {
                library_id: Some(10),
                path: dir_d.clone(),
                kind: FsEventKind::Deleted,
            });
            if manual_first {
                state.push(manual_ev, now);
                state.push(delete_ev, now);
            } else {
                state.push(delete_ev, now);
                state.push(manual_ev, now);
            }

            let drained = state.drain_due(Some(now + QUIET));
            assert_eq!(
                drained.len(),
                2,
                "expected Deleted + ManualDirectoryRefresh (manual_first={manual_first}): {drained:?}"
            );
            assert_eq!(drained[0].path, dir_d);
            assert!(matches!(drained[0].kind, FsEventKind::Deleted));
            assert_eq!(drained[1].path, dir_d);
            assert!(matches!(
                drained[1].kind,
                FsEventKind::ManualDirectoryRefresh
            ));
        }

        // 2. Created + ManualDirectoryRefresh collapses to 1 ManualDirectoryRefresh in either order.
        for created_first in [true, false] {
            let mut state = DebounceState::new(QUIET, QUIET * 4, 16, None);
            let created = WatcherEvent::from(FsEvent {
                library_id: Some(10),
                path: dir_b.clone(),
                kind: FsEventKind::Created,
            });
            let manual = WatcherEvent::from(FsEvent {
                library_id: Some(10),
                path: dir_b.clone(),
                kind: FsEventKind::ManualDirectoryRefresh,
            });
            if created_first {
                state.push(created, now);
                state.push(manual, now);
            } else {
                state.push(manual, now);
                state.push(created, now);
            }
            let drained = state.drain_due(Some(now + QUIET));
            assert_eq!(drained.len(), 1, "{drained:?}");
            assert!(matches!(
                drained[0].kind,
                FsEventKind::ManualDirectoryRefresh
            ));
        }
    }
}
