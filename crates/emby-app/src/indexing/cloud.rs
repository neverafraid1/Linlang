//! Bridges CloudDrive2 `PushMessage` file-system changes into Linlang's
//! `fs_event_tx` scanner pipeline without triggering accidental cloud full scans.

use std::collections::{HashSet, VecDeque};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::runtime::IndexingState;
struct CloudEvents {
    db: emby_db::PgPool,
    indexing: IndexingState,
    shutdown: watch::Receiver<bool>,
    last_archive_warning: Option<Instant>,
}
use crate::library_helpers::{
    decode_library_paths, libraries_for_media_path, validate_library_root_paths,
};
use emby_clouddrive::{CloudDriveService, CloudFsChange, CloudFsChangeKind};
use emby_core::state::{FsEvent, FsEventKind};
use emby_scanner::formats::is_media_file;
use tokio::sync::{mpsc, watch};
use tracing::{debug, warn};

use emby_core::concurrency::wait_for_shutdown;

pub const DIRECTORY_DELETE_DIRECT_LIMIT: usize = 200;
const BRIDGE_RETRY_BASE_DELAY: Duration = Duration::from_secs(5);
const MAX_BRIDGE_RETRY_EVENTS: usize = 128;
const MAX_BRIDGE_RETRY_ATTEMPTS: u8 = 3;

struct RetryChange {
    change: CloudFsChange,
    attempts: u8,
    retry_at: Instant,
}

impl CloudEvents {
    fn new(db: emby_db::PgPool, indexing: IndexingState, shutdown: watch::Receiver<bool>) -> Self {
        Self {
            db,
            indexing,
            shutdown,
            last_archive_warning: None,
        }
    }

    fn forward_archive_change(&mut self, change: &CloudFsChange) {
        let Some(tx) = &self.indexing.archive_cloud_events_tx else {
            return;
        };
        if change.kind == CloudFsChangeKind::Delete {
            return;
        }
        let reason = match tx.try_send(change.clone()) {
            Ok(()) => return,
            Err(mpsc::error::TrySendError::Full(_)) => "full",
            Err(mpsc::error::TrySendError::Closed(_)) => "closed",
        };
        if self
            .last_archive_warning
            .is_none_or(|at| at.elapsed() >= Duration::from_secs(60))
        {
            self.last_archive_warning = Some(Instant::now());
            warn!(reason, kind = ?change.kind, "Dropping CloudDrive2 archive notification");
        }
    }
}

pub(crate) fn should_ingest_created_file(path: &Path) -> bool {
    !emby_scanner::is_linlang_atomic_temp_path(path)
        && (is_media_file(path)
            || emby_scanner::formats::is_nfo_file(path)
            || emby_scanner::formats::is_subtitle_file(path)
            || emby_scanner::formats::is_image_file(path)
            || emby_scanner::formats::is_mediainfo_sidecar_file(path))
}

fn is_non_temp_cloud_path(raw: &str) -> bool {
    !emby_scanner::is_linlang_atomic_temp_path(Path::new(raw))
}

/// Pre-filter confirmed no-op CloudDrive2 push events (such as empty directory
/// creations or non-media/non-sidecar temporary files) BEFORE querying or
/// matching library roots.
pub(crate) fn is_relevant_cloud_change(change: &CloudFsChange) -> bool {
    match change.kind {
        CloudFsChangeKind::Create => {
            !change.is_directory
                && change
                    .server_paths
                    .iter()
                    .any(|p| should_ingest_created_file(Path::new(p)))
        }
        CloudFsChangeKind::Delete => {
            if change.is_directory {
                change
                    .server_paths
                    .iter()
                    .any(|p| is_non_temp_cloud_path(p))
            } else {
                change
                    .server_paths
                    .iter()
                    .any(|p| should_ingest_created_file(Path::new(p)))
            }
        }
        CloudFsChangeKind::Rename => {
            if change.is_directory {
                change
                    .rename_pairs
                    .iter()
                    .any(|(old, new)| is_non_temp_cloud_path(old) || is_non_temp_cloud_path(new))
                    || change
                        .server_paths
                        .iter()
                        .any(|p| is_non_temp_cloud_path(p))
                    || change
                        .new_server_paths
                        .iter()
                        .any(|p| is_non_temp_cloud_path(p))
            } else {
                change.rename_pairs.iter().any(|(old, new)| {
                    should_ingest_created_file(Path::new(old))
                        || should_ingest_created_file(Path::new(new))
                }) || change
                    .server_paths
                    .iter()
                    .any(|p| should_ingest_created_file(Path::new(p)))
                    || change
                        .new_server_paths
                        .iter()
                        .any(|p| should_ingest_created_file(Path::new(p)))
            }
        }
    }
}

// Preserve the original event path through debounce. Only the scanner
// knows whether parent-directory discovery authorizes reconciliation.
fn delete_event(library_id: i64, path: &Path, is_directory: bool) -> Option<FsEvent> {
    let relevant = if is_directory {
        !emby_scanner::is_linlang_atomic_temp_path(path)
    } else {
        should_ingest_created_file(path)
    };
    relevant.then(|| FsEvent {
        library_id: Some(library_id),
        path: path.to_path_buf(),
        kind: FsEventKind::Deleted,
    })
}

fn create_event(
    library_id: i64,
    path: &Path,
    is_directory: bool,
    is_rename_destination: bool,
) -> Option<FsEvent> {
    // An empty directory creation is followed by individual file events.
    // Moving a populated directory can emit only the directory event.
    let scan = if is_directory {
        is_rename_destination && !emby_scanner::is_linlang_atomic_temp_path(path)
    } else {
        should_ingest_created_file(path)
    };
    scan.then(|| FsEvent {
        library_id: Some(library_id),
        path: path.to_path_buf(),
        kind: FsEventKind::Created,
    })
}

/// Plan the `FsEvent`s emitted for a CloudDrive2 `Rename` change across libraries.
/// Same-library renames preserve atomic `FsEventKind::Renamed { from }` semantics
/// so version IDs, watch progress, favorites, playlists, and collections are
/// retained in-place; cross-library or outside-to-inside moves split cleanly.
fn plan_rename_events(
    old_libs: &[i64],
    new_libs: &[i64],
    old_path: &Path,
    new_path: &Path,
    is_directory: bool,
) -> Vec<FsEvent> {
    let mut events = Vec::new();

    // Split media <-> non-media moves even within one library so the old
    // media row is removed or the new media file is discovered.
    let split = !is_directory && is_media_file(old_path) != is_media_file(new_path);
    for &lib in new_libs {
        if old_libs.binary_search(&lib).is_err() {
            continue;
        }
        if split {
            events.extend(delete_event(lib, old_path, false));
            events.extend(create_event(lib, new_path, false, true));
        } else if is_directory
            || should_ingest_created_file(old_path)
            || should_ingest_created_file(new_path)
        {
            events.push(FsEvent {
                library_id: Some(lib),
                path: new_path.to_path_buf(),
                kind: FsEventKind::Renamed {
                    from: old_path.to_path_buf(),
                },
            });
        }
    }

    // Process departures before arrivals for moves across library boundaries.
    for &lib in old_libs {
        if new_libs.binary_search(&lib).is_err() {
            events.extend(delete_event(lib, old_path, is_directory));
        }
    }
    for &lib in new_libs {
        if old_libs.binary_search(&lib).is_err() {
            events.extend(create_event(lib, new_path, is_directory, true));
        }
    }

    events
}

pub fn start_clouddrive_bridge(
    db: emby_db::PgPool,
    indexing: IndexingState,
    service: Arc<CloudDriveService>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let (change_tx, mut change_rx) = mpsc::channel::<CloudFsChange>(512);
    let mut config_reload = service.subscribe_config_reload();
    let monitor_handle = service.start_monitor(change_tx, shutdown_rx.clone());
    let mut roots_cache = CloudRootsCache::new(indexing.subscribe_cloud_roots());
    let mut bridge = CloudEvents::new(db, indexing, shutdown_rx.clone());

    tokio::spawn(async move {
        let mut retries: VecDeque<RetryChange> = VecDeque::new();
        let mut changes = Vec::new();
        loop {
            let next_retry_at = retries.iter().map(|r| r.retry_at).min();
            tokio::select! {
                _ = wait_for_shutdown(&mut shutdown_rx) => break,
                reloaded = config_reload.changed() => {
                    if !reloaded {
                        break;
                    }
                    clear_retries_on_config_reload(&mut retries);
                }
                _ = async {
                    if let Some(at) = next_retry_at {
                        tokio::time::sleep_until(at.into()).await;
                    }
                }, if next_retry_at.is_some() => {
                    let cutoff = Instant::now()
                        .max(tokio::time::Instant::now().into_std())
                        .max(next_retry_at.unwrap_or_else(Instant::now));
                    let (due, deferred): (VecDeque<_>, _) = retries
                        .drain(..)
                        .partition(|item| item.retry_at <= cutoff);
                    retries = deferred;
                    dispatch_batch(
                        &mut bridge,
                        &mut roots_cache,
                        due.into_iter().map(|item| (item.change, item.attempts)),
                        &mut retries,
                    )
                    .await;
                }
                count = change_rx.recv_many(&mut changes, MAX_BRIDGE_RETRY_EVENTS) => {
                    if count == 0 {
                        break;
                    }
                    dispatch_batch(
                        &mut bridge,
                        &mut roots_cache,
                        changes.drain(..).map(|change| (change, 0)),
                        &mut retries,
                    )
                    .await;
                }
            }
        }
        drop(change_rx);
        if let Err(error) = monitor_handle.await {
            warn!(%error,"CloudDrive monitor failed");
        }
    })
}

/// A single outstanding RPC sweep never competes with change intake and
/// performs zero background wakeups when prefetch is disabled or idle.
pub async fn prefetch_worker(service: Arc<CloudDriveService>, shutdown: watch::Receiver<bool>) {
    let notify = service.prefetch_activity_notify();
    sweep_loop(
        shutdown,
        notify,
        || service.next_stale_prefetch_deadline(),
        || service.sweep_stale_prefetch_sessions(),
    )
    .await;
}

async fn sweep_loop<F: Future<Output = ()>>(
    mut shutdown: watch::Receiver<bool>,
    notify: Arc<tokio::sync::Notify>,
    mut next_deadline: impl FnMut() -> Option<tokio::time::Instant>,
    mut sweep: impl FnMut() -> F,
) {
    loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        match next_deadline() {
            None => {
                tokio::select! {
                    biased;
                    _ = wait_for_shutdown(&mut shutdown) => return,
                    _ = &mut notified => continue,
                }
            }
            Some(deadline) => {
                tokio::select! {
                    biased;
                    _ = wait_for_shutdown(&mut shutdown) => return,
                    _ = tokio::time::sleep_until(deadline) => {}
                    _ = &mut notified => continue,
                }
            }
        }

        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => return,
            result = tokio::time::timeout(Duration::from_secs(60), sweep()) => {
                if result.is_err() {
                    warn!("CloudDrive prefetch sweep exceeded deadline");
                }
            }
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct RetryQueueOutcome {
    dropped_exhausted: usize,
    dropped_evicted: usize,
}

fn clear_retries_on_config_reload(retries: &mut VecDeque<RetryChange>) -> usize {
    let dropped_count = retries.len();
    if dropped_count > 0 {
        retries.clear();
        warn!(
            dropped_count,
            reason = "config_reloaded",
            "Dropping stale CloudDrive2 retry events after configuration reload"
        );
    }
    dropped_count
}

fn enqueue_retry(
    retries: &mut VecDeque<RetryChange>,
    change: CloudFsChange,
    attempts: u8,
) -> RetryQueueOutcome {
    if attempts > MAX_BRIDGE_RETRY_ATTEMPTS {
        warn!(
            dropped_count = 1,
            reason = "max_retries_exceeded",
            attempts,
            kind = ?change.kind,
            "Dropping CloudDrive2 change after {MAX_BRIDGE_RETRY_ATTEMPTS} failed DB retries"
        );
        return RetryQueueOutcome {
            dropped_exhausted: 1,
            dropped_evicted: 0,
        };
    }
    let mut dropped_evicted = 0;
    if retries.len() >= MAX_BRIDGE_RETRY_EVENTS
        && let Some(evicted) = retries.pop_front()
    {
        dropped_evicted = 1;
        warn!(
            dropped_count = 1,
            reason = "retry_queue_full",
            queue_capacity = MAX_BRIDGE_RETRY_EVENTS,
            kind = ?evicted.change.kind,
            attempts = evicted.attempts,
            "Evicting oldest queued CloudDrive2 change from bounded retry queue"
        );
    }
    let delay = BRIDGE_RETRY_BASE_DELAY.saturating_mul(u32::from(attempts));
    retries.push_back(RetryChange {
        change,
        attempts,
        retry_at: Instant::now() + delay,
    });
    RetryQueueOutcome {
        dropped_exhausted: 0,
        dropped_evicted,
    }
}

// A bad library must not disable the monitor for every other library.
// Its roots are unknown, so an unmatched rename destination cannot prove
// that the file left the catalog.
struct CloudRoots {
    valid: Vec<(i64, Vec<String>)>,
    incomplete: bool,
}

impl CloudRoots {
    fn decode(rows: Vec<(i64, serde_json::Value)>) -> Self {
        let mut valid = Vec::with_capacity(rows.len());
        let mut incomplete = false;
        for (id, raw) in rows {
            let decoded = decode_library_paths(id, &raw).and_then(|paths| {
                validate_library_root_paths(&paths)?;
                Ok(paths)
            });
            match decoded {
                Ok(paths) => valid.push((id, paths)),
                Err(error) => {
                    incomplete = true;
                    warn!(library_id = id, %error, "Skipping invalid CloudDrive library roots");
                }
            }
        }
        Self { valid, incomplete }
    }
}

/// Caches decoded physical library roots for the CloudDrive2 bridge,
/// invalidated via a dedicated `watch::Receiver<u64>` on [`IndexingState`]
/// without competing with `library_watchers_notify`.
struct CloudRootsCache {
    roots_rx: watch::Receiver<u64>,
    cached: Option<(u64, Arc<CloudRoots>)>,
}

impl CloudRootsCache {
    fn new(roots_rx: watch::Receiver<u64>) -> Self {
        Self {
            roots_rx,
            cached: None,
        }
    }

    async fn get_or_load<F, Fut>(&mut self, mut load: F) -> emby_db::DbResult<Arc<CloudRoots>>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = emby_db::DbResult<Vec<(i64, serde_json::Value)>>>,
    {
        let before = *self.roots_rx.borrow_and_update();
        if let Some((cached_seq, roots)) = &self.cached
            && *cached_seq == before
        {
            return Ok(Arc::clone(roots));
        }

        let rows = load().await?;
        let roots = Arc::new(CloudRoots::decode(rows));
        if *self.roots_rx.borrow() == before {
            self.cached = Some((before, Arc::clone(&roots)));
            return Ok(roots);
        }

        // Library roots mutated while our query was in flight; reject stale cache
        // fill and reload once against the latest invalidation sequence.
        let latest = *self.roots_rx.borrow_and_update();
        let fresh_rows = load().await?;
        let fresh_roots = Arc::new(CloudRoots::decode(fresh_rows));
        if *self.roots_rx.borrow() == latest {
            self.cached = Some((latest, Arc::clone(&fresh_roots)));
        } else {
            self.cached = None;
        }
        Ok(fresh_roots)
    }
}

async fn dispatch_batch(
    bridge: &mut CloudEvents,
    roots_cache: &mut CloudRootsCache,
    changes: impl IntoIterator<Item = (CloudFsChange, u8)>,
    retries: &mut VecDeque<RetryChange>,
) {
    let relevant: Vec<(CloudFsChange, u8)> = changes
        .into_iter()
        // Staging can be outside every library. Tap each original push once,
        // before scanner-specific filtering, root I/O and library-only retries.
        .inspect(|(change, attempts)| {
            if *attempts == 0 {
                bridge.forward_archive_change(change);
            }
        })
        .filter(|(change, _)| is_relevant_cloud_change(change))
        .collect();
    if relevant.is_empty() {
        return;
    }
    let db = &bridge.db;
    match roots_cache
        .get_or_load(|| emby_db::repo::libraries::physical_paths(db, None))
        .await
    {
        Ok(roots) => {
            for (change, _) in relevant {
                dispatch_cloud_change(bridge, &roots, &change).await;
            }
        }
        Err(error) => {
            if error.is_retryable_db_error() {
                warn!(
                    %error,
                    count = relevant.len(),
                    "Cannot load library roots for CloudDrive changes; scheduling bounded retry"
                );
                for (change, attempts) in relevant {
                    let _ = enqueue_retry(retries, change, attempts.saturating_add(1));
                }
            } else {
                warn!(
                    %error,
                    dropped_count = relevant.len(),
                    reason = "non_retryable_db_error",
                    "Dropping CloudDrive2 changes after permanent database error while loading library roots"
                );
            }
        }
    }
}

async fn dispatch_cloud_change(bridge: &CloudEvents, roots: &CloudRoots, change: &CloudFsChange) {
    let libraries = &roots.valid;
    match change.kind {
        CloudFsChangeKind::Create => {
            for raw_path in &change.server_paths {
                handle_create(
                    bridge,
                    libraries,
                    Path::new(raw_path),
                    change.is_directory,
                    false,
                )
                .await;
            }
        }
        CloudFsChangeKind::Delete => {
            for raw_path in &change.server_paths {
                handle_delete(bridge, libraries, Path::new(raw_path), change.is_directory).await;
            }
        }
        CloudFsChangeKind::Rename => {
            // Use explicit per-mount `(old_server, new_server)` pairs so mounts
            // covering both endpoints preserve atomic `FsEventKind::Renamed`,
            // while mounts covering only one endpoint cleanly delete or create
            // without ever cross-pairing unrelated mounts.
            let mut paired_old: HashSet<&str> = HashSet::new();
            let mut paired_new: HashSet<&str> = HashSet::new();
            for (raw_old, raw_new) in &change.rename_pairs {
                paired_old.insert(raw_old.as_str());
                paired_new.insert(raw_new.as_str());
                dispatch_rename_pair(
                    bridge,
                    roots,
                    Path::new(raw_old),
                    Path::new(raw_new),
                    change.is_directory,
                )
                .await;
            }
            for raw_path in &change.server_paths {
                if !paired_old.contains(raw_path.as_str()) && !roots.incomplete {
                    handle_delete(bridge, libraries, Path::new(raw_path), change.is_directory)
                        .await;
                }
            }
            for raw_path in &change.new_server_paths {
                if !paired_new.contains(raw_path.as_str()) {
                    handle_create(
                        bridge,
                        libraries,
                        Path::new(raw_path),
                        change.is_directory,
                        true,
                    )
                    .await;
                }
            }
        }
    }
}

async fn dispatch_rename_pair(
    bridge: &CloudEvents,
    roots: &CloudRoots,
    old_path: &Path,
    new_path: &Path,
    is_directory: bool,
) {
    let libraries = &roots.valid;
    let destinations = libraries_for_media_path(libraries, new_path);
    if roots.incomplete && destinations.is_empty() {
        warn!("Skipping CloudDrive rename with unresolved destination and invalid roots");
        return;
    }
    let sources = libraries_for_media_path(libraries, old_path);
    let events = plan_rename_events(&sources, &destinations, old_path, new_path, is_directory);
    for event in events {
        // Paired moves clear suppression only after the worker
        // reclassifies their endpoints against the attached roots.
        if matches!(event.kind, FsEventKind::Created)
            && let Some(id) = event.library_id
        {
            bridge
                .indexing
                .unmark_recently_deleted_path(id, &event.path);
        }
        if matches!(event.kind, FsEventKind::Deleted)
            && let Some(library_id) = event.library_id
            && !is_directory
            && bridge
                .indexing
                .was_recently_deleted_by_app(library_id, &event.path)
        {
            continue;
        }
        send_fs_event(bridge, event).await;
    }
}

async fn handle_create(
    bridge: &CloudEvents,
    libraries: &[(i64, Vec<String>)],
    path: &Path,
    is_directory: bool,
    is_rename_destination: bool,
) {
    for lib in libraries_for_media_path(libraries, path) {
        // Recreating a path clears any prior app-delete echo suppression for this library.
        bridge.indexing.unmark_recently_deleted_path(lib, path);
        if let Some(event) = create_event(lib, path, is_directory, is_rename_destination) {
            send_fs_event(bridge, event).await;
        }
    }
}

async fn handle_delete(
    bridge: &CloudEvents,
    libraries: &[(i64, Vec<String>)],
    path: &Path,
    is_directory: bool,
) {
    for lib in libraries_for_media_path(libraries, path) {
        if let Some(event) = delete_event(lib, path, is_directory)
            && (is_directory || !bridge.indexing.was_recently_deleted_by_app(lib, path))
        {
            send_fs_event(bridge, event).await;
        }
    }
}

async fn send_fs_event(bridge: &CloudEvents, event: FsEvent) {
    let mut shutdown = bridge.shutdown.clone();
    let sent = tokio::select! {biased; _=wait_for_shutdown(&mut shutdown)=>return, sent=bridge.indexing.fs_event_tx.send(event)=>sent};
    if let Err(error) = sent {
        debug!(%error, "Cannot forward CloudDrive2 change to library scanner");
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    fn cloud_create(path: &str) -> CloudFsChange {
        CloudFsChange {
            kind: CloudFsChangeKind::Create,
            is_directory: false,
            server_paths: vec![path.into()],
            new_server_paths: vec![],
            rename_pairs: vec![],
        }
    }

    #[tokio::test]
    async fn staging_changes_reach_archive_once_before_library_filtering() -> anyhow::Result<()> {
        let mut state = crate::runtime::tests::test_state();
        let (fs_tx, fs) = mpsc::channel(4);
        let (archive_tx, mut archive) = mpsc::channel(4);
        state.indexing.fs_event_tx = fs_tx;
        state.indexing.archive_cloud_events_tx = Some(archive_tx);
        let (_stop, shutdown) = watch::channel(false);
        let mut bridge = CloudEvents::new(state.db, state.indexing, shutdown);
        let mut cache = CloudRootsCache::new(bridge.indexing.subscribe_cloud_roots());
        cache
            .get_or_load(|| async { Ok(vec![(1, serde_json::json!(["/movies"]))]) })
            .await?;
        let create = cloud_create("/staging/a.mkv");
        let mut rename = cloud_create("/staging/a.part");
        rename.kind = CloudFsChangeKind::Rename;
        rename.new_server_paths.push("/staging/b.mkv".into());
        rename
            .rename_pairs
            .push(("/staging/a.part".into(), "/staging/b.mkv".into()));
        let mut delete = create.clone();
        delete.kind = CloudFsChangeKind::Delete;
        let directory = CloudFsChange {
            is_directory: true,
            ..cloud_create("/staging/disc")
        };
        dispatch_batch(
            &mut bridge,
            &mut cache,
            [
                (create.clone(), 0),
                (rename.clone(), 0),
                (directory.clone(), 0),
                (delete, 0),
                (rename.clone(), 1),
            ],
            &mut VecDeque::new(),
        )
        .await;
        assert_eq!(archive.try_recv()?, create);
        assert_eq!(archive.try_recv()?, rename);
        assert_eq!(archive.try_recv()?, directory);
        assert!(archive.is_empty());
        assert!(fs.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn full_or_closed_archive_channel_cannot_delay_library_refresh() -> anyhow::Result<()> {
        let mut state = crate::runtime::tests::test_state();
        let (fs_tx, mut fs) = mpsc::channel(1);
        let (archive_tx, mut archive) = mpsc::channel(1);
        let queued = cloud_create("/staging/queued.mkv");
        archive_tx.try_send(queued.clone())?;
        state.indexing.fs_event_tx = fs_tx;
        state.indexing.archive_cloud_events_tx = Some(archive_tx);
        let (_stop, shutdown) = watch::channel(false);
        let mut bridge = CloudEvents::new(state.db, state.indexing, shutdown);
        let mut cache = CloudRootsCache::new(bridge.indexing.subscribe_cloud_roots());
        cache
            .get_or_load(|| async { Ok(vec![(1, serde_json::json!(["/movies"]))]) })
            .await?;
        for path in ["/movies/a.mkv", "/movies/b.mkv"] {
            let mut retries = VecDeque::new();
            let batch = dispatch_batch(
                &mut bridge,
                &mut cache,
                [(cloud_create(path), 0)],
                &mut retries,
            );
            assert!(futures_util::poll!(std::pin::pin!(batch)).is_ready());
            let event = fs.try_recv()?;
            assert_eq!(event.library_id, Some(1));
            assert_eq!(event.path, Path::new(path));
            assert!(matches!(event.kind, FsEventKind::Created));
            archive.close();
        }
        assert_eq!(archive.try_recv()?, queued);
        Ok(())
    }

    #[tokio::test]
    async fn blocked_prefetch_allows_exact_file_events_and_cancels_independently() {
        let (stop, shutdown) = watch::channel(false);
        let entered = Arc::new(tokio::sync::Notify::new());
        let signal = entered.clone();
        let worker = tokio::spawn(async move {
            sweep_loop(
                shutdown,
                Arc::new(tokio::sync::Notify::new()),
                || Some(tokio::time::Instant::now()),
                || {
                    signal.notify_one();
                    std::future::pending::<()>()
                },
            )
            .await;
        });
        entered.notified().await;
        let mut state = crate::runtime::tests::test_state();
        let (tx, mut rx) = mpsc::channel(3);
        state.indexing.fs_event_tx = tx;
        let (_events_stop, events_shutdown) = watch::channel(false);
        let bridge = CloudEvents::new(state.db, state.indexing, events_shutdown);
        let paths = ["/movies/m.nfo", "/movies/m-poster.jpg", "/movies/m.mkv"];
        let change = CloudFsChange {
            kind: CloudFsChangeKind::Create,
            is_directory: false,
            server_paths: paths.map(str::to_owned).to_vec(),
            new_server_paths: Vec::new(),
            rename_pairs: Vec::new(),
        };
        let roots = CloudRoots::decode(vec![(1, serde_json::json!(["/movies"]))]);
        dispatch_cloud_change(&bridge, &roots, &change).await;
        for path in paths {
            let event = rx.try_recv().expect("forwarded while sweep is blocked");
            assert_eq!(event.path, Path::new(path));
            assert_eq!(event.library_id, Some(1));
        }
        // A later dispatch uses the next snapshot, not a process-wide mapping.
        let other = CloudRoots::decode(vec![(2, serde_json::json!(["/other"]))]);
        dispatch_cloud_change(&bridge, &other, &change).await;
        assert!(rx.try_recv().is_err());
        stop.send_replace(true);
        worker.await.expect("sweep stopped");
    }

    #[tokio::test]
    async fn invalid_roots_isolate_changes_without_turning_renames_into_deletions() {
        let mut state = crate::runtime::tests::test_state();
        let (tx, mut rx) = mpsc::channel(16);
        state.indexing.fs_event_tx = tx;
        let (_stop, shutdown) = watch::channel(false);
        let bridge = CloudEvents::new(state.db, state.indexing, shutdown);
        let roots = CloudRoots::decode(vec![
            (1, serde_json::json!(["/bad", null])),
            (2, serde_json::json!(["/movies"])),
            (3, serde_json::json!(["/archive"])),
            (4, serde_json::json!(["relative"])),
            (5, serde_json::json!(["/movies", "/movies/"])),
        ]);
        assert_eq!(roots.valid.len(), 2);
        let mut change = CloudFsChange {
            kind: CloudFsChangeKind::Create,
            is_directory: false,
            server_paths: vec!["/movies/a.mkv".into(), "/bad/b.mkv".into()],
            new_server_paths: Vec::new(),
            rename_pairs: Vec::new(),
        };
        dispatch_cloud_change(&bridge, &roots, &change).await;
        let created = rx.try_recv().unwrap();
        assert_eq!(created.library_id, Some(2));
        assert!(matches!(created.kind, FsEventKind::Created));
        assert!(rx.try_recv().is_err());

        change.kind = CloudFsChangeKind::Rename;
        change.server_paths = vec!["/movies/a.mkv".into(), "/movies/unpaired.mkv".into()];
        change.new_server_paths = vec!["/bad/a.mkv".into()];
        change.rename_pairs = vec![("/movies/a.mkv".into(), "/bad/a.mkv".into())];
        dispatch_cloud_change(&bridge, &roots, &change).await;
        assert!(rx.try_recv().is_err());

        let destination = Path::new("/archive/a.mkv");
        bridge.indexing.mark_recently_deleted_path(3, destination);
        bridge.indexing.mark_recently_deleted_path(2, destination);
        change.new_server_paths = vec!["/archive/a.mkv".into()];
        change.rename_pairs = vec![("/movies/a.mkv".into(), "/archive/a.mkv".into())];
        dispatch_cloud_change(&bridge, &roots, &change).await;
        let deleted = rx.try_recv().unwrap();
        assert_eq!(deleted.library_id, Some(2));
        assert!(matches!(deleted.kind, FsEventKind::Deleted));
        let arrived = rx.try_recv().unwrap();
        assert_eq!(arrived.library_id, Some(3));
        assert!(matches!(arrived.kind, FsEventKind::Created));
        assert_eq!(arrived.path, destination);
        assert!(!bridge.indexing.was_recently_deleted_by_app(3, destination));
        assert!(bridge.indexing.was_recently_deleted_by_app(2, destination));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn matching_library_ids_ignores_realtime_monitor_flag_and_enforces_boundaries() {
        let movies = 10;
        let tv = 11;
        let libs = vec![
            (movies, vec!["/media/115/Movies".to_string()]),
            (tv, vec!["/media/115/TV".to_string()]),
        ];

        assert_eq!(
            libraries_for_media_path(
                &libs,
                Path::new("/media/115/Movies/Inception/Inception.mkv")
            ),
            vec![movies]
        );
        assert!(libraries_for_media_path(&libs, Path::new("/media/115/Movies2/a.mkv")).is_empty());
    }

    #[test]
    fn file_create_and_delete_classification_never_triggers_full_scan_for_junk() {
        assert!(should_ingest_created_file(Path::new("/m/a.mkv")));
        assert!(should_ingest_created_file(Path::new("/m/a.nfo")));
        assert!(should_ingest_created_file(Path::new("/m/a.srt")));
        assert!(should_ingest_created_file(Path::new("/m/poster.jpg")));
        assert!(should_ingest_created_file(Path::new("/m/a-mediainfo.json")));
        assert!(should_ingest_created_file(Path::new("/m/a.mediainfo.json")));
        assert!(should_ingest_created_file(Path::new(
            "/m/Movie.STRM-MEDIAINFO.JSON"
        )));
        assert!(!should_ingest_created_file(Path::new("/m/a.json")));
        assert!(!should_ingest_created_file(Path::new("/m/-mediainfo.json")));
        assert!(!should_ingest_created_file(Path::new("/m/.mediainfo.json")));
        assert!(!should_ingest_created_file(Path::new("/m/a.mkv.tmp")));
        assert!(!should_ingest_created_file(Path::new("/m/.DS_Store")));

        for path in [
            Path::new("/m/a.mkv"),
            Path::new("/m/sub/a.nfo"),
            Path::new("/m/sub/a-mediainfo.json"),
        ] {
            let event = delete_event(1, path, false).unwrap();
            assert_eq!(event.path, path);
            assert!(matches!(event.kind, FsEventKind::Deleted));
        }
        assert!(delete_event(1, Path::new("/m/sub/a.tmp"), false).is_none());
    }

    #[test]
    fn mediainfo_sidecar_changes_are_admitted_across_create_delete_and_rename() {
        let create = CloudFsChange {
            kind: CloudFsChangeKind::Create,
            is_directory: false,
            server_paths: vec!["/media/Movies/Film-mediainfo.json".into()],
            new_server_paths: Vec::new(),
            rename_pairs: Vec::new(),
        };
        assert!(is_relevant_cloud_change(&create));

        let delete = CloudFsChange {
            kind: CloudFsChangeKind::Delete,
            is_directory: false,
            server_paths: vec!["/media/Movies/Film.mediainfo.json".into()],
            new_server_paths: Vec::new(),
            rename_pairs: Vec::new(),
        };
        assert!(is_relevant_cloud_change(&delete));

        let atomic_rename = CloudFsChange {
            kind: CloudFsChangeKind::Rename,
            is_directory: false,
            server_paths: vec!["/media/Movies/Film-mediainfo.json.tmp".into()],
            new_server_paths: vec!["/media/Movies/Film-mediainfo.json".into()],
            rename_pairs: vec![(
                "/media/Movies/Film-mediainfo.json.tmp".into(),
                "/media/Movies/Film-mediainfo.json".into(),
            )],
        };
        assert!(is_relevant_cloud_change(&atomic_rename));

        let unrelated_json = CloudFsChange {
            kind: CloudFsChangeKind::Create,
            is_directory: false,
            server_paths: vec!["/media/Movies/metadata.json".into()],
            new_server_paths: Vec::new(),
            rename_pairs: Vec::new(),
        };
        assert!(!is_relevant_cloud_change(&unrelated_json));
    }

    #[test]
    fn create_events_preserve_file_paths_and_only_scan_moved_directories() {
        let library = 1;
        for path in [
            Path::new("/media/TV/Show/Season 01/S01E01.mkv"),
            Path::new("/media/Movies/LooseMovie.mkv"),
        ] {
            assert_eq!(
                create_event(library, path, false, false).unwrap().path,
                path
            );
        }
        assert!(create_event(library, Path::new("/media/TV/a.tmp"), false, false).is_none());
        let dir = Path::new("/media/Movies/Inception (2010)");
        assert!(create_event(library, dir, true, false).is_none());
        assert_eq!(create_event(library, dir, true, true).unwrap().path, dir);
    }

    #[test]
    fn plan_rename_events_preserves_atomic_same_library_rename_and_splits_cross_library() {
        let movies = 10;
        let archive = 11;

        // Same-library file rename -> atomic FsEventKind::Renamed { from }
        let same_file = plan_rename_events(
            &[movies],
            &[movies],
            Path::new("/media/Movies/Inception/Old.mkv"),
            Path::new("/media/Movies/Inception/New.mkv"),
            false,
        );
        assert_eq!(same_file.len(), 1);
        assert_eq!(same_file[0].library_id, Some(movies));
        assert_eq!(
            same_file[0].path,
            PathBuf::from("/media/Movies/Inception/New.mkv")
        );
        assert!(matches!(
            &same_file[0].kind,
            FsEventKind::Renamed { from } if from == Path::new("/media/Movies/Inception/Old.mkv")
        ));

        // Same-library directory rename -> atomic FsEventKind::Renamed { from }
        let same_dir = plan_rename_events(
            &[movies],
            &[movies],
            Path::new("/media/Movies/OldDir"),
            Path::new("/media/Movies/NewDir"),
            true,
        );
        assert_eq!(same_dir.len(), 1);
        assert_eq!(same_dir[0].library_id, Some(movies));
        assert!(matches!(
            &same_dir[0].kind,
            FsEventKind::Renamed { from } if from == Path::new("/media/Movies/OldDir")
        ));

        // Cross-library move -> Delete in old library + Create in new library
        let cross = plan_rename_events(
            &[movies],
            &[archive],
            Path::new("/media/Movies/ShowA"),
            Path::new("/media/Archive/ShowA"),
            true,
        );
        assert_eq!(cross.len(), 2);
        assert!(cross.iter().any(|e| {
            e.library_id == Some(movies)
                && matches!(e.kind, FsEventKind::Deleted)
                && e.path == Path::new("/media/Movies/ShowA")
        }));
        assert!(cross.iter().any(|e| {
            e.library_id == Some(archive)
                && matches!(e.kind, FsEventKind::Created)
                && e.path == Path::new("/media/Archive/ShowA")
        }));

        // Staging outside library -> library archive -> Create only
        let staging_in = plan_rename_events(
            &[],
            &[movies],
            Path::new("/media/Downloads/ShowB"),
            Path::new("/media/Movies/ShowB"),
            true,
        );
        assert_eq!(staging_in.len(), 1);
        assert_eq!(staging_in[0].library_id, Some(movies));
        assert!(matches!(staging_in[0].kind, FsEventKind::Created));
    }

    #[test]
    fn sidecar_to_media_rename_orders_shared_departed_and_acquired_libraries() {
        let old = Path::new("/media/old/movie.nfo");
        let new = Path::new("/media/new/movie.mkv");
        let events = plan_rename_events(&[20, 30], &[10, 30], old, new, false);
        let [refresh, create, departed, acquired] = events.as_slice() else {
            panic!("unexpected rename events {events:?}");
        };
        assert_eq!(refresh.library_id, Some(30));
        assert!(matches!(refresh.kind, FsEventKind::Deleted));
        assert_eq!(refresh.path, old);
        assert_eq!(create.library_id, Some(30));
        assert!(matches!(create.kind, FsEventKind::Created));
        assert_eq!(create.path, new);
        assert_eq!(departed.library_id, Some(20));
        assert!(matches!(departed.kind, FsEventKind::Deleted));
        assert_eq!(departed.path, refresh.path);
        assert_eq!(acquired.library_id, Some(10));
        assert!(matches!(acquired.kind, FsEventKind::Created));
        assert_eq!(acquired.path, new);
    }

    #[test]
    fn plan_rename_events_deletes_old_media_when_renamed_to_non_media_in_same_library() {
        let movies = 10;

        // Media -> junk (.mkv.bak): must emit Deleted for old media, NOT Renamed.
        let to_bak = plan_rename_events(
            &[movies],
            &[movies],
            Path::new("/media/Movies/Inception/Inception.mkv"),
            Path::new("/media/Movies/Inception/Inception.mkv.bak"),
            false,
        );
        assert_eq!(to_bak.len(), 1);
        assert_eq!(
            to_bak[0].path,
            PathBuf::from("/media/Movies/Inception/Inception.mkv")
        );
        assert!(
            matches!(to_bak[0].kind, FsEventKind::Deleted),
            "renaming media to .bak must emit Deleted, got {:?}",
            to_bak[0].kind
        );

        // Media -> sidecar (.nfo): must emit Deleted for old media + Created for sidecar.
        let to_nfo = plan_rename_events(
            &[movies],
            &[movies],
            Path::new("/media/Movies/Inception/Inception.mkv"),
            Path::new("/media/Movies/Inception/Inception.nfo"),
            false,
        );
        assert!(to_nfo.iter().any(|e| {
            matches!(e.kind, FsEventKind::Deleted)
                && e.path == Path::new("/media/Movies/Inception/Inception.mkv")
        }));
        assert!(to_nfo.iter().any(|e| {
            matches!(e.kind, FsEventKind::Created)
                && e.path == Path::new("/media/Movies/Inception/Inception.nfo")
        }));
    }

    #[test]
    fn noop_cloud_changes_are_prefiltered_before_matching_library_roots() {
        let mk = |kind, is_directory, paths: &[&str]| CloudFsChange {
            kind,
            is_directory,
            server_paths: paths.iter().map(|s| (*s).to_owned()).collect(),
            new_server_paths: Vec::new(),
            rename_pairs: Vec::new(),
        };

        // Confirmed no-ops: empty dir creates, non-media/non-sidecar temp files, empty path lists.
        assert!(!is_relevant_cloud_change(&mk(
            CloudFsChangeKind::Create,
            true,
            &["/media/Movies/NewDir"],
        )));
        assert!(!is_relevant_cloud_change(&mk(
            CloudFsChangeKind::Create,
            false,
            &["/media/Movies/.DS_Store", "/media/Movies/movie.mkv.part"],
        )));
        assert!(!is_relevant_cloud_change(&mk(
            CloudFsChangeKind::Delete,
            false,
            &["/media/Movies/movie.mkv.tmp"],
        )));
        assert!(!is_relevant_cloud_change(&CloudFsChange {
            kind: CloudFsChangeKind::Rename,
            is_directory: false,
            server_paths: vec!["/media/a.tmp".into()],
            new_server_paths: vec!["/media/b.part".into()],
            rename_pairs: vec![("/media/a.tmp".into(), "/media/b.part".into())],
        }));

        // Relevant changes: media/sidecar creates/deletes, directory deletes, dir & media renames.
        assert!(is_relevant_cloud_change(&mk(
            CloudFsChangeKind::Create,
            false,
            &["/media/Movies/.DS_Store", "/media/Movies/movie.mkv"],
        )));
        assert!(is_relevant_cloud_change(&mk(
            CloudFsChangeKind::Delete,
            true,
            &["/media/Movies/RemovedDir"],
        )));
        assert!(is_relevant_cloud_change(&CloudFsChange {
            kind: CloudFsChangeKind::Rename,
            is_directory: false,
            server_paths: vec!["/media/a.part".into()],
            new_server_paths: vec!["/media/a.mkv".into()],
            rename_pairs: vec![("/media/a.part".into(), "/media/a.mkv".into())],
        }));
        assert!(is_relevant_cloud_change(&CloudFsChange {
            kind: CloudFsChangeKind::Rename,
            is_directory: true,
            server_paths: vec!["/media/OldDir".into()],
            new_server_paths: vec!["/media/NewDir".into()],
            rename_pairs: vec![("/media/OldDir".into(), "/media/NewDir".into())],
        }));
    }

    #[tokio::test]
    async fn cloud_roots_cache_invalidates_via_watch_without_stealing_watcher_notify_or_caching_stale_loads()
     {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::oneshot;

        let state = crate::runtime::tests::test_state();
        let indexing = state.indexing.clone();
        let mut cache = CloudRootsCache::new(indexing.subscribe_cloud_roots());
        let loads = Arc::new(AtomicUsize::new(0));

        // 1. Cold load caches snapshot; second lookup hits cache with 0 extra DB calls.
        let r1 = cache
            .get_or_load(|| {
                loads.fetch_add(1, Ordering::SeqCst);
                async { Ok(vec![(1, serde_json::json!(["/movies"]))]) }
            })
            .await
            .unwrap();
        let r2 = cache
            .get_or_load(|| {
                loads.fetch_add(1, Ordering::SeqCst);
                async { Ok(vec![(99, serde_json::json!(["/unexpected"]))]) }
            })
            .await
            .unwrap();
        assert_eq!(loads.load(Ordering::SeqCst), 1);
        assert_eq!(r1.valid, vec![(1, vec!["/movies".to_string()])]);
        assert_eq!(r2.valid, r1.valid);

        // 2. notify_library_watchers invalidates CloudRootsCache AND still delivers
        //    library_watchers_notify to the watcher reconciler (never stolen!).
        let watcher_wait = indexing.library_watchers_notify.notified();
        tokio::pin!(watcher_wait);
        watcher_wait.as_mut().enable();
        indexing.notify_library_watchers();

        let r3 = cache
            .get_or_load(|| {
                loads.fetch_add(1, Ordering::SeqCst);
                async {
                    Ok(vec![
                        (1, serde_json::json!(["/movies", null])),
                        (2, serde_json::json!(["/tv"])),
                    ])
                }
            })
            .await
            .unwrap();
        assert_eq!(loads.load(Ordering::SeqCst), 2);
        assert!(r3.incomplete);
        assert_eq!(r3.valid, vec![(2, vec!["/tv".to_string()])]);
        assert!(futures_util::poll!(&mut watcher_wait).is_ready());

        // 3. Invalidation arriving while a DB load is in flight rejects the stale snapshot
        //    and reloads against the latest sequence.
        indexing.invalidate_cloud_roots();
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let mut entered_tx = Some(entered_tx);
        let mut release_rx = Some(release_rx);
        let attempt = Arc::new(AtomicUsize::new(0));
        let load_fut = cache.get_or_load(|| {
            let call = attempt.fetch_add(1, Ordering::SeqCst);
            let entered = entered_tx.take();
            let release = release_rx.take();
            async move {
                if call == 0 {
                    if let Some(tx) = entered {
                        let _ = tx.send(());
                    }
                    if let Some(rx) = release {
                        let _ = rx.await;
                    }
                    Ok(vec![(1, serde_json::json!(["/stale"]))])
                } else {
                    Ok(vec![(3, serde_json::json!(["/fresh"]))])
                }
            }
        });
        tokio::pin!(load_fut);
        assert!(futures_util::poll!(&mut load_fut).is_pending());
        entered_rx.await.unwrap();
        indexing.invalidate_cloud_roots();
        release_tx.send(()).unwrap();
        let fresh = load_fut.await.unwrap();
        assert_eq!(fresh.valid, vec![(3, vec!["/fresh".to_string()])]);
        assert_eq!(attempt.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn retry_queue_eviction_exhaustion_and_config_reload_clear_are_explicitly_accounted() {
        let mk_change = |idx: usize| CloudFsChange {
            kind: CloudFsChangeKind::Create,
            is_directory: false,
            server_paths: vec![format!("/media/Movies/film-{idx}.mkv")],
            new_server_paths: Vec::new(),
            rename_pairs: Vec::new(),
        };

        let mut retries = VecDeque::new();
        for idx in 0..MAX_BRIDGE_RETRY_EVENTS {
            let out = enqueue_retry(&mut retries, mk_change(idx), 1);
            assert_eq!(out, RetryQueueOutcome::default());
        }
        assert_eq!(retries.len(), MAX_BRIDGE_RETRY_EVENTS);

        // Overflow evicts oldest entry explicitly.
        let evicted = enqueue_retry(&mut retries, mk_change(MAX_BRIDGE_RETRY_EVENTS), 1);
        assert_eq!(
            evicted,
            RetryQueueOutcome {
                dropped_exhausted: 0,
                dropped_evicted: 1,
            }
        );
        assert_eq!(retries.len(), MAX_BRIDGE_RETRY_EVENTS);
        assert_eq!(
            retries.front().unwrap().change.server_paths,
            vec!["/media/Movies/film-1.mkv"]
        );

        // Exhausted attempts drop without entering queue.
        let exhausted = enqueue_retry(&mut retries, mk_change(999), MAX_BRIDGE_RETRY_ATTEMPTS + 1);
        assert_eq!(
            exhausted,
            RetryQueueOutcome {
                dropped_exhausted: 1,
                dropped_evicted: 0,
            }
        );

        // Config reload drops all stale queued retries cleanly.
        assert_eq!(
            clear_retries_on_config_reload(&mut retries),
            MAX_BRIDGE_RETRY_EVENTS
        );
        assert!(retries.is_empty());
        assert_eq!(clear_retries_on_config_reload(&mut retries), 0);
    }

    #[test]
    fn linlang_atomic_temp_paths_are_ignored_across_cloud_events_while_preserving_atomic_rename_handoff()
     {
        for temp in [
            "/media/Movies/.movie.nfo.linlang-7c9f2a.tmp",
            "/media/Movies/.linlang-7c9f2a.tmp",
            "/media/Movies/.poster.jpg.linlang-111.tmp",
        ] {
            assert!(!should_ingest_created_file(Path::new(temp)));
            assert!(delete_event(1, Path::new(temp), false).is_none());
            assert!(delete_event(1, Path::new(temp), true).is_none());
            assert!(create_event(1, Path::new(temp), false, false).is_none());
            assert!(create_event(1, Path::new(temp), true, true).is_none());
            assert!(!is_relevant_cloud_change(&CloudFsChange {
                kind: CloudFsChangeKind::Create,
                is_directory: false,
                server_paths: vec![temp.into()],
                new_server_paths: Vec::new(),
                rename_pairs: Vec::new(),
            }));
            assert!(!is_relevant_cloud_change(&CloudFsChange {
                kind: CloudFsChangeKind::Delete,
                is_directory: false,
                server_paths: vec![temp.into()],
                new_server_paths: Vec::new(),
                rename_pairs: Vec::new(),
            }));
            assert!(!is_relevant_cloud_change(&CloudFsChange {
                kind: CloudFsChangeKind::Delete,
                is_directory: true,
                server_paths: vec![temp.into()],
                new_server_paths: Vec::new(),
                rename_pairs: Vec::new(),
            }));
        }

        // Atomic publish `.movie.nfo.linlang-<uuid>.tmp -> movie.nfo` forwards `Renamed { from: temp }`
        // so `emby_scanner::watcher::driver` normalizes and drops self-write echoes cleanly.
        let atomic_publish = CloudFsChange {
            kind: CloudFsChangeKind::Rename,
            is_directory: false,
            server_paths: vec!["/media/Movies/.movie.nfo.linlang-7c9f2a.tmp".into()],
            new_server_paths: vec!["/media/Movies/movie.nfo".into()],
            rename_pairs: vec![(
                "/media/Movies/.movie.nfo.linlang-7c9f2a.tmp".into(),
                "/media/Movies/movie.nfo".into(),
            )],
        };
        assert!(is_relevant_cloud_change(&atomic_publish));
        let events = plan_rename_events(
            &[1],
            &[1],
            Path::new("/media/Movies/.movie.nfo.linlang-7c9f2a.tmp"),
            Path::new("/media/Movies/movie.nfo"),
            false,
        );
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].path, Path::new("/media/Movies/movie.nfo"));
        assert!(matches!(
            &events[0].kind,
            FsEventKind::Renamed { from }
                if from == Path::new("/media/Movies/.movie.nfo.linlang-7c9f2a.tmp")
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn prefetch_sweep_loop_incurs_zero_idle_wakeups_and_wakes_on_activity_deadline() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (stop, shutdown) = watch::channel(false);
        let notify = Arc::new(tokio::sync::Notify::new());
        let deadline: Arc<std::sync::Mutex<Option<tokio::time::Instant>>> =
            Arc::new(std::sync::Mutex::new(None));
        let sweeps = Arc::new(AtomicUsize::new(0));

        let loop_notify = Arc::clone(&notify);
        let read_deadline = Arc::clone(&deadline);
        let clear_deadline = Arc::clone(&deadline);
        let loop_sweeps = Arc::clone(&sweeps);
        let mut fut = std::pin::pin!(sweep_loop(
            shutdown,
            loop_notify,
            move || *emby_core::concurrency::lock_unpoisoned(&read_deadline),
            move || {
                *emby_core::concurrency::lock_unpoisoned(&clear_deadline) = None;
                loop_sweeps.fetch_add(1, Ordering::SeqCst);
                async {}
            },
        ));

        // Idle for 2 hours: zero sweeps.
        assert!(futures_util::poll!(&mut fut).is_pending());
        tokio::time::advance(Duration::from_secs(7_200)).await;
        assert!(futures_util::poll!(&mut fut).is_pending());
        assert_eq!(sweeps.load(Ordering::SeqCst), 0);

        // Activity registers a deadline at +45s and notifies.
        let due = tokio::time::Instant::now() + Duration::from_secs(45);
        *emby_core::concurrency::lock_unpoisoned(&deadline) = Some(due);
        notify.notify_one();
        assert!(futures_util::poll!(&mut fut).is_pending());
        tokio::time::advance(Duration::from_secs(44)).await;
        assert!(futures_util::poll!(&mut fut).is_pending());
        assert_eq!(sweeps.load(Ordering::SeqCst), 0);

        // Reaching +45s runs the sweep once and returns to 0-wakeup idle (`None`).
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(futures_util::poll!(&mut fut).is_pending());
        assert_eq!(sweeps.load(Ordering::SeqCst), 1);
        tokio::time::advance(Duration::from_secs(3_600)).await;
        assert!(futures_util::poll!(&mut fut).is_pending());
        assert_eq!(sweeps.load(Ordering::SeqCst), 1);

        stop.send_replace(true);
        fut.await;
    }
}
