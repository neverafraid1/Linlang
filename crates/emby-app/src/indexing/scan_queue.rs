//! Bounded scan admission, per-library coalescing and scheduled waiter ownership.

use emby_library::targets::collapse_incremental_target_dir;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::{oneshot, watch};
use tracing::warn;

pub const MAX_INCREMENTAL_SCAN_PATHS: usize = 64;
pub const MAX_PENDING_INCREMENTAL_BATCHES_PER_LIBRARY: usize = 32;
pub const MAX_TOTAL_PENDING_INCREMENTAL_BATCHES: usize = 128;
pub(super) const MAX_TRACKED_CHANGED_SIDECARS: usize = 16_384;

pub(super) const SHUTDOWN_SCAN_WORKER_STOPPED_ERR: &str =
    "Library scan worker stopped during server shutdown";

pub struct ScheduledRefresh {
    pub cancel_rx: watch::Receiver<bool>,
    pub completion: oneshot::Sender<Result<(), String>>,
}

#[derive(Default)]
pub struct PendingScan {
    pub refresh: Option<ScheduledRefresh>,
    refresh_token: Option<Arc<()>>,
    pub(super) has_non_scheduled_work: bool,
    collapsed: bool,
    pub manual_metadata_refresh: bool,
    pub incremental_paths: Vec<PathBuf>,
    pub changed_sidecars: std::collections::HashSet<PathBuf>,
    pub full_scan: bool,
}

impl PendingScan {
    fn merge_work(&mut self, refresh: Option<ScheduledRefresh>, token: Option<Arc<()>>) {
        self.has_non_scheduled_work |= refresh.is_none();
        if let Some(new_refresh) = refresh {
            self.refresh = Some(new_refresh);
            self.refresh_token = token;
        } else if self
            .refresh
            .as_ref()
            .is_some_and(|existing| existing.completion.is_closed())
        {
            self.refresh = None;
            self.refresh_token = None;
        }
    }
}

pub struct PendingScanQueue {
    requests: std::collections::HashMap<Option<i64>, std::collections::VecDeque<PendingScan>>,
    fifo_order: std::collections::VecDeque<i64>,
    max_batches_per_library: usize,
    max_total_batches: usize,
    closed: bool,
}

impl Default for PendingScanQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl PendingScanQueue {
    pub fn new() -> Self {
        Self::with_limits(
            MAX_PENDING_INCREMENTAL_BATCHES_PER_LIBRARY,
            MAX_TOTAL_PENDING_INCREMENTAL_BATCHES,
        )
    }

    pub(crate) fn with_limits(max_batches_per_library: usize, max_total_batches: usize) -> Self {
        let per_lib = max_batches_per_library.max(1);
        let total = max_total_batches.max(per_lib);
        Self {
            requests: HashMap::new(),
            fifo_order: std::collections::VecDeque::new(),
            max_batches_per_library: per_lib,
            max_total_batches: total,
            closed: false,
        }
    }

    fn total_incremental_batches(&self) -> usize {
        self.requests
            .values()
            .flat_map(|queue| queue.iter())
            .filter(|request| !request.full_scan)
            .count()
    }

    fn queue_for(&mut self, library: Option<i64>) -> &mut std::collections::VecDeque<PendingScan> {
        if let Some(id) = library {
            self.record_library_queued(id);
        }
        self.requests.entry(library).or_default()
    }

    fn record_library_queued(&mut self, library_id: i64) {
        if !self.fifo_order.contains(&library_id) {
            self.fifo_order.push_back(library_id);
        }
    }

    fn is_closed(&self) -> bool {
        self.closed
    }

    pub(super) fn close(&mut self) {
        self.closed = true;
    }

    /// Coordinate cancellation atomically under the pending queue mutex:
    /// - Queued exclusive refresh -> removes it completely and returns `true`.
    /// - Queued coalesced refresh -> detaches the waiter while keeping shared
    ///   filesystem work intact and returns `true`.
    /// - Already popped by `take_next_runnable_scan_request` -> returns `false`.
    fn cancel_queued_refresh(&mut self, token: &Arc<()>) -> bool {
        let found = self.requests.iter().find_map(|(&key, queue)| {
            queue
                .iter()
                .position(|entry| {
                    entry
                        .refresh_token
                        .as_ref()
                        .is_some_and(|existing| Arc::ptr_eq(existing, token))
                })
                .map(|idx| (key, idx))
        });
        let Some((key, idx)) = found else {
            return false;
        };
        let Some(queue) = self.requests.get_mut(&key) else {
            return false;
        };
        if queue[idx].has_non_scheduled_work {
            queue[idx].refresh = None;
            queue[idx].refresh_token = None;
        } else {
            queue.remove(idx);
            if queue.is_empty() {
                self.requests.remove(&key);
                if let Some(lib_id) = key {
                    self.fifo_order.retain(|id| *id != lib_id);
                }
            }
        }
        true
    }

    pub(super) fn drain_all_ordered(
        &mut self,
    ) -> Vec<(Option<i64>, std::collections::VecDeque<PendingScan>)> {
        let mut drained = Vec::with_capacity(self.requests.len());
        if let Some(global) = self.requests.remove(&None) {
            drained.push((None, global));
        }
        while let Some(lib_id) = self.fifo_order.pop_front() {
            if let Some(queue) = self.requests.remove(&Some(lib_id)) {
                drained.push((Some(lib_id), queue));
            }
        }
        drained.extend(self.requests.drain());
        drained
    }

    fn pop_next_runnable_library(
        &mut self,
        active_libraries: &HashMap<Option<i64>, tokio::task::Id>,
    ) -> Option<i64> {
        let mut idx = 0;
        while idx < self.fifo_order.len() {
            let candidate = self.fifo_order[idx];
            if !self.requests.contains_key(&Some(candidate)) {
                self.fifo_order.remove(idx);
                continue;
            }
            if !active_libraries.contains_key(&Some(candidate)) {
                return self.fifo_order.remove(idx);
            }
            idx += 1;
        }
        None
    }
}

pub(super) async fn cancel_queued_refresh(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    token: &Arc<()>,
) -> bool {
    pending.lock().await.cancel_queued_refresh(token)
}

pub struct ScanRequest {
    pub library_id: Option<i64>,
    pub refresh: Option<ScheduledRefresh>,
    pub(super) has_non_scheduled_work: bool,
    pub(super) collapsed: bool,
    pub manual_metadata_refresh: bool,
    pub incremental_paths: Option<std::collections::HashSet<PathBuf>>,
    pub changed_sidecars: std::collections::HashSet<PathBuf>,
}

pub(super) fn is_trackable_changed_sidecar(path: &Path) -> bool {
    emby_scanner::formats::is_nfo_file(path) || emby_scanner::formats::is_image_file(path)
}

pub(super) fn record_changed_sidecar_bounded(changed_sidecars: &mut HashSet<PathBuf>, path: &Path) {
    if is_trackable_changed_sidecar(path) && changed_sidecars.len() < MAX_TRACKED_CHANGED_SIDECARS {
        changed_sidecars.insert(path.to_path_buf());
    }
}

pub(super) fn extend_changed_sidecars_bounded(
    target: &mut HashSet<PathBuf>,
    incoming: impl IntoIterator<Item = PathBuf>,
) {
    for sidecar in incoming {
        if target.len() >= MAX_TRACKED_CHANGED_SIDECARS {
            break;
        }
        target.insert(sidecar);
    }
}

fn collapse_exact_incremental_dirs(paths: &mut Vec<PathBuf>) -> Vec<PathBuf> {
    let mut seen = HashSet::with_capacity(paths.len());
    paths
        .drain(..)
        .map(|p| collapse_incremental_target_dir(&p))
        .filter(|dir| seen.insert(dir.clone()))
        .collect()
}

fn partition_sidecars_for_chunk(
    all_sidecars: &HashSet<PathBuf>,
    chunk_dirs: &[PathBuf],
    all_collapsed_dirs: &HashSet<PathBuf>,
) -> HashSet<PathBuf> {
    if all_sidecars.is_empty() {
        return HashSet::new();
    }
    let chunk_set: HashSet<&Path> = chunk_dirs.iter().map(PathBuf::as_path).collect();
    all_sidecars
        .iter()
        .filter(|sidecar| {
            let parent_dir = collapse_incremental_target_dir(sidecar);
            if all_collapsed_dirs.contains(&parent_dir) {
                chunk_set.contains(parent_dir.as_path())
            } else {
                chunk_dirs
                    .iter()
                    .any(|dir| sidecar.starts_with(dir) || parent_dir.starts_with(dir))
            }
        })
        .cloned()
        .collect()
}

pub async fn queue_scan_request(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: Option<i64>,
    refresh: Option<ScheduledRefresh>,
) {
    queue_scan_request_with_path(pending, library_id, refresh, None).await;
}

pub(super) async fn queue_scan_request_with_token(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: Option<i64>,
    refresh: Option<(ScheduledRefresh, Arc<()>)>,
) {
    let (refresh, token) = match refresh {
        Some((refresh, token)) => (Some(refresh), Some(token)),
        None => (None, None),
    };
    queue_scan_request_inner(pending, library_id, refresh, token, None, false).await;
}

pub async fn queue_incremental_scan_request(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: i64,
    path: PathBuf,
) {
    queue_scan_request_with_path(pending, Some(library_id), None, Some(path)).await;
}

pub async fn queue_manual_directory_refresh_request(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: i64,
    dir: PathBuf,
) {
    queue_scan_request_inner(pending, Some(library_id), None, None, Some(dir), true).await;
}

fn coalesce_full_scan(
    requests: impl IntoIterator<Item = PendingScan>,
    refresh: Option<ScheduledRefresh>,
    token: Option<Arc<()>>,
) -> PendingScan {
    let mut merged = PendingScan {
        full_scan: true,
        ..PendingScan::default()
    };
    for request in requests {
        merged.has_non_scheduled_work |= request.has_non_scheduled_work;
        if merged.refresh.is_none() && request.refresh.is_some() {
            merged.refresh = request.refresh;
            merged.refresh_token = request.refresh_token;
        }
        extend_changed_sidecars_bounded(&mut merged.changed_sidecars, request.changed_sidecars);
    }
    merged.merge_work(refresh, token);
    merged
}

fn batch_covers_path(batch: &PendingScan, path: &Path, collapsed_dir: &Path) -> bool {
    batch.incremental_paths.iter().any(|existing| {
        existing == path || (batch.collapsed && existing.as_path() == collapsed_dir)
    })
}

fn promote_to_full_scan(
    requests: &mut VecDeque<PendingScan>,
    library_id: i64,
    refresh: Option<ScheduledRefresh>,
    token: Option<Arc<()>>,
    path: &Path,
) {
    warn!(
        library_id,
        "Incremental scan capacity reached, scheduling library reconciliation"
    );
    let mut full = coalesce_full_scan(requests.drain(..), refresh, token);
    record_changed_sidecar_bounded(&mut full.changed_sidecars, path);
    requests.push_back(full);
}

// One admission can add at most one distinct directory. Partition sidecars
// only after admission succeeds so promotion cannot discard an overflow hint.
fn collapse_tail(request: &mut PendingScan, can_split: bool) -> Result<Option<PendingScan>, ()> {
    let mut dirs = collapse_exact_incremental_dirs(&mut request.incremental_paths);
    request.collapsed = true;
    if dirs.len() <= MAX_INCREMENTAL_SCAN_PATHS {
        request.incremental_paths = dirs;
        return Ok(None);
    }
    if !can_split {
        return Err(());
    }
    let all = dirs.iter().cloned().collect();
    let tail = dirs.split_off(MAX_INCREMENTAL_SCAN_PATHS);
    let sidecars = std::mem::take(&mut request.changed_sidecars);
    request.changed_sidecars = partition_sidecars_for_chunk(&sidecars, &dirs, &all);
    request.incremental_paths = dirs;
    Ok(Some(PendingScan {
        has_non_scheduled_work: true,
        collapsed: true,
        changed_sidecars: partition_sidecars_for_chunk(&sidecars, &tail, &all),
        incremental_paths: tail,
        ..PendingScan::default()
    }))
}

fn enqueue_library_incremental_path(
    queue: &mut PendingScanQueue,
    library_id: i64,
    refresh: Option<ScheduledRefresh>,
    token: Option<Arc<()>>,
    path: PathBuf,
) {
    let total_available = queue.total_incremental_batches() < queue.max_total_batches;
    let max_per_lib = queue.max_batches_per_library;
    let requests = queue.queue_for(Some(library_id));
    let can_append = requests.len() < max_per_lib && total_available;
    let dir = collapse_incremental_target_dir(&path);
    if let Some(existing) = requests
        .iter_mut()
        .find(|batch| batch.full_scan || batch_covers_path(batch, &path, &dir))
    {
        existing.merge_work(refresh, token);
        record_changed_sidecar_bounded(&mut existing.changed_sidecars, &path);
        return;
    }

    let Some(tail) = requests
        .back_mut()
        .filter(|batch| !batch.manual_metadata_refresh)
    else {
        if !can_append {
            return promote_to_full_scan(requests, library_id, refresh, token, &path);
        }
        let mut next = PendingScan::default();
        next.merge_work(refresh, token);
        record_changed_sidecar_bounded(&mut next.changed_sidecars, &path);
        next.incremental_paths.push(path);
        requests.push_back(next);
        return;
    };
    if tail.collapsed && tail.incremental_paths.len() == MAX_INCREMENTAL_SCAN_PATHS {
        if !can_append {
            return promote_to_full_scan(requests, library_id, refresh, token, &path);
        }
        let mut next = PendingScan {
            collapsed: true,
            incremental_paths: vec![dir],
            ..PendingScan::default()
        };
        next.merge_work(refresh, token);
        record_changed_sidecar_bounded(&mut next.changed_sidecars, &path);
        requests.push_back(next);
        return;
    }

    tail.merge_work(refresh, token);
    record_changed_sidecar_bounded(&mut tail.changed_sidecars, &path);
    tail.incremental_paths
        .push(if tail.collapsed { dir } else { path.clone() });
    if tail.incremental_paths.len() > MAX_INCREMENTAL_SCAN_PATHS {
        match collapse_tail(tail, can_append) {
            Ok(Some(next)) => requests.push_back(next),
            Ok(None) => {}
            Err(()) => promote_to_full_scan(requests, library_id, None, None, &path),
        }
    }
}

fn enqueue_library_manual_directory_refresh(
    queue: &mut PendingScanQueue,
    library_id: i64,
    refresh: Option<ScheduledRefresh>,
    token: Option<Arc<()>>,
    dir: PathBuf,
) {
    let total_available = queue.total_incremental_batches() < queue.max_total_batches;
    let max_per_lib = queue.max_batches_per_library;
    let requests = queue.queue_for(Some(library_id));
    if let Some(existing) = requests.iter_mut().find(|batch| {
        batch.full_scan
            || (batch.manual_metadata_refresh
                && batch
                    .incremental_paths
                    .iter()
                    .any(|existing| dir.starts_with(existing)))
    }) {
        existing.merge_work(refresh, token);
        return;
    }
    if let Some(tail) = requests.back_mut()
        && tail.manual_metadata_refresh
        && tail.incremental_paths.len() < MAX_INCREMENTAL_SCAN_PATHS
    {
        tail.merge_work(refresh, token);
        tail.incremental_paths.push(dir);
        return;
    }
    if requests.len() >= max_per_lib || !total_available {
        return promote_to_full_scan(requests, library_id, refresh, token, &dir);
    }
    let mut next = PendingScan {
        manual_metadata_refresh: true,
        incremental_paths: vec![dir],
        ..PendingScan::default()
    };
    next.merge_work(refresh, token);
    requests.push_back(next);
}

pub async fn queue_scan_request_with_path(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: Option<i64>,
    refresh: Option<ScheduledRefresh>,
    incremental_path: Option<PathBuf>,
) {
    queue_scan_request_inner(pending, library_id, refresh, None, incremental_path, false).await;
}

pub(super) async fn queue_scan_request_inner(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: Option<i64>,
    refresh: Option<ScheduledRefresh>,
    token: Option<Arc<()>>,
    incremental_path: Option<PathBuf>,
    manual_metadata_refresh: bool,
) -> bool {
    let mut pending = pending.lock().await;
    if pending.is_closed() {
        if let Some(refresh) = refresh {
            let _ = refresh
                .completion
                .send(Err(SHUTDOWN_SCAN_WORKER_STOPPED_ERR.to_string()));
        }
        return false;
    }
    if refresh.as_ref().is_some_and(|r| r.completion.is_closed()) {
        return true;
    }
    let Some(lib_id) = library_id else {
        let mut merged = coalesce_full_scan(
            pending
                .drain_all_ordered()
                .into_iter()
                .flat_map(|(_, requests)| requests),
            refresh,
            token,
        );
        if let Some(path) = incremental_path.as_deref() {
            record_changed_sidecar_bounded(&mut merged.changed_sidecars, path);
        }
        pending.queue_for(None).push_back(merged);
        return true;
    };
    if let Some(global) = pending
        .requests
        .get_mut(&None)
        .and_then(|scans| scans.front_mut())
    {
        global.merge_work(refresh, token);
        if let Some(path) = incremental_path.as_deref() {
            record_changed_sidecar_bounded(&mut global.changed_sidecars, path);
        }
        return true;
    }
    match incremental_path {
        Some(path) if manual_metadata_refresh => {
            enqueue_library_manual_directory_refresh(&mut pending, lib_id, refresh, token, path);
        }
        Some(path) => enqueue_library_incremental_path(&mut pending, lib_id, refresh, token, path),
        None => {
            let requests = pending.queue_for(Some(lib_id));
            let merged = coalesce_full_scan(requests.drain(..), refresh, token);
            requests.push_back(merged);
        }
    }
    true
}

#[cfg(any(test, feature = "test-support"))]
pub async fn take_scan_request(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
) -> Option<ScanRequest> {
    take_next_runnable_scan_request(pending, &HashMap::new()).await
}

pub async fn take_next_runnable_scan_request(
    pending: &tokio::sync::Mutex<PendingScanQueue>,
    active_libraries: &HashMap<Option<i64>, tokio::task::Id>,
) -> Option<ScanRequest> {
    if active_libraries.contains_key(&None) {
        return None;
    }
    let mut pending = pending.lock().await;
    let library_id = if pending.requests.contains_key(&None) {
        if !active_libraries.is_empty() {
            return None;
        }
        None
    } else {
        Some(pending.pop_next_runnable_library(active_libraries)?)
    };
    let (request, has_more) = {
        let requests = pending.requests.get_mut(&library_id)?;
        let request = requests.pop_front()?;
        (request, !requests.is_empty())
    };
    if has_more {
        if let Some(id) = library_id {
            pending.record_library_queued(id);
        }
    } else {
        pending.requests.remove(&library_id);
    }
    let incremental_paths =
        (library_id.is_some() && !request.full_scan && !request.incremental_paths.is_empty())
            .then(|| request.incremental_paths.into_iter().collect());
    Some(ScanRequest {
        library_id,
        refresh: request.refresh,
        has_non_scheduled_work: request.has_non_scheduled_work,
        incremental_paths,
        collapsed: request.collapsed,
        manual_metadata_refresh: request.full_scan || request.manual_metadata_refresh,
        changed_sidecars: request.changed_sidecars,
    })
}

#[cfg(test)]
#[path = "tests/scan_queue.rs"]
mod tests;
