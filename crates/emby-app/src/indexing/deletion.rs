//! Protected realtime deletion, budgeted chunk writes and scoped retries.

use super::dispatcher::InterruptedScans;
use super::event_router::{back_off_event_root, record_library_interrupted};
use super::scan::remove_deleted_media_cache;
use super::scan_queue::{PendingScanQueue, queue_incremental_scan_request, queue_scan_request};
use super::{IndexingService, ensure_delete_settings};
use crate::runtime::IndexingState;
use crate::workers::{DeletedMediaEvent, flush_deleted_media_events, record_deleted_media_event};
use emby_core::concurrency::{lock_unpoisoned, wait_for_shutdown};
use emby_core::state::{FsEvent, FsEventKind, PathProtectionHandle};
use emby_db::{
    models::LibraryRow,
    repo::{items, libraries},
};
use emby_library::ingestion::is_directory_container;
use emby_library::mount::{
    DeleteBudgetGuard, DeleteLimits, SharedMountProtection, path_backed_off, probe_path_exists,
    with_mount_protection,
};
use emby_library::realtime::{PathMissingOutcome, PendingRename, RealtimeDeleteProtection};
use emby_library::targets::is_sidecar_file;
use std::collections::{HashMap, HashSet};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tracing::{debug, warn};

pub(super) const DELETE_RETRY_INTERVAL: Duration = Duration::from_secs(5);
const MAX_FAILED_DELETE_RETRIES: usize = 128;
const MAX_DELETE_RETRY_ATTEMPTS: u8 = 3;

const REALTIME_DELETE_CHUNK_SIZE: usize = crate::indexing::cloud::DIRECTORY_DELETE_DIRECT_LIMIT;

pub struct PendingDeleteRetry {
    pub(super) library_id: Option<i64>,
    pub(super) path: PathBuf,
    pub(super) attempts: u8,
    pub(super) retry_at: std::time::Instant,
}

pub(super) struct FailedDeleteRetry {
    library_id: i64,
    path: PathBuf,
    next_attempt: u8,
    retryable: bool,
    error_message: String,
}

#[derive(Default)]
pub(super) struct BatchMutationEffects {
    pub(super) needs_reconciliation: bool,
    pub(super) rescan_paths: Vec<PathBuf>,
    pub(super) deleted_events: Vec<DeletedMediaEvent>,
    pub(super) failed_retries: Vec<FailedDeleteRetry>,
}

impl BatchMutationEffects {
    pub(super) fn failed(
        &mut self,
        library_id: i64,
        path: impl Into<PathBuf>,
        attempt: u8,
        error: &emby_db::DbError,
    ) {
        self.failed_retries.push(FailedDeleteRetry {
            library_id,
            path: path.into(),
            next_attempt: attempt.saturating_add(1),
            retryable: error.is_retryable_db_error(),
            error_message: error.to_string(),
        });
    }

    pub(super) fn flush_retries(
        &mut self,
        retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    ) {
        for failure in self.failed_retries.drain(..) {
            enqueue_delete_retry_classified(
                failure.retryable,
                &failure.error_message,
                retries,
                Some(failure.library_id),
                failure.path,
                failure.next_attempt,
            );
        }
    }
}

/// Borrow exactly the registration and watcher guards of a fallback move.
/// Ordinary deletes have no exemption, even inside a mixed mutation batch.
#[derive(Clone, Copy)]
pub(super) struct DeleteContext<'a> {
    pub(super) mount: &'a SharedMountProtection,
    pub(super) own: Option<&'a PendingRename<'a>>,
    pub(super) handles: &'a [PathProtectionHandle],
    pub(super) shutdown: Option<&'a watch::Receiver<bool>>,
    pub(super) jobs_shutdown: Option<&'a watch::Receiver<bool>>,
}

impl<'a> DeleteContext<'a> {
    pub(super) fn ordinary(mount: &'a SharedMountProtection) -> Self {
        Self {
            mount,
            own: None,
            handles: &[],
            shutdown: None,
            jobs_shutdown: None,
        }
    }

    fn defer(self, library_id: i64, path: &Path, effects: &mut BatchMutationEffects) -> bool {
        let blocked = with_mount_protection(self.mount, |guard| {
            guard.rename_blocks_deletion(library_id, path, self.own, self.handles)
        });
        effects.needs_reconciliation |= blocked;
        blocked
    }

    fn blocked(
        self,
        protection: &RealtimeDeleteProtection<'_>,
        path: &Path,
        deferred: &mut bool,
    ) -> bool {
        let blocked = protection.rename_blocks_deletion(path, self.own, self.handles);
        *deferred |= blocked;
        blocked
    }

    // The reservation API polls this future after the inventory and witness
    // reads. A move arriving during those reads must not trip the breaker.
    async fn limits(
        self,
        state: &IndexingService,
        protection: &RealtimeDeleteProtection<'_>,
        paths: &[&Path],
        deferred: &mut bool,
    ) -> Option<DeleteLimits> {
        let limits = current_delete_limits(state).await?;
        if paths
            .iter()
            .any(|path| self.blocked(protection, path, deferred))
        {
            return None;
        }
        Some(limits)
    }
}

enum DeleteTarget<T> {
    Indexed(T),
    Directory,
    Sidecar,
    UnindexedMedia,
}

fn classify_delete_target<T>(
    path: &Path,
    row: Option<T>,
    item_type: impl Fn(&T) -> &str,
) -> DeleteTarget<T> {
    match row {
        Some(row) if !is_directory_container(item_type(&row)) => DeleteTarget::Indexed(row),
        Some(_) => DeleteTarget::Directory,
        None if emby_scanner::formats::is_media_file(path) => DeleteTarget::UnindexedMedia,
        None if is_sidecar_file(path) => DeleteTarget::Sidecar,
        // An unknown path may be an unindexed directory with indexed children.
        None => DeleteTarget::Directory,
    }
}

pub(super) fn append_delete_retries(
    shared: &Arc<std::sync::Mutex<std::collections::VecDeque<PendingDeleteRetry>>>,
    local: std::collections::VecDeque<PendingDeleteRetry>,
) {
    if local.is_empty() {
        return;
    }
    let mut retries = lock_unpoisoned(shared);
    for retry in local {
        if retries.len() >= MAX_FAILED_DELETE_RETRIES {
            retries.pop_front();
        }
        retries.push_back(retry);
    }
}

fn enqueue_delete_retry(
    error: emby_db::DbError,
    retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    library_id: Option<i64>,
    path: PathBuf,
    next_attempt: u8,
) {
    enqueue_delete_retry_classified(
        error.is_retryable_db_error(),
        &error,
        retries,
        library_id,
        path,
        next_attempt,
    );
}

fn enqueue_delete_retry_classified(
    retryable: bool,
    error: &dyn std::fmt::Display,
    retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    library_id: Option<i64>,
    path: PathBuf,
    next_attempt: u8,
) {
    if !retryable {
        warn!(library_id, path=%path.display(), %error, "Realtime deletion failed permanently");
        return;
    }
    if next_attempt > MAX_DELETE_RETRY_ATTEMPTS {
        warn!(
            path = %path.display(),
            %error, "Dropping realtime deletion event after {MAX_DELETE_RETRY_ATTEMPTS} failed DB retries"
        );
        return;
    }
    warn!(library_id, path=%path.display(), next_attempt, %error, "Retrying realtime deletion after transient database error");
    if retries.len() >= MAX_FAILED_DELETE_RETRIES {
        retries.pop_front();
    }
    let delay = DELETE_RETRY_INTERVAL.saturating_mul(u32::from(next_attempt));
    retries.push_back(PendingDeleteRetry {
        library_id,
        path,
        attempts: next_attempt,
        retry_at: std::time::Instant::now() + delay,
    });
}

pub(super) async fn emit_deleted_media_event(
    state: &IndexingService,
    deleted_media_tx: &mpsc::Sender<DeletedMediaEvent>,
    removed: DeletedMediaEvent,
) {
    if let Err(error) = deleted_media_tx.send(removed).await {
        warn!("Deleted-media refresh worker stopped unexpectedly");
        let mut fallback = std::collections::HashMap::new();
        record_deleted_media_event(&mut fallback, error.0);
        flush_deleted_media_events(state, &mut fallback).await;
    }
}

pub(super) async fn sidecar_parent_exists(
    state: &IndexingService,
    library_id: i64,
    path: &Path,
    mount_protection: &SharedMountProtection,
) -> std::io::Result<bool> {
    let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) else {
        return Ok(false);
    };
    let result = probe_path_exists(parent).await;
    if let Err(error) = &result {
        if error.kind() == ErrorKind::TimedOut {
            back_off_event_root(state, mount_protection, Some(library_id), path).await;
        }
        warn!(library_id, path = %parent.display(), %error, "Cannot inspect sidecar parent");
    }
    result
}

async fn current_delete_limits(state: &IndexingService) -> Option<DeleteLimits> {
    if !ensure_delete_settings(state).await {
        return None;
    }
    state.runtime_config.read().await.delete_limits()
}

/// Unified realtime deletion handler shared by CloudDrive2 push events and
/// native filesystem watchers, enforcing mount health, delete-ratio safety
/// ceilings, library-scoped echo suppression, and bounded retries on DB errors.
#[allow(clippy::too_many_arguments)]
pub async fn handle_deleted_fs_event(
    state: &IndexingService,
    library_id: Option<i64>,
    path: &Path,
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
    scan_notify: &tokio::sync::Notify,
    deleted_media_tx: &mpsc::Sender<DeletedMediaEvent>,
    delete_retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    attempt: u8,
    mount_protection: &SharedMountProtection,
) {
    if let Some((id, effects)) = process_deleted_fs_event(
        state,
        library_id,
        path,
        delete_retries,
        attempt,
        DeleteContext::ordinary(mount_protection),
    )
    .await
    {
        flush_single_delete_effects(
            state,
            id,
            pending_scans,
            scan_notify,
            deleted_media_tx,
            delete_retries,
            effects,
        )
        .await;
    }
}

pub(super) async fn process_deleted_fs_event(
    state: &IndexingService,
    library_id: Option<i64>,
    path: &Path,
    delete_retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    attempt: u8,
    context: DeleteContext<'_>,
) -> Option<(i64, BatchMutationEffects)> {
    // Resolve an unscoped event once, then use the same gated path and scan
    // queue as a scoped delete. Sending a deferred refresh back into the raw
    // watcher channel here can deadlock a saturated debounce/router pipeline.
    let lib_id = match library_id {
        Some(id) => id,
        None => match lookup_deleted_media_row(state, None, &path.to_string_lossy(), false).await {
            Ok(Some(row)) => row.library_id,
            Err(DeletedMediaRemovalOutcome::Failed(error)) => {
                enqueue_delete_retry(
                    error,
                    delete_retries,
                    None,
                    path.to_path_buf(),
                    attempt.saturating_add(1),
                );
                return None;
            }
            Ok(None) | Err(_) => return None,
        },
    };
    if state.indexing.was_recently_deleted_by_app(lib_id, path)
        || path_backed_off(context.mount, path)
    {
        return None;
    }

    let mut effects = BatchMutationEffects::default();
    let scan_lock = state.indexing.library_scan_lock(lib_id);
    let Some(_mutation) = wait_with_shutdown(
        scan_lock.lock(),
        context.shutdown.cloned().as_mut(),
        context.jobs_shutdown.cloned().as_mut(),
    )
    .await
    else {
        effects.needs_reconciliation = true;
        return Some((lib_id, effects));
    };
    match libraries::get_by_id(&state.db, lib_id).await {
        Ok(Some(library)) if !library.is_virtual() => {
            delete_single_path_locked(state, &library, path, attempt, context, &mut effects, None)
                .await;
        }
        Ok(_) => {}
        Err(error) => effects.failed(lib_id, path, attempt, &error),
    }
    Some((lib_id, effects))
}

pub(super) async fn flush_single_delete_effects(
    state: &IndexingService,
    lib_id: i64,
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
    scan_notify: &tokio::sync::Notify,
    deleted_media_tx: &mpsc::Sender<DeletedMediaEvent>,
    delete_retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    mut effects: BatchMutationEffects,
) {
    effects.flush_retries(delete_retries);
    for removed in effects.deleted_events {
        emit_deleted_media_event(state, deleted_media_tx, removed).await;
    }
    if effects.needs_reconciliation || !effects.rescan_paths.is_empty() {
        if effects.needs_reconciliation {
            queue_scan_request(pending_scans, Some(lib_id), None).await;
        }
        for path in effects.rescan_paths {
            queue_incremental_scan_request(pending_scans, lib_id, path).await;
        }
        scan_notify.notify_one();
    }
}

/// Check the entire directory against the library's rolling ceiling before
/// deleting any descendants, including when the candidate list spans pages.
pub async fn handle_deleted_directory_event(
    state: &IndexingService,
    library_id: i64,
    dir_path: &Path,
    deleted_media_tx: &mpsc::Sender<DeletedMediaEvent>,
    delete_retries: &mut std::collections::VecDeque<PendingDeleteRetry>,
    attempt: u8,
    mount_protection: &SharedMountProtection,
) {
    let mut effects = BatchMutationEffects::default();
    let result = {
        let scan_lock = state.indexing.library_scan_lock(library_id);
        let _mutation = scan_lock.lock().await;
        match libraries::get_by_id(&state.db, library_id).await {
            Ok(Some(library)) if !library.is_virtual() => delete_directory_descendants_locked(
                state,
                &library,
                dir_path,
                DeleteContext::ordinary(mount_protection),
                &mut effects,
            )
            .await
            .map(|_| ()),
            Ok(_) => Ok(()),
            Err(error) => Err(error),
        }
    };
    // Emit DeletedMediaEvents for any committed chunks AFTER dropping library_scan_lock.
    if effects.needs_reconciliation {
        request_deferred_scan(state, library_id, dir_path).await;
    }
    for removed in effects.deleted_events {
        emit_deleted_media_event(state, deleted_media_tx, removed).await;
    }
    if let Err(error) = result {
        enqueue_delete_retry(
            error,
            delete_retries,
            Some(library_id),
            dir_path.to_path_buf(),
            attempt.saturating_add(1),
        );
    }
}

async fn request_deferred_scan(state: &IndexingService, library_id: i64, path: &Path) {
    let event = FsEvent {
        library_id: Some(library_id),
        path: path.to_owned(),
        kind: FsEventKind::ManualRefresh,
    };
    if let Err(error) = state.indexing.fs_event_tx.send(event).await {
        warn!(library_id, %error, "Could not queue reconciliation after a protected deletion");
    }
}

pub(super) async fn delete_single_path_locked(
    state: &IndexingService,
    library: &LibraryRow,
    path: &Path,
    attempt: u8,
    context: DeleteContext<'_>,
    effects: &mut BatchMutationEffects,
    mut interrupted: Option<&mut InterruptedScans>,
) {
    let id = library.id;
    if state.indexing.is_library_import_active(id)
        || state.indexing.was_recently_deleted_by_app(id, path)
        || path_backed_off(context.mount, path)
        || context.defer(id, path, effects)
    {
        return;
    }
    let capture = state.events.has_deleted_webhook_subscribers();
    let row =
        match lookup_deleted_media_row(state, Some(id), &path.to_string_lossy(), capture).await {
            Ok(row) => row,
            Err(DeletedMediaRemovalOutcome::Failed(error)) => {
                effects.failed(id, path, attempt, &error);
                return;
            }
            Err(_) => return,
        };
    match classify_delete_target(path, row, |row| &row.r#type) {
        DeleteTarget::UnindexedMedia => {}
        DeleteTarget::Sidecar => {
            if let Ok(true) = sidecar_parent_exists(state, id, path, context.mount).await {
                effects.rescan_paths.push(path.to_owned());
            }
        }
        DeleteTarget::Directory => {
            delete_directory_locked(
                state,
                library,
                path,
                attempt,
                context,
                effects,
                &mut interrupted,
            )
            .await;
        }
        DeleteTarget::Indexed(row) => {
            match remove_indexed_media_row_locked(
                state,
                library,
                row,
                path,
                context,
                capture,
                &mut effects.needs_reconciliation,
            )
            .await
            {
                DeletedMediaRemovalOutcome::Removed(removed) => {
                    effects.deleted_events.push(removed)
                }
                DeletedMediaRemovalOutcome::Failed(error) => {
                    effects.failed(id, path, attempt, &error)
                }
                _ => {}
            }
        }
    }
}

async fn delete_directory_locked(
    state: &IndexingService,
    library: &LibraryRow,
    path: &Path,
    attempt: u8,
    context: DeleteContext<'_>,
    effects: &mut BatchMutationEffects,
    interrupted: &mut Option<&mut InterruptedScans>,
) -> bool {
    match delete_directory_descendants_locked(state, library, path, context, effects).await {
        Ok(true) => {
            effects.needs_reconciliation |= interrupted.is_none();
            record_library_interrupted(interrupted, library.id);
            true
        }
        Ok(false) => false,
        Err(error) => {
            effects.failed(library.id, path, attempt, &error);
            false
        }
    }
}

async fn partition_delete_batch_paths(
    state: &IndexingService,
    library_id: i64,
    unique_paths: &[(PathBuf, u8)],
    mount_protection: &SharedMountProtection,
    effects: &mut BatchMutationEffects,
) -> (Vec<(items::DeleteCandidateRow, u8)>, Vec<(PathBuf, u8)>) {
    let mut indexed_files = Vec::new();
    let mut directory_targets = Vec::new();
    for chunk in unique_paths.chunks(REALTIME_DELETE_CHUNK_SIZE) {
        let path_strings: Vec<String> = chunk
            .iter()
            .map(|(p, _)| p.to_string_lossy().into_owned())
            .collect();
        let rows =
            match items::delete_candidates_by_paths(&state.db, library_id, &path_strings).await {
                Ok(rows) => rows,
                Err(error) => {
                    for (path, attempt) in chunk {
                        effects.failed(library_id, path.as_path(), *attempt, &error);
                    }
                    continue;
                }
            };
        let mut by_path: HashMap<String, items::DeleteCandidateRow> = rows
            .into_iter()
            .map(|row| (row.path.clone(), row))
            .collect();
        for ((path, attempt), path_str) in chunk.iter().zip(path_strings) {
            match classify_delete_target(path, by_path.remove(&path_str), |row| &row.item_type) {
                DeleteTarget::Indexed(row) => indexed_files.push((row, *attempt)),
                DeleteTarget::Directory => directory_targets.push((path.clone(), *attempt)),
                DeleteTarget::UnindexedMedia => {}
                DeleteTarget::Sidecar => {
                    if let Ok(true) =
                        sidecar_parent_exists(state, library_id, path, mount_protection).await
                    {
                        effects.rescan_paths.push(path.clone());
                    }
                }
            }
        }
    }
    (indexed_files, directory_targets)
}

fn is_shutdown_signaled(
    shutdown_rx: Option<&watch::Receiver<bool>>,
    jobs_shutdown_rx: Option<&watch::Receiver<bool>>,
) -> bool {
    shutdown_rx.is_some_and(|rx| *rx.borrow()) || jobs_shutdown_rx.is_some_and(|rx| *rx.borrow())
}

async fn wait_optional_shutdown(rx: Option<&mut watch::Receiver<bool>>) {
    match rx {
        Some(rx) => wait_for_shutdown(rx).await,
        None => std::future::pending().await,
    }
}

async fn wait_with_shutdown<T>(
    work: impl Future<Output = T>,
    shutdown: Option<&mut watch::Receiver<bool>>,
    jobs_shutdown: Option<&mut watch::Receiver<bool>>,
) -> Option<T> {
    tokio::select! {
        biased;
        _ = wait_optional_shutdown(shutdown) => None,
        _ = wait_optional_shutdown(jobs_shutdown) => None,
        outcome = work => Some(outcome),
    }
}

struct ProbedDeleteCandidates<T> {
    confirmed: Vec<T>,
    interrupted: bool,
    timed_out_roots: HashSet<PathBuf>,
}

#[allow(clippy::too_many_arguments)]
async fn probe_delete_candidates_with<T, F, Fut>(
    items: Vec<T>,
    protection: &RealtimeDeleteProtection<'_>,
    library_id: i64,
    indexing: &IndexingState,
    shutdown_rx: Option<&watch::Receiver<bool>>,
    jobs_shutdown_rx: Option<&watch::Receiver<bool>>,
    path_of: impl Fn(&T) -> (&Path, &str),
    mut probe_fn: F,
) -> ProbedDeleteCandidates<T>
where
    F: FnMut(PathBuf) -> Fut,
    Fut: Future<Output = PathMissingOutcome>,
{
    let mut confirmed: Vec<T> = Vec::with_capacity(items.len());
    let mut timed_out_roots: HashSet<PathBuf> = HashSet::new();
    let mut shutdown = shutdown_rx.cloned();
    let mut jobs_shutdown = jobs_shutdown_rx.cloned();
    let mut interrupted = false;

    for item in items {
        if is_shutdown_signaled(shutdown.as_ref(), jobs_shutdown.as_ref()) {
            interrupted = true;
            break;
        }
        let (path, item_type) = path_of(&item);
        if is_directory_container(item_type)
            || indexing.was_recently_deleted_by_app(library_id, path)
            || timed_out_roots
                .iter()
                .any(|failed| path.starts_with(failed))
        {
            continue;
        }
        let root = protection.root_for_path(path).map(Path::to_path_buf);
        if root
            .as_deref()
            .is_some_and(|r| protection.is_root_backed_off(r))
        {
            continue;
        }
        let probe_path = path.to_path_buf();
        let Some(outcome) = wait_with_shutdown(
            probe_fn(probe_path),
            shutdown.as_mut(),
            jobs_shutdown.as_mut(),
        )
        .await
        else {
            interrupted = true;
            break;
        };
        match outcome {
            PathMissingOutcome::Missing => confirmed.push(item),
            PathMissingOutcome::Present
            | PathMissingOutcome::Unconfirmed {
                timed_out: false, ..
            } => {}
            PathMissingOutcome::Unconfirmed {
                root: failed_root,
                timed_out: true,
            } => {
                if let Some(failed) = failed_root.or(root) {
                    confirmed.retain(|kept| !path_of(kept).0.starts_with(&failed));
                    timed_out_roots.insert(failed);
                }
            }
        }
    }

    ProbedDeleteCandidates {
        confirmed,
        interrupted,
        timed_out_roots,
    }
}

/// Batched realtime file deletion (`M3-OPT-1`): confirms missing files BEFORE
/// reserving delete budget so stale events never trip the circuit breaker, then
/// processes chunks of up to `REALTIME_DELETE_CHUNK_SIZE` (200) items with 1
/// mount/sentinel/witness check and 1 batched DB transaction per chunk.
#[allow(clippy::too_many_arguments)]
pub(super) async fn delete_file_batch_locked(
    state: &IndexingService,
    library: &LibraryRow,
    batch: Vec<(PathBuf, u8)>,
    mount_protection: &SharedMountProtection,
    effects: &mut BatchMutationEffects,
    shutdown_rx: Option<&watch::Receiver<bool>>,
    jobs_shutdown_rx: Option<&watch::Receiver<bool>>,
    mut interrupted: Option<&mut InterruptedScans>,
) {
    if state.indexing.is_library_import_active(library.id) {
        return;
    }
    let context = DeleteContext {
        shutdown: shutdown_rx,
        jobs_shutdown: jobs_shutdown_rx,
        ..DeleteContext::ordinary(mount_protection)
    };
    if let [(path, attempt)] = batch.as_slice() {
        delete_single_path_locked(
            state,
            library,
            path,
            *attempt,
            context,
            effects,
            interrupted,
        )
        .await;
        return;
    }

    let library_id = library.id;
    let mut unique_paths: Vec<(PathBuf, u8)> = Vec::with_capacity(batch.len());
    let mut seen: HashMap<PathBuf, usize> = HashMap::with_capacity(batch.len());
    for (path, attempt) in batch {
        if state
            .indexing
            .was_recently_deleted_by_app(library_id, &path)
            || path_backed_off(mount_protection, &path)
            || context.defer(library_id, &path, effects)
        {
            continue;
        }
        if let Some(&idx) = seen.get(&path) {
            unique_paths[idx].1 = unique_paths[idx].1.min(attempt);
        } else {
            seen.insert(path.clone(), unique_paths.len());
            unique_paths.push((path, attempt));
        }
    }
    if unique_paths.is_empty() {
        return;
    }

    let (indexed_files, directory_targets) =
        partition_delete_batch_paths(state, library_id, &unique_paths, mount_protection, effects)
            .await;

    if !indexed_files.is_empty() {
        let stopped = execute_batched_indexed_file_deletes_locked(
            state,
            library,
            indexed_files,
            mount_protection,
            effects,
            shutdown_rx,
            jobs_shutdown_rx,
            interrupted.as_deref_mut(),
        )
        .await;
        if stopped {
            return;
        }
    }

    for (dir_path, attempt) in directory_targets {
        if is_shutdown_signaled(shutdown_rx, jobs_shutdown_rx) {
            record_library_interrupted(&mut interrupted, library_id);
            break;
        }
        if delete_directory_locked(
            state,
            library,
            &dir_path,
            attempt,
            context,
            effects,
            &mut interrupted,
        )
        .await
        {
            break;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_batched_indexed_file_deletes_locked(
    state: &IndexingService,
    library: &LibraryRow,
    indexed_files: Vec<(items::DeleteCandidateRow, u8)>,
    mount_protection: &SharedMountProtection,
    effects: &mut BatchMutationEffects,
    shutdown_rx: Option<&watch::Receiver<bool>>,
    jobs_shutdown_rx: Option<&watch::Receiver<bool>>,
    mut interrupted: Option<&mut InterruptedScans>,
) -> bool {
    let raw_paths: Vec<&Path> = indexed_files
        .iter()
        .map(|(row, _)| Path::new(&row.path))
        .collect();
    let Some(protection) =
        RealtimeDeleteProtection::for_library_paths(mount_protection, library, &raw_paths).await
    else {
        return false;
    };
    let valid_files: Vec<(items::DeleteCandidateRow, u8)> = indexed_files
        .into_iter()
        .filter(|(row, _)| protection.contains_path(Path::new(&row.path)))
        .collect();
    if valid_files.is_empty() {
        return false;
    }

    // Confirm missing paths BEFORE reserving delete budget so stale events on
    // still-present files never trip the 10-minute circuit breaker and timed-out
    // roots are backed off and dropped before touching the database.
    let protection_ref = &protection;
    let probed = probe_delete_candidates_with(
        valid_files,
        protection_ref,
        library.id,
        &state.indexing,
        shutdown_rx,
        jobs_shutdown_rx,
        |(row, _)| (Path::new(&row.path), &row.item_type),
        |path| async move { protection_ref.probe_path_missing(&path).await },
    )
    .await;
    if probed.interrupted {
        record_library_interrupted(&mut interrupted, library.id);
        return true;
    }
    let context = DeleteContext {
        shutdown: shutdown_rx,
        jobs_shutdown: jobs_shutdown_rx,
        ..DeleteContext::ordinary(mount_protection)
    };
    let mut confirmed_files = probed.confirmed;
    confirmed_files.retain(|(row, _)| {
        !context.blocked(
            &protection,
            Path::new(&row.path),
            &mut effects.needs_reconciliation,
        )
    });
    if confirmed_files.is_empty() {
        return false;
    }

    let confirmed_paths: Vec<&Path> = confirmed_files
        .iter()
        .map(|(row, _)| Path::new(&row.path))
        .collect();
    let mut budget = match protection
        .reserve_batch(
            &state.db,
            &confirmed_paths,
            context.limits(
                state,
                &protection,
                &confirmed_paths,
                &mut effects.needs_reconciliation,
            ),
        )
        .await
    {
        Ok(Some(budget)) => budget,
        Ok(None) => return false,
        Err(error) => {
            for (row, attempt) in confirmed_files {
                effects.failed(library.id, row.path, attempt, &error);
            }
            return false;
        }
    };

    for (chunk_idx, chunk) in confirmed_files
        .chunks(REALTIME_DELETE_CHUNK_SIZE)
        .enumerate()
    {
        if is_shutdown_signaled(shutdown_rx, jobs_shutdown_rx) {
            record_library_interrupted(&mut interrupted, library.id);
            return true;
        }
        if budget.exhausted() {
            break;
        }
        if chunk_idx > 0 {
            let chunk_paths: Vec<&Path> =
                chunk.iter().map(|(row, _)| Path::new(&row.path)).collect();
            if !protection.check_chunk_health_for_paths(&chunk_paths).await {
                break;
            }
        }
        let chunk_reserved = chunk.len().min(budget.remaining());
        let rows: Vec<&items::DeleteCandidateRow> =
            chunk.iter().take(chunk_reserved).map(|(r, _)| r).collect();
        match execute_deleted_media_chunk_locked(
            state,
            library,
            &protection,
            &mut budget,
            &rows,
            chunk_reserved,
            chunk_idx > 0,
            context,
            &mut effects.needs_reconciliation,
        )
        .await
        {
            Ok(mut outcome) => {
                effects.deleted_events.append(&mut outcome.events);
                if outcome.interrupted {
                    record_library_interrupted(&mut interrupted, library.id);
                    return true;
                }
            }
            Err(error) => {
                // Only fail/retry the unfinished sub-scope (this failed chunk
                // and any later unstarted chunks); earlier committed chunks stay done.
                let start_offset = chunk_idx * REALTIME_DELETE_CHUNK_SIZE;
                for (row, attempt) in &confirmed_files[start_offset..] {
                    effects.failed(library.id, Path::new(&row.path), *attempt, &error);
                }
                break;
            }
        }
    }
    false
}

async fn deletion_webhook_snapshots(
    state: &IndexingService,
    library_id: i64,
    candidates: &[(i64, String)],
) -> Vec<emby_core::webhook::DeletedItemSummary> {
    if !state.events.has_deleted_webhook_subscribers()
        || state.indexing.is_library_import_active(library_id)
    {
        return Vec::new();
    }
    let ids: Vec<_> = candidates.iter().map(|(id, _)| *id).collect();
    match items::deletion_summaries(&state.db, &ids).await {
        Ok(summaries) => summaries,
        Err(error) => {
            warn!(library_id, %error, "Failed to load item snapshots for realtime library.deleted webhook");
            Vec::new()
        }
    }
}

#[derive(Default)]
struct DeletedChunkOutcome {
    events: Vec<DeletedMediaEvent>,
    interrupted: bool,
    had_timeout: bool,
}

#[allow(clippy::too_many_arguments)]
async fn execute_deleted_media_chunk_locked(
    state: &IndexingService,
    library: &LibraryRow,
    protection: &RealtimeDeleteProtection<'_>,
    budget: &mut DeleteBudgetGuard,
    rows: &[&items::DeleteCandidateRow],
    chunk_reserved: usize,
    reprobe: bool,
    context: DeleteContext<'_>,
    deferred: &mut bool,
) -> emby_db::DbResult<DeletedChunkOutcome> {
    let (confirmed_rows, had_timeout) = if reprobe {
        let probed = probe_delete_candidates_with(
            rows.to_vec(),
            protection,
            library.id,
            &state.indexing,
            context.shutdown,
            context.jobs_shutdown,
            |row| (Path::new(&row.path), &row.item_type),
            |path| async move { protection.probe_path_missing(&path).await },
        )
        .await;
        if probed.interrupted {
            return Ok(DeletedChunkOutcome {
                events: Vec::new(),
                interrupted: true,
                had_timeout: !probed.timed_out_roots.is_empty(),
            });
        }
        (probed.confirmed, !probed.timed_out_roots.is_empty())
    } else {
        let filtered: Vec<&items::DeleteCandidateRow> = rows
            .iter()
            .copied()
            .filter(|row| {
                let path = Path::new(&row.path);
                !is_directory_container(&row.item_type)
                    && !state.indexing.was_recently_deleted_by_app(library.id, path)
                    && !protection
                        .root_for_path(path)
                        .is_some_and(|root| protection.is_root_backed_off(root))
            })
            .collect();
        (filtered, false)
    };

    let mut candidates: Vec<(i64, String)> = Vec::with_capacity(confirmed_rows.len());
    let mut meta_by_id: HashMap<i64, (Option<i64>, Option<i64>)> =
        HashMap::with_capacity(confirmed_rows.len());
    for row in confirmed_rows {
        meta_by_id.insert(row.id, (row.season_id, row.series_id));
        candidates.push((row.id, row.path.clone()));
    }

    if candidates.is_empty() {
        budget.commit(
            chunk_reserved,
            &items::DeletedMediaCleanup::default(),
            &protection.roots,
        );
        return Ok(DeletedChunkOutcome {
            events: Vec::new(),
            interrupted: false,
            had_timeout,
        });
    }

    let mut summaries = deletion_webhook_snapshots(state, library.id, &candidates).await;

    // Snapshot reads above can overlap a newly queued native or cloud move.
    candidates.retain(|(_, path)| !context.blocked(protection, Path::new(path), deferred));
    let cleanup = items::delete_many_matching_paths(&state.db, library, &candidates).await?;
    budget.commit(chunk_reserved, &cleanup, &protection.roots);

    if cleanup.version_ids.is_empty() {
        return Ok(DeletedChunkOutcome {
            events: Vec::new(),
            interrupted: false,
            had_timeout,
        });
    }

    debug!(
        library_id = library.id,
        count = cleanup.version_ids.len(),
        "Auto-removed batched deleted media files"
    );
    remove_deleted_media_cache(state, &cleanup).await;

    let deleted_set: HashSet<i64> = cleanup.version_ids.iter().copied().collect();
    if !summaries.is_empty() && !state.indexing.is_library_import_active(library.id) {
        summaries.retain(|item| {
            deleted_set.contains(&item.id) && matches!(item.item_type.as_str(), "Movie" | "Episode")
        });
        if !summaries.is_empty() {
            state
                .events
                .emit_webhook(emby_core::webhook::WebhookEvent::LibraryDeleted {
                    library_id: library.id,
                    items: summaries,
                });
        }
    }

    let deleted_events = cleanup
        .version_ids
        .iter()
        .map(|&item_id| {
            let (season_id, series_id) = meta_by_id.get(&item_id).copied().unwrap_or((None, None));
            DeletedMediaEvent {
                library_id: library.id,
                item_id,
                season_id,
                series_id,
            }
        })
        .collect();
    Ok(DeletedChunkOutcome {
        events: deleted_events,
        interrupted: false,
        had_timeout,
    })
}

struct DirectoryDeletePage {
    candidates: Vec<(i64, String)>,
    next_cursor: Option<i64>,
}

async fn fetch_directory_delete_page(
    state: &IndexingService,
    library_id: i64,
    prefix: &str,
    cursor: Option<i64>,
) -> emby_db::DbResult<Option<DirectoryDeletePage>> {
    let chunk_size = REALTIME_DELETE_CHUNK_SIZE;
    let mut page = items::list_scoped_physical_paths_after(
        &state.db,
        library_id,
        &[prefix],
        cursor,
        (chunk_size + 1) as i64,
    )
    .await?;
    // Determine truncation before filtering app-deleted paths.
    let next_cursor = if page.len() > chunk_size {
        page.truncate(chunk_size);
        page.last().map(|(id, _)| *id)
    } else {
        None
    };
    page.retain(|(_, child)| {
        !state
            .indexing
            .was_recently_deleted_by_app(library_id, Path::new(child))
    });
    Ok(
        (next_cursor.is_some() || !page.is_empty()).then_some(DirectoryDeletePage {
            candidates: page,
            next_cursor,
        }),
    )
}

impl DeleteContext<'_> {
    async fn delete_directory_page(
        self,
        state: &IndexingService,
        library: &LibraryRow,
        protection: &RealtimeDeleteProtection<'_>,
        budget: &mut DeleteBudgetGuard,
        mut page: Vec<(i64, String)>,
        deferred: &mut bool,
    ) -> emby_db::DbResult<DeletedChunkOutcome> {
        page.truncate(budget.remaining());
        if page.is_empty() {
            return Ok(DeletedChunkOutcome::default());
        }
        let reserved = page.len();
        let paths: Vec<_> = page.iter().map(|(_, path)| path.clone()).collect();
        let rows = items::delete_candidates_by_paths(&state.db, library.id, &paths).await?;
        // A replacement at the same path does not belong to the approved page.
        let expected: HashMap<_, _> = page.into_iter().collect();
        let rows: Vec<_> = rows
            .iter()
            .filter(|row| expected.get(&row.id) == Some(&row.path))
            .collect();
        execute_deleted_media_chunk_locked(
            state, library, protection, budget, &rows, reserved, true, self, deferred,
        )
        .await
    }
}

/// Chunked directory descendant deletion (`M3-OPT-1`): caller ALREADY holds
/// `library_scan_lock(library.id)`. Reserves overall delete budget once, then
/// processes keyset chunks of `REALTIME_DELETE_CHUNK_SIZE` (200) items with 1
/// mount/sentinel/witness check and 1 batched DB transaction per chunk.
/// Returns `Ok(true)` when stopped early by shutdown.
async fn delete_directory_descendants_locked(
    state: &IndexingService,
    library: &LibraryRow,
    dir_path: &Path,
    context: DeleteContext<'_>,
    effects: &mut BatchMutationEffects,
) -> emby_db::DbResult<bool> {
    let library_id = library.id;
    if state.indexing.is_library_import_active(library_id)
        || context.defer(library_id, dir_path, effects)
    {
        return Ok(false);
    }
    let prefix = dir_path.to_string_lossy();
    let Some(mut page) = fetch_directory_delete_page(state, library_id, &prefix, None).await?
    else {
        return Ok(false);
    };
    let Some(protection) =
        RealtimeDeleteProtection::for_path(context.mount, library, dir_path).await
    else {
        return Ok(false);
    };
    if !protection.path_is_missing(dir_path).await {
        return Ok(false);
    }
    let missing_count = if page.next_cursor.is_some() {
        items::count_library_paths_under_prefix(&state.db, library_id, &prefix).await?
    } else {
        page.candidates.len()
    };
    if missing_count == 0
        || context.blocked(&protection, dir_path, &mut effects.needs_reconciliation)
    {
        return Ok(false);
    }
    let Some(mut budget) = protection
        .reserve(
            &state.db,
            dir_path,
            missing_count,
            context.limits(
                state,
                &protection,
                &[dir_path],
                &mut effects.needs_reconciliation,
            ),
        )
        .await?
    else {
        return Ok(false);
    };

    // New rows can appear between page reads. Never exceed the original approval.
    let max_pages = (missing_count / REALTIME_DELETE_CHUNK_SIZE).saturating_add(4);
    for page_idx in 0..max_pages {
        if is_shutdown_signaled(context.shutdown, context.jobs_shutdown) {
            return Ok(true);
        }
        if budget.exhausted() {
            break;
        }
        if page_idx > 0 && !protection.check_chunk_health().await {
            break;
        }
        let mut outcome = context
            .delete_directory_page(
                state,
                library,
                &protection,
                &mut budget,
                page.candidates,
                &mut effects.needs_reconciliation,
            )
            .await?;
        effects.deleted_events.append(&mut outcome.events);
        if outcome.interrupted {
            return Ok(true);
        }
        if outcome.had_timeout || budget.exhausted() {
            break;
        }
        let Some(cursor) = page.next_cursor else {
            break;
        };
        let Some(next) =
            fetch_directory_delete_page(state, library_id, &prefix, Some(cursor)).await?
        else {
            break;
        };
        page = next;
    }
    Ok(false)
}

pub enum DeletedMediaRemovalOutcome {
    Removed(DeletedMediaEvent),
    DirectoryContainer { library_id: i64 },
    NotIndexed,
    AmbiguousPath,
    BlockedByMountProtection,
    Failed(emby_db::DbError),
}

async fn lookup_deleted_media_row(
    state: &IndexingService,
    library_id: Option<i64>,
    path_str: &str,
    capture_webhook: bool,
) -> Result<Option<emby_db::models::MediaItemRow>, DeletedMediaRemovalOutcome> {
    let fields = items::MediaItemFields {
        images: false,
        provider_ids: capture_webhook,
        ..items::MediaItemFields::BASIC
    };
    items::get_by_path_projected(&state.db, library_id, path_str, fields)
        .await
        .map_err(|error| {
            if matches!(error, emby_db::DbError::Conflict(_)) {
                warn!(path_str, %error, "Ambiguous deleted media path");
                DeletedMediaRemovalOutcome::AmbiguousPath
            } else {
                DeletedMediaRemovalOutcome::Failed(error)
            }
        })
}

async fn remove_indexed_media_row_locked(
    state: &IndexingService,
    library: &LibraryRow,
    row: emby_db::models::MediaItemRow,
    path: &Path,
    context: DeleteContext<'_>,
    capture_webhook: bool,
    deferred: &mut bool,
) -> DeletedMediaRemovalOutcome {
    let path_str = path.to_string_lossy().to_string();
    let Some(protection) = RealtimeDeleteProtection::for_path(context.mount, library, path).await
    else {
        return DeletedMediaRemovalOutcome::BlockedByMountProtection;
    };
    if !protection.path_is_missing(path).await || context.blocked(&protection, path, deferred) {
        return DeletedMediaRemovalOutcome::BlockedByMountProtection;
    }
    let mut budget = match protection
        .reserve(
            &state.db,
            path,
            1,
            context.limits(state, &protection, &[path], deferred),
        )
        .await
    {
        Ok(Some(budget)) => budget,
        Ok(None) => return DeletedMediaRemovalOutcome::BlockedByMountProtection,
        Err(error) => return DeletedMediaRemovalOutcome::Failed(error),
    };

    let candidate = [(row.id, path_str.clone())];
    if context.blocked(&protection, path, deferred) {
        return DeletedMediaRemovalOutcome::BlockedByMountProtection;
    }
    let cleanup = match items::delete_many_matching_paths(&state.db, library, &candidate).await {
        Ok(cleanup) => cleanup,
        Err(error) => {
            return DeletedMediaRemovalOutcome::Failed(error);
        }
    };

    // A concurrent removal or rename consumes no budget and owns no cleanup.
    if cleanup.version_ids.is_empty() {
        return DeletedMediaRemovalOutcome::NotIndexed;
    }
    budget.commit(1, &cleanup, &protection.roots);

    debug!("Auto-removed deleted file: {path_str}");
    remove_deleted_media_cache(state, &cleanup).await;
    if capture_webhook
        && !state.indexing.is_library_import_active(row.library_id)
        && matches!(row.r#type.as_str(), "Movie" | "Episode")
    {
        state
            .events
            .emit_webhook(emby_core::webhook::WebhookEvent::LibraryDeleted {
                library_id: row.library_id,
                items: vec![row.to_deleted_webhook_summary()],
            });
    }
    DeletedMediaRemovalOutcome::Removed(DeletedMediaEvent {
        library_id: row.library_id,
        item_id: row.id,
        season_id: row.season_id,
        series_id: row.series_id,
    })
}

#[cfg(test)]
#[path = "tests/deletion.rs"]
mod tests;
