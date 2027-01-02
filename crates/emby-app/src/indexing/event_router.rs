//! Per-library event routing, classification and ordered catalog mutation.

use super::IndexingService;
use super::deletion::{
    BatchMutationEffects, DeleteContext, PendingDeleteRetry, append_delete_retries,
    delete_file_batch_locked, emit_deleted_media_event, flush_single_delete_effects,
    process_deleted_fs_event,
};
use super::dispatcher::{InterruptedScans, merge_interrupted};
use super::rename::{RenameExecution, RenameHandoffStore, notify_renamed_items};
use super::scan_queue::{
    PendingScanQueue, extend_changed_sidecars_bounded, queue_scan_request_inner,
    record_changed_sidecar_bounded,
};
use crate::workers::DeletedMediaEvent;
use emby_core::concurrency::{lock_unpoisoned, wait_for_shutdown};
use emby_core::state::{DebouncedFsEvent, FsEventKind, PathProtectionHandle};
use emby_db::{models::LibraryRow, repo::libraries};
use emby_library::mount::{
    SharedMountProtection, configured_library_root_paths, containing_library_root,
    probe_symlink_metadata, record_mount_failure, skip_backed_off_path,
};
use emby_library::realtime::PendingRename;
use emby_library::targets::is_sidecar_file;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{debug, error, warn};

pub(super) async fn back_off_event_root(
    state: &IndexingService,
    mount_protection: &SharedMountProtection,
    library_id: Option<i64>,
    path: &Path,
) {
    let Some(library_id) = library_id else {
        return;
    };
    match emby_db::repo::libraries::get_by_id(&state.db, library_id).await {
        Ok(Some(library)) if !library.is_virtual() => {
            let roots = configured_library_root_paths(&library.paths);
            if let Some(root) = containing_library_root(&roots, path) {
                record_mount_failure(mount_protection, root);
            }
        }
        Ok(Some(_) | None) => {}
        Err(error) => warn!(library_id, %error, "Cannot resolve root for mount probe backoff"),
    }
}

const MAX_PER_LIBRARY_MUTATION_QUEUE: usize = 512;
const MAX_UNRESOLVED_MUTATION_QUEUE: usize = 256;

#[derive(Clone)]
pub(super) struct EventRouterContext {
    pub(super) state: IndexingService,
    pub(super) pending_scans: Arc<tokio::sync::Mutex<PendingScanQueue>>,
    pub(super) scan_notify: Arc<tokio::sync::Notify>,
    pub(super) deleted_media_tx: mpsc::Sender<DeletedMediaEvent>,
    pub(super) mount_protection: SharedMountProtection,
    pub(super) rename_handoffs: Arc<std::sync::Mutex<RenameHandoffStore>>,
    pub(super) shutdown_rx: watch::Receiver<bool>,
    pub(super) jobs_shutdown_rx: watch::Receiver<bool>,
}

impl EventRouterContext {
    fn is_shutting_down(&self) -> bool {
        *self.shutdown_rx.borrow() || *self.jobs_shutdown_rx.borrow()
    }
}

#[derive(Debug)]
enum QueuedLibraryEvent {
    Fs(DebouncedFsEvent),
    DeleteRetry { path: PathBuf, attempt: u8 },
}

impl QueuedLibraryEvent {
    fn record_interrupted(&self, target: &mut HashSet<PathBuf>) {
        if let Self::Fs(debounced) = self {
            record_changed_sidecar_bounded(target, &debounced.event.path);
        }
    }
}

#[derive(Default)]
struct LibraryEventBucket {
    events: std::collections::VecDeque<QueuedLibraryEvent>,
    manual_refresh: bool,
    manual_refresh_dirs: Vec<PathBuf>,
    overflowed_sidecars: HashSet<PathBuf>,
    active: bool,
    drained: Arc<tokio::sync::Notify>,
}

impl LibraryEventBucket {
    fn is_empty(&self) -> bool {
        self.events.is_empty()
            && !self.manual_refresh
            && self.manual_refresh_dirs.is_empty()
            && self.overflowed_sidecars.is_empty()
    }

    // Full refresh is also the bounded recovery obligation for this bucket.
    // A Modified event may actually be a deletion. A shallow parent walk
    // would not reconcile it, so recover against the whole affected library.
    fn require_full_refresh(&mut self) {
        self.manual_refresh = true;
        self.manual_refresh_dirs.clear();
    }

    fn push_fs(
        &mut self,
        debounced: DebouncedFsEvent,
        limit: usize,
    ) -> Result<(), DebouncedFsEvent> {
        match &debounced.event.kind {
            FsEventKind::ManualRefresh => self.require_full_refresh(),
            FsEventKind::ManualDirectoryRefresh => {
                if !self.manual_refresh && !self.manual_refresh_dirs.contains(&debounced.event.path)
                {
                    if self.manual_refresh_dirs.len() < limit {
                        self.manual_refresh_dirs.push(debounced.event.path);
                    } else {
                        self.require_full_refresh();
                    }
                }
            }
            _ if self.events.len() < limit => {
                self.events.push_back(QueuedLibraryEvent::Fs(debounced))
            }
            FsEventKind::Renamed { .. } => {
                self.require_full_refresh();
                // A scan can recover ordinary file changes but cannot migrate an
                // identity. Keep the rename and all its guards in arrival order.
                let replaceable = self.events.iter().position(|queued| {
                    !matches!(queued, QueuedLibraryEvent::Fs(event) if matches!(event.event.kind, FsEventKind::Renamed { .. }))
                });
                let Some(displaced) = replaceable.and_then(|index| self.events.remove(index))
                else {
                    return Err(debounced);
                };
                displaced.record_interrupted(&mut self.overflowed_sidecars);
                self.events.push_back(QueuedLibraryEvent::Fs(debounced));
            }
            _ => {
                record_changed_sidecar_bounded(
                    &mut self.overflowed_sidecars,
                    &debounced.event.path,
                );
                self.require_full_refresh();
            }
        }
        Ok(())
    }

    fn push_retry(&mut self, path: PathBuf, attempt: u8, limit: usize) {
        if self.events.len() < limit {
            self.events
                .push_back(QueuedLibraryEvent::DeleteRetry { path, attempt });
        } else {
            self.require_full_refresh();
        }
    }

    fn drain_batch(&mut self) -> DrainedLibraryBatch {
        self.drained.notify_one();
        DrainedLibraryBatch {
            events: std::mem::take(&mut self.events),
            manual_refresh: std::mem::take(&mut self.manual_refresh),
            manual_refresh_dirs: std::mem::take(&mut self.manual_refresh_dirs),
            overflowed_sidecars: std::mem::take(&mut self.overflowed_sidecars),
        }
    }
}

struct DrainedLibraryBatch {
    events: std::collections::VecDeque<QueuedLibraryEvent>,
    manual_refresh: bool,
    manual_refresh_dirs: Vec<PathBuf>,
    overflowed_sidecars: HashSet<PathBuf>,
}

impl DrainedLibraryBatch {
    fn record_interrupted(&self, library_id: Option<i64>, interrupted: &mut InterruptedScans) {
        if self.events.is_empty()
            && !self.manual_refresh
            && self.manual_refresh_dirs.is_empty()
            && self.overflowed_sidecars.is_empty()
        {
            return;
        }
        let target = interrupted.entry(library_id).or_default();
        for item in &self.events {
            item.record_interrupted(target);
        }
        extend_changed_sidecars_bounded(target, self.overflowed_sidecars.iter().cloned());
    }
}

#[derive(Default)]
struct LibraryEventQueues {
    per_library: HashMap<i64, LibraryEventBucket>,
    unresolved: LibraryEventBucket,
    closed: bool,
}

enum EventAdmission {
    Accepted,
    Start(Option<i64>),
    Wait(Arc<tokio::sync::Notify>, DebouncedFsEvent),
}

impl LibraryEventQueues {
    fn enqueue_fs(&mut self, debounced: DebouncedFsEvent) -> EventAdmission {
        let target = debounced.event.library_id;
        let (bucket, limit) = match target {
            Some(id) => (
                self.per_library.entry(id).or_default(),
                MAX_PER_LIBRARY_MUTATION_QUEUE,
            ),
            None => (&mut self.unresolved, MAX_UNRESOLVED_MUTATION_QUEUE),
        };
        if let Err(event) = bucket.push_fs(debounced, limit) {
            return EventAdmission::Wait(bucket.drained.clone(), event);
        }
        if bucket.active {
            EventAdmission::Accepted
        } else {
            bucket.active = true;
            EventAdmission::Start(target)
        }
    }

    fn enqueue_retry(
        &mut self,
        library_id: Option<i64>,
        path: PathBuf,
        attempt: u8,
    ) -> Option<Option<i64>> {
        if self.closed {
            return None;
        }
        let (bucket, limit) = match library_id {
            Some(id) => (
                self.per_library.entry(id).or_default(),
                MAX_PER_LIBRARY_MUTATION_QUEUE,
            ),
            None => (&mut self.unresolved, MAX_UNRESOLVED_MUTATION_QUEUE),
        };
        bucket.push_retry(path, attempt, limit);
        if bucket.active {
            None
        } else {
            bucket.active = true;
            Some(library_id)
        }
    }

    fn drain_bucket(&mut self, target: Option<i64>) -> Option<DrainedLibraryBatch> {
        match target {
            Some(id) => {
                let bucket = self.per_library.get_mut(&id)?;
                if self.closed || bucket.is_empty() {
                    bucket.active = false;
                    if bucket.is_empty() {
                        self.per_library.remove(&id);
                    }
                    return None;
                }
                Some(bucket.drain_batch())
            }
            None => {
                if self.closed || self.unresolved.is_empty() {
                    self.unresolved.active = false;
                    return None;
                }
                Some(self.unresolved.drain_batch())
            }
        }
    }

    fn close_and_drain_unstarted(&mut self) -> InterruptedScans {
        self.closed = true;
        let mut interrupted = InterruptedScans::new();
        for (library_id, bucket) in &mut self.per_library {
            let batch = bucket.drain_batch();
            batch.record_interrupted(Some(*library_id), &mut interrupted);
        }
        self.per_library.retain(|_, bucket| bucket.active);
        let unresolved_batch = self.unresolved.drain_batch();
        unresolved_batch.record_interrupted(None, &mut interrupted);
        interrupted
    }
}

// The single producer applies backpressure only if a bucket consists
// entirely of renames. Keep ownership until admission or shutdown recovery.
async fn admit_fs_event(
    queues: &std::sync::Mutex<LibraryEventQueues>,
    mut event: DebouncedFsEvent,
    ctx: &EventRouterContext,
    interrupted: &mut InterruptedScans,
) -> Option<Option<i64>> {
    loop {
        let admission = lock_unpoisoned(queues).enqueue_fs(event);
        match admission {
            EventAdmission::Accepted => return None,
            EventAdmission::Start(target) => return Some(target),
            EventAdmission::Wait(space, pending) => {
                event = pending;
                let mut shutdown = ctx.shutdown_rx.clone();
                let mut jobs = ctx.jobs_shutdown_rx.clone();
                tokio::select! {
                    biased;
                    _ = wait_for_shutdown(&mut shutdown) => {}
                    _ = wait_for_shutdown(&mut jobs) => {}
                    _ = space.notified() => continue,
                }
                let paths = interrupted.entry(event.event.library_id).or_default();
                record_changed_sidecar_bounded(paths, &event.event.path);
                return None;
            }
        }
    }
}

#[derive(Clone, Default)]
struct DeleteRetryQueue {
    items: Arc<std::sync::Mutex<VecDeque<PendingDeleteRetry>>>,
    notify: Arc<tokio::sync::Notify>,
}

impl DeleteRetryQueue {
    fn next_retry_at(&self) -> Option<Instant> {
        lock_unpoisoned(&self.items)
            .iter()
            .map(|item| item.retry_at)
            .min()
    }

    fn flush_effects(&self, effects: &mut BatchMutationEffects) {
        if effects.failed_retries.is_empty() {
            return;
        }
        {
            let mut retries = lock_unpoisoned(&self.items);
            effects.flush_retries(&mut retries);
        }
        self.notify.notify_one();
    }

    fn append(&self, local: VecDeque<PendingDeleteRetry>) {
        if local.is_empty() {
            return;
        }
        append_delete_retries(&self.items, local);
        self.notify.notify_one();
    }
}

/// Route each library to its own bounded sequential worker.
pub(super) async fn run_fs_event_router(
    mut debounced_rx: mpsc::Receiver<DebouncedFsEvent>,
    ctx: EventRouterContext,
    events_done: oneshot::Sender<InterruptedScans>,
) {
    let mut interrupted = InterruptedScans::new();
    let queues = Arc::new(std::sync::Mutex::new(LibraryEventQueues::default()));
    let delete_retries = DeleteRetryQueue::default();
    let mut worker_tasks = tokio::task::JoinSet::<InterruptedScans>::new();

    loop {
        let retry_notified = delete_retries.notify.notified();
        tokio::pin!(retry_notified);
        retry_notified.as_mut().enable();
        let next_retry_at = delete_retries.next_retry_at();

        tokio::select! {
            _ = &mut retry_notified => {}
            _ = async {
                if let Some(at) = next_retry_at {
                    tokio::time::sleep_until(at.into()).await;
                }
            }, if next_retry_at.is_some() => {
                route_due_delete_retries(
                    &queues,
                    &delete_retries,
                    &ctx,
                    &mut worker_tasks,
                    next_retry_at,
                );
            }
            Some(joined) = worker_tasks.join_next(), if !worker_tasks.is_empty() => {
                match joined {
                    Ok(worker_interrupted) => merge_interrupted(&mut interrupted, worker_interrupted),
                    Err(error) => warn!(%error, "Library filesystem event worker failed"),
                }
            }
            maybe_event = debounced_rx.recv() => {
                let Some(debounced) = maybe_event else {
                    break;
                };
                if ctx.is_shutting_down() {
                    let paths = interrupted.entry(debounced.event.library_id).or_default();
                    record_changed_sidecar_bounded(paths, &debounced.event.path);
                    continue;
                }
                debug!(
                    "FS event: {:?} at {}",
                    debounced.event.kind,
                    debounced.event.path.display()
                );
                let spawn_target = admit_fs_event(&queues, debounced, &ctx, &mut interrupted).await;
                if let Some(target) = spawn_target {
                    spawn_library_event_worker(
                        &mut worker_tasks,
                        target,
                        Arc::clone(&queues),
                        delete_retries.clone(),
                        ctx.clone(),
                    );
                }
            }
        }
    }

    drain_router_workers(&queues, &ctx, &mut worker_tasks, &mut interrupted).await;
    for retry in lock_unpoisoned(&delete_retries.items).drain(..) {
        interrupted.entry(retry.library_id).or_default();
    }
    let _ = events_done.send(interrupted);
}

async fn drain_router_workers(
    queues: &Arc<std::sync::Mutex<LibraryEventQueues>>,
    ctx: &EventRouterContext,
    worker_tasks: &mut tokio::task::JoinSet<InterruptedScans>,
    interrupted: &mut InterruptedScans,
) {
    let mut shutdown_rx = ctx.shutdown_rx.clone();
    let mut jobs_shutdown_rx = ctx.jobs_shutdown_rx.clone();
    while !worker_tasks.is_empty() {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown_rx) => break,
            _ = wait_for_shutdown(&mut jobs_shutdown_rx) => break,
            Some(joined) = worker_tasks.join_next() => {
                record_joined_router_worker(joined, interrupted);
            }
        }
    }
    let unstarted = lock_unpoisoned(queues).close_and_drain_unstarted();
    merge_interrupted(interrupted, unstarted);
    while let Some(joined) = worker_tasks.join_next().await {
        record_joined_router_worker(joined, interrupted);
    }
}

fn record_joined_router_worker(
    joined: Result<InterruptedScans, tokio::task::JoinError>,
    interrupted: &mut InterruptedScans,
) {
    match joined {
        Ok(worker_interrupted) => merge_interrupted(interrupted, worker_interrupted),
        Err(error) => warn!(%error, "Library event worker ended with error during shutdown"),
    }
}

fn route_due_delete_retries(
    queues: &Arc<std::sync::Mutex<LibraryEventQueues>>,
    delete_retries: &DeleteRetryQueue,
    ctx: &EventRouterContext,
    worker_tasks: &mut tokio::task::JoinSet<InterruptedScans>,
    scheduled_at: Option<Instant>,
) {
    if ctx.is_shutting_down() {
        return;
    }
    let mut cutoff = Instant::now().max(tokio::time::Instant::now().into_std());
    if let Some(at) = scheduled_at {
        cutoff = cutoff.max(at);
    }
    let mut due = Vec::new();
    {
        let mut retries = lock_unpoisoned(&delete_retries.items);
        let mut deferred = std::collections::VecDeque::with_capacity(retries.len());
        while let Some(item) = retries.pop_front() {
            if item.retry_at <= cutoff {
                due.push(item);
            } else {
                deferred.push_back(item);
            }
        }
        *retries = deferred;
    }
    for item in due {
        let spawn_target =
            lock_unpoisoned(queues).enqueue_retry(item.library_id, item.path, item.attempts);
        if let Some(target) = spawn_target {
            spawn_library_event_worker(
                worker_tasks,
                target,
                Arc::clone(queues),
                delete_retries.clone(),
                ctx.clone(),
            );
        }
    }
}

fn spawn_library_event_worker(
    worker_tasks: &mut tokio::task::JoinSet<InterruptedScans>,
    target: Option<i64>,
    queues: Arc<std::sync::Mutex<LibraryEventQueues>>,
    delete_retries: DeleteRetryQueue,
    ctx: EventRouterContext,
) {
    match target {
        Some(library_id) => {
            worker_tasks.spawn(run_library_event_worker(
                library_id,
                queues,
                delete_retries,
                ctx,
            ));
        }
        None => {
            worker_tasks.spawn(run_unresolved_event_worker(queues, delete_retries, ctx));
        }
    }
}

pub(super) enum LibraryMutation {
    Rename {
        from: PathBuf,
        to: PathBuf,
        protections: Vec<PathProtectionHandle>,
    },
    Delete {
        path: PathBuf,
        attempt: u8,
    },
}

fn record_unexecuted_mutation(
    library_id: i64,
    mutation: &LibraryMutation,
    interrupted: &mut InterruptedScans,
) {
    let target = interrupted.entry(Some(library_id)).or_default();
    match mutation {
        LibraryMutation::Rename { to, .. } => record_changed_sidecar_bounded(target, to),
        LibraryMutation::Delete { path, .. } => record_changed_sidecar_bounded(target, path),
    }
}

#[derive(Default)]
pub(super) struct ClassifiedLibraryBatch {
    pub(super) mutations: Vec<LibraryMutation>,
    pub(super) incremental_paths: Vec<PathBuf>,
    pub(super) manual_refresh: bool,
    pub(super) manual_refresh_dirs: Vec<PathBuf>,
    pub(super) overflowed_sidecars: HashSet<PathBuf>,
}

impl ClassifiedLibraryBatch {
    async fn record_discovery(&mut self, path: PathBuf) {
        if is_sidecar_file(&path) && emby_scanner::was_recently_written_by_linlang(&path).await {
            debug!(path = %path.display(), "Suppressing self-written sidecar filesystem event");
        } else {
            self.incremental_paths.push(path);
        }
    }

    fn record_interrupted(&self, library_id: i64, interrupted: &mut InterruptedScans) {
        let has_work = !self.mutations.is_empty()
            || !self.incremental_paths.is_empty()
            || self.manual_refresh
            || !self.manual_refresh_dirs.is_empty()
            || !self.overflowed_sidecars.is_empty();
        if !has_work {
            return;
        }
        let target = interrupted.entry(Some(library_id)).or_default();
        for mutation in &self.mutations {
            match mutation {
                LibraryMutation::Rename { to, .. } => record_changed_sidecar_bounded(target, to),
                LibraryMutation::Delete { path, .. } => {
                    record_changed_sidecar_bounded(target, path)
                }
            }
        }
        for path in &self.incremental_paths {
            record_changed_sidecar_bounded(target, path);
        }
        extend_changed_sidecars_bounded(target, self.overflowed_sidecars.iter().cloned());
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModifiedProbeOutcome {
    Missing,
    Present,
    Skipped,
    InterruptedByShutdown,
}

async fn probe_modified_is_missing(
    ctx: &mut EventRouterContext,
    library_id: Option<i64>,
    path: &Path,
    next_backoff_warning: &mut Instant,
) -> ModifiedProbeOutcome {
    probe_modified_is_missing_with(
        ctx,
        library_id,
        path,
        next_backoff_warning,
        probe_symlink_metadata(path),
    )
    .await
}

async fn probe_modified_is_missing_with<T>(
    ctx: &mut EventRouterContext,
    library_id: Option<i64>,
    path: &Path,
    next_backoff_warning: &mut Instant,
    probe_fut: impl Future<Output = std::io::Result<T>>,
) -> ModifiedProbeOutcome {
    if ctx.is_shutting_down() {
        return ModifiedProbeOutcome::InterruptedByShutdown;
    }
    if skip_backed_off_path(&ctx.mount_protection, path, next_backoff_warning) {
        return ModifiedProbeOutcome::Skipped;
    }
    let probe = tokio::select! {
        biased;
        _ = wait_for_shutdown(&mut ctx.shutdown_rx) => {
            return ModifiedProbeOutcome::InterruptedByShutdown;
        }
        _ = wait_for_shutdown(&mut ctx.jobs_shutdown_rx) => {
            return ModifiedProbeOutcome::InterruptedByShutdown;
        }
        result = probe_fut => result,
    };
    match probe {
        Err(error) if error.kind() == ErrorKind::TimedOut => {
            warn!(path = %path.display(), %error, "Skipping timed-out Modified event");
            back_off_event_root(&ctx.state, &ctx.mount_protection, library_id, path).await;
            ModifiedProbeOutcome::Skipped
        }
        Err(error) if error.kind() == ErrorKind::NotFound => ModifiedProbeOutcome::Missing,
        Err(_) | Ok(_) => ModifiedProbeOutcome::Present,
    }
}

fn record_classify_interrupted(
    library_id: i64,
    current_path: Option<&Path>,
    events: VecDeque<QueuedLibraryEvent>,
    mut classified: ClassifiedLibraryBatch,
    interrupted: &mut InterruptedScans,
) {
    let target = interrupted.entry(Some(library_id)).or_default();
    if let Some(path) = current_path {
        record_changed_sidecar_bounded(target, path);
    }
    let remaining = DrainedLibraryBatch {
        events,
        manual_refresh: classified.manual_refresh,
        manual_refresh_dirs: std::mem::take(&mut classified.manual_refresh_dirs),
        overflowed_sidecars: std::mem::take(&mut classified.overflowed_sidecars),
    };
    remaining.record_interrupted(Some(library_id), interrupted);
    classified.record_interrupted(library_id, interrupted);
}

async fn classify_fs_event(
    DebouncedFsEvent { event, protection }: DebouncedFsEvent,
    library_id: i64,
    ctx: &mut EventRouterContext,
    next_backoff_warning: &mut Instant,
    classified: &mut ClassifiedLibraryBatch,
) -> Result<(), PathBuf> {
    let path = event.path;
    match event.kind {
        FsEventKind::Renamed { from } => {
            classified.mutations.push(LibraryMutation::Rename {
                from,
                to: path,
                protections: protection.into_iter().collect(),
            });
        }
        FsEventKind::Deleted => classified
            .mutations
            .push(LibraryMutation::Delete { path, attempt: 0 }),
        FsEventKind::Modified => {
            match probe_modified_is_missing(ctx, Some(library_id), &path, next_backoff_warning)
                .await
            {
                ModifiedProbeOutcome::InterruptedByShutdown => return Err(path),
                ModifiedProbeOutcome::Skipped => {}
                ModifiedProbeOutcome::Missing => {
                    classified
                        .mutations
                        .push(LibraryMutation::Delete { path, attempt: 0 });
                }
                ModifiedProbeOutcome::Present => classified.record_discovery(path).await,
            }
        }
        FsEventKind::Created => classified.record_discovery(path).await,
        FsEventKind::ManualRefresh => {
            classified.manual_refresh = true;
            classified.manual_refresh_dirs.clear();
        }
        FsEventKind::ManualDirectoryRefresh => {
            if !classified.manual_refresh && !classified.manual_refresh_dirs.contains(&path) {
                classified.manual_refresh_dirs.push(path);
            }
        }
    }
    Ok(())
}

async fn classify_library_batch(
    library_id: i64,
    batch: DrainedLibraryBatch,
    ctx: &mut EventRouterContext,
    next_backoff_warning: &mut Instant,
    interrupted: &mut InterruptedScans,
) -> Option<ClassifiedLibraryBatch> {
    let mut classified = ClassifiedLibraryBatch {
        manual_refresh: batch.manual_refresh,
        manual_refresh_dirs: batch.manual_refresh_dirs,
        overflowed_sidecars: batch.overflowed_sidecars,
        ..ClassifiedLibraryBatch::default()
    };
    let mut events = batch.events;
    while let Some(item) = events.pop_front() {
        if ctx.is_shutting_down() {
            item.record_interrupted(interrupted.entry(Some(library_id)).or_default());
            record_classify_interrupted(library_id, None, events, classified, interrupted);
            return None;
        }
        match item {
            QueuedLibraryEvent::DeleteRetry { path, attempt } => {
                classified
                    .mutations
                    .push(LibraryMutation::Delete { path, attempt });
            }
            QueuedLibraryEvent::Fs(event) => {
                if let Err(path) = classify_fs_event(
                    event,
                    library_id,
                    ctx,
                    next_backoff_warning,
                    &mut classified,
                )
                .await
                {
                    record_classify_interrupted(
                        library_id,
                        Some(&path),
                        events,
                        classified,
                        interrupted,
                    );
                    return None;
                }
            }
        }
    }
    classified.fold_linear_rename_chains();
    Some(classified)
}

fn register_batch_renames<'a>(
    mount: &'a SharedMountProtection,
    library_id: i64,
    mutations: &[LibraryMutation],
) -> Vec<PendingRename<'a>> {
    mutations
        .iter()
        .filter_map(|mutation| match mutation {
            LibraryMutation::Rename { from, to, .. } => {
                Some(PendingRename::register(mount, library_id, from, to))
            }
            LibraryMutation::Delete { .. } => None,
        })
        .collect()
}

// Keep the queue guard out of the worker loop, including the loop condition.
fn next_library_batch(
    queues: &std::sync::Mutex<LibraryEventQueues>,
    target: Option<i64>,
) -> Option<DrainedLibraryBatch> {
    lock_unpoisoned(queues).drain_bucket(target)
}

async fn run_library_event_worker(
    library_id: i64,
    queues: Arc<std::sync::Mutex<LibraryEventQueues>>,
    delete_retries: DeleteRetryQueue,
    mut ctx: EventRouterContext,
) -> InterruptedScans {
    let mut interrupted = InterruptedScans::new();
    let mut next_backoff_warning = Instant::now();

    while let Some(batch) = next_library_batch(&queues, Some(library_id)) {
        if ctx.is_shutting_down() {
            batch.record_interrupted(Some(library_id), &mut interrupted);
            break;
        }
        let Some(mut classified) = classify_library_batch(
            library_id,
            batch,
            &mut ctx,
            &mut next_backoff_warning,
            &mut interrupted,
        )
        .await
        else {
            break;
        };

        let mut effects = BatchMutationEffects::default();
        if !classified.mutations.is_empty() {
            // Keep both early PathProtectionHandles AND PendingRename guards
            // active before awaiting library_scan_lock so any concurrent scan
            // defers every rename endpoint in the drained batch.
            let pending_renames =
                register_batch_renames(&ctx.mount_protection, library_id, &classified.mutations);

            let scan_lock = ctx.state.indexing.library_scan_lock(library_id);
            let mutation_guard = tokio::select! {
                biased;
                _ = wait_for_shutdown(&mut ctx.shutdown_rx) => {
                    classified.record_interrupted(library_id, &mut interrupted);
                    break;
                }
                _ = wait_for_shutdown(&mut ctx.jobs_shutdown_rx) => {
                    classified.record_interrupted(library_id, &mut interrupted);
                    break;
                }
                guard = scan_lock.lock() => guard,
            };

            let mutations = std::mem::take(&mut classified.mutations);
            let protection_handles = execute_library_mutation_batch_locked(
                &ctx.state,
                library_id,
                mutations,
                &pending_renames,
                &ctx.mount_protection,
                &ctx.rename_handoffs,
                &mut next_backoff_warning,
                &mut effects,
                &ctx.shutdown_rx,
                &ctx.jobs_shutdown_rx,
                &mut interrupted,
            )
            .await;

            // Drop rename guards BEFORE releasing library_scan_lock so the
            // follow-up incremental scan sees migrated rows and never defers them.
            drop(pending_renames);
            drop(protection_handles);
            drop(mutation_guard);
        }

        // Record any transient DB delete retries after releasing the scan lock
        // and immediately wake the event router to re-arm `sleep_until`.
        delete_retries.flush_effects(&mut effects);

        // Emit DeletedMediaEvents AFTER dropping library_scan_lock (M3-P2-7).
        for removed in effects.deleted_events {
            emit_deleted_media_event(&ctx.state, &ctx.deleted_media_tx, removed).await;
        }

        classified.manual_refresh |= effects.needs_reconciliation;

        // Hand off target directories to PendingScanQueue ONLY AFTER all renames
        // in this batch have committed in PostgreSQL (M3-P0-1).
        handoff_library_batch_scans(
            &ctx,
            library_id,
            classified,
            effects.rescan_paths,
            &mut interrupted,
        )
        .await;
    }

    interrupted
}

async fn try_queue_library_scan_or_record_interrupted(
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
    library_id: i64,
    incremental_path: Option<PathBuf>,
    manual_metadata_refresh: bool,
    interrupted: &mut InterruptedScans,
) -> bool {
    let fallback_path = incremental_path.clone();
    let queued = queue_scan_request_inner(
        pending_scans,
        Some(library_id),
        None,
        None,
        incremental_path,
        manual_metadata_refresh,
    )
    .await;
    if !queued {
        let target = interrupted.entry(Some(library_id)).or_default();
        if let Some(path) = fallback_path.as_deref() {
            record_changed_sidecar_bounded(target, path);
        }
    }
    queued
}

async fn handoff_library_batch_scans(
    ctx: &EventRouterContext,
    library_id: i64,
    classified: ClassifiedLibraryBatch,
    rescan_paths: Vec<PathBuf>,
    interrupted: &mut InterruptedScans,
) {
    let ClassifiedLibraryBatch {
        manual_refresh,
        manual_refresh_dirs,
        overflowed_sidecars,
        incremental_paths,
        ..
    } = classified;
    let mut queued_any = false;
    if manual_refresh {
        queued_any |= try_queue_library_scan_or_record_interrupted(
            &ctx.pending_scans,
            library_id,
            None,
            false,
            interrupted,
        )
        .await;
    } else {
        for dir in manual_refresh_dirs {
            queued_any |= try_queue_library_scan_or_record_interrupted(
                &ctx.pending_scans,
                library_id,
                Some(dir),
                true,
                interrupted,
            )
            .await;
        }
    }
    for path in rescan_paths {
        queued_any |= try_queue_library_scan_or_record_interrupted(
            &ctx.pending_scans,
            library_id,
            Some(path),
            false,
            interrupted,
        )
        .await;
    }
    for path in incremental_paths {
        ctx.state
            .indexing
            .unmark_recently_deleted_path(library_id, &path);
        queued_any |= try_queue_library_scan_or_record_interrupted(
            &ctx.pending_scans,
            library_id,
            Some(path),
            false,
            interrupted,
        )
        .await;
    }
    for sidecar in overflowed_sidecars {
        queued_any |= try_queue_library_scan_or_record_interrupted(
            &ctx.pending_scans,
            library_id,
            Some(sidecar),
            false,
            interrupted,
        )
        .await;
    }
    if queued_any {
        ctx.scan_notify.notify_one();
    }
}

async fn run_unresolved_deleted_event(
    ctx: &EventRouterContext,
    delete_retries: &DeleteRetryQueue,
    path: &Path,
    attempt: u8,
) {
    let mut local_retries = std::collections::VecDeque::new();
    let context = DeleteContext {
        shutdown: Some(&ctx.shutdown_rx),
        jobs_shutdown: Some(&ctx.jobs_shutdown_rx),
        ..DeleteContext::ordinary(&ctx.mount_protection)
    };
    if let Some((id, effects)) =
        process_deleted_fs_event(&ctx.state, None, path, &mut local_retries, attempt, context).await
    {
        flush_single_delete_effects(
            &ctx.state,
            id,
            &ctx.pending_scans,
            &ctx.scan_notify,
            &ctx.deleted_media_tx,
            &mut local_retries,
            effects,
        )
        .await;
    }
    delete_retries.append(local_retries);
}

enum UnresolvedEventOutcome {
    Done,
    TriggerGlobalScan,
    InterruptedByShutdown(PathBuf),
}

async fn process_unresolved_event_item(
    item: QueuedLibraryEvent,
    ctx: &mut EventRouterContext,
    delete_retries: &DeleteRetryQueue,
    next_backoff_warning: &mut Instant,
) -> UnresolvedEventOutcome {
    let DebouncedFsEvent {
        event,
        protection: _protection,
    } = match item {
        QueuedLibraryEvent::DeleteRetry { path, attempt } => {
            run_unresolved_deleted_event(ctx, delete_retries, &path, attempt).await;
            return UnresolvedEventOutcome::Done;
        }
        QueuedLibraryEvent::Fs(event) => event,
    };
    let outcome = match event.kind {
        FsEventKind::Deleted => ModifiedProbeOutcome::Missing,
        FsEventKind::Created => ModifiedProbeOutcome::Present,
        FsEventKind::Modified => {
            probe_modified_is_missing(ctx, None, &event.path, next_backoff_warning).await
        }
        FsEventKind::Renamed { .. }
        | FsEventKind::ManualRefresh
        | FsEventKind::ManualDirectoryRefresh => return UnresolvedEventOutcome::TriggerGlobalScan,
    };
    match outcome {
        ModifiedProbeOutcome::InterruptedByShutdown => {
            UnresolvedEventOutcome::InterruptedByShutdown(event.path)
        }
        ModifiedProbeOutcome::Skipped => UnresolvedEventOutcome::Done,
        ModifiedProbeOutcome::Missing => {
            run_unresolved_deleted_event(ctx, delete_retries, &event.path, 0).await;
            UnresolvedEventOutcome::Done
        }
        ModifiedProbeOutcome::Present => {
            if is_sidecar_file(&event.path)
                && emby_scanner::was_recently_written_by_linlang(&event.path).await
            {
                UnresolvedEventOutcome::Done
            } else {
                UnresolvedEventOutcome::TriggerGlobalScan
            }
        }
    }
}

async fn run_unresolved_event_worker(
    queues: Arc<std::sync::Mutex<LibraryEventQueues>>,
    delete_retries: DeleteRetryQueue,
    mut ctx: EventRouterContext,
) -> InterruptedScans {
    let mut interrupted = InterruptedScans::new();
    let mut next_backoff_warning = Instant::now();

    while let Some(batch) = next_library_batch(&queues, None) {
        if ctx.is_shutting_down() {
            batch.record_interrupted(None, &mut interrupted);
            break;
        }
        let mut trigger_global_scan = batch.manual_refresh || !batch.manual_refresh_dirs.is_empty();
        let mut events = batch.events;
        let overflowed_sidecars = batch.overflowed_sidecars;
        while let Some(item) = events.pop_front() {
            if ctx.is_shutting_down() {
                let remaining = DrainedLibraryBatch {
                    events,
                    manual_refresh: trigger_global_scan,
                    manual_refresh_dirs: Vec::new(),
                    overflowed_sidecars,
                };
                item.record_interrupted(interrupted.entry(None).or_default());
                remaining.record_interrupted(None, &mut interrupted);
                return interrupted;
            }
            match process_unresolved_event_item(
                item,
                &mut ctx,
                &delete_retries,
                &mut next_backoff_warning,
            )
            .await
            {
                UnresolvedEventOutcome::Done => {}
                UnresolvedEventOutcome::TriggerGlobalScan => trigger_global_scan = true,
                UnresolvedEventOutcome::InterruptedByShutdown(path) => {
                    let target = interrupted.entry(None).or_default();
                    record_changed_sidecar_bounded(target, &path);
                    let remaining = DrainedLibraryBatch {
                        events,
                        manual_refresh: trigger_global_scan,
                        manual_refresh_dirs: Vec::new(),
                        overflowed_sidecars,
                    };
                    remaining.record_interrupted(None, &mut interrupted);
                    return interrupted;
                }
            }
        }
        handoff_unresolved_batch_scans(
            &ctx,
            trigger_global_scan,
            overflowed_sidecars,
            &mut interrupted,
        )
        .await;
    }

    interrupted
}

async fn handoff_unresolved_batch_scans(
    ctx: &EventRouterContext,
    trigger_global_scan: bool,
    overflowed_sidecars: HashSet<PathBuf>,
    interrupted: &mut InterruptedScans,
) {
    let mut queued_any = false;
    if trigger_global_scan {
        if queue_scan_request_inner(&ctx.pending_scans, None, None, None, None, false).await {
            queued_any = true;
        } else {
            let target = interrupted.entry(None).or_default();
            extend_changed_sidecars_bounded(target, overflowed_sidecars);
            return;
        }
    }
    for sidecar in overflowed_sidecars {
        if queue_scan_request_inner(
            &ctx.pending_scans,
            None,
            None,
            None,
            Some(sidecar.clone()),
            false,
        )
        .await
        {
            queued_any = true;
        } else {
            record_changed_sidecar_bounded(interrupted.entry(None).or_default(), &sidecar);
        }
    }
    if queued_any {
        ctx.scan_notify.notify_one();
    }
}

fn record_unexecuted_deletes(
    library_id: i64,
    deletes: &[(PathBuf, u8)],
    interrupted: &mut InterruptedScans,
) {
    if deletes.is_empty() {
        return;
    }
    let target = interrupted.entry(Some(library_id)).or_default();
    for (path, _) in deletes {
        record_changed_sidecar_bounded(target, path);
    }
}

fn drain_interrupted_mutations(
    library_id: i64,
    remaining: impl IntoIterator<Item = LibraryMutation>,
    protection_handles: &mut Vec<PathProtectionHandle>,
    interrupted: &mut InterruptedScans,
) {
    for mutation in remaining {
        record_unexecuted_mutation(library_id, &mutation, interrupted);
        if let LibraryMutation::Rename { protections, .. } = mutation {
            protection_handles.extend(protections);
        }
    }
}

pub(super) fn record_library_interrupted(
    interrupted: &mut Option<&mut InterruptedScans>,
    library_id: i64,
) {
    if let Some(interrupted) = interrupted.as_deref_mut() {
        interrupted.entry(Some(library_id)).or_default();
    }
}

async fn load_physical_library_for_mutations(
    state: &IndexingService,
    library_id: i64,
    mutations: &mut Vec<LibraryMutation>,
    protection_handles: &mut Vec<PathProtectionHandle>,
    effects: &mut BatchMutationEffects,
    is_cancelled: impl Fn() -> bool,
    interrupted: &mut InterruptedScans,
) -> Option<LibraryRow> {
    match libraries::get_by_id(&state.db, library_id).await {
        Ok(Some(library)) if !library.is_virtual() => Some(library),
        Ok(_) => {
            for mutation in mutations.drain(..) {
                if let LibraryMutation::Rename { protections, .. } = mutation {
                    protection_handles.extend(protections);
                }
            }
            None
        }
        Err(error) => {
            warn!(library_id,%error,"Cannot load library for queued mutations");
            for mutation in mutations.drain(..) {
                if is_cancelled() {
                    record_unexecuted_mutation(library_id, &mutation, interrupted);
                }
                match mutation {
                    LibraryMutation::Rename { protections, .. } => {
                        protection_handles.extend(protections);
                    }
                    LibraryMutation::Delete { path, attempt } => {
                        effects.failed(library_id, path, attempt, &error);
                    }
                }
            }
            None
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_library_mutation_batch_locked(
    state: &IndexingService,
    library_id: i64,
    mut mutations: Vec<LibraryMutation>,
    pending_renames: &[PendingRename<'_>],
    mount_protection: &SharedMountProtection,
    rename_handoffs: &Arc<std::sync::Mutex<RenameHandoffStore>>,
    next_backoff_warning: &mut Instant,
    effects: &mut BatchMutationEffects,
    shutdown_rx: &watch::Receiver<bool>,
    jobs_shutdown_rx: &watch::Receiver<bool>,
    interrupted: &mut InterruptedScans,
) -> Vec<PathProtectionHandle> {
    let mut protection_handles = Vec::new();
    let is_cancelled = || *shutdown_rx.borrow() || *jobs_shutdown_rx.borrow();
    if is_cancelled() {
        drain_interrupted_mutations(library_id, mutations, &mut protection_handles, interrupted);
        return protection_handles;
    }

    let Some(library) = load_physical_library_for_mutations(
        state,
        library_id,
        &mut mutations,
        &mut protection_handles,
        effects,
        is_cancelled,
        interrupted,
    )
    .await
    else {
        return protection_handles;
    };

    let mut migrated_ids = Vec::new();
    let mut pending_deletes: Vec<(PathBuf, u8)> = Vec::new();
    let mut remaining = VecDeque::from(mutations);
    let mut registrations = pending_renames.iter();
    let delete_context = DeleteContext {
        shutdown: Some(shutdown_rx),
        jobs_shutdown: Some(jobs_shutdown_rx),
        ..DeleteContext::ordinary(mount_protection)
    };

    while let Some(mutation) = remaining.pop_front() {
        if is_cancelled() {
            record_unexecuted_deletes(library_id, &pending_deletes, interrupted);
            pending_deletes.clear();
            drain_interrupted_mutations(
                library_id,
                std::iter::once(mutation).chain(remaining),
                &mut protection_handles,
                interrupted,
            );
            break;
        }
        match mutation {
            LibraryMutation::Delete { path, attempt } => {
                pending_deletes.push((path, attempt));
            }
            LibraryMutation::Rename {
                from,
                to,
                mut protections,
            } => {
                if !pending_deletes.is_empty() {
                    let batch = std::mem::take(&mut pending_deletes);
                    delete_file_batch_locked(
                        state,
                        &library,
                        batch,
                        delete_context,
                        effects,
                        Some(interrupted),
                    )
                    .await;
                }
                if is_cancelled() {
                    protection_handles.extend(protections);
                    let target = interrupted.entry(Some(library_id)).or_default();
                    record_changed_sidecar_bounded(target, &to);
                    drain_interrupted_mutations(
                        library_id,
                        remaining,
                        &mut protection_handles,
                        interrupted,
                    );
                    break;
                }
                // Pre-registration covers every future move while earlier
                // directory deletes are probed. Never exempt another move's guards.
                let Some(own) = registrations.next() else {
                    error!(library_id, "Missing pending rename registration");
                    protection_handles.extend(protections);
                    continue;
                };
                RenameExecution {
                    state,
                    library: &library,
                    mount: mount_protection,
                    remaining: remaining.make_contiguous(),
                    handoffs: Some(rename_handoffs),
                    next_warning: next_backoff_warning,
                    effects,
                    migrated_ids: &mut migrated_ids,
                    shutdown: Some(shutdown_rx),
                    jobs_shutdown: Some(jobs_shutdown_rx),
                    interrupted: Some(interrupted),
                }
                .handle_single_rename_locked(from, to, own, &mut protections)
                .await;
                protection_handles.extend(protections);
            }
        }
    }

    if !pending_deletes.is_empty() {
        if is_cancelled() {
            record_unexecuted_deletes(library_id, &pending_deletes, interrupted);
        } else {
            delete_file_batch_locked(
                state,
                &library,
                pending_deletes,
                delete_context,
                effects,
                Some(interrupted),
            )
            .await;
        }
    }

    if !migrated_ids.is_empty() {
        migrated_ids.sort_unstable();
        migrated_ids.dedup();
        notify_renamed_items(state, &migrated_ids).await;
    }

    protection_handles
}

#[cfg(any(test, feature = "test-support"))]
pub async fn route_single_fs_event_for_test(
    state: &IndexingService,
    event: emby_core::state::FsEvent,
    pending_scans: Arc<tokio::sync::Mutex<PendingScanQueue>>,
    scan_notify: Arc<tokio::sync::Notify>,
    deleted_media_tx: mpsc::Sender<DeletedMediaEvent>,
    mount_protection: SharedMountProtection,
) -> VecDeque<PendingDeleteRetry> {
    let target = event.library_id;
    let queues = Arc::new(std::sync::Mutex::new(LibraryEventQueues::default()));
    let _ = lock_unpoisoned(&queues).enqueue_fs(DebouncedFsEvent::from(event));
    let delete_retries = DeleteRetryQueue::default();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (_jobs_tx, jobs_shutdown_rx) = watch::channel(false);
    let ctx = EventRouterContext {
        state: state.clone(),
        pending_scans,
        scan_notify,
        deleted_media_tx,
        mount_protection,
        rename_handoffs: Arc::new(std::sync::Mutex::new(RenameHandoffStore::default())),
        shutdown_rx,
        jobs_shutdown_rx,
    };
    match target {
        Some(library_id) => {
            let _ = run_library_event_worker(library_id, queues, delete_retries.clone(), ctx).await;
        }
        None => {
            let _ = run_unresolved_event_worker(queues, delete_retries.clone(), ctx).await;
        }
    }
    std::mem::take(&mut *lock_unpoisoned(&delete_retries.items))
}

#[cfg(test)]
#[path = "tests/event_router.rs"]
mod tests;
