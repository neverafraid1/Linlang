//! Scan task dispatch, cooperative cancellation and shutdown recovery.

use super::scan::{IncrementalScan, LibraryScanOutcome, run_library_scan_outcome};
use super::scan_queue::{
    PendingScanQueue, SHUTDOWN_SCAN_WORKER_STOPPED_ERR, ScanRequest, ScheduledRefresh,
    extend_changed_sidecars_bounded, take_next_runnable_scan_request,
};
use super::{IndexingService, recovery};
use emby_core::concurrency::wait_for_shutdown;
use emby_library::mount::SharedMountProtection;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{oneshot, watch};
use tracing::{error, warn};

pub(super) type InterruptedScans = HashMap<Option<i64>, HashSet<PathBuf>>;

pub(super) fn merge_interrupted(target: &mut InterruptedScans, incoming: InterruptedScans) {
    for (id, paths) in incoming {
        extend_changed_sidecars_bounded(target.entry(id).or_default(), paths);
    }
}

pub(super) async fn close_scan_queue(
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
) -> InterruptedScans {
    let mut interrupted = InterruptedScans::new();
    let drained = {
        let mut queue = pending_scans.lock().await;
        queue.close();
        queue.drain_all_ordered()
    };
    for (library_id, requests) in drained {
        for unstarted in requests {
            if unstarted.has_non_scheduled_work {
                extend_changed_sidecars_bounded(
                    interrupted.entry(library_id).or_default(),
                    unstarted.changed_sidecars,
                );
            }
            let err = Err(SHUTDOWN_SCAN_WORKER_STOPPED_ERR.to_string());
            if let Some(refresh) = unstarted.refresh {
                let _ = refresh.completion.send(err);
            }
        }
    }
    interrupted
}

pub(super) async fn run_scan_dispatcher(
    state: IndexingService,
    pending_scans: Arc<tokio::sync::Mutex<PendingScanQueue>>,
    scan_notify: Arc<tokio::sync::Notify>,
    mount_protection: SharedMountProtection,
    events_drained: oneshot::Receiver<InterruptedScans>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut active = HashMap::new();
    let mut jobs_shutdown = state.jobs.subscribe_job_shutdown();
    recovery::restore_interrupted(&state.db, &pending_scans).await;
    let mut active_tasks = tokio::task::JoinSet::new();
    loop {
        if *shutdown_rx.borrow() || *jobs_shutdown.borrow() {
            break;
        }
        let notified = scan_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        while let Some(mut request) = take_next_runnable_scan_request(&pending_scans, &active).await
        {
            let target = request.library_id;
            let task_state = state.clone();
            let task_protection = Arc::clone(&mount_protection);
            let task = active_tasks.spawn(async move {
                process_scan_request(&task_state, &mut request, &task_protection).await;
                request
            });
            active.insert(target, task.id());
        }

        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown_rx) => break,
            _ = wait_for_shutdown(&mut jobs_shutdown) => break,
            Some(joined) = active_tasks.join_next(), if !active_tasks.is_empty() => {
                match joined {
                    Ok(request) => { active.remove(&request.library_id); }
                    Err(error) => {
                        active.retain(|_, task| *task != error.id());
                        error!(%error, "Library scan task panicked or was cancelled");
                    }
                }
            }
            _ = &mut notified => {}
        }
    }
    finish_scan_dispatcher(&state.db, &pending_scans, events_drained, active_tasks).await;
}

// Job cancellation precedes worker shutdown. Account for both debounce
// inputs before closing the queue and settling pending scheduled work.
async fn finish_scan_dispatcher(
    db: &emby_db::PgPool,
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
    events_drained: oneshot::Receiver<InterruptedScans>,
    mut active_tasks: tokio::task::JoinSet<ScanRequest>,
) {
    let mut interrupted = close_after_events(pending_scans, events_drained).await;
    // Reclaim the original request after cooperative cancellation. The
    // discovery pass may already have finished while artwork is still pending.
    while let Some(joined) = active_tasks.join_next().await {
        match joined {
            Ok(request) if request.has_non_scheduled_work => {
                extend_changed_sidecars_bounded(
                    interrupted.entry(request.library_id).or_default(),
                    request.changed_sidecars,
                );
            }
            Ok(_) => {}
            Err(error) => {
                warn!(%error, "Active library scan task ended with error during shutdown")
            }
        }
    }
    if let Err(error) = recovery::record_interrupted(db, interrupted).await {
        error!(%error, "Cannot save interrupted scans");
    }
}

async fn close_after_events(
    pending_scans: &tokio::sync::Mutex<PendingScanQueue>,
    events_drained: oneshot::Receiver<InterruptedScans>,
) -> InterruptedScans {
    let drained = events_drained.await;
    let mut interrupted = close_scan_queue(pending_scans).await;
    match drained {
        Ok(libraries) => merge_interrupted(&mut interrupted, libraries),
        Err(error) => error!(%error, "Library event worker ended before draining"),
    }
    interrupted
}

async fn process_scan_request(
    state: &IndexingService,
    request: &mut ScanRequest,
    mount_protection: &SharedMountProtection,
) {
    let outcome = dispatch_scan(
        request.refresh.take(),
        request.has_non_scheduled_work,
        |cancel_rx| async move {
            if request
                .library_id
                .is_some_and(|id| state.indexing.is_library_import_active(id))
            {
                anyhow::bail!("Library scan rejected because an Emby import is in progress");
            }
            run_library_scan_outcome(
                state,
                request.library_id,
                request
                    .incremental_paths
                    .as_ref()
                    .map(|paths| IncrementalScan {
                        paths,
                        collapsed: request.collapsed,
                    }),
                Some(&request.changed_sidecars),
                request.manual_metadata_refresh,
                false,
                false,
                cancel_rx,
                Some(mount_protection),
            )
            .await
        },
    )
    .await;
    if let Err(error) = &outcome {
        warn!("Library scan failed: {error}");
    }
}

async fn dispatch_scan<F>(
    refresh: Option<ScheduledRefresh>,
    has_non_scheduled_work: bool,
    run: impl FnOnce(Option<watch::Receiver<bool>>) -> F,
) -> Result<(), String>
where
    F: std::future::Future<Output = anyhow::Result<LibraryScanOutcome>>,
{
    // Pre-start check: if an exclusive scheduled refresh was already cancelled
    // or abandoned before polling begins, never start or poll the scan.
    if !has_non_scheduled_work
        && refresh
            .as_ref()
            .is_some_and(|r| r.completion.is_closed() || *r.cancel_rx.borrow())
    {
        if let Some(refresh) = refresh {
            let _ = refresh.completion.send(Ok(()));
        }
        return Ok(());
    }

    // Shared work must also ignore cooperative scheduled-task cancellation inside
    // the scanner so coalesced filesystem changes still finish scanning.
    let cancel_rx = refresh
        .as_ref()
        .filter(|_| !has_non_scheduled_work)
        .map(|refresh| refresh.cancel_rx.clone());

    // Once started, always run the scan to its cooperative cancellation
    // checkpoint (completing in-flight DB transactions & PostScan JoinSet drain)
    // instead of dropping mid-flight if `completion.closed()` fires.
    let outcome = match run(cancel_rx).await {
        Ok(LibraryScanOutcome::Complete | LibraryScanOutcome::Cancelled) => Ok(()),
        Ok(LibraryScanOutcome::Incomplete(reason)) => Err(reason),
        Err(error) => Err(error.to_string()),
    };
    if let Some(refresh) = refresh {
        if *refresh.cancel_rx.borrow() {
            let _ = refresh.completion.send(Ok(()));
            if !has_non_scheduled_work {
                return Ok(());
            }
        } else {
            let _ = refresh.completion.send(outcome.clone());
        }
    }
    outcome
}

#[cfg(test)]
#[path = "tests/dispatcher.rs"]
mod tests;
