//! Async channel draining and bounded filesystem verification.
use super::{
    FsEvent, FsEventKind, Path, WatcherEvent,
    debounce::{DebounceState, PendingFsEvent, filter_pending_event},
    flush_priority, has_temp_download_extension,
};
use emby_core::state::{DebouncedFsEvent, PathProtectionRegistry};
use std::time::Duration;
use tokio::{sync::mpsc, time::Instant};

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
        DebounceState::new(debounce_duration, max_wait, max_pending_events, None),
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
        DebounceState::new(
            debounce_duration,
            max_wait,
            max_pending_events,
            Some(path_protection),
        ),
        shutdown,
        |events| flush_debounced_events(&debounced_tx, events),
    )
    .await;
}

fn normalize_raw_event(mut event: FsEvent) -> Option<WatcherEvent> {
    let to_is_temp = crate::is_linlang_atomic_temp_path(&event.path);
    match &mut event.kind {
        FsEventKind::Renamed { from } => {
            let from_is_temp = crate::is_linlang_atomic_temp_path(from);
            match (from_is_temp, to_is_temp) {
                (true, true) => return None,
                (true, false) => event.kind = FsEventKind::Modified,
                (false, true) => {
                    event.path = std::mem::take(from);
                    event.kind = FsEventKind::Deleted;
                }
                (false, false) => {}
            }
        }
        FsEventKind::ManualRefresh | FsEventKind::ManualDirectoryRefresh => {}
        FsEventKind::Created | FsEventKind::Modified | FsEventKind::Deleted => {
            if to_is_temp {
                return None;
            }
        }
    }
    let verify_self_write = super::events::is_self_write_candidate(&event.path, &event.kind);
    let mut watcher_event = WatcherEvent::from(event);
    watcher_event.verify_self_write = verify_self_write;
    Some(watcher_event)
}

async fn should_drop_self_write(event: &WatcherEvent, state: &DebounceState, now: Instant) -> bool {
    if !event.verify_self_write || state.paired_rename(event, now).is_some() {
        return false;
    }
    crate::was_recently_written_by_linlang(&event.event.path).await
}

async fn run_debounce_loop_core<Flush, FlushFut>(
    mut raw_rx: mpsc::Receiver<FsEvent>,
    mut watcher_rx: mpsc::Receiver<WatcherEvent>,
    mut state: DebounceState,
    shutdown: impl Future<Output = ()>,
    mut flush: Flush,
) where
    Flush: FnMut(Vec<DebouncedFsEvent>) -> FlushFut,
    FlushFut: Future<Output = bool>,
{
    tokio::pin!(shutdown);
    let mut closing = false;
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
                Some(event) => {
                    if let Some(watcher_event) = normalize_raw_event(event) {
                        let now = Instant::now();
                        if !should_drop_self_write(&watcher_event, &state, now).await {
                            state.push(watcher_event, Instant::now());
                        }
                    }
                }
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
