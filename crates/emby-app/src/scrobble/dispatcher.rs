//! Real-time asynchronous event dispatcher.
//!
//! Coordinates per-(user, provider) FIFO queues with session-scoped pause
//! coalescing, adjacent batch coalescing for manual history/favorites,
//! queue-full critical event protection, and best-effort shutdown draining.

use super::ScrobbleContext;
use chrono::{DateTime, Utc};
use emby_core::concurrency::wait_for_shutdown;
use emby_core::scrobble::{ScrobbleEvent, ScrobblePlaybackKind};
use emby_db::repo::scrobble::ScrobbleMediaTarget;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, info, warn};
#[cfg(test)]
use uuid::Uuid;

use super::client::{ScrobbleClientError, ScrobbleRequestContext};
use super::history::{EpisodeHistoryEntry, build_history_payload_chunks};
use super::matching::ResolvedEpisode;
use super::provider::ExternalMediaIds;
use super::state::{AccountKey, CachedAccountPolicy, PROGRESS_RATE_LIMIT_BACKOFF, ScrobbleState};
use super::sync::{LibrarySyncBatch, import_newly_identified_items};

const MAX_QUEUE_PER_ACCOUNT: usize = 64;
const MAX_CONCURRENT_ACCOUNTS: usize = 4;
const REALTIME_RATE_WAIT_BUDGET: Duration = Duration::from_secs(30);
const SHUTDOWN_RATE_WAIT_BUDGET: Duration = Duration::from_secs(2);
const SYNC_BATCH_CHUNK_SIZE: usize = 100;

#[derive(Debug, Clone)]
struct QueuedWork {
    generation: u64,
    policy: CachedAccountPolicy,
    event: ScrobbleEvent,
}

impl QueuedWork {
    fn is_coalescible_progress(&self) -> bool {
        matches!(
            self.event,
            ScrobbleEvent::Playback {
                kind: ScrobblePlaybackKind::Progress,
                ..
            }
        )
    }

    fn is_coalescible_pause_unpause(&self) -> bool {
        matches!(
            self.event,
            ScrobbleEvent::Playback {
                kind: ScrobblePlaybackKind::Pause | ScrobblePlaybackKind::Unpause,
                ..
            }
        )
    }

    fn is_coalescible_transient_playback(&self) -> bool {
        self.is_coalescible_progress() || self.is_coalescible_pause_unpause()
    }

    fn is_terminal(&self) -> bool {
        matches!(
            self.event,
            ScrobbleEvent::Playback {
                kind: ScrobblePlaybackKind::Stop,
                ..
            } | ScrobbleEvent::PlaystateChanged { .. }
                | ScrobbleEvent::FavoriteChanged { .. }
        )
    }

    fn is_non_critical_start(&self) -> bool {
        matches!(
            self.event,
            ScrobbleEvent::Playback {
                kind: ScrobblePlaybackKind::Start,
                ..
            }
        )
    }

    fn playback_session_key(&self) -> Option<(i64, &str, Option<&str>)> {
        match &self.event {
            ScrobbleEvent::Playback {
                item_id,
                session_id,
                play_session_id,
                ..
            } => Some((*item_id, session_id.as_str(), play_session_id.as_deref())),
            _ => None,
        }
    }
}

#[derive(Default)]
struct AccountSchedule {
    ready: VecDeque<AccountKey>,
    active: HashSet<AccountKey>,
    owners: HashMap<tokio::task::Id, AccountKey>,
}

impl AccountSchedule {
    fn queued(&mut self, key: AccountKey) {
        // Called only on the transition from empty to nonempty, or after reap.
        if !self.active.contains(&key) {
            self.ready.push_back(key);
        }
    }

    fn take(
        &mut self,
        queues: &HashMap<AccountKey, VecDeque<QueuedWork>>,
        stopping: bool,
    ) -> Option<AccountKey> {
        let pos = if stopping {
            self.ready
                .iter()
                .position(|key| {
                    queues
                        .get(key)
                        .is_some_and(|queue| queue.iter().any(QueuedWork::is_terminal))
                })
                .unwrap_or(0)
        } else {
            0
        };
        self.ready.remove(pos)
    }

    fn reap(
        &mut self,
        joined: Result<(tokio::task::Id, AccountKey), tokio::task::JoinError>,
        queues: &HashMap<AccountKey, VecDeque<QueuedWork>>,
    ) -> Option<AccountKey> {
        let id = match joined {
            Ok((id, _)) => id,
            Err(error) => {
                warn!(%error, "Scrobble delivery worker failed");
                error.id()
            }
        };
        let key = self.owners.remove(&id)?;
        self.active.remove(&key);
        if queues.contains_key(&key) {
            self.queued(key);
        }
        Some(key)
    }
}

struct ActiveNonTerminalPlayback {
    generation: u64,
    kind: ScrobblePlaybackKind,
    item_id: i64,
    session_id: String,
    play_session_id: Option<String>,
    superseded: watch::Sender<bool>,
}

impl ActiveNonTerminalPlayback {
    fn session_key(&self) -> (i64, &str, Option<&str>) {
        (
            self.item_id,
            self.session_id.as_str(),
            self.play_session_id.as_deref(),
        )
    }

    fn superseded_by_incoming(&self, incoming: &QueuedWork) -> bool {
        let ScrobbleEvent::Playback { kind, .. } = &incoming.event else {
            return false;
        };
        if incoming.playback_session_key() != Some(self.session_key()) {
            return false;
        }
        match kind {
            ScrobblePlaybackKind::Progress => self.kind == ScrobblePlaybackKind::Progress,
            ScrobblePlaybackKind::Pause
            | ScrobblePlaybackKind::Unpause
            | ScrobblePlaybackKind::Stop => matches!(
                self.kind,
                ScrobblePlaybackKind::Progress
                    | ScrobblePlaybackKind::Pause
                    | ScrobblePlaybackKind::Unpause
            ),
            ScrobblePlaybackKind::Start => false,
        }
    }

    fn superseded_on_shutdown(&self, queue: &VecDeque<QueuedWork>) -> bool {
        match self.kind {
            ScrobblePlaybackKind::Progress
            | ScrobblePlaybackKind::Pause
            | ScrobblePlaybackKind::Unpause => queue.iter().any(QueuedWork::is_terminal),
            ScrobblePlaybackKind::Start => queue.iter().any(|work| {
                matches!(
                    work.event,
                    ScrobbleEvent::Playback {
                        kind: ScrobblePlaybackKind::Stop,
                        ..
                    }
                ) && work.generation == self.generation
                    && work.playback_session_key() == Some(self.session_key())
            }),
            ScrobblePlaybackKind::Stop => false,
        }
    }
}

#[derive(Clone, Copy)]
struct DeliveryWindow<'a> {
    budget: Duration,
    stop: &'a watch::Receiver<bool>,
    superseded: Option<&'a watch::Receiver<bool>>,
}

/// Admit the dispatcher once, including the work it accepts on its channel.
pub fn start_scrobble_dispatcher(
    app_state: ScrobbleContext,
    scrobble_state: Arc<ScrobbleState>,
    rx: mpsc::Receiver<ScrobbleEvent>,
    shutdown_rx: watch::Receiver<bool>,
) -> crate::AppResult<JoinHandle<()>> {
    let admission = Arc::clone(&app_state.jobs.maintenance);
    admission.start_worker(|stop| {
        tokio::spawn(async move {
            run_dispatcher(
                &app_state,
                &scrobble_state,
                rx,
                stop,
                shutdown_rx,
                |key, mut batch, budget, stop| {
                    let state = app_state.clone();
                    let scrobble = Arc::clone(&scrobble_state);
                    async move {
                        let superseded = batch.superseded.take();
                        let window = DeliveryWindow {
                            budget,
                            stop: &stop,
                            superseded: superseded.as_ref(),
                        };
                        deliver_batch(&state, &scrobble, key, batch, window).await;
                    }
                },
            )
            .await;
        })
    })
}

#[derive(Default)]
struct Deliveries {
    queues: HashMap<AccountKey, VecDeque<QueuedWork>>,
    schedule: AccountSchedule,
    in_flight_playback: HashMap<AccountKey, ActiveNonTerminalPlayback>,
    active: JoinSet<AccountKey>,
}

impl Deliveries {
    async fn enqueue(&mut self, scrobble: &ScrobbleState, event: ScrobbleEvent) {
        enqueue_event(
            scrobble,
            &mut self.queues,
            &mut self.schedule,
            &self.in_flight_playback,
            event,
        )
        .await;
    }

    fn supersede_for_shutdown_drain(&self) {
        for (key, active) in &self.in_flight_playback {
            if self
                .queues
                .get(key)
                .is_some_and(|queue| active.superseded_on_shutdown(queue))
            {
                active.superseded.send_replace(true);
            }
        }
    }

    fn spawn_ready<F>(
        &mut self,
        deliver: &impl Fn(AccountKey, WorkBatch, Duration, watch::Receiver<bool>) -> F,
        shutting_down: bool,
        stop: &watch::Receiver<bool>,
    ) where
        F: Future<Output = ()> + Send + 'static,
    {
        let budget = if shutting_down {
            SHUTDOWN_RATE_WAIT_BUDGET
        } else {
            REALTIME_RATE_WAIT_BUDGET
        };
        while self.active.len() < MAX_CONCURRENT_ACCOUNTS {
            let Some(key) = self.schedule.take(&self.queues, shutting_down) else {
                break;
            };
            let Some(mut batch) = pop_next_batch(&mut self.queues, key, shutting_down) else {
                self.queues.remove(&key);
                continue;
            };
            if self.queues.get(&key).is_some_and(VecDeque::is_empty) {
                self.queues.remove(&key);
            }
            if let BatchEvents::Single(ScrobbleEvent::Playback {
                kind,
                item_id,
                session_id,
                play_session_id,
                ..
            }) = &batch.events
                && *kind != ScrobblePlaybackKind::Stop
            {
                let (superseded_tx, superseded_rx) = watch::channel(false);
                self.in_flight_playback.insert(
                    key,
                    ActiveNonTerminalPlayback {
                        generation: batch.generation,
                        kind: *kind,
                        item_id: *item_id,
                        session_id: session_id.clone(),
                        play_session_id: play_session_id.clone(),
                        superseded: superseded_tx,
                    },
                );
                batch.superseded = Some(superseded_rx);
            }
            self.schedule.active.insert(key);
            let work = deliver(key, batch, budget, stop.clone());
            let handle = self.active.spawn(async move {
                work.await;
                key
            });
            self.schedule.owners.insert(handle.id(), key);
        }
    }

    async fn reap(&mut self) {
        if let Some(joined) = self.active.join_next_with_id().await
            && let Some(key) = self.schedule.reap(joined, &self.queues)
        {
            self.in_flight_playback.remove(&key);
        }
    }
}

async fn run_dispatcher<F>(
    app: &ScrobbleContext,
    scrobble: &Arc<ScrobbleState>,
    mut rx: mpsc::Receiver<ScrobbleEvent>,
    mut shutdown: watch::Receiver<bool>,
    mut jobs: watch::Receiver<bool>,
    deliver: impl Fn(AccountKey, WorkBatch, Duration, watch::Receiver<bool>) -> F,
) where
    F: Future<Output = ()> + Send + 'static,
{
    if !scrobble
        .recover_initial(app, &mut shutdown, &mut jobs)
        .await
    {
        return;
    }
    let mut deliveries = Deliveries::default();
    let (cancel, stop) = watch::channel(false);
    let (cancel_library, library_stop) = watch::channel(false);
    let mut library = JoinSet::new();
    let mut pending = LibrarySyncBatch::default();
    let mut next_sync = None;
    let debounce = scrobble.client.library_sync_debounce();
    while !super::client::is_cancelled(Some(&shutdown)) && !super::client::is_cancelled(Some(&jobs))
    {
        if !app.jobs.maintenance.worker_drain_allowed() {
            break;
        }
        deliveries.spawn_ready(&deliver, false, &stop);
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut jobs) => break,
            _ = wait_for_shutdown(&mut shutdown) => break,
            _ = deliveries.reap(), if !deliveries.active.is_empty() => {}
            _ = wait_for_optional_deadline(next_sync), if next_sync.is_some() && library.is_empty() => {
                next_sync = None;
                if !spawn_library_sync(app, scrobble, &mut pending, &mut library, &library_stop) {
                    break;
                }
            }
            Some(joined) = library.join_next(), if !library.is_empty() => {
                match joined {
                    Ok(retry) => record_library_items_for_debounce(&mut pending, &mut next_sync, retry, debounce),
                    Err(error) => warn!(%error, "Scrobble library-scan sync worker task failed"),
                }
            }
            event = rx.recv() => match event {
                Some(ScrobbleEvent::LibraryItemsIdentified { item_ids, library_id }) => {
                    record_library_items_for_debounce(&mut pending, &mut next_sync,
                        LibrarySyncBatch::in_library(library_id, item_ids), debounce);
                }
                Some(event) => deliveries.enqueue(scrobble, event).await,
                None => break,
            }
        }
    }

    cancel_library.send_replace(true);
    drain_dispatcher_on_shutdown(
        app,
        scrobble,
        &mut rx,
        &mut deliveries,
        &deliver,
        (&cancel, &stop),
        &mut library,
    )
    .await;
}

async fn drain_dispatcher_on_shutdown<F>(
    app: &ScrobbleContext,
    scrobble: &Arc<ScrobbleState>,
    rx: &mut mpsc::Receiver<ScrobbleEvent>,
    deliveries: &mut Deliveries,
    deliver: &impl Fn(AccountKey, WorkBatch, Duration, watch::Receiver<bool>) -> F,
    (cancel, stop): (&watch::Sender<bool>, &watch::Receiver<bool>),
    library: &mut JoinSet<LibrarySyncBatch>,
) where
    F: Future<Output = ()> + Send + 'static,
{
    // The maintenance supervisor owns this worker through every join. Closing
    // ordinary job admission must not invalidate events already in its queue.
    rx.close();
    let deadline = tokio::time::Instant::now() + SHUTDOWN_RATE_WAIT_BUDGET;
    if app.jobs.maintenance.worker_drain_allowed() {
        while let Ok(event) = rx.try_recv() {
            deliveries.enqueue(scrobble, event).await;
        }
        deliveries.supersede_for_shutdown_drain();
    }
    while app.jobs.maintenance.worker_drain_allowed() && tokio::time::Instant::now() < deadline {
        deliveries.spawn_ready(deliver, true, stop);
        if deliveries.active.is_empty() {
            break;
        }
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => break,
            _ = deliveries.reap() => {}
        }
    }
    cancel.send_replace(true);
    while !deliveries.active.is_empty() {
        deliveries.reap().await;
    }
    while let Some(joined) = library.join_next().await {
        if let Err(error) = joined {
            warn!(%error, "Scrobble library-scan sync worker task failed");
        }
    }
    info!("Scrobble dispatcher drained on shutdown");
}

async fn wait_for_optional_deadline(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(target) => tokio::time::sleep_until(target).await,
        None => std::future::pending::<()>().await,
    }
}

fn spawn_library_sync(
    state: &ScrobbleContext,
    scrobble: &Arc<ScrobbleState>,
    pending: &mut LibrarySyncBatch,
    tasks: &mut JoinSet<LibrarySyncBatch>,
    stop: &watch::Receiver<bool>,
) -> bool {
    if pending.is_empty() {
        return true;
    }
    let Some(owner) = state.jobs.try_track_job() else {
        return false;
    };
    let batch = std::mem::take(pending);
    let state = state.clone();
    let scrobble = Arc::clone(scrobble);
    let mut stop = stop.clone();
    tasks.spawn(async move {
        let _owner = owner;
        run_post_scrape_library_sync(state, scrobble, batch, &mut stop).await
    });
    true
}

async fn run_post_scrape_library_sync(
    app_state: ScrobbleContext,
    scrobble_state: Arc<ScrobbleState>,
    batch: LibrarySyncBatch,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> LibrarySyncBatch {
    let outcome =
        import_newly_identified_items(&app_state, &scrobble_state, batch, shutdown_rx).await;
    scrobble_state.notify_post_scrape_sync_completed();
    match outcome {
        Ok(retry) => return retry,
        Err(ScrobbleClientError::Cancelled) => {}
        Err(ScrobbleClientError::Database(error)) => {
            warn!(
                %error,
                sqlstate = error.sqlstate_code().as_deref(),
                "Permanent database failure loading post-scrape accounts, dropping batch without retry"
            );
        }
        Err(error) => warn!(%error, "Post-scrape scrobble sync failed"),
    }
    LibrarySyncBatch::default()
}

fn record_library_items_for_debounce(
    pending: &mut LibrarySyncBatch,
    deadline: &mut Option<tokio::time::Instant>,
    batch: impl Into<LibrarySyncBatch>,
    debounce_duration: Duration,
) {
    let batch = batch.into();
    if batch.is_empty() {
        return;
    }
    pending.merge(batch);
    let next = tokio::time::Instant::now() + debounce_duration;
    if pending.is_full() {
        deadline.get_or_insert(next);
    } else {
        *deadline = Some(next);
    }
}

async fn enqueue_event(
    scrobble_state: &ScrobbleState,
    queues: &mut HashMap<AccountKey, VecDeque<QueuedWork>>,
    schedule: &mut AccountSchedule,
    in_flight_playback: &HashMap<AccountKey, ActiveNonTerminalPlayback>,
    event: ScrobbleEvent,
) {
    let Some(user_id) = event.user_id() else {
        return;
    };
    let mut policies = scrobble_state.user_policies(user_id).await;
    policies.retain(|(_, policy)| policy_allows_event(policy, &event));
    let mut iter = policies.into_iter().peekable();
    let mut event = Some(event);
    while let Some((generation, policy)) = iter.next() {
        let Some(item_event) = (if iter.peek().is_some() {
            event.clone()
        } else {
            event.take()
        }) else {
            break;
        };
        let key = (user_id, policy.provider);
        let queue = queues.entry(key).or_insert_with(|| {
            schedule.queued(key);
            VecDeque::new()
        });
        let work = QueuedWork {
            generation,
            policy,
            event: item_event,
        };
        if let Some(active) = in_flight_playback.get(&key)
            && active.superseded_by_incoming(&work)
        {
            active.superseded.send_replace(true);
        }
        if let Some(dropped_critical) = enqueue_with_coalescing(queue, work, MAX_QUEUE_PER_ACCOUNT)
        {
            warn!(
                user_id = %user_id,
                provider = %key.1,
                dropped = dropped_critical.event.kind_label(),
                "Scrobble per-account queue full; dropped event"
            );
            scrobble_state.push_log(
                user_id,
                key.1,
                dropped_critical.event.kind_label(),
                false,
                "实时同步队列已满，事件已丢弃",
            );
        }
    }
}

fn policy_allows_event(policy: &CachedAccountPolicy, event: &ScrobbleEvent) -> bool {
    match event {
        ScrobbleEvent::Playback { library_id, .. } => {
            policy.scrobble_enabled
                && !library_id.is_some_and(|lid| policy.excluded_library_ids.contains(&lid))
        }
        ScrobbleEvent::PlaystateChanged { library_id, .. } => {
            policy.sync_manual_playstate
                && !library_id.is_some_and(|lid| policy.excluded_library_ids.contains(&lid))
        }
        ScrobbleEvent::FavoriteChanged { library_id, .. } => {
            policy.sync_favorites
                && !library_id.is_some_and(|lid| policy.excluded_library_ids.contains(&lid))
        }
        ScrobbleEvent::LibraryItemsIdentified { .. } => false,
    }
}

/// Inserts `incoming` into a bounded per-account FIFO queue with:
/// 1. Same-session `Progress` / `Pause` / `Unpause` coalescing:
///    - Incoming `Progress` replaces any pending `Progress` for the exact
///      `(item_id, session_id, play_session_id)`.
///    - Incoming `Pause`/`Unpause` replaces any pending `Progress`/`Pause`/`Unpause`
///      for the exact `(item_id, session_id, play_session_id)`.
/// 2. Same-session `Stop` superseding any still-queued `Progress`/`Pause`/`Unpause`
///    for that exact `(item_id, session_id, play_session_id)`.
/// 3. Queue-full protection: evicts oldest `Progress` first, then `Pause`/`Unpause`,
///    then `Start`, never evicting critical `Stop`/`PlaystateChanged`/`FavoriteChanged`.
fn enqueue_with_coalescing(
    queue: &mut VecDeque<QueuedWork>,
    incoming: QueuedWork,
    max_len: usize,
) -> Option<QueuedWork> {
    if let ScrobbleEvent::Playback { kind, .. } = &incoming.event
        && let Some(target_session) = incoming.playback_session_key()
    {
        let supersede: Option<fn(&QueuedWork) -> bool> = match kind {
            ScrobblePlaybackKind::Progress => Some(QueuedWork::is_coalescible_progress),
            ScrobblePlaybackKind::Pause
            | ScrobblePlaybackKind::Unpause
            | ScrobblePlaybackKind::Stop => Some(QueuedWork::is_coalescible_transient_playback),
            ScrobblePlaybackKind::Start => None,
        };
        if let Some(should_supersede) = supersede {
            queue.retain(|existing| {
                !(should_supersede(existing)
                    && existing.playback_session_key() == Some(target_session))
            });
        }
    }

    if queue.len() >= max_len {
        return evict_when_full(queue, incoming);
    }

    queue.push_back(incoming);
    None
}

fn evict_when_full(queue: &mut VecDeque<QueuedWork>, incoming: QueuedWork) -> Option<QueuedWork> {
    for tier in [
        QueuedWork::is_coalescible_progress,
        QueuedWork::is_coalescible_pause_unpause,
        QueuedWork::is_non_critical_start,
    ] {
        if let Some(pos) = queue.iter().position(tier) {
            queue.remove(pos);
            queue.push_back(incoming);
            return None;
        }
        if tier(&incoming) {
            // Do not evict a critical Stop / PlaystateChanged / FavoriteChanged
            // in order to enqueue a lower-priority Start.
            return incoming.is_non_critical_start().then_some(incoming);
        }
    }
    let dropped = queue.pop_front();
    queue.push_back(incoming);
    dropped
}

struct WorkBatch {
    generation: u64,
    policy: CachedAccountPolicy,
    events: BatchEvents,
    superseded: Option<watch::Receiver<bool>>,
}

enum BatchEvents {
    Single(ScrobbleEvent),
    PlaystateMerged {
        played: bool,
        items: Vec<(i64, DateTime<Utc>)>,
    },
    FavoritesMerged {
        is_favorite: bool,
        item_ids: Vec<i64>,
    },
}

fn take_for_drain(queue: &mut VecDeque<QueuedWork>) -> Option<QueuedWork> {
    let pos = queue.iter().position(QueuedWork::is_terminal).unwrap_or(0);
    let next = queue.remove(pos)?;
    // A Stop may overtake a queued Start. Never reopen the same session
    // afterwards, and leave a subsequent replay of the item alone.
    if let Some(session) = next.playback_session_key() {
        for i in (0..pos).rev() {
            if queue[i].generation == next.generation
                && queue[i].playback_session_key() == Some(session)
            {
                queue.remove(i);
            }
        }
    }
    Some(next)
}

fn coalesce_adjacent<T>(
    queue: &mut VecDeque<QueuedWork>,
    generation: u64,
    merged: &mut Vec<T>,
    can_merge: impl Fn(&ScrobbleEvent) -> bool,
    mut extend: impl FnMut(ScrobbleEvent, &mut Vec<T>),
) {
    while merged.len() < SYNC_BATCH_CHUNK_SIZE
        && queue
            .front()
            .is_some_and(|next| next.generation == generation && can_merge(&next.event))
    {
        if let Some(next) = queue.pop_front() {
            extend(next.event, merged);
        }
    }
}

fn pop_next_batch(
    queues: &mut HashMap<AccountKey, VecDeque<QueuedWork>>,
    key: AccountKey,
    shutting_down: bool,
) -> Option<WorkBatch> {
    let queue = queues.get_mut(&key)?;
    let QueuedWork {
        generation,
        policy,
        event,
    } = if shutting_down {
        take_for_drain(queue)?
    } else {
        queue.pop_front()?
    };
    let events = match event {
        ScrobbleEvent::PlaystateChanged {
            played,
            occurred_at,
            item_ids,
            ..
        } => {
            let mut items: Vec<(i64, DateTime<Utc>)> =
                item_ids.into_iter().map(|id| (id, occurred_at)).collect();
            coalesce_adjacent(
                queue,
                generation,
                &mut items,
                |next| matches!(next, ScrobbleEvent::PlaystateChanged { played: p, .. } if *p == played),
                |next, items| {
                    if let ScrobbleEvent::PlaystateChanged {
                        item_ids,
                        occurred_at,
                        ..
                    } = next
                    {
                        items.extend(item_ids.into_iter().map(|id| (id, occurred_at)));
                    }
                },
            );
            BatchEvents::PlaystateMerged { played, items }
        }
        ScrobbleEvent::FavoriteChanged {
            is_favorite,
            item_id,
            ..
        } => {
            let mut item_ids = vec![item_id];
            coalesce_adjacent(
                queue,
                generation,
                &mut item_ids,
                |next| matches!(next, ScrobbleEvent::FavoriteChanged { is_favorite: f, .. } if *f == is_favorite),
                |next, item_ids| {
                    if let ScrobbleEvent::FavoriteChanged { item_id, .. } = next {
                        item_ids.push(item_id);
                    }
                },
            );
            BatchEvents::FavoritesMerged {
                is_favorite,
                item_ids,
            }
        }
        ScrobbleEvent::Playback { .. } => BatchEvents::Single(event),
        ScrobbleEvent::LibraryItemsIdentified { .. } => return None,
    };
    Some(WorkBatch {
        generation,
        policy,
        events,
        superseded: None,
    })
}

async fn deliver_batch(
    app_state: &ScrobbleContext,
    scrobble_state: &ScrobbleState,
    key: AccountKey,
    batch: WorkBatch,
    rate_budget: DeliveryWindow<'_>,
) {
    let (user_id, provider) = key;
    let WorkBatch {
        generation,
        policy,
        events,
        ..
    } = batch;
    if scrobble_state.current_account_generation(key).await != Some(generation) {
        debug!(%user_id, %provider, "Dropping stale batch after account config reload");
        return;
    }
    match events {
        BatchEvents::Single(event) => {
            if let ScrobbleEvent::Playback {
                kind,
                item_id,
                position_ticks,
                run_time_ticks,
                played_to_completion,
                ..
            } = event
            {
                deliver_playback(
                    app_state,
                    scrobble_state,
                    &policy,
                    kind,
                    item_id,
                    position_ticks,
                    run_time_ticks,
                    played_to_completion,
                    rate_budget,
                )
                .await;
            }
        }
        BatchEvents::PlaystateMerged { played, items } => {
            deliver_playstate_batch(
                app_state,
                scrobble_state,
                &policy,
                played,
                items,
                rate_budget,
            )
            .await;
        }
        BatchEvents::FavoritesMerged {
            is_favorite,
            item_ids,
        } => {
            deliver_favorites_batch(
                app_state,
                scrobble_state,
                &policy,
                is_favorite,
                item_ids,
                rate_budget,
            )
            .await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn deliver_playback(
    app_state: &ScrobbleContext,
    scrobble_state: &ScrobbleState,
    policy: &CachedAccountPolicy,
    kind: ScrobblePlaybackKind,
    item_id: i64,
    position_ticks: Option<i64>,
    run_time_ticks: Option<i64>,
    played_to_completion: bool,
    rate_budget: DeliveryWindow<'_>,
) {
    let account_key = (policy.user_id, policy.provider);
    if kind == ScrobblePlaybackKind::Progress && scrobble_state.is_progress_backed_off(account_key)
    {
        debug!(
            user_id = %policy.user_id,
            provider = %policy.provider,
            %item_id,
            "Skipping scrobble progress during active 429 backoff window"
        );
        return;
    }

    let targets =
        match emby_db::repo::scrobble::resolve_media_targets(&app_state.db, &[item_id]).await {
            Ok(rows) => rows,
            Err(err) => {
                warn!(%item_id, error = %err, "Failed to resolve media target for scrobble");
                return;
            }
        };
    let Some(target) = targets.into_iter().next() else {
        return;
    };
    if policy.excluded_library_ids.contains(&target.library_id) {
        return;
    }

    let effective_runtime = run_time_ticks.or(target.run_time_ticks);
    let Some(progress) = compute_scrobble_progress(
        kind,
        position_ticks,
        effective_runtime,
        played_to_completion,
    ) else {
        debug!(
            %item_id,
            ?kind,
            "Skipping scrobble because runtime is unknown and playback did not complete"
        );
        return;
    };

    let Some((mut payload, label)) = build_scrobble_media_payload(&target) else {
        return;
    };
    let rounded_progress = (progress * 100.0).round() / 100.0;
    // Trakt's `/scrobble/pause` endpoint rejects bookmarks below 1% progress
    // with `HTTP 422 {"error":"progress_too_low"}`. Skip the wasted request
    // upfront for Trakt pauses; `/scrobble/stop` still runs (and 422
    // `progress_too_low` responses are handled benignly by the client).
    if kind == ScrobblePlaybackKind::Pause
        && policy.provider == crate::scrobble::ScrobbleProvider::Trakt
        && rounded_progress < 1.0
    {
        debug!(
            user_id = %policy.user_id,
            provider = %policy.provider,
            %item_id,
            progress = rounded_progress,
            "Skipping Trakt scrobble.pause below 1% minimum progress threshold"
        );
        return;
    }
    payload["progress"] = json!(rounded_progress);

    let action_path = playback_action_path(kind);
    let mut ctx = policy.request_context(
        app_state,
        scrobble_state,
        rate_budget.budget,
        rate_budget.stop,
    );
    ctx.retry_on_rate_limit = kind != ScrobblePlaybackKind::Progress;
    ctx.delivery_superseded = rate_budget.superseded;
    let outcome = scrobble_state
        .client
        .scrobble(ctx, action_path, &payload)
        .await;
    handle_playback_scrobble_outcome(
        app_state,
        scrobble_state,
        policy,
        kind,
        played_to_completion,
        &target,
        &label,
        progress,
        action_path,
        ctx,
        outcome,
    )
    .await;
}

fn playback_action_path(kind: ScrobblePlaybackKind) -> &'static str {
    match kind {
        ScrobblePlaybackKind::Start
        | ScrobblePlaybackKind::Progress
        | ScrobblePlaybackKind::Unpause => "start",
        ScrobblePlaybackKind::Pause => "pause",
        ScrobblePlaybackKind::Stop => "stop",
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_playback_scrobble_outcome(
    app_state: &ScrobbleContext,
    scrobble_state: &ScrobbleState,
    policy: &CachedAccountPolicy,
    kind: ScrobblePlaybackKind,
    played_to_completion: bool,
    target: &ScrobbleMediaTarget,
    label: &str,
    progress: f64,
    action_path: &'static str,
    ctx: ScrobbleRequestContext<'_>,
    outcome: Result<crate::scrobble::client::ScrobbleActionResult, ScrobbleClientError>,
) {
    let account_key = (policy.user_id, policy.provider);
    match outcome {
        Ok(res) => {
            let detail = if res.duplicate {
                format!("{label} ({progress:.1}%) — 1 小时内重复上报已幂等跳过")
            } else if res.progress_too_low {
                format!("{label} ({progress:.1}%) — 进度低于 1%，上游跳过保存进度")
            } else {
                format!("{label} ({progress:.1}%) → {}", res.action)
            };
            scrobble_state.push_log(
                policy.user_id,
                policy.provider,
                format!("scrobble.{action_path}"),
                true,
                detail,
            );
            record_delivery_status(app_state, policy, None).await;
            if should_deliver_multi_episode_completion_tail(kind, played_to_completion, &res.action)
            {
                deliver_multi_episode_completion_tail(
                    app_state,
                    scrobble_state,
                    policy,
                    target,
                    ctx,
                )
                .await;
            }
        }
        Err(err) => {
            if let ScrobbleClientError::RateLimited { retry_after } = &err {
                scrobble_state
                    .backoff_progress(account_key, (*retry_after).max(PROGRESS_RATE_LIMIT_BACKOFF));
                if kind == ScrobblePlaybackKind::Progress {
                    info!(
                        user_id = %policy.user_id,
                        provider = %policy.provider,
                        retry_after_secs = retry_after.as_secs(),
                        "Scrobble progress keepalive rate-limited (429); backing off progress updates"
                    );
                    return;
                }
            }
            record_delivery_failure(
                app_state,
                scrobble_state,
                policy,
                &format!("scrobble.{action_path}"),
                Some(label),
                "Scrobble delivery failed",
                err,
            )
            .await;
        }
    }
}

#[inline]
fn should_deliver_multi_episode_completion_tail(
    kind: ScrobblePlaybackKind,
    played_to_completion: bool,
    action: &str,
) -> bool {
    // A stop may only have saved a pause. Append the remaining episodes
    // once the provider has confirmed the first watch.
    kind == ScrobblePlaybackKind::Stop && played_to_completion && action == "scrobble"
}

async fn deliver_multi_episode_completion_tail(
    app_state: &ScrobbleContext,
    scrobble_state: &ScrobbleState,
    policy: &CachedAccountPolicy,
    target: &ScrobbleMediaTarget,
    ctx: ScrobbleRequestContext<'_>,
) {
    if target.entity_type != "Episode" {
        return;
    }
    let Some(episode) = ResolvedEpisode::target(target) else {
        return;
    };
    if episode.end <= episode.start {
        return;
    }
    let watched_at = Utc::now();
    let extra_entries: Vec<_> = (episode.start + 1..=episode.end)
        .map(|number| episode.history(number, watched_at))
        .collect();
    for extra_payload in
        build_history_payload_chunks(&[], &extra_entries, true, SYNC_BATCH_CHUNK_SIZE)
    {
        match scrobble_state
            .client
            .sync_history(ctx, false, &extra_payload, None)
            .await
        {
            Ok(counts) => {
                scrobble_state.push_log(
                    policy.user_id,
                    policy.provider,
                    "history.add",
                    true,
                    format!(
                        "多集合并文件附加剧集 S{:02}E{:02}-E{:02} 已标记已看 ({})",
                        episode.season,
                        episode.start + 1,
                        episode.end,
                        counts.added_episodes
                    ),
                );
            }
            Err(err) => {
                record_delivery_failure(
                    app_state,
                    scrobble_state,
                    policy,
                    "history.add",
                    None,
                    "Multi-episode completion tail sync failed",
                    err,
                )
                .await;
                break;
            }
        }
    }
}

async fn deliver_playstate_batch(
    app_state: &ScrobbleContext,
    scrobble_state: &ScrobbleState,
    policy: &CachedAccountPolicy,
    played: bool,
    items: Vec<(i64, DateTime<Utc>)>,
    rate_budget: DeliveryWindow<'_>,
) {
    let mut timestamp_by_id: HashMap<i64, DateTime<Utc>> = HashMap::new();
    let mut unique_ids = Vec::new();
    for (id, at) in items {
        if timestamp_by_id.insert(id, at).is_none() {
            unique_ids.push(id);
        }
    }
    let targets =
        match emby_db::repo::scrobble::resolve_media_targets(&app_state.db, &unique_ids).await {
            Ok(rows) => rows,
            Err(err) => {
                warn!(error = %err, "Failed to resolve playstate targets for scrobble");
                return;
            }
        };

    // Filter to Movie/Episode, respect excluded libraries, and deduplicate by
    // `content_id` so multi-version & tree expansions collapse cleanly.
    let mut seen_keys = HashSet::new();
    let mut movies: Vec<(ExternalMediaIds, String, Option<i32>, DateTime<Utc>)> = Vec::new();
    let mut episodes: Vec<EpisodeHistoryEntry> = Vec::new();

    for target in targets {
        if policy.excluded_library_ids.contains(&target.library_id) {
            continue;
        }
        if !seen_keys.insert(target.content_id) {
            continue;
        }
        let at = timestamp_by_id
            .get(&target.version_id)
            .copied()
            .unwrap_or_else(Utc::now);
        match target.entity_type.as_str() {
            "Movie" => {
                let ids = ExternalMediaIds::from_provider_ids_json(&target.provider_ids);
                if !ids.is_empty() {
                    movies.push((ids, target.name, target.production_year, at));
                }
            }
            "Episode" => {
                if let Some(episode) = ResolvedEpisode::target(&target) {
                    episodes
                        .extend((episode.start..=episode.end).map(|num| episode.history(num, at)));
                }
            }
            _ => {}
        }
    }

    if movies.is_empty() && episodes.is_empty() {
        return;
    }

    let chunks = build_history_payload_chunks(&movies, &episodes, played, SYNC_BATCH_CHUNK_SIZE);
    let action_name = if played {
        "history.add"
    } else {
        "history.remove"
    };

    let ctx = policy.request_context(
        app_state,
        scrobble_state,
        rate_budget.budget,
        rate_budget.stop,
    );
    for payload in chunks {
        match scrobble_state
            .client
            .sync_history(ctx, !played, &payload, None)
            .await
        {
            Ok(counts) => {
                let not_found =
                    counts.not_found_movies + counts.not_found_shows + counts.not_found_episodes;
                let detail = if played {
                    format!(
                        "新增电影 {} / 剧集 {}（未匹配 {}）",
                        counts.added_movies, counts.added_episodes, not_found
                    )
                } else {
                    format!(
                        "移除电影 {} / 剧集 {}（未匹配 {}）",
                        counts.deleted_movies, counts.deleted_episodes, not_found
                    )
                };
                scrobble_state.push_log(policy.user_id, policy.provider, action_name, true, detail);
                record_delivery_status(app_state, policy, None).await;
            }
            Err(err) => {
                record_delivery_failure(
                    app_state,
                    scrobble_state,
                    policy,
                    action_name,
                    None,
                    "Manual playstate sync failed",
                    err,
                )
                .await;
                break;
            }
        }
    }
}

async fn deliver_favorites_batch(
    app_state: &ScrobbleContext,
    scrobble_state: &ScrobbleState,
    policy: &CachedAccountPolicy,
    is_favorite: bool,
    item_ids: Vec<i64>,
    rate_budget: DeliveryWindow<'_>,
) {
    let targets =
        match emby_db::repo::scrobble::resolve_media_targets(&app_state.db, &item_ids).await {
            Ok(rows) => rows,
            Err(err) => {
                warn!(error = %err, "Failed to resolve favorite targets for scrobble");
                return;
            }
        };

    // Trakt & DuckLog `/sync/favorites` only support Movies and Shows (Series).
    let mut seen_keys = HashSet::new();
    let mut movie_payloads = Vec::new();
    let mut show_payloads = Vec::new();

    for target in targets {
        if policy.excluded_library_ids.contains(&target.library_id) {
            continue;
        }
        if !seen_keys.insert(target.content_id) {
            continue;
        }
        let ids = ExternalMediaIds::from_provider_ids_json(&target.provider_ids);
        let Some(ids_json) = ids.to_trakt_ids_json() else {
            continue;
        };
        let mut entry = json!({ "ids": ids_json, "title": target.name });
        if let Some(year) = target.production_year {
            entry["year"] = json!(year);
        }
        match target.entity_type.as_str() {
            "Movie" => movie_payloads.push(entry),
            "Series" => show_payloads.push(entry),
            _ => {}
        }
    }

    if movie_payloads.is_empty() && show_payloads.is_empty() {
        return;
    }

    let mut payload = serde_json::Map::new();
    if !movie_payloads.is_empty() {
        payload.insert("movies".into(), Value::Array(movie_payloads));
    }
    if !show_payloads.is_empty() {
        payload.insert("shows".into(), Value::Array(show_payloads));
    }

    let action_name = if is_favorite {
        "favorite.add"
    } else {
        "favorite.remove"
    };
    let ctx = policy.request_context(
        app_state,
        scrobble_state,
        rate_budget.budget,
        rate_budget.stop,
    );
    match scrobble_state
        .client
        .sync_favorites(ctx, !is_favorite, &Value::Object(payload))
        .await
    {
        Ok(counts) => {
            let detail = if is_favorite {
                format!(
                    "已收藏（电影 {} / 剧集 {} / 未匹配 {}）",
                    counts.added_movies,
                    counts.added_shows,
                    counts.not_found_movies + counts.not_found_shows
                )
            } else {
                format!(
                    "已取消收藏（电影 {} / 剧集 {} / 未匹配 {}）",
                    counts.deleted_movies,
                    counts.deleted_shows,
                    counts.not_found_movies + counts.not_found_shows
                )
            };
            scrobble_state.push_log(policy.user_id, policy.provider, action_name, true, detail);
            record_delivery_status(app_state, policy, None).await;
        }
        Err(err) => {
            record_delivery_failure(
                app_state,
                scrobble_state,
                policy,
                action_name,
                None,
                "Favorite sync failed",
                err,
            )
            .await;
        }
    }
}

async fn record_delivery_status(
    app_state: &ScrobbleContext,
    policy: &CachedAccountPolicy,
    error: Option<&str>,
) {
    use emby_db::repo::scrobble;
    let provider = policy.provider.as_str();
    let result = match error {
        Some(message) => {
            scrobble::record_error(
                &app_state.db,
                policy.user_id,
                provider,
                policy.binding_version,
                Some(message),
            )
            .await
        }
        None => scrobble::clear_delivery_error(
            &app_state.db,
            policy.user_id,
            provider,
            policy.binding_version,
        )
        .await
        .map_err(Into::into),
    };
    if let Err(err) = result {
        debug!(?err, "Could not update scrobble delivery status");
    }
}

async fn record_delivery_failure(
    app_state: &ScrobbleContext,
    scrobble_state: &ScrobbleState,
    policy: &CachedAccountPolicy,
    action: &str,
    log_detail_prefix: Option<&str>,
    warn_msg: &str,
    err: crate::scrobble::ScrobbleClientError,
) {
    if matches!(
        err,
        ScrobbleClientError::Cancelled
            | ScrobbleClientError::StaleBinding
            | ScrobbleClientError::AccountDisconnected
            | ScrobbleClientError::ReauthRequired(_)
    ) {
        return;
    }
    let msg = err.to_string();
    warn!(
        user_id = %policy.user_id,
        provider = %policy.provider,
        action,
        error = %msg,
        "{warn_msg}"
    );
    let detail = match log_detail_prefix {
        Some(prefix) => format!("{prefix}: {msg}"),
        None => msg.clone(),
    };
    scrobble_state.push_log(policy.user_id, policy.provider, action, false, detail);
    record_delivery_status(app_state, policy, Some(&msg)).await;
}

/// Computes scrobble progress percentage (0.0..=100.0):
/// - Explicit completion always sends `100.0` so remote records a watch even if
///   local position is missing or below the remote account's custom threshold.
/// - `Start` / `Unpause` with unknown runtime sends `0.0`.
/// - `Pause` / `Stop` with unknown runtime and `!played_to_completion` returns
///   `None` (prevents division by zero and avoids sending bogus 0%/100%).
pub fn compute_scrobble_progress(
    kind: ScrobblePlaybackKind,
    position_ticks: Option<i64>,
    run_time_ticks: Option<i64>,
    played_to_completion: bool,
) -> Option<f64> {
    if played_to_completion && matches!(kind, ScrobblePlaybackKind::Stop) {
        return Some(100.0);
    }
    match run_time_ticks.filter(|&rt| rt > 0) {
        Some(rt) => {
            let pos = position_ticks.unwrap_or(0).max(0);
            Some(((pos as f64 / rt as f64) * 100.0).clamp(0.0, 100.0))
        }
        None => match kind {
            ScrobblePlaybackKind::Start | ScrobblePlaybackKind::Unpause => Some(0.0),
            ScrobblePlaybackKind::Progress
            | ScrobblePlaybackKind::Pause
            | ScrobblePlaybackKind::Stop => None,
        },
    }
}

fn build_scrobble_media_payload(target: &ScrobbleMediaTarget) -> Option<(Value, String)> {
    match target.entity_type.as_str() {
        "Movie" => {
            let ids = ExternalMediaIds::from_provider_ids_json(&target.provider_ids);
            let ids_json = ids.to_trakt_ids_json()?;
            let mut movie = json!({ "ids": ids_json, "title": target.name });
            if let Some(year) = target.production_year {
                movie["year"] = json!(year);
            }
            Some((json!({ "movie": movie }), target.name.clone()))
        }
        "Episode" => {
            let resolved = ResolvedEpisode::target(target)?;
            let show_ids_json = resolved.show_ids.to_trakt_ids_json()?;
            let season = resolved.season;
            let number = resolved.start;
            let mut show = json!({ "ids": show_ids_json });
            if let Some(name) = target.series_name.as_deref() {
                show["title"] = json!(name);
            }
            if let Some(year) = target.series_year {
                show["year"] = json!(year);
            }
            let mut episode = json!({
                "season": season,
                "number": number,
            });
            if let Some(ep_ids_json) = resolved.episode_ids.and_then(|ids| ids.to_trakt_ids_json())
            {
                episode["ids"] = ep_ids_json;
            }
            let label = format!(
                "{} S{:02}E{:02}",
                target.series_name.as_deref().unwrap_or(&target.name),
                season,
                number
            );
            Some((
                json!({
                    "show": show,
                    "episode": episode,
                }),
                label,
            ))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scrobble::history::group_episodes_for_trakt;
    use crate::scrobble::provider::{ScrobbleProvider, extract_episode_own_ids};
    use std::time::Instant;

    #[tokio::test]
    async fn closed_job_admission_stops_producers_without_consuming_a_batch() {
        let context = crate::runtime::tests::test_state().scrobble_context();
        context
            .jobs
            .cancel_all_jobs(emby_core::jobs::CancelReason::ServerShutdown);
        let state = Arc::new(ScrobbleState::new());
        let (_ordinary, shutdown) = watch::channel(false);
        let mut library = JoinSet::new();
        let mut pending = LibrarySyncBatch::from(vec![1]);
        assert!(!spawn_library_sync(
            &context,
            &state,
            &mut pending,
            &mut library,
            &shutdown,
        ));
        assert!(library.is_empty() && !pending.is_empty());
        let (tx, rx) = mpsc::channel(1);
        assert!(start_scrobble_dispatcher(context, state, rx, shutdown).is_err());
        assert!(tx.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn admitted_dispatcher_drains_terminal_events_and_joins_before_releasing_lease()
    -> anyhow::Result<()> {
        let app = crate::runtime::tests::test_state().scrobble_context();
        let jobs = app.jobs.clone();
        let scrobble = Arc::new(ScrobbleState::new());
        let user = Uuid::from_u128(1);
        scrobble.seed_policy(dummy_policy(user)).await;
        let (tx, rx) = mpsc::channel(8);
        let (sent, mut observed) = mpsc::channel(1);
        let worker = jobs.maintenance.start_worker(|shutdown| {
            tokio::spawn(async move {
                run_dispatcher(
                    &app,
                    &scrobble,
                    rx,
                    shutdown,
                    app.jobs.subscribe_job_shutdown(),
                    move |_, batch, budget, stop| {
                        let sent = sent.clone();
                        async move {
                            let label = match batch.events {
                                BatchEvents::Single(event) => event.kind_label(),
                                BatchEvents::PlaystateMerged { .. } => "watched",
                                BatchEvents::FavoritesMerged { .. } => "favorite",
                            };
                            let (resume, done) = tokio::sync::oneshot::channel();
                            if sent.send((label, budget, resume, stop)).await.is_ok() {
                                let _ = done.await;
                            }
                        }
                    },
                )
                .await;
            })
        })?;
        tx.send(playback_work(user, 1, "busy", ScrobblePlaybackKind::Start, 0).event)
            .await?;
        let (label, _, release, stop) = observed
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("no active delivery"))?;
        assert_eq!(label, "scrobble.start");
        for event in [
            playback_work(user, 2, "progress", ScrobblePlaybackKind::Progress, 5).event,
            playback_work(user, 1, "busy", ScrobblePlaybackKind::Stop, 1000).event,
            ScrobbleEvent::PlaystateChanged {
                user_id: user,
                item_ids: vec![3],
                library_id: None,
                played: true,
                occurred_at: DateTime::UNIX_EPOCH,
            },
            ScrobbleEvent::FavoriteChanged {
                user_id: user,
                item_id: 4,
                library_id: None,
                is_favorite: true,
            },
        ] {
            tx.send(event).await?;
        }
        jobs.maintenance.stop_workers();
        jobs.cancel_all_jobs(emby_core::jobs::CancelReason::ServerShutdown);
        assert!(jobs.try_track_job().is_none());
        tx.closed().await;
        assert!(!*stop.borrow());
        let _ = release.send(());
        for expected in ["scrobble.stop", "watched", "favorite", "scrobble.progress"] {
            let (label, budget, resume, stop) = observed
                .recv()
                .await
                .ok_or_else(|| anyhow::anyhow!("missing {expected}"))?;
            assert_eq!(label, expected);
            assert!(!*stop.borrow());
            assert_eq!(budget, SHUTDOWN_RATE_WAIT_BUDGET);
            assert!(futures_util::poll!(Box::pin(jobs.maintenance.drain_leases())).is_pending());
            let _ = resume.send(());
        }
        worker.await?;
        jobs.maintenance.drain_leases().await;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn restore_joins_active_delivery_without_starting_queued_work() -> anyhow::Result<()> {
        let app = crate::runtime::tests::test_state().scrobble_context();
        let jobs = app.jobs.clone();
        let state = Arc::new(ScrobbleState::new());
        let user = Uuid::from_u128(1);
        state.seed_policy(dummy_policy(user)).await;
        let (tx, rx) = mpsc::channel(2);
        let (sent, mut observed) = mpsc::channel(2);
        let (release, gate) = watch::channel(false);
        let worker = jobs.maintenance.start_worker(|shutdown| {
            tokio::spawn(async move {
                run_dispatcher(
                    &app,
                    &state,
                    rx,
                    shutdown,
                    app.jobs.subscribe_job_shutdown(),
                    move |_, _, _, mut stop| {
                        let sent = sent.clone();
                        let mut wait = gate.clone();
                        async move {
                            let _ = sent.send(()).await;
                            wait_for_shutdown(&mut stop).await;
                            wait_for_shutdown(&mut wait).await;
                        }
                    },
                )
                .await;
            })
        })?;
        tx.send(playback_work(user, 1, "one", ScrobblePlaybackKind::Start, 0).event)
            .await?;
        assert_eq!(observed.recv().await, Some(()));
        tx.send(playback_work(user, 1, "one", ScrobblePlaybackKind::Stop, 1000).event)
            .await?;
        let mut restore = Box::pin(jobs.maintenance.quiesce());
        assert!(futures_util::poll!(&mut restore).is_pending());
        tx.closed().await;
        assert!(futures_util::poll!(&mut restore).is_pending());
        release.send_replace(true);
        restore.await?;
        worker.await?;
        assert!(observed.recv().await.is_none());
        Ok(())
    }

    #[test]
    fn shutdown_stop_discards_only_earlier_starts_for_that_session() {
        let user = Uuid::from_u128(1);
        let start = playback_work(user, 1, "one", ScrobblePlaybackKind::Start, 0);
        let other = playback_work(user, 1, "two", ScrobblePlaybackKind::Start, 0);
        let stop = playback_work(user, 1, "one", ScrobblePlaybackKind::Stop, 1000);
        let mut queue = VecDeque::from([start.clone(), other.clone(), stop, start.clone()]);
        assert!(take_for_drain(&mut queue).is_some_and(|work| work.is_terminal()));
        assert_eq!(queue.len(), 2);
        assert_eq!(
            queue[0].playback_session_key(),
            other.playback_session_key()
        );
        assert_eq!(
            queue[1].playback_session_key(),
            start.playback_session_key()
        );
    }

    #[test]
    fn newly_ready_accounts_run_before_a_busy_account_reenters() {
        let mut schedule = AccountSchedule::default();
        let queues = HashMap::new();
        let keys: Vec<_> = (1..=8)
            .map(|n| (Uuid::from_u128(n), ScrobbleProvider::Trakt))
            .collect();
        for &key in &keys {
            schedule.queued(key);
        }
        for &key in &keys {
            assert_eq!(schedule.take(&queues, false), Some(key));
            schedule.active.insert(key);
            schedule.queued(key);
            schedule.active.remove(&key);
            schedule.queued(key);
        }
        assert_eq!(schedule.ready.into_iter().collect::<Vec<_>>(), keys);
    }

    fn dummy_policy(user_id: Uuid) -> CachedAccountPolicy {
        CachedAccountPolicy {
            user_id,
            provider: ScrobbleProvider::Trakt,
            binding_version: 1,
            scrobble_enabled: true,
            sync_manual_playstate: true,
            sync_favorites: true,
            excluded_library_ids: HashSet::new(),
        }
    }

    fn playback_work(
        user_id: Uuid,
        item_id: i64,
        session_id: &str,
        kind: ScrobblePlaybackKind,
        pos: i64,
    ) -> QueuedWork {
        QueuedWork {
            generation: 1,
            policy: dummy_policy(user_id),
            event: ScrobbleEvent::Playback {
                kind,
                user_id,
                item_id,
                library_id: None,
                session_id: session_id.into(),
                play_session_id: Some("ps1".into()),
                position_ticks: Some(pos),
                run_time_ticks: Some(1000),
                played_to_completion: false,
            },
        }
    }

    #[test]
    fn coalesces_pause_unpause_only_within_same_session() {
        let user = Uuid::new_v4();
        let item = 10_i64;
        let mut q = VecDeque::new();

        enqueue_with_coalescing(
            &mut q,
            playback_work(user, item, "s1", ScrobblePlaybackKind::Pause, 100),
            64,
        );
        enqueue_with_coalescing(
            &mut q,
            playback_work(user, item, "s2", ScrobblePlaybackKind::Pause, 200),
            64,
        );
        enqueue_with_coalescing(
            &mut q,
            playback_work(user, item, "s1", ScrobblePlaybackKind::Unpause, 150),
            64,
        );

        assert_eq!(
            q.len(),
            2,
            "different sessions must not overwrite each other"
        );
        match &q[0].event {
            ScrobbleEvent::Playback {
                kind,
                session_id,
                position_ticks,
                ..
            } => {
                assert_eq!(*kind, ScrobblePlaybackKind::Pause);
                assert_eq!(session_id, "s2");
                assert_eq!(*position_ticks, Some(200));
            }
            _ => panic!("expected playback"),
        }
        match &q[1].event {
            ScrobbleEvent::Playback {
                kind,
                session_id,
                position_ticks,
                ..
            } => {
                assert_eq!(*kind, ScrobblePlaybackKind::Unpause);
                assert_eq!(session_id, "s1");
                assert_eq!(*position_ticks, Some(150));
            }
            _ => panic!("expected playback"),
        }
    }

    #[test]
    fn stop_supersedes_same_item_pause_but_preserves_other_episode_events() {
        let user = Uuid::new_v4();
        let ep1 = 20_i64;
        let ep2 = 21_i64;
        let mut q = VecDeque::new();

        enqueue_with_coalescing(
            &mut q,
            playback_work(user, ep1, "s1", ScrobblePlaybackKind::Pause, 500),
            64,
        );
        enqueue_with_coalescing(
            &mut q,
            playback_work(user, ep1, "s1", ScrobblePlaybackKind::Stop, 950),
            64,
        );
        enqueue_with_coalescing(
            &mut q,
            playback_work(user, ep2, "s1", ScrobblePlaybackKind::Start, 0),
            64,
        );

        assert_eq!(q.len(), 2);
        assert!(
            matches!(q[0].event, ScrobbleEvent::Playback { kind: ScrobblePlaybackKind::Stop, item_id, .. } if item_id == ep1)
        );
        assert!(
            matches!(q[1].event, ScrobbleEvent::Playback { kind: ScrobblePlaybackKind::Start, item_id, .. } if item_id == ep2)
        );
    }

    #[test]
    fn full_queue_evicts_pause_before_dropping_critical_stop() {
        let user = Uuid::new_v4();
        let mut q = VecDeque::new();

        enqueue_with_coalescing(
            &mut q,
            playback_work(user, 30, "s1", ScrobblePlaybackKind::Pause, 10),
            2,
        );
        enqueue_with_coalescing(
            &mut q,
            playback_work(user, 31, "s2", ScrobblePlaybackKind::Start, 0),
            2,
        );
        let dropped = enqueue_with_coalescing(
            &mut q,
            playback_work(user, 32, "s3", ScrobblePlaybackKind::Stop, 900),
            2,
        );

        assert!(
            dropped.is_none(),
            "pause should be evicted without dropping critical events"
        );
        assert_eq!(q.len(), 2);
        assert!(q.iter().all(|w| !w.is_coalescible_pause_unpause()));
    }

    #[test]
    fn full_queue_start_does_not_evict_critical_stop() {
        let user = Uuid::new_v4();
        let stop1 = 40_i64;
        let stop2 = 41_i64;
        let mut q = VecDeque::new();

        enqueue_with_coalescing(
            &mut q,
            playback_work(user, stop1, "s1", ScrobblePlaybackKind::Stop, 900),
            2,
        );
        enqueue_with_coalescing(
            &mut q,
            playback_work(user, stop2, "s2", ScrobblePlaybackKind::Stop, 950),
            2,
        );
        let dropped = enqueue_with_coalescing(
            &mut q,
            playback_work(user, 42, "s3", ScrobblePlaybackKind::Start, 0),
            2,
        );

        assert!(
            dropped.is_some(),
            "non-critical Start should be dropped when queue holds only critical Stop events"
        );
        assert_eq!(q.len(), 2);
        assert!(q.iter().all(|w| matches!(
            w.event,
            ScrobbleEvent::Playback {
                kind: ScrobblePlaybackKind::Stop,
                ..
            }
        )));
    }

    #[test]
    fn progress_calculation_handles_completion_and_unknown_runtime() {
        assert_eq!(
            compute_scrobble_progress(ScrobblePlaybackKind::Stop, None, None, true),
            Some(100.0)
        );
        assert_eq!(
            compute_scrobble_progress(ScrobblePlaybackKind::Stop, Some(100), Some(1000), true),
            Some(100.0)
        );
        assert_eq!(
            compute_scrobble_progress(ScrobblePlaybackKind::Start, None, None, false),
            Some(0.0)
        );
        assert_eq!(
            compute_scrobble_progress(ScrobblePlaybackKind::Pause, Some(100), None, false),
            None
        );
        assert_eq!(
            compute_scrobble_progress(ScrobblePlaybackKind::Stop, Some(100), Some(0), false),
            None
        );
        assert_eq!(
            compute_scrobble_progress(ScrobblePlaybackKind::Pause, Some(250), Some(1000), false),
            Some(25.0)
        );
        assert_eq!(
            compute_scrobble_progress(ScrobblePlaybackKind::Progress, Some(250), None, false),
            None,
            "Progress with unknown runtime must return None rather than sending bogus 0%"
        );
        assert_eq!(
            compute_scrobble_progress(ScrobblePlaybackKind::Progress, Some(500), Some(1000), false),
            Some(50.0)
        );
    }

    #[test]
    fn progress_coalesces_within_session_and_is_superseded_by_pause_or_stop() {
        let user = Uuid::new_v4();
        let item = 77_i64;
        let mut q = VecDeque::new();

        enqueue_with_coalescing(
            &mut q,
            playback_work(user, item, "s1", ScrobblePlaybackKind::Progress, 200),
            64,
        );
        enqueue_with_coalescing(
            &mut q,
            playback_work(user, item, "s2", ScrobblePlaybackKind::Progress, 300),
            64,
        );
        enqueue_with_coalescing(
            &mut q,
            playback_work(user, item, "s1", ScrobblePlaybackKind::Progress, 450),
            64,
        );
        assert_eq!(q.len(), 2);
        assert!(matches!(
            q[1].event,
            ScrobbleEvent::Playback {
                kind: ScrobblePlaybackKind::Progress,
                position_ticks: Some(450),
                ..
            }
        ));

        // Pause on s1 supersedes pending Progress on s1 while preserving s2's Progress.
        enqueue_with_coalescing(
            &mut q,
            playback_work(user, item, "s1", ScrobblePlaybackKind::Pause, 460),
            64,
        );
        assert_eq!(q.len(), 2);
        assert!(matches!(
            q[1].event,
            ScrobbleEvent::Playback {
                kind: ScrobblePlaybackKind::Pause,
                position_ticks: Some(460),
                ..
            }
        ));

        // Stop on s2 supersedes pending Progress on s2.
        enqueue_with_coalescing(
            &mut q,
            playback_work(user, item, "s2", ScrobblePlaybackKind::Stop, 950),
            64,
        );
        assert_eq!(q.len(), 2);
        assert!(matches!(
            q[0].event,
            ScrobbleEvent::Playback {
                kind: ScrobblePlaybackKind::Pause,
                ..
            }
        ));
        assert!(matches!(
            q[1].event,
            ScrobbleEvent::Playback {
                kind: ScrobblePlaybackKind::Stop,
                ..
            }
        ));
    }

    #[test]
    fn full_queue_evicts_progress_first_before_pause_start_or_stop() {
        let user = Uuid::new_v4();
        let mut q = VecDeque::new();
        enqueue_with_coalescing(
            &mut q,
            playback_work(user, 1, "s1", ScrobblePlaybackKind::Pause, 100),
            2,
        );
        enqueue_with_coalescing(
            &mut q,
            playback_work(user, 2, "s2", ScrobblePlaybackKind::Progress, 200),
            2,
        );
        let dropped = enqueue_with_coalescing(
            &mut q,
            playback_work(user, 3, "s3", ScrobblePlaybackKind::Stop, 900),
            2,
        );
        assert!(dropped.is_none());
        assert_eq!(q.len(), 2);
        assert!(q.iter().all(|w| !w.is_coalescible_progress()));
    }

    #[test]
    fn progress_rate_limit_backoff_enforces_minimum_10_minute_window() {
        let state = ScrobbleState::new();
        let key = (Uuid::new_v4(), ScrobbleProvider::Trakt);
        let t0 = Instant::now();

        assert!(!state.is_progress_backed_off_at(key, t0));
        // Even a 5-second Retry-After enforces at least PROGRESS_RATE_LIMIT_BACKOFF (10m).
        state.backoff_progress_at(key, t0, Duration::from_secs(5));
        assert!(state.is_progress_backed_off_at(key, t0 + Duration::from_secs(599)));
        assert!(!state.is_progress_backed_off_at(key, t0 + Duration::from_secs(600)));

        // Larger server Retry-After (e.g. 20m) is preserved in full.
        state.backoff_progress_at(key, t0, Duration::from_secs(20 * 60));
        assert!(state.is_progress_backed_off_at(key, t0 + Duration::from_secs(19 * 60)));
        assert!(!state.is_progress_backed_off_at(key, t0 + Duration::from_secs(20 * 60 + 1)));
    }

    #[test]
    fn outbound_scrobble_and_history_attach_episode_ids_only_when_unambiguous() {
        let target = ScrobbleMediaTarget {
            version_id: 500,
            entity_type: "Episode".into(),
            library_id: 1,
            content_id: 1,
            name: "Pilot".into(),
            production_year: Some(2008),
            provider_ids: json!({ "Tmdb": "62085", "Tvdb": "349232", "Imdb": "tt0959621" }),
            season_number: Some(1),
            episode_number: Some(1),
            episode_end_number: None,
            media_path: Some("/tv/Breaking.Bad.S01E01.mkv".into()),
            series_name: Some("Breaking Bad".into()),
            series_year: Some(2008),
            series_provider_ids: Some(json!({ "Tmdb": "1396" })),
            run_time_ticks: Some(30_000_000_000),
        };
        let Some((scrobble_payload, _)) = build_scrobble_media_payload(&target) else {
            panic!("missing payload")
        };
        assert_eq!(scrobble_payload["episode"]["ids"]["tmdb"], 62085);
        assert_eq!(scrobble_payload["episode"]["ids"]["tvdb"], 349232);
        assert_eq!(scrobble_payload["episode"]["ids"]["imdb"], "tt0959621");

        let show_ids = ExternalMediaIds {
            tmdb: Some(1396),
            imdb: None,
            tvdb: None,
        };
        let ep_ids = extract_episode_own_ids(&target.provider_ids, &show_ids);
        let now = Utc::now();
        let entries = vec![
            // Single episode -> includes episode.ids
            EpisodeHistoryEntry {
                show_ids: show_ids.clone(),
                season: 1,
                number: 1,
                episode_ids: Some(ep_ids),
                watched_at: now,
            },
            // Multi-episode E02-E03 -> omits episode.ids
            EpisodeHistoryEntry {
                show_ids: show_ids.clone(),
                season: 1,
                number: 2,
                episode_ids: None,
                watched_at: now,
            },
            EpisodeHistoryEntry {
                show_ids,
                season: 1,
                number: 3,
                episode_ids: None,
                watched_at: now,
            },
        ];
        let grouped = group_episodes_for_trakt(&entries, true);
        let Some(eps_json) = grouped[0]["seasons"][0]["episodes"].as_array() else {
            panic!("missing episodes")
        };
        assert_eq!(eps_json.len(), 3);
        assert_eq!(eps_json[0]["ids"]["tmdb"], 62085);
        assert!(eps_json[1].get("ids").is_none());
        assert!(eps_json[2].get("ids").is_none());
    }

    #[test]
    fn multi_episode_completion_tail_is_skipped_on_409_duplicate_or_incomplete_stop() {
        assert!(should_deliver_multi_episode_completion_tail(
            ScrobblePlaybackKind::Stop,
            true,
            "scrobble",
        ));
        for action in ["duplicate", "progress_too_low", "pause"] {
            assert!(!should_deliver_multi_episode_completion_tail(
                ScrobblePlaybackKind::Stop,
                true,
                action
            ));
        }
        assert!(!should_deliver_multi_episode_completion_tail(
            ScrobblePlaybackKind::Stop,
            false,
            "scrobble",
        ));
        assert!(!should_deliver_multi_episode_completion_tail(
            ScrobblePlaybackKind::Pause,
            true,
            "scrobble",
        ));
    }

    #[test]
    fn record_library_items_for_debounce_merges_requeued_items_and_sets_wakeup() {
        let mut pending = LibrarySyncBatch::default();
        let mut deadline = None;
        let debounce = Duration::from_secs(15);

        record_library_items_for_debounce(&mut pending, &mut deadline, vec![10, 20], debounce);
        assert_eq!(pending, LibrarySyncBatch::from(vec![10, 20]));
        assert!(deadline.is_some());

        // Simulating drain + transient load failure while new item 30 arrived.
        let drained = std::mem::take(&mut pending);
        deadline = None;
        record_library_items_for_debounce(&mut pending, &mut deadline, vec![20, 30], debounce);
        record_library_items_for_debounce(&mut pending, &mut deadline, drained, debounce);

        assert_eq!(pending, LibrarySyncBatch::from(vec![10, 20, 30]));
        assert!(deadline.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn stop_preempts_in_flight_progress_rate_wait_and_shutdown_preempts_start_before_stop()
    -> anyhow::Result<()> {
        let app = crate::runtime::tests::test_state().scrobble_context();
        let jobs = app.jobs.clone();
        let scrobble = Arc::new(ScrobbleState::new());
        let user = Uuid::from_u128(99);
        scrobble.seed_policy(dummy_policy(user)).await;
        let (tx, rx) = mpsc::channel(8);
        let (observed_tx, mut observed_rx) = mpsc::channel(4);

        let worker = jobs.maintenance.start_worker(|shutdown| {
            tokio::spawn(async move {
                run_dispatcher(
                    &app,
                    &scrobble,
                    rx,
                    shutdown,
                    app.jobs.subscribe_job_shutdown(),
                    move |_, mut batch, _, mut stop| {
                        let observed_tx = observed_tx.clone();
                        async move {
                            let label = match &batch.events {
                                BatchEvents::Single(ev) => ev.kind_label(),
                                _ => "batch",
                            };
                            let mut superseded = batch.superseded.take();
                            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
                            let _ = observed_tx.send((label, started_tx)).await;
                            // Wait in pre-send rate-limit phase: wakes on either superseded or stop.
                            tokio::select! {
                                _ = started_rx => {}
                                _ = wait_for_shutdown(&mut stop) => {}
                                _ = async {
                                    if let Some(rx) = superseded.as_mut() {
                                        wait_for_shutdown(rx).await;
                                    } else {
                                        std::future::pending::<()>().await;
                                    }
                                } => {}
                            }
                        }
                    },
                )
                .await;
            })
        })?;

        // 1. In-flight Progress on session "s1" is preempted in 0ms when same-session Stop arrives.
        tx.send(playback_work(user, 1, "s1", ScrobblePlaybackKind::Progress, 200).event)
            .await?;
        let (first_label, _hold_progress) = observed_rx
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("missing progress start"))?;
        assert_eq!(first_label, "scrobble.progress");

        // Different session Stop must NOT preempt s1's Progress.
        tx.send(playback_work(user, 1, "s2", ScrobblePlaybackKind::Stop, 900).event)
            .await?;
        tokio::task::yield_now().await;
        assert!(observed_rx.try_recv().is_err());

        // Same-session Stop immediately preempts s1's waiting Progress!
        tx.send(playback_work(user, 1, "s1", ScrobblePlaybackKind::Stop, 950).event)
            .await?;
        let (second_label, release_s2_stop) = observed_rx
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("progress was not preempted by same-session stop"))?;
        assert_eq!(second_label, "scrobble.stop");
        let _ = release_s2_stop.send(());
        let (third_label, release_s1_stop) = observed_rx
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("missing s1 stop"))?;
        assert_eq!(third_label, "scrobble.stop");
        let _ = release_s1_stop.send(());

        // 2. In-flight Start on session "s3" is preempted on shutdown drain when s3 Stop is queued.
        tx.send(playback_work(user, 2, "s3", ScrobblePlaybackKind::Start, 0).event)
            .await?;
        let (start_label, _hold_start) = observed_rx
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("missing s3 start"))?;
        assert_eq!(start_label, "scrobble.start");
        tx.send(playback_work(user, 2, "s3", ScrobblePlaybackKind::Stop, 1000).event)
            .await?;
        jobs.maintenance.stop_workers();

        let (drained_stop_label, release_s3_stop) = observed_rx.recv().await.ok_or_else(|| {
            anyhow::anyhow!("shutdown drain did not preempt s3 start for s3 stop")
        })?;
        assert_eq!(drained_stop_label, "scrobble.stop");
        let _ = release_s3_stop.send(());
        worker.await?;
        Ok(())
    }
}
