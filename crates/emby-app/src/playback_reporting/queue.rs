use chrono::{DateTime, Utc};

use std::collections::VecDeque;
use std::sync::{
    Arc, Mutex as StdMutex,
    atomic::{AtomicU64, Ordering},
};
use tokio::sync::{Notify, oneshot};
use uuid::Uuid;

use emby_core::concurrency::lock_unpoisoned;
use emby_core::playback_reporting::{
    DEFAULT_PLAYBACK_QUEUE_CAPACITY, PlaybackReportingConfig, STALE_PLAYBACK_TIMEOUT_SECS,
};
#[derive(Debug)]
pub enum PlaybackReportingEvent {
    Start {
        session_id: String,
        user_id: Uuid,
        logical_item_id: i64,
        item_id: i64,
        play_session_id: Option<String>,
        play_method: Option<String>,
        is_paused: Option<bool>,
        client_name: Option<String>,
        device_id: String,
        device_name: Option<String>,
        remote_address: Option<String>,
        occurred_at: DateTime<Utc>,
    },
    Progress {
        session_id: String,
        user_id: Uuid,
        logical_item_id: Option<i64>,
        item_id: Option<i64>,
        play_session_id: Option<String>,
        play_method: Option<String>,
        is_paused: Option<bool>,
        client_name: Option<String>,
        device_id: String,
        device_name: Option<String>,
        remote_address: Option<String>,
        /// First heartbeat in the queued interval. Equal to occurred_at on enqueue.
        first_occurred_at: DateTime<Utc>,
        occurred_at: DateTime<Utc>,
    },
    Ping {
        session_id: String,
        play_session_id: String,
        first_occurred_at: DateTime<Utc>,
        occurred_at: DateTime<Utc>,
    },
    Stop {
        session_id: String,
        user_id: Uuid,
        logical_item_id: Option<i64>,
        item_id: Option<i64>,
        play_session_id: Option<String>,
        occurred_at: DateTime<Utc>,
    },
    /// A policy change is an ordering boundary. Earlier reports use the
    /// previous minimum duration even if the worker is processing a backlog.
    SetPolicy(PlaybackReportingConfig),
    /// Persists in-flight tracker snapshots to PostgreSQL without terminating
    /// active playback sessions (used by deterministic tests and maintenance).
    Flush(oneshot::Sender<crate::AppResult<()>>),
}

impl PlaybackReportingEvent {
    pub fn is_plain_heartbeat(&self) -> bool {
        self.heartbeat_interval().is_some()
    }

    pub fn is_control(&self) -> bool {
        matches!(self, Self::SetPolicy(_) | Self::Flush(_))
    }

    fn session_id(&self) -> Option<&str> {
        match self {
            Self::Start { session_id, .. }
            | Self::Progress { session_id, .. }
            | Self::Ping { session_id, .. }
            | Self::Stop { session_id, .. } => Some(session_id.as_str()),
            Self::SetPolicy(_) | Self::Flush(_) => None,
        }
    }

    fn heartbeat_interval(&self) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
        match self {
            Self::Progress {
                is_paused: None,
                play_method: None,
                first_occurred_at,
                occurred_at,
                ..
            }
            | Self::Ping {
                first_occurred_at,
                occurred_at,
                ..
            } => Some((*first_occurred_at, *occurred_at)),
            _ => None,
        }
    }

    fn extend_heartbeat(&mut self, next: &Self) -> bool {
        let (Some((first, last)), Some((start, end))) =
            (self.heartbeat_interval(), next.heartbeat_interval())
        else {
            return false;
        };
        // Never bridge a disconnect or reorder a late heartbeat. Capping the
        // combined span also bounds the gap between every pair of samples.
        if start < last
            || end < start
            || end - first > chrono::Duration::seconds(STALE_PLAYBACK_TIMEOUT_SECS)
        {
            return false;
        }
        let latest = match (self, next) {
            (
                Self::Progress {
                    user_id,
                    logical_item_id,
                    item_id,
                    play_session_id,
                    occurred_at,
                    ..
                },
                Self::Progress {
                    user_id: user,
                    logical_item_id: logical,
                    item_id: item,
                    play_session_id: ps,
                    ..
                },
            ) if user_id == user
                && logical_item_id == logical
                && item_id == item
                && play_session_id == ps =>
            {
                occurred_at
            }
            (
                Self::Ping {
                    play_session_id,
                    occurred_at,
                    ..
                },
                Self::Ping {
                    play_session_id: ps,
                    ..
                },
            ) if play_session_id == ps => occurred_at,
            _ => return false,
        };
        *latest = end;
        true
    }
}

struct QueueInner {
    state: StdMutex<QueueState>,
    notify: Notify,
    space: Notify,
    capacity: usize,
    dropped_heartbeats: AtomicU64,
    dropped_critical: AtomicU64,
}

/// Keep producer state alongside the transition deltas without changing the
/// public Progress constructor used by independent reporting producers.
#[derive(Debug, PartialEq)]
pub(super) struct ProgressSnapshot {
    pub(super) paused: bool,
    pub(super) method: Option<String>,
}

pub(super) struct QueuedReport {
    pub(super) event: PlaybackReportingEvent,
    pub(super) snapshot: Option<ProgressSnapshot>,
}

#[derive(Default)]
struct QueueState {
    events: VecDeque<QueuedReport>,
    closed: bool,
}

/// Non-blocking, bounded playback-reporting queue that coalesces redundant
/// plain heartbeats per playback instance while preserving ordering and
/// prioritizing lifecycle transitions over plain heartbeats.
#[derive(Clone)]
pub struct PlaybackReportingQueue {
    inner: Arc<QueueInner>,
}

impl Default for PlaybackReportingQueue {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_PLAYBACK_QUEUE_CAPACITY)
    }
}

impl PlaybackReportingQueue {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            inner: Arc::new(QueueInner {
                state: StdMutex::new(QueueState::default()),
                notify: Notify::new(),
                space: Notify::new(),
                capacity: capacity.max(1),
                dropped_heartbeats: AtomicU64::new(0),
                dropped_critical: AtomicU64::new(0),
            }),
        }
    }

    /// Enqueues an event without blocking. Returns `false` if the queue is
    /// closed or an incoming event had to be dropped under saturation.
    pub fn enqueue(&self, event: PlaybackReportingEvent) -> bool {
        self.push(event, None)
    }

    pub(crate) fn enqueue_progress(
        &self,
        event: PlaybackReportingEvent,
        paused: bool,
        method: Option<String>,
    ) -> bool {
        self.push(event, Some(ProgressSnapshot { paused, method }))
    }

    fn push(&self, event: PlaybackReportingEvent, snapshot: Option<ProgressSnapshot>) -> bool {
        let mut guard = lock_unpoisoned(&self.inner.state);
        if guard.closed {
            return false;
        }

        // Coalesce trailing plain heartbeats for the same session/user without
        // ever reordering across a critical lifecycle transition.
        if event.is_plain_heartbeat()
            && Self::try_coalesce_trailing_heartbeat(&mut guard.events, &event, snapshot.as_ref())
        {
            return true;
        }

        if guard.events.len() >= self.inner.capacity {
            if event.is_plain_heartbeat() {
                self.inner
                    .dropped_heartbeats
                    .fetch_add(1, Ordering::Relaxed);
                return false;
            }
            // Controls must not evict events they promise to flush or settle.
            if event.is_control() {
                return false;
            }
            if let Some(pos) = guard
                .events
                .iter()
                .position(|e| e.event.is_plain_heartbeat())
            {
                guard.events.remove(pos);
                self.inner
                    .dropped_heartbeats
                    .fetch_add(1, Ordering::Relaxed);
            } else {
                self.inner.dropped_critical.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    capacity = self.inner.capacity,
                    "Playback reporting queue saturated with critical events"
                );
                let Some(pos) = guard.events.iter().position(|e| !e.event.is_control()) else {
                    return false;
                };
                guard.events.remove(pos);
            }
        }

        guard.events.push_back(QueuedReport { event, snapshot });
        drop(guard);
        self.inner.notify.notify_one();
        true
    }

    /// Only the serialized settings writer can wait for space. Playback HTTP
    /// requests remain non-blocking. Closure ends admission for all producers.
    pub(super) async fn publish_policy(&self, policy: &PlaybackReportingConfig) {
        while !self.enqueue(PlaybackReportingEvent::SetPolicy(policy.clone())) {
            if lock_unpoisoned(&self.inner.state).closed {
                return;
            }
            self.inner.space.notified().await;
        }
    }

    fn try_coalesce_trailing_heartbeat(
        events: &mut VecDeque<QueuedReport>,
        incoming: &PlaybackReportingEvent,
        snapshot: Option<&ProgressSnapshot>,
    ) -> bool {
        // Only the most recent event for this session is eligible. Even a
        // plain heartbeat for another instance is an ordering barrier.
        events
            .iter_mut()
            .rev()
            .take_while(|entry| !entry.event.is_control())
            .find(|entry| entry.event.session_id() == incoming.session_id())
            .is_some_and(|entry| {
                entry.snapshot.as_ref() == snapshot && entry.event.extend_heartbeat(incoming)
            })
    }

    /// Pops up to `max` queued events. Returns `(events, closed_and_empty)`.
    pub fn pop_batch(&self, max: usize) -> (Vec<PlaybackReportingEvent>, bool) {
        let (reports, closed) = self.pop_reports(max);
        (
            reports.into_iter().map(|entry| entry.event).collect(),
            closed,
        )
    }

    pub(super) fn pop_reports(&self, max: usize) -> (Vec<QueuedReport>, bool) {
        let mut guard = lock_unpoisoned(&self.inner.state);
        let take = guard.events.len().min(max.max(1));
        let mut out = Vec::with_capacity(take);
        for _ in 0..take {
            if let Some(ev) = guard.events.pop_front() {
                out.push(ev);
            }
        }
        let closed_and_empty = guard.closed && guard.events.is_empty();
        drop(guard);
        if take > 0 {
            self.inner.space.notify_one();
        }
        (out, closed_and_empty)
    }

    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.inner.notify.notified()
    }

    pub fn close(&self) {
        let mut guard = lock_unpoisoned(&self.inner.state);
        guard.closed = true;
        drop(guard);
        // Retain the wake-up if the sole consumer or policy writer has not
        // yet reached its await between the state check and registration.
        self.inner.notify.notify_one();
        self.inner.space.notify_one();
    }

    pub fn dropped_heartbeats(&self) -> u64 {
        self.inner.dropped_heartbeats.load(Ordering::Relaxed)
    }

    pub fn dropped_critical(&self) -> u64 {
        self.inner.dropped_critical.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration as ChronoDuration;

    fn progress_event(
        session_id: &str,
        user_id: Uuid,
        item_id: i64,
        is_paused: Option<bool>,
        occurred_at: DateTime<Utc>,
    ) -> PlaybackReportingEvent {
        PlaybackReportingEvent::Progress {
            session_id: session_id.into(),
            user_id,
            logical_item_id: Some(item_id),
            item_id: Some(item_id),
            play_session_id: Some("ps-1".into()),
            play_method: None,
            is_paused,
            client_name: None,
            device_id: "dev-1".into(),
            device_name: None,
            remote_address: None,
            first_occurred_at: occurred_at,
            occurred_at,
        }
    }

    #[test]
    fn steady_progress_keeps_tracker_seed_when_coalesced() {
        let queue = PlaybackReportingQueue::with_capacity(2);
        let now = Utc::now();
        let user = Uuid::new_v4();
        for offset in 0..3 {
            let event = progress_event(
                "session",
                user,
                42,
                None,
                now + ChronoDuration::seconds(offset),
            );
            assert!(queue.enqueue_progress(event, true, Some("Transcode".into())));
        }
        let (batch, _) = queue.pop_reports(2);
        assert_eq!(batch.len(), 1);
        assert!(batch[0].event.is_plain_heartbeat());
        assert_eq!(
            batch[0].snapshot,
            Some(ProgressSnapshot {
                paused: true,
                method: Some("Transcode".into())
            })
        );
    }

    #[tokio::test]
    async fn controls_are_bounded_and_policy_waits_without_displacing_playback() {
        let queue = PlaybackReportingQueue::with_capacity(1);
        let (tx, rx) = oneshot::channel();
        assert!(queue.enqueue(PlaybackReportingEvent::Flush(tx)));
        let (rejected, result) = oneshot::channel();
        assert!(!queue.enqueue(PlaybackReportingEvent::Flush(rejected)));
        assert!(result.await.is_err());
        assert!(!queue.enqueue(progress_event(
            "s",
            Uuid::new_v4(),
            42,
            Some(true),
            Utc::now()
        )));
        assert_eq!(queue.dropped_critical(), 1);
        let policy = PlaybackReportingConfig::default();
        let publish = queue.publish_policy(&policy);
        tokio::pin!(publish);
        assert!(futures_util::poll!(&mut publish).is_pending());
        let (batch, _) = queue.pop_batch(10);
        assert!(matches!(
            batch.as_slice(),
            [PlaybackReportingEvent::Flush(_)]
        ));
        drop(batch);
        assert!(rx.await.is_err());
        assert!(futures_util::poll!(&mut publish).is_ready());
        assert!(matches!(
            queue.pop_batch(10).0.as_slice(),
            [PlaybackReportingEvent::SetPolicy(_)]
        ));
    }

    #[tokio::test]
    async fn close_wakes_a_late_consumer_and_never_acknowledges_a_discarded_flush() {
        let queue = PlaybackReportingQueue::default();
        assert!(!queue.pop_batch(1).1);
        queue.close();
        assert!(futures_util::poll!(std::pin::pin!(queue.notified())).is_ready());
        let (reply, result) = oneshot::channel();
        assert!(!queue.enqueue(PlaybackReportingEvent::Flush(reply)));
        assert!(result.await.is_err());
    }

    #[test]
    fn queue_coalesces_plain_heartbeats_without_reordering_past_pause_or_stop() {
        let q = PlaybackReportingQueue::with_capacity(8);
        let uid = Uuid::new_v4();
        let item = 42_i64;
        let t0 = Utc::now();
        let t1 = t0 + ChronoDuration::seconds(10);
        let t2 = t0 + ChronoDuration::seconds(20);
        let t3 = t0 + ChronoDuration::seconds(30);

        assert!(q.enqueue(progress_event("s1", uid, item, None, t0)));
        assert!(q.enqueue(progress_event("s1", uid, item, None, t1)));
        assert!(q.enqueue(progress_event("s1", uid, item, Some(true), t2)));
        assert!(q.enqueue(progress_event("s1", uid, item, None, t3)));

        let (batch, _) = q.pop_batch(16);
        assert_eq!(batch.len(), 3, "only consecutive plain heartbeats coalesce");
        assert!(matches!(
            batch[0],
            PlaybackReportingEvent::Progress {
                is_paused: None,
                first_occurred_at,
                occurred_at,
                ..
            } if first_occurred_at == t0 && occurred_at == t1
        ));
        assert!(matches!(
            batch[1],
            PlaybackReportingEvent::Progress {
                is_paused: Some(true),
                occurred_at,
                ..
            } if occurred_at == t2
        ));
        assert!(matches!(
            batch[2],
            PlaybackReportingEvent::Progress {
                is_paused: None,
                occurred_at,
                ..
            } if occurred_at == t3
        ));
    }

    #[test]
    fn progress_only_backlog_preserves_endpoints_and_real_gaps() {
        let queue = PlaybackReportingQueue::with_capacity(3);
        let uid = Uuid::new_v4();
        let t = Utc::now();
        let at = |secs| t + ChronoDuration::seconds(secs);
        for secs in [0, 10, 20, 120, 121, 135, 256] {
            assert!(queue.enqueue(progress_event("s", uid, 42, None, at(secs))));
        }
        let (batch, _) = queue.pop_batch(10);
        let intervals: Vec<_> = batch
            .iter()
            .filter_map(PlaybackReportingEvent::heartbeat_interval)
            .collect();
        assert_eq!(
            intervals,
            [(at(0), at(120)), (at(121), at(135)), (at(256), at(256))]
        );
    }

    #[test]
    fn intervening_instance_and_item_changes_are_coalescing_barriers() {
        let queue = PlaybackReportingQueue::default();
        let uid = Uuid::new_v4();
        let at = Utc::now();
        for (item, ps) in [(1, "a"), (1, "b"), (1, "a"), (2, "a"), (1, "a")] {
            let mut event = progress_event("s", uid, item, None, at);
            if let PlaybackReportingEvent::Progress {
                play_session_id, ..
            } = &mut event
            {
                *play_session_id = Some(ps.into());
            }
            assert!(queue.enqueue(event));
        }
        assert_eq!(queue.pop_batch(10).0.len(), 5);
    }

    #[test]
    fn ping_intervals_respect_stale_gaps_and_do_not_skip_intervening_progress() {
        let queue = PlaybackReportingQueue::default();
        let t = Utc::now();
        let at = |secs| t + ChronoDuration::seconds(secs);
        let ping = |secs| PlaybackReportingEvent::Ping {
            session_id: "s".into(),
            play_session_id: "ps-1".into(),
            first_occurred_at: at(secs),
            occurred_at: at(secs),
        };
        assert!(queue.enqueue(ping(0)));
        assert!(queue.enqueue(ping(90)));
        assert!(queue.enqueue(ping(211)));
        assert!(queue.enqueue(progress_event("s", Uuid::new_v4(), 42, None, at(220))));
        assert!(queue.enqueue(ping(230)));
        let (batch, _) = queue.pop_batch(10);
        assert_eq!(batch.len(), 4);
        assert_eq!(batch[0].heartbeat_interval(), Some((at(0), at(90))));
        assert_eq!(batch[1].heartbeat_interval(), Some((at(211), at(211))));
    }

    #[test]
    fn saturated_queue_evicts_plain_heartbeat_to_preserve_pause_and_stop() {
        let q = PlaybackReportingQueue::with_capacity(2);
        let uid1 = Uuid::new_v4();
        let uid2 = Uuid::new_v4();
        let item = 42_i64;
        let now = Utc::now();

        assert!(q.enqueue(progress_event("s1", uid1, item, None, now)));
        assert!(q.enqueue(progress_event("s2", uid2, item, None, now)));

        // Plain heartbeat for s3 gets dropped when full.
        assert!(!q.enqueue(progress_event("s3", Uuid::new_v4(), item, None, now)));
        assert_eq!(q.dropped_heartbeats(), 1);

        // Critical Pause and Stop evict plain heartbeats instead of being lost.
        assert!(q.enqueue(progress_event("s1", uid1, item, Some(true), now)));
        assert!(q.enqueue(PlaybackReportingEvent::Stop {
            session_id: "s2".into(),
            user_id: uid2,
            logical_item_id: Some(item),
            item_id: Some(item),
            play_session_id: Some("ps-1".into()),
            occurred_at: now,
        }));

        let (batch, _) = q.pop_batch(10);
        assert_eq!(batch.len(), 2);
        assert!(matches!(
            batch[0],
            PlaybackReportingEvent::Progress {
                is_paused: Some(true),
                ..
            }
        ));
        assert!(matches!(batch[1], PlaybackReportingEvent::Stop { .. }));
        assert_eq!(q.dropped_critical(), 0);
    }
}
