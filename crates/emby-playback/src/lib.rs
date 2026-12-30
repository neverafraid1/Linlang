//! Per-session playback identity and ordering. HTTP state owns a shared handle.
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use emby_core::concurrency::KeyedAsyncLocks;
use std::{
    collections::{HashSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Mutex;
use uuid::Uuid;

pub mod error;
pub use error::{PlaybackError, PlaybackResult};

pub mod clock;
pub mod delivery;
pub mod direct_link;
pub mod encoder;
pub mod progress;
pub mod track_selection;
pub use clock::{HeartbeatPositions, PauseTransition, PlaybackClock, PositionObservation};

/// Immutable notifications emitted after a report has been accepted. Observers
/// may coalesce them, but cannot change the position or lifecycle decision.
#[derive(Debug, Clone, Copy)]
pub enum PlaybackChange {
    Started {
        position: Option<i64>,
        paused: bool,
    },
    Heartbeat {
        positions: HeartbeatPositions,
        transition: Option<PauseTransition>,
        paused: bool,
        starting: bool,
    },
    Stopped {
        position: Option<i64>,
        completed: bool,
    },
}

#[derive(Debug, Clone, Copy)]
pub struct PlaybackEvent<'a> {
    pub session_id: &'a str,
    pub play_session_id: Option<&'a str>,
    pub user_id: Uuid,
    pub item_id: i64,
    pub library_id: Option<i64>,
    pub run_time_ticks: Option<i64>,
    pub occurred_at: DateTime<Utc>,
    pub playback_rate: Option<f64>,
    pub change: PlaybackChange,
}

const PLAYBACK_ACTIVITY_CACHE_LIMIT: usize = 16_384;
/// Stale-now-playing cleanup in `workers.rs` clears `sessions.now_playing_item_id`
/// after 2 minutes of inactivity. Match this cutoff so resumed heartbeats
/// re-bind the session row without evicting cached playback state.
pub const PLAYBACK_SESSION_STALE_TTL: Duration = Duration::from_secs(2 * 60);
/// Keep an active playback runtime considered live slightly past the 2-minute
/// DB cleanup cutoff so unclean client disconnects trigger DB cleanup and then
/// let idle polling stop.
pub const PLAYBACK_ACTIVE_RUNTIME_TTL: Duration = Duration::from_secs(3 * 60);
#[derive(Debug, Clone)]
pub struct ReportedHeartbeat {
    pub item_id: i64,
    // Keep the wire value separate from the late-bound active instance ID.
    pub play_session_id: Option<String>,
    pub paused: Option<bool>,
    pub method: Option<String>,
    pub last_reported_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default)]
pub struct PlaybackRuntimeSnapshot {
    pub user_id: Uuid,
    pub item_id: i64,
    pub resolved_item_id: i64,
    /// Watch state is shared across files and libraries for the same content.
    pub content_id: Option<i64>,
    /// A progress-only client can establish an instance before its first Start.
    pub started_version: Option<i64>,
    pub series_id: Option<i64>,
    pub library_id: Option<i64>,
    pub media_source_id: Option<String>,
    pub play_session_id: Option<String>,
    pub clock: PlaybackClock,
    pub pending_position: std::sync::Weak<progress::PlaybackProgress>,
    pub reported_heartbeat: Option<ReportedHeartbeat>,
    pub last_audio_stream_index: Option<i32>,
    pub last_subtitle_stream_index: Option<i32>,
    pub run_time_ticks: Option<i64>,
    pub item_path: Option<String>,
}

impl PlaybackRuntimeSnapshot {
    pub fn playback_user(&self) -> Option<Uuid> {
        (!self.user_id.is_nil()).then_some(self.user_id)
    }

    pub fn matches_content(&self, user: Uuid, content_ids: &HashSet<i64>) -> bool {
        self.playback_user() == Some(user)
            && self.content_id.is_some_and(|id| content_ids.contains(&id))
    }

    fn matches(&self, item_id: Option<i64>, play_session_id: Option<&str>) -> bool {
        item_id.is_none_or(|id| id == self.item_id)
            && self
                .play_session_id
                .as_deref()
                .zip(play_session_id)
                .is_none_or(|(a, b)| a == b)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlaybackReportKind {
    Start,
    Progress,
    Completion,
    Stop,
}

/// Freshness of the cached session's `sessions.now_playing_item_id` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionBinding {
    /// No active playback instance was cached for this report.
    Unbound,
    /// Cached instance is fresh within `PLAYBACK_SESSION_STALE_TTL`.
    Fresh,
    /// Cached instance exceeded `PLAYBACK_SESSION_STALE_TTL`; DB cleanup may
    /// have cleared `sessions.now_playing_item_id`, so the next heartbeat must
    /// re-bind the session row while preserving runtime state and itemless Stop.
    Stale,
}

pub struct PlaybackTarget {
    pub item_id: i64,
    pub cached: Option<PlaybackRuntimeSnapshot>,
    pub binding: SessionBinding,
}

const STOPPED_INSTANCE_LIMIT: usize = 8;
const STOPPED_INSTANCE_TTL: Duration =
    Duration::from_secs(emby_core::playback_reporting::STOPPED_PLAYBACK_TTL_SECS as u64);

struct StoppedInstance {
    item_id: i64,
    play_session_id: Option<String>,
    recorded_at: Instant,
}

/// A session keeps its short stop history across starts and item switches.
/// Only the lifecycle lock holder may change the active instance.
struct PlaybackSessionRuntime {
    active: Option<PlaybackRuntimeSnapshot>,
    // Shared with queued heartbeats, including entries awaiting a retry.
    progress_revoked: Option<Arc<AtomicBool>>,
    recently_stopped: VecDeque<StoppedInstance>,
    cached_at: Instant,
}

impl Default for PlaybackSessionRuntime {
    fn default() -> Self {
        Self {
            active: None,
            progress_revoked: None,
            recently_stopped: VecDeque::new(),
            cached_at: Instant::now(),
        }
    }
}

impl PlaybackSessionRuntime {
    pub fn target(
        &self,
        kind: PlaybackReportKind,
        item_id: Option<i64>,
        play_session_id: Option<&str>,
        now: Instant,
    ) -> Option<PlaybackTarget> {
        let active = self.active.as_ref();
        let current = active.filter(|entry| entry.matches(item_id, play_session_id));
        // An explicit Start is authoritative. Otherwise reject an old instance
        // before binding a late ID or interpreting an omitted ItemId.
        let established = current
            .is_some_and(|entry| play_session_id.is_none() || entry.play_session_id.is_some());
        if kind != PlaybackReportKind::Start
            && !established
            && self.recently_stopped.iter().any(|stopped| {
                now.saturating_duration_since(stopped.recorded_at) <= STOPPED_INSTANCE_TTL
                    && item_id.is_none_or(|id| id == stopped.item_id)
                    && play_session_id
                        .is_none_or(|ps| stopped.play_session_id.as_deref() == Some(ps))
            })
        {
            return None;
        }
        if let Some(entry) = current {
            let binding =
                if now.saturating_duration_since(self.cached_at) >= PLAYBACK_SESSION_STALE_TTL {
                    SessionBinding::Stale
                } else {
                    SessionBinding::Fresh
                };
            return Some(PlaybackTarget {
                item_id: entry.item_id,
                cached: Some(entry.clone()),
                binding,
            });
        }
        let item_id = item_id?;
        // Only a fresh, explicitly identified progress-only item can
        // supersede live playback without a Start. Completion never switches.
        if let Some(entry) = active
            && kind != PlaybackReportKind::Start
            && (kind != PlaybackReportKind::Progress
                || entry.item_id == item_id
                || play_session_id.is_none()
                || entry.play_session_id.as_deref() == play_session_id)
        {
            return None;
        }
        Some(PlaybackTarget {
            item_id,
            cached: None,
            binding: SessionBinding::Unbound,
        })
    }

    pub fn activate(&mut self, snapshot: PlaybackRuntimeSnapshot, now: Instant) {
        if let Some(previous) = self.active.take()
            && !previous.matches(Some(snapshot.item_id), snapshot.play_session_id.as_deref())
        {
            self.remember_stop(previous.item_id, previous.play_session_id, now);
        }
        self.active = Some(snapshot);
        self.cached_at = now;
    }

    fn supersede_progress(&mut self) {
        if let Some(revoked) = self.progress_revoked.take() {
            revoked.store(true, Ordering::Release);
        }
    }

    pub fn finish(&mut self, item_id: i64, play_session_id: Option<String>, now: Instant) {
        if self
            .active
            .as_ref()
            .is_some_and(|entry| !entry.matches(Some(item_id), play_session_id.as_deref()))
        {
            return;
        }
        self.supersede_progress();
        let previous = self.active.take();
        let id = play_session_id.or_else(|| previous.and_then(|entry| entry.play_session_id));
        self.remember_stop(item_id, id, now);
        self.cached_at = now;
    }

    fn remember_stop(&mut self, item_id: i64, play_session_id: Option<String>, now: Instant) {
        self.recently_stopped.truncate(STOPPED_INSTANCE_LIMIT - 1);
        self.recently_stopped.push_front(StoppedInstance {
            item_id,
            play_session_id,
            recorded_at: now,
        });
    }
}

#[derive(Default)]
pub struct PlaybackRuntime {
    playback_lifecycle_locks: KeyedAsyncLocks<String>,
    playback_runtimes: DashMap<String, PlaybackSessionRuntime>,
}

impl PlaybackRuntime {
    /// Locate owners by the effective playback user, including delegated
    /// sessions. No map guard escapes into the asynchronous lock acquisition.
    pub fn sessions_for_content(&self, user: Uuid, content_ids: &HashSet<i64>) -> Vec<String> {
        self.playback_runtimes
            .iter()
            .filter(|entry| {
                entry
                    .active
                    .as_ref()
                    .is_some_and(|active| active.matches_content(user, content_ids))
            })
            .map(|entry| entry.key().clone())
            .collect()
    }

    pub fn lifecycle_lock(&self, session_id: &str) -> Arc<Mutex<()>> {
        self.playback_lifecycle_locks
            .lock_for(session_id.to_string())
    }

    pub fn target(
        &self,
        session_id: &str,
        kind: PlaybackReportKind,
        item_id: Option<i64>,
        play_session_id: Option<&str>,
    ) -> Option<PlaybackTarget> {
        let Some(runtime) = self.playback_runtimes.get(session_id) else {
            return Some(PlaybackTarget {
                item_id: item_id?,
                cached: None,
                binding: SessionBinding::Unbound,
            });
        };
        runtime.target(kind, item_id, play_session_id, Instant::now())
    }

    /// Called under the session lifecycle lock when a synchronous write
    /// replaces the position, even for a restart with the same client IDs.
    pub fn supersede_progress(&self, session_id: &str) {
        if let Some(mut runtime) = self.playback_runtimes.get_mut(session_id) {
            runtime.supersede_progress();
        }
    }

    /// The caller holds the lifecycle lock. A restart of the same shared
    /// content must not revive an old seek or overwrite a manual reset.
    pub fn pending_before_switch(
        &self,
        session_id: &str,
        next: &PlaybackRuntimeSnapshot,
    ) -> Option<progress::PlaybackProgressUpdate> {
        let session = self.playback_runtimes.get(session_id)?;
        let active = session.active.as_ref()?;
        if active.user_id == next.user_id && active.content_id == next.content_id {
            return None;
        }
        active.pending_position.upgrade().filter(|update| {
            !update.user_id.is_nil() && !update.write.revoked.load(Ordering::Acquire)
        })
    }

    pub fn progress_write(&self, session_id: &str) -> progress::ProgressWrite {
        let revoked = self.update_playback_session(session_id, |runtime| {
            Arc::clone(runtime.progress_revoked.get_or_insert_with(Arc::default))
        });
        progress::ProgressWrite {
            lock: self.lifecycle_lock(session_id),
            revoked,
        }
    }

    fn update_playback_session<T>(
        &self,
        session_id: &str,
        update: impl FnOnce(&mut PlaybackSessionRuntime) -> T,
    ) -> T {
        if let Some(mut runtime) = self.playback_runtimes.get_mut(session_id) {
            return update(&mut runtime);
        }
        if self.playback_runtimes.len() >= PLAYBACK_ACTIVITY_CACHE_LIMIT
            && let Some(oldest) = self
                .playback_runtimes
                .iter()
                .min_by_key(|entry| entry.value().cached_at)
                .map(|entry| entry.key().clone())
            && let Some((_, mut retired)) = self.playback_runtimes.remove(&oldest)
        {
            retired.supersede_progress();
        }
        let mut runtime = self
            .playback_runtimes
            .entry(session_id.to_string())
            .or_default();
        update(&mut runtime)
    }

    pub fn activate(&self, session_id: &str, snapshot: PlaybackRuntimeSnapshot) {
        self.update_playback_session(session_id, |runtime| {
            runtime.activate(snapshot, Instant::now());
        });
    }

    pub fn finish(&self, session_id: &str, item_id: i64, play_session_id: Option<String>) {
        self.update_playback_session(session_id, |runtime| {
            runtime.finish(item_id, play_session_id, Instant::now());
        });
    }

    pub fn has_active_playback_at(&self, now: Instant) -> bool {
        self.playback_runtimes.iter().any(|entry| {
            let runtime = entry.value();
            runtime.active.is_some()
                && now.saturating_duration_since(runtime.cached_at) < PLAYBACK_ACTIVE_RUNTIME_TTL
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn playback_snapshot(item_id: i64, ps: Option<&str>) -> PlaybackRuntimeSnapshot {
        PlaybackRuntimeSnapshot {
            item_id,
            resolved_item_id: item_id,
            play_session_id: ps.map(str::to_owned),
            ..Default::default()
        }
    }

    #[test]
    fn playback_identity_is_checked_before_omitted_item_resolution_and_late_binding() {
        use PlaybackReportKind::*;
        let now = Instant::now();
        let mut session = PlaybackSessionRuntime::default();
        session.activate(playback_snapshot(100, Some("a")), now);
        session.activate(playback_snapshot(101, None), now);
        for kind in [Progress, Completion, Stop] {
            assert!(session.target(kind, None, Some("a"), now).is_none());
            assert!(session.target(kind, Some(100), Some("a"), now).is_none());
        }
        session.activate(playback_snapshot(101, Some("b")), now);
        for kind in [Progress, Completion, Stop] {
            assert!(session.target(kind, None, Some("a"), now).is_none());
            assert!(session.target(kind, Some(101), Some("a"), now).is_none());
            let accepted = session.target(kind, None, Some("b"), now).unwrap();
            assert_eq!(accepted.item_id, 101);
        }
        session.finish(101, Some("a".into()), now);
        assert_eq!(session.target(Stop, None, None, now).unwrap().item_id, 101);
    }

    #[test]
    fn stopped_session_suppresses_delayed_reports_but_allows_new_playback() {
        use PlaybackReportKind::*;
        let now = Instant::now();
        let mut session = PlaybackSessionRuntime::default();
        session.activate(playback_snapshot(100, None), now);
        session.finish(100, Some("stop-id".into()), now);
        assert!(session.target(Progress, Some(100), None, now).is_none());
        assert!(
            session
                .target(Progress, Some(100), Some("stop-id"), now)
                .is_none()
        );
        assert!(
            session
                .target(Progress, Some(100), Some("new"), now)
                .is_some()
        );
        assert!(session.target(Progress, Some(101), None, now).is_some());
        assert!(
            session
                .target(Start, Some(100), Some("stop-id"), now)
                .is_some()
        );
        let later = now + Duration::from_secs(31);
        assert!(
            session
                .target(Progress, Some(100), Some("stop-id"), later)
                .is_some()
        );
    }

    #[test]
    fn snapshot_selection_preserves_last_position_until_completion() {
        use PlaybackReportKind::*;
        let now = Instant::now();
        let mut runtime = playback_snapshot(101, Some("p"));
        let seek_at = chrono::Utc::now();
        let later = seek_at + chrono::Duration::seconds(1);
        runtime.clock.start(
            Some(7_200_000_000),
            false,
            seek_at - chrono::Duration::seconds(1),
        );
        for (ticks, at) in [
            (Some(4_200_000_000), seek_at),
            (None, later),
            (Some(0), later),
        ] {
            let positions = runtime.clock.positions(ticks, 101, None);
            runtime.clock.progress(positions, None, at);
        }
        runtime.media_source_id = Some("version1".into());
        let mut session = PlaybackSessionRuntime::default();
        session.activate(runtime, now);

        for _ in 0..2 {
            let target = session.target(Stop, None, Some("p"), now).unwrap();
            let snapshot = target.cached.unwrap();
            assert_eq!(
                snapshot.clock.stop_observation(None, false, later),
                Some(PositionObservation {
                    ticks: 4_200_000_000,
                    observed_at: seek_at
                })
            );
        }
        for first_completion in [true, false] {
            let target = session
                .target(Completion, Some(101), Some("p"), now)
                .unwrap();
            let mut snapshot = target.cached.unwrap();
            assert_eq!(snapshot.media_source_id.as_deref(), Some("version1"));
            assert_eq!(snapshot.clock.complete(), first_completion);
            let late = snapshot.clock.positions(Some(4_200_000_000), 101, None);
            snapshot.clock.progress(late, None, later);
            assert!(snapshot.clock.completed());
            assert_eq!(snapshot.clock.stop_observation(None, false, later), None);
            session.activate(snapshot, now);
        }
    }

    #[test]
    fn stale_session_binding_requests_rebind_while_preserving_itemless_stop() {
        use PlaybackReportKind::*;
        let now = Instant::now();
        let mut session = PlaybackSessionRuntime::default();
        let mut snap = playback_snapshot(101, Some("ps-1"));
        snap.clock.start(Some(500_000_000), false, Utc::now());
        session.activate(snap, now);

        let fresh = session
            .target(
                Progress,
                Some(101),
                Some("ps-1"),
                now + Duration::from_secs(119),
            )
            .unwrap();
        assert_eq!(fresh.binding, SessionBinding::Fresh);
        assert!(fresh.cached.is_some());

        let after_cleanup = now + PLAYBACK_SESSION_STALE_TTL;
        let stale_progress = session
            .target(Progress, Some(101), Some("ps-1"), after_cleanup)
            .unwrap();
        assert_eq!(stale_progress.binding, SessionBinding::Stale);
        assert_eq!(stale_progress.item_id, 101);
        assert!(stale_progress.cached.is_some());

        // Itemless Stop after the 2-minute window still resolves the last item
        // and preserves the cached resume observation.
        let itemless_stop = session
            .target(Stop, None, Some("ps-1"), after_cleanup)
            .unwrap();
        assert_eq!(itemless_stop.item_id, 101);
        assert_eq!(itemless_stop.binding, SessionBinding::Stale);
        assert_eq!(
            itemless_stop
                .cached
                .unwrap()
                .clock
                .stop_observation(None, false, Utc::now())
                .map(|obs| obs.ticks),
            Some(500_000_000)
        );
    }
}
