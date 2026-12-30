//! Single-owner progress writer. The lifecycle lock orders each batch with
//! synchronous changes even when a client restarts the very same item.
use std::{
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use emby_db::{
    DbError, PgPool,
    repo::{playstate, sessions},
};
use tokio::sync::{Mutex, OwnedMutexGuard, mpsc};
use tracing::{debug, warn};
use uuid::Uuid;

const CAPACITY: usize = 4096;
const SLOT_COUNT: u64 = 30;

/// A queued heartbeat may write only while its generation is current and
/// the writer holds the same per-session lock used by Start and Stop.
#[derive(Debug, Clone)]
pub struct ProgressWrite {
    pub(super) lock: Arc<Mutex<()>>,
    pub(super) revoked: Arc<AtomicBool>,
}

impl ProgressWrite {
    pub async fn lock_current(&self) -> Option<OwnedMutexGuard<()>> {
        let guard = self.lock.clone().lock_owned().await;
        (!self.revoked.load(Ordering::Acquire)).then_some(guard)
    }
}

/// The queue owns the observation. A switch can still claim it under the
/// session lock if the background writer has not settled it yet.
pub type PlaybackProgressUpdate = Arc<PlaybackProgress>;

#[derive(Debug, Clone)]
pub struct PlaybackProgress {
    pub write: ProgressWrite,
    pub session_written: bool,
    pub session_id: String,
    pub user_id: Uuid,
    pub item_id: i64,
    pub version_id: i64,
    pub position_ticks: i64,
    pub run_time_ticks: Option<i64>,
    pub played_to_completion: Option<bool>,
    pub reported_at: chrono::DateTime<chrono::Utc>,
}

pub fn channel() -> (
    mpsc::Sender<PlaybackProgressUpdate>,
    mpsc::Receiver<PlaybackProgressUpdate>,
) {
    mpsc::channel(CAPACITY)
}

fn slot_for(session_id: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    session_id.hash(&mut hasher);
    hasher.finish() % SLOT_COUNT
}

struct Pending {
    update: PlaybackProgressUpdate,
    slot: u64,
    session: bool,
    resume: bool,
}

#[derive(Default)]
struct Buffer(HashMap<String, Pending>);

#[derive(Default)]
struct Batch {
    sessions: Vec<(String, i64, i64)>,
    resumes: Vec<playstate::PlaybackProgressUpdate>,
}

impl Buffer {
    fn push(&mut self, update: PlaybackProgressUpdate) {
        if let Some(existing) = self.0.get(&update.session_id)
            && existing.update.item_id == update.item_id
            && existing.update.version_id == update.version_id
            && Arc::ptr_eq(&existing.update.write.revoked, &update.write.revoked)
            && update.reported_at < existing.update.reported_at
        {
            return;
        }
        let slot = slot_for(&update.session_id);
        self.0.insert(
            update.session_id.clone(),
            Pending {
                slot,
                session: !update.session_written,
                resume: !update.user_id.is_nil(),
                update,
            },
        );
    }

    fn accept(&mut self, update: impl Into<PlaybackProgressUpdate>) {
        let update = update.into();
        if self.0.len() >= CAPACITY && !self.0.contains_key(&update.session_id) {
            debug!(session_id = %update.session_id, "Playback progress buffer full, dropping new session heartbeat");
            return;
        }
        self.push(update);
    }

    fn batch(&self, slot: Option<u64>) -> Batch {
        let mut batch = Batch::default();
        for entry in self.0.values().filter(|e| slot.is_none_or(|s| e.slot == s)) {
            let u = &entry.update;
            if entry.session {
                batch
                    .sessions
                    .push((u.session_id.clone(), u.item_id, u.position_ticks));
            }
            if entry.resume {
                batch.resumes.push((
                    u.session_id.clone(),
                    u.user_id,
                    (u.item_id, u.version_id),
                    u.position_ticks,
                    u.run_time_ticks,
                    u.played_to_completion,
                    u.reported_at,
                ));
            }
        }
        batch
    }

    fn settle(
        &mut self,
        slot: Option<u64>,
        session_error: Option<&DbError>,
        resume_error: Option<&DbError>,
    ) {
        let retry = |scope: &str, error: Option<&DbError>| {
            let Some(error) = error else { return false };
            let retry = slot.is_some() && error.is_retryable_db_error();
            warn!(scope, retry, %error, "Playback progress write failed");
            retry
        };
        let retry_session = retry("session", session_error);
        let retry_resume = retry("resume", resume_error);
        self.0.retain(|_, entry| {
            if slot.is_none_or(|s| entry.slot == s) {
                entry.session &= retry_session;
                if entry.session && entry.resume && !retry_resume {
                    // Only the display update remains. Retrying it must not
                    // keep the session's weak resume observation alive.
                    entry.update = Arc::new((*entry.update).clone());
                }
                entry.resume &= retry_resume;
            }
            entry.session || entry.resume
        });
    }

    async fn lock_current(&mut self, slot: Option<u64>) -> Vec<OwnedMutexGuard<()>> {
        let mut guards = Vec::new();
        let mut selected: Vec<_> = self
            .0
            .values_mut()
            .filter(|entry| slot.is_none_or(|id| id == entry.slot))
            .collect();
        // Normal ticks never queue behind a busy report. Shutdown drains every
        // accepted session, taking locks in a stable order.
        if slot.is_none() {
            selected.sort_unstable_by(|a, b| a.update.session_id.cmp(&b.update.session_id));
        }
        for entry in selected {
            let write = &entry.update.write;
            let guard = if let Some(id) = slot {
                let Ok(guard) = write.lock.clone().try_lock_owned() else {
                    entry.slot = (id + 1) % SLOT_COUNT;
                    continue;
                };
                (!write.revoked.load(Ordering::Acquire)).then_some(guard)
            } else {
                write.lock_current().await
            };
            if let Some(guard) = guard {
                guards.push(guard);
            } else {
                entry.session = false;
                entry.resume = false;
            }
        }
        self.0.retain(|_, entry| entry.session || entry.resume);
        guards
    }

    async fn flush<F: Future<Output = ()> + Send>(
        &mut self,
        pool: &PgPool,
        slot: Option<u64>,
        invalidate: &impl Fn(Vec<Uuid>) -> F,
    ) {
        let guards = self.lock_current(slot).await;
        let batch = self.batch(slot);
        if batch.sessions.is_empty() && batch.resumes.is_empty() {
            return;
        }
        // Both repository functions short-circuit empty input without querying.
        let sessions = sessions::update_now_playing_positions_batch(pool, &batch.sessions).await;
        let resumes = playstate::record_playback_progress_batch(pool, &batch.resumes).await;
        self.settle(slot, sessions.as_ref().err(), resumes.as_ref().err());
        drop(guards);
        if let Ok(users) = resumes
            && !users.is_empty()
        {
            invalidate(users).await;
        }
    }

    async fn drain(&mut self, rx: &mut mpsc::Receiver<PlaybackProgressUpdate>) {
        // After close, the remaining work is bounded by the channel capacity,
        // including outstanding permits. Do not drop already accepted sessions.
        rx.close();
        while let Some(update) = rx.recv().await {
            self.push(update);
        }
    }
}

/// Spread writes over thirty one-second slots. Shutdown closes admission,
/// drains outstanding sends and performs one final flush without rescheduling.
pub async fn run<F: Future<Output = ()> + Send>(
    pool: &PgPool,
    mut rx: mpsc::Receiver<PlaybackProgressUpdate>,
    shutdown: impl Future<Output = ()>,
    invalidate: impl Fn(Vec<Uuid>) -> F,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut pending = Buffer::default();
    let mut slot = 0;
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => break,
            _ = interval.tick(), if !pending.0.is_empty() => {
                pending.flush(pool, Some(slot), &invalidate).await;
                slot = (slot + 1) % SLOT_COUNT;
            }
            update = rx.recv() => {
                let Some(update) = update else { break };
                if pending.0.is_empty() {
                    interval.reset();
                }
                pending.accept(update);
            }
        }
    }
    pending.drain(&mut rx).await;
    pending.flush(pool, None, &invalidate).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn update(id: &str, ticks: i64) -> PlaybackProgress {
        PlaybackProgress {
            write: crate::PlaybackRuntime::default().progress_write(id),
            session_written: false,
            session_id: id.into(),
            user_id: Uuid::from_u128(1),
            item_id: 10,
            version_id: 11,
            position_ticks: ticks,
            run_time_ticks: None,
            played_to_completion: None,
            reported_at: chrono::DateTime::UNIX_EPOCH,
        }
    }

    #[tokio::test]
    async fn same_item_restart_rejects_old_progress_and_both_retry_scopes() {
        let runtime = crate::PlaybackRuntime::default();
        let snapshot = crate::PlaybackRuntimeSnapshot {
            item_id: 10,
            play_session_id: Some("reused".into()),
            ..Default::default()
        };
        let slot = Some(slot_for("s"));
        let error = DbError::test_sqlstate("40001");
        for stop in [true, false] {
            runtime.activate("s", snapshot.clone());
            let mut pending = Buffer::default();
            pending.accept(PlaybackProgress {
                write: runtime.progress_write("s"),
                ..update("s", 600)
            });
            let guards = pending.lock_current(slot).await;
            assert_eq!(guards.len(), 1);
            let mut transition = Box::pin(runtime.lifecycle_lock("s").lock_owned());
            assert!(futures_util::poll!(&mut transition).is_pending());
            drop(guards);
            pending.settle(slot, Some(&error), Some(&error));
            let guard = transition.await;
            if stop {
                runtime.finish("s", 10, Some("reused".into()));
            } else {
                runtime.supersede_progress("s");
            }
            runtime.activate("s", snapshot.clone());
            drop(guard);
            assert!(pending.lock_current(slot).await.is_empty());
            assert!(pending.0.is_empty());
            assert!(runtime.progress_write("s").lock_current().await.is_some());
        }
    }

    #[tokio::test]
    async fn busy_session_defers_only_itself_and_shutdown_rechecks_after_lock() {
        let runtime = crate::PlaybackRuntime::default();
        let mut pending = Buffer::default();
        for id in ["busy", "free"] {
            pending.accept(PlaybackProgress {
                write: runtime.progress_write(id),
                ..update(id, 100)
            });
            pending.0.get_mut(id).unwrap().slot = 0;
        }
        let guard = runtime.lifecycle_lock("busy").lock_owned().await;
        let writes = pending.lock_current(Some(0)).await;
        assert_eq!(writes.len(), 1);
        assert_eq!(pending.batch(Some(0)).sessions[0].0, "free");
        assert_eq!(pending.0["busy"].slot, 1);
        drop(writes);
        pending.settle(Some(0), None, None);
        let mut shutdown = Box::pin(pending.lock_current(None));
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        runtime.supersede_progress("busy");
        drop(guard);
        assert!(shutdown.await.is_empty());
        assert!(pending.0.is_empty());
    }

    #[test]
    fn synchronous_pause_keeps_only_the_resume_write_in_the_batch() {
        let mut pending = Buffer::default();
        pending.accept(PlaybackProgress {
            session_written: true,
            ..update("s", 600_000_000)
        });
        let batch = pending.batch(None);
        assert!(batch.sessions.is_empty());
        assert_eq!(batch.resumes.len(), 1);
        assert_eq!(batch.resumes[0].3, 600_000_000);
        pending.accept(update("s", 700_000_000));
        assert_eq!(pending.batch(None).sessions[0].2, 700_000_000);
    }

    #[test]
    fn a_slot_only_retries_its_unfinished_transient_writes() {
        let mut pending = Buffer::default();
        let slot = Some(slot_for("a"));
        let other = (0..)
            .map(|n| n.to_string())
            .find(|id| Some(slot_for(id)) != slot)
            .unwrap();
        pending.accept(update(&other, 1));
        pending.accept(update("a", 2));
        assert_eq!(pending.batch(slot).sessions[0].1, 10);
        assert_eq!(pending.batch(slot).resumes[0].2, (10, 11));
        let transient = DbError::test_sqlstate("40001");
        let permanent = DbError::test_sqlstate("57014");
        let resume = Arc::downgrade(&pending.0["a"].update);
        pending.settle(slot, Some(&transient), None);
        assert!(resume.upgrade().is_none());
        assert_eq!(pending.batch(slot).sessions.len(), 1);
        assert!(pending.batch(slot).resumes.is_empty());
        pending.settle(slot, None, Some(&transient));
        assert!(!pending.0.contains_key("a"));
        pending.accept(update("a", 3));
        pending.settle(slot, Some(&permanent), Some(&transient));
        assert!(pending.batch(slot).sessions.is_empty());
        assert_eq!(pending.batch(slot).resumes[0].3, 3);
        pending.accept(update("a", 4));
        assert_eq!(pending.batch(slot).sessions[0].2, 4);
        assert_eq!(pending.batch(slot).resumes[0].3, 4);
        pending.settle(slot, None, Some(&permanent));
        assert_eq!(pending.batch(None).sessions[0].0, other);
        assert_eq!(pending.batch(None).resumes.len(), 1);
        pending.settle(None, Some(&transient), Some(&transient));
        assert!(pending.0.is_empty());
    }

    #[test]
    fn saturation_allows_replacement_and_anonymous_updates_have_no_resume() {
        let mut pending = Buffer::default();
        for n in 0..CAPACITY {
            pending.accept(update(&n.to_string(), 1));
        }
        pending.accept(update("overflow", 1));
        pending.accept(PlaybackProgress {
            user_id: Uuid::nil(),
            ..update("0", 5)
        });
        assert_eq!(pending.0.len(), CAPACITY);
        assert_eq!(pending.0["0"].update.position_ticks, 5);
        assert!(!pending.0["0"].resume);
    }

    #[tokio::test]
    async fn drain_closes_intake_and_waits_for_previously_reserved_sends() {
        let (tx, mut rx) = channel();
        tx.send(update("a", 1).into()).await.unwrap();
        let permit = tx.reserve().await.unwrap();
        let mut pending = Buffer::default();
        let mut drain = Box::pin(pending.drain(&mut rx));
        assert!(futures_util::poll!(&mut drain).is_pending());
        assert!(tx.is_closed());
        permit.send(update("a", 2).into());
        drain.await;
        assert_eq!(pending.batch(None).sessions, [("a".to_string(), 10, 2)]);
    }

    #[test]
    fn buffer_drops_older_timestamp_for_same_instance_but_allows_backward_seek() {
        let runtime = crate::PlaybackRuntime::default();
        let write = runtime.progress_write("s");
        let t1 = chrono::DateTime::UNIX_EPOCH + chrono::Duration::seconds(10);
        let t2 = chrono::DateTime::UNIX_EPOCH + chrono::Duration::seconds(20);
        let t3 = chrono::DateTime::UNIX_EPOCH + chrono::Duration::seconds(30);
        let mut pending = Buffer::default();

        pending.accept(PlaybackProgress {
            write: write.clone(),
            reported_at: t2,
            ..update("s", 500)
        });
        // Out-of-order older heartbeat (t1 < t2) is ignored.
        pending.accept(PlaybackProgress {
            write: write.clone(),
            reported_at: t1,
            ..update("s", 900)
        });
        assert_eq!(pending.batch(None).sessions[0].2, 500);

        // Seeking backward (500 -> 100) with newer timestamp t3 is accepted.
        pending.accept(PlaybackProgress {
            write,
            reported_at: t3,
            ..update("s", 100)
        });
        assert_eq!(pending.batch(None).sessions[0].2, 100);
    }
}
