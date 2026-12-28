//! Single-owner progress writer. A synchronous stop wins over delayed batches
//! through the live item predicates in both repositories.
use std::{
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
    time::Duration,
};

use emby_db::{
    DbError, PgPool,
    repo::{playstate, sessions},
};
use tokio::sync::mpsc;
use tracing::{debug, warn};
use uuid::Uuid;

const CAPACITY: usize = 4096;
const SLOT_COUNT: u64 = 30;

/// Only the newest position for a session needs persistence.
#[derive(Debug, Clone)]
pub struct PlaybackProgressUpdate {
    pub session_id: String,
    pub user_id: Uuid,
    pub item_id: i64,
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
        let slot = slot_for(&update.session_id);
        self.0.insert(
            update.session_id.clone(),
            Pending {
                slot,
                session: true,
                resume: !update.user_id.is_nil(),
                update,
            },
        );
    }

    fn accept(&mut self, update: PlaybackProgressUpdate) {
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
                    u.item_id,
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
                entry.resume &= retry_resume;
            }
            entry.session || entry.resume
        });
    }

    async fn flush<F: Future<Output = ()> + Send>(
        &mut self,
        pool: &PgPool,
        slot: Option<u64>,
        invalidate: &impl Fn(Vec<Uuid>) -> F,
    ) {
        let batch = self.batch(slot);
        if batch.sessions.is_empty() && batch.resumes.is_empty() {
            return;
        }
        // Both repository functions short-circuit empty input without querying.
        let sessions = sessions::update_now_playing_positions_batch(pool, &batch.sessions).await;
        let resumes = playstate::record_playback_progress_batch(pool, &batch.resumes).await;
        self.settle(slot, sessions.as_ref().err(), resumes.as_ref().err());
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

    fn update(id: &str, ticks: i64) -> PlaybackProgressUpdate {
        PlaybackProgressUpdate {
            session_id: id.into(),
            user_id: Uuid::from_u128(1),
            item_id: 10,
            position_ticks: ticks,
            run_time_ticks: None,
            played_to_completion: None,
            reported_at: chrono::DateTime::UNIX_EPOCH,
        }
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
        let transient = DbError::test_sqlstate("40001");
        let permanent = DbError::test_sqlstate("57014");
        pending.settle(slot, Some(&transient), None);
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
        pending.accept(PlaybackProgressUpdate {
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
        tx.send(update("a", 1)).await.unwrap();
        let permit = tx.reserve().await.unwrap();
        let mut pending = Buffer::default();
        let mut drain = Box::pin(pending.drain(&mut rx));
        assert!(futures_util::poll!(&mut drain).is_pending());
        assert!(tx.is_closed());
        permit.send(update("a", 2));
        drain.await;
        assert_eq!(pending.batch(None).sessions, [("a".to_string(), 10, 2)]);
    }
}
