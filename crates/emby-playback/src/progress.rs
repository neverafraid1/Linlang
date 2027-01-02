//! Single-owner progress writer. The lifecycle lock orders each batch with
//! synchronous changes even when a client restarts the very same item.
use std::{
    collections::HashMap,
    future::Future,
    hash::{DefaultHasher, Hash, Hasher},
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use emby_db::{
    DbError, PgPool,
    repo::{playstate, sessions},
};
use tokio::sync::{Mutex, Notify, OwnedMutexGuard, mpsc};
use tracing::{debug, warn};
use uuid::Uuid;

const CAPACITY: usize = 4096;
/// Staggered flush window (in seconds) across active playback sessions.
pub const FLUSH_INTERVAL_SECS: u64 = 30;
const RETRY_DEFER_DURATION: Duration = Duration::from_secs(1);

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

fn initial_offset_secs(session_id: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    session_id.hash(&mut hasher);
    (hasher.finish() % FLUSH_INTERVAL_SECS) + 1
}

fn initial_due_at(session_id: &str, now: tokio::time::Instant) -> tokio::time::Instant {
    now + Duration::from_secs(initial_offset_secs(session_id))
}

struct Pending {
    update: PlaybackProgressUpdate,
    due_at: tokio::time::Instant,
    session: bool,
    resume: bool,
}

#[derive(Default)]
struct Buffer {
    entries: HashMap<String, Pending>,
    closed: bool,
}

#[derive(Default)]
struct Batch {
    sessions: Vec<(String, i64, i64)>,
    resumes: Vec<playstate::PlaybackProgressUpdate>,
}

impl Batch {
    fn from_entries<'a>(entries: impl IntoIterator<Item = &'a Pending>) -> Self {
        let mut batch = Self::default();
        for entry in entries {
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

    fn is_empty(&self) -> bool {
        self.sessions.is_empty() && self.resumes.is_empty()
    }
}

impl Buffer {
    fn earliest_due(&self) -> Option<tokio::time::Instant> {
        self.entries.values().map(|entry| entry.due_at).min()
    }

    fn push_at(
        &mut self,
        update: PlaybackProgressUpdate,
        now: tokio::time::Instant,
    ) -> Option<tokio::time::Instant> {
        if let Some(existing) = self.entries.get(&update.session_id)
            && existing.update.item_id == update.item_id
            && existing.update.version_id == update.version_id
            && Arc::ptr_eq(&existing.update.write.revoked, &update.write.revoked)
            && update.reported_at < existing.update.reported_at
        {
            return None;
        }
        let due_at = self
            .entries
            .get(&update.session_id)
            .map_or_else(|| initial_due_at(&update.session_id, now), |e| e.due_at);
        self.entries.insert(
            update.session_id.clone(),
            Pending {
                due_at,
                session: !update.session_written,
                resume: !update.user_id.is_nil(),
                update,
            },
        );
        Some(due_at)
    }

    fn accept_at(&mut self, update: PlaybackProgressUpdate, now: tokio::time::Instant) -> bool {
        if self.closed {
            return false;
        }
        if self.entries.len() >= CAPACITY && !self.entries.contains_key(&update.session_id) {
            debug!(
                session_id = %update.session_id,
                "Playback progress buffer full, dropping new session heartbeat"
            );
            return false;
        }
        let prev_earliest = self.earliest_due();
        let Some(due_at) = self.push_at(update, now) else {
            return false;
        };
        prev_earliest.is_none_or(|earliest| due_at < earliest)
    }

    fn take_due(&mut self, now: tokio::time::Instant) -> (Vec<Pending>, Vec<OwnedMutexGuard<()>>) {
        let due_ids: Vec<String> = self
            .entries
            .iter()
            .filter(|(_, entry)| entry.due_at <= now)
            .map(|(id, _)| id.clone())
            .collect();
        let mut taken = Vec::with_capacity(due_ids.len());
        let mut guards = Vec::with_capacity(due_ids.len());
        for id in due_ids {
            let Some(entry) = self.entries.get_mut(&id) else {
                continue;
            };
            let Ok(guard) = entry.update.write.lock.clone().try_lock_owned() else {
                entry.due_at = now + RETRY_DEFER_DURATION;
                continue;
            };
            let revoked = entry.update.write.revoked.load(Ordering::Acquire);
            if let Some(removed) = self.entries.remove(&id)
                && !revoked
            {
                taken.push(removed);
                guards.push(guard);
            }
        }
        (taken, guards)
    }

    fn settle_taken(
        &mut self,
        taken: Vec<Pending>,
        allow_retry: bool,
        retry_at: tokio::time::Instant,
        session_error: Option<&DbError>,
        resume_error: Option<&DbError>,
    ) {
        let classify = |scope: &str, error: Option<&DbError>| {
            let Some(error) = error else { return false };
            let retry = allow_retry && error.is_retryable_db_error();
            warn!(scope, retry, %error, "Playback progress write failed");
            retry
        };
        let retry_session = classify("session", session_error);
        let retry_resume = classify("resume", resume_error);
        if !retry_session && !retry_resume {
            return;
        }
        for mut entry in taken {
            entry.session &= retry_session;
            if entry.session && entry.resume && !retry_resume {
                // Only the display update remains. Retrying it must not
                // keep the session's weak resume observation alive.
                entry.update = Arc::new((*entry.update).clone());
            }
            entry.resume &= retry_resume;
            if !(entry.session || entry.resume) {
                continue;
            }
            let id = entry.update.session_id.clone();
            if let Some(newer) = self.entries.get_mut(&id) {
                if Arc::ptr_eq(&newer.update.write.revoked, &entry.update.write.revoked) {
                    newer.session |= entry.session;
                    newer.resume |= entry.resume;
                }
            } else if self.entries.len() < CAPACITY {
                entry.due_at = retry_at;
                self.entries.insert(id, entry);
            }
        }
    }
}

async fn lock_all_for_shutdown(
    mut selected: Vec<(String, Pending)>,
) -> (Vec<Pending>, Vec<OwnedMutexGuard<()>>) {
    // Shutdown drains every accepted session, taking locks in a stable order.
    selected.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let mut taken = Vec::with_capacity(selected.len());
    let mut guards = Vec::with_capacity(selected.len());
    for (_, entry) in selected {
        if let Some(guard) = entry.update.write.lock_current().await {
            taken.push(entry);
            guards.push(guard);
        }
    }
    (taken, guards)
}

/// Event-driven coalescing progress buffer using exact per-session `due_at`
/// deadlines (`sleep_until(earliest_due)`) with zero idle timer polling.
#[derive(Default)]
pub struct ProgressBuffer {
    inner: StdMutex<Buffer>,
    wake: Notify,
    #[cfg(test)]
    timer_wakeups: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    notify_wakeups: std::sync::atomic::AtomicUsize,
}

impl ProgressBuffer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn accept(&self, update: impl Into<PlaybackProgressUpdate>) {
        let update = update.into();
        let should_wake = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.accept_at(update, tokio::time::Instant::now())
        };
        if should_wake {
            self.wake.notify_one();
        }
    }

    pub fn close(&self) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.closed = true;
    }

    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .is_empty()
    }

    pub fn earliest_due(&self) -> Option<tokio::time::Instant> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .earliest_due()
    }

    fn consume_stored_wake(&self) {
        let notified = self.wake.notified();
        tokio::pin!(notified);
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let _ = Future::poll(notified, &mut cx);
    }

    async fn flush_due_with<W, WFut, I, IFut>(
        &self,
        now: tokio::time::Instant,
        write_batch: &mut W,
        invalidate: &I,
    ) where
        W: FnMut(Batch) -> WFut,
        WFut: Future<Output = (Result<(), DbError>, Result<Vec<Uuid>, DbError>)>,
        I: Fn(Vec<Uuid>) -> IFut,
        IFut: Future<Output = ()>,
    {
        let (taken, guards) = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.take_due(now)
        };
        let batch = Batch::from_entries(&taken);
        if batch.is_empty() {
            return;
        }
        let (sessions_res, resumes_res) = write_batch(batch).await;
        if sessions_res.is_err() || resumes_res.is_err() {
            let retry_at = tokio::time::Instant::now() + RETRY_DEFER_DURATION;
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.settle_taken(
                taken,
                true,
                retry_at,
                sessions_res.as_ref().err(),
                resumes_res.as_ref().err(),
            );
        }
        drop(guards);
        if let Ok(users) = resumes_res
            && !users.is_empty()
        {
            invalidate(users).await;
        }
    }

    async fn flush_all_with<W, WFut, I, IFut>(&self, write_batch: &mut W, invalidate: &I)
    where
        W: FnMut(Batch) -> WFut,
        WFut: Future<Output = (Result<(), DbError>, Result<Vec<Uuid>, DbError>)>,
        I: Fn(Vec<Uuid>) -> IFut,
        IFut: Future<Output = ()>,
    {
        let drained: Vec<(String, Pending)> = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.closed = true;
            guard.entries.drain().collect()
        };
        let (taken, guards) = lock_all_for_shutdown(drained).await;
        let batch = Batch::from_entries(&taken);
        if batch.is_empty() {
            return;
        }
        let (sessions_res, resumes_res) = write_batch(batch).await;
        if sessions_res.is_err() || resumes_res.is_err() {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.settle_taken(
                taken,
                false,
                tokio::time::Instant::now(),
                sessions_res.as_ref().err(),
                resumes_res.as_ref().err(),
            );
        }
        drop(guards);
        if let Ok(users) = resumes_res
            && !users.is_empty()
        {
            invalidate(users).await;
        }
    }

    async fn run_loop_with<W, WFut, I, IFut>(
        &self,
        shutdown: impl Future<Output = ()>,
        write_batch: &mut W,
        invalidate: &I,
    ) where
        W: FnMut(Batch) -> WFut,
        WFut: Future<Output = (Result<(), DbError>, Result<Vec<Uuid>, DbError>)>,
        I: Fn(Vec<Uuid>) -> IFut,
        IFut: Future<Output = ()>,
    {
        tokio::pin!(shutdown);
        loop {
            self.consume_stored_wake();
            let notified = self.wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let Some(earliest_due) = self.earliest_due() else {
                tokio::select! {
                    biased;
                    _ = &mut shutdown => break,
                    _ = &mut notified => {
                        #[cfg(test)]
                        self.notify_wakeups.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                }
            };

            let now = tokio::time::Instant::now();
            if earliest_due <= now {
                self.flush_due_with(now, write_batch, invalidate).await;
                continue;
            }

            tokio::select! {
                biased;
                _ = &mut shutdown => break,
                _ = tokio::time::sleep_until(earliest_due) => {
                    #[cfg(test)]
                    self.timer_wakeups.fetch_add(1, Ordering::Relaxed);
                    self.flush_due_with(tokio::time::Instant::now(), write_batch, invalidate)
                        .await;
                }
                _ = &mut notified => {
                    #[cfg(test)]
                    self.notify_wakeups.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    async fn drain_channel(&self, rx: &mut mpsc::Receiver<PlaybackProgressUpdate>) {
        // After close, the remaining work is bounded by the channel capacity,
        // including outstanding permits. Do not drop already accepted sessions.
        rx.close();
        while let Some(update) = rx.recv().await {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let _ = guard.push_at(update, tokio::time::Instant::now());
        }
    }

    /// Run the exact-deadline flush loop until `shutdown` resolves, then close
    /// intake and perform one final flush without rescheduling.
    pub async fn run<F: Future<Output = ()> + Send>(
        &self,
        pool: &PgPool,
        shutdown: impl Future<Output = ()>,
        invalidate: impl Fn(Vec<Uuid>) -> F,
    ) {
        let mut writer = |batch: Batch| async move {
            // Both repository functions short-circuit empty input without querying.
            let sessions_res = sessions::update_now_playing_positions_batch(pool, &batch.sessions)
                .await
                .map(|_| ());
            let resumes_res = playstate::record_playback_progress_batch(pool, &batch.resumes).await;
            (sessions_res, resumes_res)
        };
        self.run_loop_with(shutdown, &mut writer, &invalidate).await;
        self.flush_all_with(&mut writer, &invalidate).await;
    }
}

/// Stagger writes across `1..=FLUSH_INTERVAL_SECS` exact `due_at` deadlines
/// with zero 1s idle polling. Shutdown closes admission, drains outstanding
/// sends, and performs one final flush without rescheduling.
pub async fn run<F: Future<Output = ()> + Send>(
    pool: &PgPool,
    mut rx: mpsc::Receiver<PlaybackProgressUpdate>,
    shutdown: impl Future<Output = ()>,
    invalidate: impl Fn(Vec<Uuid>) -> F,
) {
    let buffer = ProgressBuffer::new();
    let mut writer = |batch: Batch| async move {
        let sessions_res = sessions::update_now_playing_positions_batch(pool, &batch.sessions)
            .await
            .map(|_| ());
        let resumes_res = playstate::record_playback_progress_batch(pool, &batch.resumes).await;
        (sessions_res, resumes_res)
    };
    tokio::pin!(shutdown);
    let stop_loop = async {
        loop {
            tokio::select! {
                biased;
                _ = &mut shutdown => break,
                maybe_update = rx.recv() => {
                    let Some(update) = maybe_update else { break };
                    buffer.accept(update);
                }
            }
        }
    };
    buffer
        .run_loop_with(stop_loop, &mut writer, &invalidate)
        .await;
    buffer.drain_channel(&mut rx).await;
    buffer.flush_all_with(&mut writer, &invalidate).await;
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
        let error = DbError::test_sqlstate("40001");
        let now = tokio::time::Instant::now();
        let due = now + Duration::from_secs(40);
        for stop in [true, false] {
            runtime.activate("s", snapshot.clone());
            let mut pending = Buffer::default();
            pending.accept_at(
                PlaybackProgress {
                    write: runtime.progress_write("s"),
                    ..update("s", 600)
                }
                .into(),
                now,
            );
            let (taken, guards) = pending.take_due(due);
            assert_eq!(guards.len(), 1);
            let mut transition = Box::pin(runtime.lifecycle_lock("s").lock_owned());
            assert!(futures_util::poll!(&mut transition).is_pending());
            drop(guards);
            pending.settle_taken(taken, true, due, Some(&error), Some(&error));
            let guard = transition.await;
            if stop {
                runtime.finish("s", 10, Some("reused".into()));
            } else {
                runtime.supersede_progress("s");
            }
            runtime.activate("s", snapshot.clone());
            drop(guard);
            let (retried, retried_guards) = pending.take_due(due);
            assert!(retried.is_empty() && retried_guards.is_empty());
            assert!(pending.entries.is_empty());
            assert!(runtime.progress_write("s").lock_current().await.is_some());
        }
    }

    #[tokio::test]
    async fn busy_session_defers_only_itself_by_1s_and_shutdown_rechecks_after_lock() {
        let runtime = crate::PlaybackRuntime::default();
        let now = tokio::time::Instant::now();
        let mut pending = Buffer::default();
        for id in ["busy", "free"] {
            pending.accept_at(
                PlaybackProgress {
                    write: runtime.progress_write(id),
                    ..update(id, 100)
                }
                .into(),
                now,
            );
            pending.entries.get_mut(id).unwrap().due_at = now;
        }
        let guard = runtime.lifecycle_lock("busy").lock_owned().await;
        let (taken, writes) = pending.take_due(now);
        assert_eq!(writes.len(), 1);
        assert_eq!(Batch::from_entries(&taken).sessions[0].0, "free");
        assert_eq!(
            pending.entries["busy"].due_at,
            now + Duration::from_secs(1),
            "busy session must defer by +1s"
        );
        drop(writes);
        pending.settle_taken(taken, true, now + Duration::from_secs(1), None, None);

        let drained: Vec<_> = pending.entries.drain().collect();
        let mut shutdown = Box::pin(lock_all_for_shutdown(drained));
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        runtime.supersede_progress("busy");
        drop(guard);
        let (shutdown_taken, shutdown_guards) = shutdown.await;
        assert!(shutdown_taken.is_empty() && shutdown_guards.is_empty());
    }

    #[test]
    fn synchronous_pause_keeps_only_the_resume_write_in_the_batch() {
        let now = tokio::time::Instant::now();
        let mut pending = Buffer::default();
        pending.accept_at(
            PlaybackProgress {
                session_written: true,
                ..update("s", 600_000_000)
            }
            .into(),
            now,
        );
        let batch = Batch::from_entries(pending.entries.values());
        assert!(batch.sessions.is_empty());
        assert_eq!(batch.resumes.len(), 1);
        assert_eq!(batch.resumes[0].3, 600_000_000);
        pending.accept_at(update("s", 700_000_000).into(), now);
        assert_eq!(
            Batch::from_entries(pending.entries.values()).sessions[0].2,
            700_000_000
        );
    }

    #[test]
    fn due_flush_only_retries_its_unfinished_transient_writes() {
        let now = tokio::time::Instant::now();
        let mut pending = Buffer::default();
        pending.accept_at(update("later", 1).into(), now);
        pending.entries.get_mut("later").unwrap().due_at = now + Duration::from_secs(20);
        pending.accept_at(update("a", 2).into(), now);
        pending.entries.get_mut("a").unwrap().due_at = now;

        let transient = DbError::test_sqlstate("40001");
        let permanent = DbError::test_sqlstate("57014");
        let resume = Arc::downgrade(&pending.entries["a"].update);

        let (taken, guards) = pending.take_due(now);
        assert_eq!(Batch::from_entries(&taken).sessions[0].1, 10);
        assert_eq!(Batch::from_entries(&taken).resumes[0].2, (10, 11));
        drop(guards);
        pending.settle_taken(taken, true, now, Some(&transient), None);
        resume_check_guard(&pending);
        assert!(resume.upgrade().is_none());

        let (taken, guards) = pending.take_due(now);
        assert_eq!(Batch::from_entries(&taken).sessions.len(), 1);
        assert!(Batch::from_entries(&taken).resumes.is_empty());
        drop(guards);
        pending.settle_taken(taken, true, now, None, Some(&transient));
        assert!(!pending.entries.contains_key("a"));

        pending.accept_at(update("a", 3).into(), now);
        pending.entries.get_mut("a").unwrap().due_at = now;
        let (taken, guards) = pending.take_due(now);
        drop(guards);
        pending.settle_taken(taken, true, now, Some(&permanent), Some(&transient));
        assert!(
            Batch::from_entries([&pending.entries["a"]])
                .sessions
                .is_empty()
        );
        assert_eq!(Batch::from_entries([&pending.entries["a"]]).resumes[0].3, 3);

        pending.accept_at(update("a", 4).into(), now);
        assert_eq!(
            Batch::from_entries([&pending.entries["a"]]).sessions[0].2,
            4
        );
        assert_eq!(Batch::from_entries([&pending.entries["a"]]).resumes[0].3, 4);
        let (taken, guards) = pending.take_due(now);
        drop(guards);
        pending.settle_taken(taken, true, now, None, Some(&permanent));

        let remaining = Batch::from_entries(pending.entries.values());
        assert_eq!(remaining.sessions[0].0, "later");
        assert_eq!(remaining.resumes.len(), 1);

        let (all_taken, all_guards) = pending.take_due(now + Duration::from_secs(30));
        drop(all_guards);
        pending.settle_taken(all_taken, false, now, Some(&transient), Some(&transient));
        assert!(pending.entries.is_empty());
    }

    fn resume_check_guard(_: &Buffer) {}

    #[test]
    fn saturation_allows_replacement_and_anonymous_updates_have_no_resume() {
        let now = tokio::time::Instant::now();
        let mut pending = Buffer::default();
        for n in 0..CAPACITY {
            pending.accept_at(update(&n.to_string(), 1).into(), now);
        }
        assert!(!pending.accept_at(update("overflow", 1).into(), now));
        pending.accept_at(
            PlaybackProgress {
                user_id: Uuid::nil(),
                ..update("0", 5)
            }
            .into(),
            now,
        );
        assert_eq!(pending.entries.len(), CAPACITY);
        assert_eq!(pending.entries["0"].update.position_ticks, 5);
        assert!(!pending.entries["0"].resume);
    }

    #[tokio::test]
    async fn drain_closes_intake_and_waits_for_previously_reserved_sends() {
        let (tx, mut rx) = channel();
        tx.send(update("a", 1).into()).await.unwrap();
        let permit = tx.reserve().await.unwrap();
        let buffer = ProgressBuffer::new();
        let mut drain = Box::pin(buffer.drain_channel(&mut rx));
        assert!(futures_util::poll!(&mut drain).is_pending());
        assert!(tx.is_closed());
        permit.send(update("a", 2).into());
        drain.await;
        let guard = buffer.inner.lock().unwrap();
        assert_eq!(
            Batch::from_entries(guard.entries.values()).sessions,
            [("a".to_string(), 10, 2)]
        );
    }

    #[test]
    fn buffer_drops_older_timestamp_for_same_instance_but_allows_backward_seek() {
        let runtime = crate::PlaybackRuntime::default();
        let write = runtime.progress_write("s");
        let now = tokio::time::Instant::now();
        let t1 = chrono::DateTime::UNIX_EPOCH + chrono::Duration::seconds(10);
        let t2 = chrono::DateTime::UNIX_EPOCH + chrono::Duration::seconds(20);
        let t3 = chrono::DateTime::UNIX_EPOCH + chrono::Duration::seconds(30);
        let mut pending = Buffer::default();

        pending.accept_at(
            PlaybackProgress {
                write: write.clone(),
                reported_at: t2,
                ..update("s", 500)
            }
            .into(),
            now,
        );
        let initial_due = pending.entries["s"].due_at;
        // Out-of-order older heartbeat (t1 < t2) is ignored.
        assert!(
            !pending.accept_at(
                PlaybackProgress {
                    write: write.clone(),
                    reported_at: t1,
                    ..update("s", 900)
                }
                .into(),
                now + Duration::from_secs(5),
            )
        );
        assert_eq!(
            Batch::from_entries(pending.entries.values()).sessions[0].2,
            500
        );

        // Seeking backward (500 -> 100) with newer timestamp t3 is accepted
        // without resetting `due_at` or requesting an extra wakeup.
        assert!(
            !pending.accept_at(
                PlaybackProgress {
                    write,
                    reported_at: t3,
                    ..update("s", 100)
                }
                .into(),
                now + Duration::from_secs(10),
            )
        );
        assert_eq!(pending.entries["s"].due_at, initial_due);
        assert_eq!(
            Batch::from_entries(pending.entries.values()).sessions[0].2,
            100
        );
    }

    #[tokio::test(start_paused = true)]
    async fn progress_buffer_eliminates_1s_idle_ticks_and_coalesces_30s_window_in_single_wakeup() {
        type FlushedSessionBatches = Vec<Vec<(String, i64, i64)>>;
        let buffer = Arc::new(ProgressBuffer::new());
        let flushed: Arc<StdMutex<FlushedSessionBatches>> = Arc::default();
        let flushed_notify = Arc::new(Notify::new());
        let (shut_tx, mut shut_rx) = tokio::sync::watch::channel(false);

        let worker = tokio::spawn({
            let buffer = Arc::clone(&buffer);
            let flushed = Arc::clone(&flushed);
            let flushed_notify = Arc::clone(&flushed_notify);
            async move {
                let mut writer = |batch: Batch| {
                    flushed.lock().unwrap().push(batch.sessions);
                    flushed_notify.notify_waiters();
                    async { (Ok(()), Ok(Vec::new())) }
                };
                let shutdown = async move {
                    while !*shut_rx.borrow_and_update() {
                        if shut_rx.changed().await.is_err() {
                            break;
                        }
                    }
                };
                let invalidate = |_users: Vec<Uuid>| async {};
                buffer
                    .run_loop_with(shutdown, &mut writer, &invalidate)
                    .await;
                buffer.flush_all_with(&mut writer, &invalidate).await;
            }
        });

        // 1. Completely idle buffer: 0 timer wakeups and 0 notify wakeups across 1 hour.
        tokio::time::advance(Duration::from_secs(3600)).await;
        assert_eq!(buffer.timer_wakeups.load(Ordering::Relaxed), 0);
        assert_eq!(buffer.notify_wakeups.load(Ordering::Relaxed), 0);
        assert!(flushed.lock().unwrap().is_empty());

        // 2. Single active session sending heartbeats before its staggered `due_at`:
        //    only the initial empty -> non-empty insert notifies once; subsequent
        //    heartbeats coalesce silently and flush in 1 single timer wakeup!
        let offset = initial_offset_secs("single-session");
        let base_ts = chrono::DateTime::UNIX_EPOCH;
        let done = flushed_notify.notified();
        tokio::pin!(done);
        done.as_mut().enable();

        buffer.accept(PlaybackProgress {
            reported_at: base_ts + chrono::Duration::seconds(1),
            ..update("single-session", 100)
        });
        if offset > 1 {
            tokio::time::advance(Duration::from_secs(offset - 1)).await;
            buffer.accept(PlaybackProgress {
                reported_at: base_ts + chrono::Duration::seconds(2),
                ..update("single-session", 950)
            });
            assert_eq!(
                buffer.timer_wakeups.load(Ordering::Relaxed),
                0,
                "must not wake up before exact due_at"
            );
            assert!(flushed.lock().unwrap().is_empty());
            tokio::time::advance(Duration::from_secs(1)).await;
        } else {
            buffer.accept(PlaybackProgress {
                reported_at: base_ts + chrono::Duration::seconds(2),
                ..update("single-session", 950)
            });
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        done.await;

        assert_eq!(
            buffer.timer_wakeups.load(Ordering::Relaxed),
            1,
            "single session over 30s window must wake timer exactly once (not 30 times)"
        );
        assert_eq!(
            buffer.notify_wakeups.load(Ordering::Relaxed),
            1,
            "coalesced same-session heartbeats must not re-notify the writer"
        );
        assert_eq!(
            flushed.lock().unwrap().as_slice(),
            &[vec![("single-session".to_string(), 10, 950)]]
        );

        // 3. Shutdown drains any newly accepted entry immediately without waiting 30s.
        buffer.accept(PlaybackProgress {
            reported_at: base_ts + chrono::Duration::seconds(3),
            ..update("single-session", 1_500)
        });
        shut_tx.send(true).unwrap();
        worker.await.unwrap();
        assert_eq!(flushed.lock().unwrap().len(), 2);
        assert_eq!(
            flushed.lock().unwrap()[1],
            vec![("single-session".to_string(), 10, 1_500)]
        );
    }
}
