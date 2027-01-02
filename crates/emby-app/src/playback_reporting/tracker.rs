//! Active playback tracker state machine and background persistence worker.

use super::{PlaybackReportingEvent, PlaybackReportingQueue};
use crate::error::AppResult;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use emby_core::concurrency::lock_unpoisoned;
use emby_core::playback_reporting::{
    DEFAULT_PLAYBACK_QUEUE_CAPACITY, PLAYBACK_REPORTING_SETTING_KEY, PlaybackReportingConfig,
    STOPPED_PLAYBACK_TTL_SECS,
};
use emby_db::PgPool;
use emby_db::repo::playback_reporting::{
    ActivityDurationUpdate, LibraryAssetStats, NewPlaybackActivity, format_emby_item_name,
    uuid_to_raw,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, RwLock, watch};
use tokio::task::JoinHandle;
use tracing::{debug, warn};
use uuid::Uuid;

pub use emby_core::playback_reporting::STALE_PLAYBACK_TIMEOUT_SECS;

/// Minimum interval between periodic DB progress updates for an active stream.
pub const PERIODIC_FLUSH_INTERVAL_SECS: i64 = 30;

const STALE_SWEEP_INTERVAL: Duration = Duration::from_secs(30);
const LIBRARY_ASSETS_CACHE_TTL: Duration = Duration::from_secs(60);

/// Read the persisted policy independently of the live event tracker.
pub async fn load_config(pool: &PgPool) -> AppResult<PlaybackReportingConfig> {
    let raw = emby_db::repo::settings::get(pool, PLAYBACK_REPORTING_SETTING_KEY).await?;
    PlaybackReportingConfig::parse_persisted(raw.as_deref()).map_err(Into::into)
}

/// Shared runtime configuration and serialized settings persistence handle.
pub struct PlaybackReportingState {
    config: StdMutex<PlaybackReportingConfig>,
    pub(super) settings_lock: AsyncMutex<()>,
    library_assets_cache: RwLock<Option<(Instant, LibraryAssetStats)>>,
}

impl Default for PlaybackReportingState {
    fn default() -> Self {
        Self::new(PlaybackReportingConfig::default())
    }
}

impl PlaybackReportingState {
    pub fn new(config: PlaybackReportingConfig) -> Self {
        Self {
            config: StdMutex::new(config.sanitized()),
            settings_lock: AsyncMutex::new(()),
            library_assets_cache: RwLock::new(None),
        }
    }

    pub async fn load_from_db(&self, pool: &PgPool) -> AppResult<PlaybackReportingConfig> {
        let _guard = self.settings_lock.lock().await;
        let cfg = load_config(pool).await?;
        *lock_unpoisoned(&self.config) = cfg.clone();
        Ok(cfg)
    }

    pub fn get_config(&self) -> PlaybackReportingConfig {
        lock_unpoisoned(&self.config).clone()
    }

    /// Returns cached global library asset stats (60s TTL) so filter changes
    /// on the dashboard do not re-run 4 full-library aggregate queries.
    pub async fn get_or_query_library_assets(
        &self,
        pool: &PgPool,
    ) -> emby_db::DbResult<LibraryAssetStats> {
        {
            let guard = self.library_assets_cache.read().await;
            if let Some((cached_at, stats)) = guard.as_ref()
                && cached_at.elapsed() < LIBRARY_ASSETS_CACHE_TTL
            {
                return Ok(stats.clone());
            }
        }
        let fresh = emby_db::repo::playback_reporting::query_library_asset_stats(pool).await?;
        *self.library_assets_cache.write().await = Some((Instant::now(), fresh.clone()));
        Ok(fresh)
    }

    /// Atomically persists settings and ignored user exclusions in a single
    /// PostgreSQL transaction under a write mutex so concurrent saves cannot
    /// diverge between DB and memory. Publish the policy in FIFO order before
    /// returning, so all subsequent requests use the newly saved threshold.
    pub async fn save_settings(
        &self,
        pool: &PgPool,
        next_config: PlaybackReportingConfig,
        ignored_user_ids: Option<&[String]>,
        queue: Option<&PlaybackReportingQueue>,
    ) -> AppResult<(PlaybackReportingConfig, Vec<String>)> {
        let _guard = self.settings_lock.lock().await;
        let sanitized = next_config.sanitized();
        let json = sanitized.to_json_string().map_err(|err| {
            crate::error::AppError::InternalError(format!(
                "Cannot serialize playback reporting config: {err}"
            ))
        })?;

        let tx = emby_db::begin_tx(pool).await?;
        let raw =
            emby_db::repo::settings::get_locked_tx(&tx, PLAYBACK_REPORTING_SETTING_KEY).await?;
        PlaybackReportingConfig::parse_persisted(raw.as_deref())?;
        emby_db::repo::settings::set_tx(&tx, PLAYBACK_REPORTING_SETTING_KEY, &json).await?;
        let ignored = match ignored_user_ids {
            Some(ids) => {
                emby_db::repo::playback_reporting::replace_ignored_users_tx(&tx, ids).await?
            }
            None => emby_db::repo::playback_reporting::list_ignored_users_tx(&tx).await?,
        };
        tx.commit().await?;

        let previous = self.get_config();
        if let Some(queue) = queue
            && (previous.enabled != sanitized.enabled
                || previous.effective_min_duration_secs()
                    != sanitized.effective_min_duration_secs())
        {
            queue.publish_policy(&sanitized).await;
        }
        *lock_unpoisoned(&self.config) = sanitized.clone();
        Ok((sanitized, ignored))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TrackerKey {
    session_id: String,
    user_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TombstoneKey {
    session_id: String,
    user_id: Uuid,
    logical_item_id: i64,
    play_session_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TombstoneEntry {
    stopped_at: DateTime<Utc>,
    was_unbound: bool,
}

#[derive(Debug, Clone)]
pub struct ActivePlaybackTracker {
    pub row_id: i64,
    pub session_id: String,
    pub user_id: Uuid,
    pub logical_item_id: i64,
    pub item_id: i64,
    pub play_session_id: Option<String>,
    pub playback_method: String,
    pub started_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    pub last_flushed_at: DateTime<Utc>,
    pub paused_since: Option<DateTime<Utc>>,
    pub accumulated_pause: ChronoDuration,
    pub dirty: bool,
}

impl ActivePlaybackTracker {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        row_id: i64,
        session_id: String,
        user_id: Uuid,
        logical_item_id: i64,
        item_id: i64,
        play_session_id: Option<String>,
        playback_method: String,
        started_at: DateTime<Utc>,
        is_paused: bool,
    ) -> Self {
        Self {
            row_id,
            session_id,
            user_id,
            logical_item_id,
            item_id,
            play_session_id,
            playback_method,
            started_at,
            last_seen_at: started_at,
            last_flushed_at: started_at,
            paused_since: is_paused.then_some(started_at),
            accumulated_pause: ChronoDuration::zero(),
            dirty: false,
        }
    }

    /// Single canonical duration calculation used for both periodic snapshots
    /// and final settlement. Computes net playback in millisecond precision
    /// first so `play_secs - pause_secs == floor((gross - paused) / 1000)` and
    /// `0 <= pause_secs <= play_secs` always holds.
    pub fn snapshot_at(&self, end: DateTime<Utc>) -> (i32, i32) {
        let effective_end = if end < self.started_at {
            self.started_at
        } else {
            end
        };
        let gross = (effective_end - self.started_at).max(ChronoDuration::zero());
        let active_pause = self
            .paused_since
            .map(|p| (effective_end - p).max(ChronoDuration::zero()))
            .unwrap_or_else(ChronoDuration::zero);
        let paused = (self.accumulated_pause + active_pause).min(gross);
        let gross_ms = gross.num_milliseconds().max(0);
        let paused_ms = paused.num_milliseconds().clamp(0, gross_ms);
        let net_ms = (gross_ms - paused_ms).max(0);
        let play_secs = (gross_ms / 1000).clamp(0, i64::from(i32::MAX)) as i32;
        let effective_secs = (net_ms / 1000).clamp(0, i64::from(play_secs)) as i32;
        let pause_secs = (play_secs - effective_secs).clamp(0, play_secs);
        (play_secs, pause_secs)
    }

    fn duration_update(&self, end: DateTime<Utc>) -> ActivityDurationUpdate {
        let (play_duration_secs, pause_duration_secs) = self.snapshot_at(end);
        ActivityDurationUpdate {
            id: self.row_id,
            play_duration_secs,
            pause_duration_secs,
            playback_method: Some(self.playback_method.clone()),
            updated_at: end.max(self.started_at),
        }
    }

    fn flush_due(&self) -> bool {
        self.last_seen_at - self.last_flushed_at
            >= ChronoDuration::seconds(PERIODIC_FLUSH_INTERVAL_SECS)
    }

    pub fn is_stale_at(&self, now: DateTime<Utc>) -> bool {
        (now - self.last_seen_at) > ChronoDuration::seconds(STALE_PLAYBACK_TIMEOUT_SECS)
    }

    /// One-way binds a late-arriving `PlaySessionId` when `Start` omitted it.
    pub fn bind_play_session_id(&mut self, play_session_id: Option<&str>) {
        if self.play_session_id.is_none()
            && let Some(ps) = play_session_id.map(str::trim).filter(|s| !s.is_empty())
        {
            self.play_session_id = Some(ps.to_string());
        }
    }

    /// Updates pause state & heartbeat timestamp. `is_paused = None` preserves
    /// the current pause state (standard Emby `TimeUpdate` heartbeats often
    /// omit `IsPaused`). Returns `true` if pause state or playback method
    /// changed (triggering an immediate DB flush).
    pub fn apply_heartbeat(
        &mut self,
        occurred_at: DateTime<Utc>,
        is_paused: Option<bool>,
        play_method: Option<&str>,
    ) -> bool {
        if occurred_at < self.last_seen_at {
            return false;
        }
        let ts = occurred_at;
        self.last_seen_at = ts;
        self.dirty = true;

        let mut significant_change = false;
        if let Some(paused) = is_paused {
            match (self.paused_since, paused) {
                (None, true) => {
                    self.paused_since = Some(ts);
                    significant_change = true;
                }
                (Some(since), false) => {
                    self.accumulated_pause += (ts - since).max(ChronoDuration::zero());
                    self.paused_since = None;
                    significant_change = true;
                }
                _ => {}
            }
        }
        if let Some(method) = play_method.map(str::trim).filter(|m| !m.is_empty())
            && self.playback_method != method
        {
            self.playback_method = method.to_string();
            significant_change = true;
        }
        significant_change
    }

    pub fn matches_instance(
        &self,
        logical_item_id: i64,
        item_id: Option<i64>,
        play_session_id: Option<&str>,
    ) -> bool {
        crate::playback::same_playback_start(
            self.item_id,
            self.play_session_id.as_deref(),
            item_id.unwrap_or(logical_item_id),
            play_session_id.map(str::trim).filter(|id| !id.is_empty()),
        )
    }

    pub fn matches_stop(
        &self,
        logical_item_id: Option<i64>,
        item_id: Option<i64>,
        play_session_id: Option<&str>,
    ) -> bool {
        if logical_item_id.is_some() || item_id.is_some() {
            let matches_logical =
                logical_item_id.is_some_and(|id| self.logical_item_id == id || self.item_id == id);
            let matches_physical =
                item_id.is_some_and(|id| self.item_id == id || self.logical_item_id == id);
            if !matches_logical && !matches_physical {
                return false;
            }
        }
        if let (Some(cur), Some(incoming)) = (
            self.play_session_id.as_deref().filter(|s| !s.is_empty()),
            play_session_id.map(str::trim).filter(|s| !s.is_empty()),
        ) && cur != incoming
        {
            return false;
        }
        true
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Settlement {
    Update(ActivityDurationUpdate),
    Delete(i64),
}

fn settle_tracker(
    tracker: &ActivePlaybackTracker,
    end: DateTime<Utc>,
    min_duration_secs: i32,
) -> Settlement {
    let update = tracker.duration_update(end);
    if update.play_duration_secs - update.pause_duration_secs < min_duration_secs {
        Settlement::Delete(tracker.row_id)
    } else {
        Settlement::Update(update)
    }
}

#[derive(Default)]
struct WorkerState {
    policy: PlaybackReportingConfig,
    active: HashMap<TrackerKey, ActivePlaybackTracker>,
    recently_stopped: HashMap<TombstoneKey, TombstoneEntry>,
    pending_settlements: Vec<Settlement>,
    retry_at: Option<tokio::time::Instant>,
    write_error: Option<crate::AppError>,
}

fn utc_to_instant(
    due_utc: DateTime<Utc>,
    now_utc: DateTime<Utc>,
    now_instant: tokio::time::Instant,
) -> tokio::time::Instant {
    match (due_utc - now_utc).to_std() {
        Ok(delta) => now_instant + delta.max(Duration::from_millis(1)),
        Err(_) => now_instant + Duration::from_millis(1),
    }
}

impl WorkerState {
    fn arm_retry_backoff(&mut self) {
        let next = tokio::time::Instant::now() + STALE_SWEEP_INTERVAL;
        self.retry_at = Some(self.retry_at.map_or(next, |cur| cur.min(next)));
    }

    fn settlement_failed(
        &mut self,
        error: emby_db::DbError,
        failed: impl ExactSizeIterator<Item = Settlement>,
    ) {
        let count = failed.len();
        let retry = if error.is_retryable_db_error() {
            count.min(DEFAULT_PLAYBACK_QUEUE_CAPACITY - self.pending_settlements.len())
        } else {
            0
        };
        warn!(%error, count, retry, "Playback settlement write failed");
        self.pending_settlements.extend(failed.take(retry));
        if !self.pending_settlements.is_empty() {
            self.arm_retry_backoff();
        }
        if retry < count {
            self.write_error = Some(error.into());
        }
    }

    fn prune_tombstones(&mut self, now: DateTime<Utc>) {
        let ttl = ChronoDuration::seconds(STOPPED_PLAYBACK_TTL_SECS);
        self.recently_stopped
            .retain(|_, entry| (now - entry.stopped_at) <= ttl);
    }

    fn next_deadline(
        &self,
        now_utc: DateTime<Utc>,
        now_instant: tokio::time::Instant,
    ) -> Option<tokio::time::Instant> {
        let mut earliest: Option<tokio::time::Instant> = None;
        let mut consider = |candidate: tokio::time::Instant| {
            earliest = Some(earliest.map_or(candidate, |cur| cur.min(candidate)));
        };

        if !self.pending_settlements.is_empty() {
            consider(self.retry_at.unwrap_or(now_instant + STALE_SWEEP_INTERVAL));
        }

        let stale_ttl =
            ChronoDuration::seconds(STALE_PLAYBACK_TIMEOUT_SECS) + ChronoDuration::milliseconds(1);
        let flush_ttl = ChronoDuration::seconds(PERIODIC_FLUSH_INTERVAL_SECS);
        for tracker in self.active.values() {
            consider(utc_to_instant(
                tracker.last_seen_at + stale_ttl,
                now_utc,
                now_instant,
            ));
            if tracker.dirty {
                let flush_at =
                    utc_to_instant(tracker.last_flushed_at + flush_ttl, now_utc, now_instant);
                consider(match self.retry_at {
                    Some(retry_deadline) => flush_at.max(retry_deadline),
                    None => flush_at,
                });
            }
        }

        let tombstone_ttl =
            ChronoDuration::seconds(STOPPED_PLAYBACK_TTL_SECS) + ChronoDuration::milliseconds(1);
        for entry in self.recently_stopped.values() {
            consider(utc_to_instant(
                entry.stopped_at + tombstone_ttl,
                now_utc,
                now_instant,
            ));
        }

        earliest
    }

    fn is_recently_stopped(
        &self,
        session_id: &str,
        user_id: Uuid,
        logical_item_id: i64,
        play_session_id: Option<&str>,
        now: DateTime<Utc>,
    ) -> bool {
        let ttl = ChronoDuration::seconds(STOPPED_PLAYBACK_TTL_SECS);
        let normalized_ps = play_session_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let exact_key = TombstoneKey {
            session_id: session_id.to_string(),
            user_id,
            logical_item_id,
            play_session_id: normalized_ps.clone(),
        };
        if self
            .recently_stopped
            .get(&exact_key)
            .is_some_and(|entry| now - entry.stopped_at <= ttl)
        {
            return true;
        }
        if normalized_ps.is_some() {
            let unbound_key = TombstoneKey {
                play_session_id: None,
                ..exact_key
            };
            if self
                .recently_stopped
                .get(&unbound_key)
                .is_some_and(|entry| entry.was_unbound && now - entry.stopped_at <= ttl)
            {
                return true;
            }
        }
        false
    }

    fn record_stopped(&mut self, tracker: &ActivePlaybackTracker, recorded_at: DateTime<Utc>) {
        if self.recently_stopped.len() >= 4096 {
            self.prune_tombstones(recorded_at);
        }
        // Index both the exact instance and reports that omit PlaySessionId.
        // If the stopped tracker never bound a PlaySessionId, late Progress
        // reports carrying an explicit PlaySessionId for the same item within
        // the tombstone window are also suppressed.
        let was_unbound = tracker.play_session_id.is_none();
        let mut key = TombstoneKey {
            session_id: tracker.session_id.clone(),
            user_id: tracker.user_id,
            logical_item_id: tracker.logical_item_id,
            play_session_id: None,
        };
        self.recently_stopped.insert(
            key.clone(),
            TombstoneEntry {
                stopped_at: recorded_at,
                was_unbound,
            },
        );
        if let Some(id) = &tracker.play_session_id {
            key.play_session_id = Some(id.clone());
            self.recently_stopped.insert(
                key,
                TombstoneEntry {
                    stopped_at: recorded_at,
                    was_unbound: false,
                },
            );
        }
    }

    fn sweep_stale(&mut self, now: DateTime<Utc>) -> Vec<ActivePlaybackTracker> {
        let expired: Vec<_> = self
            .active
            .extract_if(|_, tracker| tracker.is_stale_at(now))
            .map(|(_, tracker)| tracker)
            .collect();
        // Idle expiration has no transition event. The sweep schedule must
        // not start a new suppression window for an already idle instance.
        for tracker in &expired {
            self.record_stopped(tracker, tracker.last_seen_at);
        }
        expired
    }

    fn progress_action(
        &self,
        key: &TrackerKey,
        logical_item_id: Option<i64>,
        item_id: Option<i64>,
        play_session_id: Option<&str>,
        first_at: DateTime<Utc>,
    ) -> ProgressAction {
        let ps = play_session_id.map(str::trim).filter(|s| !s.is_empty());
        let active = self.active.get(key).filter(|t| !t.is_stale_at(first_at));
        if active.is_some_and(|t| t.matches_stop(logical_item_id, item_id, ps)) {
            return ProgressAction::Continue;
        }
        // Progress-only clients can switch forward with a new explicit ID.
        if active.is_some_and(|t| {
            first_at < t.last_seen_at || ps.is_none() || ps == t.play_session_id.as_deref()
        }) {
            return ProgressAction::Ignore;
        }
        let (Some(logical), Some(physical)) = (logical_item_id.or(item_id), item_id) else {
            return ProgressAction::Ignore;
        };
        if self.is_recently_stopped(&key.session_id, key.user_id, logical, ps, first_at) {
            return ProgressAction::Ignore;
        }
        ProgressAction::Begin { logical, physical }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ProgressAction {
    Ignore,
    Continue,
    Begin { logical: i64, physical: i64 },
}

impl ProgressAction {
    fn progress_values(
        &self,
        snapshot: Option<super::queue::ProgressSnapshot>,
        deltas: (Option<bool>, Option<String>),
    ) -> (Option<bool>, Option<String>) {
        match (self, snapshot) {
            (Self::Begin { .. }, Some(snapshot)) => (Some(snapshot.paused), snapshot.method),
            _ => deltas,
        }
    }
}

/// Spawns the dedicated single-writer Playback Reporting background worker.
/// Deliberately does NOT hold an `ServiceFactory` clone so `queue.close()` on
/// shutdown cleanly terminates the loop without self-retention deadlocks.
pub fn start_playback_reporting_worker(
    pool: PgPool,
    pr_state: Arc<PlaybackReportingState>,
    queue: PlaybackReportingQueue,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    // Capture the state before spawning. A save can enqueue the next policy
    // before this task gets its first poll.
    let mut ws = WorkerState {
        policy: pr_state.get_config(),
        ..WorkerState::default()
    };
    tokio::spawn(async move {
        loop {
            // Stop admission before draining, including under sustained load.
            if *shutdown_rx.borrow() || shutdown_rx.has_changed().is_err() {
                queue.close();
            }
            let (batch, closed_and_empty) = queue.pop_reports(64);
            if !batch.is_empty() {
                for event in batch {
                    handle_event(&pool, &mut ws, event).await;
                }
                continue;
            }
            if closed_and_empty {
                break;
            }
            let next_deadline = ws.next_deadline(Utc::now(), tokio::time::Instant::now());
            tokio::select! {
                _ = queue.notified() => {}
                _ = async {
                    match next_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    ws.retry_at = None;
                    let now = Utc::now();
                    flush_pending_settlements(&pool, &mut ws).await;
                    sweep_stale_and_dirty_trackers(&pool, &mut ws, now).await;
                    ws.prune_tombstones(now);
                }
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        queue.close();
                    }
                }
            }
        }

        finalize_all_trackers(&pool, &mut ws).await;
        flush_pending_settlements(&pool, &mut ws).await;
        if ws.write_error.is_some() || !ws.pending_settlements.is_empty() {
            warn!(
                pending = ws.pending_settlements.len(),
                "Playback reporting stopped with failed writes"
            );
        } else {
            debug!("Playback reporting worker stopped cleanly");
        }
    })
}

async fn apply_settlements(
    pool: &PgPool,
    ws: &mut WorkerState,
    settlements: impl IntoIterator<Item = Settlement>,
) {
    let mut updates = Vec::new();
    let mut deletes = Vec::new();
    for settlement in settlements {
        match settlement {
            Settlement::Update(update) => updates.push(update),
            Settlement::Delete(id) => deletes.push(id),
        }
    }
    // The two statements operate on disjoint rows. Retry only a failed
    // statement, never the other half of a partially successful batch.
    if let Err(err) = emby_db::repo::playback_reporting::update_activity_batch(pool, &updates).await
    {
        ws.settlement_failed(err, updates.into_iter().map(Settlement::Update));
    }
    if let Err(err) = emby_db::repo::playback_reporting::delete_activities(pool, &deletes).await {
        ws.settlement_failed(err, deletes.into_iter().map(Settlement::Delete));
    }
}

async fn flush_pending_settlements(pool: &PgPool, ws: &mut WorkerState) {
    let pending = std::mem::take(&mut ws.pending_settlements);
    apply_settlements(pool, ws, pending).await;
}

async fn sweep_stale_and_dirty_trackers(pool: &PgPool, ws: &mut WorkerState, now: DateTime<Utc>) {
    let expired = ws.sweep_stale(now);
    let min_secs = ws.policy.effective_min_duration_secs();
    apply_settlements(
        pool,
        ws,
        expired
            .iter()
            .map(|t| settle_tracker(t, t.last_seen_at, min_secs)),
    )
    .await;

    let flush_window = ChronoDuration::seconds(PERIODIC_FLUSH_INTERVAL_SECS);
    let mut due: Vec<_> = ws
        .active
        .values_mut()
        .filter(|tracker| {
            tracker.dirty && (tracker.flush_due() || now - tracker.last_flushed_at >= flush_window)
        })
        .collect();
    if !due.is_empty()
        && let Err(err) = persist_snapshots(pool, &mut due).await
    {
        if err.is_retryable_db_error() {
            ws.arm_retry_backoff();
        } else {
            ws.write_error = Some(err);
        }
    }
}

async fn finalize_all_trackers(pool: &PgPool, ws: &mut WorkerState) {
    let min_secs = ws.policy.effective_min_duration_secs();
    let drained = std::mem::take(&mut ws.active);
    let recorded_at = Utc::now();
    for tracker in drained.values() {
        ws.record_stopped(tracker, recorded_at);
    }
    apply_settlements(
        pool,
        ws,
        drained
            .values()
            .map(|t| settle_tracker(t, t.last_seen_at, min_secs)),
    )
    .await;
}

struct TrackerInput {
    play_session_id: Option<String>,
    play_method: Option<String>,
    is_paused: Option<bool>,
    client_name: Option<String>,
    device_id: String,
    device_name: Option<String>,
    remote_address: Option<String>,
    first_at: DateTime<Utc>,
    occurred_at: DateTime<Utc>,
}

async fn apply_tracker_event(
    pool: &PgPool,
    ws: &mut WorkerState,
    key: TrackerKey,
    action: ProgressAction,
    input: TrackerInput,
) {
    if ws
        .active
        .get(&key)
        .is_some_and(|active| input.occurred_at < active.last_seen_at)
    {
        return;
    }
    match action {
        ProgressAction::Ignore => {}
        ProgressAction::Continue => {
            if let Some(tracker) = ws.active.get_mut(&key) {
                tracker.bind_play_session_id(input.play_session_id.as_deref());
                let changed = tracker.apply_heartbeat(
                    input.occurred_at,
                    input.is_paused,
                    input.play_method.as_deref(),
                );
                flush_tracker_if_due(pool, ws, &key, changed).await;
            }
        }
        ProgressAction::Begin { logical, physical } => {
            let first = input.first_at;
            let last = input.occurred_at;
            if let Some(end) = ws.active.get(&key).map(|tracker| tracker.last_seen_at) {
                settle_and_remove_one(pool, ws, &key, end, first).await;
            }
            start_new_tracker(pool, ws, &key, logical, physical, input).await;
            if last > first
                && let Some(tracker) = ws.active.get_mut(&key)
            {
                tracker.apply_heartbeat(last, None, None);
                flush_tracker_if_due(pool, ws, &key, false).await;
            }
        }
    }
}

async fn start_new_tracker(
    pool: &PgPool,
    ws: &mut WorkerState,
    key: &TrackerKey,
    logical_item_id: i64,
    item_id: i64,
    input: TrackerInput,
) {
    let TrackerInput {
        play_session_id,
        play_method,
        is_paused,
        client_name,
        device_id,
        device_name,
        remote_address,
        first_at: occurred_at,
        ..
    } = input;
    let ctx = match emby_db::repo::playback_reporting::get_playback_context(
        pool,
        item_id,
        key.user_id,
        &key.session_id,
    )
    .await
    {
        Ok(Some(ctx)) => ctx,
        Ok(None) => return,
        Err(err) => {
            warn!(%item_id, error = %err, "Failed to load playback context for reporting");
            ws.write_error = Some(err.into());
            return;
        }
    };

    let formatted_name = format_emby_item_name(
        &ctx.item_type,
        &ctx.item_name,
        ctx.series_name.as_deref(),
        ctx.season_number,
        ctx.episode_number,
    );
    let effective_method = play_method
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("DirectPlay")
        .to_string();
    let normalized_ps = play_session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let entry = NewPlaybackActivity {
        started_at: occurred_at,
        updated_at: occurred_at,
        user_id: ctx.user_exists.then_some(key.user_id),
        user_id_raw: uuid_to_raw(key.user_id),
        user_name_snapshot: ctx.user_name.unwrap_or_default(),
        item_id: Some(ctx.item_id),
        entity_id: Some(ctx.entity_id),
        series_id: ctx.series_id,
        series_name: ctx.series_name,
        item_type: ctx.item_type,
        item_name: formatted_name,
        playback_method: effective_method.clone(),
        transcode_reasons: String::new(),
        client_name: client_name
            .filter(|s| !s.trim().is_empty())
            .or(ctx.session_client_name)
            .unwrap_or_default(),
        device_id,
        device_name: device_name
            .filter(|s| !s.trim().is_empty())
            .or(ctx.session_device_name)
            .unwrap_or_default(),
        remote_address: remote_address
            .filter(|s| !s.trim().is_empty())
            .or(ctx.session_remote_address)
            .unwrap_or_default(),
        play_duration_secs: 0,
        pause_duration_secs: 0,
    };

    match emby_db::repo::playback_reporting::insert_activity(pool, &entry).await {
        Ok(row_id) => {
            let tracker = ActivePlaybackTracker::new(
                row_id,
                key.session_id.clone(),
                key.user_id,
                logical_item_id,
                item_id,
                normalized_ps,
                effective_method,
                occurred_at,
                is_paused.unwrap_or(false),
            );
            ws.active.insert(key.clone(), tracker);
        }
        Err(err) => {
            warn!(%item_id, error = %err, "Failed to insert playback activity row");
            ws.write_error = Some(err.into());
        }
    }
}

async fn settle_and_remove_one(
    pool: &PgPool,
    ws: &mut WorkerState,
    key: &TrackerKey,
    end: DateTime<Utc>,
    recorded_at: DateTime<Utc>,
) {
    let Some(tracker) = ws.active.remove(key) else {
        return;
    };
    let settlement = settle_tracker(&tracker, end, ws.policy.effective_min_duration_secs());
    ws.record_stopped(&tracker, recorded_at);
    apply_settlements(pool, ws, [settlement]).await;
}

async fn persist_snapshots(
    pool: &PgPool,
    trackers: &mut [&mut ActivePlaybackTracker],
) -> AppResult<()> {
    let updates: Vec<_> = trackers
        .iter()
        .map(|tracker| tracker.duration_update(tracker.last_seen_at))
        .collect();
    let result = emby_db::repo::playback_reporting::update_activity_batch(pool, &updates).await;
    if let Err(err) = &result {
        warn!(error = %err, count = trackers.len(), "Playback snapshot write failed");
    }
    let retry = result
        .as_ref()
        .is_err_and(emby_db::DbError::is_retryable_db_error);
    for tracker in trackers {
        if result.is_ok() {
            tracker.last_flushed_at = tracker.last_seen_at;
        }
        tracker.dirty = retry;
    }
    result.map_err(Into::into)
}

async fn flush_tracker_if_due(pool: &PgPool, ws: &mut WorkerState, key: &TrackerKey, force: bool) {
    if let Some(tracker) = ws.active.get_mut(key)
        && tracker.dirty
        && (force || tracker.flush_due())
        && let Err(err) = persist_snapshots(pool, &mut [tracker]).await
    {
        if err.is_retryable_db_error() {
            ws.arm_retry_backoff();
        } else {
            ws.write_error = Some(err);
        }
    }
}

async fn flush_snapshots(pool: &PgPool, ws: &mut WorkerState) -> AppResult<()> {
    flush_pending_settlements(pool, ws).await;
    let mut active: Vec<_> = ws
        .active
        .values_mut()
        .filter(|tracker| tracker.dirty)
        .collect();
    persist_snapshots(pool, &mut active).await?;
    if let Some(err) = ws.write_error.take() {
        return Err(err);
    }
    if !ws.pending_settlements.is_empty() {
        return Err(crate::AppError::ServiceUnavailable(
            "Playback settlements still pending".into(),
        ));
    }
    Ok(())
}

async fn handle_ping(
    pool: &PgPool,
    ws: &mut WorkerState,
    session_id: &str,
    play_session_id: &str,
    first_occurred_at: DateTime<Utc>,
    occurred_at: DateTime<Utc>,
) {
    let ps = play_session_id.trim();
    if ps.is_empty() || !ws.policy.enabled {
        return;
    }
    let matching_key = ws
        .active
        .iter()
        .find(|(_, t)| t.session_id == session_id && t.play_session_id.as_deref() == Some(ps))
        .map(|(k, _)| k.clone());
    let Some(key) = matching_key else {
        return;
    };
    let Some(tracker) = ws.active.get_mut(&key) else {
        return;
    };
    if tracker.is_stale_at(first_occurred_at) {
        let end = tracker.last_seen_at;
        settle_and_remove_one(pool, ws, &key, end, end).await;
        return;
    }
    tracker.apply_heartbeat(occurred_at, None, None);
    flush_tracker_if_due(pool, ws, &key, false).await;
}

async fn handle_event(pool: &PgPool, ws: &mut WorkerState, report: super::queue::QueuedReport) {
    match report.event {
        PlaybackReportingEvent::SetPolicy(policy) => {
            if !policy.enabled {
                finalize_all_trackers(pool, ws).await;
            }
            ws.policy = policy;
        }
        PlaybackReportingEvent::Flush(reply) => {
            let _ = reply.send(flush_snapshots(pool, ws).await);
        }
        PlaybackReportingEvent::Ping {
            session_id,
            play_session_id,
            first_occurred_at,
            occurred_at,
        } => {
            handle_ping(
                pool,
                ws,
                &session_id,
                &play_session_id,
                first_occurred_at,
                occurred_at,
            )
            .await;
        }
        PlaybackReportingEvent::Start {
            session_id,
            user_id,
            logical_item_id,
            item_id,
            play_session_id,
            play_method,
            is_paused,
            client_name,
            device_id,
            device_name,
            remote_address,
            occurred_at,
        } => {
            if !ws.policy.enabled || user_id.is_nil() {
                return;
            }
            let key = TrackerKey {
                session_id,
                user_id,
            };
            let action = if ws.active.get(&key).is_some_and(|tracker| {
                !tracker.is_stale_at(occurred_at)
                    && tracker.matches_instance(
                        logical_item_id,
                        Some(item_id),
                        play_session_id.as_deref(),
                    )
            }) {
                ProgressAction::Continue
            } else {
                ProgressAction::Begin {
                    logical: logical_item_id,
                    physical: item_id,
                }
            };
            let input = TrackerInput {
                play_session_id,
                play_method,
                is_paused,
                client_name,
                device_id,
                device_name,
                remote_address,
                first_at: occurred_at,
                occurred_at,
            };
            apply_tracker_event(pool, ws, key, action, input).await;
        }
        PlaybackReportingEvent::Progress {
            session_id,
            user_id,
            logical_item_id,
            item_id,
            play_session_id,
            play_method,
            is_paused,
            client_name,
            device_id,
            device_name,
            remote_address,
            first_occurred_at,
            occurred_at,
        } => {
            if !ws.policy.enabled || user_id.is_nil() {
                return;
            }
            let key = TrackerKey {
                session_id,
                user_id,
            };
            // Test continuity at the first sample, then advance to the last.
            // An interval can end more than 120s after the previous event.
            let action = ws.progress_action(
                &key,
                logical_item_id,
                item_id,
                play_session_id.as_deref(),
                first_occurred_at,
            );
            let (is_paused, play_method) =
                action.progress_values(report.snapshot, (is_paused, play_method));
            let input = TrackerInput {
                play_session_id,
                play_method,
                is_paused,
                client_name,
                device_id,
                device_name,
                remote_address,
                first_at: first_occurred_at,
                occurred_at,
            };
            apply_tracker_event(pool, ws, key, action, input).await;
        }
        PlaybackReportingEvent::Stop {
            session_id,
            user_id,
            logical_item_id,
            item_id,
            play_session_id,
            occurred_at,
        } => {
            if user_id.is_nil() {
                return;
            }
            let key = TrackerKey {
                session_id,
                user_id,
            };
            let Some(existing) = ws.active.get_mut(&key) else {
                return;
            };
            if occurred_at < existing.started_at
                || !existing.matches_stop(logical_item_id, item_id, play_session_id.as_deref())
            {
                // Delayed Stop for an older item must never terminate the new
                // active playback on this session.
                return;
            }
            existing.bind_play_session_id(play_session_id.as_deref());
            let end = if existing.is_stale_at(occurred_at) {
                existing.last_seen_at
            } else {
                occurred_at.max(existing.last_seen_at)
            };
            settle_and_remove_one(pool, ws, &key, end, occurred_at).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn resumed_reporting_seeds_pause_and_method_only_for_new_tracker() {
        let snapshot = || {
            Some(super::super::queue::ProgressSnapshot {
                paused: true,
                method: Some("Transcode".into()),
            })
        };
        let begin = ProgressAction::Begin {
            logical: 42,
            physical: 42,
        };
        assert_eq!(
            begin.progress_values(snapshot(), (None, None)),
            (Some(true), Some("Transcode".into()))
        );
        assert_eq!(
            ProgressAction::Continue.progress_values(snapshot(), (None, None)),
            (None, None)
        );
        assert_eq!(
            begin.progress_values(None, (Some(false), None)),
            (Some(false), None)
        );
    }

    #[test]
    fn settlement_backlog_only_retains_transient_rows_and_reports_overflow() {
        let mut ws = WorkerState::default();
        ws.settlement_failed(
            emby_db::DbError::test_sqlstate("23503"),
            [Settlement::Delete(1)].into_iter(),
        );
        assert!(ws.pending_settlements.is_empty());
        assert!(ws.write_error.take().is_some());
        let pending =
            (0..DEFAULT_PLAYBACK_QUEUE_CAPACITY + 1).map(|id| Settlement::Delete(id as i64));
        ws.settlement_failed(emby_db::DbError::test_sqlstate("40001"), pending);
        assert_eq!(
            ws.pending_settlements.len(),
            DEFAULT_PLAYBACK_QUEUE_CAPACITY
        );
        assert!(ws.write_error.is_some());
    }

    #[test]
    fn late_heartbeat_cannot_change_a_newer_pause_or_method() {
        let start = Utc::now();
        let mut tracker = ActivePlaybackTracker::new(
            1,
            "s".into(),
            Uuid::new_v4(),
            2,
            2,
            None,
            "DirectPlay".into(),
            start,
            false,
        );
        assert!(tracker.apply_heartbeat(
            start + ChronoDuration::seconds(15),
            Some(true),
            Some("Transcode")
        ));
        assert!(!tracker.apply_heartbeat(
            start + ChronoDuration::seconds(10),
            Some(false),
            Some("DirectPlay")
        ));
        assert_eq!(
            tracker.snapshot_at(start + ChronoDuration::seconds(25)),
            (25, 10)
        );
        assert_eq!(tracker.playback_method, "Transcode");
    }

    #[test]
    fn pause_and_stop_settlement_never_counts_paused_time() {
        let t0 = Utc.with_ymd_and_hms(2026, 12, 22, 10, 0, 0).unwrap();
        let uid = Uuid::new_v4();
        let item = 100_i64;
        let mut tracker = ActivePlaybackTracker::new(
            42,
            "s1".into(),
            uid,
            item,
            item,
            Some("ps1".into()),
            "DirectPlay".into(),
            t0,
            false,
        );

        // Play 10s, pause at t+10s, remain paused for 300s, stop directly while paused.
        assert!(tracker.apply_heartbeat(t0 + ChronoDuration::seconds(10), Some(true), None));
        let stop_at = t0 + ChronoDuration::seconds(310);
        let (play, pause) = tracker.snapshot_at(stop_at);
        assert_eq!(play, 310);
        assert_eq!(pause, 300);

        // With 15s threshold: net=10s -> deleted; with filter disabled (0s): kept.
        assert_eq!(
            settle_tracker(&tracker, stop_at, 15),
            Settlement::Delete(42)
        );
        assert!(matches!(
            settle_tracker(&tracker, stop_at, 0),
            Settlement::Update(ActivityDurationUpdate {
                id: 42,
                play_duration_secs: 310,
                pause_duration_secs: 300,
                ..
            })
        ));
    }

    #[test]
    fn none_is_paused_preserves_current_state_and_short_play_boundaries() {
        let t0 = Utc.with_ymd_and_hms(2026, 12, 22, 10, 0, 0).unwrap();
        let item = 101_i64;
        let mut tracker = ActivePlaybackTracker::new(
            7,
            "s1".into(),
            Uuid::new_v4(),
            item,
            item,
            None,
            "DirectPlay".into(),
            t0,
            true, // started already paused!
        );

        // Heartbeat with is_paused=None must NOT unpause.
        assert!(!tracker.apply_heartbeat(t0 + ChronoDuration::seconds(20), None, None));
        assert_eq!(
            tracker.snapshot_at(t0 + ChronoDuration::seconds(20)),
            (20, 20)
        );

        assert!(!tracker.flush_due());
        let update = tracker.duration_update(tracker.last_seen_at);
        assert_eq!(update.id, 7);
        assert_eq!(
            (update.play_duration_secs, update.pause_duration_secs),
            (20, 20)
        );
        assert_eq!(update.updated_at, t0 + ChronoDuration::seconds(20));
        assert_eq!(update.playback_method.as_deref(), Some("DirectPlay"));
        assert!(tracker.dirty);
        assert_eq!(tracker.last_flushed_at, t0);

        // Unpause at t+20s, then check 14s / 15s / 16s net durations.
        assert!(tracker.apply_heartbeat(t0 + ChronoDuration::seconds(20), Some(false), None));
        assert_eq!(
            settle_tracker(&tracker, t0 + ChronoDuration::seconds(34), 15),
            Settlement::Delete(7)
        );
        assert!(matches!(
            settle_tracker(&tracker, t0 + ChronoDuration::seconds(35), 15),
            Settlement::Update(ActivityDurationUpdate {
                id: 7,
                play_duration_secs: 35,
                pause_duration_secs: 20,
                ..
            })
        ));
        assert!(matches!(
            settle_tracker(&tracker, t0 + ChronoDuration::seconds(36), 15),
            Settlement::Update(ActivityDurationUpdate {
                id: 7,
                play_duration_secs: 36,
                pause_duration_secs: 20,
                ..
            })
        ));
    }

    #[test]
    fn subsecond_net_duration_prevents_rounding_past_short_play_threshold() {
        let t0 = Utc.with_ymd_and_hms(2026, 12, 22, 10, 0, 0).unwrap();
        let item = 102_i64;
        let mut tracker = ActivePlaybackTracker::new(
            8,
            "s1".into(),
            Uuid::new_v4(),
            item,
            item,
            Some("ps-sub".into()),
            "DirectPlay".into(),
            t0,
            false,
        );
        // Gross 15.2s, paused 0.8s -> net 14.4s -> effective 14s (< 15s threshold).
        tracker.apply_heartbeat(t0 + ChronoDuration::milliseconds(5_000), Some(true), None);
        tracker.apply_heartbeat(t0 + ChronoDuration::milliseconds(5_800), Some(false), None);
        let stop_at = t0 + ChronoDuration::milliseconds(15_200);
        let (play, pause) = tracker.snapshot_at(stop_at);
        assert_eq!(play - pause, 14);
        assert_eq!(settle_tracker(&tracker, stop_at, 15), Settlement::Delete(8));
    }

    #[test]
    fn continuous_time_updates_never_stale_and_gap_over_120s_triggers_stale() {
        let t0 = Utc.with_ymd_and_hms(2026, 12, 22, 10, 0, 0).unwrap();
        let item = 103_i64;
        let mut tracker = ActivePlaybackTracker::new(
            9,
            "s1".into(),
            Uuid::new_v4(),
            item,
            item,
            Some("ps1".into()),
            "DirectPlay".into(),
            t0,
            false,
        );
        // Plain heartbeats every 30s for 5 minutes -> never stale.
        for step in 1..=10 {
            let at = t0 + ChronoDuration::seconds(step * 30);
            assert!(!tracker.is_stale_at(at));
            tracker.apply_heartbeat(at, None, None);
            assert!(tracker.flush_due());
        }
        assert_eq!(
            tracker.snapshot_at(t0 + ChronoDuration::seconds(300)),
            (300, 0)
        );

        // Gap of 125s -> stale; must settle at last_seen_at (300s), NOT 425s!
        let late = t0 + ChronoDuration::seconds(425);
        assert!(tracker.is_stale_at(late));
        assert_eq!(tracker.snapshot_at(tracker.last_seen_at), (300, 0));
    }

    #[test]
    fn instance_matching_isolates_delayed_stop_and_multiversion_and_late_ps_binding() {
        let t0 = Utc.with_ymd_and_hms(2026, 12, 22, 10, 0, 0).unwrap();
        let uid = Uuid::new_v4();
        let item_a = 200_i64;
        let item_b = 201_i64;
        let item_b_v2 = 202_i64;
        let mut tracker_b = ActivePlaybackTracker::new(
            2,
            "s1".into(),
            uid,
            item_b,
            item_b,
            None,
            "DirectPlay".into(),
            t0,
            false,
        );
        // A new Start on a different file must open its own report. A Stop may
        // still identify the same presentation by the logical ItemId alone.
        assert!(!tracker_b.matches_instance(item_b, Some(item_b_v2), Some("ps-b")));
        assert!(tracker_b.matches_instance(item_b, Some(item_b), Some("ps-b")));
        // One-way PlaySessionId binding: None -> Some("ps-b"), subsequent ps-other ignored.
        tracker_b.bind_play_session_id(Some("ps-b"));
        assert_eq!(tracker_b.play_session_id.as_deref(), Some("ps-b"));
        tracker_b.bind_play_session_id(Some("ps-other"));
        assert_eq!(tracker_b.play_session_id.as_deref(), Some("ps-b"));

        assert!(!tracker_b.matches_stop(Some(item_a), Some(item_a), Some("ps-a")));
        assert!(!tracker_b.matches_stop(Some(item_b), Some(item_b), Some("ps-a")));
        assert!(tracker_b.matches_stop(Some(item_b), Some(item_b_v2), Some("ps-b")));
        assert!(tracker_b.matches_stop(None, None, None));

        // Same item with a new distinct play_session_id is a separate instance.
        assert!(!tracker_b.matches_instance(item_b, Some(item_b), Some("ps-b-rewatch")));

        let mut ws = WorkerState::default();
        ws.record_stopped(&tracker_b, t0);
        assert!(ws.is_recently_stopped(
            "s1",
            uid,
            item_b,
            Some("ps-b"),
            t0 + ChronoDuration::seconds(5)
        ));
        assert!(!ws.is_recently_stopped(
            "s1",
            uid,
            item_b,
            Some("ps-b"),
            t0 + ChronoDuration::seconds(40)
        ));
    }

    #[test]
    fn idle_sweep_does_not_change_restart_eligibility() {
        let start = Utc::now();
        let at = |secs| start + ChronoDuration::seconds(secs);
        let key = TrackerKey {
            session_id: "idle".into(),
            user_id: Uuid::new_v4(),
        };
        let mut ws = WorkerState::default();
        let tracker = ActivePlaybackTracker::new(
            1,
            key.session_id.clone(),
            key.user_id,
            101,
            101,
            Some("a".into()),
            "DirectPlay".into(),
            start,
            false,
        );
        ws.active.insert(key.clone(), tracker);
        let restart = |ws: &WorkerState, secs| {
            for ps in [None, Some("a")] {
                assert_eq!(
                    ws.progress_action(&key, Some(101), Some(101), ps, at(secs)),
                    ProgressAction::Begin {
                        logical: 101,
                        physical: 101,
                    }
                );
            }
        };
        restart(&ws, 149);
        assert_eq!(ws.sweep_stale(at(150)).len(), 1);
        assert_eq!(ws.recently_stopped.len(), 2);
        assert!(
            ws.recently_stopped
                .values()
                .all(|entry| entry.stopped_at == start)
        );
        restart(&ws, 151);
    }

    #[test]
    fn transition_time_protects_next_item_even_after_a_long_idle_period() {
        let start = Utc::now();
        let at = |secs| start + ChronoDuration::seconds(secs);
        let key = TrackerKey {
            session_id: "session".into(),
            user_id: Uuid::new_v4(),
        };
        let mut ws = WorkerState::default();
        let mut a = ActivePlaybackTracker::new(
            1,
            key.session_id.clone(),
            key.user_id,
            101,
            101,
            None,
            "DirectPlay".into(),
            start,
            false,
        );
        a.apply_heartbeat(at(20), None, None);
        a.bind_play_session_id(Some("a"));
        assert!(matches!(
            settle_tracker(&a, a.last_seen_at, 15),
            Settlement::Update(ActivityDurationUpdate {
                id: 1,
                play_duration_secs: 20,
                pause_duration_secs: 0,
                ..
            })
        ));
        ws.record_stopped(&a, at(80));
        for id in [None, Some("a")] {
            assert_eq!(
                ws.progress_action(&key, Some(101), Some(101), id, at(81)),
                ProgressAction::Ignore
            );
        }
        assert!(matches!(
            ws.progress_action(&key, Some(101), Some(101), Some("new"), at(81)),
            ProgressAction::Begin { .. }
        ));

        let b = ActivePlaybackTracker::new(
            2,
            key.session_id.clone(),
            key.user_id,
            102,
            102,
            Some("b".into()),
            "DirectPlay".into(),
            at(80),
            false,
        );
        ws.active.insert(key.clone(), b);
        assert_eq!(
            ws.progress_action(&key, Some(101), Some(101), Some("a"), at(81)),
            ProgressAction::Ignore
        );
        assert_eq!(
            ws.progress_action(&key, None, None, Some("b"), at(81)),
            ProgressAction::Continue
        );
    }

    #[test]
    fn coalesced_progress_advances_from_the_first_sample_without_false_staleness() {
        let start = Utc::now();
        let at = |secs| start + ChronoDuration::seconds(secs);
        let key = TrackerKey {
            session_id: "session".into(),
            user_id: Uuid::new_v4(),
        };
        let mut ws = WorkerState::default();
        let mut tracker = ActivePlaybackTracker::new(
            1,
            key.session_id.clone(),
            key.user_id,
            101,
            101,
            Some("a".into()),
            "DirectPlay".into(),
            start,
            false,
        );
        tracker.apply_heartbeat(at(15), None, None);
        assert!(matches!(
            settle_tracker(&tracker, tracker.last_seen_at, 15),
            Settlement::Update(ActivityDurationUpdate {
                id: 1,
                play_duration_secs: 15,
                pause_duration_secs: 0,
                ..
            })
        ));
        ws.active.insert(key.clone(), tracker);
        assert_eq!(
            ws.progress_action(&key, Some(101), Some(101), Some("a"), at(115)),
            ProgressAction::Continue
        );
        let active = ws.active.get_mut(&key).unwrap();
        active.apply_heartbeat(at(220), None, None);
        assert_eq!(active.snapshot_at(active.last_seen_at), (220, 0));
        assert!(matches!(
            ws.progress_action(&key, Some(101), Some(101), Some("a"), at(341)),
            ProgressAction::Begin { .. }
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn unbound_stop_tombstone_blocks_late_bound_progress_and_next_deadline_is_zero_idle() {
        let t0 = Utc.with_ymd_and_hms(2026, 12, 22, 10, 0, 0).unwrap();
        let at = |secs| t0 + ChronoDuration::seconds(secs);
        let now_inst = tokio::time::Instant::now();
        let key = TrackerKey {
            session_id: "sess-unbound".into(),
            user_id: Uuid::new_v4(),
        };
        let mut ws = WorkerState::default();

        // Idle WorkerState has no timer wakeup at all.
        assert_eq!(ws.next_deadline(t0, now_inst), None);

        // Tracker stopped before any PlaySessionId was bound (`was_unbound == true`).
        let unbound = ActivePlaybackTracker::new(
            11,
            key.session_id.clone(),
            key.user_id,
            501,
            501,
            None,
            "DirectPlay".into(),
            t0,
            false,
        );
        ws.record_stopped(&unbound, at(10));

        // Within 30s tombstone window, both omitted and late-arriving explicit PlaySessionId
        // `Progress` reports for the same item are suppressed so no ghost session opens.
        assert_eq!(
            ws.progress_action(&key, Some(501), Some(501), None, at(25)),
            ProgressAction::Ignore
        );
        assert_eq!(
            ws.progress_action(&key, Some(501), Some(501), Some("ps-1"), at(25)),
            ProgressAction::Ignore
        );
        // A different item on the same session is NOT blocked.
        assert_eq!(
            ws.progress_action(&key, Some(502), Some(502), Some("ps-2"), at(25)),
            ProgressAction::Begin {
                logical: 502,
                physical: 502
            }
        );

        // Tombstone schedules exact expiry deadline (+30s + 1ms from stopped_at).
        let tombstone_deadline = ws.next_deadline(at(10), now_inst).unwrap();
        assert_eq!(
            tombstone_deadline,
            now_inst
                + Duration::from_secs(STOPPED_PLAYBACK_TTL_SECS as u64)
                + Duration::from_millis(1)
        );

        // Once tombstone expires, progress with `ps-1` can begin again and idle deadline returns None.
        ws.prune_tombstones(at(41));
        assert_eq!(ws.next_deadline(at(41), now_inst), None);
        assert_eq!(
            ws.progress_action(&key, Some(501), Some(501), Some("ps-1"), at(41)),
            ProgressAction::Begin {
                logical: 501,
                physical: 501
            }
        );

        // Active clean tracker schedules stale deadline (+120s + 1ms); dirty tracker schedules +30s flush.
        let mut active = ActivePlaybackTracker::new(
            12,
            key.session_id.clone(),
            key.user_id,
            501,
            501,
            Some("ps-1".into()),
            "DirectPlay".into(),
            at(50),
            false,
        );
        ws.active.insert(key.clone(), active.clone());
        assert_eq!(
            ws.next_deadline(at(50), now_inst),
            Some(
                now_inst
                    + Duration::from_secs(STALE_PLAYBACK_TIMEOUT_SECS as u64)
                    + Duration::from_millis(1)
            )
        );
        active.apply_heartbeat(at(55), None, None);
        ws.active.insert(key, active);
        assert_eq!(
            ws.next_deadline(at(55), now_inst),
            Some(now_inst + Duration::from_secs(25))
        );
    }
}
