//! Batched lookups shared by session snapshots and playback reporting.
mod control;
pub mod projection;
pub use control::{SessionAction, SessionActor, additional_users_contains};
use dashmap::DashMap;
use emby_core::concurrency::KeyedAsyncLocks;
use serde_json::{Map, Value};
use std::sync::{Arc, Mutex as StdMutex};
use tokio::sync::{Mutex, broadcast, watch};
const SESSION_CAPABILITY_CACHE_LIMIT: usize = 4096;
use emby_db::{DbResult, PgPool};
use emby_dto::base_item::BaseItemDto;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

pub struct SessionDetails {
    pub user_names: HashMap<Uuid, String>,
    pub now_playing_items: HashMap<i64, BaseItemDto>,
    pub device_internal_ids: HashMap<String, i64>,
}
pub(crate) async fn load_now_playing_items(
    pool: &PgPool,
    rows: &[emby_db::models::SessionRow],
    viewer: Option<(&emby_catalog::AuthorizationCache, Uuid)>,
    server_id: &str,
) -> DbResult<HashMap<i64, BaseItemDto>> {
    let item_ids: Vec<i64> = rows
        .iter()
        .filter_map(|row| row.now_playing_item_id)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    if let Some((authorization, user_id)) = viewer {
        let access = emby_catalog::access::AccessService {
            db: pool,
            authorization,
        };
        return emby_catalog::access::visible_item_dtos(access, user_id, &item_ids, server_id)
            .await;
    }
    if item_ids.is_empty() {
        return Ok(HashMap::new());
    }
    Ok(emby_db::repo::items::get_by_ids(pool, &item_ids)
        .await?
        .into_iter()
        .map(|item| {
            (
                item.id,
                emby_catalog::item_dto::row_to_dto_with_server_id(item, Some(server_id)),
            )
        })
        .collect())
}

impl SessionDetails {
    pub(super) async fn load(
        pool: &PgPool,
        rows: &[emby_db::models::SessionRow],
        viewer: Option<(&emby_catalog::AuthorizationCache, Uuid)>,
        server_id: &str,
    ) -> DbResult<Self> {
        let user_ids = rows
            .iter()
            .flat_map(|row| {
                row.user_id
                    .into_iter()
                    .chain(additional_user_ids(&row.capabilities))
            })
            .collect::<HashSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let user_names = emby_db::repo::users::get_names_by_ids(pool, &user_ids)
            .await?
            .into_iter()
            .collect::<HashMap<_, _>>();

        let now_playing_items = load_now_playing_items(pool, rows, viewer, server_id).await?;

        let device_ids: Vec<String> = rows
            .iter()
            .map(|row| row.device_id.as_str())
            .collect::<HashSet<&str>>()
            .into_iter()
            .map(str::to_owned)
            .collect();
        let device_internal_ids =
            emby_db::repo::devices::internal_ids_by_reported_ids(pool, &device_ids).await?;

        Ok(Self {
            user_names,
            now_playing_items,
            device_internal_ids,
        })
    }
}

pub const SESSION_STATE_KEY: &str = "LinlangSessionState";
pub const PLAYBACK_ACTIVITY_AT_MS_KEY: &str = emby_db::repo::sessions::PLAYBACK_ACTIVITY_AT_MS_KEY;
pub const PLAYBACK_ACTIVITY_TOUCH_INTERVAL: Duration = Duration::from_secs(30);
pub const PLAY_QUEUE_STATE_KEY: &str = "PlayQueue";
pub const ADDITIONAL_USERS_STATE_KEY: &str = "AdditionalUsers";
pub const PLAYER_STATE_KEY: &str = "PlayerState";
pub const CURRENT_PLAYLIST_ITEM_ID_KEY: &str = "CurrentPlaylistItemId";
pub const MAX_PLAY_QUEUE_ITEMS: usize = 2_000;
pub const MAX_PLAY_QUEUE_ID_LEN: usize = 128;

pub fn stable_numeric_id(value: &str) -> i64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    value.hash(&mut h);
    (h.finish() & 0x7fff_ffff) as i64
}

pub fn session_state_object(capabilities: &Value) -> Option<&Map<String, Value>> {
    capabilities
        .get(SESSION_STATE_KEY)
        .and_then(Value::as_object)
}

fn additional_user_id(user: &Value) -> Option<Uuid> {
    Uuid::parse_str(user.get("UserId")?.as_str()?).ok()
}

pub(crate) fn additional_user_ids(capabilities: &Value) -> impl Iterator<Item = Uuid> + '_ {
    session_state_object(capabilities)
        .and_then(|state| state.get(ADDITIONAL_USERS_STATE_KEY))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(additional_user_id)
}

/// One publisher per server, independent of unrelated administrator events.
/// A capacity of one keeps only the latest complete list for slow subscribers.
pub struct SessionUpdates {
    active_session_snapshot: StdMutex<ActiveSessionSnapshot>,
    /// Serializes updates to a session's capability JSON. Playback reports
    /// carry a partial player state, so concurrent read-modify-write updates
    /// must not discard queue or remote-control fields.
    session_runtime_locks: Arc<KeyedAsyncLocks<String>>,
    /// A session's capabilities change rarely, while playback clients can
    /// repeat identical state on every heartbeat. Keep the current JSON in
    /// a sharded map so concurrent sessions do not serialize on one mutex.
    session_capabilities: Arc<DashMap<String, Arc<Value>>>,
    playback_activity_persisted: Arc<DashMap<String, Instant>>,
    changes: watch::Sender<u64>,
    pub messages: broadcast::Sender<String>,
    running: StdMutex<bool>,
}

impl Default for SessionUpdates {
    fn default() -> Self {
        Self {
            active_session_snapshot: StdMutex::default(),
            session_runtime_locks: Arc::default(),
            session_capabilities: Arc::default(),
            playback_activity_persisted: Arc::default(),
            changes: watch::channel(0).0,
            messages: broadcast::channel(1).0,
            running: StdMutex::new(false),
        }
    }
}

impl SessionUpdates {
    fn snapshot_slot(&self) -> Arc<tokio::sync::OnceCell<SnapshotRows>> {
        let mut slot = self
            .active_session_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let generation = self.generation();
        if !slot.is_current(generation) {
            *slot = ActiveSessionSnapshot {
                generation,
                ..Default::default()
            };
        }
        slot.rows.clone()
    }

    // An invalidation replaces the slot. An older read can finish without
    // blocking the new generation or publishing stale rows into it.
    pub(crate) async fn snapshot(
        &self,
        db: &PgPool,
    ) -> DbResult<Arc<[emby_db::models::SessionRow]>> {
        let slot = self.snapshot_slot();
        let snapshot = slot
            .get_or_try_init(|| async {
                let sessions = emby_db::repo::sessions::get_active(db).await?;
                DbResult::Ok(SnapshotRows {
                    sessions: Arc::from(sessions),
                    refreshed_at: Instant::now(),
                })
            })
            .await?;
        Ok(Arc::clone(&snapshot.sessions))
    }

    pub fn generation(&self) -> u64 {
        *self.changes.borrow()
    }
    pub(crate) fn session_runtime_lock(&self, session_id: &str) -> Arc<Mutex<()>> {
        self.session_runtime_locks.lock_for(session_id.to_string())
    }

    pub(crate) fn cached_session_capabilities(&self, session_id: &str) -> Option<Arc<Value>> {
        self.session_capabilities
            .get(session_id)
            .map(|entry| entry.value().clone())
    }

    pub(crate) fn cache_session_capabilities(&self, session_id: &str, capabilities: Arc<Value>) {
        // Session rows are retained for history, but this is only a hot
        // playback cache. Bound it so a long-running server does not retain
        // capability JSON for every historical device indefinitely.
        if !self.session_capabilities.contains_key(session_id)
            && self.session_capabilities.len() >= SESSION_CAPABILITY_CACHE_LIMIT
        {
            self.clear_session_capabilities();
        }
        self.session_capabilities
            .insert(session_id.to_string(), capabilities);
    }

    fn playback_touch_due(&self, session_id: &str, force: bool, now: Instant) -> bool {
        force
            || self
                .playback_activity_persisted
                .get(session_id)
                .is_none_or(|last| {
                    now.saturating_duration_since(*last) >= PLAYBACK_ACTIVITY_TOUCH_INTERVAL
                })
    }

    fn mark_playback_touch(&self, session_id: &str, now: Instant) {
        if !self.playback_activity_persisted.contains_key(session_id)
            && self.playback_activity_persisted.len() >= SESSION_CAPABILITY_CACHE_LIMIT
        {
            self.playback_activity_persisted.clear();
        }
        self.playback_activity_persisted
            .insert(session_id.to_owned(), now);
    }

    // Under the per-session runtime lock, keep later full player writes from
    // restoring the old timestamp. Never resurrect a concurrently evicted entry.
    fn sync_playback_activity(&self, session_id: &str, at_ms: i64, updated: bool) {
        let Some(mut cached) = self.session_capabilities.get_mut(session_id) else {
            return;
        };
        let state = session_state_object(&cached);
        let playing = state.is_some_and(|state| {
            state.contains_key(PLAYER_STATE_KEY) || state.contains_key(PLAY_QUEUE_STATE_KEY)
        });
        if !updated && !playing {
            return;
        }
        if state
            .and_then(|state| state.get(PLAYBACK_ACTIVITY_AT_MS_KEY))
            .and_then(Value::as_i64)
            .is_some_and(|last| last >= at_ms)
        {
            return;
        }
        let caps = ensure_json_object(Arc::make_mut(cached.value_mut()));
        let state = ensure_json_object(caps.entry(SESSION_STATE_KEY).or_insert(Value::Null));
        state.insert(PLAYBACK_ACTIVITY_AT_MS_KEY.into(), Value::from(at_ms));
    }

    pub fn evict_session_capabilities(&self, session_id: &str) {
        self.session_capabilities.remove(session_id);
        self.playback_activity_persisted.remove(session_id);
    }

    pub fn evict_sessions_capabilities(&self, session_ids: &[String]) {
        for session_id in session_ids {
            self.evict_session_capabilities(session_id);
        }
    }

    pub fn clear_session_capabilities(&self) {
        self.session_capabilities.clear();
        self.playback_activity_persisted.clear();
    }

    pub fn invalidate(&self) {
        self.changes.send_modify(|generation| {
            *generation = generation.wrapping_add(1);
        });
    }

    /// Serialize startup and retirement to avoid losing a subscriber while
    /// the last worker is exiting. Only the first subscriber starts a worker.
    pub fn subscribe(&self) -> (broadcast::Receiver<String>, Option<watch::Receiver<u64>>) {
        let mut running = self.running.lock().unwrap_or_else(|e| e.into_inner());
        let receiver = self.messages.subscribe();
        if *running {
            self.changes.send_modify(|_| {}); // Request an initial snapshot.
            (receiver, None)
        } else {
            *running = true;
            (receiver, Some(self.changes.subscribe()))
        }
    }

    pub fn retire_if_idle(&self) -> bool {
        let mut running = self.running.lock().unwrap_or_else(|e| e.into_inner());
        if self.messages.receiver_count() != 0 {
            return false;
        }
        *running = false;
        true
    }

    pub(crate) fn retire_on_shutdown(&self) {
        *self.running.lock().unwrap_or_else(|e| e.into_inner()) = false;
    }
}

pub(crate) fn session_state_object_mut(
    capabilities: &mut Value,
) -> crate::AppResult<&mut Map<String, Value>> {
    let state = capabilities
        .as_object_mut()
        .ok_or_else(|| crate::AppError::InternalError("Invalid session capabilities".into()))?
        .entry(SESSION_STATE_KEY)
        .or_insert_with(|| serde_json::json!({}));
    state
        .as_object_mut()
        .ok_or_else(|| crate::AppError::InternalError("Invalid stored session state".into()))
}

use emby_catalog::presentation::ensure_json_object;
use serde_json::json;
use std::time::{Duration, Instant};
const ACTIVE_SESSION_SNAPSHOT_TTL: Duration = Duration::from_secs(5);
#[derive(Default)]
struct ActiveSessionSnapshot {
    generation: u64,
    rows: Arc<tokio::sync::OnceCell<SnapshotRows>>,
}
struct SnapshotRows {
    refreshed_at: Instant,
    sessions: Arc<[emby_db::models::SessionRow]>,
}

impl ActiveSessionSnapshot {
    fn is_current(&self, generation: u64) -> bool {
        self.generation == generation
            && self
                .rows
                .get()
                .is_none_or(|rows| rows.refreshed_at.elapsed() < ACTIVE_SESSION_SNAPSHOT_TTL)
    }
}

pub fn default_session_player_state() -> Value {
    json!({
        "CanSeek": false,
        "IsPaused": false,
        "IsMuted": false,
        "RepeatMode": "RepeatNone",
        "SleepTimerMode": "None",
        "SubtitleOffset": 0,
        "Shuffle": false,
        "PlaybackRate": 1,
    })
}

pub fn session_player_state(row: &emby_db::models::SessionRow) -> Value {
    let mut player_state = default_session_player_state();
    if let Some(stored) = session_state_object(&row.capabilities)
        .and_then(|state| state.get(PLAYER_STATE_KEY))
        .and_then(Value::as_object)
    {
        ensure_json_object(&mut player_state).extend(stored.clone());
    }
    if let Some(position_ticks) = row.now_playing_position_ticks {
        ensure_json_object(&mut player_state).insert("PositionTicks".into(), json!(position_ticks));
    }
    player_state
}
#[cfg(test)]
mod snapshot_tests {
    use super::*;

    #[test]
    fn playback_throttle_honors_interval_force_and_evictions() {
        let updates = SessionUpdates::default();
        let now = Instant::now();
        for id in ["one", "two", "three"] {
            assert!(updates.playback_touch_due(id, false, now));
            updates.mark_playback_touch(id, now);
            assert!(!updates.playback_touch_due(id, false, now + Duration::from_secs(29)));
            assert!(updates.playback_touch_due(id, false, now + Duration::from_secs(30)));
            assert!(updates.playback_touch_due(id, true, now));
        }
        updates.evict_session_capabilities("one");
        updates.evict_sessions_capabilities(&["two".into()]);
        assert!(updates.playback_touch_due("one", false, now));
        assert!(updates.playback_touch_due("two", false, now));
        assert!(!updates.playback_touch_due("three", false, now));
        updates.clear_session_capabilities();
        assert!(updates.playback_activity_persisted.is_empty());
    }

    #[test]
    fn cached_heartbeat_advances_without_replacing_other_state_or_reviving_evictions()
    -> anyhow::Result<()> {
        let updates = SessionUpdates::default();
        let before = Arc::new(
            json!({"SupportsMediaControl":true, "LinlangSessionState":{"PlayerState":{"IsPaused":true}}}),
        );
        updates.cache_session_capabilities("s", before.clone());
        updates.sync_playback_activity("s", 100, true);
        let after = updates
            .cached_session_capabilities("s")
            .ok_or_else(|| anyhow::anyhow!("cache missing"))?;
        assert!(!Arc::ptr_eq(&before, &after));
        assert_eq!(after["SupportsMediaControl"], true);
        assert_eq!(after[SESSION_STATE_KEY][PLAYER_STATE_KEY]["IsPaused"], true);
        assert_eq!(after[SESSION_STATE_KEY][PLAYBACK_ACTIVITY_AT_MS_KEY], 100);
        updates.sync_playback_activity("s", 50, false);
        let same = updates
            .cached_session_capabilities("s")
            .ok_or_else(|| anyhow::anyhow!("cache missing"))?;
        assert!(Arc::ptr_eq(&after, &same));
        updates.sync_playback_activity("s", 150, false);
        let latest = updates
            .cached_session_capabilities("s")
            .ok_or_else(|| anyhow::anyhow!("cache missing"))?;
        assert_eq!(latest[SESSION_STATE_KEY][PLAYBACK_ACTIVITY_AT_MS_KEY], 150);
        updates.evict_session_capabilities("s");
        updates.sync_playback_activity("s", 200, true);
        assert!(updates.cached_session_capabilities("s").is_none());
        Ok(())
    }

    #[tokio::test]
    async fn recent_progress_skips_the_database_but_start_and_post_stop_do_not()
    -> crate::AppResult<()> {
        let factory = crate::runtime::tests::test_state();
        factory.db.close().await;
        let updates = Arc::new(SessionUpdates::default());
        let sessions = factory.sessions(updates.clone());
        updates.mark_playback_touch("s", Instant::now());
        let at = chrono::Utc::now();
        sessions.record_playback_activity("", at, true).await?;
        sessions.record_playback_activity("s", at, false).await?;
        assert!(
            sessions
                .record_playback_activity("s", at, true)
                .await
                .is_err()
        );
        sessions.clear_playback_activity_throttle("s");
        assert!(
            sessions
                .record_playback_activity("s", at, false)
                .await
                .is_err()
        );
        assert!(updates.playback_activity_persisted.is_empty());
        Ok(())
    }

    #[test]
    fn session_events_coalesce_and_only_one_publisher_owns_refreshes()
    -> Result<(), Box<dyn std::error::Error>> {
        let updates = super::SessionUpdates::default();
        updates.invalidate();
        let (first, worker) = updates.subscribe();
        let mut changes = worker.ok_or("expected publisher")?;
        let snapshot = updates.snapshot_slot();
        assert!(std::sync::Arc::ptr_eq(&snapshot, &updates.snapshot_slot()));
        let (second, duplicate) = updates.subscribe();
        assert!(duplicate.is_none());
        for _ in 0..100 {
            updates.invalidate();
        }
        assert!(changes.has_changed()?);
        let next = updates.snapshot_slot();
        assert!(!std::sync::Arc::ptr_eq(&snapshot, &next));
        assert!(
            snapshot
                .set(super::SnapshotRows {
                    sessions: Arc::from([]),
                    refreshed_at: std::time::Instant::now()
                })
                .is_ok()
        );
        assert!(next.get().is_none());
        assert_eq!(*changes.borrow_and_update(), 101);
        assert!(!changes.has_changed()?);
        drop(first);
        assert!(!updates.retire_if_idle());
        drop(second);
        assert!(updates.retire_if_idle());
        assert!(updates.subscribe().1.is_some());
        Ok(())
    }

    #[test]
    fn evicting_session_capabilities_removes_stale_cached_state() {
        let updates = super::SessionUpdates::default();
        updates.cache_session_capabilities(
            "sess-a",
            std::sync::Arc::new(serde_json::json!({"SupportsMediaControl": true})),
        );
        updates.cache_session_capabilities(
            "sess-b",
            std::sync::Arc::new(serde_json::json!({"SupportsMediaControl": false})),
        );
        updates.cache_session_capabilities(
            "sess-c",
            std::sync::Arc::new(serde_json::json!({"SupportsSync": true})),
        );

        updates.evict_session_capabilities("sess-a");
        assert!(updates.cached_session_capabilities("sess-a").is_none());
        assert!(updates.cached_session_capabilities("sess-b").is_some());
        assert!(updates.cached_session_capabilities("sess-c").is_some());

        updates.evict_sessions_capabilities(&["sess-b".to_string()]);
        assert!(updates.cached_session_capabilities("sess-b").is_none());
        assert!(updates.cached_session_capabilities("sess-c").is_some());

        updates.clear_session_capabilities();
        assert!(updates.cached_session_capabilities("sess-c").is_none());
    }
}
