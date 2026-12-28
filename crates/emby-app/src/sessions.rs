//! Batched lookups shared by session snapshots and playback reporting.
mod control;
pub use control::{SessionAction, SessionActor, additional_users_contains};
use dashmap::DashMap;
use emby_core::concurrency::KeyedAsyncLocks;
use serde_json::{Map, Value};
use std::sync::{Arc, Mutex as StdMutex};
use tokio::sync::{Mutex, broadcast, watch};
const SESSION_CAPABILITY_CACHE_LIMIT: usize = 4096;
use emby_db::{DbResult, PgPool};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

pub struct SessionDetails {
    pub user_names: HashMap<Uuid, String>,
    pub now_playing_items: HashMap<i64, emby_db::models::MediaItemRow>,
    pub device_internal_ids: HashMap<String, i64>,
}
pub async fn load_now_playing_items(
    pool: &PgPool,
    rows: &[emby_db::models::SessionRow],
) -> DbResult<HashMap<i64, emby_db::models::MediaItemRow>> {
    let item_ids: Vec<i64> = rows
        .iter()
        .filter_map(|row| row.now_playing_item_id)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    if item_ids.is_empty() {
        return Ok(HashMap::new());
    }
    Ok(emby_db::repo::items::get_by_ids(pool, &item_ids)
        .await?
        .into_iter()
        .map(|item| (item.id, item))
        .collect())
}

impl SessionDetails {
    pub async fn load(pool: &PgPool, rows: &[emby_db::models::SessionRow]) -> DbResult<Self> {
        let user_ids: Vec<Uuid> = rows.iter().filter_map(|row| row.user_id).collect();
        let user_names = emby_db::repo::users::get_names_by_ids(pool, &user_ids)
            .await?
            .into_iter()
            .collect::<HashMap<_, _>>();

        let now_playing_items = load_now_playing_items(pool, rows).await?;

        let device_ids: Vec<String> = rows
            .iter()
            .map(|row| row.device_id.clone())
            .collect::<HashSet<_>>()
            .into_iter()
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
pub const PLAY_QUEUE_STATE_KEY: &str = "PlayQueue";
pub const ADDITIONAL_USERS_STATE_KEY: &str = "AdditionalUsers";
pub const PLAYER_STATE_KEY: &str = "PlayerState";
pub const CURRENT_PLAYLIST_ITEM_ID_KEY: &str = "CurrentPlaylistItemId";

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

pub fn additional_users_from_capabilities(capabilities: &Value) -> Vec<Value> {
    session_state_object(capabilities)
        .and_then(|state| state.get(ADDITIONAL_USERS_STATE_KEY))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

/// One publisher per server, independent of unrelated administrator events.
/// A capacity of one keeps only the latest complete list for slow subscribers.
pub struct SessionUpdates {
    /// Serializes updates to a session's capability JSON. Playback reports
    /// carry a partial player state, so concurrent read-modify-write updates
    /// must not discard queue or remote-control fields.
    session_runtime_locks: Arc<KeyedAsyncLocks<String>>,
    /// A session's capabilities change rarely, while playback clients can
    /// repeat identical state on every heartbeat. Keep the current JSON in
    /// a sharded map so concurrent sessions do not serialize on one mutex.
    session_capabilities: Arc<DashMap<String, Arc<Value>>>,
    changes: watch::Sender<u64>,
    pub messages: broadcast::Sender<String>,
    running: StdMutex<bool>,
}

impl Default for SessionUpdates {
    fn default() -> Self {
        Self {
            session_runtime_locks: Arc::default(),
            session_capabilities: Arc::default(),
            changes: watch::channel(0).0,
            messages: broadcast::channel(1).0,
            running: StdMutex::new(false),
        }
    }
}

impl SessionUpdates {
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
            self.session_capabilities.clear();
        }
        self.session_capabilities
            .insert(session_id.to_string(), capabilities);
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
