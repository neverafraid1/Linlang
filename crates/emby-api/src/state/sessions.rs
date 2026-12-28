use super::*;

/// One publisher per server, independent of unrelated administrator events.
/// A capacity of one keeps only the latest complete list for slow subscribers.
pub(crate) struct SessionUpdates {
    changes: watch::Sender<u64>,
    pub(crate) messages: broadcast::Sender<String>,
    running: StdMutex<bool>,
}

impl Default for SessionUpdates {
    fn default() -> Self {
        Self {
            changes: watch::channel(0).0,
            messages: broadcast::channel(1).0,
            running: StdMutex::new(false),
        }
    }
}

impl SessionUpdates {
    pub(super) fn invalidate(&self) {
        self.changes.send_modify(|generation| {
            *generation = generation.wrapping_add(1);
        });
    }

    /// Serialize startup and retirement to avoid losing a subscriber while
    /// the last worker is exiting. Only the first subscriber starts a worker.
    pub(crate) fn subscribe(&self) -> (broadcast::Receiver<String>, Option<watch::Receiver<u64>>) {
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

    pub(crate) fn retire_if_idle(&self) -> bool {
        let mut running = self.running.lock().unwrap_or_else(|e| e.into_inner());
        if self.messages.receiver_count() != 0 {
            return false;
        }
        *running = false;
        true
    }
}

#[derive(Default)]
pub(super) struct ActiveSessionSnapshot {
    pub(super) generation: u64,
    pub(super) refreshed_at: Option<Instant>,
    pub(super) sessions: Vec<emby_db::models::SessionRow>,
}

impl ActiveSessionSnapshot {
    pub(super) fn is_current(&self, generation: u64) -> bool {
        self.generation == generation
            && self
                .refreshed_at
                .is_some_and(|at| at.elapsed() < ACTIVE_SESSION_SNAPSHOT_TTL)
    }
}

/// Atomically unregisters a WebSocket connection only if it is still the active
/// connection for `session_id`, even when the connection task is aborted.
/// Deliberately does NOT hold a `broadcast::Sender` clone so external eviction
/// from `state.session_cache.ws_connections` immediately closes the session receiver.
pub(crate) struct WsConnectionGuard {
    state: ApiState,
    session_id: String,
    connection_id: u64,
}

impl WsConnectionGuard {
    pub(crate) fn new(state: ApiState, session_id: String, connection_id: u64) -> Self {
        Self {
            state,
            session_id,
            connection_id,
        }
    }
}

impl Drop for WsConnectionGuard {
    fn drop(&mut self) {
        self.state
            .session_cache
            .unregister_ws_connection(&self.session_id, self.connection_id);
    }
}

impl ApiState {
    pub(crate) fn invalidate_active_sessions_snapshot(&self) {
        // Advance the generation before waking the publisher. A query already
        // in flight can only populate the old generation, never the new one.
        self.session_updates.invalidate();
    }

    pub async fn active_sessions_snapshot(&self) -> ApiResult<Vec<emby_db::models::SessionRow>> {
        let mut snapshot = self.active_session_snapshot.lock().await;
        let generation = *self.session_updates.changes.borrow();
        if snapshot.is_current(generation) {
            return Ok(snapshot.sessions.clone());
        }

        let sessions = emby_db::repo::sessions::get_active(&self.db).await?;
        snapshot.sessions = sessions.clone();
        snapshot.generation = generation;
        snapshot.refreshed_at = Some(Instant::now());
        Ok(sessions)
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

    /// Returns `true` when any FFmpeg transcode task or non-stale tracked
    /// playback session is currently active in memory.
    pub fn has_active_playback(&self) -> bool {
        self.has_active_playback_at(Instant::now())
    }

    pub(super) fn has_active_playback_at(&self, now: Instant) -> bool {
        !self.transcode_manager.active_tasks.is_empty() || self.playback.has_active_playback_at(now)
    }
}
