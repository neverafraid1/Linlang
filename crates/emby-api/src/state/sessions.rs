use super::*;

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
        let generation = self.session_updates.generation();
        if snapshot.is_current(generation) {
            return Ok(snapshot.sessions.clone());
        }

        let sessions = emby_db::repo::sessions::get_active(&self.db).await?;
        snapshot.sessions = sessions.clone();
        snapshot.generation = generation;
        snapshot.refreshed_at = Some(Instant::now());
        Ok(sessions)
    }

    /// Returns `true` when any FFmpeg transcode task or non-stale tracked
    /// playback session is currently active in memory.
    pub fn playback_activity(&self) -> impl Fn() -> bool + Send + 'static + use<> {
        let tasks = self.transcode_manager.active_tasks.clone();
        let playback = self.playback.clone();
        move || !tasks.is_empty() || playback.has_active_playback_at(Instant::now())
    }

    #[cfg(test)]
    pub(super) fn has_active_playback_at(&self, now: Instant) -> bool {
        !self.transcode_manager.active_tasks.is_empty() || self.playback.has_active_playback_at(now)
    }
}
