use super::*;

/// Atomically unregisters a WebSocket connection only if it is still the active
/// connection for `session_id`, even when the connection task is aborted.
/// Deliberately does NOT hold a `broadcast::Sender` clone so external eviction
/// from `state.session_cache.ws_connections` immediately closes the session receiver.
pub(crate) struct WsConnectionGuard {
    registry: emby_app::runtime::SessionRegistry,
    session_id: String,
    connection_id: u64,
}

impl WsConnectionGuard {
    pub(crate) fn new(
        registry: emby_app::runtime::SessionRegistry,
        session_id: String,
        connection_id: u64,
    ) -> Self {
        Self {
            registry,
            session_id,
            connection_id,
        }
    }
}

impl Drop for WsConnectionGuard {
    fn drop(&mut self) {
        self.registry
            .unregister_ws_connection(&self.session_id, self.connection_id);
    }
}

impl ApiState {
    pub(crate) fn invalidate_active_sessions_snapshot(&self) {
        // Advance the generation before waking the publisher. A query already
        // in flight can only populate the old generation, never the new one.
        self.session_updates.invalidate();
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
