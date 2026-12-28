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
