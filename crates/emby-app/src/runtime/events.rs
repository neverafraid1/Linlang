use super::*;

/// WebSocket 消息，用于向客户端推送事件
#[derive(Debug, Clone, serde::Serialize)]
pub struct WsMessage {
    #[serde(rename = "MessageType")]
    pub message_type: String,
    #[serde(rename = "Data")]
    pub data: serde_json::Value,
    #[serde(rename = "MessageId")]
    pub message_id: String,
}

/// Playback reports use these bounded sinks and the live scrobble observers.
#[derive(Clone)]
pub(crate) struct PlaybackEvents {
    webhook_tx: Option<mpsc::Sender<emby_core::webhook::WebhookEvent>>,
    scrobble_tx: Option<mpsc::Sender<emby_core::scrobble::ScrobbleEvent>>,
    scrobble_active_users: Arc<DashMap<Uuid, crate::scrobble::PlaybackObserver>>,
    playback_reporting_queue: Option<crate::playback_reporting::PlaybackReportingQueue>,
}

#[derive(Clone)]
pub struct LibraryEvents {
    pub(crate) webhook_tx: Option<mpsc::Sender<emby_core::webhook::WebhookEvent>>,
    webhook_has_deleted_subscribers: Arc<std::sync::atomic::AtomicBool>,
    scrobble_tx: Option<mpsc::Sender<emby_core::scrobble::ScrobbleEvent>>,
    scrobble_active_users: Arc<DashMap<Uuid, crate::scrobble::PlaybackObserver>>,
}
impl LibraryEvents {
    pub fn has_any_active_scrobble_users(&self) -> bool {
        self.scrobble_tx.is_some() && !self.scrobble_active_users.is_empty()
    }

    pub fn emit_scrobble(&self, event: emby_core::scrobble::ScrobbleEvent) {
        send_scrobble(
            self.scrobble_tx.as_ref(),
            &self.scrobble_active_users,
            event,
        );
    }

    pub fn emit_scrobble_library_items(&self, library_id: i64, item_ids: Vec<i64>) {
        if item_ids.is_empty()
            || self.scrobble_tx.is_none()
            || self.scrobble_active_users.is_empty()
        {
            return;
        }
        self.emit_scrobble(emby_core::scrobble::ScrobbleEvent::LibraryItemsIdentified {
            library_id,
            item_ids,
        });
    }

    pub fn has_deleted_webhook_subscribers(&self) -> bool {
        self.webhook_tx.is_some()
            && self
                .webhook_has_deleted_subscribers
                .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn emit_webhook(&self, event: emby_core::webhook::WebhookEvent) {
        send_webhook(self.webhook_tx.as_ref(), event);
    }
}
impl AppState {
    pub fn library_events(&self) -> LibraryEvents {
        LibraryEvents {
            webhook_tx: self.webhook_tx.clone(),
            webhook_has_deleted_subscribers: self.webhook_has_deleted_subscribers.clone(),
            scrobble_tx: self.scrobble_tx.clone(),
            scrobble_active_users: self.scrobble_active_users.clone(),
        }
    }

    pub(crate) fn playback_events(&self) -> PlaybackEvents {
        PlaybackEvents {
            webhook_tx: self.webhook_tx.clone(),
            scrobble_tx: self.scrobble_tx.clone(),
            scrobble_active_users: Arc::clone(&self.scrobble_active_users),
            playback_reporting_queue: self.playback_reporting_queue.clone(),
        }
    }

    pub fn with_log_broadcast(mut self, log_broadcast_tx: Arc<broadcast::Sender<String>>) -> Self {
        self.log_broadcast_tx = log_broadcast_tx;
        self
    }

    pub fn with_posterizarr_dispatch(
        mut self,
        tx: mpsc::Sender<emby_core::posterizarr::PosterizarrDispatchEvent>,
    ) -> Self {
        self.posterizarr_dispatch_tx = Some(tx);
        self
    }

    pub fn broadcast_image_change(&self, item_id: i64) {
        self.broadcast_ws(WsMessage {
            message_type: "LibraryChanged".into(),
            data: serde_json::json!({
                "ItemsAdded": [], "ItemsRemoved": [], "ItemsUpdated": [item_id.to_string()],
                "FoldersAddedTo": [], "FoldersRemovedFrom": [], "IsEmpty": false,
            }),
            message_id: uuid::Uuid::new_v4().to_string(),
        });
    }

    pub fn with_webhook_sender(
        mut self,
        webhook_tx: mpsc::Sender<emby_core::webhook::WebhookEvent>,
    ) -> Self {
        self.webhook_tx = Some(webhook_tx);
        self
    }

    pub fn with_scrobble_sender(
        mut self,
        scrobble_tx: mpsc::Sender<emby_core::scrobble::ScrobbleEvent>,
    ) -> Self {
        self.scrobble_tx = Some(scrobble_tx);
        self
    }

    pub fn with_playback_reporting_queue(
        mut self,
        queue: crate::playback_reporting::PlaybackReportingQueue,
    ) -> Self {
        self.playback_reporting_queue = Some(queue);
        self
    }

    pub fn sync_scrobble_active_users(&self, user_ids: impl IntoIterator<Item = Uuid>) {
        let next: std::collections::HashSet<Uuid> = user_ids.into_iter().collect();
        self.scrobble_active_users
            .retain(|uid, _| next.contains(uid));
        for uid in next {
            self.scrobble_active_users.entry(uid).or_default();
        }
    }

    pub fn has_active_scrobble_user(&self, user_id: Uuid) -> bool {
        self.scrobble_tx.is_some() && self.scrobble_active_users.contains_key(&user_id)
    }

    pub fn emit_scrobble(&self, event: emby_core::scrobble::ScrobbleEvent) {
        send_scrobble(
            self.scrobble_tx.as_ref(),
            &self.scrobble_active_users,
            event,
        );
    }

    pub fn has_deleted_webhook_subscribers(&self) -> bool {
        self.webhook_tx.is_some()
            && self
                .webhook_has_deleted_subscribers
                .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn set_deleted_webhook_subscribers(&self, enabled: bool) {
        self.webhook_has_deleted_subscribers
            .store(enabled, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn emit_webhook(&self, event: emby_core::webhook::WebhookEvent) {
        send_webhook(self.webhook_tx.as_ref(), event);
    }

    /// 向所有 WebSocket 客户端广播消息
    pub fn broadcast_ws(&self, msg: WsMessage) {
        if let Ok(json) = serde_json::to_string(&msg) {
            let _ = self.ws_broadcast_tx.send(json);
        }
    }

    /// Broadcast operational events only to administrator WebSockets.
    pub fn broadcast_admin_ws(&self, msg: WsMessage) {
        if let Ok(json) = serde_json::to_string(&msg) {
            let _ = self.ws_admin_broadcast_tx.send(json);
        }
    }
}

impl PlaybackEvents {
    pub(crate) fn emit_playback_reporting(
        &self,
        event: crate::playback_reporting::PlaybackReportingEvent,
    ) {
        if let Some(queue) = self.playback_reporting_queue.as_ref() {
            let _ = queue.enqueue(event);
        }
    }

    pub(crate) fn observe_playback(&self, event: emby_playback::PlaybackEvent<'_>) {
        let notification = self
            .scrobble_active_users
            .get_mut(&event.user_id)
            .and_then(|mut observer| observer.observe(event));
        if let Some(notification) = notification {
            self.emit_scrobble(notification);
        }
    }

    pub(crate) fn has_active_scrobble_user(&self, user_id: Uuid) -> bool {
        self.scrobble_tx.is_some() && self.scrobble_active_users.contains_key(&user_id)
    }

    pub(crate) fn emit_scrobble(&self, event: emby_core::scrobble::ScrobbleEvent) {
        send_scrobble(
            self.scrobble_tx.as_ref(),
            &self.scrobble_active_users,
            event,
        );
    }

    pub(crate) fn emit_webhook(&self, event: emby_core::webhook::WebhookEvent) {
        send_webhook(self.webhook_tx.as_ref(), event);
    }
}

pub(super) fn send_scrobble(
    tx: Option<&mpsc::Sender<emby_core::scrobble::ScrobbleEvent>>,
    observers: &DashMap<Uuid, crate::scrobble::PlaybackObserver>,
    event: emby_core::scrobble::ScrobbleEvent,
) {
    let Some(tx) = tx else {
        return;
    };
    match event.user_id() {
        Some(uid) if !observers.contains_key(&uid) => return,
        None if observers.is_empty() => return,
        _ => {}
    }
    let kind = event.kind_label();
    if let Err(error) = tx.try_send(event) {
        match error {
            mpsc::error::TrySendError::Full(_) => {
                tracing::warn!(event = kind, "Scrobble event queue full; dropping event");
            }
            mpsc::error::TrySendError::Closed(_) => {
                tracing::debug!(
                    event = kind,
                    "Scrobble event channel closed; skipping event"
                );
            }
        }
    }
}

fn send_webhook(
    tx: Option<&mpsc::Sender<emby_core::webhook::WebhookEvent>>,
    event: emby_core::webhook::WebhookEvent,
) {
    let Some(tx) = tx else {
        return;
    };
    let event_id = event.event_id();
    if let Err(error) = tx.try_send(event) {
        match error {
            mpsc::error::TrySendError::Full(_) => {
                tracing::warn!(event = event_id, "Webhook event queue full; dropping event");
            }
            mpsc::error::TrySendError::Closed(_) => {
                tracing::debug!(
                    event = event_id,
                    "Webhook event channel closed; skipping event"
                );
            }
        }
    }
}
