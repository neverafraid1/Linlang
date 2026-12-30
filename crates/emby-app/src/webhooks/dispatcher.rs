//! Webhook configuration cache, URL/header security validation, GroupItems
//! batching, per-endpoint FIFO ordered HTTP delivery, retries, and ring log.

use crate::error::{AppResult, transient_http_status, transient_http_transport};
use crate::runtime::{LibraryEvents, RuntimeConfigStore};
use chrono::{DateTime, Utc};
use emby_core::webhook::{
    DeletedItemSummary, ItemUserDataWebhookKind, PlaybackWebhookKind, TaskWebhookKind,
    UserWebhookKind, WebhookEvent,
};
use emby_db::models::{MediaItemRow, UserNotificationRow};
pub use emby_dto::admin::{WebhookDeliveryRecord, WebhookTestResult};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::{RwLock, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::http_client::ProxyHttpClientCache;
use crate::webhooks::catalog::{DEFAULT_SERVER_NAME, NOTIFIER_KEY};
use crate::webhooks::payload::{
    NotificationPlaybackInfo, NotificationSessionInfo, NotificationUserDto, WebhookPayload,
    build_deleted_item_value, build_test_payload, item_dto_to_webhook_value,
    sanitize_item_for_webhook,
};
use emby_catalog::item_dto::row_to_dto_with_server_id;

const DELIVERY_LOG_CAPACITY: usize = 50;
const MAX_CONCURRENT_DELIVERIES: usize = 4;
const MAX_PER_ENDPOINT_QUEUE: usize = 256;
const HTTP_TIMEOUT: Duration = Duration::from_secs(15);
const RETRY_DELAYS: [Duration; 2] = [Duration::from_millis(500), Duration::from_secs(2)];
const GROUP_ITEMS_DEBOUNCE: Duration = Duration::from_secs(5);
const AUTH_FAILURE_RATE_LIMIT: Duration = Duration::from_secs(30);
const MAX_AUTH_FAILURE_TRACKED_KEYS: usize = 1024;

const FORBIDDEN_CUSTOM_HEADERS: &[&str] = &[
    "host",
    "content-length",
    "transfer-encoding",
    "content-type",
    "connection",
    "keep-alive",
    "te",
    "trailer",
    "upgrade",
    "proxy-authorization",
];

#[derive(Debug, Clone)]
pub struct WebhookConfig {
    pub id: Uuid,
    pub updated_at: DateTime<Utc>,
    pub friendly_name: String,
    pub enabled: bool,
    pub user_id: Option<Uuid>,
    pub user_ids: HashSet<Uuid>,
    pub device_ids: HashSet<String>,
    pub library_ids: HashSet<i64>,
    pub event_ids: HashSet<String>,
    pub is_self_notification: bool,
    pub group_items: bool,
    pub url: String,
    pub enable_multipart_form_data: bool,
    pub custom_headers: HashMap<String, String>,
}

fn event_filter_dimensions(event_id: &str) -> (bool, bool) {
    let lower = event_id.to_ascii_lowercase();
    let user_scoped =
        lower.starts_with("playback.") || lower.starts_with("item.") || lower.starts_with("user.");
    let device_scoped = lower.starts_with("playback.")
        || lower.starts_with("item.")
        || matches!(
            lower.as_str(),
            "user.authenticated" | "user.authenticationfailed"
        );
    (user_scoped, device_scoped)
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct StoredOptions {
    #[serde(alias = "url")]
    url: String,
    #[serde(alias = "enableMultipartFormData", default = "default_multipart")]
    enable_multipart_form_data: Value,
}

fn default_multipart() -> Value {
    Value::Bool(true)
}

impl WebhookConfig {
    /// Validate one complete persisted endpoint before displaying it, copying
    /// secrets on an edit, or publishing it to the delivery workers.
    pub fn from_row(row: &UserNotificationRow) -> AppResult<Self> {
        let invalid =
            || crate::AppError::InternalError(format!("Invalid stored webhook {}", row.id));
        if !row.options.is_object() {
            return Err(invalid());
        }
        let options: StoredOptions =
            serde_json::from_value(row.options.clone()).map_err(|_| invalid())?;
        let url = options.url;
        if row.notifier_key != NOTIFIER_KEY
            || url.trim() != url
            || validate_webhook_url(&url).is_err()
            || row
                .device_ids
                .iter()
                .chain(&row.event_ids)
                .any(|v| v.trim().is_empty())
        {
            return Err(invalid());
        }
        let enable_multipart_form_data = match options.enable_multipart_form_data {
            Value::Bool(value) => value,
            Value::String(value) if value.eq_ignore_ascii_case("false") => false,
            Value::String(value) if value.eq_ignore_ascii_case("true") => true,
            _ => return Err(invalid()),
        };
        let custom_headers: HashMap<String, String> =
            serde_json::from_value(row.custom_headers.clone()).map_err(|_| invalid())?;
        if validate_custom_headers(&custom_headers).map_err(|_| invalid())? != custom_headers {
            return Err(invalid());
        }

        Ok(Self {
            id: row.id,
            updated_at: row.updated_at,
            friendly_name: row.friendly_name.clone(),
            enabled: row.enabled,
            user_id: row.user_id,
            user_ids: row.user_ids.iter().copied().collect(),
            device_ids: row
                .device_ids
                .iter()
                .map(|d| d.trim().to_ascii_lowercase())
                .collect(),
            library_ids: row.library_ids.iter().copied().collect(),
            event_ids: row
                .event_ids
                .iter()
                .map(|e| e.trim().to_ascii_lowercase())
                .collect(),
            is_self_notification: row.is_self_notification,
            group_items: row.group_items,
            url,
            enable_multipart_form_data,
            custom_headers,
        })
    }

    pub fn matches_event(
        &self,
        event_id: &str,
        user_id: Option<Uuid>,
        library_id: Option<i64>,
        device_id: Option<&str>,
    ) -> bool {
        if !self.enabled {
            return false;
        }
        if !self.event_ids.contains(&event_id.to_ascii_lowercase()) {
            return false;
        }
        let (user_scoped, device_scoped) = event_filter_dimensions(event_id);
        if user_scoped || user_id.is_some() {
            if self.is_self_notification {
                if user_id.is_none() || self.user_id != user_id {
                    return false;
                }
            } else if !self.user_ids.is_empty()
                && !user_id.is_some_and(|ev_user_id| self.user_ids.contains(&ev_user_id))
            {
                return false;
            }
        }
        if library_id.is_some_and(|id| !self.matches_library(id)) {
            return false;
        }
        let normalized_device = device_id
            .map(str::trim)
            .filter(|d| !d.is_empty())
            .map(str::to_ascii_lowercase);
        let device_blocked = (device_scoped || normalized_device.is_some())
            && !self.device_ids.is_empty()
            && !normalized_device
                .as_deref()
                .is_some_and(|ev_device| self.device_ids.contains(ev_device));
        !device_blocked
    }

    fn matches_library(&self, library_id: i64) -> bool {
        self.library_ids.is_empty() || self.library_ids.contains(&library_id)
    }
}

#[derive(Default)]
struct ConfigSnapshot {
    // Only orders concurrent cache publications. Deliveries use each row's updated_at.
    generation: u64,
    endpoints: HashMap<Uuid, Arc<WebhookConfig>>,
}

impl ConfigSnapshot {
    fn subscribers(&self, event: &WebhookEvent) -> Vec<Arc<WebhookConfig>> {
        let (user_id, library_id, device_id) = match event {
            WebhookEvent::LibraryNew { library_id, .. }
            | WebhookEvent::LibraryDeleted { library_id, .. } => (None, Some(*library_id), None),
            WebhookEvent::Playback {
                user_id,
                library_id,
                device_id,
                ..
            } => (*user_id, *library_id, Some(device_id.as_str())),
            WebhookEvent::ItemUserData {
                user_id,
                library_id,
                device_id,
                ..
            } => (Some(*user_id), *library_id, Some(device_id.as_str())),
            WebhookEvent::User {
                user_id, device_id, ..
            } => (*user_id, None, device_id.as_deref()),
            WebhookEvent::ScheduledTask { .. }
            | WebhookEvent::AdminNotification { .. }
            | WebhookEvent::SystemStartup => (None, None, None),
        };
        let event_id = event.event_id();
        self.endpoints
            .values()
            .filter(|cfg| cfg.matches_event(event_id, user_id, library_id, device_id))
            .cloned()
            .collect()
    }

    fn live(&self, id: Uuid, updated_at: DateTime<Utc>) -> Option<&Arc<WebhookConfig>> {
        self.endpoints
            .get(&id)
            .filter(|cfg| cfg.updated_at == updated_at)
    }
}

pub struct WebhookService {
    pub(super) jobs: crate::runtime::JobRuntime,
    pub(super) db: emby_db::PgPool,
    runtime_config: Arc<RuntimeConfigStore>,
    server_id: String,
    events: LibraryEvents,
    configs: Arc<RwLock<ConfigSnapshot>>,
    deliveries: Arc<StdMutex<VecDeque<WebhookDeliveryRecord>>>,
    http_client: Arc<ProxyHttpClientCache>,
    auth_fail_seen: Arc<StdMutex<HashMap<String, Instant>>>,
}

impl crate::runtime::ServiceFactory {
    pub fn webhooks(&self) -> WebhookService {
        WebhookService {
            jobs: self.jobs.clone(),
            db: self.db.clone(),
            runtime_config: self.runtime_config.clone(),
            server_id: self.config.server_id.clone(),
            events: self.library_events(),
            configs: Arc::new(RwLock::new(ConfigSnapshot::default())),
            deliveries: Arc::new(StdMutex::new(VecDeque::with_capacity(
                DELIVERY_LOG_CAPACITY,
            ))),
            http_client: Arc::new(ProxyHttpClientCache::new()),
            auth_fail_seen: Arc::new(StdMutex::new(HashMap::new())),
        }
    }
}
impl WebhookService {
    pub async fn reload(&self) -> AppResult<()> {
        // If a newer reload published while this read was in flight, its
        // snapshot may already include another edit. Read again before publishing.
        loop {
            let before = self.configs.read().await.generation;
            let rows = emby_db::repo::notifications::list_enabled_webhooks(&self.db).await?;
            let mut endpoints = HashMap::new();
            let mut has_deleted = false;
            for row in &rows {
                match WebhookConfig::from_row(row) {
                    Ok(cfg) => {
                        has_deleted |= cfg.event_ids.contains("library.deleted");
                        endpoints.insert(cfg.id, Arc::new(cfg));
                    }
                    Err(error) => warn!(%error, "Disabled invalid webhook in delivery snapshot"),
                }
            }
            let count = endpoints.len();
            {
                let mut guard = self.configs.write().await;
                if guard.generation != before {
                    continue;
                }
                guard.generation = guard.generation.wrapping_add(1).max(1);
                guard.endpoints = endpoints;
                self.events.set_deleted_webhook_subscribers(has_deleted);
            }
            debug!(
                count,
                has_deleted, "Reloaded enabled webhook configurations"
            );
            return Ok(());
        }
    }

    pub(super) async fn snapshot_generation(&self) -> u64 {
        self.configs.read().await.generation
    }

    pub(super) async fn ensure_published(&self, row: &UserNotificationRow) -> AppResult<()> {
        let current = {
            let snapshot = self.configs.read().await;
            snapshot.generation != 0
                && snapshot.endpoints.get(&row.id).map(|cfg| cfg.updated_at)
                    == row.enabled.then_some(row.updated_at)
        };
        if !current {
            // Initial loading or a post-commit reload may have failed. The
            // form's row can already be stale, so use reload's publication
            // check and a fresh read instead of inserting that row directly.
            self.reload().await?;
        }
        Ok(())
    }

    /// A successful mutation already returned its row. Only a racing publication
    /// can make that result stale, in which case reconcile from the database.
    pub(super) async fn publish_change(
        &self,
        before: u64,
        id: Uuid,
        saved: Option<&UserNotificationRow>,
    ) -> AppResult<()> {
        let config = saved
            .filter(|row| row.enabled)
            .map(WebhookConfig::from_row)
            .transpose()?;
        let mut snapshot = self.configs.write().await;
        if snapshot.generation != before {
            drop(snapshot);
            return self.reload().await;
        }
        if let Some(cfg) = config {
            snapshot.endpoints.insert(id, Arc::new(cfg));
        } else {
            snapshot.endpoints.remove(&id);
        }
        snapshot.generation = snapshot.generation.wrapping_add(1);
        self.events.set_deleted_webhook_subscribers(
            snapshot
                .endpoints
                .values()
                .any(|cfg| cfg.event_ids.contains("library.deleted")),
        );
        Ok(())
    }

    pub async fn sample(&self, multipart: bool) -> super::NotificationSampleInfo {
        super::build_sample_payload(multipart, &current_server_name(self).await, &self.server_id)
    }
    pub fn notify_admin(&self, event: WebhookEvent) {
        self.events.emit_webhook(event);
    }
    pub fn deliveries(&self) -> Vec<WebhookDeliveryRecord> {
        let guard = self
            .deliveries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.iter().cloned().collect()
    }

    pub fn clear_deliveries(&self) {
        let mut guard = self
            .deliveries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.clear();
    }

    fn record_delivery(&self, record: WebhookDeliveryRecord) {
        let mut guard = self
            .deliveries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.len() >= DELIVERY_LOG_CAPACITY {
            guard.pop_back();
        }
        guard.push_front(record);
    }

    async fn http_client(&self) -> AppResult<reqwest::Client> {
        self.http_client
            .get_or_build(&self.runtime_config, |builder| {
                builder
                    .timeout(HTTP_TIMEOUT)
                    .redirect(reqwest::redirect::Policy::none())
            })
            .await
            .map_err(Into::into)
    }

    /// Synchronously delivers a single `system.webhooktest` notification
    /// (without retries) and records the outcome in the delivery ring log.
    pub(super) async fn send_test(&self, config: &WebhookConfig) -> WebhookTestResult {
        if let Err(err) = validate_webhook_url(&config.url) {
            return webhook_test_failure(err);
        }
        if let Err(err) = validate_custom_headers(&config.custom_headers) {
            return webhook_test_failure(err);
        }

        let client = match self.http_client().await {
            Ok(client) => client,
            Err(err) => return webhook_test_failure(err.to_string()),
        };

        let server_name = current_server_name(self).await;
        let payload = build_test_payload(&server_name, &self.server_id);
        let record = deliver_once(&client, config, &payload, None).await;
        let result = WebhookTestResult {
            ok: record.success,
            status_code: record.status_code,
            latency_ms: record.latency_ms,
            error: record.error.clone(),
        };
        self.record_delivery(record);
        result
    }

    fn should_rate_limit_auth_failure(&self, user_name: &str, remote_ip: Option<&str>) -> bool {
        let key = format!(
            "{}|{}",
            user_name.trim().to_ascii_lowercase(),
            remote_ip.unwrap_or("-")
        );
        let now = Instant::now();
        let mut seen = self
            .auth_fail_seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(previous) = seen.get_mut(&key) {
            if now.duration_since(*previous) < AUTH_FAILURE_RATE_LIMIT {
                return true;
            }
            *previous = now;
            return false;
        }
        // A burst of distinct failures can fill the entire window. Retire the
        // oldest key first, even when no entry has expired yet.
        if seen.len() >= MAX_AUTH_FAILURE_TRACKED_KEYS
            && let Some(oldest) = seen
                .iter()
                .min_by_key(|(_, at)| **at)
                .map(|(key, _)| key.clone())
        {
            seen.remove(&oldest);
        }
        seen.insert(key, now);
        false
    }

    /// Starts the single background dispatcher consuming `WebhookEvent`s with:
    /// - 5s sliding debounce for `GroupItems` (`library.new` series episodes)
    /// - per-endpoint FIFO queue (preserves playback event order)
    /// - bounded global HTTP concurrency (`MAX_CONCURRENT_DELIVERIES`)
    pub fn spawn_dispatcher(
        self: Arc<Self>,
        mut rx: mpsc::Receiver<WebhookEvent>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            if let Err(error) = self.reload().await {
                warn!(%error, "Failed to load initial webhook configurations");
            }

            let mut pending_groups: HashMap<SeriesGroupKey, PendingSeriesGroup> = HashMap::new();
            let mut per_endpoint_queues: HashMap<Uuid, VecDeque<DeliveryBatch>> = HashMap::new();
            let mut inflight_endpoints: HashSet<Uuid> = HashSet::new();
            let mut inflight_tasks: HashMap<tokio::task::Id, Uuid> = HashMap::new();
            let mut inflight: JoinSet<(Uuid, WebhookDeliveryRecord)> = JoinSet::new();

            loop {
                let next_deadline = pending_groups.values().map(|group| group.flush_at).min();

                tokio::select! {
                    _ = wait_for_shutdown(&mut shutdown_rx) => {
                        // Drain already-queued events quickly without blocking shutdown.
                        while let Ok(ev) = rx.try_recv() {
                            if let Err(error) = self.handle_event(ev, &mut pending_groups, &mut per_endpoint_queues).await {
                                warn!(%error, "Failed to load webhook event data");
                            }
                        }
                        if !pending_groups.is_empty() {
                            let all_keys: Vec<_> = pending_groups.keys().copied().collect();
                            for key in all_keys {
                                if let Some(group) = pending_groups.remove(&key) {
                                    self.flush_series_group(key, group, &mut per_endpoint_queues).await;
                                }
                            }
                        }
                        let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                        self.pump_deliveries(&mut per_endpoint_queues, &mut inflight_endpoints, &mut inflight_tasks, &mut inflight).await;
                        while !inflight.is_empty() {
                            match tokio::time::timeout_at(drain_deadline, inflight.join_next_with_id()).await {
                                Ok(Some(Ok((task_id, (endpoint_id, record))))) => {
                                    inflight_tasks.remove(&task_id);
                                    inflight_endpoints.remove(&endpoint_id);
                                    self.record_delivery(record);
                                    self.pump_deliveries(&mut per_endpoint_queues, &mut inflight_endpoints, &mut inflight_tasks, &mut inflight).await;
                                }
                                Ok(Some(Err(error))) => {
                                    if let Some(endpoint_id) = inflight_tasks.remove(&error.id()) {
                                        inflight_endpoints.remove(&endpoint_id);
                                    }
                                    warn!(%error, "Webhook delivery task failed during shutdown drain");
                                    self.pump_deliveries(&mut per_endpoint_queues, &mut inflight_endpoints, &mut inflight_tasks, &mut inflight).await;
                                }
                                Ok(None) | Err(_) => break,
                            }
                        }
                        break;
                    }
                    maybe_event = rx.recv() => {
                        let Some(event) = maybe_event else {
                            break;
                        };
                        if let Err(error) = self.handle_event(event, &mut pending_groups, &mut per_endpoint_queues).await {
                            warn!(%error, "Failed to load webhook event data");
                        }
                        self.pump_deliveries(&mut per_endpoint_queues, &mut inflight_endpoints, &mut inflight_tasks, &mut inflight).await;
                    }
                    _ = async {
                        if let Some(deadline) = next_deadline {
                            tokio::time::sleep_until(deadline).await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    }, if next_deadline.is_some() => {
                        let now = tokio::time::Instant::now();
                        let due_keys: Vec<_> = pending_groups
                            .iter()
                            .filter(|(_, group)| group.flush_at <= now)
                            .map(|(key, _)| *key)
                            .collect();
                        for key in due_keys {
                            if let Some(group) = pending_groups.remove(&key) {
                                self.flush_series_group(key, group, &mut per_endpoint_queues).await;
                            }
                        }
                        self.pump_deliveries(&mut per_endpoint_queues, &mut inflight_endpoints, &mut inflight_tasks, &mut inflight).await;
                    }
                    Some(joined) = inflight.join_next_with_id(), if !inflight.is_empty() => {
                        match joined {
                            Ok((task_id, (endpoint_id, record))) => {
                                inflight_tasks.remove(&task_id);
                                inflight_endpoints.remove(&endpoint_id);
                                self.record_delivery(record);
                            }
                            Err(error) => {
                                if let Some(endpoint_id) = inflight_tasks.remove(&error.id()) {
                                    inflight_endpoints.remove(&endpoint_id);
                                }
                                warn!(%error, "Webhook delivery worker task failed");
                            }
                        }
                        self.pump_deliveries(&mut per_endpoint_queues, &mut inflight_endpoints, &mut inflight_tasks, &mut inflight).await;
                    }
                }
            }
            info!("Webhook dispatcher stopped");
        })
    }

    async fn pump_deliveries(
        &self,
        per_endpoint_queues: &mut HashMap<Uuid, VecDeque<DeliveryBatch>>,
        inflight_endpoints: &mut HashSet<Uuid>,
        inflight_tasks: &mut HashMap<tokio::task::Id, Uuid>,
        inflight: &mut JoinSet<(Uuid, WebhookDeliveryRecord)>,
    ) {
        while inflight.len() < MAX_CONCURRENT_DELIVERIES {
            let next_endpoint = per_endpoint_queues
                .iter()
                .find(|(endpoint_id, queue)| {
                    !queue.is_empty() && !inflight_endpoints.contains(endpoint_id)
                })
                .map(|(endpoint_id, _)| *endpoint_id);
            let Some(endpoint_id) = next_endpoint else {
                break;
            };
            let popped = pop_next_payload(per_endpoint_queues, endpoint_id);
            let Some((updated_at, payload)) = popped else {
                continue;
            };
            // Drop stale deliveries if the endpoint was disabled, deleted, or modified.
            let Some(config) = self
                .configs
                .read()
                .await
                .live(endpoint_id, updated_at)
                .cloned()
            else {
                discard_stale_batches(per_endpoint_queues, endpoint_id, updated_at);
                debug!(%endpoint_id, %updated_at, "Discarding stale queued webhook delivery after config reload");
                continue;
            };

            let client = match self.http_client().await {
                Ok(client) => client,
                Err(error) => {
                    warn!(endpoint = %config.friendly_name, %error, "Skipping webhook delivery: HTTP client unavailable");
                    self.record_delivery(delivery_record(
                        &config,
                        &payload.event,
                        redact_webhook_url(&config.url),
                        None,
                        false,
                        0,
                        Some(error.to_string()),
                    ));
                    continue;
                }
            };
            inflight_endpoints.insert(endpoint_id);
            let configs = Arc::clone(&self.configs);
            let handle = inflight.spawn(async move {
                let record = deliver_once(&client, &config, &payload, Some(&configs)).await;
                (endpoint_id, record)
            });
            inflight_tasks.insert(handle.id(), endpoint_id);
        }
    }

    async fn handle_event(
        &self,
        event: WebhookEvent,
        pending_groups: &mut HashMap<SeriesGroupKey, PendingSeriesGroup>,
        per_endpoint_queues: &mut HashMap<Uuid, VecDeque<DeliveryBatch>>,
    ) -> emby_db::DbResult<()> {
        let mut subscribers = self.configs.read().await.subscribers(&event);
        if subscribers.is_empty() {
            return Ok(());
        }
        let server_name = current_server_name(self).await;
        let server_id = &self.server_id;

        let payload = match event {
            WebhookEvent::LibraryNew {
                library_id,
                item_ids,
            } => {
                enqueue_new_items(
                    self,
                    library_id,
                    item_ids,
                    subscribers,
                    &server_name,
                    pending_groups,
                    per_endpoint_queues,
                )
                .await;
                return Ok(());
            }
            WebhookEvent::LibraryDeleted { items, .. } => {
                if items.is_empty() {
                    return Ok(());
                }
                let payloads: VecDeque<Arc<WebhookPayload>> = items
                    .iter()
                    .map(|summary| {
                        Arc::new(build_library_deleted_payload(
                            summary,
                            &server_name,
                            server_id,
                        ))
                    })
                    .collect();
                for cfg in subscribers {
                    enqueue_batch(
                        per_endpoint_queues,
                        cfg.id,
                        cfg.updated_at,
                        payloads.clone(),
                    );
                }
                return Ok(());
            }
            WebhookEvent::Playback {
                kind,
                user_id,
                item_id,
                library_id,
                session_id,
                position_ticks,
                played_to_completion,
                play_session_id,
                media_source_id,
                ..
            } => {
                let Some(row) = self
                    .load_event_item(item_id, library_id, &mut subscribers)
                    .await?
                else {
                    return Ok(());
                };
                build_playback_payload(
                    kind,
                    &row,
                    load_user_dto(&self.db, user_id).await?,
                    load_session_dto(&self.db, session_id).await?,
                    position_ticks,
                    played_to_completion,
                    play_session_id,
                    media_source_id.as_deref(),
                    &server_name,
                    server_id,
                )
            }
            WebhookEvent::ItemUserData {
                kind,
                user_id,
                item_id,
                library_id,
                is_favorite,
                ..
            } => {
                let Some(row) = self
                    .load_event_item(item_id, library_id, &mut subscribers)
                    .await?
                else {
                    return Ok(());
                };
                build_user_data_payload(
                    kind,
                    &row,
                    load_user_dto(&self.db, Some(user_id)).await?,
                    is_favorite,
                    &server_name,
                    server_id,
                )
            }
            WebhookEvent::User {
                kind,
                user_id,
                user_name,
                device_name,
                client_name,
                device_id,
                remote_end_point,
            } => {
                if kind == UserWebhookKind::AuthenticationFailed
                    && self.should_rate_limit_auth_failure(&user_name, remote_end_point.as_deref())
                {
                    debug!(user = %user_name, "Rate-limited repeated authentication failure webhook");
                    return Ok(());
                }
                build_user_event_payload(
                    kind,
                    user_id,
                    &user_name,
                    device_name,
                    client_name,
                    device_id,
                    remote_end_point,
                    &server_name,
                    server_id,
                )
            }
            WebhookEvent::ScheduledTask {
                kind,
                task_id: _,
                task_name,
                task_key,
                error_message,
            } => {
                let (title, severity) = match kind {
                    TaskWebhookKind::Completed => (format!("{task_name} completed"), "Info"),
                    TaskWebhookKind::Failed => (format!("{task_name} failed"), "Error"),
                    TaskWebhookKind::Cancelled => (format!("{task_name} cancelled"), "Warning"),
                };
                WebhookPayload {
                    description: error_message.or_else(|| Some(format!("Task key: {task_key}"))),
                    severity: severity.to_string(),
                    ..WebhookPayload::new(kind.event_id(), title, &server_name, server_id)
                }
            }
            WebhookEvent::AdminNotification {
                name,
                description,
                image_url: _,
                url,
                level,
            } => {
                let severity = match level.trim().to_ascii_lowercase().as_str() {
                    "error" => "Error",
                    "warning" | "warn" => "Warning",
                    _ => "Info",
                };
                WebhookPayload {
                    description: (!description.trim().is_empty()).then_some(description),
                    url: url.filter(|u| !u.trim().is_empty()),
                    severity: severity.to_string(),
                    ..WebhookPayload::new("notifications.admin", name, &server_name, server_id)
                }
            }
            WebhookEvent::SystemStartup => WebhookPayload {
                description: Some(format!("{server_name} is now running.")),
                ..WebhookPayload::new(
                    "system.serverstartup",
                    format!("{server_name} started"),
                    &server_name,
                    server_id,
                )
            },
        };
        let payload = Arc::new(payload);
        for cfg in subscribers {
            enqueue_single(per_endpoint_queues, cfg.id, cfg.updated_at, payload.clone());
        }
        Ok(())
    }

    async fn load_event_item(
        &self,
        item_id: i64,
        library_id: Option<i64>,
        subscribers: &mut Vec<Arc<WebhookConfig>>,
    ) -> emby_db::DbResult<Option<MediaItemRow>> {
        let Some(row) = emby_db::repo::items::get_by_id(&self.db, item_id).await? else {
            return Ok(None);
        };
        // An event can omit the library or refer to a title that has moved
        // since publication. Only the current row may authorize delivery.
        retain_item_subscribers(subscribers, library_id, row.library_id);
        Ok((!subscribers.is_empty()).then_some(row))
    }

    async fn flush_series_group(
        &self,
        key: SeriesGroupKey,
        group: PendingSeriesGroup,
        per_endpoint_queues: &mut HashMap<Uuid, VecDeque<DeliveryBatch>>,
    ) {
        let Some(&first) = group.item_ids.first() else {
            return;
        };
        if self
            .configs
            .read()
            .await
            .live(key.endpoint_id, key.updated_at)
            .is_none()
        {
            debug!(endpoint_id = %key.endpoint_id, "Discarding stale grouped library.new batch");
            return;
        }
        let count = group.item_ids.len();
        let item_id = if count == 1 { first } else { key.series_id };
        let row = match emby_db::repo::items::get_by_id(&self.db, item_id).await {
            Ok(Some(row)) if row.library_id == key.library_id => row,
            Ok(_) => return,
            Err(error) => {
                warn!(%error, %item_id, "Failed to load grouped item for library.new webhook");
                return;
            }
        };
        let server_name = current_server_name(self).await;
        let server_id = &self.server_id;
        let payload = if count == 1 {
            build_library_new_item_payload(&row, &server_name, server_id)
        } else {
            let mut dto = row_to_dto_with_server_id(row.clone(), Some(server_id));
            sanitize_item_for_webhook(&mut dto, row.path.as_deref());
            let title = format!(
                "{} added {} new episodes on {}",
                row.name, count, server_name
            );
            WebhookPayload {
                description: row.overview,
                item: Some(item_dto_to_webhook_value(&dto)),
                ..WebhookPayload::new("library.new", title, &server_name, server_id)
            }
        };
        enqueue_single(
            per_endpoint_queues,
            key.endpoint_id,
            key.updated_at,
            payload,
        );
    }
}

fn retain_item_subscribers(
    subscribers: &mut Vec<Arc<WebhookConfig>>,
    event_library_id: Option<i64>,
    actual_library_id: i64,
) {
    match event_library_id {
        Some(id) if id != actual_library_id => subscribers.clear(),
        Some(_) => {}
        None => subscribers.retain(|cfg| cfg.matches_library(actual_library_id)),
    }
}

async fn enqueue_new_items(
    state: &WebhookService,
    library_id: i64,
    item_ids: Vec<i64>,
    subscribers: Vec<Arc<WebhookConfig>>,
    server_name: &str,
    pending_groups: &mut HashMap<SeriesGroupKey, PendingSeriesGroup>,
    per_endpoint_queues: &mut HashMap<Uuid, VecDeque<DeliveryBatch>>,
) {
    let server_id = &state.server_id;
    if item_ids.is_empty() {
        return;
    }
    let rows = match emby_db::repo::items::get_by_ids(&state.db, &item_ids).await {
        Ok(rows) => rows,
        Err(error) => {
            warn!(%error, "Failed to load items for library.new webhook");
            return;
        }
    };
    let mut per_endpoint_direct: HashMap<_, VecDeque<Arc<WebhookPayload>>> = HashMap::new();
    for row in rows {
        if row.library_id != library_id || !matches!(row.r#type.as_str(), "Movie" | "Episode") {
            continue;
        }
        let mut direct_payload = None;
        for cfg in &subscribers {
            if cfg.group_items
                && row.r#type == "Episode"
                && let Some(series_id) = row.series_id
            {
                let key = SeriesGroupKey {
                    endpoint_id: cfg.id,
                    updated_at: cfg.updated_at,
                    library_id,
                    series_id,
                };
                let flush_at = tokio::time::Instant::now() + GROUP_ITEMS_DEBOUNCE;
                let entry = pending_groups
                    .entry(key)
                    .or_insert_with(|| PendingSeriesGroup {
                        item_ids: Vec::new(),
                        seen: HashSet::new(),
                        flush_at,
                    });
                if entry.seen.insert(row.id) {
                    entry.item_ids.push(row.id);
                }
                entry.flush_at = flush_at;
            } else {
                per_endpoint_direct
                    .entry((cfg.id, cfg.updated_at))
                    .or_default()
                    .push_back(Arc::clone(direct_payload.get_or_insert_with(|| {
                        Arc::new(build_library_new_item_payload(&row, server_name, server_id))
                    })));
            }
        }
    }
    for ((endpoint_id, updated_at), payloads) in per_endpoint_direct {
        enqueue_batch(per_endpoint_queues, endpoint_id, updated_at, payloads);
    }
}

// A later edit must never attach pending episode IDs to a new destination.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
struct SeriesGroupKey {
    endpoint_id: Uuid,
    updated_at: DateTime<Utc>,
    library_id: i64,
    series_id: i64,
}

struct PendingSeriesGroup {
    item_ids: Vec<i64>,
    seen: HashSet<i64>,
    flush_at: tokio::time::Instant,
}

struct DeliveryBatch {
    updated_at: DateTime<Utc>,
    payloads: VecDeque<Arc<WebhookPayload>>,
}

fn enqueue_single(
    queues: &mut HashMap<Uuid, VecDeque<DeliveryBatch>>,
    endpoint_id: Uuid,
    updated_at: DateTime<Utc>,
    payload: impl Into<Arc<WebhookPayload>>,
) {
    let mut batch = VecDeque::with_capacity(1);
    batch.push_back(payload.into());
    enqueue_batch(queues, endpoint_id, updated_at, batch);
}

fn enqueue_batch(
    queues: &mut HashMap<Uuid, VecDeque<DeliveryBatch>>,
    endpoint_id: Uuid,
    updated_at: DateTime<Utc>,
    payloads: VecDeque<Arc<WebhookPayload>>,
) {
    if payloads.is_empty() {
        return;
    }
    let queue = queues.entry(endpoint_id).or_default();
    if queue.len() >= MAX_PER_ENDPOINT_QUEUE {
        warn!(
            %endpoint_id,
            batch_len = payloads.len(),
            "Per-endpoint webhook batch queue full; dropping oldest batch"
        );
        queue.pop_front();
    }
    queue.push_back(DeliveryBatch {
        updated_at,
        payloads,
    });
}

fn pop_next_payload(
    queues: &mut HashMap<Uuid, VecDeque<DeliveryBatch>>,
    endpoint_id: Uuid,
) -> Option<(DateTime<Utc>, Arc<WebhookPayload>)> {
    let queue = queues.get_mut(&endpoint_id)?;
    while let Some(front) = queue.front_mut() {
        if let Some(payload) = front.payloads.pop_front() {
            let updated_at = front.updated_at;
            if front.payloads.is_empty() {
                queue.pop_front();
            }
            if queue.is_empty() {
                queues.remove(&endpoint_id);
            }
            return Some((updated_at, payload));
        }
        queue.pop_front();
    }
    queues.remove(&endpoint_id);
    None
}

fn discard_stale_batches(
    queues: &mut HashMap<Uuid, VecDeque<DeliveryBatch>>,
    endpoint_id: Uuid,
    stale: DateTime<Utc>,
) {
    if let Some(queue) = queues.get_mut(&endpoint_id) {
        queue.retain(|batch| batch.updated_at != stale);
        if queue.is_empty() {
            queues.remove(&endpoint_id);
        }
    }
}

async fn wait_for_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    while !*shutdown_rx.borrow() {
        if shutdown_rx.changed().await.is_err() {
            break;
        }
    }
}

async fn current_server_name(state: &WebhookService) -> String {
    state
        .runtime_config
        .read()
        .await
        .server_name
        .clone()
        .filter(|name| !name.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_SERVER_NAME.to_string())
}

async fn load_user_dto(
    pool: &emby_db::PgPool,
    user_id: Option<Uuid>,
) -> emby_db::DbResult<Option<NotificationUserDto>> {
    let Some(uid) = user_id else {
        return Ok(None);
    };
    Ok(emby_db::repo::users::get_name_by_id(pool, uid)
        .await?
        .map(|name| NotificationUserDto {
            name,
            id: uid.simple().to_string(),
        }))
}

async fn load_session_dto(
    pool: &emby_db::PgPool,
    session_id: String,
) -> emby_db::DbResult<Option<NotificationSessionInfo>> {
    let Some(row) = emby_db::repo::sessions::client_by_id(pool, &session_id).await? else {
        return Ok(None);
    };
    Ok(Some(NotificationSessionInfo {
        remote_end_point: row.remote_end_point.filter(|v| !v.is_empty()),
        client: row.client_name.filter(|v| !v.is_empty()),
        device_name: row.device_name.filter(|v| !v.is_empty()),
        device_id: (!row.device_id.is_empty()).then_some(row.device_id),
        application_version: row.app_version.filter(|v| !v.is_empty()),
        id: Some(session_id),
    }))
}

fn format_item_display_title(row: &MediaItemRow) -> String {
    if row.r#type == "Episode" {
        let series_name = row.series_name.as_deref();
        if let (Some(series), Some(season), Some(ep)) =
            (series_name, row.parent_index_number, row.index_number)
        {
            return format!("{series} S{season:02}E{ep:02} - {}", row.name);
        }
        if let Some(series) = series_name {
            return format!("{series} - {}", row.name);
        }
    }
    row.name.clone()
}

fn build_library_new_item_payload(
    row: &MediaItemRow,
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let mut dto = row_to_dto_with_server_id(row.clone(), Some(server_id));
    sanitize_item_for_webhook(&mut dto, row.path.as_deref());
    let display = format_item_display_title(row);
    WebhookPayload {
        description: row.overview.clone(),
        item: Some(item_dto_to_webhook_value(&dto)),
        ..WebhookPayload::new(
            "library.new",
            format!("New media added: {display} on {server_name}"),
            server_name,
            server_id,
        )
    }
}

fn build_library_deleted_payload(
    summary: &DeletedItemSummary,
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let display = if let (Some(series), Some(s), Some(e)) = (
        summary.series_name.as_deref(),
        summary.parent_index_number,
        summary.index_number,
    ) {
        format!("{series} S{s:02}E{e:02} - {}", summary.name)
    } else {
        summary.name.clone()
    };
    WebhookPayload {
        item: Some(build_deleted_item_value(summary, server_id)),
        ..WebhookPayload::new(
            "library.deleted",
            format!("Media deleted: {display} on {server_name}"),
            server_name,
            server_id,
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn build_playback_payload(
    kind: PlaybackWebhookKind,
    row: &MediaItemRow,
    user: Option<NotificationUserDto>,
    session: Option<NotificationSessionInfo>,
    position_ticks: Option<i64>,
    played_to_completion: bool,
    play_session_id: Option<String>,
    media_source_id: Option<&str>,
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let mut dto = row_to_dto_with_server_id(row.clone(), Some(server_id));
    sanitize_item_for_webhook(&mut dto, row.path.as_deref());

    // Both Item and PlaybackInfo use the same sanitized sources.
    let media_source = media_source_id
        .filter(|id| !id.trim().is_empty())
        .and_then(|id| {
            dto.media_sources
                .iter()
                .find(|source| source.id.as_deref() == Some(id))
        })
        .or_else(|| dto.media_sources.first())
        .cloned();

    let user_name = user
        .as_ref()
        .map(|u| u.name.as_str())
        .unwrap_or("Unknown user");
    let device = session
        .as_ref()
        .and_then(|s| s.device_name.as_deref().or(s.client.as_deref()))
        .unwrap_or("unknown device");
    let item_title = format_item_display_title(row);
    let action = match kind {
        PlaybackWebhookKind::Start => "started playing",
        PlaybackWebhookKind::Pause => "paused",
        PlaybackWebhookKind::Unpause => "resumed",
        PlaybackWebhookKind::Stop => "stopped playing",
    };

    let title = format!("{user_name} {action} {item_title} on {device}");
    WebhookPayload {
        description: row.overview.clone(),
        user,
        item: Some(item_dto_to_webhook_value(&dto)),
        session,
        playback_info: Some(NotificationPlaybackInfo {
            played_to_completion,
            position_ticks,
            playlist_index: Some(0),
            playlist_length: Some(1),
            playlist_item_id: None,
            next_media_type: None,
            play_session_id: play_session_id.filter(|v| !v.trim().is_empty()),
            media_source,
        }),
        ..WebhookPayload::new(kind.event_id(), title, server_name, server_id)
    }
}

fn build_user_data_payload(
    kind: ItemUserDataWebhookKind,
    row: &MediaItemRow,
    user: Option<NotificationUserDto>,
    is_favorite: Option<bool>,
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let mut dto = row_to_dto_with_server_id(row.clone(), Some(server_id));
    sanitize_item_for_webhook(&mut dto, row.path.as_deref());
    let user_name = user
        .as_ref()
        .map(|u| u.name.as_str())
        .unwrap_or("Unknown user");
    let item_title = format_item_display_title(row);
    let title = match kind {
        ItemUserDataWebhookKind::MarkPlayed => {
            format!("{user_name} marked {item_title} played on {server_name}")
        }
        ItemUserDataWebhookKind::MarkUnplayed => {
            format!("{user_name} marked {item_title} unplayed on {server_name}")
        }
        ItemUserDataWebhookKind::Rate => {
            if is_favorite == Some(false) {
                format!("{user_name} removed {item_title} from favorites on {server_name}")
            } else {
                format!("{user_name} added {item_title} to favorites on {server_name}")
            }
        }
    };

    WebhookPayload {
        description: row.overview.clone(),
        user,
        item: Some(item_dto_to_webhook_value(&dto)),
        ..WebhookPayload::new(kind.event_id(), title, server_name, server_id)
    }
}

#[allow(clippy::too_many_arguments)]
fn build_user_event_payload(
    kind: UserWebhookKind,
    user_id: Option<Uuid>,
    user_name: &str,
    device_name: Option<String>,
    client_name: Option<String>,
    device_id: Option<String>,
    remote_end_point: Option<String>,
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let (title, severity) = match kind {
        UserWebhookKind::Authenticated => (
            format!("{user_name} authenticated on {server_name}"),
            "Info",
        ),
        UserWebhookKind::AuthenticationFailed => (
            format!("Authentication failed for {user_name} on {server_name}"),
            "Warning",
        ),
        UserWebhookKind::Created => (format!("User {user_name} created on {server_name}"), "Info"),
        UserWebhookKind::Deleted => (format!("User {user_name} deleted on {server_name}"), "Info"),
        UserWebhookKind::PasswordChanged => (
            format!("Password changed for {user_name} on {server_name}"),
            "Info",
        ),
        UserWebhookKind::PolicyUpdated => (
            format!("Policy updated for {user_name} on {server_name}"),
            "Info",
        ),
    };

    let session = if device_name.is_some()
        || client_name.is_some()
        || device_id.is_some()
        || remote_end_point.is_some()
    {
        Some(NotificationSessionInfo {
            remote_end_point,
            client: client_name,
            device_name,
            device_id,
            application_version: None,
            id: None,
        })
    } else {
        None
    };

    WebhookPayload {
        severity: severity.to_string(),
        user: user_id.map(|id| NotificationUserDto {
            name: user_name.to_string(),
            id: id.simple().to_string(),
        }),
        session,
        ..WebhookPayload::new(kind.event_id(), title, server_name, server_id)
    }
}

fn webhook_test_failure(error: String) -> WebhookTestResult {
    WebhookTestResult {
        ok: false,
        status_code: None,
        latency_ms: 0,
        error: Some(error),
    }
}

fn delivery_record(
    config: &WebhookConfig,
    event: &str,
    target_host: String,
    status_code: Option<u16>,
    success: bool,
    latency_ms: u64,
    error: Option<String>,
) -> WebhookDeliveryRecord {
    WebhookDeliveryRecord {
        timestamp: Utc::now(),
        endpoint_id: config.id.to_string(),
        endpoint_name: config.friendly_name.clone(),
        target_host,
        event: event.to_owned(),
        status_code,
        success,
        latency_ms,
        error,
    }
}

async fn deliver_once(
    client: &reqwest::Client,
    config: &WebhookConfig,
    payload: &WebhookPayload,
    live_configs: Option<&RwLock<ConfigSnapshot>>,
) -> WebhookDeliveryRecord {
    let target_host = redact_webhook_url(&config.url);
    let started = Instant::now();
    let preflight_failure = |error| {
        delivery_record(
            config,
            &payload.event,
            target_host.clone(),
            None,
            false,
            0,
            Some(error),
        )
    };

    if let Err(err) = validate_webhook_url(&config.url) {
        return preflight_failure(err);
    }

    let custom_headers = match build_header_map(&config.custom_headers) {
        Ok(headers) => headers,
        Err(err) => return preflight_failure(err),
    };

    let json_body = match serde_json::to_string(payload) {
        Ok(body) => body,
        Err(error) => return preflight_failure(format!("Serialization error: {error}")),
    };

    let max_attempts = if live_configs.is_some() {
        1 + RETRY_DELAYS.len()
    } else {
        1
    };
    let mut last_status: Option<u16> = None;
    let mut last_error: Option<String> = None;

    for attempt in 0..max_attempts {
        if attempt > 0 {
            tokio::time::sleep(RETRY_DELAYS[attempt - 1]).await;
        }
        if let Some(configs) = live_configs
            && configs
                .read()
                .await
                .live(config.id, config.updated_at)
                .is_none()
        {
            last_error = Some("Webhook was changed or removed".into());
            break;
        }
        let mut req = client.post(&config.url).headers(custom_headers.clone());
        if config.enable_multipart_form_data {
            let part = match reqwest::multipart::Part::text(json_body.clone())
                .mime_str("application/json; charset=utf-8")
            {
                Ok(part) => part,
                Err(error) => {
                    last_error = Some(format!("Multipart build error: {error}"));
                    break;
                }
            };
            req = req.multipart(reqwest::multipart::Form::new().part("data", part));
        } else {
            req = req
                .header(
                    reqwest::header::CONTENT_TYPE,
                    "application/json; charset=utf-8",
                )
                .body(json_body.clone());
        }

        match req.send().await {
            Ok(resp) => {
                let status = resp.status();
                last_status = Some(status.as_u16());
                if status.is_success() {
                    let latency_ms = started.elapsed().as_millis() as u64;
                    debug!(
                        endpoint = %config.friendly_name,
                        target = %target_host,
                        event = %payload.event,
                        status = status.as_u16(),
                        latency_ms,
                        "Webhook delivered"
                    );
                    return delivery_record(
                        config,
                        &payload.event,
                        target_host,
                        last_status,
                        true,
                        latency_ms,
                        None,
                    );
                }
                last_error = Some(format!("HTTP {}", status.as_u16()));
                if !transient_http_status(status) {
                    break;
                }
            }
            Err(error) => {
                last_status = None;
                let retryable = transient_http_transport(&error);
                last_error = Some(error.without_url().to_string());
                if !retryable {
                    break;
                }
            }
        }
    }

    let latency_ms = started.elapsed().as_millis() as u64;
    warn!(
        endpoint = %config.friendly_name,
        target = %target_host,
        event = %payload.event,
        status = ?last_status,
        error = ?last_error,
        latency_ms,
        "Webhook delivery failed"
    );
    delivery_record(
        config,
        &payload.event,
        target_host,
        last_status,
        false,
        latency_ms,
        last_error,
    )
}

pub fn validate_webhook_url(raw: &str) -> Result<reqwest::Url, String> {
    emby_core::outbound::validate_http_url(raw).map_err(|reason| format!("Webhook URL {reason}"))
}

pub fn validate_custom_headers(
    headers: &HashMap<String, String>,
) -> Result<HashMap<String, String>, String> {
    let mut clean = HashMap::with_capacity(headers.len());
    let mut seen_lower = HashSet::with_capacity(headers.len());
    for (raw_name, raw_value) in headers {
        let name = raw_name.trim();
        let value = raw_value.trim();
        if name.is_empty() {
            return Err("Custom header name cannot be empty".to_string());
        }
        let lower = name.to_ascii_lowercase();
        if FORBIDDEN_CUSTOM_HEADERS.contains(&lower.as_str()) {
            return Err(format!("Header '{name}' cannot be overridden"));
        }
        if !seen_lower.insert(lower) {
            return Err(format!("Duplicate custom header '{name}'"));
        }
        HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| format!("Invalid HTTP header name '{name}'"))?;
        HeaderValue::from_str(value)
            .map_err(|_| format!("Invalid HTTP header value for '{name}'"))?;
        clean.insert(name.to_string(), value.to_string());
    }
    Ok(clean)
}

fn build_header_map(headers: &HashMap<String, String>) -> Result<HeaderMap, String> {
    let validated = validate_custom_headers(headers)?;
    let mut map = HeaderMap::new();
    for (name, value) in validated {
        let header_name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| format!("Invalid HTTP header name '{name}'"))?;
        let header_value = HeaderValue::from_str(&value)
            .map_err(|_| format!("Invalid HTTP header value for '{name}'"))?;
        map.insert(header_name, header_value);
    }
    Ok(map)
}

/// Redacts path and query tokens from a webhook URL so secrets embedded in
/// Discord/Feishu/MoviePilot URLs never appear in logs or delivery records.
pub fn redact_webhook_url(raw: &str) -> String {
    let Ok(parsed) = reqwest::Url::parse(raw.trim()) else {
        return "<invalid-url>".to_string();
    };
    let host = parsed.host_str().unwrap_or("unknown");
    match parsed.port() {
        Some(port) => format!("{}://{host}:{port}/***", parsed.scheme()),
        None => format!("{}://{host}/***", parsed.scheme()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_config() -> WebhookConfig {
        WebhookConfig {
            id: Uuid::new_v4(),
            updated_at: Utc::now(),
            friendly_name: "Test".into(),
            enabled: true,
            user_id: Some(Uuid::nil()),
            user_ids: HashSet::new(),
            device_ids: HashSet::new(),
            library_ids: HashSet::new(),
            event_ids: ["playback.start", "library.new"]
                .into_iter()
                .map(String::from)
                .collect(),
            is_self_notification: false,
            group_items: true,
            url: "http://192.168.1.10:3000/api/v1/webhook/?token=secret".into(),
            enable_multipart_form_data: true,
            custom_headers: HashMap::new(),
        }
    }

    fn item_events(user_id: Uuid, library_id: Option<i64>) -> [WebhookEvent; 2] {
        [
            WebhookEvent::Playback {
                kind: PlaybackWebhookKind::Start,
                user_id: Some(user_id),
                item_id: 7,
                library_id,
                session_id: "session".into(),
                device_id: "TV".into(),
                position_ticks: None,
                played_to_completion: false,
                play_session_id: None,
                media_source_id: None,
            },
            WebhookEvent::ItemUserData {
                kind: ItemUserDataWebhookKind::Rate,
                user_id,
                item_id: 7,
                library_id,
                device_id: "TV".into(),
                is_favorite: Some(true),
            },
        ]
    }

    #[tokio::test]
    async fn unrelated_item_events_return_without_querying_the_database() {
        let service = crate::runtime::tests::test_state().webhooks();
        let user = Uuid::new_v4();
        let mut unrelated = sample_config();
        unrelated.event_ids.remove("playback.start");
        let mut other_user = sample_config();
        other_user.event_ids.insert("item.rate".into());
        other_user.user_ids.insert(Uuid::new_v4());
        let mut other_device = sample_config();
        other_device.event_ids.insert("item.rate".into());
        other_device.device_ids.insert("phone".into());
        {
            let mut snapshot = service.configs.write().await;
            for cfg in [unrelated, other_user, other_device] {
                snapshot.endpoints.insert(cfg.id, Arc::new(cfg));
            }
        }
        let mut groups = HashMap::new();
        let mut queues = HashMap::new();
        for library in [None, Some(10)] {
            if library.is_some() {
                let mut cfg = sample_config();
                cfg.event_ids.insert("item.rate".into());
                cfg.library_ids.insert(20);
                service
                    .configs
                    .write()
                    .await
                    .endpoints
                    .insert(cfg.id, Arc::new(cfg));
            }
            for event in item_events(user, library) {
                // The lazy pool cannot acquire a connection in a single poll.
                let mut dispatch =
                    std::pin::pin!(service.handle_event(event, &mut groups, &mut queues));
                assert!(matches!(
                    futures_util::poll!(&mut dispatch),
                    std::task::Poll::Ready(Ok(()))
                ));
            }
        }
        assert_eq!(service.db.size(), 0);
        assert!(queues.is_empty());
    }

    #[tokio::test]
    async fn database_failures_are_not_anonymous_webhook_events() {
        let service = crate::runtime::tests::test_state().webhooks();
        service.db.close().await;
        assert!(load_user_dto(&service.db, None).await.unwrap().is_none());
        assert!(
            load_user_dto(&service.db, Some(Uuid::new_v4()))
                .await
                .is_err()
        );
        assert!(
            load_session_dto(&service.db, "session".into())
                .await
                .is_err()
        );
    }

    #[test]
    fn item_subscribers_require_the_actual_library_and_reject_moved_items() {
        let user = Uuid::new_v4();
        let mut snapshot = ConfigSnapshot::default();
        for library in [10, 20] {
            let mut cfg = sample_config();
            cfg.event_ids.insert("item.rate".into());
            cfg.user_ids.insert(user);
            cfg.device_ids.insert("tv".into());
            cfg.library_ids.insert(library);
            snapshot.endpoints.insert(cfg.id, Arc::new(cfg));
        }
        for event in item_events(user, None) {
            let mut subscribers = snapshot.subscribers(&event);
            assert_eq!(subscribers.len(), 2);
            retain_item_subscribers(&mut subscribers, None, 10);
            assert_eq!(subscribers.len(), 1);
            assert!(subscribers[0].library_ids.contains(&10));
        }
        for event in item_events(user, Some(10)) {
            let mut subscribers = snapshot.subscribers(&event);
            assert_eq!(subscribers.len(), 1);
            assert!(subscribers[0].library_ids.contains(&10));
            retain_item_subscribers(&mut subscribers, Some(10), 20);
            assert!(subscribers.is_empty());
        }
    }

    #[test]
    fn url_validation_allows_lan_and_blocks_dangerous_targets() {
        assert!(validate_webhook_url("http://192.168.1.10:3000/api/v1/webhook/?token=abc").is_ok());
        assert!(validate_webhook_url("https://hooks.example.com/secret-path").is_ok());
        assert!(validate_webhook_url("http://127.0.0.1:8096/emby/Webhooks/Test").is_ok());
        assert!(validate_webhook_url("ftp://example.com/hook").is_err());
        assert!(validate_webhook_url("http://user:pass@example.com/hook").is_err());
        assert!(validate_webhook_url("http://169.254.169.254/latest/meta-data").is_err());
        assert!(validate_webhook_url("http://metadata.google.internal/").is_err());
    }

    #[test]
    fn url_validation_blocks_ipv4_mapped_ipv6_metadata_and_fqdn_trailing_dot() {
        assert!(
            validate_webhook_url("http://[::ffff:169.254.169.254]/latest/meta-data").is_err(),
            "IPv4-mapped IPv6 AWS/GCP metadata address must be rejected"
        );
        assert!(
            validate_webhook_url("http://[::ffff:169.254.170.2]/v2/credentials").is_err(),
            "IPv4-mapped IPv6 AWS ECS metadata address must be rejected"
        );
        assert!(
            validate_webhook_url("http://metadata.google.internal./computeMetadata/v1/").is_err(),
            "trailing-dot FQDN for Google metadata host must be rejected"
        );
        assert!(
            validate_webhook_url("http://[fd00:ec2::254]/latest/meta-data").is_err(),
            "IPv6 AWS IMDSv2 address must be rejected"
        );
    }

    #[test]
    fn custom_header_validation_rejects_case_insensitive_duplicates() {
        let mut dup = HashMap::new();
        dup.insert("Authorization".into(), "Bearer first".into());
        dup.insert("authorization".into(), "Bearer second".into());
        assert!(
            validate_custom_headers(&dup).is_err(),
            "case-insensitive duplicate custom headers must be rejected"
        );
    }

    #[tokio::test]
    async fn auth_failure_burst_keeps_the_deduplication_window_bounded() {
        let service = crate::runtime::tests::test_state().webhooks();
        for index in 0..MAX_AUTH_FAILURE_TRACKED_KEYS {
            assert!(!service.should_rate_limit_auth_failure(&index.to_string(), None));
        }
        assert!(!service.should_rate_limit_auth_failure("Viewer", None));
        assert!(service.should_rate_limit_auth_failure(" viewer ", None));
        let tracked = service.auth_fail_seen.lock().unwrap();
        assert_eq!(tracked.len(), MAX_AUTH_FAILURE_TRACKED_KEYS);
    }

    #[test]
    fn event_filter_blocks_missing_device_or_unknown_user_when_scoped() {
        let user_a = Uuid::new_v4();
        let lib_a = 10_i64;

        let mut cfg = sample_config();
        cfg.event_ids.insert("user.authenticationfailed".into());
        cfg.user_ids.insert(user_a);
        cfg.device_ids.insert("living-room-tv".into());

        // Scoped device filter MUST reject playback events with empty or missing device_id.
        assert!(
            !cfg.matches_event("playback.start", Some(user_a), Some(lib_a), Some("")),
            "empty device_id must not bypass device_ids filter on playback events"
        );
        assert!(
            !cfg.matches_event("playback.start", Some(user_a), Some(lib_a), None),
            "missing device_id must not bypass device_ids filter on playback events"
        );
        assert!(cfg.matches_event(
            "playback.start",
            Some(user_a),
            Some(lib_a),
            Some("Living-Room-TV")
        ));

        // Scoped user filter / self-notification MUST reject unknown-user auth failures (user_id=None).
        assert!(
            !cfg.matches_event(
                "user.authenticationfailed",
                None,
                None,
                Some("living-room-tv")
            ),
            "unknown-user auth failure must not bypass user_ids filter"
        );
        cfg.user_ids.clear();
        cfg.is_self_notification = true;
        cfg.user_id = Some(user_a);
        assert!(
            !cfg.matches_event(
                "user.authenticationfailed",
                None,
                None,
                Some("living-room-tv")
            ),
            "unknown-user auth failure must not bypass is_self_notification"
        );

        // Non-user, non-device library.new still matches without user/device context.
        assert!(cfg.matches_event("library.new", None, Some(lib_a), None));
    }

    #[test]
    fn url_redaction_strips_path_and_query_tokens() {
        assert_eq!(
            redact_webhook_url("https://discord.com/api/webhooks/12345/secret-token?wait=true"),
            "https://discord.com/***"
        );
        assert_eq!(
            redact_webhook_url("http://192.168.1.10:3000/api/v1/webhook/?token=supersecret"),
            "http://192.168.1.10:3000/***"
        );
    }

    #[test]
    fn custom_header_validation_blocks_transport_headers_and_newlines() {
        let mut ok = HashMap::new();
        ok.insert("Authorization".into(), "Bearer tok".into());
        ok.insert("X-Webhook-Secret".into(), "my-secret".into());
        assert!(validate_custom_headers(&ok).is_ok());

        for forbidden in [
            "Host",
            "Content-Type",
            "Content-Length",
            "Transfer-Encoding",
        ] {
            let mut bad = HashMap::new();
            bad.insert(forbidden.into(), "val".into());
            assert!(
                validate_custom_headers(&bad).is_err(),
                "{forbidden} must be rejected"
            );
        }

        let mut crlf = HashMap::new();
        crlf.insert("X-Test".into(), "ok\r\nInjected: bad".into());
        assert!(validate_custom_headers(&crlf).is_err());
    }

    #[test]
    fn event_filter_respects_applicable_dimensions() {
        let user_a = Uuid::new_v4();
        let user_b = Uuid::new_v4();
        let lib_a = 10_i64;
        let lib_b = 11_i64;

        let mut cfg = sample_config();
        cfg.user_ids.insert(user_a);
        cfg.library_ids.insert(lib_a);

        // library.new has no user context -> should NOT be rejected by user_ids filter
        assert!(cfg.matches_event("library.new", None, Some(lib_a), None));
        assert!(!cfg.matches_event("library.new", None, Some(lib_b), None));

        // playback.start has user + library -> both apply
        assert!(cfg.matches_event("playback.start", Some(user_a), Some(lib_a), Some("dev-1")));
        assert!(!cfg.matches_event("playback.start", Some(user_b), Some(lib_a), Some("dev-1")));

        // Self-notification only matches owner
        cfg.is_self_notification = true;
        cfg.user_id = Some(user_b);
        assert!(cfg.matches_event("playback.start", Some(user_b), Some(lib_a), None));
        assert!(!cfg.matches_event("playback.start", Some(user_a), Some(lib_a), None));
    }

    #[test]
    fn batch_queue_preserves_thousand_deletes_and_prior_playback_order() {
        let ep = Uuid::new_v4();
        let mut queues: HashMap<Uuid, VecDeque<DeliveryBatch>> = HashMap::new();
        let mut play = build_test_payload("Linlang", "srv");
        play.event = "playback.start".into();
        let updated_at = Utc::now();
        enqueue_single(&mut queues, ep, updated_at, play);

        let mut deletes = VecDeque::with_capacity(1_000);
        for idx in 0..1_000 {
            let mut p = build_test_payload("Linlang", "srv");
            p.event = "library.deleted".into();
            p.title = format!("deleted-{idx}");
            deletes.push_back(Arc::new(p));
        }
        enqueue_batch(&mut queues, ep, updated_at, deletes);

        let mut popped = Vec::with_capacity(1_001);
        while let Some((_, payload)) = pop_next_payload(&mut queues, ep) {
            popped.push(payload);
        }
        assert_eq!(popped.len(), 1_001);
        assert_eq!(popped[0].event, "playback.start");
        assert_eq!(popped[1].title, "deleted-0");
        assert_eq!(popped[1_000].title, "deleted-999");
        assert!(queues.is_empty());
    }

    #[test]
    fn queued_and_grouped_items_follow_only_their_endpoint_revision() {
        let mut snapshot = ConfigSnapshot::default();
        let mut cfg = sample_config();
        let key = SeriesGroupKey {
            endpoint_id: cfg.id,
            updated_at: cfg.updated_at,
            library_id: 10,
            series_id: 20,
        };
        snapshot.endpoints.insert(cfg.id, Arc::new(cfg.clone()));
        let other = sample_config();
        snapshot.endpoints.insert(other.id, Arc::new(other));
        snapshot.generation += 1;
        assert!(snapshot.live(key.endpoint_id, key.updated_at).is_some());

        cfg.updated_at += chrono::Duration::microseconds(1);
        cfg.url = "https://example.invalid/new".into();
        let edited = SeriesGroupKey {
            updated_at: cfg.updated_at,
            ..key
        };
        snapshot.endpoints.insert(cfg.id, Arc::new(cfg));
        assert_ne!(key, edited);
        assert!(snapshot.live(key.endpoint_id, key.updated_at).is_none());
        assert!(
            snapshot
                .live(edited.endpoint_id, edited.updated_at)
                .is_some()
        );
        snapshot.endpoints.remove(&edited.endpoint_id);
        assert!(
            snapshot
                .live(edited.endpoint_id, edited.updated_at)
                .is_none()
        );
    }

    #[test]
    fn discard_stale_batches_drops_only_old_generation() {
        let ep = Uuid::new_v4();
        let mut queues: HashMap<Uuid, VecDeque<DeliveryBatch>> = HashMap::new();
        let old = Utc::now();
        let current = old + chrono::Duration::microseconds(1);
        enqueue_single(&mut queues, ep, old, build_test_payload("Linlang", "srv"));
        enqueue_single(
            &mut queues,
            ep,
            current,
            build_test_payload("Linlang", "srv"),
        );
        discard_stale_batches(&mut queues, ep, old);
        let (updated_at, _) = pop_next_payload(&mut queues, ep).expect("current revision remains");
        assert_eq!(updated_at, current);
        assert!(pop_next_payload(&mut queues, ep).is_none());
    }
}
