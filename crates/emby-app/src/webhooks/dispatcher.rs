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
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::{RwLock, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::http_client::{HttpClientSnapshot, ProxyHttpClientCache};
use crate::webhooks::catalog::{DEFAULT_SERVER_NAME, NOTIFIER_KEY};
use crate::webhooks::payload::{
    NotificationPlaybackInfo, NotificationSessionInfo, NotificationUserDto, WebhookPayload,
    build_deleted_item_value, build_test_payload, item_dto_to_webhook_value,
    sanitize_item_for_webhook,
};
use emby_catalog::item_dto::row_to_dto_with_server_id;
use tokio::time::Instant as Deadline;

const DELIVERY_LOG_CAPACITY: usize = 50;
const MAX_CONCURRENT_DELIVERIES: usize = 4;
const MAX_PER_ENDPOINT_QUEUE: usize = 4096;
const MAX_GLOBAL_QUEUE: usize = 16384;
const MAX_PAYLOAD_BYTES: usize = 2 * 1024 * 1024;
const ENDPOINT_BYTES: usize = 16 * 1024 * 1024;
const GLOBAL_BYTES: usize = 64 * 1024 * 1024;
const MAX_GROUPS: usize = 1024;
const MAX_GROUP_AGE: Duration = Duration::from_secs(30);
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

#[derive(Clone, PartialEq, Eq)]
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
    ready: bool,
    unsettled: Option<Uuid>,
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
    publication: tokio::sync::Mutex<()>,
    changed: tokio::sync::Notify,
    retry_load: tokio::sync::Notify,
    pub(super) test_slots: tokio::sync::Semaphore,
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
            publication: tokio::sync::Mutex::new(()),
            changed: tokio::sync::Notify::new(),
            retry_load: tokio::sync::Notify::new(),
            test_slots: tokio::sync::Semaphore::new(MAX_CONCURRENT_DELIVERIES),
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
        let _owner = self.publication.lock().await;
        self.reload_owned().await
    }

    // All reloads, including a later retry, must first rule out a commit
    // still in progress. Never hold the snapshot lock across either query.
    async fn reload_owned(&self) -> AppResult<()> {
        let unsettled = self.configs.read().await.unsettled;
        if let Some(id) = unsettled {
            emby_db::repo::notifications::check_destination_settled(&self.db, id).await?;
        }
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
            guard.ready = true;
            guard.unsettled = None;
            guard.endpoints = endpoints;
            self.changed.notify_one();
            self.events.set_deleted_webhook_subscribers(has_deleted);
        }
        debug!(
            count,
            has_deleted, "Reloaded enabled webhook configurations"
        );
        Ok(())
    }

    async fn initialize(&self, shutdown: &mut watch::Receiver<bool>) {
        let mut delay = Duration::from_secs(1);
        while !*shutdown.borrow() && shutdown.has_changed().is_ok() {
            let result = {
                let _owner = self.publication.lock().await;
                if self.configs.read().await.ready {
                    return;
                }
                self.reload_owned().await
            };
            match result {
                Ok(()) => return,
                Err(error) if error.is_retryable_db_error() => {
                    warn!(%error, "Retrying initial webhook load")
                }
                Err(error) => {
                    tracing::error!(%error, "Webhook initialization failed");
                    return;
                }
            }
            tokio::select! {
                _ = wait_for_shutdown(shutdown) => return,
                _ = self.changed.notified() => {}
                _ = tokio::time::sleep_until(Deadline::now() + delay) => {}
            }
            delay = (delay * 2).min(Duration::from_secs(60));
        }
    }

    /// Resolve a lost commit acknowledgement before even reading the row for
    /// validation. Otherwise a replay can return a stale "unchanged" result.
    pub(super) async fn begin_publication(&self) -> AppResult<tokio::sync::MutexGuard<'_, ()>> {
        let owner = self.publication.lock().await;
        if self.configs.read().await.unsettled.is_some() {
            self.reload_owned().await?;
        }
        Ok(owner)
    }

    /// The caller owns publication from validation through reconciliation.
    /// Withdraw the old target *before* the write so even a worker finishing
    /// DNS resolution in the lost-ACK window fails its final live check.
    pub(super) async fn persist_destination<T>(
        &self,
        id: Uuid,
        write: impl Future<Output = emby_db::DbResult<T>>,
    ) -> AppResult<T> {
        self.configs.write().await.endpoints.remove(&id);
        match write.await {
            Ok(result) => Ok(result),
            Err(error) => {
                // No partial publication may revive targets if the authoritative
                // reload also fails. Never replay the mutation itself.
                *self.configs.write().await = ConfigSnapshot {
                    unsettled: Some(id),
                    ..Default::default()
                };
                self.events.set_deleted_webhook_subscribers(false);
                self.changed.notify_one();
                if let Err(reload) = self.reload_owned().await {
                    tracing::error!(%reload, "Webhook delivery disabled after uncertain mutation");
                    if reload.is_retryable_db_error() {
                        self.retry_load.notify_one();
                    }
                }
                Err(error.into())
            }
        }
    }

    pub(super) async fn ensure_published(&self, row: &UserNotificationRow) -> AppResult<()> {
        let expected = row
            .enabled
            .then(|| WebhookConfig::from_row(row))
            .transpose()?;
        let current = {
            let snapshot = self.configs.read().await;
            snapshot.ready && snapshot.endpoints.get(&row.id).map(Arc::as_ref) == expected.as_ref()
        };
        if !current {
            self.reload_owned().await?;
        }
        Ok(())
    }

    /// Only a complete publication may be incrementally edited.
    pub(super) async fn publish_change(
        &self,
        id: Uuid,
        saved: Option<&UserNotificationRow>,
    ) -> AppResult<()> {
        let config = saved
            .filter(|row| row.enabled)
            .map(WebhookConfig::from_row)
            .transpose()?;
        let mut snapshot = self.configs.write().await;
        if !snapshot.ready {
            drop(snapshot);
            return self.reload_owned().await;
        }
        if let Some(cfg) = config {
            snapshot.endpoints.insert(id, Arc::new(cfg));
        } else {
            snapshot.endpoints.remove(&id);
        }
        self.changed.notify_one();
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

    async fn http_client(
        &self,
        url: &reqwest::Url,
    ) -> Result<reqwest::Client, (&'static str, bool)> {
        let snapshot = self
            .http_client
            .get_or_build_snapshot(&self.runtime_config, |builder, proxy| {
                let builder = delivery_builder(builder);
                if proxy {
                    builder
                } else {
                    direct_builder(builder)
                }
            })
            .await
            .map_err(|_| ("Cannot configure webhook client", false))?;
        let host = url.host_str().ok_or(("Missing webhook host", false))?;
        // Resolve the destination once. Only direct connectors get a DNS
        // policy. A trusted explicit proxy must enforce its own final DNS.
        let addresses = if let Ok(ip) = host.trim_matches(['[', ']']).parse::<IpAddr>() {
            vec![SocketAddr::new(ip, 0)]
        } else {
            tokio::time::timeout(HTTP_TIMEOUT, tokio::net::lookup_host((host, 0)))
                .await
                .map_err(|_| ("Webhook DNS lookup timed out", true))?
                .map_err(|err| {
                    (
                        "Webhook DNS lookup failed",
                        matches!(
                            err.kind(),
                            std::io::ErrorKind::TimedOut
                                | std::io::ErrorKind::Interrupted
                                | std::io::ErrorKind::WouldBlock
                        ),
                    )
                })?
                .collect()
        };
        route_client(snapshot, host, &addresses).map_err(|error| (error, false))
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

        let server_name = current_server_name(self).await;
        let payload = build_test_payload(&server_name, &self.server_id);
        let Some(body) = EncodedPayload::new(&payload) else {
            return webhook_test_failure("Webhook test payload too large".into());
        };
        let record = self.attempt(config, &body, false).await.record;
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
            self.initialize(&mut shutdown_rx).await;
            let mut groups = HashMap::new();
            let mut queues = Deliveries::default();
            let mut workers = JoinSet::new();
            let mut drain = None;
            loop {
                let now = Deadline::now();
                if drain.is_some_and(|end| now >= end) {
                    break;
                }
                let flush = groups
                    .iter()
                    .filter_map(|(key, group): (&SeriesGroupKey, &PendingSeriesGroup)| {
                        (group.flush_at <= now || drain.is_some()).then_some(*key)
                    })
                    .min_by_key(|key| (groups[key].order, key.series_id, key.endpoint_id));
                if let Some(key) = flush
                    && let Some(group) = groups.remove(&key)
                {
                    queues.release_group(key.endpoint_id, group.seen.len());
                    self.flush_series_group(key, group, &mut queues).await;
                }
                self.pump_deliveries(&mut queues, &mut workers).await;
                if drain.is_some() && !groups.is_empty() {
                    continue;
                }
                if drain.is_some()
                    && workers.is_empty()
                    && queues.count == 0
                    && groups.is_empty()
                    && rx.is_empty()
                {
                    break;
                }
                let deadline = groups
                    .values()
                    .map(|g| g.flush_at)
                    .chain(queues.next_wakeup())
                    .chain(drain)
                    .min();
                tokio::select! {
                    biased;
                    _ = wait_for_shutdown(&mut shutdown_rx), if drain.is_none() => {
                        rx.close();
                        drain = Some(Deadline::now() + Duration::from_secs(5));
                    }
                    Some(joined) = workers.join_next_with_id(), if !workers.is_empty() => {
                        self.finish_delivery(&mut queues, joined).await;
                    }
                    _ = self.retry_load.notified(), if drain.is_none() => {
                        self.initialize(&mut shutdown_rx).await;
                    }
                    _ = self.changed.notified() => {
                        let snapshot = self.configs.read().await;
                        queues.retire_stale(&snapshot);
                        groups.retain(|key, group| {
                            let live = snapshot.live(key.endpoint_id, key.updated_at).is_some();
                            if !live { queues.release_group(key.endpoint_id, group.seen.len()); }
                            live
                        });
                    }
                    _ = async { if let Some(end) = deadline { tokio::time::sleep_until(end).await; } }, if deadline.is_some() => {}
                    maybe_event = rx.recv(), if drain.is_none() || !rx.is_empty() => {
                        if let Some(event) = maybe_event {
                            if let Err(error) = self.handle_event(event, &mut groups, &mut queues).await {
                                warn!(%error, "Failed to load webhook event data");
                            }
                        } else {
                            drain = Some(Deadline::now() + Duration::from_secs(5));
                        }
                    }
                }
            }
            info!(remaining = queues.count, "Webhook dispatcher stopped");
        })
    }

    async fn pump_deliveries(
        self: &Arc<Self>,
        queues: &mut Deliveries,
        workers: &mut JoinSet<Attempt>,
    ) {
        let snapshot = self.configs.read().await;
        queues.wake_due(Deadline::now());
        while workers.len() < MAX_CONCURRENT_DELIVERIES {
            let Some(id) = queues.ready.pop_front() else {
                break;
            };
            let Some(head) = queues.endpoints.get(&id).and_then(|q| q.items.front()) else {
                continue;
            };
            let Some(config) = snapshot.live(id, head.updated_at).cloned() else {
                queues.advance(id);
                continue;
            };
            let body = Arc::clone(&head.body);
            let service = Arc::clone(self);
            let task = workers.spawn(async move { service.attempt(&config, &body, true).await });
            queues.owners.insert(task.id(), id);
        }
    }

    async fn finish_delivery(
        &self,
        queues: &mut Deliveries,
        joined: Result<(tokio::task::Id, Attempt), tokio::task::JoinError>,
    ) {
        let (task, attempt) = match joined {
            Ok(done) => done,
            Err(error) => {
                warn!(%error, "Webhook delivery worker failed");
                if let Some(id) = queues.owners.remove(&error.id()) {
                    queues.advance(id);
                }
                return;
            }
        };
        let Some(id) = queues.owners.remove(&task) else {
            return;
        };
        let snapshot = self.configs.read().await;
        if !queues.park(id, &snapshot, &attempt) {
            self.record_delivery(attempt.record);
            queues.advance(id);
        }
    }

    async fn attempt(&self, config: &WebhookConfig, body: &EncodedPayload, live: bool) -> Attempt {
        let start = Instant::now();
        let result = self.send(config, body, live).await;
        let (status, error, retryable, cooldown) = match result {
            Ok(response) => {
                let status = response.status();
                let retry = transient_http_status(status);
                let cooldown = retry.then(|| retry_after(response.headers())).flatten();
                (
                    Some(status.as_u16()),
                    (!status.is_success()).then(|| format!("HTTP {}", status.as_u16())),
                    retry,
                    cooldown,
                )
            }
            Err(failure) => (None, Some(failure.0.into()), failure.1, None),
        };
        let record = delivery_record(
            config,
            &body.event,
            redact_webhook_url(&config.url),
            status,
            error.is_none(),
            start.elapsed().as_millis() as u64,
            error,
        );
        Attempt {
            record,
            retryable,
            cooldown,
        }
    }

    async fn send(
        &self,
        config: &WebhookConfig,
        body: &EncodedPayload,
        live: bool,
    ) -> Result<reqwest::Response, (&'static str, bool)> {
        let url = validate_webhook_url(&config.url).map_err(|_| ("Invalid webhook URL", false))?;
        let headers = build_header_map(&config.custom_headers)
            .map_err(|_| ("Invalid webhook headers", false))?;
        let client = self.http_client(&url).await?;
        let mut req = client.post(url).headers(headers);
        if config.enable_multipart_form_data {
            let part = reqwest::multipart::Part::text(body.json.clone())
                .mime_str("application/json; charset=utf-8")
                .map_err(|_| ("Cannot encode multipart webhook", false))?;
            req = req.multipart(reqwest::multipart::Form::new().part("data", part));
        } else {
            req = req
                .header(
                    reqwest::header::CONTENT_TYPE,
                    "application/json; charset=utf-8",
                )
                .body(body.json.clone());
        }
        if live
            && self
                .configs
                .read()
                .await
                .live(config.id, config.updated_at)
                .is_none_or(|current| current.as_ref() != config)
        {
            return Err(("Webhook was changed or removed", false));
        }
        req.send()
            .await
            .map_err(|err| ("Webhook transport failed", transient_http_transport(&err)))
    }

    async fn handle_event(
        &self,
        event: WebhookEvent,
        pending_groups: &mut HashMap<SeriesGroupKey, PendingSeriesGroup>,
        per_endpoint_queues: &mut Deliveries,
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
                for summary in &items {
                    if per_endpoint_queues.full_for_all(&subscribers) {
                        break;
                    }
                    let payload = build_library_deleted_payload(summary, &server_name, server_id);
                    per_endpoint_queues.broadcast(&subscribers, &payload);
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
        per_endpoint_queues.broadcast(&subscribers, &payload);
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
        per_endpoint_queues: &mut Deliveries,
    ) {
        let first = group.first;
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
        let count = group.seen.len();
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
        if let Some(body) = EncodedPayload::new(&payload) {
            per_endpoint_queues.push(key.endpoint_id, key.updated_at, Arc::new(body));
        }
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
    groups: &mut HashMap<SeriesGroupKey, PendingSeriesGroup>,
    queues: &mut Deliveries,
) {
    let grouped = subscribers.iter().all(|cfg| cfg.group_items);
    // Keep the per-event deduplication set bounded even if every row
    // is missing or no longer belongs to the advertised library.
    let mut seen = HashSet::new();
    let mut ids = item_ids
        .into_iter()
        .filter(|id| seen.insert(*id))
        .enumerate()
        .map_while(|(index, id)| {
            if index == MAX_GLOBAL_QUEUE {
                warn!("Webhook event exceeds the distinct item budget");
                return None;
            }
            Some(id)
        })
        .fuse();
    loop {
        if queues.full_for_all(&subscribers) {
            break;
        }
        let chunk: Vec<_> = ids.by_ref().take(500).collect();
        if chunk.is_empty() {
            break;
        }
        let rows = match load_new_items(&state.db, &chunk, library_id, grouped).await {
            Ok(rows) => rows,
            Err(error) => {
                warn!(%error, "Failed to load items for library.new webhook");
                continue;
            }
        };
        for row in rows {
            let mut direct = None;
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
                    queues.group(groups, key, row.id);
                } else {
                    let body = direct.get_or_insert_with(|| {
                        EncodedPayload::new(&build_library_new_item_payload(
                            &row,
                            server_name,
                            &state.server_id,
                        ))
                        .map(Arc::new)
                    });
                    if let Some(body) = body {
                        queues.push(cfg.id, cfg.updated_at, Arc::clone(body));
                    }
                }
            }
        }
    }
}

async fn load_new_items(
    pool: &emby_db::PgPool,
    chunk: &[i64],
    library: i64,
    grouped: bool,
) -> emby_db::DbResult<Vec<MediaItemRow>> {
    use emby_db::repo::items::{self, MediaItemFields};
    let fields = if grouped {
        MediaItemFields {
            images: false,
            ..MediaItemFields::BASIC
        }
    } else {
        MediaItemFields::default()
    };
    let eligible = |r: &MediaItemRow| {
        r.library_id == library && matches!(r.r#type.as_str(), "Movie" | "Episode")
    };
    let mut rows: HashMap<_, _> = items::get_by_ids_projected(pool, chunk, fields)
        .await?
        .into_iter()
        .filter(eligible)
        .map(|row| (row.id, row))
        .collect();
    if grouped {
        let full: Vec<_> = rows
            .values()
            .filter(|row| row.r#type != "Episode" || row.series_id.is_none())
            .map(|r| r.id)
            .collect();
        if !full.is_empty() {
            for id in &full {
                rows.remove(id);
            }
            for row in items::get_by_ids(pool, &full)
                .await?
                .into_iter()
                .filter(eligible)
            {
                rows.insert(row.id, row);
            }
        }
    }
    Ok(chunk.iter().filter_map(|id| rows.remove(id)).collect())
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
    first: i64,
    order: Deadline,
    seen: HashSet<i64>,
    flush_at: Deadline,
}

struct EncodedPayload {
    event: String,
    json: String,
}

impl EncodedPayload {
    fn new(payload: &WebhookPayload) -> Option<Self> {
        let mut writer = LimitedJson(Vec::new());
        if serde_json::to_writer(&mut writer, payload).is_err() {
            warn!("Oversized or invalid webhook payload");
            return None;
        }
        Some(Self {
            event: payload.event.clone(),
            json: String::from_utf8(writer.0).ok()?,
        })
    }
}

struct LimitedJson(Vec<u8>);

impl std::io::Write for LimitedJson {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.len() > MAX_PAYLOAD_BYTES - self.0.len() {
            return Err(std::io::Error::other("Webhook payload exceeds byte limit"));
        }
        self.0.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct Delivery {
    updated_at: DateTime<Utc>,
    body: Arc<EncodedPayload>,
    attempts: usize,
}

struct Attempt {
    record: WebhookDeliveryRecord,
    retryable: bool,
    cooldown: Option<Duration>,
}

#[derive(Default)]
struct EndpointQueue {
    items: VecDeque<Delivery>,
    bytes: usize,
    grouped: usize,
    // None inside the tuple means an unrepresentably far future deadline.
    parked: Option<(DateTime<Utc>, Option<Deadline>)>,
}

#[derive(Default)]
struct Deliveries {
    endpoints: HashMap<Uuid, EndpointQueue>,
    ready: VecDeque<Uuid>,
    owners: HashMap<tokio::task::Id, Uuid>,
    count: usize,
    bytes: usize,
}

impl Deliveries {
    fn room(&self, id: Uuid, bytes: usize) -> bool {
        self.count < MAX_GLOBAL_QUEUE
            && self.bytes + bytes <= GLOBAL_BYTES
            && self
                .endpoints
                .get(&id)
                .map_or(self.endpoints.len() < MAX_GLOBAL_QUEUE, |q| {
                    q.items.len() + q.grouped < MAX_PER_ENDPOINT_QUEUE
                        && q.bytes + bytes <= ENDPOINT_BYTES
                })
    }

    fn full_for_all(&self, configs: &[Arc<WebhookConfig>]) -> bool {
        let full = !configs.iter().any(|cfg| self.room(cfg.id, 1));
        if full {
            warn!("Webhook queue at capacity, dropping remaining event items");
        }
        full
    }

    fn broadcast(&mut self, configs: &[Arc<WebhookConfig>], payload: &WebhookPayload) {
        let Some(body) = EncodedPayload::new(payload).map(Arc::new) else {
            return;
        };
        for cfg in configs {
            self.push(cfg.id, cfg.updated_at, Arc::clone(&body));
        }
    }

    fn push(&mut self, id: Uuid, updated_at: DateTime<Utc>, body: Arc<EncodedPayload>) {
        // Keep the active head charged and immutable until its final result.
        let bytes = body.json.capacity();
        if !self.room(id, bytes) {
            warn!(%id, "Webhook queue at capacity, dropping new payload");
            return;
        }
        let q = self.endpoints.entry(id).or_default();
        if q.items.is_empty() && q.parked.is_none() {
            self.ready.push_back(id);
        }
        q.items.push_back(Delivery {
            updated_at,
            body,
            attempts: 0,
        });
        q.bytes += bytes;
        self.bytes += bytes;
        self.count += 1;
    }

    fn group(
        &mut self,
        groups: &mut HashMap<SeriesGroupKey, PendingSeriesGroup>,
        key: SeriesGroupKey,
        item: i64,
    ) {
        if !self.room(key.endpoint_id, 0)
            || (groups.len() >= MAX_GROUPS && !groups.contains_key(&key))
        {
            warn!("Webhook episode group budget exhausted");
            return;
        }
        let now = Deadline::now();
        let group = groups.entry(key).or_insert_with(|| PendingSeriesGroup {
            first: item,
            seen: HashSet::new(),
            order: now,
            flush_at: now + GROUP_ITEMS_DEBOUNCE,
        });
        if group.seen.insert(item) {
            self.endpoints.entry(key.endpoint_id).or_default().grouped += 1;
            self.count += 1;
            group.flush_at = (now + GROUP_ITEMS_DEBOUNCE).min(group.order + MAX_GROUP_AGE);
        }
    }

    fn release_group(&mut self, id: Uuid, count: usize) {
        if let Some(q) = self.endpoints.get_mut(&id) {
            q.grouped -= count;
            self.count -= count;
            if q.grouped == 0 && q.items.is_empty() && q.parked.is_none() {
                self.endpoints.remove(&id);
            }
        }
    }

    fn advance(&mut self, id: Uuid) {
        let Some(q) = self.endpoints.get_mut(&id) else {
            return;
        };
        if let Some(item) = q.items.pop_front() {
            self.count -= 1;
            self.bytes -= item.body.json.capacity();
            q.bytes -= item.body.json.capacity();
        }
        if q.parked.is_none() {
            if !q.items.is_empty() {
                self.ready.push_back(id);
            } else if q.grouped == 0 {
                self.endpoints.remove(&id);
            }
        }
    }

    fn park(&mut self, id: Uuid, snapshot: &ConfigSnapshot, attempt: &Attempt) -> bool {
        if !attempt.retryable {
            return false;
        }
        let Some(q) = self.endpoints.get_mut(&id) else {
            return false;
        };
        let Some(head) = q.items.front_mut() else {
            return false;
        };
        if snapshot.live(id, head.updated_at).is_none() {
            return false;
        }
        let retry = RETRY_DELAYS.get(head.attempts).copied();
        if let Some(delay) = retry.max(attempt.cooldown) {
            q.parked = Some((head.updated_at, Deadline::now().checked_add(delay)));
        }
        head.attempts += 1;
        retry.is_some()
    }

    fn next_wakeup(&self) -> Option<Deadline> {
        self.endpoints.values().filter_map(|q| q.parked?.1).min()
    }

    fn wake_due(&mut self, now: Deadline) {
        self.wake_if(|_, _, deadline| deadline.is_some_and(|end| end <= now));
    }

    fn retire_stale(&mut self, snapshot: &ConfigSnapshot) {
        self.wake_if(|id, rev, _| snapshot.live(id, rev).is_none());
    }

    fn wake_if(&mut self, should_wake: impl Fn(Uuid, DateTime<Utc>, Option<Deadline>) -> bool) {
        self.endpoints.retain(|&id, q| {
            if let Some((rev, end)) = q.parked
                && should_wake(id, rev, end)
            {
                q.parked = None;
                if !q.items.is_empty() {
                    self.ready.push_back(id);
                }
            }
            q.grouped != 0 || !q.items.is_empty() || q.parked.is_some()
        });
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

pub(super) fn webhook_test_failure(error: String) -> WebhookTestResult {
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

fn delivery_builder(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    builder
        .timeout(HTTP_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
}

fn direct_builder(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    builder
        .no_proxy()
        .dns_resolver(emby_media::strm::metadata_blocking_dns_resolver())
}

fn local_route(addresses: &[SocketAddr]) -> Result<bool, &'static str> {
    let mut route = None;
    for addr in addresses {
        let ip = addr.ip().to_canonical();
        if emby_core::outbound::is_blocked_metadata_ip(ip) {
            return Err("Blocked webhook target");
        }
        let local = match ip {
            IpAddr::V4(ip) => {
                ip.is_loopback()
                    || ip.is_private()
                    || ip.is_link_local()
                    || matches!(ip.octets(), [100, 64..=127, _, _])
            }
            IpAddr::V6(ip) => {
                ip.is_loopback() || ip.is_unique_local() || ip.is_unicast_link_local()
            }
        };
        if !local && !emby_core::outbound::is_public_ip(ip) {
            return Err("Invalid webhook address");
        }
        if route
            .replace(local)
            .is_some_and(|previous| previous != local)
        {
            return Err("Mixed public and local webhook addresses");
        }
    }
    route.ok_or("Empty webhook DNS response")
}

fn route_client(
    snapshot: HttpClientSnapshot,
    host: &str,
    addresses: &[SocketAddr],
) -> Result<reqwest::Client, &'static str> {
    let local = local_route(addresses)?;
    if (snapshot.has_proxy && !local)
        || (!snapshot.has_proxy && host.trim_matches(['[', ']']).parse::<IpAddr>().is_ok())
    {
        return Ok(snapshot.client);
    }
    // Pin the validated set without changing the HTTP authority or TLS name.
    direct_builder(delivery_builder(reqwest::Client::builder()))
        .resolve_to_addrs(host, addresses)
        .build()
        .map_err(|_| "Cannot configure direct webhook client")
}

fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let raw = headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim();
    if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) {
        return Some(Duration::from_secs(raw.parse().unwrap_or(u64::MAX)));
    }
    let when = DateTime::parse_from_rfc2822(raw).ok()?;
    Some(
        (when.with_timezone(&Utc) - Utc::now())
            .to_std()
            .unwrap_or_default(),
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
        let mut header_value = HeaderValue::from_str(&value)
            .map_err(|_| format!("Invalid HTTP header value for '{name}'"))?;
        header_value.set_sensitive(true);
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
        let mut queues = Deliveries::default();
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
        assert_eq!(queues.count, 0);
    }

    #[tokio::test]
    async fn uncertain_write_and_failed_reload_leave_no_live_destination() -> AppResult<()> {
        let service = crate::runtime::tests::test_state().webhooks();
        service.db.close().await;
        let config = sample_config();
        let (id, stamp) = (config.id, config.updated_at);
        let owner = service.begin_publication().await?;
        {
            let mut snapshot = service.configs.write().await;
            snapshot.ready = true;
            snapshot.endpoints.insert(id, Arc::new(config));
        }
        let failed = service
            .persist_destination(id, async {
                assert!(service.configs.read().await.live(id, stamp).is_none());
                Err::<(), _>(emby_db::DbError::test_sqlstate("08006"))
            })
            .await;
        assert!(failed.is_err());
        let snapshot = service.configs.read().await;
        assert!(!snapshot.ready);
        assert_eq!(snapshot.unsettled, Some(id));
        assert!(snapshot.live(id, stamp).is_none());
        assert!(snapshot.endpoints.is_empty());
        drop(snapshot);
        drop(owner);
        assert!(service.begin_publication().await.is_err());
        assert_eq!(service.configs.read().await.unsettled, Some(id));
        Ok(())
    }

    #[tokio::test]
    async fn failed_initialization_cannot_publish_a_partial_change() {
        let service = crate::runtime::tests::test_state().webhooks();
        service.db.close().await;
        assert!(service.reload().await.is_err());
        assert!(service.publish_change(Uuid::new_v4(), None).await.is_err());
        let snapshot = service.configs.read().await;
        assert!(!snapshot.ready);
        assert!(snapshot.endpoints.is_empty());
    }

    #[tokio::test]
    async fn database_failures_are_not_anonymous_webhook_events() {
        let service = crate::runtime::tests::test_state().webhooks();
        service.db.close().await;
        assert!(matches!(load_user_dto(&service.db, None).await, Ok(None)));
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
        let tracked = emby_core::concurrency::lock_unpoisoned(&service.auth_fail_seen);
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
        let mut queues = Deliveries::default();
        let updated_at = Utc::now();
        for idx in 0..=1000 {
            let mut payload = build_test_payload("Linlang", "srv");
            payload.event = if idx == 0 {
                "playback.start"
            } else {
                "library.deleted"
            }
            .into();
            payload.title = format!("item-{idx}");
            let Some(body) = EncodedPayload::new(&payload) else {
                panic!("fixture exceeds limit")
            };
            queues.push(ep, updated_at, Arc::new(body));
        }
        assert_eq!(queues.count, 1001);
        for idx in 0..=1000 {
            assert_eq!(queues.ready.pop_front(), Some(ep));
            let head = &queues.endpoints[&ep].items[0].body;
            assert_eq!(
                head.event,
                if idx == 0 {
                    "playback.start"
                } else {
                    "library.deleted"
                }
            );
            assert!(head.json.contains(&format!(r#""Title":"item-{idx}""#)));
            queues.advance(ep);
        }
        assert!(queues.endpoints.is_empty());
        assert_eq!((queues.count, queues.bytes), (0, 0));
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
        snapshot.ready = true;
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
    fn endpoint_rotation_keeps_one_ready_entry_per_key() {
        let mut queues = Deliveries::default();
        let ids: Vec<_> = (0..9).map(|_| Uuid::new_v4()).collect();
        for id in &ids {
            for _ in 0..3 {
                queues.push(
                    *id,
                    Utc::now(),
                    Arc::new(EncodedPayload {
                        event: "x".into(),
                        json: "{}".into(),
                    }),
                );
            }
        }
        for id in ids.iter().cycle().take(27) {
            assert_eq!(queues.ready.pop_front(), Some(*id));
            queues.advance(*id);
        }
        assert!(queues.ready.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn cooldown_parks_only_one_endpoint_and_invalidates_on_edit() -> anyhow::Result<()> {
        let cfg = Arc::new(sample_config());
        let id = cfg.id;
        let mut live = ConfigSnapshot::default();
        live.endpoints.insert(id, cfg.clone());
        let mut queues = Deliveries::default();
        let body = Arc::new(EncodedPayload {
            event: "x".into(),
            json: "{}".into(),
        });
        queues.push(id, cfg.updated_at, body.clone());
        let other = Uuid::new_v4();
        queues.push(other, cfg.updated_at, body);
        assert_eq!(queues.ready.pop_front(), Some(id));
        let mut headers = HeaderMap::new();
        headers.insert(reqwest::header::RETRY_AFTER, "120".parse()?);
        let attempt = Attempt {
            record: delivery_record(&cfg, "x", String::new(), Some(429), false, 1, None),
            retryable: true,
            cooldown: retry_after(&headers),
        };
        assert!(queues.park(id, &live, &attempt));
        assert_eq!(queues.ready.pop_front(), Some(other));
        queues.advance(other);
        tokio::time::advance(Duration::from_secs(119)).await;
        queues.wake_due(Deadline::now());
        assert!(queues.ready.is_empty());
        tokio::time::advance(Duration::from_secs(1)).await;
        queues.wake_due(Deadline::now());
        assert_eq!(queues.ready.pop_front(), Some(id));
        assert!(queues.park(id, &live, &attempt));
        live.endpoints.remove(&id);
        queues.retire_stale(&live);
        assert_eq!(queues.ready.pop_front(), Some(id));
        assert!(!queues.park(id, &live, &attempt));
        Ok(())
    }

    #[tokio::test]
    async fn proxy_snapshot_routes_lan_directly_and_preserves_the_http_authority()
    -> anyhow::Result<()> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;
        let lan = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = TcpListener::bind("127.0.0.1:0").await?;
        let proxy_url = format!("http://{}", proxy.local_addr()?);
        let snapshot = HttpClientSnapshot {
            client: delivery_builder(
                reqwest::Client::builder().proxy(reqwest::Proxy::all(&proxy_url)?),
            )
            .build()?,
            has_proxy: true,
            proxy_url: Some(proxy_url),
        };
        let host = "receiver.invalid";
        let authority = format!("{host}:{}", lan.local_addr()?.port());
        let url = format!("http://{authority}/hook");
        for (address, listener, path) in [
            ("127.0.0.1:0", &lan, "/hook"),
            ("198.18.0.1:0", &proxy, url.as_str()),
        ] {
            let client = route_client(snapshot.clone(), host, &[address.parse()?])
                .map_err(anyhow::Error::msg)?;
            let receiver = async {
                let (socket, _) = listener.accept().await?;
                let mut reader = BufReader::new(socket);
                let mut request = String::new();
                while !request.ends_with("\r\n\r\n") {
                    anyhow::ensure!(reader.read_line(&mut request).await? > 0);
                }
                assert!(request.starts_with(&format!("POST {path} HTTP/1.1")));
                assert!(
                    request
                        .to_ascii_lowercase()
                        .contains(&format!("host: {authority}\r\n"))
                );
                reader
                    .get_mut()
                    .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
                    .await?;
                Ok::<_, anyhow::Error>(())
            };
            let send = async {
                assert_eq!(client.post(&url).send().await?.status(), 204);
                Ok::<_, anyhow::Error>(())
            };
            tokio::try_join!(receiver, send)?;
        }
        Ok(())
    }

    #[test]
    fn webhook_dns_requires_one_unambiguous_route() -> anyhow::Result<()> {
        let lan = "192.168.1.2:0".parse()?;
        let public = "198.18.0.1:0".parse()?;
        assert_eq!(local_route(&[lan, "[::1]:0".parse()?]), Ok(true));
        assert_eq!(local_route(&[public]), Ok(false));
        assert!(local_route(&[]).is_err());
        assert!(local_route(&[lan, public]).is_err());
        assert!(local_route(&[lan, "[::ffff:169.254.169.254]:0".parse()?]).is_err());
        let mut headers = HashMap::new();
        headers.insert("X-Token".into(), "sensitive".into());
        let headers = build_header_map(&headers).map_err(anyhow::Error::msg)?;
        assert!(headers["x-token"].is_sensitive());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn group_debounce_has_absolute_deadline_and_shared_capacity() {
        let mut queues = Deliveries::default();
        let mut groups = HashMap::new();
        let key = SeriesGroupKey {
            endpoint_id: Uuid::new_v4(),
            updated_at: Utc::now(),
            library_id: 1,
            series_id: 2,
        };
        let now = Deadline::now();
        for item in 0..8 {
            queues.group(&mut groups, key, item);
            tokio::time::advance(Duration::from_secs(4)).await;
        }
        assert_eq!(groups[&key].flush_at, now + MAX_GROUP_AGE);
        for item in 0..=MAX_PER_ENDPOINT_QUEUE {
            queues.group(&mut groups, key, item as i64);
        }
        assert_eq!(queues.count, MAX_PER_ENDPOINT_QUEUE);
    }
}
