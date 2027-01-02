//! Notification publication, batching, per-endpoint FIFO delivery, retries and history.

use crate::artwork::{assets::Artwork, remote::RemoteImages};
use crate::error::{AppResult, transient_http_status, transient_http_transport};
use crate::runtime::{LibraryEvents, RuntimeConfigStore};
use chrono::{DateTime, Utc};
use emby_core::concurrency::lock_unpoisoned;
use emby_core::outbound::OutboundPolicy;
use emby_core::webhook::{UserWebhookKind, WebhookEvent};
use emby_db::models::{MediaItemRow, UserNotificationRow};
pub use emby_dto::admin::{WebhookDeliveryRecord, WebhookTestResult};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::{RwLock, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, info, warn};
use uuid::Uuid;

use super::payload::{
    NotificationSessionInfo, NotificationUserDto, PlaybackDetails, build_admin_payload,
    build_confirmation_payload, build_group_payload, build_library_deleted_payload,
    build_library_new_item_payload, build_playback_payload, build_startup_payload,
    build_task_payload, build_test_payload, build_user_data_payload, build_user_event_payload,
    build_wash_payload,
};
use super::queue::{
    Attempt, Deliveries, DeliveryJob, EncodedPayload, MAX_GLOBAL_QUEUE, PendingSeriesGroup,
    SeriesGroupKey, TelegramDeliveryJob,
};
use super::telegram::batching::{
    ArchiveBatch, ReadyTelegramJob, RecentSeriesMessage, SeriesBatchKey, TelegramCoalescer,
    TelegramEnqueueItem, TelegramItemKind,
};
use super::telegram::config::telegram_outbound_policy;
use super::telegram::dispatch::{
    SeriesCacheUpdate, TelegramDispatchDeps, TelegramWorkerFeedback, execute_telegram_job,
    send_telegram_test,
};
use super::telegram::rate_limit::ChatThrottle;
use super::{EndpointTarget, NotificationEndpoint, WebhookTarget};
use crate::http_client::{HttpClientSnapshot, ProxyHttpClientCache};
use crate::webhooks::catalog::{DEFAULT_SERVER_NAME, NOTIFIER_KEY};
use tokio::time::Instant as Deadline;

const DELIVERY_LOG_CAPACITY: usize = 50;
const MAX_CONCURRENT_DELIVERIES: usize = 4;
const HTTP_TIMEOUT: Duration = Duration::from_secs(15);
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
        if event_id
            .split_once('.')
            .is_some_and(|(category, _)| category.eq_ignore_ascii_case("archive"))
            && library_id.is_none()
        {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mutation {
    Destination(Uuid),
    Owner(Uuid),
}

#[derive(Default)]
pub(super) struct ConfigSnapshot {
    ready: bool,
    unsettled: Option<Mutation>,
    pub(super) endpoints: HashMap<Uuid, Arc<NotificationEndpoint>>,
}

impl ConfigSnapshot {
    fn subscribers(&self, event: &WebhookEvent) -> Vec<Arc<NotificationEndpoint>> {
        let library_id = event.library_id();
        let (user_id, device_id) = match event {
            WebhookEvent::Playback {
                user_id, device_id, ..
            } => (*user_id, Some(device_id.as_str())),
            WebhookEvent::ItemUserData {
                user_id, device_id, ..
            } => (Some(*user_id), Some(device_id.as_str())),
            WebhookEvent::User {
                user_id, device_id, ..
            } => (*user_id, device_id.as_deref()),
            WebhookEvent::LibraryNew { .. }
            | WebhookEvent::LibraryDeleted { .. }
            | WebhookEvent::ArchiveWashed { .. }
            | WebhookEvent::ArchiveNeedsConfirmation { .. }
            | WebhookEvent::ScheduledTask { .. }
            | WebhookEvent::AdminNotification { .. }
            | WebhookEvent::SystemStartup => (None, None),
        };
        let event_id = event.event_id();
        self.endpoints
            .values()
            .filter(|cfg| cfg.matches_event(event_id, user_id, library_id, device_id))
            .cloned()
            .collect()
    }

    pub(super) fn live(
        &self,
        id: Uuid,
        updated_at: DateTime<Utc>,
    ) -> Option<&Arc<NotificationEndpoint>> {
        self.endpoints
            .get(&id)
            .filter(|cfg| cfg.updated_at == updated_at)
    }
}

#[derive(Default)]
struct DispatchState {
    groups: HashMap<SeriesGroupKey, PendingSeriesGroup>,
    queues: Deliveries,
    coalescer: TelegramCoalescer,
    drain: Option<Deadline>,
}

impl DispatchState {
    fn start_drain(&mut self, throttle: &StdMutex<ChatThrottle>) {
        self.drain = Some(Deadline::now() + Duration::from_secs(5));
        self.coalescer.clear_all();
        lock_unpoisoned(throttle).clear();
        self.queues.drop_pending_telegram_on_shutdown();
    }

    fn finished(&self, workers: &JoinSet<Attempt>, rx: &mpsc::Receiver<WebhookEvent>) -> bool {
        self.drain.is_some()
            && workers.is_empty()
            && self.queues.count == 0
            && self.groups.is_empty()
            && rx.is_empty()
    }

    fn deadline(&self) -> Option<Deadline> {
        let telegram = if self.drain.is_none() {
            self.coalescer.next_deadline()
        } else {
            None
        };
        self.groups
            .values()
            .map(|group| group.flush_at)
            .chain(telegram)
            .chain(self.queues.next_wakeup())
            .chain(self.drain)
            .min()
    }

    fn take_due_group(&mut self, now: Deadline) -> Option<(SeriesGroupKey, PendingSeriesGroup)> {
        let key = self
            .groups
            .iter()
            .filter(|(_, group)| group.flush_at <= now || self.drain.is_some())
            .min_by_key(|(key, group)| (group.order, key.series_id, key.endpoint_id))
            .map(|(key, _)| *key)?;
        let group = self.groups.remove(&key)?;
        self.queues.release_group(key.endpoint_id, group.seen.len());
        Some((key, group))
    }

    fn invalidate(&mut self, snapshot: &ConfigSnapshot) {
        self.queues.invalidate(snapshot, &mut self.groups);
        self.coalescer
            .invalidate(|id, rev| snapshot.live(id, rev).is_some());
    }

    fn enqueue_ready(&mut self, id: Uuid, rev: DateTime<Utc>, ready: ReadyTelegramJob) {
        let ext_ep = self.coalescer.endpoint_pending_units(id);
        let ext_global = self.coalescer.pending_units();
        match ready {
            ReadyTelegramJob::SeriesBatch {
                library_id,
                series_entity_id,
                version_ids,
                overflow_count,
            } => self.queues.push_or_merge_telegram_series(
                SeriesBatchKey {
                    endpoint_id: id,
                    updated_at: rev,
                    library_id,
                    series_entity_id,
                },
                version_ids,
                overflow_count,
                ext_ep,
                ext_global,
            ),
            job => self
                .queues
                .push_telegram(id, rev, job.into(), ext_ep, ext_global),
        };
    }
}

fn recent_for_job(
    coalescer: &TelegramCoalescer,
    endpoint: &NotificationEndpoint,
    job: &DeliveryJob,
    now: Deadline,
) -> Option<RecentSeriesMessage> {
    let DeliveryJob::Telegram { job, .. } = job else {
        return None;
    };
    let key = job.edit_key(endpoint)?;
    let minutes = endpoint.target.as_telegram()?.edit_window_minutes;
    let window = Duration::from_secs(u64::from(minutes) * 60);
    coalescer.lookup_recent_series(&key, window, now).cloned()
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
    artwork: Artwork,
    remote_images: RemoteImages,
    telegram_http_client: Arc<ProxyHttpClientCache>,
    telegram_loopback_http_client: Arc<ProxyHttpClientCache>,
    allow_loopback_telegram: AtomicBool,
    shutting_down: AtomicBool,
    chat_throttle: Arc<StdMutex<ChatThrottle>>,
    chat_released: Arc<tokio::sync::Notify>,
    auth_fail_seen: Arc<StdMutex<HashMap<String, Instant>>>,
}

impl crate::runtime::ServiceFactory {
    pub fn webhooks(&self) -> WebhookService {
        let remote = self.remote_images();
        let artwork = self.artwork(remote.clone());
        self.webhooks_with_artwork(artwork, remote)
    }

    pub fn webhooks_with_artwork(
        &self,
        artwork: Artwork,
        remote_images: RemoteImages,
    ) -> WebhookService {
        WebhookService {
            artwork,
            remote_images,
            telegram_http_client: Arc::new(ProxyHttpClientCache::new()),
            telegram_loopback_http_client: Arc::new(ProxyHttpClientCache::new()),
            allow_loopback_telegram: AtomicBool::new(false),
            shutting_down: AtomicBool::new(false),
            chat_throttle: Arc::new(StdMutex::new(ChatThrottle::new())),
            chat_released: Arc::new(tokio::sync::Notify::new()),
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
    pub(super) fn telegram_policy(&self) -> OutboundPolicy {
        if self.allow_loopback_telegram.load(Ordering::Acquire) {
            OutboundPolicy::AllowLoopbackForTests
        } else {
            telegram_outbound_policy()
        }
    }

    #[cfg(feature = "test-support")]
    pub fn allow_loopback_telegram_for_tests(&self) {
        self.allow_loopback_telegram.store(true, Ordering::Release);
    }

    pub async fn reload(&self) -> AppResult<()> {
        let _owner = self.publication.lock().await;
        self.reload_owned().await
    }

    // All reloads, including a later retry, must first rule out a commit
    // still in progress. Never hold the snapshot lock across either query.
    async fn reload_owned(&self) -> AppResult<()> {
        let unsettled = self.configs.read().await.unsettled;
        match unsettled {
            Some(Mutation::Destination(id)) => {
                emby_db::repo::notifications::check_destination_settled(&self.db, id).await?;
            }
            Some(Mutation::Owner(id)) => {
                emby_db::repo::notifications::check_owner_settled(&self.db, id).await?;
            }
            None => {}
        }
        let rows = emby_db::repo::notifications::list_enabled(&self.db).await?;
        let mut endpoints = HashMap::new();
        let mut has_deleted = false;
        for row in &rows {
            match NotificationEndpoint::from_row_with_policy(row, self.telegram_policy()) {
                Ok(cfg) => {
                    has_deleted |= cfg.event_ids.contains("library.deleted");
                    endpoints.insert(cfg.id, Arc::new(cfg));
                }
                Err(error) => warn!(%error, "Disabled invalid notification in delivery snapshot"),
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
            has_deleted, "Reloaded enabled notification configurations"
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
    pub(crate) async fn begin_publication(&self) -> AppResult<tokio::sync::MutexGuard<'_, ()>> {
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
        self.persist_change(Mutation::Destination(id), write).await
    }

    /// The deletion owner takes begin_publication before opening its database
    /// transaction. This avoids waiting for a webhook save holding a foreign key.
    pub(crate) async fn commit_owner_deletion(
        &self,
        owner: Uuid,
        commit: impl Future<Output = emby_db::DbResult<()>>,
    ) -> AppResult<()> {
        self.persist_change(Mutation::Owner(owner), commit).await
    }

    fn notify_change(&self, snapshot: &ConfigSnapshot) {
        self.events.set_deleted_webhook_subscribers(
            snapshot
                .endpoints
                .values()
                .any(|cfg| cfg.event_ids.contains("library.deleted")),
        );
        self.changed.notify_one();
    }

    async fn persist_change<T>(
        &self,
        mutation: Mutation,
        write: impl Future<Output = emby_db::DbResult<T>>,
    ) -> AppResult<T> {
        {
            let mut snapshot = self.configs.write().await;
            match mutation {
                Mutation::Destination(id) => {
                    snapshot.endpoints.remove(&id);
                }
                Mutation::Owner(owner) => snapshot
                    .endpoints
                    .retain(|_, cfg| cfg.user_id != Some(owner)),
            }
            self.notify_change(&snapshot);
        }
        match write.await {
            Ok(result) => Ok(result),
            Err(error) => {
                // Never replay a mutation. Unaffected endpoints can continue
                // serving while a lost acknowledgement is reconciled.
                {
                    let mut snapshot = self.configs.write().await;
                    snapshot.ready = false;
                    snapshot.unsettled = Some(mutation);
                }
                if let Err(reload) = self.reload_owned().await {
                    tracing::error!(%reload, "Retired webhooks remain disabled after uncertain mutation");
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
            .then(|| NotificationEndpoint::from_row_with_policy(row, self.telegram_policy()))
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
            .map(|row| NotificationEndpoint::from_row_with_policy(row, self.telegram_policy()))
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
        self.notify_change(&snapshot);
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
        let literal_ip = host.trim_matches(['[', ']']).parse::<IpAddr>().ok();
        if !snapshot.has_proxy {
            if let Some(ip) = literal_ip {
                local_route(&[SocketAddr::new(ip, 0)]).map_err(|error| (error, false))?;
            }
            return Ok(snapshot.client);
        }
        // Probe local DNS when an explicit proxy is configured so LAN targets
        // stay direct, while public domains still route via the proxy even when
        // the container has no local public DNS.
        let lookup = if let Some(ip) = literal_ip {
            Ok(vec![SocketAddr::new(ip, 0)])
        } else {
            lookup_webhook_host(host).await
        };
        route_webhook_lookup(snapshot, host, lookup)
    }

    pub(super) fn telegram_deps(&self) -> TelegramDispatchDeps<'_> {
        let telegram_policy = self.telegram_policy();
        let telegram_http_client = match telegram_policy {
            OutboundPolicy::PublicOnly => &self.telegram_http_client,
            OutboundPolicy::AllowLoopbackForTests => &self.telegram_loopback_http_client,
        };
        TelegramDispatchDeps {
            db: &self.db,
            artwork: &self.artwork,
            remote_images: &self.remote_images,
            runtime_config: &self.runtime_config,
            telegram_http_client,
            telegram_policy,
            configs: &self.configs,
            shutting_down: &self.shutting_down,
        }
    }

    /// Tests use the validated request, including disabled saved endpoints.
    pub(super) async fn send_test(&self, endpoint: &NotificationEndpoint) -> WebhookTestResult {
        let server_name = current_server_name(self).await;
        let (result, record) = match &endpoint.target {
            EndpointTarget::Telegram(target) => {
                send_telegram_test(
                    &self.telegram_deps(),
                    &self.chat_throttle,
                    &self.chat_released,
                    endpoint,
                    target,
                    &server_name,
                )
                .await
            }
            EndpointTarget::Webhook(webhook) => {
                let payload = build_test_payload(&server_name, &self.server_id);
                let Some(body) = EncodedPayload::new(&payload) else {
                    return webhook_test_failure("Webhook test payload too large".into());
                };
                let attempt = self.attempt(endpoint, webhook, &body, false).await;
                let Some(record) = attempt.record else {
                    return webhook_test_failure("Webhook test skipped".into());
                };
                (test_result(&record), Some(record))
            }
        };
        if let Some(record) = record {
            self.record_delivery(record);
        }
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

    fn begin_drain(&self, state: &mut DispatchState) {
        self.shutting_down.store(true, Ordering::Release);
        state.start_drain(&self.chat_throttle);
    }

    /// A single owner serializes admission, per-endpoint delivery and completion.
    pub fn spawn_dispatcher(
        self: Arc<Self>,
        mut rx: mpsc::Receiver<WebhookEvent>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mirror_service = Arc::clone(&self);
            let mut mirror_shutdown = shutdown_rx.clone();
            let shutdown_mirror = tokio::spawn(async move {
                wait_for_shutdown(&mut mirror_shutdown).await;
                mirror_service.shutting_down.store(true, Ordering::Release);
            });
            self.initialize(&mut shutdown_rx).await;
            let mut state = DispatchState::default();
            let mut workers = JoinSet::new();
            loop {
                if state.drain.is_none()
                    && ((rx.is_closed() && rx.is_empty())
                        || *shutdown_rx.borrow()
                        || shutdown_rx.has_changed().is_err())
                {
                    self.begin_drain(&mut state);
                    rx.close();
                }
                if state.drain.is_some_and(|end| Deadline::now() >= end) {
                    break;
                }
                self.dispatch_due(&mut state, &mut workers).await;
                if state.drain.is_some() && !state.groups.is_empty() {
                    continue;
                }
                if state.finished(&workers, &rx) {
                    break;
                }
                self.wait_for_work(&mut state, &mut workers, &mut rx, &mut shutdown_rx)
                    .await;
            }
            shutdown_mirror.abort();
            info!(
                remaining = state.queues.count,
                "Notification dispatcher stopped"
            );
        })
    }

    async fn wait_for_work(
        &self,
        state: &mut DispatchState,
        workers: &mut JoinSet<Attempt>,
        rx: &mut mpsc::Receiver<WebhookEvent>,
        shutdown_rx: &mut watch::Receiver<bool>,
    ) {
        let deadline = state.deadline();
        tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown_rx), if state.drain.is_none() => {
                self.begin_drain(state);
                rx.close();
            }
            Some(joined) = workers.join_next_with_id(), if !workers.is_empty() => {
                self.finish_delivery(state, joined).await;
            }
            _ = self.retry_load.notified(), if state.drain.is_none() => {
                self.initialize(shutdown_rx).await;
            }
            _ = self.changed.notified() => {
                let snapshot = self.configs.read().await;
                state.invalidate(&snapshot);
            }
            _ = self.chat_released.notified() => {}
            _ = async {
                if let Some(end) = deadline {
                    tokio::time::sleep_until(end).await;
                }
            }, if deadline.is_some() => {}
            maybe_event = rx.recv(), if state.drain.is_none() || !rx.is_empty() => {
                if let Some(event) = maybe_event {
                    if let Err(error) = self.handle_event(event, state).await {
                        warn!(%error, "Failed to load notification event data");
                    }
                } else {
                    self.begin_drain(state);
                }
            }
        }
    }

    async fn dispatch_due(
        self: &Arc<Self>,
        state: &mut DispatchState,
        workers: &mut JoinSet<Attempt>,
    ) {
        if let Some((key, group)) = state.take_due_group(Deadline::now()) {
            self.flush_series_group(key, group, state).await;
        }
        if state.drain.is_none() {
            self.flush_telegram(state, Deadline::now()).await;
        }
        self.pump_deliveries(&mut state.queues, &state.coalescer, workers)
            .await;
    }

    async fn flush_telegram(&self, state: &mut DispatchState, now: Deadline) {
        if state.coalescer.pending_units() == 0 && !state.queues.has_pending_archives() {
            return;
        }
        let ready = {
            let snapshot = self.configs.read().await;
            state
                .queues
                .flush_archives(now, &snapshot, &state.coalescer);
            state.coalescer.flush_all_due(
                now,
                |id, rev| snapshot.live(id, rev).is_some(),
                |id, rev, library, series, versions, overflow| {
                    state.queues.try_merge_pending_telegram_series(
                        id, rev, library, series, versions, overflow,
                    )
                },
            )
        };
        for (id, rev, job) in ready {
            state.enqueue_ready(id, rev, job);
        }
    }

    async fn pump_deliveries(
        self: &Arc<Self>,
        queues: &mut Deliveries,
        coalescer: &TelegramCoalescer,
        workers: &mut JoinSet<Attempt>,
    ) {
        let snapshot = self.configs.read().await;
        let now = Deadline::now();
        queues.wake_due(now);
        queues.wake_released_chats(&self.chat_throttle);
        while workers.len() < MAX_CONCURRENT_DELIVERIES {
            let next = queues.next_ready(&snapshot, &self.chat_throttle, now);
            let Some((endpoint, job, reservation)) = next else {
                break;
            };
            // The previous worker's feedback is applied before advancing this FIFO.
            let recent = recent_for_job(coalescer, &endpoint, &job, now);
            let id = endpoint.id;
            let service = Arc::clone(self);
            let chat_key = reservation.as_ref().map(|guard| guard.chat_key().clone());
            let task = workers.spawn(async move {
                let _reservation = reservation;
                service.execute_job(&endpoint, job, recent).await
            });
            queues.started(task.id(), id, chat_key);
        }
    }

    async fn execute_job(
        &self,
        endpoint: &NotificationEndpoint,
        job: DeliveryJob,
        recent: Option<RecentSeriesMessage>,
    ) -> Attempt {
        match (&endpoint.target, job) {
            (EndpointTarget::Webhook(webhook), DeliveryJob::Webhook(body)) => {
                self.attempt(endpoint, webhook, &body, true).await
            }
            (
                EndpointTarget::Telegram(target),
                DeliveryJob::Telegram {
                    job,
                    force_text_only,
                },
            ) => {
                let name = current_server_name(self).await;
                execute_telegram_job(
                    &self.telegram_deps(),
                    endpoint,
                    target,
                    &job,
                    force_text_only,
                    recent,
                    &name,
                )
                .await
            }
            _ => {
                warn!(id = %endpoint.id, "Discarding job with mismatched notification channel");
                Attempt::skipped()
            }
        }
    }

    async fn finish_delivery(
        &self,
        state: &mut DispatchState,
        mut joined: Result<(tokio::task::Id, Attempt), tokio::task::JoinError>,
    ) {
        let snapshot = self.configs.read().await;
        if let Ok((_, attempt)) = &mut joined
            && let Some(feedback) = attempt.telegram.take()
        {
            if state.drain.is_some() {
                // A late 429 must not re-arm a cleared chat or park the drain.
                attempt.retryable = false;
            } else {
                self.apply_feedback(&mut state.coalescer, &snapshot, feedback);
            }
        }
        if let Some(record) = state.queues.finish(joined, &snapshot) {
            self.record_delivery(record);
        }
    }

    fn apply_feedback(
        &self,
        coalescer: &mut TelegramCoalescer,
        snapshot: &ConfigSnapshot,
        feedback: TelegramWorkerFeedback,
    ) {
        feedback.update_throttle(&mut lock_unpoisoned(&self.chat_throttle), Deadline::now());
        match feedback.series_update {
            SeriesCacheUpdate::Record(key, message)
                if snapshot.live(key.endpoint_id, key.updated_at).is_some() =>
            {
                coalescer.record_sent_series(key, message);
            }
            SeriesCacheUpdate::Evict(key) => {
                coalescer.evict_recent_series(&key);
            }
            SeriesCacheUpdate::Record(..) | SeriesCacheUpdate::None => {}
        }
    }

    async fn attempt(
        &self,
        config: &NotificationEndpoint,
        webhook: &WebhookTarget,
        body: &EncodedPayload,
        live: bool,
    ) -> Attempt {
        let start = Instant::now();
        let result = self.send(config, webhook, body, live).await;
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
            redact_webhook_url(&webhook.url),
            status,
            error.is_none(),
            start.elapsed().as_millis() as u64,
            error,
        );
        Attempt {
            record: Some(record),
            retryable,
            cooldown,
            photo_permanently_rejected: false,
            telegram: None,
        }
    }

    async fn send(
        &self,
        config: &NotificationEndpoint,
        webhook: &WebhookTarget,
        body: &EncodedPayload,
        live: bool,
    ) -> Result<reqwest::Response, (&'static str, bool)> {
        let url = validate_webhook_url(&webhook.url).map_err(|_| ("Invalid webhook URL", false))?;
        let headers = build_header_map(&webhook.custom_headers)
            .map_err(|_| ("Invalid webhook headers", false))?;
        let client = self.http_client(&url).await?;
        let mut req = client.post(url).headers(headers);
        if webhook.enable_multipart_form_data {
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

    fn skip_event(&self, event: &WebhookEvent) -> bool {
        match event {
            WebhookEvent::ArchiveNeedsConfirmation { pending_count, .. } => *pending_count == 0,
            WebhookEvent::LibraryDeleted { items, .. } => items.is_empty(),
            WebhookEvent::User {
                kind: UserWebhookKind::AuthenticationFailed,
                user_name,
                remote_end_point,
                ..
            } => self.should_rate_limit_auth_failure(user_name, remote_end_point.as_deref()),
            _ => false,
        }
    }

    async fn handle_event(
        &self,
        event: WebhookEvent,
        state: &mut DispatchState,
    ) -> emby_db::DbResult<()> {
        let subscribers = self.configs.read().await.subscribers(&event);
        if subscribers.is_empty() || self.skip_event(&event) {
            return Ok(());
        }
        let (webhooks, mut telegram): (Vec<_>, Vec<_>) = subscribers
            .into_iter()
            .partition(|endpoint| endpoint.target.as_webhook().is_some());
        if state.drain.is_some() {
            telegram.clear();
            if webhooks.is_empty() {
                return Ok(());
            }
        }
        if let WebhookEvent::LibraryNew {
            library_id,
            item_ids,
        } = event
        {
            enqueue_new_items(self, library_id, item_ids, &webhooks, &telegram, state).await;
            return Ok(());
        }
        if webhooks.is_empty() {
            enqueue_telegram_event(state, &telegram, event);
            return Ok(());
        }
        if !telegram.is_empty() {
            enqueue_telegram_event(state, &telegram, event.clone());
        }
        self.handle_webhook_event(event, webhooks, state).await
    }

    async fn handle_webhook_event(
        &self,
        event: WebhookEvent,
        mut subscribers: Vec<Arc<NotificationEndpoint>>,
        state: &mut DispatchState,
    ) -> emby_db::DbResult<()> {
        let server_name = current_server_name(self).await;
        let server_id = &self.server_id;
        let payload = match event {
            WebhookEvent::LibraryNew { .. } => return Ok(()),
            WebhookEvent::ArchiveWashed {
                library_id,
                item_id,
                series_id,
                summary,
            } => build_wash_payload(
                library_id,
                item_id,
                series_id,
                &summary,
                &server_name,
                server_id,
            ),
            WebhookEvent::ArchiveNeedsConfirmation {
                library_id,
                task_id,
                task_name,
                pending_count,
                reason_counts,
            } => build_confirmation_payload(
                library_id,
                task_id,
                &task_name,
                pending_count,
                &reason_counts,
                &server_name,
                server_id,
            ),
            WebhookEvent::LibraryDeleted { items, .. } => {
                for summary in &items {
                    if state.queues.full_for_all(&subscribers, &state.coalescer) {
                        warn!("Webhook queue at capacity, dropping remaining deletions");
                        break;
                    }
                    let payload = build_library_deleted_payload(summary, &server_name, server_id);
                    state
                        .queues
                        .broadcast(&subscribers, &payload, &state.coalescer);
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
                    PlaybackDetails {
                        position_ticks,
                        played_to_completion,
                        play_session_id,
                        media_source_id,
                    },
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
            } => build_user_event_payload(
                kind,
                user_id,
                &user_name,
                NotificationSessionInfo {
                    device_name,
                    client: client_name,
                    device_id,
                    remote_end_point,
                    application_version: None,
                    id: None,
                },
                &server_name,
                server_id,
            ),
            WebhookEvent::ScheduledTask {
                kind,
                task_id: _,
                task_name,
                task_key,
                error_message,
            } => build_task_payload(
                kind,
                task_name,
                task_key,
                error_message,
                &server_name,
                server_id,
            ),
            WebhookEvent::AdminNotification {
                name,
                description,
                image_url: _,
                url,
                level,
            } => build_admin_payload(name, description, url, level, &server_name, server_id),
            WebhookEvent::SystemStartup => build_startup_payload(&server_name, server_id),
        };
        state
            .queues
            .broadcast(&subscribers, &payload, &state.coalescer);
        Ok(())
    }

    async fn load_event_item(
        &self,
        item_id: i64,
        library_id: Option<i64>,
        subscribers: &mut Vec<Arc<NotificationEndpoint>>,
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
        state: &mut DispatchState,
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
            build_group_payload(&row, count, &server_name, server_id)
        };
        if let Some(body) = EncodedPayload::new(&payload) {
            state.queues.push(
                key.endpoint_id,
                key.updated_at,
                Arc::new(body),
                &state.coalescer,
            );
        }
    }
}

fn retain_item_subscribers(
    subscribers: &mut Vec<Arc<NotificationEndpoint>>,
    event_library_id: Option<i64>,
    actual_library_id: i64,
) {
    match event_library_id {
        Some(id) if id != actual_library_id => subscribers.clear(),
        Some(_) => {}
        None => subscribers.retain(|cfg| cfg.matches_library(actual_library_id)),
    }
}

fn enqueue_telegram_event(
    state: &mut DispatchState,
    subscribers: &[Arc<NotificationEndpoint>],
    event: WebhookEvent,
) {
    let event = super::telegram::batching::prepare_telegram_event(event);
    for endpoint in subscribers {
        if let Some(batch) = ArchiveBatch::new(endpoint, Arc::clone(&event)) {
            state
                .queues
                .enqueue_archive(endpoint, batch, &state.coalescer);
            continue;
        }
        state.queues.push_telegram(
            endpoint.id,
            endpoint.updated_at,
            TelegramDeliveryJob::GenericEvent {
                event: Arc::clone(&event),
            },
            state.coalescer.endpoint_pending_units(endpoint.id),
            state.coalescer.pending_units(),
        );
    }
}

fn telegram_room(state: &DispatchState, id: Uuid) -> bool {
    state.queues.has_room_for_coalescer(
        id,
        state.coalescer.endpoint_pending_units(id),
        state.coalescer.pending_units(),
    )
}

fn enqueue_telegram_item(
    state: &mut DispatchState,
    subscribers: &[Arc<NotificationEndpoint>],
    row: &MediaItemRow,
) {
    let Some(item_type) = TelegramItemKind::from_media_type(&row.r#type) else {
        return;
    };
    let item = TelegramEnqueueItem {
        version_id: row.id,
        entity_id: row.entity_id,
        library_id: row.library_id,
        item_type,
        series_entity_id: row.series_entity_id,
    };
    let now = Deadline::now();
    for endpoint in subscribers {
        if telegram_room(state, endpoint.id)
            && let Some(target) = endpoint.target.as_telegram()
        {
            state
                .coalescer
                .enqueue_library_item(endpoint, target, item, now);
        }
    }
}

fn enqueue_webhook_item(
    state: &mut DispatchState,
    subscribers: &[Arc<NotificationEndpoint>],
    row: &MediaItemRow,
    server_name: &str,
    server_id: &str,
) {
    let mut direct = None;
    for cfg in subscribers {
        if cfg.group_items
            && row.r#type == "Episode"
            && let Some(series_id) = row.series_id
        {
            let key = SeriesGroupKey {
                endpoint_id: cfg.id,
                updated_at: cfg.updated_at,
                library_id: row.library_id,
                series_id,
            };
            state
                .queues
                .group(&mut state.groups, key, row.id, &state.coalescer);
            continue;
        }
        let body = direct.get_or_insert_with(|| {
            EncodedPayload::new(&build_library_new_item_payload(row, server_name, server_id))
                .map(Arc::new)
        });
        if let Some(body) = body {
            state
                .queues
                .push(cfg.id, cfg.updated_at, Arc::clone(body), &state.coalescer);
        }
    }
}

async fn enqueue_new_items(
    service: &WebhookService,
    library_id: i64,
    item_ids: Vec<i64>,
    webhooks: &[Arc<NotificationEndpoint>],
    telegram: &[Arc<NotificationEndpoint>],
    state: &mut DispatchState,
) {
    let server_name = current_server_name(service).await;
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
        if state.queues.full_for_all(webhooks, &state.coalescer)
            && !telegram.iter().any(|ep| telegram_room(state, ep.id))
        {
            warn!("Notification queue at capacity, dropping remaining library items");
            break;
        }
        let chunk: Vec<_> = ids.by_ref().take(500).collect();
        if chunk.is_empty() {
            break;
        }
        let rows = match load_new_items(&service.db, &chunk, library_id, webhooks).await {
            Ok(rows) => rows,
            Err(error) => {
                warn!(%error, "Failed to load items for library.new webhook");
                continue;
            }
        };
        for row in rows {
            enqueue_webhook_item(state, webhooks, &row, &server_name, &service.server_id);
            enqueue_telegram_item(state, telegram, &row);
        }
    }
}

async fn load_new_items(
    pool: &emby_db::PgPool,
    chunk: &[i64],
    library: i64,
    webhooks: &[Arc<NotificationEndpoint>],
) -> emby_db::DbResult<Vec<MediaItemRow>> {
    use emby_db::repo::items::{self, MediaItemFields};
    // A Telegram-only chunk needs just the version and canonical identities.
    let grouped = webhooks.iter().all(|cfg| cfg.group_items);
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
    if grouped && !webhooks.is_empty() {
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

pub(super) fn webhook_test_failure(error: String) -> WebhookTestResult {
    WebhookTestResult {
        ok: false,
        status_code: None,
        latency_ms: 0,
        error: Some(error),
    }
}

pub(super) fn test_result(record: &WebhookDeliveryRecord) -> WebhookTestResult {
    WebhookTestResult {
        ok: record.success,
        status_code: record.status_code,
        latency_ms: record.latency_ms,
        error: record.error.clone(),
    }
}

pub(super) fn delivery_record(
    config: &NotificationEndpoint,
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
        notifier_key: Some(config.notifier_key().to_string()),
        target_host,
        event: event.to_owned(),
        status_code,
        success,
        latency_ms,
        error,
    }
}

struct WebhookDirectDns;

impl WebhookDirectDns {
    fn validate(addresses: Vec<SocketAddr>) -> std::io::Result<reqwest::dns::Addrs> {
        local_route(&addresses).map_err(std::io::Error::other)?;
        Ok(Box::new(addresses.into_iter()))
    }
}

impl reqwest::dns::Resolve for WebhookDirectDns {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        Box::pin(async move {
            let addresses: Vec<SocketAddr> =
                tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            Self::validate(addresses).map_err(Into::into)
        })
    }
}

fn delivery_builder(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    builder
        .timeout(HTTP_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
}

fn direct_builder(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    builder.no_proxy().dns_resolver(Arc::new(WebhookDirectDns))
}

fn is_obvious_local_host(host: &str) -> bool {
    let lower = host
        .trim_matches(['[', ']'])
        .trim_end_matches('.')
        .to_ascii_lowercase();
    lower.is_empty()
        || lower == "localhost"
        || lower.ends_with(".localhost")
        || lower == "local"
        || lower.ends_with(".local")
        || lower == "internal"
        || lower.ends_with(".internal")
        || lower == "localdomain"
        || lower.ends_with(".localdomain")
        || lower == "lan"
        || lower.ends_with(".lan")
        || !lower.contains('.')
}

async fn lookup_webhook_host(host: &str) -> Result<Vec<SocketAddr>, (&'static str, bool)> {
    let addrs = tokio::time::timeout(HTTP_TIMEOUT, tokio::net::lookup_host((host, 0)))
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
        })?;
    Ok(addrs.collect())
}

fn route_webhook_lookup(
    snapshot: HttpClientSnapshot,
    host: &str,
    lookup: Result<Vec<SocketAddr>, (&'static str, bool)>,
) -> Result<reqwest::Client, (&'static str, bool)> {
    match lookup {
        Ok(addresses) => route_client(snapshot, host, &addresses).map_err(|error| (error, false)),
        Err(_) if snapshot.has_proxy && !is_obvious_local_host(host) => Ok(snapshot.client),
        Err(error) => Err(error),
    }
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
    if !snapshot.has_proxy || !local {
        return Ok(snapshot.client);
    }
    // Pin the validated set without changing the HTTP authority or TLS name.
    direct_builder(delivery_builder(reqwest::Client::builder()))
        .resolve_to_addrs(host, addresses)
        .build()
        .map_err(|_| "Cannot configure direct webhook client")
}

pub(super) fn retry_after(headers: &HeaderMap) -> Option<Duration> {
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
pub(super) fn sample_config() -> NotificationEndpoint {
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
    .into()
}

#[cfg(test)]
pub(super) fn telegram_endpoint() -> AppResult<NotificationEndpoint> {
    use super::telegram::config::parse_telegram_options_from_request;

    let options = HashMap::from([
        ("ChatId".into(), "123".into()),
        ("DebounceSeconds".into(), "5".into()),
    ]);
    let target = parse_telegram_options_from_request(
        &options,
        "123456789:AAH_fixture_token_string_123456".into(),
        OutboundPolicy::PublicOnly,
    )?;
    Ok(NotificationEndpoint {
        target: EndpointTarget::Telegram(target),
        ..sample_config()
    })
}

#[cfg(test)]
pub(super) fn wash_event(item_id: i64, series_id: Option<i64>) -> WebhookEvent {
    WebhookEvent::ArchiveWashed {
        library_id: 1,
        item_id,
        series_id,
        summary: emby_core::webhook::ArchiveWashNotification {
            committed_content_revision: 1,
            title: "Show".into(),
            media_type: if series_id.is_some() {
                "Episode"
            } else {
                "Movie"
            }
            .into(),
            season_episode: series_id.map(|_| format!("S01E{item_id:02}").into()),
            library_name: "库".into(),
            old_quality_label: "1080p".into(),
            new_quality_label: "4K".into(),
            old_score: 18.2,
            new_score: 46.8,
            old_size_bytes: Some(1_000),
            new_size_bytes: Some(4_000),
            ..Default::default()
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::webhooks::telegram::{
        batching::{EditCacheKey, STAGE_B_DEBOUNCE},
        rate_limit::PRIVATE_CHAT_INTERVAL,
    };
    use emby_core::webhook::{ItemUserDataWebhookKind, PlaybackWebhookKind};

    fn review_event(library_id: i64, task: u128) -> WebhookEvent {
        WebhookEvent::ArchiveNeedsConfirmation {
            library_id,
            task_id: Uuid::from_u128(task),
            task_name: "TV <&>".into(),
            pending_count: 2,
            reason_counts: vec![("平局".into(), 1), ("低<置信度>".into(), 1)],
        }
    }

    fn remux_event(item_id: i64, series_id: Option<i64>) -> WebhookEvent {
        let mut event = wash_event(item_id, series_id);
        if let WebhookEvent::ArchiveWashed { summary, .. } = &mut event {
            summary.committed_content_revision = 2;
            summary.old_quality_label = "4K".into();
            summary.new_quality_label = "4K Remux".into();
            summary.old_score = 46.8;
            summary.new_score = 65.0;
            summary.old_size_bytes = Some(4_000);
            summary.new_size_bytes = Some(9_000);
            summary.release_group = Some("RemuxGroup".into());
        }
        event
    }

    #[tokio::test(start_paused = true)]
    async fn successive_movie_washes_keep_http_revisions_and_coalesce_unsent_telegram()
    -> anyhow::Result<()> {
        let service = crate::runtime::tests::test_state().webhooks();
        let http = sample_config();
        let telegram = telegram_endpoint()?;
        let (http_id, telegram_id) = (http.id, telegram.id);
        for mut endpoint in [http, telegram] {
            endpoint.event_ids.insert("archive.washed".into());
            service
                .configs
                .write()
                .await
                .endpoints
                .insert(endpoint.id, Arc::new(endpoint));
        }
        let mut state = DispatchState::default();
        for event in [wash_event(11, None), remux_event(11, None)] {
            service.handle_event(event, &mut state).await?;
        }
        let mut http_jobs = state.queues.queued_jobs(http_id);
        for (revision, old, new) in [(1, "1080p", "4K"), (2, "4K", "4K Remux")] {
            let Some(DeliveryJob::Webhook(body)) = http_jobs.next() else {
                panic!("missing committed wash")
            };
            let payload: Value = serde_json::from_str(&body.json)?;
            let item = &payload["Item"];
            assert_eq!(item["Id"], "11");
            assert_eq!(item["CommittedContentRevision"], revision);
            assert_eq!(item["OldQuality"], old);
            assert_eq!(item["NewQuality"], new);
        }
        assert!(http_jobs.next().is_none());
        assert_coalesced_wash(&state, telegram_id, 0);
        Ok(())
    }

    fn assert_coalesced_wash(state: &DispatchState, id: Uuid, episodes: usize) {
        let mut jobs = state.queues.queued_jobs(id);
        let Some(DeliveryJob::Telegram {
            job: TelegramDeliveryJob::Archive(batch),
            ..
        }) = jobs.next()
        else {
            panic!("missing Telegram wash")
        };
        assert!(jobs.next().is_none());
        let WebhookEvent::ArchiveWashed {
            item_id, summary, ..
        } = batch.event.as_ref()
        else {
            panic!("expected a wash")
        };
        assert_eq!(*item_id, 11);
        assert_eq!(summary.committed_content_revision, 2);
        assert_eq!(summary.old_quality_label.as_ref(), "1080p");
        assert_eq!(summary.new_quality_label.as_ref(), "4K Remux");
        assert_eq!((summary.old_score, summary.new_score), (18.2, 65.0));
        assert_eq!(
            (summary.old_size_bytes, summary.new_size_bytes),
            (Some(1_000), Some(9_000))
        );
        assert_eq!(summary.release_group.as_deref(), Some("RemuxGroup"));
        assert_eq!(
            batch.series_message(None, Deadline::now()).total_count,
            episodes
        );
    }

    #[tokio::test(start_paused = true)]
    async fn successive_series_washes_keep_per_episode_baselines_across_windows()
    -> anyhow::Result<()> {
        let service = crate::runtime::tests::test_state().webhooks();
        let mut endpoint = telegram_endpoint()?;
        endpoint.event_ids.insert("archive.washed".into());
        let id = endpoint.id;
        service
            .configs
            .write()
            .await
            .endpoints
            .insert(id, Arc::new(endpoint));
        // Cover one window, a combined window joining a queued sibling,
        // and a second revision arriving after the first window flushed.
        for flush_after in [None, Some(10), Some(11)] {
            let mut state = DispatchState::default();
            let mut other = wash_event(10, Some(42));
            if let WebhookEvent::ArchiveWashed { summary, .. } = &mut other {
                summary.old_quality_label = "720p".into();
            }
            for (item, event) in [(10, other), (11, wash_event(11, Some(42)))] {
                service.handle_event(event, &mut state).await?;
                if flush_after == Some(item) {
                    tokio::time::advance(Duration::from_secs(5)).await;
                    service.flush_telegram(&mut state, Deadline::now()).await;
                }
            }
            service
                .handle_event(remux_event(11, Some(42)), &mut state)
                .await?;
            let due = state.deadline();
            tokio::time::advance(Duration::from_secs(1)).await;
            for replay in [remux_event(11, Some(42)), wash_event(11, Some(42))] {
                service.handle_event(replay, &mut state).await?;
                assert_eq!(state.deadline(), due);
            }
            tokio::time::advance(Duration::from_secs(4)).await;
            service.flush_telegram(&mut state, Deadline::now()).await;
            assert_coalesced_wash(&state, id, 2);
        }
        Ok(())
    }

    #[tokio::test]
    async fn archive_delivery_retries_only_failed_endpoint_and_redacts_transport_errors()
    -> anyhow::Result<()> {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let (tx, mut rx) = mpsc::channel(1);
        let service = Arc::new(
            crate::runtime::tests::test_state()
                .with_webhook_sender(tx)
                .webhooks(),
        );
        let mut ep = sample_config();
        ep.event_ids.insert("archive.washed".into());
        let EndpointTarget::Webhook(target) = &mut ep.target else {
            panic!("expected webhook")
        };
        target.url = format!("http://{}/private?token=secret", listener.local_addr()?);
        target.enable_multipart_form_data = false;
        let mut other = ep.clone();
        other.id = Uuid::new_v4();
        let EndpointTarget::Webhook(second) = &mut other.target else {
            panic!("expected webhook")
        };
        second.url = format!("http://{}/ok", listener.local_addr()?);
        for endpoint in [ep, other] {
            service
                .configs
                .write()
                .await
                .endpoints
                .insert(endpoint.id, Arc::new(endpoint));
        }
        let mut state = DispatchState::default();
        service.events.emit_webhook(wash_event(11, None));
        service.handle_event(rx.try_recv()?, &mut state).await?;
        assert_eq!(state.queues.count, 2);
        let mut workers = JoinSet::new();
        service.dispatch_due(&mut state, &mut workers).await;
        // No receiver has answered. The publisher can still complete another send.
        service.events.emit_webhook(review_event(1, 9));
        assert_eq!(rx.try_recv()?.event_id(), "archive.needs_confirmation");
        let mut failed_calls = 0;
        for round in 0..2 {
            let attempts = workers.len();
            assert_eq!(attempts, 2 - round);
            for _ in 0..attempts {
                let (socket, _) = listener.accept().await?;
                let mut reader = BufReader::new(socket);
                let mut headers = String::new();
                while !headers.ends_with("\r\n\r\n") {
                    anyhow::ensure!(reader.read_line(&mut headers).await? > 0);
                }
                let len = headers
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length: "))
                    .ok_or_else(|| anyhow::anyhow!("missing payload length"))?
                    .parse::<usize>()?;
                let mut bytes = vec![0; len];
                reader.read_exact(&mut bytes).await?;
                let payload: Value = serde_json::from_slice(&bytes)?;
                assert_eq!(payload["Event"], "archive.washed");
                assert_eq!(payload["Item"]["Id"], "11");
                let status = if headers.starts_with("POST /private") {
                    failed_calls += 1;
                    if round == 0 {
                        "503 Unavailable"
                    } else {
                        "403 Forbidden"
                    }
                } else {
                    "204 No Content"
                };
                reader
                    .get_mut()
                    .write_all(
                        format!(
                            "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        )
                        .as_bytes(),
                    )
                    .await?;
            }
            while let Some(joined) = workers.join_next_with_id().await {
                service.finish_delivery(&mut state, joined).await;
            }
            if round == 0 {
                assert_eq!(state.queues.count, 1);
                let retry_at = state
                    .queues
                    .next_wakeup()
                    .ok_or_else(|| anyhow::anyhow!("missing retry deadline"))?;
                state.queues.wake_due(retry_at);
                service.dispatch_due(&mut state, &mut workers).await;
            }
        }
        assert_eq!(failed_calls, 2);
        assert_eq!(state.queues.count, 0);
        let records = service.deliveries();
        assert_eq!(records.len(), 2);
        assert!(records.iter().any(|record| record.success));
        assert!(
            records
                .iter()
                .any(|record| record.error.as_deref() == Some("HTTP 403"))
        );
        assert!(!format!("{records:?}").contains("secret"));
        assert!(!format!("{records:?}").contains("private"));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn archive_review_coalesces_by_task_and_library_even_without_group_items()
    -> anyhow::Result<()> {
        let service = crate::runtime::tests::test_state().webhooks();
        let mut ep = telegram_endpoint()?;
        ep.group_items = false;
        ep.library_ids = HashSet::from([1, 2]);
        ep.event_ids =
            HashSet::from(["archive.needs_confirmation".into(), "archive.washed".into()]);
        service
            .configs
            .write()
            .await
            .endpoints
            .insert(ep.id, Arc::new(ep.clone()));
        let mut state = DispatchState::default();
        service.handle_event(review_event(3, 1), &mut state).await?;
        assert!(state.deadline().is_none());
        service.handle_event(review_event(1, 1), &mut state).await?;
        tokio::time::advance(Duration::from_secs(4)).await;
        for (lib, task) in [(1, 1), (1, 2), (2, 1)] {
            service
                .handle_event(review_event(lib, task), &mut state)
                .await?;
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        service.flush_telegram(&mut state, Deadline::now()).await;
        assert!(pop_ready(&service, &mut state).await.is_none());
        tokio::time::advance(Duration::from_secs(4)).await;
        service.flush_telegram(&mut state, Deadline::now()).await;
        state.queues.wake_due(Deadline::now());
        let mut counts = Vec::new();
        for job in state.queues.queued_jobs(ep.id) {
            let DeliveryJob::Telegram {
                job: TelegramDeliveryJob::Archive(batch),
                ..
            } = job
            else {
                panic!("expected archive digest")
            };
            let WebhookEvent::ArchiveNeedsConfirmation {
                library_id,
                task_id,
                pending_count,
                reason_counts,
                ..
            } = batch.event.as_ref()
            else {
                panic!("expected review")
            };
            counts.push((*library_id, task_id.as_u128(), *pending_count));
            if *pending_count == 4 {
                assert_eq!(
                    reason_counts,
                    &[("平局".into(), 2), ("低<置信度>".into(), 2)]
                );
            }
        }
        counts.sort_unstable();
        assert_eq!(counts, [(1, 1, 4), (1, 2, 2), (2, 1, 2)]);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn archive_review_has_a_hard_deadline_even_during_a_continuous_burst()
    -> anyhow::Result<()> {
        let service = crate::runtime::tests::test_state().webhooks();
        let mut ep = telegram_endpoint()?;
        ep.event_ids.insert("archive.needs_confirmation".into());
        service
            .configs
            .write()
            .await
            .endpoints
            .insert(ep.id, Arc::new(ep.clone()));
        let mut state = DispatchState::default();
        let mut empty = review_event(1, 1);
        if let WebhookEvent::ArchiveNeedsConfirmation { pending_count, .. } = &mut empty {
            *pending_count = 0;
        }
        service.handle_event(empty, &mut state).await?;
        assert!(state.deadline().is_none());
        let start = Deadline::now();
        for index in 0..8 {
            if index != 0 {
                tokio::time::advance(Duration::from_secs(4)).await;
            }
            service.handle_event(review_event(1, 1), &mut state).await?;
            service.flush_telegram(&mut state, Deadline::now()).await;
            assert!(pop_ready(&service, &mut state).await.is_none());
        }
        assert_eq!(state.deadline(), Some(start + Duration::from_secs(30)));
        tokio::time::advance(Duration::from_secs(2)).await;
        service.flush_telegram(&mut state, Deadline::now()).await;
        let Some(DeliveryJob::Telegram {
            job: TelegramDeliveryJob::Archive(batch),
            ..
        }) = pop_ready(&service, &mut state).await
        else {
            panic!("missing digest")
        };
        let card = crate::webhooks::telegram::format::render_generic_event(
            &batch.event,
            &Default::default(),
        );
        assert!(card.text.contains("<b>16</b> 个待整理文件"));
        assert!(card.text.contains("平局 × 8"));
        assert!(card.text.contains("低&lt;置信度&gt; × 8"));
        assert_eq!(state.queues.count, 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn queued_washes_never_absorb_new_arrivals_or_their_edits() -> anyhow::Result<()> {
        let service = crate::runtime::tests::test_state().webhooks();
        let mut ep = telegram_endpoint()?;
        ep.event_ids.insert("archive.washed".into());
        service
            .configs
            .write()
            .await
            .endpoints
            .insert(ep.id, Arc::new(ep.clone()));
        let mut state = DispatchState::default();
        for item in [11, 12] {
            service
                .handle_event(wash_event(item, Some(42)), &mut state)
                .await?;
            flush_episode(&service, &mut state, &ep, item).await;
            state.queues.wake_due(Deadline::now());
        }
        let jobs: Vec<_> = state
            .queues
            .queued_jobs(ep.id)
            .filter_map(|delivery| match delivery {
                DeliveryJob::Telegram { job, .. } => Some(job),
                _ => None,
            })
            .collect();
        assert_eq!(jobs.len(), 2);
        assert_ne!(jobs[0].edit_key(&ep), jobs[1].edit_key(&ep));
        assert!(jobs.iter().any(|job| matches!(
            job, TelegramDeliveryJob::SeriesBatch { version_ids, .. } if version_ids == &[11, 12]
        )));
        assert!(jobs.iter().any(|job| matches!(
            job, TelegramDeliveryJob::Archive(batch) if batch.series_message(None, Deadline::now()).total_count == 2
        )));
        Ok(())
    }

    async fn flush_episode(
        service: &WebhookService,
        state: &mut DispatchState,
        endpoint: &NotificationEndpoint,
        version_id: i64,
    ) {
        let Some(target) = endpoint.target.as_telegram() else {
            panic!("expected a Telegram target");
        };
        let item = TelegramEnqueueItem::episode(1, version_id, version_id, Some(42));
        assert!(
            state
                .coalescer
                .enqueue_library_item(endpoint, target, item, Deadline::now())
        );
        tokio::time::advance(Duration::from_secs(u64::from(target.debounce_seconds))).await;
        service.flush_telegram(state, Deadline::now()).await;
        tokio::time::advance(STAGE_B_DEBOUNCE).await;
        service.flush_telegram(state, Deadline::now()).await;
    }

    async fn pop_ready(service: &WebhookService, state: &mut DispatchState) -> Option<DeliveryJob> {
        let snapshot = service.configs.read().await;
        let now = Deadline::now();
        state.queues.wake_due(now);
        state
            .queues
            .next_ready(&snapshot, &service.chat_throttle, now)
            .map(|(_, job, _)| job)
    }

    async fn queued_chat_pair(
        service: &WebhookService,
    ) -> AppResult<(DispatchState, (String, String), Uuid)> {
        let first = telegram_endpoint()?;
        let Some(target) = first.target.as_telegram() else {
            panic!("expected Telegram");
        };
        let key = target.canonical_chat_key();
        let second_id = Uuid::new_v4();
        let second = NotificationEndpoint {
            id: second_id,
            ..first.clone()
        };
        let mut state = DispatchState::default();
        let mut snapshot = service.configs.write().await;
        for endpoint in [first, second] {
            // An empty library event lets real workers finish without DB or HTTP calls.
            let job = TelegramDeliveryJob::GenericEvent {
                event: Arc::new(WebhookEvent::LibraryNew {
                    library_id: 1,
                    item_ids: vec![],
                }),
            };
            assert!(
                state
                    .queues
                    .push_telegram(endpoint.id, endpoint.updated_at, job, 0, 0)
            );
            snapshot.endpoints.insert(endpoint.id, Arc::new(endpoint));
        }
        Ok((state, key, second_id))
    }

    #[tokio::test(start_paused = true)]
    async fn same_chat_endpoints_wait_for_completion_and_pacing() -> anyhow::Result<()> {
        let service = Arc::new(crate::runtime::tests::test_state().webhooks());
        let (mut state, key, second_id) = queued_chat_pair(&service).await?;
        let mut workers = JoinSet::new();
        service
            .pump_deliveries(&mut state.queues, &state.coalescer, &mut workers)
            .await;
        assert_eq!(workers.len(), 1);
        assert!(lock_unpoisoned(&service.chat_throttle).is_in_flight(&key));
        assert!(state.queues.next_wakeup().is_none());
        let Some(joined) = workers.join_next_with_id().await else {
            anyhow::bail!("missing first worker");
        };
        let (task, mut attempt) = joined?;
        assert!(!lock_unpoisoned(&service.chat_throttle).is_in_flight(&key));
        assert!(pop_ready(&service, &mut state).await.is_none());
        // Simulate successful HTTP feedback for the otherwise skipped test job.
        attempt.telegram = Some(TelegramWorkerFeedback {
            chat_key: key,
            is_group: false,
            attempted_send: true,
            retry_after: None,
            series_update: SeriesCacheUpdate::None,
        });
        service
            .finish_delivery(&mut state, Ok((task, attempt)))
            .await;
        assert!(pop_ready(&service, &mut state).await.is_none());
        assert_eq!(
            state.queues.next_wakeup(),
            Some(Deadline::now() + PRIVATE_CHAT_INTERVAL)
        );
        tokio::time::advance(PRIVATE_CHAT_INTERVAL).await;
        let now = Deadline::now();
        state.queues.wake_due(now);
        let snapshot = service.configs.read().await;
        let next = state
            .queues
            .next_ready(&snapshot, &service.chat_throttle, now);
        assert_eq!(next.map(|(endpoint, _, _)| endpoint.id), Some(second_id));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn panicked_worker_releases_chat_and_wakes_waiting_endpoint() -> anyhow::Result<()> {
        let service = crate::runtime::tests::test_state().webhooks();
        let (mut state, key, second_id) = queued_chat_pair(&service).await?;
        let mut workers = JoinSet::<Attempt>::new();
        let first = {
            let snapshot = service.configs.read().await;
            state
                .queues
                .next_ready(&snapshot, &service.chat_throttle, Deadline::now())
        };
        let Some((endpoint, _, Some(guard))) = first else {
            anyhow::bail!("first endpoint did not reserve its chat");
        };
        let task = workers.spawn(async move {
            let _reservation = guard;
            panic!("simulated worker panic");
        });
        state
            .queues
            .started(task.id(), endpoint.id, Some(key.clone()));
        assert!(pop_ready(&service, &mut state).await.is_none());
        let Some(joined) = workers.join_next_with_id().await else {
            anyhow::bail!("missing panicked worker");
        };
        assert!(matches!(&joined, Err(error) if error.is_panic()));
        service.finish_delivery(&mut state, joined).await;
        assert!(!lock_unpoisoned(&service.chat_throttle).is_in_flight(&key));
        let snapshot = service.configs.read().await;
        let next = state
            .queues
            .next_ready(&snapshot, &service.chat_throttle, Deadline::now());
        assert_eq!(next.map(|(endpoint, _, _)| endpoint.id), Some(second_id));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn queued_series_absorbs_stage_a_without_folding_four_movies() -> AppResult<()> {
        let service = crate::runtime::tests::test_state().webhooks();
        let endpoint = Arc::new(telegram_endpoint()?);
        let Some(target) = endpoint.target.as_telegram() else {
            panic!("expected Telegram");
        };
        service
            .configs
            .write()
            .await
            .endpoints
            .insert(endpoint.id, endpoint.clone());
        let mut state = DispatchState::default();
        flush_episode(&service, &mut state, &endpoint, 11).await;
        for id in 1..=4 {
            let movie = TelegramEnqueueItem::movie(1, id, id);
            assert!(state.coalescer.enqueue_library_item(
                &endpoint,
                target,
                movie,
                Deadline::now()
            ));
        }
        let second = TelegramEnqueueItem::episode(1, 12, 12, Some(42));
        assert!(
            state
                .coalescer
                .enqueue_library_item(&endpoint, target, second, Deadline::now())
        );
        tokio::time::advance(STAGE_B_DEBOUNCE).await;
        service.flush_telegram(&mut state, Deadline::now()).await;
        assert_eq!(state.coalescer.pending_units(), 0);
        assert_eq!(state.queues.count, 5);
        let mut jobs = state.queues.queued_jobs(endpoint.id);
        assert!(matches!(
            jobs.next(),
            Some(DeliveryJob::Telegram {
                job: TelegramDeliveryJob::SeriesBatch { version_ids, .. },
                ..
            }) if version_ids.as_slice() == [11, 12]
        ));
        for id in 1..=4 {
            assert!(matches!(
                jobs.next(),
                Some(DeliveryJob::Telegram {
                    job: TelegramDeliveryJob::Movie { version_id, .. },
                    ..
                }) if *version_id == id
            ));
        }
        Ok(())
    }

    fn confirmed_attempt(endpoint: &NotificationEndpoint, key: EditCacheKey) -> Attempt {
        let Some(target) = endpoint.target.as_telegram() else {
            panic!("expected a Telegram target");
        };
        let now = Deadline::now();
        let message = RecentSeriesMessage {
            message_id: 99,
            has_photo: false,
            sent_at: now,
            last_updated_at: now,
            merged_spans: vec![],
            merged_entity_ids: HashSet::from([11]),
            extra_count: 1,
            total_count: 1,
            total_bytes: 100,
        };
        Attempt {
            telegram: Some(TelegramWorkerFeedback {
                chat_key: target.canonical_chat_key(),
                is_group: false,
                attempted_send: true,
                retry_after: None,
                series_update: SeriesCacheUpdate::Record(key, message),
            }),
            ..Attempt::skipped()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn telegram_dispatcher_late_decides_edit_after_first_send_completes() -> AppResult<()> {
        let service = crate::runtime::tests::test_state().webhooks();
        let endpoint = Arc::new(telegram_endpoint()?);
        service
            .configs
            .write()
            .await
            .endpoints
            .insert(endpoint.id, endpoint.clone());
        let mut state = DispatchState::default();
        flush_episode(&service, &mut state, &endpoint, 11).await;
        let Some(first) = pop_ready(&service, &mut state).await else {
            panic!("batch A was not ready");
        };
        assert!(recent_for_job(&state.coalescer, &endpoint, &first, Deadline::now()).is_none());
        let DeliveryJob::Telegram { job: first, .. } = first else {
            panic!("expected a Telegram batch");
        };
        let Some(key) = first.edit_key(&endpoint) else {
            panic!("expected a series edit key");
        };

        let (tx, rx) = tokio::sync::oneshot::channel::<Attempt>();
        let mut workers = JoinSet::new();
        let task = workers.spawn(async move {
            let Ok(attempt) = rx.await else {
                panic!("missing batch A result");
            };
            attempt
        });
        let chat = endpoint
            .target
            .as_telegram()
            .map(|t| t.canonical_chat_key());
        state.queues.started(task.id(), endpoint.id, chat);
        flush_episode(&service, &mut state, &endpoint, 12).await;
        assert_eq!(state.queues.count, 2);
        assert!(pop_ready(&service, &mut state).await.is_none());

        assert!(tx.send(confirmed_attempt(&endpoint, key)).is_ok());
        let Some(joined) = workers.join_next_with_id().await else {
            panic!("missing batch A worker");
        };
        service.finish_delivery(&mut state, joined).await;
        assert_eq!(state.queues.count, 1);
        assert!(pop_ready(&service, &mut state).await.is_none());
        tokio::time::advance(PRIVATE_CHAT_INTERVAL).await;
        let Some(second) = pop_ready(&service, &mut state).await else {
            panic!("batch B did not resume after chat pacing");
        };
        let edit = recent_for_job(&state.coalescer, &endpoint, &second, Deadline::now());
        assert_eq!(edit.map(|message| message.message_id), Some(99));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn telegram_test_reports_shared_cooldown_without_sending() -> AppResult<()> {
        let service = crate::runtime::tests::test_state().webhooks();
        let endpoint = telegram_endpoint()?;
        let Some(target) = endpoint.target.as_telegram() else {
            panic!("expected a Telegram target");
        };
        lock_unpoisoned(&service.chat_throttle).record_retry_after(
            target.canonical_chat_key(),
            Duration::from_secs(125),
            Deadline::now(),
        );
        let result = service.send_test(&endpoint).await;
        assert!(!result.ok);
        assert_eq!(result.status_code, Some(429));
        assert_eq!(result.latency_ms, 0);
        assert!(result.error.is_some_and(|message| message.contains("125s")));
        let deliveries = service.deliveries();
        assert_eq!(deliveries.len(), 1);
        assert_eq!(deliveries[0].notifier_key.as_deref(), Some("telegram"));
        assert_eq!(deliveries[0].target_host, "api.telegram.org");
        assert!(!format!("{deliveries:?}").contains(&target.bot_token));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_clears_telegram_waits_and_ignores_late_retry_feedback() -> AppResult<()> {
        let service = crate::runtime::tests::test_state().webhooks();
        let endpoint = telegram_endpoint()?;
        let Some(target) = endpoint.target.as_telegram() else {
            panic!("expected a Telegram target");
        };
        service
            .configs
            .write()
            .await
            .endpoints
            .insert(endpoint.id, Arc::new(endpoint.clone()));
        let mut state = DispatchState::default();
        flush_episode(&service, &mut state, &endpoint, 11).await;
        assert!(pop_ready(&service, &mut state).await.is_some());
        let mut workers = JoinSet::new();
        let chat_key = target.canonical_chat_key();
        let delay = Duration::from_secs(120);
        lock_unpoisoned(&service.chat_throttle).record_retry_after(
            chat_key.clone(),
            delay,
            Deadline::now(),
        );
        let attempt = Attempt {
            retryable: true,
            cooldown: Some(delay),
            photo_permanently_rejected: false,
            telegram: Some(TelegramWorkerFeedback {
                chat_key,
                is_group: false,
                attempted_send: true,
                retry_after: Some(delay),
                series_update: SeriesCacheUpdate::None,
            }),
            record: None,
        };
        let task = workers.spawn(std::future::ready(attempt));
        state
            .queues
            .started(task.id(), endpoint.id, Some(target.canonical_chat_key()));
        let item = TelegramEnqueueItem::movie(1, 12, 12);
        assert!(
            state
                .coalescer
                .enqueue_library_item(&endpoint, target, item, Deadline::now())
        );
        service.begin_drain(&mut state);
        assert!(service.shutting_down.load(Ordering::Acquire));
        let Some(joined) = workers.join_next_with_id().await else {
            panic!("missing worker result");
        };
        service.finish_delivery(&mut state, joined).await;
        assert_eq!(state.queues.count, 0);
        assert!(state.queues.next_wakeup().is_none());
        assert_eq!(state.coalescer.pending_units(), 0);
        assert!(lock_unpoisoned(&service.chat_throttle).is_empty());
        Ok(())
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
        let mut state = DispatchState::default();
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
                let mut dispatch = std::pin::pin!(service.handle_event(event, &mut state));
                assert!(matches!(
                    futures_util::poll!(&mut dispatch),
                    std::task::Poll::Ready(Ok(()))
                ));
            }
        }
        assert_eq!(service.db.size(), 0);
        assert_eq!(state.queues.count, 0);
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
        assert_eq!(snapshot.unsettled, Some(Mutation::Destination(id)));
        assert!(snapshot.live(id, stamp).is_none());
        assert!(snapshot.endpoints.is_empty());
        drop(snapshot);
        drop(owner);
        assert!(service.begin_publication().await.is_err());
        assert_eq!(
            service.configs.read().await.unsettled,
            Some(Mutation::Destination(id))
        );
        Ok(())
    }

    #[tokio::test]
    async fn owner_deletion_retires_before_commit_and_survives_readback_failure() -> AppResult<()> {
        for uncertain in [false, true] {
            let service = crate::runtime::tests::test_state().webhooks();
            service.db.close().await;
            let owner = Uuid::new_v4();
            let cfg = Arc::new(NotificationEndpoint {
                user_id: Some(owner),
                ..sample_config()
            });
            let other = Arc::new(sample_config());
            let _guard = service.begin_publication().await?;
            {
                let mut snapshot = service.configs.write().await;
                snapshot.ready = true;
                snapshot.endpoints.insert(cfg.id, cfg.clone());
                snapshot.endpoints.insert(other.id, other.clone());
            }
            let mut queues = Deliveries::default();
            let coalescer = TelegramCoalescer::new();
            queues.broadcast(
                std::slice::from_ref(&cfg),
                &build_test_payload("srv", "id"),
                &coalescer,
            );
            let mut groups = HashMap::new();
            queues.group(
                &mut groups,
                SeriesGroupKey {
                    endpoint_id: cfg.id,
                    updated_at: cfg.updated_at,
                    library_id: 1,
                    series_id: 2,
                },
                3,
                &coalescer,
            );
            let result = service
                .commit_owner_deletion(owner, async {
                    let snapshot = service.configs.read().await;
                    assert!(snapshot.live(cfg.id, cfg.updated_at).is_none());
                    queues.invalidate(&snapshot, &mut groups);
                    assert!(groups.is_empty() && queues.count == 0);
                    if uncertain {
                        Err(emby_db::DbError::test_sqlstate("08006"))
                    } else {
                        Ok(())
                    }
                })
                .await;
            assert_eq!(result.is_err(), uncertain);
            let snapshot = service.configs.read().await;
            assert_eq!(
                snapshot.unsettled,
                uncertain.then_some(Mutation::Owner(owner))
            );
            assert!(snapshot.live(cfg.id, cfg.updated_at).is_none());
            assert!(snapshot.live(other.id, other.updated_at).is_some());
            assert!(
                queues
                    .next_ready(&snapshot, &service.chat_throttle, Deadline::now())
                    .is_none()
            );
        }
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

    async fn accept_proxy_post(
        proxy: &tokio::net::TcpListener,
        expected_url: &str,
    ) -> anyhow::Result<()> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let (socket, _) = proxy.accept().await?;
        let mut reader = BufReader::new(socket);
        let mut request = String::new();
        while !request.ends_with("\r\n\r\n") {
            anyhow::ensure!(reader.read_line(&mut request).await? > 0);
        }
        assert!(request.starts_with(&format!("POST {expected_url} HTTP/1.1")));
        reader
            .get_mut()
            .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
            .await?;
        Ok(())
    }

    fn spawn_keep_alive_server(
        listener: tokio::net::TcpListener,
        accepts: Arc<std::sync::atomic::AtomicUsize>,
    ) -> JoinHandle<()> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                accepts.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut reader = BufReader::new(socket);
                    loop {
                        let mut request = String::new();
                        while !request.ends_with("\r\n\r\n") {
                            match reader.read_line(&mut request).await {
                                Ok(0) | Err(_) => return,
                                Ok(_) => {}
                            }
                        }
                        if reader
                            .get_mut()
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok",
                            )
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                });
            }
        })
    }

    #[tokio::test]
    async fn proxy_routes_public_domains_through_proxy_when_local_dns_fails() -> anyhow::Result<()>
    {
        use tokio::net::TcpListener;

        let proxy = TcpListener::bind("127.0.0.1:0").await?;
        let proxy_url = format!("http://{}", proxy.local_addr()?);
        let snapshot = HttpClientSnapshot {
            client: delivery_builder(
                reqwest::Client::builder().proxy(reqwest::Proxy::all(&proxy_url)?),
            )
            .build()?,
            has_proxy: true,
            proxy_url: Some(proxy_url.clone()),
        };

        // Obvious local/internal hostnames must never be handed off to the proxy on DNS failure.
        for local_host in [
            "localhost",
            "app.localhost",
            "nas.local",
            "host.docker.internal",
            "router.lan",
            "box.localdomain",
            "moviepilot",
        ] {
            assert!(
                route_webhook_lookup(
                    snapshot.clone(),
                    local_host,
                    Err(("Webhook DNS lookup failed", false)),
                )
                .is_err(),
                "{local_host} must fail closed on local DNS failure"
            );
        }

        // Local DNS answers containing cloud metadata or mixed routes stay fail-closed.
        assert!(
            route_webhook_lookup(
                snapshot.clone(),
                "hooks.example.com",
                Ok(vec!["169.254.169.254:0".parse()?]),
            )
            .is_err()
        );
        assert!(
            route_webhook_lookup(
                snapshot.clone(),
                "hooks.example.com",
                Ok(vec!["192.168.1.2:0".parse()?, "8.8.8.8:0".parse()?]),
            )
            .is_err()
        );

        // Public domains with failing/timed-out local DNS fall through to the explicit proxy.
        let url = "http://hooks.example.invalid:8080/hook";
        for dns_failure in [
            ("Webhook DNS lookup failed", false),
            ("Webhook DNS lookup timed out", true),
        ] {
            let client =
                route_webhook_lookup(snapshot.clone(), "hooks.example.invalid", Err(dns_failure))
                    .map_err(|(msg, _)| anyhow::Error::msg(msg))?;
            let send = async {
                assert_eq!(client.post(url).send().await?.status(), 204);
                Ok::<_, anyhow::Error>(())
            };
            tokio::try_join!(accept_proxy_post(&proxy, url), send)?;
        }

        // End-to-end through WebhookService::http_client with an unresolvable `.invalid` host.
        let service = crate::runtime::tests::test_state().webhooks();
        service.runtime_config.write().await.http_proxy = Some(proxy_url);
        let parsed = reqwest::Url::parse(url)?;
        let client = service
            .http_client(&parsed)
            .await
            .map_err(|(msg, _)| anyhow::Error::msg(msg))?;
        let send = async {
            assert_eq!(client.post(parsed).send().await?.status(), 204);
            Ok::<_, anyhow::Error>(())
        };
        tokio::try_join!(accept_proxy_post(&proxy, url), send)?;
        Ok(())
    }

    #[tokio::test]
    async fn direct_webhook_client_reuses_cached_pool_and_enforces_dns_policy() -> anyhow::Result<()>
    {
        use std::sync::atomic::AtomicUsize;
        use tokio::net::TcpListener;

        struct FixedWebhookDns(Vec<SocketAddr>);
        impl reqwest::dns::Resolve for FixedWebhookDns {
            fn resolve(&self, _name: reqwest::dns::Name) -> reqwest::dns::Resolving {
                let addresses = self.0.clone();
                Box::pin(async move { WebhookDirectDns::validate(addresses).map_err(Into::into) })
            }
        }

        // Custom resolver blocks cloud metadata, mixed local+public, and empty DNS answers
        // as permanent (non-retryable) failures.
        for blocked in [
            vec![],
            vec!["169.254.169.254:0".parse()?],
            vec!["[::ffff:169.254.169.254]:0".parse()?],
            vec!["192.168.1.2:0".parse()?, "8.8.8.8:0".parse()?],
        ] {
            let err = WebhookDirectDns::validate(blocked.clone())
                .err()
                .ok_or_else(|| anyhow::anyhow!("expected DNS validation failure"))?;
            assert_eq!(err.kind(), std::io::ErrorKind::Other);
            let client = delivery_builder(reqwest::Client::builder())
                .no_proxy()
                .dns_resolver(Arc::new(FixedWebhookDns(blocked)))
                .build()?;
            let send_err = client
                .get("http://blocked.invalid/hook")
                .send()
                .await
                .err()
                .ok_or_else(|| anyhow::anyhow!("expected blocked request to fail"))?;
            assert!(!transient_http_transport(&send_err));
        }

        // Direct mode validates literal IPs fail-closed and returns the cached client for
        // domains without per-request lookup or client rebuild.
        let service = crate::runtime::tests::test_state().webhooks();
        assert!(
            service
                .http_client(&reqwest::Url::parse("http://169.254.169.254/hook")?)
                .await
                .is_err()
        );
        assert!(
            service
                .http_client(&reqwest::Url::parse("http://0.0.0.0/hook")?)
                .await
                .is_err()
        );
        let domain = reqwest::Url::parse("https://hooks.example.invalid/hook")?;
        for _ in 0..2 {
            service
                .http_client(&domain)
                .await
                .map_err(|(msg, _)| anyhow::Error::msg(msg))?;
        }

        // Two calls to `http_client` share one pooled HTTP/1.1 Keep-Alive connection.
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = reqwest::Url::parse(&format!("http://{}/hook", listener.local_addr()?))?;
        let accepts = Arc::new(AtomicUsize::new(0));
        let server = spawn_keep_alive_server(listener, Arc::clone(&accepts));
        for _ in 0..2 {
            let client = service
                .http_client(&url)
                .await
                .map_err(|(msg, _)| anyhow::Error::msg(msg))?;
            let resp = client.get(url.clone()).send().await?;
            assert_eq!(resp.status(), 200);
            assert_eq!(resp.text().await?, "ok");
        }
        server.abort();
        assert_eq!(accepts.load(Ordering::SeqCst), 1);
        Ok(())
    }
}
