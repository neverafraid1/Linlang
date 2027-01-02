//! Bounded per-destination FIFO delivery, grouped episode budgets and retries.
use super::NotificationEndpoint;
use super::dispatcher::{ConfigSnapshot, WebhookDeliveryRecord};
use super::payload::WebhookPayload;
use super::telegram::batching::{
    ArchiveBatch, ArchiveKey, BulkDigestUnit, DebounceWindow, EditCacheKey,
    MAX_SERIES_BATCH_VERSION_IDS, ReadyTelegramJob, SeriesBatchKey, TelegramCoalescer,
};
use super::telegram::dispatch::TelegramWorkerFeedback;
use super::telegram::rate_limit::{ChatReservationGuard, ChatThrottle, reserve_chat};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use emby_core::webhook::WebhookEvent;
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant as Deadline;
use tracing::warn;
use uuid::Uuid;

const MAX_PER_ENDPOINT_QUEUE: usize = 4096;
pub(super) const MAX_GLOBAL_QUEUE: usize = 16384;
const MAX_PAYLOAD_BYTES: usize = 2 * 1024 * 1024;
const ENDPOINT_BYTES: usize = 16 * 1024 * 1024;
const GLOBAL_BYTES: usize = 64 * 1024 * 1024;
const MAX_GROUPS: usize = 1024;
const MAX_GROUP_AGE: Duration = Duration::from_secs(30);
const RETRY_DELAYS: [Duration; 2] = [Duration::from_millis(500), Duration::from_secs(2)];
const TELEGRAM_RETRY_DELAYS: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(3)];
const GROUP_ITEMS_DEBOUNCE: Duration = Duration::from_secs(5);

// A later edit must never attach pending episode IDs to a new destination.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(super) struct SeriesGroupKey {
    pub(super) endpoint_id: Uuid,
    pub(super) updated_at: DateTime<Utc>,
    pub(super) library_id: i64,
    pub(super) series_id: i64,
}

pub(super) struct PendingSeriesGroup {
    pub(super) first: i64,
    pub(super) order: Deadline,
    pub(super) seen: HashSet<i64>,
    pub(super) flush_at: Deadline,
}

pub(super) struct EncodedPayload {
    pub(super) event: String,
    pub(super) json: Bytes,
}

impl EncodedPayload {
    pub(super) fn new(payload: &WebhookPayload) -> Option<Self> {
        let mut writer = LimitedJson(Vec::new());
        if serde_json::to_writer(&mut writer, payload).is_err() {
            warn!("Oversized or invalid webhook payload");
            return None;
        }
        Some(Self {
            event: payload.event.clone(),
            json: Bytes::from(writer.0),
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

#[derive(Clone)]
pub(super) enum DeliveryJob {
    Webhook(Arc<EncodedPayload>),
    Telegram {
        job: TelegramDeliveryJob,
        force_text_only: bool,
    },
}

impl DeliveryJob {
    fn is_series_batch(&self) -> bool {
        matches!(
            self,
            Self::Telegram {
                job: TelegramDeliveryJob::Library(ReadyTelegramJob::Unit(
                    BulkDigestUnit::SeriesBatch { .. }
                )),
                ..
            }
        )
    }

    fn byte_len(&self) -> usize {
        match self {
            Self::Webhook(body) => body.json.len(),
            Self::Telegram { job, .. } => job.estimated_bytes(),
        }
    }
}

#[derive(Clone)]
pub(super) enum TelegramDeliveryJob {
    Library(ReadyTelegramJob),
    Archive(Box<ArchiveBatch>),
    GenericEvent { event: Arc<WebhookEvent> },
}

impl From<ReadyTelegramJob> for TelegramDeliveryJob {
    fn from(job: ReadyTelegramJob) -> Self {
        Self::Library(job)
    }
}

impl TelegramDeliveryJob {
    fn estimated_bytes(&self) -> usize {
        let heap = match self {
            Self::Archive(batch) => batch.heap_bytes(),
            Self::Library(ReadyTelegramJob::Unit(unit)) => unit.version_heap_bytes(),
            Self::Library(ReadyTelegramJob::BulkDigest { units, .. }) => {
                size_of_val(units.as_slice())
                    + units
                        .iter()
                        .map(BulkDigestUnit::version_heap_bytes)
                        .sum::<usize>()
            }
            Self::GenericEvent { event } => event.heap_bytes(),
        };
        size_of::<Self>() + heap
    }

    pub(super) fn event_id(&self) -> &'static str {
        match self {
            Self::Archive(batch) => batch.event.event_id(),
            Self::GenericEvent { event } => event.event_id(),
            Self::Library(_) => "library.new",
        }
    }

    pub(super) fn edit_key(&self, endpoint: &NotificationEndpoint) -> Option<EditCacheKey> {
        if let Self::Archive(batch) = self {
            return batch.edit_key();
        }
        let Self::Library(ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
            library_id,
            series_entity_id,
            ..
        })) = self
        else {
            return None;
        };
        Some(EditCacheKey {
            event_kind: "library.new",
            endpoint_id: endpoint.id,
            updated_at: endpoint.updated_at,
            library_id: *library_id,
            series_entity_id: *series_entity_id,
        })
    }
}

fn event_heap_bytes(event: &WebhookEvent) -> usize {
    match event {
        WebhookEvent::ArchiveWashed { summary, .. } => {
            summary.title.len()
                + summary.original_title.heap_bytes()
                + summary.media_type.len()
                + summary.season_episode.heap_bytes()
                + summary.genres.capacity() * size_of::<String>()
                + summary.genres.iter().map(String::capacity).sum::<usize>()
                + summary.overview.heap_bytes()
                + summary.library_name.len()
                + summary.edition_bucket.heap_bytes()
                + summary.old_quality_label.len()
                + summary.new_quality_label.len()
                + summary.audio_label.heap_bytes()
                + summary.release_group.heap_bytes()
                + summary.tmdb_id.heap_bytes()
                + summary.imdb_id.heap_bytes()
        }
        WebhookEvent::ArchiveNeedsConfirmation {
            task_name,
            reason_counts,
            ..
        } => {
            task_name.capacity()
                + reason_counts.capacity() * size_of::<(String, usize)>()
                + reason_counts
                    .iter()
                    .map(|(reason, _)| reason.capacity())
                    .sum::<usize>()
        }
        WebhookEvent::LibraryNew { item_ids, .. } => item_ids.capacity() * size_of::<i64>(),
        WebhookEvent::LibraryDeleted { items, .. } => {
            let summaries = items.iter().map(|item| {
                size_of_val(item)
                    + item.name.heap_bytes()
                    + item.item_type.heap_bytes()
                    + item.path.heap_bytes()
                    + item.series_name.heap_bytes()
                    + item.provider_ids.heap_bytes()
            });
            summaries.sum()
        }
        WebhookEvent::Playback {
            session_id,
            device_id,
            play_session_id,
            media_source_id,
            ..
        } => {
            session_id.heap_bytes()
                + device_id.heap_bytes()
                + play_session_id.heap_bytes()
                + media_source_id.heap_bytes()
        }
        WebhookEvent::ItemUserData { device_id, .. } => device_id.heap_bytes(),
        WebhookEvent::User {
            user_name,
            device_name,
            client_name,
            device_id,
            remote_end_point,
            ..
        } => {
            user_name.heap_bytes()
                + device_name.heap_bytes()
                + client_name.heap_bytes()
                + device_id.heap_bytes()
                + remote_end_point.heap_bytes()
        }
        WebhookEvent::ScheduledTask {
            task_id,
            task_name,
            task_key,
            error_message,
            ..
        } => {
            task_id.heap_bytes()
                + task_name.heap_bytes()
                + task_key.heap_bytes()
                + error_message.heap_bytes()
        }
        WebhookEvent::AdminNotification {
            name,
            description,
            image_url,
            url,
            level,
        } => {
            name.heap_bytes()
                + description.heap_bytes()
                + image_url.heap_bytes()
                + url.heap_bytes()
                + level.heap_bytes()
        }
        WebhookEvent::SystemStartup => 0,
    }
}

trait HeapBytes {
    fn heap_bytes(&self) -> usize;
}

impl HeapBytes for Box<str> {
    fn heap_bytes(&self) -> usize {
        self.len()
    }
}

// Charge the allocation behind each Arc to every destination retaining it.
impl HeapBytes for Arc<WebhookEvent> {
    fn heap_bytes(&self) -> usize {
        size_of::<WebhookEvent>() + event_heap_bytes(self)
    }
}

impl HeapBytes for ArchiveBatch {
    fn heap_bytes(&self) -> usize {
        size_of::<Self>()
            + self.event.heap_bytes()
            + self.other_episodes.capacity() * size_of::<Arc<WebhookEvent>>()
            + self
                .other_episodes
                .iter()
                .map(HeapBytes::heap_bytes)
                .sum::<usize>()
    }
}

impl HeapBytes for String {
    fn heap_bytes(&self) -> usize {
        self.capacity()
    }
}

impl<T: HeapBytes> HeapBytes for Option<T> {
    fn heap_bytes(&self) -> usize {
        self.as_ref().map_or(0, HeapBytes::heap_bytes)
    }
}

impl HeapBytes for Value {
    fn heap_bytes(&self) -> usize {
        match self {
            Self::String(text) => text.capacity(),
            Self::Array(values) => {
                values.capacity() * size_of::<Value>()
                    + values.iter().map(HeapBytes::heap_bytes).sum::<usize>()
            }
            Self::Object(fields) => fields
                .iter()
                .map(|(key, value)| {
                    size_of::<(String, Value)>() + key.capacity() + value.heap_bytes()
                })
                .sum(),
            Self::Null | Self::Bool(_) | Self::Number(_) => 0,
        }
    }
}

struct Delivery {
    updated_at: DateTime<Utc>,
    job: DeliveryJob,
    attempts: usize,
}

pub(super) struct Attempt {
    pub(super) record: Option<WebhookDeliveryRecord>,
    pub(super) retryable: bool,
    pub(super) cooldown: Option<Duration>,
    pub(super) photo_permanently_rejected: bool,
    pub(super) telegram: Option<TelegramWorkerFeedback>,
}

impl Attempt {
    pub(super) fn skipped() -> Self {
        Self {
            record: None,
            retryable: false,
            cooldown: None,
            photo_permanently_rejected: false,
            telegram: None,
        }
    }
}

enum ParkState {
    Until {
        updated_at: DateTime<Utc>,
        // None represents a deadline beyond the clock range.
        deadline: Option<Deadline>,
    },
    WaitingForChat {
        updated_at: DateTime<Utc>,
        chat_key: (String, String),
    },
}

impl ParkState {
    fn updated_at(&self) -> DateTime<Utc> {
        match self {
            Self::Until { updated_at, .. } | Self::WaitingForChat { updated_at, .. } => *updated_at,
        }
    }

    fn deadline(&self) -> Option<Deadline> {
        match self {
            Self::Until { deadline, .. } => *deadline,
            Self::WaitingForChat { .. } => None,
        }
    }
}

struct TaskOwner {
    endpoint_id: Uuid,
    chat_key: Option<(String, String)>,
}

#[derive(Default)]
struct EndpointQueue {
    items: VecDeque<Delivery>,
    bytes: usize,
    grouped: usize,
    parked: Option<ParkState>,
}

#[derive(Default)]
pub(super) struct Deliveries {
    endpoints: HashMap<Uuid, EndpointQueue>,
    // Unlike library batches these retain display strings. Reserve both a
    // delivery slot and its bytes throughout the debounce window.
    archives: HashMap<ArchiveKey, (DebounceWindow, ArchiveBatch)>,
    ready: VecDeque<Uuid>,
    owners: HashMap<tokio::task::Id, TaskOwner>,
    pub(super) count: usize,
    bytes: usize,
}

impl Deliveries {
    #[cfg(test)]
    pub(super) fn queued_jobs(&self, id: Uuid) -> impl Iterator<Item = &DeliveryJob> {
        self.endpoints[&id]
            .items
            .iter()
            .map(|delivery| &delivery.job)
    }

    pub(super) fn next_ready(
        &mut self,
        snapshot: &ConfigSnapshot,
        chat_throttle: &Arc<Mutex<ChatThrottle>>,
        now: Deadline,
    ) -> Option<(
        Arc<NotificationEndpoint>,
        DeliveryJob,
        Option<ChatReservationGuard>,
    )> {
        while let Some(id) = self.ready.pop_front() {
            let Some(q) = self.endpoints.get_mut(&id) else {
                continue;
            };
            let Some(head) = q.items.front() else {
                continue;
            };
            let Some(endpoint) = snapshot.live(id, head.updated_at) else {
                self.advance(id);
                continue;
            };
            let Some(target) = endpoint.target.as_telegram() else {
                return Some((Arc::clone(endpoint), head.job.clone(), None));
            };
            let key = target.canonical_chat_key();
            let updated_at = head.updated_at;
            // A completed worker drops its guard before the dispatcher joins it.
            // Its pacing feedback must be applied before this chat can restart.
            let awaiting_feedback = self
                .owners
                .values()
                .any(|owner| owner.chat_key.as_ref() == Some(&key));
            q.parked = Some(match reserve_chat(chat_throttle, key.clone(), now) {
                Ok(guard) if !awaiting_feedback => {
                    return Some((Arc::clone(endpoint), head.job.clone(), Some(guard)));
                }
                Err(Some(until)) => ParkState::Until {
                    updated_at,
                    deadline: Some(until),
                },
                Ok(_) | Err(None) => ParkState::WaitingForChat {
                    updated_at,
                    chat_key: key,
                },
            });
        }
        None
    }

    fn is_in_flight(&self, id: Uuid) -> bool {
        self.owners.values().any(|owner| owner.endpoint_id == id)
    }

    pub(super) fn started(
        &mut self,
        task: tokio::task::Id,
        id: Uuid,
        chat_key: Option<(String, String)>,
    ) {
        self.owners.insert(
            task,
            TaskOwner {
                endpoint_id: id,
                chat_key,
            },
        );
    }

    fn finish_owner(&mut self, task: tokio::task::Id) -> Option<Uuid> {
        let owner = self.owners.remove(&task)?;
        if let Some(chat_key) = owner.chat_key {
            self.wake_chat(&chat_key);
        }
        Some(owner.endpoint_id)
    }

    pub(super) fn finish(
        &mut self,
        joined: Result<(tokio::task::Id, Attempt), tokio::task::JoinError>,
        snapshot: &ConfigSnapshot,
    ) -> Option<WebhookDeliveryRecord> {
        let (task, attempt) = match joined {
            Ok(done) => done,
            Err(error) => {
                warn!(
                    task = ?error.id(),
                    panicked = error.is_panic(),
                    "Notification delivery worker failed"
                );
                if let Some(id) = self.finish_owner(error.id()) {
                    self.advance(id);
                }
                return None;
            }
        };
        let id = self.finish_owner(task)?;
        if self.park(id, snapshot, &attempt) {
            return None;
        }
        self.advance(id);
        attempt.record
    }

    pub(super) fn invalidate(
        &mut self,
        snapshot: &ConfigSnapshot,
        groups: &mut HashMap<SeriesGroupKey, PendingSeriesGroup>,
    ) {
        self.take_archives(|key, _| snapshot.live(key.endpoint_id, key.updated_at).is_none());
        groups.retain(|key, group| {
            let live = snapshot.live(key.endpoint_id, key.updated_at).is_some();
            if !live {
                self.release_group(key.endpoint_id, group.seen.len());
            }
            live
        });
        self.retire_stale(snapshot);
        // An in-flight head stays charged until its worker reports completion.
        // Its final send and retry checks independently consult the live map.
        self.endpoints.retain(|&id, q| {
            let mut active = self.owners.values().any(|owner| owner.endpoint_id == id);
            q.items.retain(|item| {
                if std::mem::take(&mut active) || snapshot.live(id, item.updated_at).is_some() {
                    return true;
                }
                self.count -= 1;
                let bytes = item.job.byte_len();
                self.bytes -= bytes;
                q.bytes -= bytes;
                false
            });
            q.grouped != 0 || !q.items.is_empty() || q.parked.is_some()
        });
        self.ready
            .retain(|id| self.endpoints.get(id).is_some_and(|q| !q.items.is_empty()));
    }

    fn room_with_external(&self, id: Uuid, bytes: usize, ext_ep: usize, ext_global: usize) -> bool {
        if self.count + ext_global >= MAX_GLOBAL_QUEUE
            || bytes > ENDPOINT_BYTES
            || bytes > GLOBAL_BYTES - self.bytes
        {
            return false;
        }
        match self.endpoints.get(&id) {
            Some(q) => {
                q.items.len() + q.grouped + ext_ep < MAX_PER_ENDPOINT_QUEUE
                    && q.bytes + bytes <= ENDPOINT_BYTES
            }
            None => self.endpoints.len() < MAX_GLOBAL_QUEUE && ext_ep < MAX_PER_ENDPOINT_QUEUE,
        }
    }

    pub(super) fn has_room_for_coalescer(
        &self,
        id: Uuid,
        ext_ep: usize,
        ext_global: usize,
    ) -> bool {
        self.room_with_external(id, 0, ext_ep, ext_global)
    }

    fn room(&self, id: Uuid, bytes: usize, pending: &TelegramCoalescer) -> bool {
        self.room_with_external(
            id,
            bytes,
            pending.endpoint_pending_units(id),
            pending.pending_units(),
        )
    }

    pub(super) fn full_for_all(
        &self,
        configs: &[Arc<NotificationEndpoint>],
        pending: &TelegramCoalescer,
    ) -> bool {
        !configs.iter().any(|cfg| self.room(cfg.id, 1, pending))
    }

    pub(super) fn broadcast(
        &mut self,
        configs: &[Arc<NotificationEndpoint>],
        payload: &WebhookPayload,
        pending: &TelegramCoalescer,
    ) {
        let Some(body) = EncodedPayload::new(payload).map(Arc::new) else {
            return;
        };
        for cfg in configs {
            self.push(cfg.id, cfg.updated_at, Arc::clone(&body), pending);
        }
    }

    pub(super) fn push(
        &mut self,
        id: Uuid,
        updated_at: DateTime<Utc>,
        body: Arc<EncodedPayload>,
        pending: &TelegramCoalescer,
    ) {
        self.push_job(
            id,
            updated_at,
            DeliveryJob::Webhook(body),
            pending.endpoint_pending_units(id),
            pending.pending_units(),
        );
    }

    pub(super) fn push_telegram(
        &mut self,
        id: Uuid,
        updated_at: DateTime<Utc>,
        job: TelegramDeliveryJob,
        ext_ep: usize,
        ext_global: usize,
    ) -> bool {
        self.push_job(
            id,
            updated_at,
            DeliveryJob::Telegram {
                job,
                force_text_only: false,
            },
            ext_ep,
            ext_global,
        )
    }

    pub(super) fn enqueue_archive(
        &mut self,
        endpoint: &NotificationEndpoint,
        batch: ArchiveBatch,
        pending: &TelegramCoalescer,
    ) {
        let Some(target) = endpoint.target.as_telegram() else {
            return;
        };
        let now = Deadline::now();
        let Some(window) = batch.window(target, now) else {
            self.publish_archive(batch, pending);
            return;
        };
        let id = endpoint.id;
        if let Some((timer, existing)) = self.archives.get_mut(&batch.key) {
            if let Some(q) = self.endpoints.get_mut(&id)
                && merge_archive(existing, &batch, &mut q.bytes, &mut self.bytes)
            {
                timer.slide(now);
            }
            return;
        }
        let bytes = size_of::<TelegramDeliveryJob>() + batch.heap_bytes();
        if !self.room(id, bytes, pending) {
            warn!(%id, "Archive notification queue at capacity");
            return;
        }
        let q = self.endpoints.entry(id).or_default();
        q.grouped += 1;
        q.bytes += bytes;
        self.count += 1;
        self.bytes += bytes;
        self.archives.insert(batch.key, (window, batch));
    }

    fn take_archives(
        &mut self,
        mut take: impl FnMut(&ArchiveKey, Deadline) -> bool,
    ) -> Vec<ArchiveBatch> {
        let mut batches: Vec<_> = self
            .archives
            .extract_if(|key, (timer, _)| take(key, timer.flush_at))
            .map(|(_, (timer, batch))| (timer.flush_at, batch))
            .collect();
        batches.sort_unstable_by_key(|(due, batch)| (*due, batch.key));
        batches
            .into_iter()
            .map(|(_, batch)| {
                let id = batch.key.endpoint_id;
                let bytes = size_of::<TelegramDeliveryJob>() + batch.heap_bytes();
                if let Some(q) = self.endpoints.get_mut(&id) {
                    q.bytes -= bytes;
                    self.bytes -= bytes;
                }
                self.release_group(id, 1);
                batch
            })
            .collect()
    }

    pub(super) fn has_pending_archives(&self) -> bool {
        !self.archives.is_empty()
    }

    pub(super) fn flush_archives(
        &mut self,
        now: Deadline,
        snapshot: &ConfigSnapshot,
        pending: &TelegramCoalescer,
    ) {
        for batch in self.take_archives(|_, due| due <= now) {
            if snapshot
                .live(batch.key.endpoint_id, batch.key.updated_at)
                .is_some()
            {
                self.publish_archive(batch, pending);
            }
        }
    }

    fn publish_archive(&mut self, batch: ArchiveBatch, pending: &TelegramCoalescer) {
        let id = batch.key.endpoint_id;
        let skip = usize::from(self.is_in_flight(id));
        if let Some(q) = self.endpoints.get_mut(&id) {
            for delivery in q.items.iter_mut().skip(skip).rev() {
                if delivery.attempts == 0
                    && let DeliveryJob::Telegram {
                        job: TelegramDeliveryJob::Archive(existing),
                        ..
                    } = &mut delivery.job
                    && existing.key == batch.key
                {
                    merge_archive(existing, &batch, &mut q.bytes, &mut self.bytes);
                    return;
                }
            }
        }
        self.push_telegram(
            id,
            batch.key.updated_at,
            TelegramDeliveryJob::Archive(Box::new(batch)),
            pending.endpoint_pending_units(id),
            pending.pending_units(),
        );
    }

    fn push_job(
        &mut self,
        id: Uuid,
        updated_at: DateTime<Utc>,
        job: DeliveryJob,
        ext_ep: usize,
        ext_global: usize,
    ) -> bool {
        let bytes = job.byte_len();
        if !self.room_with_external(id, bytes, ext_ep, ext_global) {
            warn!(%id, "Notification queue at capacity, dropping new delivery");
            return false;
        }
        let q = self.endpoints.entry(id).or_default();
        if q.items.is_empty() && q.parked.is_none() {
            self.ready.push_back(id);
        }
        q.items.push_back(Delivery {
            updated_at,
            job,
            attempts: 0,
        });
        q.bytes += bytes;
        self.bytes += bytes;
        self.count += 1;
        true
    }

    pub(super) fn has_active_telegram_series(
        &self,
        id: Uuid,
        updated_at: DateTime<Utc>,
        library_id: i64,
        series_entity_id: i64,
    ) -> bool {
        let Some(q) = self.endpoints.get(&id) else {
            return false;
        };
        let in_flight = self.is_in_flight(id);
        q.items.iter().enumerate().any(|(idx, delivery)| {
            ((idx == 0 && in_flight) || delivery.attempts > 0)
                && delivery.updated_at == updated_at
                && matches!(
                    &delivery.job,
                    DeliveryJob::Telegram {
                        job: TelegramDeliveryJob::Library(ReadyTelegramJob::Unit(
                            BulkDigestUnit::SeriesBatch {
                                library_id: lib,
                                series_entity_id: sid,
                                ..
                            }
                        )),
                        ..
                    } if *lib == library_id && *sid == series_entity_id
                )
        })
    }

    pub(super) fn try_merge_pending_telegram_series(
        &mut self,
        id: Uuid,
        updated_at: DateTime<Utc>,
        library_id: i64,
        series_entity_id: i64,
        version_ids: &[i64],
        overflow_count: usize,
    ) -> bool {
        // A worker owns the active head's immutable retry source.
        let skip = usize::from(self.is_in_flight(id));
        let Some(q) = self.endpoints.get_mut(&id) else {
            return false;
        };
        let room = (ENDPOINT_BYTES - q.bytes).min(GLOBAL_BYTES - self.bytes);
        for delivery in q.items.iter_mut().skip(skip).rev() {
            if delivery.attempts > 0
                || delivery.updated_at != updated_at
                || !delivery.job.is_series_batch()
            {
                continue;
            }
            let before = delivery.job.byte_len();
            if let DeliveryJob::Telegram {
                job:
                    TelegramDeliveryJob::Library(ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
                        library_id: lib,
                        series_entity_id: sid,
                        version_ids: existing,
                        overflow_count: overflow,
                    })),
                ..
            } = &mut delivery.job
                && *lib == library_id
                && *sid == series_entity_id
            {
                merge_versions(existing, overflow, version_ids, overflow_count, room);
                let delta = delivery.job.byte_len() - before;
                q.bytes += delta;
                self.bytes += delta;
                return true;
            }
        }
        false
    }

    pub(super) fn push_or_merge_telegram_series(
        &mut self,
        key: SeriesBatchKey,
        version_ids: Vec<i64>,
        overflow_count: usize,
        ext_ep: usize,
        ext_global: usize,
    ) -> bool {
        if self.try_merge_pending_telegram_series(
            key.endpoint_id,
            key.updated_at,
            key.library_id,
            key.series_entity_id,
            &version_ids,
            overflow_count,
        ) {
            return true;
        }
        let job = ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
            library_id: key.library_id,
            series_entity_id: key.series_entity_id,
            version_ids,
            overflow_count,
        })
        .into();
        self.push_telegram(key.endpoint_id, key.updated_at, job, ext_ep, ext_global)
    }

    pub(super) fn group(
        &mut self,
        groups: &mut HashMap<SeriesGroupKey, PendingSeriesGroup>,
        key: SeriesGroupKey,
        item: i64,
        pending: &TelegramCoalescer,
    ) {
        if !self.room(key.endpoint_id, 0, pending)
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

    pub(super) fn release_group(&mut self, id: Uuid, count: usize) {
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
            let bytes = item.job.byte_len();
            self.bytes -= bytes;
            q.bytes -= bytes;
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
        let (retry, delay) = match &mut head.job {
            DeliveryJob::Webhook(_) => {
                let retry = RETRY_DELAYS.get(head.attempts).copied();
                (retry, retry.max(attempt.cooldown))
            }
            DeliveryJob::Telegram {
                force_text_only, ..
            } => {
                *force_text_only |= attempt.photo_permanently_rejected;
                let retry = TELEGRAM_RETRY_DELAYS.get(head.attempts).copied();
                (retry, retry.map(|delay| attempt.cooldown.unwrap_or(delay)))
            }
        };
        if let Some(delay) = delay {
            q.parked = Some(ParkState::Until {
                updated_at: head.updated_at,
                deadline: Deadline::now().checked_add(delay),
            });
        }
        head.attempts += 1;
        retry.is_some()
    }

    pub(super) fn drop_pending_telegram_on_shutdown(&mut self) {
        self.take_archives(|_, _| true);
        self.endpoints.retain(|&id, q| {
            let mut active = self.owners.values().any(|owner| owner.endpoint_id == id);
            let drop_head = !active
                && q.items
                    .front()
                    .is_some_and(|head| matches!(head.job, DeliveryJob::Telegram { .. }));
            q.items.retain(|delivery| {
                if std::mem::take(&mut active) || matches!(delivery.job, DeliveryJob::Webhook(_)) {
                    return true;
                }
                let bytes = delivery.job.byte_len();
                self.bytes -= bytes;
                q.bytes -= bytes;
                self.count -= 1;
                false
            });
            if drop_head && q.parked.take().is_some() && !q.items.is_empty() {
                self.ready.push_back(id);
            }
            q.grouped != 0 || !q.items.is_empty()
        });
        self.ready
            .retain(|id| self.endpoints.get(id).is_some_and(|q| !q.items.is_empty()));
    }

    pub(super) fn next_wakeup(&self) -> Option<Deadline> {
        self.endpoints
            .values()
            .filter_map(|q| q.parked.as_ref()?.deadline())
            .chain(self.archives.values().map(|(window, _)| window.flush_at))
            .min()
    }

    pub(super) fn wake_due(&mut self, now: Deadline) {
        self.wake_if(|_, state| state.deadline().is_some_and(|end| end <= now));
    }

    /// Resume endpoints parked in `WaitingForChat` once no worker or synchronous
    /// test holds the chat reservation (nor awaits worker feedback).
    pub(super) fn wake_released_chats(&mut self, throttle: &Mutex<ChatThrottle>) {
        let throttle = emby_core::concurrency::lock_unpoisoned(throttle);
        let owners = &self.owners;
        let ready = &mut self.ready;
        self.endpoints.retain(|&id, q| {
            let unpark = matches!(
                &q.parked,
                Some(ParkState::WaitingForChat { chat_key, .. })
                    if !owners
                        .values()
                        .any(|owner| owner.chat_key.as_ref() == Some(chat_key))
                        && !throttle.is_in_flight(chat_key)
            );
            if unpark {
                q.parked = None;
                if !q.items.is_empty() {
                    ready.push_back(id);
                }
            }
            q.grouped != 0 || !q.items.is_empty()
        });
    }

    fn wake_chat(&mut self, chat_key: &(String, String)) {
        self.wake_if(|_, state| {
            matches!(state, ParkState::WaitingForChat { chat_key: key, .. } if key == chat_key)
        });
    }

    fn retire_stale(&mut self, snapshot: &ConfigSnapshot) {
        self.wake_if(|id, state| snapshot.live(id, state.updated_at()).is_none());
    }

    fn wake_if(&mut self, should_wake: impl Fn(Uuid, &ParkState) -> bool) {
        self.endpoints.retain(|&id, q| {
            if let Some(state) = &q.parked
                && should_wake(id, state)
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

// Check the candidate before replacing the queued snapshot. A clone may
// shrink spare capacity, so account for decreases as well as growth.
fn merge_archive(
    batch: &mut ArchiveBatch,
    incoming: &ArchiveBatch,
    endpoint_bytes: &mut usize,
    global_bytes: &mut usize,
) -> bool {
    let mut candidate = batch.clone();
    if !candidate.merge(incoming) {
        return false;
    }
    let before = batch.heap_bytes();
    let after = candidate.heap_bytes();
    if *endpoint_bytes - before + after > ENDPOINT_BYTES
        || *global_bytes - before + after > GLOBAL_BYTES
    {
        warn!(id = %batch.key.endpoint_id, "Archive notification byte budget exhausted");
        return false;
    }
    *endpoint_bytes = *endpoint_bytes - before + after;
    *global_bytes = *global_bytes - before + after;
    *batch = candidate;
    true
}

fn merge_versions(
    existing: &mut Vec<i64>,
    overflow: &mut usize,
    incoming: &[i64],
    incoming_overflow: usize,
    room_bytes: usize,
) {
    let limit = MAX_SERIES_BATCH_VERSION_IDS.min(existing.len() + room_bytes / size_of::<i64>());
    let mut seen: HashSet<_> = existing.iter().copied().collect();
    *overflow = overflow.saturating_add(incoming_overflow);
    for id in incoming.iter().copied().filter(|id| seen.insert(*id)) {
        if existing.len() < limit {
            existing.push(id);
        } else {
            *overflow = overflow.saturating_add(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        dispatcher::{delivery_record, retry_after, sample_config, telegram_endpoint, wash_event},
        payload::build_test_payload,
    };
    use super::*;
    use reqwest::header::HeaderMap;

    #[tokio::test(start_paused = true)]
    async fn archive_reservations_balance_on_flush_merge_retry_and_retirement() -> anyhow::Result<()>
    {
        let endpoint = Arc::new(telegram_endpoint()?);
        let mut snapshot = ConfigSnapshot::default();
        let id = endpoint.id;
        snapshot.endpoints.insert(id, endpoint.clone());
        let mut queues = Deliveries::default();
        let pending = TelegramCoalescer::new();
        let enqueue = |queues: &mut Deliveries, item| {
            let Some(batch) = ArchiveBatch::new(&endpoint, Arc::new(wash_event(item, Some(7))))
            else {
                panic!("missing archive batch")
            };
            queues.enqueue_archive(&endpoint, batch, &pending);
        };
        for item in 1..=3 {
            enqueue(&mut queues, item);
            enqueue(&mut queues, item);
            assert_eq!(
                queues.next_wakeup(),
                Some(Deadline::now() + Duration::from_secs(5))
            );
            tokio::time::advance(Duration::from_secs(5)).await;
            queues.flush_archives(Deadline::now(), &snapshot, &pending);
            assert!(queues.next_wakeup().is_none());
            assert_eq!(queues.bytes, queues.endpoints[&id].bytes);
            assert_eq!(
                queues.bytes,
                queues
                    .queued_jobs(id)
                    .map(DeliveryJob::byte_len)
                    .sum::<usize>()
            );
            if item == 2 {
                assert_eq!(queues.count, 1);
                assert_eq!(queues.ready.pop_front(), Some(id));
                let failed = Attempt {
                    retryable: true,
                    ..Attempt::skipped()
                };
                assert!(queues.park(id, &snapshot, &failed));
                tokio::time::advance(TELEGRAM_RETRY_DELAYS[0]).await;
                queues.wake_due(Deadline::now());
            }
        }
        let counts: Vec<_> = queues
            .queued_jobs(id)
            .map(|job| {
                let DeliveryJob::Telegram {
                    job: TelegramDeliveryJob::Archive(batch),
                    ..
                } = job
                else {
                    panic!("expected wash")
                };
                batch.series_message(None, Deadline::now()).total_count
            })
            .collect();
        assert_eq!(counts, [2, 1]);
        enqueue(&mut queues, 4);
        queues.invalidate(&ConfigSnapshot::default(), &mut HashMap::new());
        assert_eq!((queues.count, queues.bytes), (0, 0));
        assert!(queues.endpoints.is_empty() && queues.next_wakeup().is_none());
        enqueue(&mut queues, 5);
        queues.drop_pending_telegram_on_shutdown();
        assert_eq!((queues.count, queues.bytes), (0, 0));
        assert!(queues.endpoints.is_empty() && queues.next_wakeup().is_none());
        Ok(())
    }

    #[test]
    fn batch_queue_preserves_thousand_deletes_and_prior_playback_order() {
        let ep = Uuid::new_v4();
        let mut queues = Deliveries::default();
        let pending = TelegramCoalescer::new();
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
            queues.push(ep, updated_at, Arc::new(body), &pending);
        }
        assert_eq!(queues.count, 1001);
        for idx in 0..=1000 {
            assert_eq!(queues.ready.pop_front(), Some(ep));
            let DeliveryJob::Webhook(head) = &queues.endpoints[&ep].items[0].job else {
                panic!("expected a webhook payload");
            };
            assert_eq!(
                head.event,
                if idx == 0 {
                    "playback.start"
                } else {
                    "library.deleted"
                }
            );
            assert!(
                String::from_utf8_lossy(&head.json).contains(&format!(r#""Title":"item-{idx}""#))
            );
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
        assert!(snapshot.live(key.endpoint_id, key.updated_at).is_some());

        cfg.updated_at += chrono::Duration::microseconds(1);
        let super::super::EndpointTarget::Webhook(target) = &mut cfg.target else {
            panic!("expected a webhook destination");
        };
        target.url = "https://example.invalid/new".into();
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
                        json: Bytes::from_static(b"{}"),
                    }),
                    &TelegramCoalescer::new(),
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
            json: Bytes::from_static(b"{}"),
        });
        queues.push(id, cfg.updated_at, body.clone(), &TelegramCoalescer::new());
        let other = Uuid::new_v4();
        queues.push(other, cfg.updated_at, body, &TelegramCoalescer::new());
        assert_eq!(queues.ready.pop_front(), Some(id));
        let mut headers = HeaderMap::new();
        headers.insert(reqwest::header::RETRY_AFTER, "120".parse()?);
        let attempt = Attempt {
            record: Some(delivery_record(
                &cfg,
                "x",
                String::new(),
                Some(429),
                false,
                1,
                None,
            )),
            telegram: None,
            retryable: true,
            cooldown: retry_after(&headers),
            photo_permanently_rejected: false,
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

    #[tokio::test(start_paused = true)]
    async fn group_debounce_has_absolute_deadline_and_shared_capacity() {
        let mut queues = Deliveries::default();
        let mut groups = HashMap::new();
        let pending = TelegramCoalescer::new();
        let key = SeriesGroupKey {
            endpoint_id: Uuid::new_v4(),
            updated_at: Utc::now(),
            library_id: 1,
            series_id: 2,
        };
        let now = Deadline::now();
        for item in 0..8 {
            queues.group(&mut groups, key, item, &pending);
            tokio::time::advance(Duration::from_secs(4)).await;
        }
        assert_eq!(groups[&key].flush_at, now + MAX_GROUP_AGE);
        for item in 0..=MAX_PER_ENDPOINT_QUEUE {
            queues.group(&mut groups, key, item as i64, &pending);
        }
        assert_eq!(queues.count, MAX_PER_ENDPOINT_QUEUE);
    }

    fn series_key(endpoint_id: Uuid, updated_at: DateTime<Utc>) -> SeriesBatchKey {
        SeriesBatchKey {
            endpoint_id,
            updated_at,
            library_id: 1,
            series_entity_id: 2,
        }
    }

    fn series_at(queues: &Deliveries, id: Uuid, index: usize) -> (&[i64], usize) {
        let DeliveryJob::Telegram {
            job:
                TelegramDeliveryJob::Library(ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
                    version_ids,
                    overflow_count,
                    ..
                })),
            ..
        } = &queues.endpoints[&id].items[index].job
        else {
            panic!("expected a series batch");
        };
        (version_ids, *overflow_count)
    }

    #[tokio::test]
    async fn telegram_queue_merges_pending_series_batch_in_place() -> anyhow::Result<()> {
        let mut queues = Deliveries::default();
        let id = Uuid::new_v4();
        let rev = Utc::now();
        let push = |q: &mut Deliveries, ids, overflow| {
            q.push_or_merge_telegram_series(series_key(id, rev), ids, overflow, 0, 0)
        };
        assert!(push(&mut queues, vec![3, 4], 1));
        assert!(push(&mut queues, vec![4, 5, 5], 2));
        assert_eq!(series_at(&queues, id, 0), (&[3, 4, 5][..], 3));
        let bytes = size_of::<TelegramDeliveryJob>() + 3 * size_of::<i64>();
        assert_eq!((queues.count, queues.bytes), (1, bytes));
        assert_eq!(queues.ready.pop_front(), Some(id));

        let worker = tokio::spawn(std::future::ready(()));
        queues.started(worker.id(), id, None);
        assert!(push(&mut queues, vec![6, 7], 0));
        assert!(push(&mut queues, (7..=506).collect(), 2));
        assert_eq!(queues.count, 2);
        assert!(queues.ready.is_empty());
        assert_eq!(series_at(&queues, id, 0), (&[3, 4, 5][..], 3));
        let (versions, overflow) = series_at(&queues, id, 1);
        assert_eq!(versions.len(), MAX_SERIES_BATCH_VERSION_IDS);
        assert_eq!(versions.last(), Some(&505));
        assert_eq!(overflow, 3);
        queues.drop_pending_telegram_on_shutdown();
        assert_eq!(queues.count, 1);
        assert_eq!((queues.bytes, queues.endpoints[&id].bytes), (bytes, bytes));
        assert_eq!(series_at(&queues, id, 0), (&[3, 4, 5][..], 3));
        worker.await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn rejected_photo_retries_stay_text_only_on_parked_head() {
        let cfg = sample_config();
        let (id, rev) = (cfg.id, cfg.updated_at);
        let mut snapshot = ConfigSnapshot::default();
        snapshot.endpoints.insert(id, Arc::new(cfg));
        let mut queues = Deliveries::default();
        assert!(queues.push_telegram(id, rev, movie_job(), 0, 0));
        assert!(matches!(
            queues.endpoints[&id].items[0].job,
            DeliveryJob::Telegram {
                force_text_only: false,
                ..
            }
        ));
        for rejected in [true, false] {
            assert_eq!(queues.ready.pop_front(), Some(id));
            let attempt = Attempt {
                retryable: true,
                cooldown: Some(Duration::from_secs(5)),
                photo_permanently_rejected: rejected,
                ..Attempt::skipped()
            };
            assert!(queues.park(id, &snapshot, &attempt));
            assert!(matches!(
                queues.endpoints[&id].items[0].job,
                DeliveryJob::Telegram {
                    force_text_only: true,
                    ..
                }
            ));
            tokio::time::advance(Duration::from_secs(5)).await;
            queues.wake_due(Deadline::now());
        }
        assert_eq!(queues.ready.pop_front(), Some(id));
    }

    #[test]
    fn telegram_bytes_balance_on_merge_advance_invalidate_and_shutdown() {
        let id = Uuid::new_v4();
        let rev = Utc::now();
        let key = series_key(id, rev);
        let mut queues = Deliveries::default();
        for removal in 0..3 {
            assert!(queues.push_or_merge_telegram_series(key, vec![3], 0, 0, 0));
            let initial = size_of::<TelegramDeliveryJob>() + size_of::<i64>();
            assert_eq!(
                (queues.bytes, queues.endpoints[&id].bytes),
                (initial, initial)
            );
            assert!(queues.try_merge_pending_telegram_series(id, rev, 1, 2, &[3, 4, 4], 2));
            let merged = initial + size_of::<i64>();
            assert_eq!(
                (queues.bytes, queues.endpoints[&id].bytes),
                (merged, merged)
            );
            assert_eq!(series_at(&queues, id, 0), (&[3, 4][..], 2));
            match removal {
                0 => {
                    assert_eq!(queues.ready.pop_front(), Some(id));
                    queues.advance(id);
                }
                1 => queues.invalidate(&ConfigSnapshot::default(), &mut HashMap::new()),
                _ => queues.drop_pending_telegram_on_shutdown(),
            }
            assert_eq!((queues.count, queues.bytes), (0, 0));
            assert!(queues.endpoints.is_empty());
            assert!(queues.ready.is_empty());
        }
    }

    #[test]
    fn telegram_merge_charges_only_versions_fitting_both_byte_limits() {
        let id = Uuid::new_v4();
        let rev = Utc::now();
        let key = series_key(id, rev);
        let mut queues = Deliveries::default();
        assert!(queues.push_or_merge_telegram_series(key, vec![1], 0, 0, 0));
        // Fill endpoint and global budgets with shared payloads, leaving one ID slot.
        let remaining = ENDPOINT_BYTES - queues.bytes - size_of::<i64>();
        let pending = TelegramCoalescer::new();
        let fill = |bytes| {
            Arc::new(EncodedPayload {
                event: "x".into(),
                json: Bytes::from(vec![0; bytes]),
            })
        };
        queues.push(id, rev, fill(remaining), &pending);
        assert!(queues.try_merge_pending_telegram_series(id, rev, 1, 2, &[2, 3, 3], 1));
        assert_eq!(series_at(&queues, id, 0), (&[1, 2][..], 2));
        assert_eq!(queues.endpoints[&id].bytes, ENDPOINT_BYTES);
        assert!(!queues.push_telegram(id, rev, movie_job(), 0, 0));
        let full = fill(ENDPOINT_BYTES);
        for _ in 0..2 {
            queues.push(Uuid::new_v4(), rev, full.clone(), &pending);
        }
        let other = Uuid::new_v4();
        assert!(queues.push_or_merge_telegram_series(series_key(other, rev), vec![1], 0, 0, 0));
        queues.push(Uuid::new_v4(), rev, fill(remaining), &pending);
        assert!(queues.try_merge_pending_telegram_series(other, rev, 1, 2, &[2, 3], 0));
        assert_eq!(series_at(&queues, other, 0), (&[1, 2][..], 1));
        assert_eq!(queues.bytes, GLOBAL_BYTES);
        assert!(!queues.push_telegram(other, rev, movie_job(), 0, 0));
        queues.invalidate(&ConfigSnapshot::default(), &mut HashMap::new());
        assert_eq!((queues.count, queues.bytes), (0, 0));
    }

    fn movie_job() -> TelegramDeliveryJob {
        ReadyTelegramJob::Unit(BulkDigestUnit::Movie {
            library_id: 1,
            entity_id: 2,
            version_id: 3,
        })
        .into()
    }

    #[test]
    fn oversized_generic_event_cannot_create_a_new_endpoint_queue() {
        let event = WebhookEvent::ItemUserData {
            kind: emby_core::webhook::ItemUserDataWebhookKind::Rate,
            user_id: Uuid::new_v4(),
            item_id: 1,
            library_id: Some(1),
            device_id: String::with_capacity(ENDPOINT_BYTES),
            is_favorite: Some(true),
        };
        let job = TelegramDeliveryJob::GenericEvent {
            event: Arc::new(event),
        };
        let mut queues = Deliveries::default();
        assert!(!queues.push_telegram(Uuid::new_v4(), Utc::now(), job, 0, 0));
        assert!(queues.endpoints.is_empty());
        assert_eq!((queues.count, queues.bytes), (0, 0));
    }

    #[test]
    fn provider_ids_charge_nested_json_keys_arrays_and_strings() {
        let ids = serde_json::json!({"Tmdb": ["12345", {"other": "test"}]});
        let containers = 2 * size_of::<(String, Value)>() + 2 * size_of::<Value>();
        assert!(ids.heap_bytes() >= containers + "Tmdb12345othertest".len());
    }

    #[test]
    fn telegram_estimates_digest_versions_and_shared_event_storage() {
        let digest = TelegramDeliveryJob::Library(ReadyTelegramJob::BulkDigest {
            units: vec![
                BulkDigestUnit::Movie {
                    library_id: 1,
                    entity_id: 2,
                    version_id: 3,
                },
                BulkDigestUnit::SeriesBatch {
                    library_id: 1,
                    series_entity_id: 4,
                    version_ids: vec![5, 6, 7],
                    overflow_count: 20,
                },
            ],
            overflow_count: 0,
            distinct_units: 2,
        });
        let base = size_of::<TelegramDeliveryJob>();
        assert_eq!(
            digest.estimated_bytes(),
            base + 2 * size_of::<BulkDigestUnit>() + 3 * size_of::<i64>()
        );
        let event = TelegramDeliveryJob::GenericEvent {
            event: Arc::new(WebhookEvent::LibraryNew {
                library_id: 1,
                item_ids: vec![1, 2, 3],
            }),
        };
        assert_eq!(
            event.estimated_bytes(),
            base + size_of::<WebhookEvent>() + 3 * size_of::<i64>()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn telegram_retry_uses_exact_cooldown_and_stops_after_two_retries() {
        let cfg = sample_config();
        let (id, rev) = (cfg.id, cfg.updated_at);
        let mut snapshot = ConfigSnapshot::default();
        snapshot.endpoints.insert(id, Arc::new(cfg));
        let mut queues = Deliveries::default();
        assert!(queues.push_or_merge_telegram_series(series_key(id, rev), vec![3], 0, 0, 0));
        let mut attempt = Attempt {
            retryable: true,
            ..Attempt::skipped()
        };
        for cooldown in [None, Some(Duration::from_secs(2))] {
            assert_eq!(queues.ready.pop_front(), Some(id));
            attempt.cooldown = cooldown;
            assert!(queues.park(id, &snapshot, &attempt));
            let delay = cooldown.unwrap_or(Duration::from_secs(1));
            assert_eq!(queues.next_wakeup(), Some(Deadline::now() + delay));
            tokio::time::advance(delay).await;
            queues.wake_due(Deadline::now());
        }
        assert_eq!(queues.ready.pop_front(), Some(id));
        assert!(!queues.park(id, &snapshot, &attempt));
        assert!(queues.next_wakeup().is_none());
    }

    #[test]
    fn coalescer_and_queues_share_endpoint_and_global_limits() {
        let mut queues = Deliveries::default();
        let id = Uuid::new_v4();
        let rev = Utc::now();
        assert!(!queues.has_room_for_coalescer(id, MAX_PER_ENDPOINT_QUEUE, MAX_PER_ENDPOINT_QUEUE));
        assert!(!queues.has_room_for_coalescer(id, 0, MAX_GLOBAL_QUEUE));
        assert!(queues.push_or_merge_telegram_series(series_key(id, rev), vec![3], 0, 0, 0));
        assert!(!queues.has_room_for_coalescer(id, MAX_PER_ENDPOINT_QUEUE - 1, 0));
        assert!(!queues.has_room_for_coalescer(Uuid::new_v4(), 0, MAX_GLOBAL_QUEUE - 1));
        queues.drop_pending_telegram_on_shutdown();
        assert!(queues.ready.is_empty());
        assert!(queues.endpoints.is_empty());
        assert_eq!(queues.count, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn merge_skips_parked_retry_head_and_merges_into_tail_batch() {
        let cfg = sample_config();
        let (id, rev) = (cfg.id, cfg.updated_at);
        let mut snapshot = ConfigSnapshot::default();
        snapshot.endpoints.insert(id, Arc::new(cfg));
        let mut queues = Deliveries::default();
        assert!(queues.push_or_merge_telegram_series(series_key(id, rev), vec![1], 0, 0, 0));
        let owner_id = tokio::task::JoinSet::<()>::new().spawn(async {}).id();
        assert_eq!(queues.ready.pop_front(), Some(id));
        queues.started(owner_id, id, None);
        assert!(queues.push_or_merge_telegram_series(series_key(id, rev), vec![2], 0, 0, 0));
        queues.finish_owner(owner_id);
        let retry = Attempt {
            retryable: true,
            cooldown: Some(Duration::from_secs(5)),
            photo_permanently_rejected: true,
            ..Attempt::skipped()
        };
        assert!(queues.park(id, &snapshot, &retry));
        assert!(queues.try_merge_pending_telegram_series(id, rev, 1, 2, &[3], 0));
        let Some(q) = queues.endpoints.get(&id) else {
            panic!("missing endpoint queue");
        };
        assert_eq!(q.items.len(), 2);
        assert!(matches!(
            &q.items[0].job,
            DeliveryJob::Telegram {
                job: TelegramDeliveryJob::Library(ReadyTelegramJob::Unit(
                    BulkDigestUnit::SeriesBatch { version_ids, .. }
                )),
                force_text_only: true,
            } if version_ids == &[1]
        ));
        assert!(matches!(
            &q.items[1].job,
            DeliveryJob::Telegram {
                job: TelegramDeliveryJob::Library(ReadyTelegramJob::Unit(
                    BulkDigestUnit::SeriesBatch { version_ids, .. }
                )),
                force_text_only: false,
            } if version_ids == &[2, 3]
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn endpoint_parked_during_test_send_resumes_and_honors_post_test_pacing() {
        let mut cfg = sample_config();
        cfg.target = super::super::EndpointTarget::Telegram(
            super::super::telegram::config::TelegramTarget {
                bot_token: "123456789:AAH_test_token_value_1234567890".into(),
                chat_id: "123456789".into(),
                message_thread_id: None,
                api_base_url: super::super::telegram::config::DEFAULT_TELEGRAM_API_BASE_URL.into(),
                image_mode: super::super::telegram::config::TelegramImageMode::BackdropFirst,
                disable_notification: false,
                debounce_seconds: 30,
                max_batch_seconds: 180,
                edit_window_minutes: 15,
                bulk_digest_threshold: 5,
            },
        );
        let (id, rev) = (cfg.id, cfg.updated_at);
        let Some(target) = cfg.target.as_telegram() else {
            panic!("expected telegram config");
        };
        let chat_key = target.canonical_chat_key();
        let is_group = target.is_group_or_channel();
        let mut snapshot = ConfigSnapshot::default();
        snapshot.endpoints.insert(id, Arc::new(cfg));

        let throttle = Arc::new(Mutex::new(ChatThrottle::new()));
        let released = Arc::new(tokio::sync::Notify::new());
        let notified = released.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let Ok(test_guard) = super::super::telegram::rate_limit::reserve_chat_for_test(
            &throttle,
            chat_key.clone(),
            Deadline::now(),
            Some(Arc::clone(&released)),
        ) else {
            panic!("test reservation should succeed");
        };

        let mut queues = Deliveries::default();
        assert!(queues.push_or_merge_telegram_series(series_key(id, rev), vec![1], 0, 0, 0));
        // Endpoint parks in WaitingForChat while test holds the chat reservation.
        assert!(
            queues
                .next_ready(&snapshot, &throttle, Deadline::now())
                .is_none()
        );
        assert!(queues.next_wakeup().is_none());

        // Still held: wake_released_chats must not unpark prematurely.
        queues.wake_released_chats(&throttle);
        assert!(queues.ready.is_empty());

        // Test records pacing then drops its guard -> Notify fires and endpoint resumes.
        emby_core::concurrency::lock_unpoisoned(&throttle).record_send(
            chat_key,
            is_group,
            Deadline::now(),
        );
        drop(test_guard);
        notified.await;

        queues.wake_released_chats(&throttle);
        assert_eq!(queues.ready.len(), 1);
        // Transitions from WaitingForChat to Until(post-test pacing deadline).
        assert!(
            queues
                .next_ready(&snapshot, &throttle, Deadline::now())
                .is_none()
        );
        let Some(pacing_until) = queues.next_wakeup() else {
            panic!("expected post-test pacing deadline");
        };
        let wait = pacing_until.saturating_duration_since(Deadline::now());
        assert!(wait >= Duration::from_millis(1100));

        tokio::time::advance(wait).await;
        queues.wake_due(Deadline::now());
        assert!(
            queues
                .next_ready(&snapshot, &throttle, Deadline::now())
                .is_some()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn has_active_telegram_series_tracks_in_flight_and_retrying_head_only()
    -> anyhow::Result<()> {
        let endpoint = Arc::new(telegram_endpoint()?);
        let id = endpoint.id;
        let rev = endpoint.updated_at;
        let mut snapshot = ConfigSnapshot::default();
        snapshot.endpoints.insert(id, Arc::clone(&endpoint));
        let throttle = Arc::new(Mutex::new(ChatThrottle::new()));

        let mut queues = Deliveries::default();
        assert!(queues.push_or_merge_telegram_series(series_key(id, rev), vec![1], 0, 0, 0));
        // Queued at attempts == 0 before worker starts -> not active (eligible for direct merge).
        assert!(!queues.has_active_telegram_series(id, rev, 1, 2));

        let _ = queues
            .next_ready(&snapshot, &throttle, Deadline::now())
            .expect("ready series batch");
        let dummy = tokio::spawn(async {});
        let task_id = dummy.id();
        dummy.await?;
        queues.started(task_id, id, None);
        assert!(queues.has_active_telegram_series(id, rev, 1, 2));
        assert!(!queues.has_active_telegram_series(id, rev, 1, 8));
        assert!(!queues.has_active_telegram_series(id, rev + chrono::Duration::seconds(1), 1, 2));

        // Worker fails with retryable error -> head parked with attempts == 1 -> still active!
        let retry_attempt = Attempt {
            retryable: true,
            ..Attempt::skipped()
        };
        assert!(
            queues
                .finish(Ok((task_id, retry_attempt)), &snapshot)
                .is_none()
        );
        assert!(queues.has_active_telegram_series(id, rev, 1, 2));
        Ok(())
    }
}
