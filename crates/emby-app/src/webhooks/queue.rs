//! Bounded per-destination FIFO delivery, grouped episode budgets and retries.
use super::dispatcher::{ConfigSnapshot, WebhookConfig, WebhookDeliveryRecord};
use super::payload::WebhookPayload;
use chrono::{DateTime, Utc};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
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
    pub(super) json: String,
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

pub(super) struct Attempt {
    pub(super) record: WebhookDeliveryRecord,
    pub(super) retryable: bool,
    pub(super) cooldown: Option<Duration>,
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
pub(super) struct Deliveries {
    endpoints: HashMap<Uuid, EndpointQueue>,
    ready: VecDeque<Uuid>,
    owners: HashMap<tokio::task::Id, Uuid>,
    pub(super) count: usize,
    bytes: usize,
}

impl Deliveries {
    pub(super) fn next(
        &mut self,
        snapshot: &ConfigSnapshot,
    ) -> Option<(Arc<WebhookConfig>, Arc<EncodedPayload>)> {
        while let Some(id) = self.ready.pop_front() {
            let Some(head) = self.endpoints.get(&id).and_then(|q| q.items.front()) else {
                continue;
            };
            if let Some(config) = snapshot.live(id, head.updated_at) {
                return Some((Arc::clone(config), Arc::clone(&head.body)));
            }
            self.advance(id);
        }
        None
    }

    pub(super) fn started(&mut self, task: tokio::task::Id, id: Uuid) {
        self.owners.insert(task, id);
    }

    pub(super) fn finish(
        &mut self,
        joined: Result<(tokio::task::Id, Attempt), tokio::task::JoinError>,
        snapshot: &ConfigSnapshot,
    ) -> Option<WebhookDeliveryRecord> {
        let (task, attempt) = match joined {
            Ok(done) => done,
            Err(error) => {
                warn!(%error, "Webhook delivery worker failed");
                if let Some(id) = self.owners.remove(&error.id()) {
                    self.advance(id);
                }
                return None;
            }
        };
        let id = self.owners.remove(&task)?;
        if self.park(id, snapshot, &attempt) {
            return None;
        }
        self.advance(id);
        Some(attempt.record)
    }

    pub(super) fn invalidate(
        &mut self,
        snapshot: &ConfigSnapshot,
        groups: &mut HashMap<SeriesGroupKey, PendingSeriesGroup>,
    ) {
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
            let mut active = self.owners.values().any(|&owner| owner == id);
            q.items.retain(|item| {
                if std::mem::take(&mut active) || snapshot.live(id, item.updated_at).is_some() {
                    return true;
                }
                self.count -= 1;
                self.bytes -= item.body.json.capacity();
                q.bytes -= item.body.json.capacity();
                false
            });
            q.grouped != 0 || !q.items.is_empty() || q.parked.is_some()
        });
        self.ready
            .retain(|id| self.endpoints.get(id).is_some_and(|q| !q.items.is_empty()));
    }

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

    pub(super) fn full_for_all(&self, configs: &[Arc<WebhookConfig>]) -> bool {
        let full = !configs.iter().any(|cfg| self.room(cfg.id, 1));
        if full {
            warn!("Webhook queue at capacity, dropping remaining event items");
        }
        full
    }

    pub(super) fn broadcast(&mut self, configs: &[Arc<WebhookConfig>], payload: &WebhookPayload) {
        let Some(body) = EncodedPayload::new(payload).map(Arc::new) else {
            return;
        };
        for cfg in configs {
            self.push(cfg.id, cfg.updated_at, Arc::clone(&body));
        }
    }

    pub(super) fn push(&mut self, id: Uuid, updated_at: DateTime<Utc>, body: Arc<EncodedPayload>) {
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

    pub(super) fn group(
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

    pub(super) fn next_wakeup(&self) -> Option<Deadline> {
        self.endpoints.values().filter_map(|q| q.parked?.1).min()
    }

    pub(super) fn wake_due(&mut self, now: Deadline) {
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

#[cfg(test)]
mod tests {
    use super::super::{
        dispatcher::{delivery_record, retry_after, sample_config},
        payload::build_test_payload,
    };
    use super::*;
    use reqwest::header::HeaderMap;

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
