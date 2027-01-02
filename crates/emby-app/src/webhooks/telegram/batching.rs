//! Debounce grouped episodes, then combine new publications per endpoint revision.
//! Confirmed series edits bypass the publication window and its digest threshold.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use emby_core::webhook::WebhookEvent;
use tokio::time::Instant;
use uuid::Uuid;

use super::config::TelegramTarget;
use super::format::{DEFAULT_BULK_DIGEST_PREVIEW_LIMIT, EpisodeSpan, compress_episode_spans};
use crate::webhooks::channel::NotificationEndpoint;
use crate::webhooks::payload::archive_display_text;

pub const MAX_SERIES_BATCH_VERSION_IDS: usize = 500;
pub const MAX_PUBLISH_WINDOW_UNITS: usize = 500;
pub const MAX_RECENT_SERIES_PER_ENDPOINT: usize = 256;
pub const MAX_RECENT_MERGED_ENTITY_IDS: usize = 500;
pub const STAGE_B_DEBOUNCE: Duration = Duration::from_secs(5);
pub const STAGE_B_MAX_WINDOW: Duration = Duration::from_secs(30);
pub const MAX_PENDING_PER_ENDPOINT: usize = 4096;
pub const MAX_PENDING_GLOBAL: usize = 16384;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TelegramItemKind {
    Movie,
    Episode,
}

impl TelegramItemKind {
    pub fn from_media_type(raw: &str) -> Option<Self> {
        match raw {
            "Movie" => Some(Self::Movie),
            "Episode" => Some(Self::Episode),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TelegramEnqueueItem {
    pub version_id: i64,
    pub entity_id: i64,
    pub library_id: i64,
    pub item_type: TelegramItemKind,
    pub series_entity_id: Option<i64>,
}

impl TelegramEnqueueItem {
    pub fn movie(library_id: i64, entity_id: i64, version_id: i64) -> Self {
        Self {
            version_id,
            entity_id,
            library_id,
            item_type: TelegramItemKind::Movie,
            series_entity_id: None,
        }
    }

    pub fn episode(
        library_id: i64,
        entity_id: i64,
        version_id: i64,
        series_entity_id: Option<i64>,
    ) -> Self {
        Self {
            version_id,
            entity_id,
            library_id,
            item_type: TelegramItemKind::Episode,
            series_entity_id,
        }
    }

    fn single_unit(self) -> BulkDigestUnit {
        match self.item_type {
            TelegramItemKind::Movie => BulkDigestUnit::Movie {
                library_id: self.library_id,
                entity_id: self.entity_id,
                version_id: self.version_id,
            },
            TelegramItemKind::Episode => BulkDigestUnit::SingleEpisode {
                library_id: self.library_id,
                entity_id: self.entity_id,
                version_id: self.version_id,
                series_entity_id: self.series_entity_id,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SeriesBatchKey {
    pub endpoint_id: Uuid,
    pub updated_at: DateTime<Utc>,
    pub library_id: i64,
    pub series_entity_id: i64,
}

impl SeriesBatchKey {
    pub fn edit_key(self) -> EditCacheKey {
        EditCacheKey {
            event_kind: "library.new",
            endpoint_id: self.endpoint_id,
            updated_at: self.updated_at,
            library_id: self.library_id,
            series_entity_id: self.series_entity_id,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EditCacheKey {
    pub event_kind: &'static str,
    pub endpoint_id: Uuid,
    pub updated_at: DateTime<Utc>,
    pub library_id: i64,
    pub series_entity_id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecentSeriesMessage {
    pub message_id: i64,
    pub has_photo: bool,
    pub sent_at: Instant,
    pub last_updated_at: Instant,
    pub merged_spans: Vec<EpisodeSpan>,
    pub merged_entity_ids: HashSet<i64>,
    /// Unique unnumbered episodes and count-only overflow, outside the spans.
    pub extra_count: usize,
    pub total_count: usize,
    pub total_bytes: u64,
}

impl RecentSeriesMessage {
    pub fn merge_batch(
        &mut self,
        incoming_spans: &[EpisodeSpan],
        numbered_entity_ids: &[i64],
        unnumbered_entity_ids: &[i64],
        overflow_count: usize,
        added_bytes: u64,
        now: Instant,
    ) {
        let previous = self.merged_entity_ids.len();
        // Beyond the cache limit we can still deduplicate within this incoming batch.
        let mut uncached = HashSet::new();
        for &id in unnumbered_entity_ids {
            if self.merged_entity_ids.len() < MAX_RECENT_MERGED_ENTITY_IDS {
                self.merged_entity_ids.insert(id);
            } else if !self.merged_entity_ids.contains(&id) {
                uncached.insert(id);
            }
        }
        let new_unnumbered = self.merged_entity_ids.len() - previous + uncached.len();
        for &id in numbered_entity_ids {
            if self.merged_entity_ids.len() >= MAX_RECENT_MERGED_ENTITY_IDS {
                break;
            }
            self.merged_entity_ids.insert(id);
        }
        self.extra_count = self
            .extra_count
            .saturating_add(new_unnumbered)
            .saturating_add(overflow_count);
        self.merged_spans = merge_episode_spans(&self.merged_spans, incoming_spans);
        self.total_count = span_episode_count(&self.merged_spans).saturating_add(self.extra_count);
        self.total_bytes = self.total_bytes.saturating_add(added_bytes);
        self.last_updated_at = now;
    }
}

pub fn span_episode_count(spans: &[EpisodeSpan]) -> usize {
    spans
        .iter()
        .map(|span| usize::try_from(i64::from(span.end) - i64::from(span.start) + 1).unwrap_or(0))
        .fold(0usize, usize::saturating_add)
}

pub fn merge_episode_spans(existing: &[EpisodeSpan], incoming: &[EpisodeSpan]) -> Vec<EpisodeSpan> {
    let entries: Vec<_> = existing
        .iter()
        .chain(incoming)
        .map(|span| {
            let end = (span.end > span.start).then_some(span.end);
            (span.season, span.start, end)
        })
        .collect();
    compress_episode_spans(&entries)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BulkDigestUnit {
    Movie {
        library_id: i64,
        entity_id: i64,
        version_id: i64,
    },
    SingleEpisode {
        library_id: i64,
        entity_id: i64,
        version_id: i64,
        series_entity_id: Option<i64>,
    },
    SeriesBatch {
        library_id: i64,
        series_entity_id: i64,
        version_ids: Vec<i64>,
        overflow_count: usize,
    },
}

impl BulkDigestUnit {
    pub(in crate::webhooks) fn version_heap_bytes(&self) -> usize {
        match self {
            Self::SeriesBatch { version_ids, .. } => size_of_val(version_ids.as_slice()),
            Self::Movie { .. } | Self::SingleEpisode { .. } => 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadyTelegramJob {
    Unit(BulkDigestUnit),
    BulkDigest {
        units: Vec<BulkDigestUnit>,
        overflow_count: usize,
        distinct_units: usize,
    },
}

impl From<BulkDigestUnit> for ReadyTelegramJob {
    fn from(unit: BulkDigestUnit) -> Self {
        Self::Unit(unit)
    }
}

#[derive(Debug)]
pub(in crate::webhooks) struct DebounceWindow {
    first_seen_at: Instant,
    pub(in crate::webhooks) flush_at: Instant,
    debounce: Duration,
    max_batch: Duration,
}

impl DebounceWindow {
    fn series(target: &TelegramTarget, now: Instant) -> Self {
        Self::new(
            now,
            Duration::from_secs(u64::from(target.debounce_seconds)),
            Duration::from_secs(u64::from(target.max_batch_seconds)),
        )
    }

    fn new(now: Instant, debounce: Duration, max_batch: Duration) -> Self {
        Self {
            first_seen_at: now,
            flush_at: now + debounce.min(max_batch),
            debounce,
            max_batch,
        }
    }

    pub(in crate::webhooks) fn slide(&mut self, now: Instant) {
        self.flush_at = (now + self.debounce).min(self.first_seen_at + self.max_batch);
    }
}

// Committed comparisons never enter the library.new publication/digest windows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum ArchiveKind {
    WashSeries(i64),
    WashItem(i64),
    Confirmation(Uuid),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(in crate::webhooks) struct ArchiveKey {
    pub endpoint_id: Uuid,
    pub updated_at: DateTime<Utc>,
    library_id: i64,
    event_kind: ArchiveKind,
}

/// Keep one snapshot per pending item. A second wash of any episode needs
/// that episode's own baseline, even if another episode represents the series.
#[derive(Clone)]
pub(in crate::webhooks) struct ArchiveBatch {
    pub key: ArchiveKey,
    pub event: Arc<WebhookEvent>,
    pub other_episodes: Vec<Arc<WebhookEvent>>,
    combined_wash: bool,
    overflow: usize,
}

impl ArchiveBatch {
    pub fn new(endpoint: &NotificationEndpoint, event: Arc<WebhookEvent>) -> Option<Self> {
        let event_kind = match event.as_ref() {
            WebhookEvent::ArchiveWashed {
                series_id: Some(series),
                ..
            } if endpoint.group_items => ArchiveKind::WashSeries(*series),
            WebhookEvent::ArchiveWashed { item_id, .. } => ArchiveKind::WashItem(*item_id),
            WebhookEvent::ArchiveNeedsConfirmation { task_id, .. } => {
                ArchiveKind::Confirmation(*task_id)
            }
            _ => return None,
        };
        Some(Self {
            key: ArchiveKey {
                endpoint_id: endpoint.id,
                updated_at: endpoint.updated_at,
                library_id: event.library_id()?,
                event_kind,
            },
            event,
            other_episodes: Vec::new(),
            combined_wash: false,
            overflow: 0,
        })
    }

    pub fn window(&self, target: &TelegramTarget, now: Instant) -> Option<DebounceWindow> {
        match self.key.event_kind {
            ArchiveKind::WashItem(_) => None,
            ArchiveKind::WashSeries(_) => Some(DebounceWindow::series(target, now)),
            ArchiveKind::Confirmation(_) => Some(DebounceWindow::new(
                now,
                STAGE_B_DEBOUNCE,
                STAGE_B_MAX_WINDOW,
            )),
        }
    }

    pub fn edit_key(&self) -> Option<EditCacheKey> {
        let ArchiveKind::WashSeries(series_entity_id) = self.key.event_kind else {
            return None;
        };
        Some(EditCacheKey {
            event_kind: self.event.event_id(),
            endpoint_id: self.key.endpoint_id,
            updated_at: self.key.updated_at,
            library_id: self.key.library_id,
            series_entity_id,
        })
    }

    fn washes(&self) -> impl Iterator<Item = &Arc<WebhookEvent>> {
        std::iter::once(&self.event).chain(&self.other_episodes)
    }

    pub fn merge(&mut self, incoming: &Self) -> bool {
        if self.key != incoming.key {
            return false;
        }
        if let WebhookEvent::ArchiveNeedsConfirmation {
            pending_count,
            reason_counts,
            ..
        } = incoming.event.as_ref()
        {
            let WebhookEvent::ArchiveNeedsConfirmation {
                pending_count: total,
                reason_counts: counts,
                ..
            } = Arc::make_mut(&mut self.event)
            else {
                return false;
            };
            *total = total.saturating_add(*pending_count);
            add_reasons(counts, reason_counts);
            return true;
        }
        let mut changed = incoming.overflow > 0;
        self.overflow = self.overflow.saturating_add(incoming.overflow);
        for event in &incoming.other_episodes {
            changed |= self.merge_wash(event, false);
        }
        changed |= self.merge_wash(&incoming.event, incoming.combined_wash);
        changed
    }

    fn merge_wash(&mut self, incoming: &Arc<WebhookEvent>, combined: bool) -> bool {
        let WebhookEvent::ArchiveWashed {
            item_id, summary, ..
        } = incoming.as_ref()
        else {
            return false;
        };
        let same_item = |event: &Arc<WebhookEvent>| {
            matches!(
                event.as_ref(), WebhookEvent::ArchiveWashed { item_id: id, .. } if id == item_id
            )
        };
        let other = if same_item(&self.event) {
            None
        } else if let Some(other) = self
            .other_episodes
            .iter_mut()
            .find(|event| same_item(event))
        {
            Some(other)
        } else {
            self.add_episode(Arc::clone(incoming), combined);
            return true;
        };
        let current = other.as_deref().unwrap_or(&self.event);
        let WebhookEvent::ArchiveWashed { summary: first, .. } = current.as_ref() else {
            return false;
        };
        // A replay cannot roll back the comparison or extend the debounce.
        if summary.committed_content_revision <= first.committed_content_revision {
            return false;
        }
        // Promote the upgraded item and retain its original pre-wash values.
        let mut latest = incoming.as_ref().clone();
        if let WebhookEvent::ArchiveWashed { summary, .. } = &mut latest {
            summary.old_quality_label = first.old_quality_label.clone();
            summary.old_score = first.old_score;
            summary.old_size_bytes = first.old_size_bytes;
        }
        if let Some(other) = other {
            std::mem::swap(&mut self.event, other);
        }
        self.event = Arc::new(latest);
        self.combined_wash = true;
        true
    }

    fn add_episode(&mut self, mut event: Arc<WebhookEvent>, combined: bool) {
        // A whole debounce window may join a previously queued series.
        if combined {
            std::mem::swap(&mut self.event, &mut event);
            self.combined_wash = true;
        }
        if self.other_episodes.len() + 1 < MAX_SERIES_BATCH_VERSION_IDS {
            self.other_episodes.push(event);
        } else {
            self.overflow = self.overflow.saturating_add(1);
        }
    }

    pub fn series_message(
        &self,
        recent: Option<RecentSeriesMessage>,
        now: Instant,
    ) -> RecentSeriesMessage {
        let mut message = recent.unwrap_or_else(|| RecentSeriesMessage {
            message_id: 0,
            has_photo: false,
            sent_at: now,
            last_updated_at: now,
            merged_spans: Vec::new(),
            merged_entity_ids: HashSet::new(),
            extra_count: 0,
            total_count: 0,
            total_bytes: 0,
        });
        if self.edit_key().is_none() {
            return message;
        }
        let mut spans = Vec::new();
        let mut numbered = Vec::new();
        let mut unnumbered = Vec::new();
        for event in self.washes() {
            let WebhookEvent::ArchiveWashed {
                item_id, summary, ..
            } = event.as_ref()
            else {
                continue;
            };
            if let Some(span) = summary.season_episode.as_deref().and_then(wash_span) {
                spans.push(span);
                numbered.push(*item_id);
            } else {
                unnumbered.push(*item_id);
            }
        }
        message.merge_batch(&spans, &numbered, &unnumbered, self.overflow, 0, now);
        message
    }
}

pub(in crate::webhooks) fn prepare_telegram_event(mut event: WebhookEvent) -> Arc<WebhookEvent> {
    if let WebhookEvent::ArchiveNeedsConfirmation { reason_counts, .. } = &mut event {
        let raw = std::mem::take(reason_counts);
        add_reasons(reason_counts, &raw);
    }
    Arc::new(event)
}

// Preserve the total even when the number of distinct reasons exceeds the
// digest preview. Never retain raw diagnostic paths as grouping labels.
fn add_reasons(counts: &mut Vec<(String, usize)>, incoming: &[(String, usize)]) {
    for (reason, n) in incoming {
        if *n == 0 {
            continue;
        }
        let reason = archive_display_text(reason).unwrap_or("其他");
        if let Some((_, count)) = counts.iter_mut().find(|(name, _)| name == reason) {
            *count = count.saturating_add(*n);
        } else if counts.len() < DEFAULT_BULK_DIGEST_PREVIEW_LIMIT {
            counts.push((reason.to_owned(), *n));
        } else if let Some((_, count)) = counts.iter_mut().find(|(name, _)| name == "其他") {
            *count = count.saturating_add(*n);
        } else if let Some((name, count)) = counts.last_mut() {
            *name = "其他".into();
            *count = count.saturating_add(*n);
        }
    }
}

fn wash_span(label: &str) -> Option<EpisodeSpan> {
    let (season, episodes) = label.strip_prefix('S')?.split_once('E')?;
    let season = season.parse().ok()?;
    let (first, rest) = episodes.split_at(episodes.bytes().take_while(u8::is_ascii_digit).count());
    let start = first.parse().ok()?;
    let end = if rest.is_empty() {
        start
    } else {
        let (end, tail) =
            emby_core::episode_range::parse_episode_range_continuation(Some(season), start, rest)?;
        tail.is_empty().then_some(end)?
    };
    (season >= 0).then_some(EpisodeSpan { season, start, end })
}

#[derive(Debug)]
struct PendingSeriesBatch {
    timer: DebounceWindow,
    edit_window: Duration,
    bulk_digest_threshold: u16,
    version_ids: Vec<i64>,
    seen_versions: HashSet<i64>,
    overflow_count: usize,
}

impl PendingSeriesBatch {
    fn new(target: &TelegramTarget, now: Instant) -> Self {
        Self {
            timer: DebounceWindow::series(target, now),
            edit_window: Duration::from_secs(u64::from(target.edit_window_minutes) * 60),
            bulk_digest_threshold: target.bulk_digest_threshold,
            version_ids: Vec::new(),
            seen_versions: HashSet::new(),
            overflow_count: 0,
        }
    }

    fn into_unit(self, key: SeriesBatchKey) -> BulkDigestUnit {
        BulkDigestUnit::SeriesBatch {
            library_id: key.library_id,
            series_entity_id: key.series_entity_id,
            version_ids: self.version_ids,
            overflow_count: self.overflow_count,
        }
    }

    fn merge_into(mut self, version_ids: &mut Vec<i64>, overflow_count: &mut usize) {
        // Reuse the incoming index to count new versions while retaining arrival order.
        for id in version_ids.iter() {
            self.seen_versions.remove(id);
        }
        let room = MAX_SERIES_BATCH_VERSION_IDS - version_ids.len();
        *overflow_count += self.overflow_count + self.seen_versions.len().saturating_sub(room);
        let incoming = self
            .version_ids
            .into_iter()
            .filter(|id| self.seen_versions.contains(id));
        version_ids.extend(incoming.take(room));
    }
}

type PublishKey = (Uuid, DateTime<Utc>);

#[derive(Debug)]
struct PendingPublishWindow {
    timer: DebounceWindow,
    edit_window: Duration,
    bulk_digest_threshold: u16,
    units: Vec<BulkDigestUnit>,
    seen_entities: HashSet<(i64, i64)>,
    overflow_count: usize,
}

impl PendingPublishWindow {
    fn new(bulk_digest_threshold: u16, now: Instant) -> Self {
        Self {
            timer: if bulk_digest_threshold == 0 {
                DebounceWindow::new(now, Duration::ZERO, Duration::ZERO)
            } else {
                DebounceWindow::new(now, STAGE_B_DEBOUNCE, STAGE_B_MAX_WINDOW)
            },
            edit_window: Duration::ZERO,
            bulk_digest_threshold,
            units: Vec::new(),
            seen_entities: HashSet::new(),
            overflow_count: 0,
        }
    }

    /// Returns true only when promotion consumes a new publication slot.
    fn add_series(&mut self, key: SeriesBatchKey, batch: PendingSeriesBatch, now: Instant) -> bool {
        self.timer.slide(now);
        self.edit_window = self.edit_window.max(batch.edit_window);
        for unit in &mut self.units {
            if let BulkDigestUnit::SeriesBatch {
                library_id,
                series_entity_id,
                version_ids,
                overflow_count,
            } = unit
                && *library_id == key.library_id
                && *series_entity_id == key.series_entity_id
            {
                batch.merge_into(version_ids, overflow_count);
                return false;
            }
        }
        if self.bulk_digest_threshold > 0 && self.units.len() >= MAX_PUBLISH_WINDOW_UNITS {
            self.overflow_count += 1;
            return false;
        }
        self.units.push(batch.into_unit(key));
        true
    }

    fn take_series(&mut self, library_id: i64, series_entity_id: i64) -> Option<BulkDigestUnit> {
        let pos = self.units.iter().position(|unit| {
            matches!(
                unit,
                BulkDigestUnit::SeriesBatch {
                    library_id: lib,
                    series_entity_id: sid,
                    ..
                } if *lib == library_id && *sid == series_entity_id
            )
        })?;
        Some(self.units.remove(pos))
    }

    fn publish(
        mut self,
        (id, revision): PublishKey,
        now: Instant,
        recent_edits: &HashMap<EditCacheKey, RecentSeriesMessage>,
        output: &mut Vec<(Uuid, DateTime<Utc>, ReadyTelegramJob)>,
    ) {
        if !self.edit_window.is_zero() {
            let mut remaining = Vec::with_capacity(self.units.len());
            for unit in self.units {
                if let BulkDigestUnit::SeriesBatch {
                    library_id,
                    series_entity_id,
                    ..
                } = &unit
                {
                    let edit_key = EditCacheKey {
                        event_kind: "library.new",
                        endpoint_id: id,
                        updated_at: revision,
                        library_id: *library_id,
                        series_entity_id: *series_entity_id,
                    };
                    let editable = recent_edits.get(&edit_key).is_some_and(|msg| {
                        now.checked_duration_since(msg.sent_at)
                            .is_some_and(|elapsed| elapsed < self.edit_window)
                    });
                    if editable {
                        output.push((id, revision, unit.into()));
                        continue;
                    }
                }
                remaining.push(unit);
            }
            self.units = remaining;
        }
        if self.units.is_empty() {
            return;
        }
        let distinct_units = self.units.len() + self.overflow_count;
        let threshold = usize::from(self.bulk_digest_threshold);
        if threshold > 0 && distinct_units >= threshold {
            let digest = ReadyTelegramJob::BulkDigest {
                units: self.units,
                overflow_count: self.overflow_count,
                distinct_units,
            };
            output.push((id, revision, digest));
        } else {
            output.extend(
                self.units
                    .into_iter()
                    .map(|unit| (id, revision, unit.into())),
            );
        }
    }
}

/// Stage A charges one slot per retained version. Stage B charges one per retained unit.
#[derive(Debug, Default)]
struct PendingBudget {
    total: usize,
    by_endpoint: HashMap<Uuid, usize>,
}

impl PendingBudget {
    fn charge(&mut self, endpoint_id: Uuid, units: usize) {
        self.total += units;
        *self.by_endpoint.entry(endpoint_id).or_default() += units;
    }

    fn release(&mut self, endpoint_id: Uuid, units: usize) {
        let count = self.by_endpoint.entry(endpoint_id).or_default();
        *count -= units;
        self.total -= units;
        if *count == 0 {
            self.by_endpoint.remove(&endpoint_id);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueuedSeriesDisposition {
    MergedIntoQueued,
    ActiveInFlight,
    None,
}

#[derive(Debug, Default)]
pub struct TelegramCoalescer {
    stage_a: HashMap<SeriesBatchKey, PendingSeriesBatch>,
    stage_b: HashMap<PublishKey, PendingPublishWindow>,
    recent_edits: HashMap<EditCacheKey, RecentSeriesMessage>,
    pending: PendingBudget,
}

impl TelegramCoalescer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn enqueue_library_item(
        &mut self,
        endpoint: &NotificationEndpoint,
        target: &TelegramTarget,
        item: TelegramEnqueueItem,
        now: Instant,
    ) -> bool {
        if endpoint.group_items
            && item.item_type == TelegramItemKind::Episode
            && let Some(series_entity_id) = item.series_entity_id
        {
            let key = SeriesBatchKey {
                endpoint_id: endpoint.id,
                updated_at: endpoint.updated_at,
                library_id: item.library_id,
                series_entity_id,
            };
            return self.enqueue_series(key, target, item.version_id, now);
        }
        let key = (endpoint.id, endpoint.updated_at);
        self.enqueue_single(key, target.bulk_digest_threshold, item, now)
    }

    fn enqueue_series(
        &mut self,
        key: SeriesBatchKey,
        target: &TelegramTarget,
        version_id: i64,
        now: Instant,
    ) -> bool {
        if let Some(batch) = self.stage_a.get_mut(&key) {
            if batch.seen_versions.contains(&version_id) {
                return false;
            }
            if batch.seen_versions.len() >= MAX_SERIES_BATCH_VERSION_IDS {
                batch.overflow_count += 1;
                batch.timer.slide(now);
                return true;
            }
        }
        if !self.has_room(key.endpoint_id, 1) {
            return false;
        }
        let batch = self
            .stage_a
            .entry(key)
            .or_insert_with(|| PendingSeriesBatch::new(target, now));
        batch.seen_versions.insert(version_id);
        batch.version_ids.push(version_id);
        batch.timer.slide(now);
        self.pending.charge(key.endpoint_id, 1);
        true
    }

    fn enqueue_single(
        &mut self,
        key: PublishKey,
        threshold: u16,
        item: TelegramEnqueueItem,
        now: Instant,
    ) -> bool {
        let entity = (item.library_id, item.entity_id);
        if let Some(window) = self.stage_b.get_mut(&key) {
            if window.seen_entities.contains(&entity) {
                return false;
            }
            if threshold > 0 && window.units.len() >= MAX_PUBLISH_WINDOW_UNITS {
                window.overflow_count += 1;
                window.timer.slide(now);
                return true;
            }
        }
        if !self.has_room(key.0, 1) {
            return false;
        }
        let window = self
            .stage_b
            .entry(key)
            .or_insert_with(|| PendingPublishWindow::new(threshold, now));
        window.seen_entities.insert(entity);
        window.units.push(item.single_unit());
        window.timer.slide(now);
        self.pending.charge(key.0, 1);
        true
    }

    pub fn next_deadline(&self) -> Option<Instant> {
        self.stage_a
            .values()
            .map(|batch| batch.timer.flush_at)
            .chain(self.stage_b.values().map(|window| window.timer.flush_at))
            .min()
    }

    pub fn flush_all_due(
        &mut self,
        now: Instant,
        is_live: impl Fn(Uuid, DateTime<Utc>) -> bool,
        mut inspect_queued_series: impl FnMut(
            Uuid,
            DateTime<Utc>,
            i64,
            i64,
            &[i64],
            usize,
        ) -> QueuedSeriesDisposition,
    ) -> Vec<(Uuid, DateTime<Utc>, ReadyTelegramJob)> {
        let mut output = Vec::new();
        for (key, batch) in self.due_series(now) {
            self.pending
                .release(key.endpoint_id, batch.version_ids.len());
            if !is_live(key.endpoint_id, key.updated_at) {
                continue;
            }
            let active_in_flight = match inspect_queued_series(
                key.endpoint_id,
                key.updated_at,
                key.library_id,
                key.series_entity_id,
                &batch.version_ids,
                batch.overflow_count,
            ) {
                QueuedSeriesDisposition::MergedIntoQueued => continue,
                QueuedSeriesDisposition::ActiveInFlight => true,
                QueuedSeriesDisposition::None => false,
            };
            let has_edit_target = self
                .lookup_recent_series(&key.edit_key(), batch.edit_window, now)
                .is_some()
                || (!batch.edit_window.is_zero() && active_in_flight);
            if has_edit_target || batch.bulk_digest_threshold == 0 {
                output.push((key.endpoint_id, key.updated_at, batch.into_unit(key).into()));
            } else {
                self.promote(key, batch, now);
            }
        }
        // Determine due publications only after every promotion has advanced its window.
        let due_windows = self.due_windows(now);
        for (key, window) in due_windows {
            self.pending.release(key.0, window.units.len());
            if is_live(key.0, key.1) && !window.units.is_empty() {
                window.publish(key, now, &self.recent_edits, &mut output);
            }
        }
        output
    }

    fn due_series(&mut self, now: Instant) -> Vec<(SeriesBatchKey, PendingSeriesBatch)> {
        let mut due: Vec<_> = self
            .stage_a
            .extract_if(|_, batch| batch.timer.flush_at <= now)
            .collect();
        due.sort_unstable_by_key(|(key, batch)| {
            (
                batch.timer.first_seen_at,
                batch.timer.flush_at,
                key.endpoint_id,
                key.library_id,
                key.series_entity_id,
                key.updated_at,
            )
        });
        due
    }

    fn promote(&mut self, key: SeriesBatchKey, batch: PendingSeriesBatch, now: Instant) {
        let window = self
            .stage_b
            .entry((key.endpoint_id, key.updated_at))
            .or_insert_with(|| PendingPublishWindow::new(batch.bulk_digest_threshold, now));
        // The removed batch released at least one slot for this same endpoint.
        if window.add_series(key, batch, now) {
            self.pending.charge(key.endpoint_id, 1);
        }
    }

    fn due_windows(&mut self, now: Instant) -> Vec<(PublishKey, PendingPublishWindow)> {
        let mut due: Vec<_> = self
            .stage_b
            .extract_if(|_, window| window.timer.flush_at <= now)
            .collect();
        due.sort_unstable_by_key(|(key, window)| {
            (window.timer.first_seen_at, window.timer.flush_at, *key)
        });
        due
    }

    pub fn lookup_recent_series(
        &self,
        key: &EditCacheKey,
        edit_window: Duration,
        now: Instant,
    ) -> Option<&RecentSeriesMessage> {
        if edit_window.is_zero() {
            return None;
        }
        self.recent_edits.get(key).filter(|msg| {
            now.checked_duration_since(msg.sent_at)
                .is_some_and(|elapsed| elapsed < edit_window)
        })
    }

    pub fn record_sent_series(&mut self, key: EditCacheKey, mut msg: RecentSeriesMessage) {
        if msg.message_id <= 0 {
            return;
        }
        if msg.merged_entity_ids.len() > MAX_RECENT_MERGED_ENTITY_IDS {
            let mut ids: Vec<_> = msg.merged_entity_ids.into_iter().collect();
            ids.sort_unstable();
            ids.truncate(MAX_RECENT_MERGED_ENTITY_IDS);
            msg.merged_entity_ids = ids.into_iter().collect();
        }
        if !self.recent_edits.contains_key(&key)
            && self.recent_series_count(key.endpoint_id) >= MAX_RECENT_SERIES_PER_ENDPOINT
            && let Some(oldest) = self.oldest_series(key.endpoint_id)
        {
            self.evict_recent_series(&oldest);
        }
        self.recent_edits.insert(key, msg);
    }

    /// Defense-in-depth: if Stage B already holds a batch for `key` when the
    /// initial message completes, extract it immediately so it neither gets
    /// swallowed into a `BulkDigest` nor gets overtaken by a third Stage A wave.
    pub fn take_stage_b_series(&mut self, key: EditCacheKey) -> Option<BulkDigestUnit> {
        if key.event_kind != "library.new" {
            return None;
        }
        let publish_key = (key.endpoint_id, key.updated_at);
        let window = self.stage_b.get_mut(&publish_key)?;
        if window.edit_window.is_zero() {
            return None;
        }
        let unit = window.take_series(key.library_id, key.series_entity_id)?;
        let empty = window.units.is_empty() && window.overflow_count == 0;
        if empty {
            self.stage_b.remove(&publish_key);
        }
        self.pending.release(key.endpoint_id, 1);
        Some(unit)
    }

    fn oldest_series(&self, endpoint_id: Uuid) -> Option<EditCacheKey> {
        self.recent_edits
            .iter()
            .filter(|(key, _)| key.endpoint_id == endpoint_id)
            .min_by_key(|(key, msg)| {
                (
                    msg.last_updated_at,
                    msg.sent_at,
                    key.event_kind,
                    key.library_id,
                    key.series_entity_id,
                    key.updated_at,
                )
            })
            .map(|(key, _)| *key)
    }

    pub fn evict_recent_series(&mut self, key: &EditCacheKey) -> bool {
        self.recent_edits.remove(key).is_some()
    }

    pub fn recent_series_count(&self, endpoint_id: Uuid) -> usize {
        self.recent_edits
            .keys()
            .filter(|key| key.endpoint_id == endpoint_id)
            .count()
    }

    fn has_room(&self, endpoint_id: Uuid, units: usize) -> bool {
        self.pending_units() + units <= MAX_PENDING_GLOBAL
            && self.endpoint_pending_units(endpoint_id) + units <= MAX_PENDING_PER_ENDPOINT
    }

    pub fn pending_units(&self) -> usize {
        self.pending.total
    }

    pub fn endpoint_pending_units(&self, endpoint_id: Uuid) -> usize {
        self.pending
            .by_endpoint
            .get(&endpoint_id)
            .copied()
            .unwrap_or_default()
    }

    pub fn clear_all(&mut self) -> usize {
        let released = self.pending_units();
        *self = Self::default();
        released
    }

    pub fn invalidate(&mut self, is_live: impl Fn(Uuid, DateTime<Utc>) -> bool) -> usize {
        let mut retained = PendingBudget::default();
        self.stage_a.retain(|key, batch| {
            let live = is_live(key.endpoint_id, key.updated_at);
            if live {
                retained.charge(key.endpoint_id, batch.version_ids.len());
            }
            live
        });
        self.stage_b.retain(|&(id, revision), window| {
            let live = is_live(id, revision);
            if live {
                retained.charge(id, window.units.len());
            }
            live
        });
        self.recent_edits
            .retain(|key, _| is_live(key.endpoint_id, key.updated_at));
        let released = self.pending.total - retained.total;
        self.pending = retained;
        released
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::webhooks::channel::EndpointTarget;
    use crate::webhooks::telegram::config::{DEFAULT_TELEGRAM_API_BASE_URL, TelegramImageMode};
    use tokio::time::advance;

    fn endpoint(id: u128, debounce_seconds: u16) -> NotificationEndpoint {
        NotificationEndpoint {
            id: Uuid::from_u128(id),
            updated_at: DateTime::UNIX_EPOCH,
            friendly_name: "Library".into(),
            enabled: true,
            user_id: None,
            user_ids: HashSet::new(),
            device_ids: HashSet::new(),
            library_ids: HashSet::new(),
            event_ids: HashSet::from(["library.new".into()]),
            is_self_notification: false,
            group_items: true,
            target: EndpointTarget::Telegram(TelegramTarget {
                bot_token: String::new(),
                chat_id: "123456".into(),
                message_thread_id: None,
                api_base_url: DEFAULT_TELEGRAM_API_BASE_URL.into(),
                image_mode: TelegramImageMode::TextOnly,
                disable_notification: false,
                debounce_seconds,
                max_batch_seconds: 60,
                edit_window_minutes: 15,
                bulk_digest_threshold: 5,
            }),
        }
    }

    fn enqueue(
        batches: &mut TelegramCoalescer,
        ep: &NotificationEndpoint,
        item: TelegramEnqueueItem,
    ) -> bool {
        let EndpointTarget::Telegram(target) = &ep.target else {
            panic!("expected a Telegram fixture");
        };
        batches.enqueue_library_item(ep, target, item, Instant::now())
    }

    fn episode(version: i64, series: i64) -> TelegramEnqueueItem {
        TelegramEnqueueItem::episode(1, version, version, Some(series))
    }

    fn movie(id: i64) -> TelegramEnqueueItem {
        TelegramEnqueueItem::movie(1, id, id)
    }

    fn no_queued_series(
        _: Uuid,
        _: DateTime<Utc>,
        _: i64,
        _: i64,
        _: &[i64],
        _: usize,
    ) -> QueuedSeriesDisposition {
        QueuedSeriesDisposition::None
    }

    fn flush(batches: &mut TelegramCoalescer) -> Vec<ReadyTelegramJob> {
        batches
            .flush_all_due(Instant::now(), |_, _| true, no_queued_series)
            .into_iter()
            .map(|(_, _, job)| job)
            .collect()
    }

    fn edit_key(ep: &NotificationEndpoint, series_entity_id: i64) -> EditCacheKey {
        EditCacheKey {
            event_kind: "library.new",
            endpoint_id: ep.id,
            updated_at: ep.updated_at,
            library_id: 1,
            series_entity_id,
        }
    }

    fn message(message_id: i64) -> RecentSeriesMessage {
        let now = Instant::now();
        RecentSeriesMessage {
            message_id,
            has_photo: true,
            sent_at: now,
            last_updated_at: now,
            merged_spans: Vec::new(),
            merged_entity_ids: HashSet::new(),
            extra_count: 0,
            total_count: 0,
            total_bytes: 0,
        }
    }

    #[test]
    fn media_type_is_strict() {
        assert_eq!(
            TelegramItemKind::from_media_type("Movie"),
            Some(TelegramItemKind::Movie)
        );
        assert_eq!(
            TelegramItemKind::from_media_type("Episode"),
            Some(TelegramItemKind::Episode)
        );
        assert_eq!(TelegramItemKind::from_media_type("episode"), None);
        assert_eq!(TelegramItemKind::from_media_type("Series"), None);
    }

    #[tokio::test(start_paused = true)]
    async fn wash_batches_deduplicate_and_keep_library_edits_separate() {
        let ep = endpoint(1, 5);
        let wash = |id| {
            let event = crate::webhooks::dispatcher::wash_event(id, Some(9));
            ArchiveBatch::new(&ep, Arc::new(event))
        };
        let Some(mut batch) = wash(1) else {
            panic!("missing wash batch")
        };
        let Some(duplicate) = wash(1) else {
            panic!("missing duplicate")
        };
        let Some(next) = wash(2) else {
            panic!("missing second wash")
        };
        assert_eq!(batch.key, next.key);
        assert!(!batch.merge(&duplicate));
        assert!(batch.merge(&next));
        let Some(key) = batch.edit_key() else {
            panic!("expected a series edit")
        };
        let library = edit_key(&ep, 9);
        assert_eq!(key.event_kind, "archive.washed");
        assert_eq!(library.event_kind, "library.new");
        assert_ne!(key, library);
        let mut cache = TelegramCoalescer::new();
        cache.record_sent_series(library, message(10));
        cache.record_sent_series(key, message(20));
        let lookup = |k| {
            cache
                .lookup_recent_series(k, Duration::from_secs(60), Instant::now())
                .map(|msg| msg.message_id)
        };
        assert_eq!(lookup(&library), Some(10));
        assert_eq!(lookup(&key), Some(20));
        let merged = batch.series_message(None, Instant::now());
        assert_eq!(merged.total_count, 2);
        assert_eq!(
            merged.merged_spans,
            [EpisodeSpan {
                season: 1,
                start: 1,
                end: 2
            }]
        );
        let Some(last) = wash(3) else {
            panic!("missing last wash")
        };
        let merged = last.series_message(Some(merged), Instant::now());
        assert_eq!(merged.total_count, 3);
        assert_eq!(merged.merged_spans[0].end, 3);
    }

    #[test]
    fn wash_ranges_follow_catalog_limits_and_confirmation_previews_keep_totals() {
        assert_eq!(
            wash_span("S02E03-E05"),
            Some(EpisodeSpan {
                season: 2,
                start: 3,
                end: 5
            })
        );
        assert_eq!(wash_span("S02E03-E05/private"), None);
        assert_eq!(wash_span("S02E03-E500"), None);
        let mut reasons = Vec::new();
        for n in 0..20 {
            add_reasons(&mut reasons, &[(format!("原因 {n}"), 1)]);
        }
        add_reasons(
            &mut reasons,
            &[("原因 0".into(), 2), ("/private/path".into(), 3)],
        );
        assert_eq!(reasons.len(), DEFAULT_BULK_DIGEST_PREVIEW_LIMIT);
        assert_eq!(reasons[0].1, 3);
        assert!(reasons.iter().any(|(label, _)| label == "其他"));
        assert_eq!(reasons.iter().map(|(_, n)| n).sum::<usize>(), 25);
    }

    #[tokio::test(start_paused = true)]
    async fn stage_a_debounces_series_and_respects_max_batch_seconds() {
        let mut batches = TelegramCoalescer::new();
        let ep = endpoint(1, 30);
        let start = Instant::now();
        assert!(enqueue(&mut batches, &ep, episode(1, 9)));
        advance(Duration::from_secs(20)).await;
        assert!(!enqueue(&mut batches, &ep, episode(1, 9)));
        assert_eq!(
            batches.next_deadline(),
            Some(start + Duration::from_secs(30))
        );
        assert!(enqueue(&mut batches, &ep, episode(2, 9)));
        assert_eq!(
            batches.next_deadline(),
            Some(start + Duration::from_secs(50))
        );
        advance(Duration::from_secs(20)).await;
        assert!(enqueue(&mut batches, &ep, episode(3, 9)));
        assert_eq!(
            batches.next_deadline(),
            Some(start + Duration::from_secs(60))
        );
        advance(Duration::from_secs(19)).await;
        assert!(flush(&mut batches).is_empty());
        assert_eq!(batches.pending_units(), 3);
        advance(Duration::from_secs(1)).await;
        assert!(flush(&mut batches).is_empty());
        assert_eq!(batches.endpoint_pending_units(ep.id), 1);
        advance(STAGE_B_DEBOUNCE).await;
        assert_eq!(
            flush(&mut batches),
            [ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
                library_id: 1,
                series_entity_id: 9,
                version_ids: vec![1, 2, 3],
                overflow_count: 0,
            })]
        );
        assert_eq!(batches.next_deadline(), None);
        assert_eq!(batches.pending_units(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn stage_a_caps_at_500_episodes_and_tracks_overflow_count() {
        let mut batches = TelegramCoalescer::new();
        let ep = endpoint(1, 5);
        for version in 1..=500 {
            assert!(enqueue(&mut batches, &ep, episode(version, 9)));
        }
        advance(Duration::from_secs(4)).await;
        for version in 501..=512 {
            assert!(enqueue(&mut batches, &ep, episode(version, 9)));
        }
        assert!(!enqueue(&mut batches, &ep, episode(500, 9)));
        assert_eq!(batches.pending_units(), 500);
        assert_eq!(
            batches.next_deadline(),
            Some(Instant::now() + Duration::from_secs(5))
        );
        advance(Duration::from_secs(5)).await;
        assert!(flush(&mut batches).is_empty());
        assert_eq!(batches.pending_units(), 1);
        advance(STAGE_B_DEBOUNCE).await;
        assert_eq!(
            flush(&mut batches),
            [ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
                library_id: 1,
                series_entity_id: 9,
                version_ids: (1..=500).collect(),
                overflow_count: 12,
            })]
        );
    }

    fn enqueue_mixed(batches: &mut TelegramCoalescer, ep: &NotificationEndpoint) {
        assert!(enqueue(batches, ep, episode(10, 9)));
        for id in 1..=4 {
            assert!(enqueue(batches, ep, movie(id)));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stage_b_folds_mixed_movies_and_series_into_bulk_digest_at_threshold() {
        let mut batches = TelegramCoalescer::new();
        let ep = endpoint(1, 5);
        enqueue_mixed(&mut batches, &ep);
        // Both stages are due together. Promotion must extend the existing window first.
        advance(STAGE_B_DEBOUNCE).await;
        assert!(flush(&mut batches).is_empty());
        assert_eq!(batches.pending_units(), 5);
        advance(STAGE_B_DEBOUNCE).await;
        let mut units: Vec<_> = (1..=4)
            .map(|id| BulkDigestUnit::Movie {
                library_id: 1,
                entity_id: id,
                version_id: id,
            })
            .collect();
        units.push(BulkDigestUnit::SeriesBatch {
            library_id: 1,
            series_entity_id: 9,
            version_ids: vec![10],
            overflow_count: 0,
        });
        assert_eq!(
            flush(&mut batches),
            [ReadyTelegramJob::BulkDigest {
                units,
                overflow_count: 0,
                distinct_units: 5,
            }]
        );
        assert_eq!(batches.pending_units(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn stage_b_excludes_in_place_edit_series_from_bulk_digest_count() {
        let mut batches = TelegramCoalescer::new();
        let ep = endpoint(1, 5);
        enqueue_mixed(&mut batches, &ep);
        batches.record_sent_series(edit_key(&ep, 9), message(99));
        advance(STAGE_B_DEBOUNCE).await;
        let mut expected = vec![ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
            library_id: 1,
            series_entity_id: 9,
            version_ids: vec![10],
            overflow_count: 0,
        })];
        expected.extend((1..=4).map(|id| {
            ReadyTelegramJob::Unit(BulkDigestUnit::Movie {
                library_id: 1,
                entity_id: id,
                version_id: id,
            })
        }));
        assert_eq!(flush(&mut batches), expected);
        assert_eq!(batches.pending_units(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn stage_b_merges_same_series_and_handles_ungrouped_episodes() {
        let mut batches = TelegramCoalescer::new();
        let ep = endpoint(1, 5);
        assert!(enqueue(&mut batches, &ep, episode(1, 9)));
        advance(STAGE_B_DEBOUNCE).await;
        assert!(flush(&mut batches).is_empty());
        assert!(enqueue(&mut batches, &ep, episode(1, 9)));
        assert!(enqueue(&mut batches, &ep, episode(2, 9)));
        let orphan = TelegramEnqueueItem::episode(1, 3, 30, None);
        assert!(enqueue(&mut batches, &ep, orphan));
        let duplicate = TelegramEnqueueItem::movie(1, 3, 31);
        assert!(!enqueue(&mut batches, &ep, duplicate));
        advance(STAGE_B_DEBOUNCE).await;
        assert!(flush(&mut batches).is_empty());
        assert_eq!(batches.pending_units(), 2);
        let mut ungrouped = endpoint(2, 5);
        ungrouped.group_items = false;
        assert!(enqueue(&mut batches, &ungrouped, episode(4, 9)));
        advance(STAGE_B_DEBOUNCE).await;
        assert_eq!(
            flush(&mut batches),
            [
                ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
                    library_id: 1,
                    series_entity_id: 9,
                    version_ids: vec![1, 2],
                    overflow_count: 0,
                }),
                ReadyTelegramJob::Unit(BulkDigestUnit::SingleEpisode {
                    library_id: 1,
                    entity_id: 3,
                    version_id: 30,
                    series_entity_id: None,
                }),
                ReadyTelegramJob::Unit(BulkDigestUnit::SingleEpisode {
                    library_id: 1,
                    entity_id: 4,
                    version_id: 4,
                    series_entity_id: Some(9),
                }),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stage_b_caps_merged_versions_and_carries_overflow_between_batches() {
        let mut batches = TelegramCoalescer::new();
        let ep = endpoint(1, 5);
        for versions in [1..=498, 498..=1000] {
            for version in versions {
                assert!(enqueue(&mut batches, &ep, episode(version, 9)));
            }
            advance(STAGE_B_DEBOUNCE).await;
            assert!(flush(&mut batches).is_empty());
            assert_eq!(batches.pending_units(), 1);
        }
        advance(STAGE_B_DEBOUNCE).await;
        assert_eq!(
            flush(&mut batches),
            [ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
                library_id: 1,
                series_entity_id: 9,
                version_ids: (1..=500).collect(),
                overflow_count: 500,
            })]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn disabled_edits_and_digests_preserve_individual_jobs_across_libraries() {
        let mut batches = TelegramCoalescer::new();
        let mut ep = endpoint(1, 5);
        let EndpointTarget::Telegram(target) = &mut ep.target else {
            panic!("expected a Telegram fixture");
        };
        target.edit_window_minutes = 0;
        target.bulk_digest_threshold = 0;
        batches.record_sent_series(edit_key(&ep, 9), message(99));
        enqueue_mixed(&mut batches, &ep);
        let other_library = TelegramEnqueueItem::movie(2, 1, 40);
        assert!(enqueue(&mut batches, &ep, other_library));
        let jobs = flush(&mut batches);
        assert_eq!(jobs.len(), 5);
        assert!(
            jobs.iter()
                .all(|job| matches!(job, ReadyTelegramJob::Unit(BulkDigestUnit::Movie { .. })))
        );
        assert_eq!(batches.pending_units(), 1);
        advance(Duration::from_secs(5)).await;
        assert!(matches!(
            flush(&mut batches).as_slice(),
            [ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
                series_entity_id: 9,
                ..
            })]
        ));
        assert_eq!(batches.pending_units(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn disabled_digests_publish_all_505_movies_immediately() {
        let mut batches = TelegramCoalescer::new();
        let mut ep = endpoint(1, 5);
        let EndpointTarget::Telegram(target) = &mut ep.target else {
            panic!("expected a Telegram fixture");
        };
        target.bulk_digest_threshold = 0;
        for id in 1..=505 {
            assert!(enqueue(&mut batches, &ep, movie(id)));
        }
        assert_eq!(batches.next_deadline(), Some(Instant::now()));
        let expected: Vec<_> = (1..=505)
            .map(|id| ReadyTelegramJob::from(movie(id).single_unit()))
            .collect();
        assert_eq!(flush(&mut batches), expected);
        assert_eq!(batches.pending_units(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn stage_a_merges_queued_series_before_edits_and_digest_promotion() {
        let mut batches = TelegramCoalescer::new();
        let ep = endpoint(1, 5);
        batches.record_sent_series(edit_key(&ep, 9), message(99));
        let mut queued = vec![8];
        enqueue_mixed(&mut batches, &ep);
        advance(STAGE_B_DEBOUNCE).await;
        let ready = batches.flush_all_due(
            Instant::now(),
            |_, _| true,
            |id, rev, lib, series, versions, overflow| {
                assert_eq!(
                    (id, rev, lib, series, overflow),
                    (ep.id, ep.updated_at, 1, 9, 0)
                );
                queued.extend_from_slice(versions);
                QueuedSeriesDisposition::MergedIntoQueued
            },
        );
        assert_eq!(queued, [8, 10]);
        let expected: Vec<_> = (1..=4)
            .map(|id| {
                let job = ReadyTelegramJob::from(movie(id).single_unit());
                (ep.id, ep.updated_at, job)
            })
            .collect();
        assert_eq!(ready, expected);
        assert_eq!(batches.pending_units(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn stage_b_counts_overflow_without_extending_past_the_hard_deadline() {
        let mut batches = TelegramCoalescer::new();
        let ep = endpoint(1, 5);
        let start = Instant::now();
        for id in 1..=500 {
            assert!(enqueue(&mut batches, &ep, movie(id)));
        }
        advance(Duration::from_secs(1)).await;
        let duplicate = TelegramEnqueueItem::movie(1, 5, 600);
        assert!(!enqueue(&mut batches, &ep, duplicate));
        assert_eq!(batches.next_deadline(), Some(start + STAGE_B_DEBOUNCE));
        assert!(enqueue(&mut batches, &ep, episode(1, 1)));
        for id in 501..=507 {
            advance(Duration::from_secs(4)).await;
            assert!(enqueue(&mut batches, &ep, movie(id)));
            assert!(flush(&mut batches).is_empty());
        }
        assert_eq!(batches.pending_units(), 500);
        assert_eq!(batches.next_deadline(), Some(start + STAGE_B_MAX_WINDOW));
        advance(Duration::from_secs(1)).await;
        let jobs = flush(&mut batches);
        assert!(matches!(
            jobs.as_slice(),
            [ReadyTelegramJob::BulkDigest {
                units,
                overflow_count: 8,
                distinct_units: 508,
            }] if units.len() == 500
        ));
        assert_eq!(batches.pending_units(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn edit_cache_evicts_oldest_at_256_and_invalidates_on_endpoint_updated_at_change() {
        let mut batches = TelegramCoalescer::new();
        let mut ep = endpoint(1, 5);
        let oldest = edit_key(&ep, 1);
        let window = Duration::from_secs(900);
        batches.record_sent_series(oldest, message(0));
        assert_eq!(batches.recent_series_count(ep.id), 0);
        batches.record_sent_series(oldest, message(1));
        advance(Duration::from_secs(1)).await;
        for series in 2..=257 {
            batches.record_sent_series(edit_key(&ep, series), message(series));
        }
        assert_eq!(batches.recent_series_count(ep.id), 256);
        let now = Instant::now();
        assert!(batches.lookup_recent_series(&oldest, window, now).is_none());
        let second = edit_key(&ep, 2);
        assert!(batches.lookup_recent_series(&second, window, now).is_some());
        assert!(enqueue(&mut batches, &ep, episode(1, 2)));
        assert!(enqueue(&mut batches, &ep, movie(2)));
        ep.updated_at += chrono::Duration::microseconds(1);
        let current = edit_key(&ep, 2);
        batches.record_sent_series(current, message(300));
        assert!(enqueue(&mut batches, &ep, movie(2)));
        let released = batches.invalidate(|id, rev| id == ep.id && rev == ep.updated_at);
        assert_eq!(released, 2);
        assert_eq!(batches.pending_units(), 1);
        assert_eq!(batches.endpoint_pending_units(ep.id), 1);
        assert_eq!(batches.recent_series_count(ep.id), 1);
        assert!(batches.evict_recent_series(&current));
        assert!(!batches.evict_recent_series(&second));
    }

    #[tokio::test(start_paused = true)]
    async fn recent_series_merge_batch_compresses_spans_and_caps_entity_ids() {
        let mut msg = message(1);
        let sent = msg.sent_at;
        let span = |season, start, end| EpisodeSpan { season, start, end };
        msg.merged_entity_ids = (1..=499).collect();
        msg.extra_count = 496;
        msg.total_count = 499;
        msg.total_bytes = 7;
        msg.merged_spans = vec![span(1, 1, 3)];
        advance(Duration::from_secs(3)).await;
        msg.merge_batch(
            &[span(2, 1, 1), span(1, 4, 5)],
            &[502, 503],
            &[499, 500, 500, 501, 501],
            3,
            100,
            Instant::now(),
        );
        assert_eq!(msg.merged_spans, [span(1, 1, 5), span(2, 1, 1)]);
        assert_eq!(msg.merged_entity_ids, (1..=500).collect::<HashSet<_>>());
        assert_eq!(msg.extra_count, 501);
        assert_eq!(msg.total_count, 507);
        assert_eq!(msg.total_bytes, 107);
        assert_eq!(msg.sent_at, sent);
        assert_eq!(msg.last_updated_at, Instant::now());
    }

    #[tokio::test(start_paused = true)]
    async fn edit_cache_uses_original_send_time_and_trims_oversized_input_deterministically() {
        let mut batches = TelegramCoalescer::new();
        let key = edit_key(&endpoint(1, 5), 9);
        let before = Instant::now();
        advance(Duration::from_secs(1)).await;
        let mut msg = message(1);
        let sent = msg.sent_at;
        let window = Duration::from_secs(900);
        msg.merged_entity_ids = (1..=520).rev().collect();
        advance(Duration::from_secs(899)).await;
        msg.last_updated_at = Instant::now();
        batches.record_sent_series(key, msg);
        let cached = batches.lookup_recent_series(&key, window, Instant::now());
        let expected: HashSet<_> = (1..=500).collect();
        assert!(cached.is_some_and(|msg| msg.merged_entity_ids == expected));
        assert!(
            batches
                .lookup_recent_series(&key, Duration::ZERO, sent)
                .is_none()
        );
        assert!(batches.lookup_recent_series(&key, window, before).is_none());
        advance(Duration::from_secs(1)).await;
        let expired = batches.lookup_recent_series(&key, window, Instant::now());
        assert!(expired.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn flush_all_due_drains_all_due_groups_and_clear_all_releases_budget() {
        let mut batches = TelegramCoalescer::new();
        for id in [3, 2, 1] {
            let ep = endpoint(id, 5);
            assert!(enqueue(&mut batches, &ep, movie(8)));
            for series in [7, 6] {
                assert!(enqueue(&mut batches, &ep, episode(series, series)));
            }
        }
        advance(STAGE_B_DEBOUNCE).await;
        let live = |id: Uuid, _| id != Uuid::from_u128(3);
        assert!(
            batches
                .flush_all_due(Instant::now(), live, no_queued_series)
                .is_empty()
        );
        assert_eq!(batches.pending_units(), 6);
        advance(STAGE_B_DEBOUNCE).await;
        let jobs = batches.flush_all_due(Instant::now(), live, no_queued_series);
        assert_eq!(jobs.len(), 6);
        let (groups, rest) = jobs.as_chunks::<3>();
        assert!(rest.is_empty());
        for (id, group) in (1..=2).zip(groups) {
            let ep = endpoint(id, 5);
            assert!(
                group
                    .iter()
                    .all(|(id, rev, _)| (*id, *rev) == (ep.id, ep.updated_at))
            );
            assert!(matches!(
                group[0].2,
                ReadyTelegramJob::Unit(BulkDigestUnit::Movie { entity_id: 8, .. })
            ));
            assert!(matches!(
                group[1].2,
                ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
                    series_entity_id: 6,
                    ..
                })
            ));
            assert!(matches!(
                group[2].2,
                ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
                    series_entity_id: 7,
                    ..
                })
            ));
        }
        assert_eq!(batches.pending_units(), 0);
        let ep = endpoint(1, 5);
        batches.record_sent_series(edit_key(&ep, 5), message(1));
        assert!(enqueue(&mut batches, &ep, movie(7)));
        assert!(enqueue(&mut batches, &ep, episode(1, 5)));
        assert_eq!(batches.clear_all(), 2);
        assert_eq!(batches.next_deadline(), None);
        assert_eq!(batches.recent_series_count(ep.id), 0);
        assert_eq!(batches.endpoint_pending_units(ep.id), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn budgets_reject_new_storage_but_accept_count_only_overflow() {
        let mut batches = TelegramCoalescer::new();
        for id in 1..=4 {
            let ep = endpoint(id, 5);
            for version in 0..4096 {
                assert!(enqueue(&mut batches, &ep, episode(version, version / 500)));
            }
            assert_eq!(
                batches.endpoint_pending_units(ep.id),
                MAX_PENDING_PER_ENDPOINT
            );
            assert!(!enqueue(&mut batches, &ep, episode(4096, 8)));
            assert!(!enqueue(&mut batches, &ep, movie(1)));
            assert!(enqueue(&mut batches, &ep, episode(4096, 0)));
        }
        let other = endpoint(5, 5);
        assert!(!enqueue(&mut batches, &other, episode(1, 1)));
        assert!(!enqueue(&mut batches, &other, movie(1)));
        assert_eq!(batches.pending_units(), MAX_PENDING_GLOBAL);
        advance(STAGE_B_DEBOUNCE).await;
        assert!(flush(&mut batches).is_empty());
        assert_eq!(batches.pending_units(), 36);
        assert!(enqueue(&mut batches, &other, movie(1)));
        assert_eq!(batches.clear_all(), 37);
    }

    #[tokio::test(start_paused = true)]
    async fn active_in_flight_series_bypasses_stage_b_digest_and_merges_third_wave_in_order() {
        use crate::webhooks::{
            dispatcher::ConfigSnapshot,
            queue::{Deliveries, DeliveryJob, TelegramDeliveryJob},
            telegram::rate_limit::ChatThrottle,
        };
        use std::sync::Mutex;

        let ep = Arc::new(endpoint(1, 5));
        let mut snapshot = ConfigSnapshot::default();
        snapshot.endpoints.insert(ep.id, Arc::clone(&ep));
        let throttle = Arc::new(Mutex::new(ChatThrottle::new()));
        let mut queues = Deliveries::default();
        let mut batches = TelegramCoalescer::new();

        // 1. Wave 1 (E01) flushes through Stage A -> Stage B -> EndpointQueue and starts sendPhoto.
        assert!(enqueue(&mut batches, &ep, episode(101, 9)));
        advance(STAGE_B_DEBOUNCE).await;
        assert!(flush(&mut batches).is_empty());
        advance(STAGE_B_DEBOUNCE).await;
        for (id, rev, job) in batches.flush_all_due(Instant::now(), |_, _| true, no_queued_series) {
            let ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
                library_id,
                series_entity_id,
                version_ids,
                overflow_count,
            }) = job
            else {
                panic!("expected Wave 1 SeriesBatch");
            };
            assert!(queues.push_or_merge_telegram_series(
                SeriesBatchKey {
                    endpoint_id: id,
                    updated_at: rev,
                    library_id,
                    series_entity_id,
                },
                version_ids,
                overflow_count,
                0,
                0,
            ));
        }
        let (_, _, wave1_reservation) = queues
            .next_ready(&snapshot, &throttle, Instant::now())
            .expect("Wave 1 dispatched");
        let dummy = tokio::spawn(async {});
        let wave1_task = dummy.id();
        dummy.await.unwrap();
        queues.started(wave1_task, ep.id, None);
        drop(wave1_reservation);

        // 2. While Wave 1 sendPhoto is STILL in flight (recent_edits is empty!), Wave 2 (E02)
        //    and 4 movies arrive concurrently (reaching BulkDigest threshold = 5 if promoted).
        assert!(enqueue(&mut batches, &ep, episode(102, 9)));
        for m in 1..=4 {
            assert!(enqueue(&mut batches, &ep, movie(m)));
        }
        advance(STAGE_B_DEBOUNCE).await;
        let wave2_ready = batches.flush_all_due(
            Instant::now(),
            |_, _| true,
            |id, rev, lib, series, versions, overflow| {
                if queues
                    .try_merge_pending_telegram_series(id, rev, lib, series, versions, overflow)
                {
                    QueuedSeriesDisposition::MergedIntoQueued
                } else if queues.has_active_telegram_series(id, rev, lib, series) {
                    QueuedSeriesDisposition::ActiveInFlight
                } else {
                    QueuedSeriesDisposition::None
                }
            },
        );
        // Wave 2 MUST bypass Stage B (never swallowed into BulkDigest!) and queue at q.items[1],
        // while the 4 movies stay below threshold 5 and emit individually.
        let mut wave2_series = Vec::new();
        let mut wave2_movies = 0usize;
        for (id, rev, job) in wave2_ready {
            match job {
                ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
                    library_id,
                    series_entity_id,
                    version_ids,
                    overflow_count,
                }) => {
                    wave2_series.extend_from_slice(&version_ids);
                    assert!(queues.push_or_merge_telegram_series(
                        SeriesBatchKey {
                            endpoint_id: id,
                            updated_at: rev,
                            library_id,
                            series_entity_id,
                        },
                        version_ids,
                        overflow_count,
                        batches.endpoint_pending_units(id),
                        batches.pending_units(),
                    ));
                }
                ReadyTelegramJob::Unit(BulkDigestUnit::Movie { .. }) => wave2_movies += 1,
                other => panic!("unexpected BulkDigest hijack: {other:?}"),
            }
        }
        assert_eq!(wave2_series, vec![102]);
        assert_eq!(wave2_movies, 4);

        // 3. Wave 3 (E03) becomes due while Wave 1 is STILL in flight -> merges into q.items[1]
        //    behind Wave 2 (`[102, 103]`), NEVER overtaking Wave 2!
        assert!(enqueue(&mut batches, &ep, episode(103, 9)));
        advance(Duration::from_secs(5)).await;
        let wave3_ready = batches.flush_all_due(
            Instant::now(),
            |_, _| true,
            |id, rev, lib, series, versions, overflow| {
                if queues
                    .try_merge_pending_telegram_series(id, rev, lib, series, versions, overflow)
                {
                    QueuedSeriesDisposition::MergedIntoQueued
                } else if queues.has_active_telegram_series(id, rev, lib, series) {
                    QueuedSeriesDisposition::ActiveInFlight
                } else {
                    QueuedSeriesDisposition::None
                }
            },
        );
        assert!(
            wave3_ready.is_empty(),
            "Wave 3 must merge into queued Wave 2"
        );

        let queued: Vec<_> = queues.queued_jobs(ep.id).cloned().collect();
        assert_eq!(queued.len(), 2);
        let DeliveryJob::Telegram {
            job:
                TelegramDeliveryJob::Library(ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
                    version_ids,
                    ..
                })),
            ..
        } = &queued[1]
        else {
            panic!("expected merged Wave 2+3 at q.items[1]");
        };
        assert_eq!(version_ids, &[102, 103]);
    }

    #[tokio::test(start_paused = true)]
    async fn stage_b_defense_in_depth_extracts_newly_editable_series_from_bulk_digest() {
        // Case A: PendingPublishWindow::publish splits out series that hit recent_edits after promotion.
        let mut batches = TelegramCoalescer::new();
        let ep = endpoint(1, 5);
        enqueue_mixed(&mut batches, &ep);
        // Series 9 promotes into Stage B alongside 4 movies (total 5 units in Stage B).
        advance(STAGE_B_DEBOUNCE).await;
        assert!(flush(&mut batches).is_empty());
        assert_eq!(batches.pending_units(), 5);

        // Now Wave 1 records message_id while Wave 2 is already inside Stage B.
        batches.record_sent_series(edit_key(&ep, 9), message(99));
        advance(STAGE_B_DEBOUNCE).await;
        let jobs = flush(&mut batches);
        assert!(
            !jobs
                .iter()
                .any(|job| matches!(job, ReadyTelegramJob::BulkDigest { .. })),
            "editable series must be extracted before BulkDigest assembly: {jobs:?}"
        );
        assert_eq!(
            jobs[0],
            ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
                library_id: 1,
                series_entity_id: 9,
                version_ids: vec![10],
                overflow_count: 0,
            })
        );
        assert_eq!(jobs.len(), 5);
        assert_eq!(batches.pending_units(), 0);

        // Case B: take_stage_b_series extracts immediately on feedback and balances pending budget.
        let mut batches = TelegramCoalescer::new();
        enqueue_mixed(&mut batches, &ep);
        advance(STAGE_B_DEBOUNCE).await;
        assert!(flush(&mut batches).is_empty());
        assert_eq!(batches.pending_units(), 5);
        batches.record_sent_series(edit_key(&ep, 9), message(100));
        let extracted = batches.take_stage_b_series(edit_key(&ep, 9));
        assert_eq!(
            extracted,
            Some(BulkDigestUnit::SeriesBatch {
                library_id: 1,
                series_entity_id: 9,
                version_ids: vec![10],
                overflow_count: 0,
            })
        );
        assert_eq!(batches.pending_units(), 4);
        advance(STAGE_B_DEBOUNCE).await;
        assert_eq!(flush(&mut batches).len(), 4);
        assert_eq!(batches.pending_units(), 0);
    }
}
