//! Prepare Telegram messages from current catalog data. Only confirmed sends
//! return series state to the dispatcher, which owns ordering and retries.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use emby_core::{
    concurrency::lock_unpoisoned,
    outbound::{OutboundPolicy, is_allowed_outbound_ip},
    redaction::redact_telegram_token,
    webhook::WebhookEvent,
};
use emby_db::{
    DbResult, PgPool,
    models::MediaItemRow,
    repo::{items, libraries, sessions, users},
};
use tokio::{
    sync::{Notify, RwLock},
    time::Instant as Deadline,
};

use super::batching::{
    ArchiveBatch, BulkDigestUnit, EditCacheKey, MAX_RECENT_MERGED_ENTITY_IDS, ReadyTelegramJob,
    RecentSeriesMessage, span_episode_count,
};
use super::config::{TelegramImageMode, TelegramTarget, normalize_telegram_api_base_url};
use super::format::{
    BulkDigestEntry, DEFAULT_MAX_EPISODE_SEGMENTS, EpisodeSpan, GenericEventContext,
    MediaSpecSummary, PreparedTelegramCard, RenderedTelegramMessage, SeriesBatchCardInput,
    TELEGRAM_TEXT_UTF16_LIMIT, TelegramEffect, compress_episode_spans, format_episode_spans,
    prepare_movie_card, prepare_series_batch_card, prepare_single_episode_card,
    prepare_single_episode_card_with_spec, prepare_wash_card, render_bulk_digest,
    render_generic_event, render_test_card,
};
use super::media::{TelegramPhotoTarget, load_telegram_photo_jpeg_with_maintenance};
use super::rate_limit::{ChatThrottle, reserve_chat_for_test};
use super::transport::{
    TELEGRAM_JSON_API_TIMEOUT, TelegramApiAction, TelegramSendOutcome, execute_telegram_action,
    execute_telegram_action_with_guard,
};
use crate::{
    artwork::{assets::Artwork, remote::RemoteImages},
    http_client::ProxyHttpClientCache,
    runtime::{MaintenanceAdmission, RuntimeConfigStore},
    webhooks::{
        NotificationEndpoint, WebhookDeliveryRecord, WebhookTestResult,
        dispatcher::{ConfigSnapshot, delivery_record, test_result},
        queue::{Attempt, TelegramDeliveryJob},
    },
};

pub(crate) enum SeriesCacheUpdate {
    None,
    Record(EditCacheKey, RecentSeriesMessage),
    Evict(EditCacheKey),
}

pub(crate) struct TelegramWorkerFeedback {
    pub chat_key: (String, String),
    pub is_group: bool,
    pub attempted_send: bool,
    pub retry_after: Option<Duration>,
    pub series_update: SeriesCacheUpdate,
}

impl TelegramWorkerFeedback {
    pub(in crate::webhooks) fn update_throttle(&self, throttle: &mut ChatThrottle, now: Deadline) {
        if self.attempted_send {
            throttle.record_send(self.chat_key.clone(), self.is_group, now);
        }
        if let Some(delay) = self.retry_after {
            throttle.record_retry_after(self.chat_key.clone(), delay, now);
        }
    }
}

pub(in crate::webhooks) struct TelegramDispatchDeps<'a> {
    pub db: &'a PgPool,
    pub maintenance: &'a MaintenanceAdmission,
    pub artwork: &'a Artwork,
    pub remote_images: &'a RemoteImages,
    pub runtime_config: &'a RuntimeConfigStore,
    pub telegram_http_client: &'a ProxyHttpClientCache,
    pub telegram_policy: OutboundPolicy,
    pub configs: &'a RwLock<ConfigSnapshot>,
    pub shutting_down: &'a AtomicBool,
}

type ClientFailure = (String, bool);

struct TelegramDirectDns {
    policy: OutboundPolicy,
}

impl TelegramDirectDns {
    fn validate(&self, addresses: Vec<SocketAddr>) -> std::io::Result<reqwest::dns::Addrs> {
        check_addresses(&addresses, self.policy)
            .map_err(|(message, _)| std::io::Error::other(message))?;
        Ok(Box::new(addresses.into_iter()))
    }
}

impl reqwest::dns::Resolve for TelegramDirectDns {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let policy = self.policy;
        Box::pin(async move {
            let addresses: Vec<SocketAddr> =
                tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            Self { policy }.validate(addresses).map_err(Into::into)
        })
    }
}

fn telegram_builder(
    builder: reqwest::ClientBuilder,
    has_proxy: bool,
    policy: OutboundPolicy,
) -> reqwest::ClientBuilder {
    let builder = builder
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never());
    if has_proxy {
        builder
    } else {
        builder
            .no_proxy()
            .dns_resolver(Arc::new(TelegramDirectDns { policy }))
    }
}

fn test_loopback(host: &str, ip: Option<IpAddr>, policy: OutboundPolicy) -> bool {
    let host = host.trim_end_matches('.');
    policy == OutboundPolicy::AllowLoopbackForTests
        && (host == "localhost"
            || host.ends_with(".localhost")
            || ip.is_some_and(|ip| ip.to_canonical().is_loopback()))
}

async fn resolve_addresses(
    host: &str,
    ip: Option<IpAddr>,
) -> Result<Vec<SocketAddr>, ClientFailure> {
    if let Some(ip) = ip {
        return Ok(vec![SocketAddr::new(ip, 0)]);
    }
    let lookup = tokio::net::lookup_host((host, 0));
    let addresses = tokio::time::timeout(TELEGRAM_JSON_API_TIMEOUT, lookup)
        .await
        .map_err(|_| ("Telegram DNS lookup timed out".to_owned(), true))?
        .map_err(|error| {
            use std::io::ErrorKind::{Interrupted, TimedOut, WouldBlock};
            let transient = matches!(error.kind(), Interrupted | TimedOut | WouldBlock);
            ("Telegram DNS lookup failed".to_owned(), transient)
        })?;
    Ok(addresses.collect())
}

fn check_addresses(addresses: &[SocketAddr], policy: OutboundPolicy) -> Result<(), ClientFailure> {
    if addresses.is_empty()
        || addresses
            .iter()
            .any(|addr| !is_allowed_outbound_ip(addr.ip().to_canonical(), policy))
    {
        return Err(("Telegram target IP address is not allowed".into(), false));
    }
    Ok(())
}

pub(in crate::webhooks) async fn build_telegram_http_client(
    cache: &ProxyHttpClientCache,
    runtime_config: &RuntimeConfigStore,
    target: &TelegramTarget,
    policy: OutboundPolicy,
) -> Result<reqwest::Client, ClientFailure> {
    let invalid = || ("Invalid Telegram ApiBaseUrl".to_owned(), false);
    let base = normalize_telegram_api_base_url(Some(&target.api_base_url), policy)
        .map_err(|_| invalid())?;
    if base != target.api_base_url {
        return Err(invalid());
    }
    let url = reqwest::Url::parse(&base).map_err(|_| invalid())?;
    let host = url.host_str().ok_or_else(invalid)?;
    let ip = host.trim_matches(['[', ']']).parse::<IpAddr>().ok();
    let snapshot = cache
        .get_or_build_snapshot(runtime_config, |builder, has_proxy| {
            telegram_builder(builder, has_proxy, policy)
        })
        .await
        .map_err(|_| ("Cannot configure Telegram client".to_owned(), false))?;
    // Only an explicitly configured proxy may resolve the final destination.
    if snapshot.has_proxy && !test_loopback(host, ip, policy) {
        return Ok(snapshot.client);
    }
    if !snapshot.has_proxy {
        if let Some(ip) = ip {
            check_addresses(&[SocketAddr::new(ip, 0)], policy)?;
        }
        return Ok(snapshot.client);
    }
    let addresses = resolve_addresses(host, ip).await?;
    check_addresses(&addresses, policy)?;
    telegram_builder(reqwest::Client::builder(), false, policy)
        .resolve_to_addrs(host, &addresses)
        .build()
        .map_err(|_| ("Cannot configure direct Telegram client".into(), false))
}

impl TelegramDispatchDeps<'_> {
    fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    async fn client(&self, target: &TelegramTarget) -> Result<reqwest::Client, ClientFailure> {
        build_telegram_http_client(
            self.telegram_http_client,
            self.runtime_config,
            target,
            self.telegram_policy,
        )
        .await
    }

    async fn live(&self, endpoint: &NotificationEndpoint) -> bool {
        let snapshot = self.configs.read().await;
        !self.is_shutting_down()
            && snapshot
                .live(endpoint.id, endpoint.updated_at)
                .is_some_and(|current| current.as_ref() == endpoint)
    }

    async fn photo(
        &self,
        endpoint: &NotificationEndpoint,
        target: TelegramPhotoTarget,
        mode: TelegramImageMode,
    ) -> Option<Bytes> {
        if mode == TelegramImageMode::TextOnly {
            return None;
        }
        load_telegram_photo_jpeg_with_maintenance(
            Some(self.maintenance),
            self.artwork,
            self.remote_images,
            self.db,
            target,
            mode,
            || async { self.is_shutting_down() || !self.live(endpoint).await },
        )
        .await
        .map(Bytes::from)
    }
}

fn outcome_record(
    endpoint: &NotificationEndpoint,
    event: &str,
    outcome: &TelegramSendOutcome,
) -> WebhookDeliveryRecord {
    delivery_record(
        endpoint,
        event,
        endpoint.target_host(),
        outcome.status_code,
        outcome.delivered,
        outcome.duration_ms,
        outcome.error_message.clone(),
    )
}

fn unsent_record(
    endpoint: &NotificationEndpoint,
    event: &str,
    status: Option<u16>,
    message: String,
) -> WebhookDeliveryRecord {
    delivery_record(
        endpoint,
        event,
        endpoint.target_host(),
        status,
        false,
        0,
        Some(message),
    )
}

pub(in crate::webhooks) async fn send_telegram_test(
    deps: &TelegramDispatchDeps<'_>,
    throttle: &Arc<Mutex<ChatThrottle>>,
    chat_released: &Arc<Notify>,
    endpoint: &NotificationEndpoint,
    target: &TelegramTarget,
    server_name: &str,
) -> (WebhookTestResult, Option<WebhookDeliveryRecord>) {
    const EVENT: &str = "system.webhooktest";
    let chat_key = target.canonical_chat_key();
    let record = match reserve_chat_for_test(
        throttle,
        chat_key.clone(),
        Deadline::now(),
        Some(Arc::clone(chat_released)),
    ) {
        Err(Some(remaining)) => {
            let message = format!(
                "Telegram chat is rate-limited; retry after {}s",
                remaining.as_secs().max(1)
            );
            unsent_record(endpoint, EVENT, Some(429), message)
        }
        Err(None) => unsent_record(
            endpoint,
            EVENT,
            Some(429),
            "Telegram chat already has a delivery in progress; retry shortly".into(),
        ),
        Ok(_reservation) => match deps.client(target).await {
            Err((error, _)) => unsent_record(endpoint, EVENT, None, error),
            Ok(client) => {
                let action = Prepared::text(render_test_card(server_name)).action;
                let outcome = execute_telegram_action(&client, target, &action).await;
                TelegramWorkerFeedback {
                    chat_key,
                    is_group: target.is_group_or_channel(),
                    attempted_send: true,
                    retry_after: outcome.retry_after,
                    series_update: SeriesCacheUpdate::None,
                }
                .update_throttle(&mut lock_unpoisoned(throttle), Deadline::now());
                outcome_record(endpoint, EVENT, &outcome)
            }
        },
    };
    (test_result(&record), Some(record))
}

struct Prepared {
    action: TelegramApiAction,
    series: Option<RecentSeriesMessage>,
}

impl Prepared {
    fn new(action: TelegramApiAction) -> Self {
        Self {
            action,
            series: None,
        }
    }

    fn text(rendered: RenderedTelegramMessage) -> Self {
        Self::new(TelegramApiAction::SendMessage {
            text_html: rendered.text,
            inline_buttons: rendered.buttons,
            effect_id: rendered.effect.map(TelegramEffect::as_effect_id),
        })
    }

    fn card(jpeg: Option<Bytes>, card: PreparedTelegramCard<'_>) -> Self {
        match jpeg {
            Some(jpeg_bytes) => {
                let (caption_html, fallback_text_html) = card.render_photo_and_text_html();
                Self::new(TelegramApiAction::SendPhoto {
                    caption_html,
                    fallback_text_html,
                    jpeg_bytes,
                    inline_buttons: card.buttons,
                    effect_id: Some(card.effect.as_effect_id()),
                })
            }
            None => Self::text(card.into_rendered(TELEGRAM_TEXT_UTF16_LIMIT)),
        }
    }
}

fn unsent_attempt(
    endpoint: &NotificationEndpoint,
    target: &TelegramTarget,
    event: &str,
    (message, retryable): ClientFailure,
) -> Attempt {
    let error = redact_telegram_token(&message, &target.bot_token);
    Attempt {
        record: Some(unsent_record(endpoint, event, None, error)),
        retryable,
        cooldown: None,
        photo_permanently_rejected: false,
        telegram: Some(TelegramWorkerFeedback {
            chat_key: target.canonical_chat_key(),
            is_group: target.is_group_or_channel(),
            attempted_send: false,
            retry_after: None,
            series_update: SeriesCacheUpdate::None,
        }),
    }
}

pub(in crate::webhooks) async fn execute_telegram_job(
    deps: &TelegramDispatchDeps<'_>,
    endpoint: &NotificationEndpoint,
    target: &TelegramTarget,
    job: &TelegramDeliveryJob,
    force_text_only: bool,
    recent: Option<RecentSeriesMessage>,
    server_name: &str,
) -> Attempt {
    if deps.is_shutting_down() || !deps.live(endpoint).await {
        return Attempt::skipped();
    }
    let prepared = prepare(
        deps,
        endpoint,
        target,
        job,
        force_text_only,
        recent,
        server_name,
    )
    .await;
    if deps.is_shutting_down() || !deps.live(endpoint).await {
        return Attempt::skipped();
    }
    let failed = |failure| unsent_attempt(endpoint, target, job.event_id(), failure);
    let prepared = match prepared {
        Ok(Some(prepared)) => prepared,
        Ok(None) => return Attempt::skipped(),
        Err(error) => {
            return failed((
                "Telegram notification data lookup failed".into(),
                error.is_retryable_db_error(),
            ));
        }
    };
    let client = match deps.client(target).await {
        Ok(client) => client,
        Err(_) if deps.is_shutting_down() || !deps.live(endpoint).await => {
            return Attempt::skipped();
        }
        Err(error) => return failed(error),
    };
    // Publication can withdraw the destination during DNS or between fallback calls.
    let outcome = execute_telegram_action_with_guard(&client, target, &prepared.action, || async {
        deps.is_shutting_down() || !deps.live(endpoint).await
    })
    .await;
    telegram_attempt(endpoint, target, job, prepared.series, outcome)
}

fn telegram_attempt(
    endpoint: &NotificationEndpoint,
    target: &TelegramTarget,
    job: &TelegramDeliveryJob,
    series: Option<RecentSeriesMessage>,
    outcome: TelegramSendOutcome,
) -> Attempt {
    let series_update = match (job.edit_key(endpoint), series) {
        (Some(key), Some(message)) => {
            confirmed_series_update(key, message, &outcome, Deadline::now())
        }
        _ => SeriesCacheUpdate::None,
    };
    let feedback = TelegramWorkerFeedback {
        chat_key: target.canonical_chat_key(),
        is_group: target.is_group_or_channel(),
        attempted_send: outcome.calls_sent > 0,
        retry_after: outcome.retry_after,
        series_update,
    };
    if outcome.aborted {
        return Attempt {
            telegram: Some(feedback),
            ..Attempt::skipped()
        };
    }
    Attempt {
        record: Some(outcome_record(endpoint, job.event_id(), &outcome)),
        retryable: outcome.retryable,
        cooldown: outcome.retry_after,
        photo_permanently_rejected: outcome.photo_permanently_rejected,
        telegram: Some(feedback),
    }
}

fn confirmed_series_update(
    key: EditCacheKey,
    mut message: RecentSeriesMessage,
    outcome: &TelegramSendOutcome,
    now: Deadline,
) -> SeriesCacheUpdate {
    let unconfirmed = || {
        if outcome.evicted_edit_key {
            SeriesCacheUpdate::Evict(key)
        } else {
            SeriesCacheUpdate::None
        }
    };
    if !outcome.delivered {
        return unconfirmed();
    }
    // Fresh batches have no confirmed ID yet. A stale edit may also have
    // fallen back to a new text message even when the old one was a photo.
    if message.message_id == 0 || outcome.evicted_edit_key {
        let Some(id) = outcome.message_id.filter(|id| *id > 0) else {
            return unconfirmed();
        };
        message.message_id = id;
        message.has_photo = outcome.sent_with_photo;
        message.sent_at = now;
    }
    message.last_updated_at = now;
    SeriesCacheUpdate::Record(key, message)
}

async fn prepare(
    deps: &TelegramDispatchDeps<'_>,
    endpoint: &NotificationEndpoint,
    target: &TelegramTarget,
    job: &TelegramDeliveryJob,
    force_text_only: bool,
    recent: Option<RecentSeriesMessage>,
    server_name: &str,
) -> DbResult<Option<Prepared>> {
    let mode = if force_text_only {
        TelegramImageMode::TextOnly
    } else {
        target.image_mode
    };
    match job {
        TelegramDeliveryJob::Archive(batch) => {
            archive(deps, endpoint, mode, batch, recent, server_name).await
        }
        TelegramDeliveryJob::Library(ReadyTelegramJob::Unit(unit)) => {
            prepare_unit(deps, endpoint, mode, unit, recent).await
        }
        TelegramDeliveryJob::Library(ReadyTelegramJob::BulkDigest {
            units,
            overflow_count,
            distinct_units,
        }) => {
            debug_assert_eq!(*distinct_units, units.len().saturating_add(*overflow_count));
            digest(deps.db, units, *overflow_count).await
        }
        TelegramDeliveryJob::GenericEvent { event } => {
            generic_event(deps.db, endpoint, event, server_name).await
        }
    }
}

async fn prepare_unit(
    deps: &TelegramDispatchDeps<'_>,
    endpoint: &NotificationEndpoint,
    mode: TelegramImageMode,
    unit: &BulkDigestUnit,
    recent: Option<RecentSeriesMessage>,
) -> DbResult<Option<Prepared>> {
    match unit {
        BulkDigestUnit::Movie {
            library_id,
            entity_id,
            version_id,
        } => movie(deps, endpoint, mode, *library_id, *entity_id, *version_id).await,
        BulkDigestUnit::SingleEpisode {
            library_id,
            entity_id,
            version_id,
            series_entity_id,
        } => {
            single_episode(
                deps,
                endpoint,
                mode,
                *library_id,
                *entity_id,
                *version_id,
                *series_entity_id,
            )
            .await
        }
        BulkDigestUnit::SeriesBatch {
            library_id,
            series_entity_id,
            version_ids,
            overflow_count,
        } => {
            series_batch(
                deps,
                endpoint,
                mode,
                SeriesBatchWork {
                    library_id: *library_id,
                    series_entity_id: *series_entity_id,
                    version_ids,
                    overflow: *overflow_count,
                },
                recent,
            )
            .await
        }
    }
}

async fn archive(
    deps: &TelegramDispatchDeps<'_>,
    endpoint: &NotificationEndpoint,
    mode: TelegramImageMode,
    batch: &ArchiveBatch,
    recent: Option<RecentSeriesMessage>,
    server_name: &str,
) -> DbResult<Option<Prepared>> {
    if !endpoint.matches_event(batch.event.event_id(), None, batch.event.library_id(), None) {
        return Ok(None);
    }
    let WebhookEvent::ArchiveWashed {
        library_id,
        item_id,
        series_id,
        summary,
    } = batch.event.as_ref()
    else {
        return generic_event(deps.db, endpoint, &batch.event, server_name).await;
    };
    let message = batch
        .edit_key()
        .map(|_| batch.series_message(recent, Deadline::now()));
    let coverage = message
        .as_ref()
        .map(|msg| (msg.merged_spans.as_slice(), msg.total_count));
    let card = prepare_wash_card(summary, coverage);
    let mut prepared = if let Some(previous) = message.as_ref().filter(|msg| msg.message_id > 0) {
        Prepared::new(edit_card(previous, card))
    } else {
        // Public version IDs are not artwork entity IDs. Resolve them only for
        // fresh image sends, and never take artwork from another library.
        let jpeg = if mode != TelegramImageMode::TextOnly
            && let Some(row) = items::get_by_id(deps.db, *item_id).await?
            && row.library_id == *library_id
            && row.series_id == *series_id
            && row.r#type == summary.media_type.as_ref()
        {
            let target = if row.r#type == "Episode" {
                episode_photo(&row)
            } else {
                TelegramPhotoTarget::Movie {
                    entity_id: row.entity_id,
                }
            };
            deps.photo(endpoint, target, mode).await
        } else {
            None
        };
        Prepared::card(jpeg, card)
    };
    prepared.series = message;
    Ok(Some(prepared))
}

async fn library_name(db: &PgPool, id: i64) -> DbResult<Option<String>> {
    Ok(libraries::get_by_id(db, id).await?.map(|row| row.name))
}

fn matches_movie(row: &MediaItemRow, library: i64, entity: i64) -> bool {
    row.library_id == library && row.entity_id == entity && row.r#type == "Movie"
}

fn matches_episode(row: &MediaItemRow, library: i64, series: Option<i64>) -> bool {
    row.library_id == library && row.r#type == "Episode" && row.series_entity_id == series
}

fn matches_series(series: &MediaItemRow, episode: &MediaItemRow) -> bool {
    series.library_id == episode.library_id
        && Some(series.entity_id) == episode.series_entity_id
        && series.r#type == "Series"
}

async fn movie(
    deps: &TelegramDispatchDeps<'_>,
    endpoint: &NotificationEndpoint,
    mode: TelegramImageMode,
    library_id: i64,
    entity_id: i64,
    version_id: i64,
) -> DbResult<Option<Prepared>> {
    let Some(row) = items::get_by_id(deps.db, version_id)
        .await?
        .filter(|row| matches_movie(row, library_id, entity_id))
    else {
        return Ok(None);
    };
    let name = library_name(deps.db, library_id).await?;
    let jpeg = deps
        .photo(endpoint, TelegramPhotoTarget::Movie { entity_id }, mode)
        .await;
    Ok(Some(Prepared::card(
        jpeg,
        prepare_movie_card(&row, name.as_deref()),
    )))
}

async fn parent_series(db: &PgPool, episode: &MediaItemRow) -> DbResult<Option<MediaItemRow>> {
    let Some(id) = episode.series_id else {
        return Ok(None);
    };
    Ok(items::get_by_id(db, id)
        .await?
        .filter(|series| matches_series(series, episode)))
}

fn episode_photo(episode: &MediaItemRow) -> TelegramPhotoTarget {
    TelegramPhotoTarget::SingleEpisode {
        episode_entity_id: episode.entity_id,
        series_entity_id: episode.series_entity_id,
    }
}

async fn single_episode(
    deps: &TelegramDispatchDeps<'_>,
    endpoint: &NotificationEndpoint,
    mode: TelegramImageMode,
    library_id: i64,
    entity_id: i64,
    version_id: i64,
    series_entity_id: Option<i64>,
) -> DbResult<Option<Prepared>> {
    let Some(row) = items::get_by_id(deps.db, version_id).await?.filter(|row| {
        row.entity_id == entity_id && matches_episode(row, library_id, series_entity_id)
    }) else {
        return Ok(None);
    };
    let series = parent_series(deps.db, &row).await?;
    if row.series_id.is_some() && series.is_none() {
        return Ok(None);
    }
    let name = library_name(deps.db, library_id).await?;
    let jpeg = deps.photo(endpoint, episode_photo(&row), mode).await;
    Ok(Some(Prepared::card(
        jpeg,
        prepare_single_episode_card(&row, series.as_ref(), name.as_deref()),
    )))
}

type MediaRows = HashMap<i64, MediaItemRow>;

async fn load_rows(db: &PgPool, ids: &[i64]) -> DbResult<MediaRows> {
    Ok(items::get_by_ids(db, ids)
        .await?
        .into_iter()
        .map(|row| (row.id, row))
        .collect())
}

// Database order is unspecified. The first surviving version of each entity
// supplies its size and the first episode supplies the representative spec.
fn surviving_episodes<'a>(
    rows: &'a MediaRows,
    version_ids: &[i64],
    library_id: i64,
    series_entity_id: i64,
) -> Vec<&'a MediaItemRow> {
    let mut seen = HashSet::new();
    version_ids
        .iter()
        .filter_map(|id| rows.get(id))
        .filter(|row| matches_episode(row, library_id, Some(series_entity_id)))
        .filter(|row| seen.insert(row.entity_id))
        .collect()
}

fn episode_spans(episodes: &[&MediaItemRow]) -> Vec<EpisodeSpan> {
    let coords: Vec<_> = episodes
        .iter()
        .filter_map(|row| {
            Some((
                row.parent_index_number.unwrap_or(1),
                row.index_number?,
                row.index_number_end,
            ))
        })
        .collect();
    compress_episode_spans(&coords)
}

fn episode_bytes<'a>(episodes: impl Iterator<Item = &'a MediaItemRow>) -> u64 {
    episodes
        .map(|row| MediaSpecSummary::size_bytes_of(row).unwrap_or(0))
        .fold(0, u64::saturating_add)
}

fn merge_series(
    episodes: &[&MediaItemRow],
    overflow: usize,
    recent: Option<RecentSeriesMessage>,
) -> RecentSeriesMessage {
    let spans = episode_spans(episodes);
    let mut numbered_ids = Vec::new();
    let mut unnumbered_ids = Vec::new();
    for row in episodes {
        if row.index_number.is_some() {
            numbered_ids.push(row.entity_id);
        } else {
            unnumbered_ids.push(row.entity_id);
        }
    }
    let now = Deadline::now();
    if let Some(mut prev) = recent {
        let added = episodes
            .iter()
            .copied()
            .filter(|row| !prev.merged_entity_ids.contains(&row.entity_id));
        let bytes = episode_bytes(added);
        prev.merge_batch(&spans, &numbered_ids, &unnumbered_ids, overflow, bytes, now);
        return prev;
    }
    let extra_count = unnumbered_ids.len().saturating_add(overflow);
    RecentSeriesMessage {
        message_id: 0,
        has_photo: false,
        sent_at: now,
        last_updated_at: now,
        extra_count,
        total_count: span_episode_count(&spans).saturating_add(extra_count),
        merged_spans: spans,
        merged_entity_ids: episodes
            .iter()
            .map(|row| row.entity_id)
            .take(MAX_RECENT_MERGED_ENTITY_IDS)
            .collect(),
        total_bytes: episode_bytes(episodes.iter().copied()),
    }
}

fn edit_series(
    message: &RecentSeriesMessage,
    input: &SeriesBatchCardInput<'_>,
) -> TelegramApiAction {
    edit_card(message, prepare_series_batch_card(input))
}

fn edit_card(message: &RecentSeriesMessage, card: PreparedTelegramCard<'_>) -> TelegramApiAction {
    if message.has_photo {
        let (caption_html, fallback_fresh_text_html) = card.render_photo_and_text_html();
        TelegramApiAction::EditMessageCaption {
            message_id: message.message_id,
            caption_html,
            inline_buttons: card.buttons,
            fallback_fresh_photo: None,
            fallback_fresh_text_html,
        }
    } else {
        let rendered = card.into_rendered(TELEGRAM_TEXT_UTF16_LIMIT);
        TelegramApiAction::EditMessageText {
            message_id: message.message_id,
            text_html: rendered.text,
            inline_buttons: rendered.buttons,
        }
    }
}

struct SeriesBatchWork<'a> {
    library_id: i64,
    series_entity_id: i64,
    version_ids: &'a [i64],
    overflow: usize,
}

async fn series_batch(
    deps: &TelegramDispatchDeps<'_>,
    endpoint: &NotificationEndpoint,
    mode: TelegramImageMode,
    work: SeriesBatchWork<'_>,
    recent: Option<RecentSeriesMessage>,
) -> DbResult<Option<Prepared>> {
    let rows = load_rows(deps.db, work.version_ids).await?;
    let episodes = surviving_episodes(
        &rows,
        work.version_ids,
        work.library_id,
        work.series_entity_id,
    );
    let Some(&first) = episodes.first() else {
        return Ok(None);
    };
    let Some(series) = parent_series(deps.db, first).await? else {
        return Ok(None);
    };
    let name = library_name(deps.db, work.library_id).await?;
    let message = merge_series(&episodes, work.overflow, recent);
    let spec = MediaSpecSummary::from_item(first);
    let input = SeriesBatchCardInput {
        series: &series,
        spans: &message.merged_spans,
        total_count: message.total_count,
        representative_spec: Some(&spec),
        total_bytes: message.total_bytes,
        library_name: name.as_deref(),
    };
    let mut prepared = if message.message_id > 0 {
        Prepared::new(edit_series(&message, &input))
    } else if episodes.len() == 1 && work.overflow == 0 {
        let jpeg = deps.photo(endpoint, episode_photo(first), mode).await;
        Prepared::card(
            jpeg,
            prepare_single_episode_card_with_spec(first, Some(&series), &spec, name.as_deref()),
        )
    } else {
        let photo = TelegramPhotoTarget::SeriesBatch {
            series_entity_id: work.series_entity_id,
        };
        let jpeg = deps.photo(endpoint, photo, mode).await;
        Prepared::card(jpeg, prepare_series_batch_card(&input))
    };
    prepared.series = Some(message);
    Ok(Some(prepared))
}

fn digest_versions(unit: &BulkDigestUnit) -> &[i64] {
    match unit {
        BulkDigestUnit::Movie { version_id, .. }
        | BulkDigestUnit::SingleEpisode { version_id, .. } => std::slice::from_ref(version_id),
        BulkDigestUnit::SeriesBatch { version_ids, .. } => version_ids,
    }
}

struct DigestWork<'a> {
    first: &'a MediaItemRow,
    episodes: Vec<&'a MediaItemRow>,
    overflow: usize,
}

fn digest_work<'a>(unit: &BulkDigestUnit, rows: &'a MediaRows) -> Option<DigestWork<'a>> {
    let (first, episodes, overflow) = match unit {
        BulkDigestUnit::Movie {
            library_id,
            entity_id,
            version_id,
        } => {
            let row = rows
                .get(version_id)
                .filter(|row| matches_movie(row, *library_id, *entity_id))?;
            (row, Vec::new(), 0)
        }
        BulkDigestUnit::SingleEpisode {
            library_id,
            entity_id,
            version_id,
            series_entity_id,
        } => {
            let row = rows.get(version_id).filter(|row| {
                row.entity_id == *entity_id && matches_episode(row, *library_id, *series_entity_id)
            })?;
            (row, vec![row], 0)
        }
        BulkDigestUnit::SeriesBatch {
            library_id,
            series_entity_id,
            version_ids,
            overflow_count,
        } => {
            let episodes = surviving_episodes(rows, version_ids, *library_id, *series_entity_id);
            let first = *episodes.first()?;
            first.series_id?;
            (first, episodes, *overflow_count)
        }
    };
    Some(DigestWork {
        first,
        episodes,
        overflow,
    })
}

impl DigestWork<'_> {
    fn entry(&self, series: &MediaRows) -> Option<BulkDigestEntry> {
        if self.episodes.is_empty() {
            return Some(BulkDigestEntry {
                title: self.first.name.clone(),
                year: self.first.production_year,
                is_series: false,
                episode_summary: None,
                size_bytes: MediaSpecSummary::size_bytes_of(self.first),
            });
        }
        let (title, year) = match self.first.series_id {
            Some(id) => {
                let show = series
                    .get(&id)
                    .filter(|row| matches_series(row, self.first))?;
                (show.name.clone(), show.production_year)
            }
            None => (
                self.first
                    .series_name
                    .as_ref()
                    .unwrap_or(&self.first.name)
                    .clone(),
                self.first.production_year,
            ),
        };
        let mut summary =
            format_episode_spans(&episode_spans(&self.episodes), DEFAULT_MAX_EPISODE_SEGMENTS);
        if self.overflow > 0 && !summary.is_empty() && !summary.ends_with(" 等") {
            summary.push_str(" 等");
        }
        Some(BulkDigestEntry {
            title,
            year,
            is_series: true,
            episode_summary: (!summary.is_empty()).then_some(summary),
            size_bytes: Some(episode_bytes(self.episodes.iter().copied())),
        })
    }
}

async fn digest(
    db: &PgPool,
    units: &[BulkDigestUnit],
    overflow: usize,
) -> DbResult<Option<Prepared>> {
    let ids: Vec<_> = units.iter().flat_map(digest_versions).copied().collect();
    let rows = load_rows(db, &ids).await?;
    let works: Vec<_> = units
        .iter()
        .filter_map(|unit| digest_work(unit, &rows))
        .collect();
    let parents: HashSet<_> = works
        .iter()
        .flat_map(|work| &work.episodes)
        .filter_map(|episode| episode.series_id)
        .collect();
    let parent_ids: Vec<_> = parents.into_iter().collect();
    let series = load_rows(db, &parent_ids).await?;
    let mut libraries = HashSet::new();
    let mut total_bytes = 0_u64;
    let mut entries = Vec::with_capacity(works.len());
    for work in works {
        if let Some(entry) = work.entry(&series) {
            total_bytes = total_bytes.saturating_add(entry.size_bytes.unwrap_or(0));
            libraries.insert(work.first.library_id);
            entries.push(entry);
        }
    }
    if entries.is_empty() {
        return Ok(None);
    }
    let mut libraries = libraries.into_iter();
    let name = match (libraries.next(), libraries.next()) {
        (Some(id), None) => library_name(db, id).await?,
        _ => None,
    };
    Ok(Some(Prepared::text(render_bulk_digest(
        name.as_deref(),
        &entries,
        entries.len().saturating_add(overflow),
        total_bytes,
        TELEGRAM_TEXT_UTF16_LIMIT,
    ))))
}

#[derive(Default)]
struct EventNames {
    library: Option<String>,
    title: Option<String>,
    user: Option<String>,
    session: Option<sessions::SessionClient>,
}

async fn item_event_names(
    db: &PgPool,
    endpoint: &NotificationEndpoint,
    item_id: i64,
    library_id: Option<i64>,
    user_id: Option<uuid::Uuid>,
    session_id: Option<&str>,
) -> DbResult<Option<EventNames>> {
    let Some(row) = items::get_by_id(db, item_id).await? else {
        return Ok(None);
    };
    if library_id.is_some_and(|id| id != row.library_id)
        || !endpoint.matches_library(row.library_id)
    {
        return Ok(None);
    }
    Ok(Some(EventNames {
        library: library_name(db, row.library_id).await?,
        title: Some(row.name),
        user: match user_id {
            Some(id) => users::get_name_by_id(db, id).await?,
            None => None,
        },
        session: match session_id {
            Some(id) => sessions::client_by_id(db, id).await?,
            None => None,
        },
    }))
}

async fn event_names(
    db: &PgPool,
    endpoint: &NotificationEndpoint,
    event: &WebhookEvent,
) -> DbResult<Option<EventNames>> {
    match event {
        WebhookEvent::LibraryNew { .. } | WebhookEvent::ArchiveWashed { .. } => Ok(None),
        WebhookEvent::ArchiveNeedsConfirmation { library_id, .. } => Ok(endpoint
            .matches_library(*library_id)
            .then(EventNames::default)),
        WebhookEvent::LibraryDeleted { library_id, items } => {
            if items.is_empty() || !endpoint.matches_library(*library_id) {
                return Ok(None);
            }
            Ok(Some(EventNames {
                library: library_name(db, *library_id).await?,
                ..EventNames::default()
            }))
        }
        WebhookEvent::Playback {
            user_id,
            item_id,
            library_id,
            session_id,
            ..
        } => {
            item_event_names(
                db,
                endpoint,
                *item_id,
                *library_id,
                *user_id,
                Some(session_id),
            )
            .await
        }
        WebhookEvent::ItemUserData {
            user_id,
            item_id,
            library_id,
            ..
        } => item_event_names(db, endpoint, *item_id, *library_id, Some(*user_id), None).await,
        WebhookEvent::User { .. }
        | WebhookEvent::ScheduledTask { .. }
        | WebhookEvent::AdminNotification { .. }
        | WebhookEvent::SystemStartup => Ok(Some(EventNames::default())),
    }
}

async fn generic_event(
    db: &PgPool,
    endpoint: &NotificationEndpoint,
    event: &WebhookEvent,
    server_name: &str,
) -> DbResult<Option<Prepared>> {
    let Some(names) = event_names(db, endpoint, event).await? else {
        return Ok(None);
    };
    let session = names.session.as_ref();
    let ctx = GenericEventContext {
        server_name,
        library_name: names.library.as_deref(),
        item_title: names.title.as_deref(),
        user_name: names.user.as_deref(),
        device_name: session.and_then(|s| s.device_name.as_deref()),
        client_name: session.and_then(|s| s.client_name.as_deref()),
    };
    Ok(Some(Prepared::text(render_generic_event(event, &ctx))))
}

#[cfg(test)]
mod tests {
    use super::super::format::{TELEGRAM_CAPTION_UTF16_LIMIT, render_series_batch_card};
    use super::*;
    use crate::webhooks::dispatcher::telegram_endpoint;
    use chrono::Utc;
    use serde_json::json;
    use std::sync::Arc;
    use uuid::Uuid;

    #[tokio::test]
    async fn archive_series_prepares_committed_cards_and_edits_without_catalog_reads()
    -> anyhow::Result<()> {
        let service = crate::runtime::tests::test_state().webhooks();
        let deps = service.telegram_deps();
        let mut endpoint = telegram_endpoint()?;
        endpoint.event_ids.insert("archive.washed".into());
        let make_batch = |id| {
            let mut event = crate::webhooks::dispatcher::wash_event(id, Some(42));
            if let WebhookEvent::ArchiveWashed { summary, .. } = &mut event {
                summary.tmdb_id = Some("31587".into());
                summary.imdb_id = Some("tt0070643".into());
                summary.overview = Some("简介 & 🔥".repeat(1000).into());
            }
            ArchiveBatch::new(&endpoint, Arc::new(event))
                .ok_or_else(|| anyhow::anyhow!("missing wash batch"))
        };
        let first = make_batch(1)?;
        let next = make_batch(2)?;
        let Some(sent) = archive(
            &deps,
            &endpoint,
            TelegramImageMode::TextOnly,
            &first,
            None,
            "Test",
        )
        .await?
        else {
            panic!("expected a new wash")
        };
        let TelegramApiAction::SendMessage {
            text_html,
            inline_buttons,
            effect_id,
        } = sent.action
        else {
            panic!("expected a text send")
        };
        assert_eq!(effect_id, Some(TelegramEffect::Party.as_effect_id()));
        assert_eq!(inline_buttons.len(), 2);
        assert!(
            inline_buttons
                .iter()
                .all(|button| !button.text.contains('↗'))
        );
        assert!(text_html.contains("S01E01") && text_html.contains("洗版升级"));
        let Some(mut recent) = sent.series else {
            panic!("missing series state")
        };
        recent.message_id = 53;
        for has_photo in [true, false] {
            recent.has_photo = has_photo;
            let Some(updated) = archive(
                &deps,
                &endpoint,
                TelegramImageMode::BackdropFirst,
                &next,
                Some(recent.clone()),
                "Test",
            )
            .await?
            else {
                panic!("missing wash edit")
            };
            let (body, buttons) = match updated.action {
                TelegramApiAction::EditMessageCaption {
                    message_id: 53,
                    caption_html,
                    inline_buttons,
                    fallback_fresh_text_html,
                    ..
                } if has_photo => {
                    assert!(caption_html.len() <= TELEGRAM_CAPTION_UTF16_LIMIT);
                    assert!(fallback_fresh_text_html.contains("S01E01–E02"));
                    (caption_html, inline_buttons)
                }
                TelegramApiAction::EditMessageText {
                    message_id: 53,
                    text_html,
                    inline_buttons,
                } if !has_photo => (text_html, inline_buttons),
                _ => panic!("unexpected series edit"),
            };
            assert_eq!(buttons, inline_buttons);
            assert!(body.contains("S01E01–E02") && body.contains("共 2 集"));
            assert!(body.contains("洗版升级") && !body.contains("本次入库"));
        }
        assert_eq!(deps.db.size(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn retired_or_shutting_down_job_skips_lookup_and_delivery() -> crate::AppResult<()> {
        let service = crate::runtime::tests::test_state().webhooks();
        let deps = service.telegram_deps();
        let endpoint = Arc::new(telegram_endpoint()?);
        let Some(target) = endpoint.target.as_telegram() else {
            panic!("expected a Telegram endpoint");
        };
        let job = ReadyTelegramJob::Unit(BulkDigestUnit::Movie {
            library_id: 1,
            entity_id: 2,
            version_id: 3,
        })
        .into();
        let run = || execute_telegram_job(&deps, &endpoint, target, &job, false, None, "Test");
        let retired = run().await;
        assert!(retired.record.is_none());
        assert!(!retired.retryable);
        deps.configs
            .write()
            .await
            .endpoints
            .insert(endpoint.id, endpoint.clone());
        deps.shutting_down.store(true, Ordering::Release);
        let draining = run().await;
        assert!(draining.record.is_none());
        assert!(!draining.retryable);
        assert_eq!(deps.db.size(), 0);
        Ok(())
    }

    #[test]
    fn aborted_fallback_keeps_only_pacing_and_edit_eviction() -> crate::AppResult<()> {
        let endpoint = telegram_endpoint()?;
        let Some(target) = endpoint.target.as_telegram() else {
            panic!("expected a Telegram endpoint");
        };
        let job = ReadyTelegramJob::Unit(BulkDigestUnit::SeriesBatch {
            library_id: 1,
            series_entity_id: 90,
            version_ids: vec![1],
            overflow_count: 0,
        })
        .into();
        let message = merge_series(&[&episode(1, 10, 100)], 0, None);
        let outcome = TelegramSendOutcome {
            calls_sent: 1,
            evicted_edit_key: true,
            ..TelegramSendOutcome::aborted()
        };
        let attempt = telegram_attempt(&endpoint, target, &job, Some(message), outcome);
        assert!(attempt.record.is_none());
        assert!(!attempt.retryable);
        assert!(attempt.cooldown.is_none());
        assert!(!attempt.photo_permanently_rejected);
        let Some(feedback) = attempt.telegram else {
            panic!("expected pacing feedback");
        };
        assert!(feedback.attempted_send);
        assert!(feedback.retry_after.is_none());
        assert!(matches!(
            feedback.series_update,
            SeriesCacheUpdate::Evict(_)
        ));
        Ok(())
    }

    #[test]
    fn telegram_direct_dns_rejects_empty_and_mixed_answers() -> anyhow::Result<()> {
        let public = "8.8.8.8:0".parse()?;
        let local = "[::ffff:127.0.0.1]:0".parse()?;
        let private = "10.0.0.1:0".parse()?;
        let policy = OutboundPolicy::PublicOnly;
        assert!(check_addresses(&[public], policy).is_ok());
        assert!(check_addresses(&[], policy).is_err());
        assert!(check_addresses(&[public, local], policy).is_err());
        assert!(check_addresses(&[public, private], policy).is_err());
        let policy = OutboundPolicy::AllowLoopbackForTests;
        assert!(check_addresses(&[local], policy).is_ok());
        assert!(check_addresses(&[local, private], policy).is_err());
        Ok(())
    }

    fn spawn_telegram_keep_alive_server(
        listener: tokio::net::TcpListener,
        accepts: Arc<std::sync::atomic::AtomicUsize>,
    ) -> tokio::task::JoinHandle<()> {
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
    async fn telegram_direct_dns_reuses_cached_client_and_blocks_disallowed_ips()
    -> anyhow::Result<()> {
        use std::sync::atomic::AtomicUsize;
        use tokio::net::TcpListener;

        struct FixedTelegramDns {
            policy: OutboundPolicy,
            addresses: Vec<SocketAddr>,
        }
        impl reqwest::dns::Resolve for FixedTelegramDns {
            fn resolve(&self, _name: reqwest::dns::Name) -> reqwest::dns::Resolving {
                let policy = self.policy;
                let addresses = self.addresses.clone();
                Box::pin(async move {
                    TelegramDirectDns { policy }
                        .validate(addresses)
                        .map_err(Into::into)
                })
            }
        }

        // Direct DNS resolver rejects empty, cloud metadata, and mixed private+public answers
        // as permanent (non-retryable) failures.
        for blocked in [
            vec![],
            vec!["169.254.169.254:0".parse()?],
            vec!["8.8.8.8:0".parse()?, "10.0.0.1:0".parse()?],
            vec!["127.0.0.1:0".parse()?],
        ] {
            let resolver = TelegramDirectDns {
                policy: OutboundPolicy::PublicOnly,
            };
            let err = resolver
                .validate(blocked.clone())
                .err()
                .ok_or_else(|| anyhow::anyhow!("expected Telegram DNS rejection"))?;
            assert_eq!(err.kind(), std::io::ErrorKind::Other);
            let client = reqwest::Client::builder()
                .no_proxy()
                .dns_resolver(Arc::new(FixedTelegramDns {
                    policy: OutboundPolicy::PublicOnly,
                    addresses: blocked,
                }))
                .build()?;
            let send_err = client
                .get("http://api.telegram.invalid/bot/getMe")
                .send()
                .await
                .err()
                .ok_or_else(|| anyhow::anyhow!("expected blocked request to fail"))?;
            assert!(!crate::error::transient_http_transport(&send_err));
        }

        // Direct domain target reuses the cached client without calling `lookup_host` or
        // rebuilding `reqwest::Client` on each call.
        let runtime = RuntimeConfigStore::default();
        runtime
            .write()
            .await
            .load_network_services(&Default::default())
            .map_err(|err| anyhow::anyhow!("{err}"))?;
        let cache = ProxyHttpClientCache::new();
        let endpoint = telegram_endpoint()?;
        let Some(base_target) = endpoint.target.as_telegram() else {
            panic!("expected a Telegram endpoint");
        };
        let mut domain_target = base_target.clone();
        domain_target.api_base_url = "https://api.telegram.invalid".into();
        for _ in 0..2 {
            build_telegram_http_client(
                &cache,
                &runtime,
                &domain_target,
                OutboundPolicy::PublicOnly,
            )
            .await
            .map_err(|(msg, _)| anyhow::Error::msg(msg))?;
        }

        // Two direct calls with `AllowLoopbackForTests` reuse one Keep-Alive TCP connection.
        let loopback_cache = ProxyHttpClientCache::new();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base_url = format!("http://{}", listener.local_addr()?);
        let mut local_target = base_target.clone();
        local_target.api_base_url = base_url.clone();
        let accepts = Arc::new(AtomicUsize::new(0));
        let server = spawn_telegram_keep_alive_server(listener, Arc::clone(&accepts));
        for _ in 0..2 {
            let client = build_telegram_http_client(
                &loopback_cache,
                &runtime,
                &local_target,
                OutboundPolicy::AllowLoopbackForTests,
            )
            .await
            .map_err(|(msg, _)| anyhow::Error::msg(msg))?;
            let resp = client.get(base_url.as_str()).send().await?;
            assert_eq!(resp.status(), 200);
            assert_eq!(resp.text().await?, "ok");
        }
        server.abort();
        assert_eq!(accepts.load(Ordering::SeqCst), 1);
        Ok(())
    }

    fn episode(id: i64, entity_id: i64, size: i64) -> MediaItemRow {
        MediaItemRow {
            id,
            entity_id,
            r#type: "Episode".into(),
            series_id: Some(9),
            series_entity_id: Some(90),
            size: Some(size),
            index_number: None,
            index_number_end: None,
            ..emby_db::sample_media_row(false, json!([]), json!({}))
        }
    }

    #[test]
    fn series_reverification_uses_first_surviving_version_and_counts_new_bytes_once() {
        let mut moved = episode(4, 40, 400);
        moved.library_id = 2;
        let mut reassigned = episode(5, 50, 500);
        reassigned.series_entity_id = Some(91);
        let rows = MediaRows::from([
            (1, episode(1, 10, 100)),
            (2, episode(2, 10, 200)),
            (3, episode(3, 30, 300)),
            (4, moved),
            (5, reassigned),
        ]);
        let current = surviving_episodes(&rows, &[6, 4, 5, 2, 1, 3], 1, 90);
        assert_eq!(current.iter().map(|row| row.id).collect::<Vec<_>>(), [2, 3]);
        let previous = merge_series(&[&rows[&1]], 0, None);
        let merged = merge_series(&current, 2, Some(previous));
        assert_eq!(merged.total_count, 4);
        assert_eq!(merged.total_bytes, 400);
        assert_eq!(merged.merged_entity_ids, HashSet::from([10, 30]));
    }

    fn numbered_episode(id: i64, start: i32, end: Option<i32>) -> MediaItemRow {
        MediaItemRow {
            parent_index_number: Some(1),
            index_number: Some(start),
            index_number_end: end,
            ..episode(id, id, 100)
        }
    }

    fn assert_three_episode_card(message: &RecentSeriesMessage) {
        let series = MediaItemRow {
            r#type: "Series".into(),
            name: "Series".into(),
            ..emby_db::sample_media_row(false, json!([]), json!({}))
        };
        let input = SeriesBatchCardInput {
            series: &series,
            spans: &message.merged_spans,
            total_count: message.total_count,
            representative_spec: None,
            total_bytes: message.total_bytes,
            library_name: None,
        };
        let card = render_series_batch_card(&input, TELEGRAM_CAPTION_UTF16_LIMIT);
        assert_eq!(
            message.merged_spans,
            [EpisodeSpan {
                season: 1,
                start: 1,
                end: 3,
            }]
        );
        assert_eq!(message.total_count, 3);
        assert!(card.text.contains("S01E01–E03"));
        assert!(card.text.contains("共 3 集"));
        assert!(!card.text.contains("共 2 集"));
    }

    #[test]
    fn edit_series_keeps_both_provider_buttons_on_caption_and_text_edits() {
        let series = MediaItemRow {
            r#type: "Series".into(),
            provider_ids: json!({"Tmdb": "70523", "IMDb": "tt5753856"}),
            ..emby_db::sample_media_row(false, json!([]), json!({}))
        };
        let mut message = merge_series(&[&numbered_episode(1, 1, Some(2))], 0, None);
        message.message_id = 77;
        let input = SeriesBatchCardInput {
            series: &series,
            spans: &message.merged_spans,
            total_count: message.total_count,
            representative_spec: None,
            total_bytes: message.total_bytes,
            library_name: None,
        };
        message.has_photo = true;
        let TelegramApiAction::EditMessageCaption {
            inline_buttons: caption_buttons,
            ..
        } = edit_series(&message, &input)
        else {
            panic!("expected a caption edit");
        };
        message.has_photo = false;
        let TelegramApiAction::EditMessageText {
            inline_buttons: text_buttons,
            ..
        } = edit_series(&message, &input)
        else {
            panic!("expected a text edit");
        };
        assert_eq!(caption_buttons, text_buttons);
        assert_eq!(caption_buttons.len(), 2);
        assert_eq!(
            caption_buttons[0].url,
            "https://www.themoviedb.org/tv/70523"
        );
        assert_eq!(
            caption_buttons[1].url,
            "https://www.imdb.com/title/tt5753856/"
        );
    }

    #[test]
    fn multi_episode_files_count_spans_in_initial_and_edited_cards() {
        let first = numbered_episode(1, 1, Some(2));
        let second = numbered_episode(2, 3, None);
        assert_three_episode_card(&merge_series(&[&first, &second], 0, None));
        let mut previous = merge_series(&[&first], 0, None);
        previous.message_id = 77;
        previous.has_photo = true;
        let edited = merge_series(&[&second], 0, Some(previous));
        assert_eq!(edited.message_id, 77);
        assert_three_episode_card(&edited);
    }

    #[test]
    fn overlapping_spans_deduplicate_episodes_and_keep_unnumbered_overflow() {
        let first = numbered_episode(1, 1, Some(3));
        let second = numbered_episode(2, 2, Some(4));
        let extra = episode(3, 3, 50);
        let previous = merge_series(&[&first, &extra], 2, None);
        assert_eq!((previous.total_count, previous.extra_count), (6, 3));
        let more = episode(4, 4, 60);
        let edited = merge_series(&[&first, &second, &extra, &more], 1, Some(previous));
        assert_eq!(span_episode_count(&edited.merged_spans), 4);
        assert_eq!((edited.total_count, edited.extra_count), (9, 5));
        assert_eq!(edited.total_bytes, 310);
        assert_eq!(edited.merged_entity_ids, HashSet::from([1, 2, 3, 4]));
    }

    fn edit_key() -> EditCacheKey {
        EditCacheKey {
            event_kind: "library.new",
            endpoint_id: Uuid::new_v4(),
            updated_at: Utc::now(),
            library_id: 1,
            series_entity_id: 90,
        }
    }

    fn success() -> TelegramSendOutcome {
        TelegramSendOutcome {
            delivered: true,
            calls_sent: 1,
            message_id: Some(88),
            status_code: Some(200),
            duration_ms: 1,
            ..TelegramSendOutcome::default()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn confirmed_edit_preserves_original_window_until_a_fresh_send() {
        let key = edit_key();
        let mut message = merge_series(&[&episode(1, 10, 100)], 0, None);
        message.message_id = 77;
        message.has_photo = true;
        let sent = message.sent_at;
        tokio::time::advance(Duration::from_secs(60)).await;
        let now = Deadline::now();
        let mut outcome = success();
        let SeriesCacheUpdate::Record(_, edited) =
            confirmed_series_update(key, message, &outcome, now)
        else {
            panic!("successful edit lost its cache entry");
        };
        assert_eq!(edited.message_id, 77);
        assert!(edited.has_photo);
        assert_eq!(edited.sent_at, sent);
        assert_eq!(edited.last_updated_at, now);
        outcome.evicted_edit_key = true;
        let SeriesCacheUpdate::Record(_, replaced) =
            confirmed_series_update(key, edited, &outcome, now)
        else {
            panic!("the replacement was not recorded");
        };
        assert_eq!(replaced.message_id, 88);
        assert!(!replaced.has_photo);
        assert_eq!(replaced.sent_at, now);
    }

    #[test]
    fn stale_edit_evicts_only_if_no_replacement_is_confirmed() {
        let key = edit_key();
        let mut message = merge_series(&[&episode(1, 10, 100)], 0, None);
        let mut outcome = success();
        outcome.message_id = None;
        let now = Deadline::now();
        assert!(matches!(
            confirmed_series_update(key, message.clone(), &outcome, now),
            SeriesCacheUpdate::None
        ));
        message.message_id = 42;
        outcome.evicted_edit_key = true;
        for delivered in [true, false] {
            outcome.delivered = delivered;
            assert!(matches!(
                confirmed_series_update(key, message.clone(), &outcome, now),
                SeriesCacheUpdate::Evict(evicted) if evicted == key
            ));
        }
    }
}
