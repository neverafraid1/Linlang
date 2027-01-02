//! 刮削引擎 — 多刮削源、优先级合并、NFO 写入。
//!
//! 调用流程：
//!   1. 读取 TypeOptions 确定刮削源顺序（NFO > TMDB > TVDB，可配置）
//!   2. 如果媒体文件旁有 NFO，优先读取（priority=0）
//!   3. 按优先级顺序调用各 provider 搜索 + 获取元数据
//!   4. 用 merge 引擎合并所有结果（高优先级字段覆盖低优先级）
//!   5. 下载图片（poster / backdrop）
//!   6. 更新数据库
//!   7. 如果 SaveLocalMetadata=true，写入 NFO 文件

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering};

use emby_core::concurrency::KeyedAsyncLocks;
use emby_metadata::error::{MetadataError, ProviderResult};

use emby_db::PgPool;
use futures_util::{StreamExt, stream};
use tracing::{debug, info, warn};

use emby_core::metadata_fields::{field_locked, merged_lock_fields};
use emby_db::models::MediaItemRow;
use emby_db::repo::{
    episode_catalog::{RemoteEpisodeCatalogEntry, publish_scraped_catalog},
    images::{StagedImage, publish_scraped_image},
    items::{
        MediaItemUpdate, MigrationWrite, find_canonical_entity_row_by_provider,
        find_scraped_episode_by_hierarchy,
    },
    people::{
        PersonMetadataRefresh, PortraitSnapshot, complete_claimed_metadata_refresh_with_primary,
        release_claimed_metadata_refresh,
    },
    scrape_tracking::{
        ObservedScrapeIdentity, QueueSettlement, ScrapeAttachOutcome, ScrapeResult,
        SettlementOutcome, TransferredScrapeQueue, normalize_observed_provider_map,
        queue_row_snapshot, sanitize_scrape_error, scrape_target, settle_scrape_attempt,
    },
};
use emby_metadata::images::StoredImageBlob;
use emby_metadata::merge::{
    HierarchyLookup, IdentityMatch, TRUSTED_PROVIDERS, compare_identity, insert_provider_id, merge,
    merge_provider_ids,
};
use emby_metadata::posterizarr::{AssetIds, PosterizarrFetchResult, PosterizarrImageFetcher};
use emby_metadata::provider::{
    EpisodeCatalogEntry, MIN_AUTO_MATCH_SCORE, MediaType, MetadataProvider, MetadataResult,
    MetadataSearchQuery, MetadataSearchResult, PersonInfo, RemoteImageResult, score_search_result,
    title_search_candidates,
};
use emby_scanner::nfo::{NfoMetadata, parse_file};
use emby_scanner::nfo_writer::{
    NfoWriteActor, NfoWriteData, nfo_path_for_media_item, write_nfo_with_held_lock,
};
use emby_scanner::provider_ids::{
    clean_release_title, extract_provider_ids_from_path, is_release_year, strip_provider_id_tags,
    x_episode_marker,
};

mod artwork;
mod collections;
mod enrichment;
mod identity;
mod local_artwork;
mod nfo;
mod people;
mod sources;
#[cfg(test)]
mod tests;

pub use crate::queue::LibraryScrapePlan;
pub use artwork::*;
pub use collections::*;
pub use enrichment::ActorEnrichmentRuntime;
pub use identity::*;
pub use local_artwork::*;
pub use sources::*;

use enrichment::ActorBatch;
use nfo::*;
use people::*;

/// Process-wide single-flight lock table preventing redundant concurrent scrapes
/// of the same logical work.
///
/// Strict 2-level DAG order (AB-BA deadlock impossible):
/// - Level 1: `entity:{entity_id}` (acquired once at scrape entry)
/// - Level 2: `provider:{library_id}:{item_type}:{provider}:{external_id}` (at most one per scrape)
pub struct ScrapeSingleFlight(KeyedAsyncLocks<String>);

impl Default for ScrapeSingleFlight {
    fn default() -> Self {
        Self::new()
    }
}

impl ScrapeSingleFlight {
    pub fn new() -> Self {
        Self(KeyedAsyncLocks::with_prune_threshold(1024))
    }

    pub async fn lock(&self, key: &str) -> tokio::sync::OwnedMutexGuard<()> {
        self.0.lock_for(key.to_string()).lock_owned().await
    }

    #[cfg(test)]
    fn live_entries(&self) -> usize {
        self.0.active_count()
    }
}

static GLOBAL_SCRAPE_SINGLE_FLIGHT: LazyLock<ScrapeSingleFlight> =
    LazyLock::new(ScrapeSingleFlight::new);

/// Structured outcome of a [`scrape_item_full`] attempt so callers (such as
/// manual refreshes, scanners, and catch-up tasks) can distinguish real
/// updates (plus any touched TMDB collection), deduplicated canonical entity
/// reuse, locked skips, and misses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScrapeOutcome {
    Updated {
        posterizarr_dispatch_needed: bool,
        tmdb_collection_id: Option<String>,
        tmdb_collection_name: Option<String>,
    },
    ReusedExisting,
    SkippedLocked,
    /// The work is locked, but this attempt already changed a version binding
    /// or published artwork before discovering that fact.
    LockedAfterChange,
    NoMatch,
}

impl ScrapeOutcome {
    fn locked(changed: bool) -> Self {
        if changed {
            Self::LockedAfterChange
        } else {
            Self::SkippedLocked
        }
    }

    pub fn catalog_changed(&self) -> bool {
        matches!(
            self,
            Self::Updated { .. } | Self::ReusedExisting | Self::LockedAfterChange
        )
    }
}

struct ScrapeSession<'a> {
    pool: &'a PgPool,
    item_id: i64,
    row: &'a MediaItemRow,
    name: &'a str,
    item_type: &'a str,
    media_type: MediaType,
    media_path: Option<&'a Path>,
    expected_version_path: Option<&'a str>,
    local_image_paths: &'a [PathBuf],
    cache_dir: &'a Path,
    artwork: &'a dyn crate::artwork::ArtworkPort,
    lang: &'a str,
    proxy_url: Option<&'a str>,
    options: &'a ScrapeOptions,
    cancel_rx: Option<&'a tokio::sync::watch::Receiver<bool>>,
    local_cancel_rx: Option<&'a tokio::sync::watch::Receiver<bool>>,
    shutdown_rx: Option<&'a tokio::sync::watch::Receiver<bool>>,
    actor_enrichment: Option<&'a ActorEnrichmentRuntime>,
    collection_provider: Option<&'a emby_metadata::tmdb::TmdbProvider>,
    has_image_providers: bool,
    tvdb_available: bool,
    allow_dedup_reuse: bool,
    retrying: bool,
    // Artwork helpers share &self across awaits. A later failure must not
    // hide catalog writes that already committed.
    catalog_written: std::sync::Arc<AtomicBool>,
    // Set when a concurrent manual edit/identify/lock superseded this scrape's
    // pre-remote-I/O or post-bind snapshot so we neither overwrite nor settle
    // scrape history.
    stale_snapshot: AtomicBool,
    // Authoritative identity, hierarchy, and lock snapshot carried continuously
    // from pre-lookup -> bind -> artwork -> metadata apply -> settlement.
    observed_identity: ObservedScrapeIdentity,
    preserved_field_lock: bool,
    // Artwork publication and settlement must use the same live ownership.
    queue_settlement: QueueSettlement,
    // Held until persistence completes, strictly after the entity lock.
    provider_guard: Option<tokio::sync::OwnedMutexGuard<()>>,
    // Cached library root paths shared across local sidecar hash & artwork copy steps.
    library_roots: tokio::sync::OnceCell<std::sync::Arc<[PathBuf]>>,
}

impl ScrapeSession<'_> {
    // A synthetic merge can transfer companions to a different primary
    // folder. Leave the transferred job for fresh admission in that case.
    fn path_drifted(&self, target: &MediaItemRow) -> bool {
        target.id == self.item_id
            && (target.id == self.row.id || !self.local_image_paths.is_empty())
            && target.path.as_deref() != self.expected_version_path
    }

    fn stale_outcome(&self) -> ScrapeOutcome {
        self.stale_snapshot.store(true, Ordering::Relaxed);
        ScrapeOutcome::locked(self.catalog_written.load(Ordering::Relaxed))
    }

    fn record_queue_transfer(&mut self, transfer: TransferredScrapeQueue) {
        self.queue_settlement.apply_transfer(transfer);
    }

    fn preserved_outcome(&mut self, changed: bool) -> ScrapeOutcome {
        self.preserved_field_lock =
            !self.observed_identity.is_locked && !self.observed_identity.locked_fields.is_empty();
        ScrapeOutcome::locked(changed)
    }

    pub(super) async fn verify_sidecar_export_snapshot(&self) -> anyhow::Result<bool> {
        let version_id = self.observed_identity.version_id;
        if !emby_db::repo::scrape_tracking::verify_observed_scrape_identity(
            self.pool,
            &self.observed_identity,
        )
        .await?
        {
            return Ok(false);
        }
        let paths = emby_db::repo::items::version_paths_by_ids(self.pool, &[version_id]).await?;
        let Some(live_path) = paths.get(&version_id) else {
            return Ok(false);
        };
        Ok(live_path.as_deref() == self.expected_version_path)
    }
}

pub struct ScrapeRequest<'a> {
    pub item_id: i64,
    pub name: &'a str,
    pub year: Option<i32>,
    pub item_type: &'a str,
    pub sources: &'a [ScrapeSource<'a>],
    pub media_path: Option<&'a Path>,
    pub nfo_path: Option<&'a Path>,
    pub image_paths: &'a [PathBuf],
    pub language: &'a str,
    pub proxy_url: Option<&'a str>,
    pub options: &'a ScrapeOptions,
}

pub(crate) fn is_cancelled_anyhow(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<MetadataError>()
            .is_some_and(MetadataError::is_cancelled)
    })
}

fn retryable_scrape_error(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<MetadataError>()
            .is_some_and(MetadataError::is_retryable)
            || cause
                .downcast_ref::<emby_db::DbError>()
                .is_some_and(emby_db::DbError::is_retryable_db_error)
            || cause
                .downcast_ref::<emby_scanner::ScannerError>()
                .is_some_and(|err| match err {
                    emby_scanner::ScannerError::IoError(io) => {
                        MetadataError::IoError(std::io::Error::from(io.kind())).is_retryable()
                    }
                    emby_scanner::ScannerError::ValidationError(_) => false,
                })
    })
}

/// Immutable admission data. The live queue and observed identity belong to
/// the session from its construction through the last settlement await.
pub(crate) struct ScrapeAdmission<'a> {
    pub(crate) queue: QueueSettlement,
    pub(crate) observed_version_path: Option<&'a str>,
    pub(crate) cancel: Option<&'a tokio::sync::watch::Receiver<bool>>,
    pub(crate) shutdown: Option<&'a tokio::sync::watch::Receiver<bool>>,
    pub(crate) catalog_written: std::sync::Arc<AtomicBool>,
}

pub(crate) struct TrackedScrapeReport {
    pub(crate) result: anyhow::Result<ScrapeOutcome>,
    pub(crate) surviving_version_id: i64,
    pub(crate) queue_settled: bool,
}

/// Scrape one version, recording the result against the surviving version.
pub async fn scrape_item_full(
    pool: &PgPool,
    cache_dir: &Path,
    artwork: &dyn crate::artwork::ArtworkPort,
    request: ScrapeRequest<'_>,
) -> anyhow::Result<ScrapeOutcome> {
    let queue = if request.options.local_sidecar_only {
        QueueSettlement::Manual(None)
    } else {
        QueueSettlement::Manual(
            queue_row_snapshot(pool, request.item_id)
                .await?
                .filter(crate::execution::metadata_only),
        )
    };
    scrape_tracked(
        pool,
        cache_dir,
        artwork,
        request,
        None,
        ScrapeAdmission {
            queue,
            observed_version_path: None,
            cancel: None,
            shutdown: None,
            catalog_written: Default::default(),
        },
    )
    .await
    .result
}

enum AdmittedScrapeTarget {
    Missing,
    SkippedLocked,
    Ready {
        row: Box<MediaItemRow>,
        retrying: bool,
        pending_confirmation: bool,
        observed_identity: Box<ObservedScrapeIdentity>,
    },
}

async fn load_admitted_scrape_target(
    pool: &PgPool,
    item_id: i64,
    initial_entity_id: i64,
    initial_is_locked: bool,
    admission: &ScrapeAdmission<'_>,
) -> anyhow::Result<AdmittedScrapeTarget> {
    let Some(current_row) = emby_db::repo::items::get_by_id(pool, item_id).await? else {
        return Ok(AdmittedScrapeTarget::Missing);
    };
    let Some(current_target) = scrape_target(pool, item_id).await? else {
        return Ok(AdmittedScrapeTarget::Missing);
    };
    if current_row.entity_id != initial_entity_id
        || current_target.entity_id != current_row.entity_id
        || current_target.is_locked != current_row.is_locked()
        || (initial_is_locked && !current_row.is_locked())
        || (matches!(admission.queue, QueueSettlement::Queued(_))
            && current_row.path.as_deref() != admission.observed_version_path)
    {
        return Ok(AdmittedScrapeTarget::SkippedLocked);
    }
    let retrying = current_target.scrape_status.as_deref() == Some("failed");
    let pending_confirmation =
        current_target.scrape_status.as_deref() == Some("needs_confirmation");
    let observed_identity =
        ObservedScrapeIdentity::from_row(&current_row)?.with_scrape_target(current_target);
    Ok(AdmittedScrapeTarget::Ready {
        row: Box::new(current_row),
        retrying,
        pending_confirmation,
        observed_identity: Box::new(observed_identity),
    })
}

pub(crate) async fn scrape_tracked(
    pool: &PgPool,
    cache_dir: &Path,
    artwork: &dyn crate::artwork::ArtworkPort,
    request: ScrapeRequest<'_>,
    actor_enrichment: Option<&ActorEnrichmentRuntime>,
    admission: ScrapeAdmission<'_>,
) -> TrackedScrapeReport {
    let item_id = request.item_id;
    let initial = match scrape_target(pool, item_id).await {
        Ok(Some(initial)) => initial,
        Ok(None) => {
            return TrackedScrapeReport {
                result: Ok(ScrapeOutcome::NoMatch),
                surviving_version_id: item_id,
                queue_settled: false,
            };
        }
        Err(error) => {
            return TrackedScrapeReport {
                result: Err(error.into()),
                surviving_version_id: item_id,
                queue_settled: false,
            };
        }
    };
    // Reload under the entity single-flight guard before any local or remote
    // work. A missing row or a failed read cannot authorize settlement.
    let _entity_guard = GLOBAL_SCRAPE_SINGLE_FLIGHT
        .lock(&format!("entity:{}", initial.entity_id))
        .await;
    let (current_row, retrying, pending_confirmation, observed_identity) =
        match load_admitted_scrape_target(
            pool,
            item_id,
            initial.entity_id,
            initial.is_locked,
            &admission,
        )
        .await
        {
            Ok(AdmittedScrapeTarget::Ready {
                row,
                retrying,
                pending_confirmation,
                observed_identity,
            }) => (*row, retrying, pending_confirmation, *observed_identity),
            Ok(AdmittedScrapeTarget::Missing) => {
                return TrackedScrapeReport {
                    result: Ok(ScrapeOutcome::NoMatch),
                    surviving_version_id: item_id,
                    queue_settled: false,
                };
            }
            Ok(AdmittedScrapeTarget::SkippedLocked) => {
                return TrackedScrapeReport {
                    result: Ok(ScrapeOutcome::SkippedLocked),
                    surviving_version_id: item_id,
                    queue_settled: false,
                };
            }
            Err(error) => {
                return TrackedScrapeReport {
                    result: Err(error),
                    surviving_version_id: item_id,
                    queue_settled: false,
                };
            }
        };
    let mut session = ScrapeSession {
        pool,
        item_id,
        row: &current_row,
        name: request.name,
        item_type: request.item_type,
        media_type: match request.item_type {
            "Series" => MediaType::Series,
            "Season" => MediaType::Season,
            "Episode" => MediaType::Episode,
            _ => MediaType::Movie,
        },
        media_path: request.media_path,
        expected_version_path: if matches!(admission.queue, QueueSettlement::Queued(_)) {
            admission.observed_version_path
        } else {
            current_row.path.as_deref()
        },
        local_image_paths: request.image_paths,
        cache_dir,
        artwork,
        lang: request.language,
        proxy_url: request.proxy_url,
        options: request.options,
        shutdown_rx: admission.shutdown,
        cancel_rx: request
            .sources
            .iter()
            .find_map(|source| source.provider.cancel_rx()),
        local_cancel_rx: admission.cancel.or_else(|| {
            request
                .sources
                .iter()
                .find_map(|source| source.provider.cancel_rx())
        }),
        actor_enrichment,
        collection_provider: request
            .sources
            .iter()
            .find_map(|source| source.provider.tmdb_collection_provider()),
        has_image_providers: false,
        tvdb_available: false,
        allow_dedup_reuse: false,
        retrying,
        catalog_written: admission.catalog_written,
        stale_snapshot: AtomicBool::new(false),
        observed_identity,
        preserved_field_lock: false,
        queue_settlement: admission.queue,
        provider_guard: None,
        library_roots: tokio::sync::OnceCell::new(),
    };
    let result = if current_row.is_locked() || pending_confirmation {
        Ok(ScrapeOutcome::SkippedLocked)
    } else {
        scrape_version(&mut session, request).await
    };
    session.settle(result).await
}

fn settlement_result<'a>(
    result: &anyhow::Result<ScrapeOutcome>,
    preserved_field_lock: bool,
    message: &'a str,
) -> Option<ScrapeResult<'a>> {
    Some(match result {
        Ok(ScrapeOutcome::Updated { .. } | ScrapeOutcome::ReusedExisting) => ScrapeResult::Ok,
        Ok(ScrapeOutcome::NoMatch) => ScrapeResult::NoMatch,
        Ok(ScrapeOutcome::SkippedLocked | ScrapeOutcome::LockedAfterChange) => {
            if preserved_field_lock {
                ScrapeResult::FieldLocked
            } else {
                ScrapeResult::Locked
            }
        }
        Err(error) if is_cancelled_anyhow(error) => return None,
        Err(error) if error.is::<AmbiguousMatch>() => ScrapeResult::NeedsConfirmation(message),
        Err(error) if retryable_scrape_error(error) => ScrapeResult::RetryableFailure(message),
        Err(_) => ScrapeResult::PermanentFailure(message),
    })
}

impl ScrapeSession<'_> {
    async fn settle(&self, result: anyhow::Result<ScrapeOutcome>) -> TrackedScrapeReport {
        let version_id = self.observed_identity.version_id;
        if self.options.local_sidecar_only || self.stale_snapshot.load(Ordering::Relaxed) {
            return TrackedScrapeReport {
                result,
                surviving_version_id: version_id,
                queue_settled: false,
            };
        }
        let message = result
            .as_ref()
            .err()
            .map(|error| format!("{error:#}"))
            .unwrap_or_default();
        let Some(status) = settlement_result(&result, self.preserved_field_lock, &message) else {
            return TrackedScrapeReport {
                result,
                surviving_version_id: version_id,
                queue_settled: false,
            };
        };
        if result.as_ref().is_ok_and(ScrapeOutcome::catalog_changed) {
            self.catalog_written.store(true, Ordering::Relaxed);
        }
        let settled = match settle_scrape_attempt(
            self.pool,
            version_id,
            status,
            Some(&self.observed_identity),
            &self.queue_settlement,
        )
        .await
        {
            Ok(settled) => settled,
            Err(error) => {
                return TrackedScrapeReport {
                    result: Err(error.into()),
                    surviving_version_id: version_id,
                    queue_settled: false,
                };
            }
        };
        let queue_settled = settled == SettlementOutcome::Settled && result.is_ok();
        if settled == SettlementOutcome::SkippedStaleOrSuperseded
            && !self.catalog_written.load(Ordering::Relaxed)
            && matches!(result, Ok(ScrapeOutcome::NoMatch) | Err(_))
        {
            info!(
                item_id = version_id,
                "Skipping stale or superseded scrape settlement"
            );
            return TrackedScrapeReport {
                result: Ok(ScrapeOutcome::SkippedLocked),
                surviving_version_id: version_id,
                queue_settled: false,
            };
        }
        TrackedScrapeReport {
            result,
            surviving_version_id: version_id,
            queue_settled,
        }
    }
}

fn drop_conflicting_locked_nfo(
    all_results: &mut Vec<(u32, MetadataResult)>,
    current_row: &MediaItemRow,
    provider_ids_locked: bool,
) {
    // Normalize the actual priority-zero result as well as lookup evidence.
    // Otherwise it would win the final merge over a verified season key.
    if let Some((_, nfo)) = all_results.first_mut() {
        discard_shared_season_subject(
            &current_row.r#type,
            &current_row.provider_ids,
            &mut nfo.provider_ids,
        );
    }
    if provider_ids_locked
        && all_results.first().is_some_and(|(_, nfo)| {
            has_conflicting_provider_id(&current_row.provider_ids, &nfo.provider_ids)
        })
    {
        warn!(
            item_id = %current_row.id,
            entity_id = %current_row.entity_id,
            "Ignoring local NFO with conflicting provider IDs because ProviderIds is locked in DB"
        );
        all_results.remove(0);
    }
}

async fn scrape_version(
    session: &mut ScrapeSession<'_>,
    request: ScrapeRequest<'_>,
) -> anyhow::Result<ScrapeOutcome> {
    let ScrapeRequest {
        year,
        item_type,
        sources: providers,
        media_path,
        nfo_path,
        options,
        ..
    } = request;
    let current_row = session.row;
    let media_type = session.media_type;
    let retrying = session.retrying;
    // A failed attempt may have committed the catalog but not its sidecars.
    // Reusing that same row would incorrectly acknowledge the unfinished work.
    let allow_dedup_reuse = options.reuse_existing_canonical
        && !retrying
        && !options.replace_metadata
        && !options.replace_images
        && options.replace_local_image_paths.is_empty()
        && !options.force_title_search
        && !options.fill_missing_only;

    // ── Step 1: 读取 NFO（priority=0，最高优先级）与路径 Provider ID 标记 ──
    let local_nfo = LocalNfo::prepare(media_path, nfo_path, item_type, options).await?;
    let mut all_results: Vec<_> = local_nfo.metadata.into_iter().map(|nfo| (0, nfo)).collect();

    let current_has_locked_fields = current_row
        .locked_fields
        .as_array()
        .is_some_and(|fields| !fields.is_empty());
    let provider_ids_locked = row_has_locked_field(current_row, "ProviderIds");
    drop_conflicting_locked_nfo(&mut all_results, current_row, provider_ids_locked);

    let local = all_results.first().map(|(_, nfo)| nfo);
    let lock_data = local.is_some_and(|nfo| nfo.lock_data);
    let allow_dedup_reuse = allow_dedup_reuse
        && !lock_data
        && local.is_none_or(|nfo| nfo.locked_fields.is_empty())
        && !current_has_locked_fields;

    let ordered_providers = ordered_metadata_sources(providers, options, lock_data);
    let image_providers = ordered_images(providers, options);
    let has_image_providers = !image_providers.is_empty();
    let tvdb_available = ordered_providers
        .iter()
        .any(|src| src.name == "TheTvDb" && src.provider.supports(media_type));

    session.has_image_providers = has_image_providers;
    session.tvdb_available = tvdb_available;
    session.allow_dedup_reuse = allow_dedup_reuse;
    let mut identity = IdentityResolution::new_with_lock(
        &current_row.provider_ids,
        all_results.first().map(|(_, result)| result),
        media_path,
        item_type,
        options,
        provider_ids_locked,
    );
    if let Some(outcome) = session.reuse_local(&identity).await? {
        return Ok(outcome);
    }
    if !lock_data
        && let Some(outcome) = session
            .resolve_providers(
                &ordered_providers,
                year,
                &mut identity,
                &mut all_results,
                &image_providers,
            )
            .await?
    {
        return Ok(outcome);
    }

    // ── Step 3: 合并所有结果 ──────────────────────────────────────────
    let mut merged = merge(all_results);
    // A local title without an ID is not evidence for replacing a binding.
    if options.force_title_search && !identity.is_anchored() {
        return Ok(ScrapeOutcome::NoMatch);
    }
    // A path tag can guide lookup, but only a verified provider or local
    // metadata may persist it. Preserve aliases from the accepted DB identity.
    if provider_ids_locked {
        merged.provider_ids = provider_ids_json_to_map(&current_row.provider_ids);
    } else if !identity.replace_stored {
        let stored = provider_ids_json_to_map(&current_row.provider_ids);
        merge_provider_ids(&mut merged.provider_ids, &stored);
    }

    persist_scrape(
        session,
        &merged,
        identity.replaces_bindings(),
        &ordered_providers,
        &image_providers,
        local_nfo.write_path.as_deref(),
    )
    .await
}

enum BoundScrapeTarget {
    Ready(Box<MediaItemRow>),
    Finished(ScrapeOutcome),
}

async fn bind_and_load_target(
    session: &mut ScrapeSession<'_>,
    merged: &MetadataResult,
    replace_provider_ids: bool,
) -> anyhow::Result<BoundScrapeTarget> {
    let pool = session.pool;
    let name = session.name;
    let provider_ids_json = serde_json::to_value(&merged.provider_ids)?;
    let prev_provider_ids = session.observed_identity.normalized_provider_ids.clone();
    let Some(bind_outcome) = MediaItemUpdate {
        provider_ids: Some(provider_ids_json),
        replace_provider_ids,
        ..Default::default()
    }
    .bind_scraped_if_unchanged(
        pool,
        &session.observed_identity,
        session.options.force_title_search,
    )
    .await?
    else {
        info!(
            item_id = %session.item_id,
            entity_id = %session.observed_identity.entity_id,
            name = %name,
            "Aborting stale scrape bind because entity identity, hierarchy, or locks changed concurrently during remote lookup"
        );
        return Ok(BoundScrapeTarget::Finished(session.stale_outcome()));
    };
    session.record_queue_transfer(bind_outcome.transferred_queue);
    let binding = bind_outcome.write;
    let item_id = binding.version_id;
    session.item_id = item_id;
    let binding_changed = binding.entity_id != session.row.entity_id
        || item_id != session.row.id
        || bind_outcome.post_bind_snapshot.normalized_provider_ids != prev_provider_ids;
    session.observed_identity = bind_outcome.post_bind_snapshot;
    let rebound = binding.entity_id != session.row.entity_id || item_id != session.row.id;
    if binding.preserved_locked_target {
        return Ok(BoundScrapeTarget::Finished(
            session.preserved_outcome(rebound),
        ));
    }
    if binding_changed {
        session.catalog_written.store(true, Ordering::Relaxed);
    }
    let Some(existing_row) = emby_db::repo::items::get_by_id(pool, item_id).await? else {
        info!(
            item_id = %item_id,
            entity_id = %session.observed_identity.entity_id,
            name = %name,
            "Media version disappeared after scrape bind; aborting stale metadata write"
        );
        return Ok(BoundScrapeTarget::Finished(session.stale_outcome()));
    };
    if !session.observed_identity.matches_media_row(&existing_row)?
        || session.path_drifted(&existing_row)
    {
        info!(
            item_id = %item_id,
            entity_id = %session.observed_identity.entity_id,
            name = %name,
            "Entity identity, path, hierarchy, or locks changed between scrape bind and reread; aborting stale artwork and metadata write"
        );
        return Ok(BoundScrapeTarget::Finished(session.stale_outcome()));
    }
    if existing_row.provider_ids != session.row.provider_ids {
        session.catalog_written.store(true, Ordering::Relaxed);
    }
    // Re-check `is_locked` AFTER binding to the canonical entity: a newly
    // discovered second version can bind onto an already-locked work.
    if existing_row.is_locked() {
        info!(
            item_id = %item_id,
            entity_id = %existing_row.entity_id,
            name = %name,
            "Canonical entity has LockData enabled; keeping version binding without overwriting locked metadata or artwork"
        );
        return Ok(BoundScrapeTarget::Finished(ScrapeOutcome::locked(
            session.catalog_written.load(Ordering::Relaxed),
        )));
    }
    Ok(BoundScrapeTarget::Ready(Box::new(existing_row)))
}

async fn persist_scrape(
    session: &mut ScrapeSession<'_>,
    merged: &MetadataResult,
    replace_provider_ids: bool,
    ordered_providers: &[&ScrapeSource<'_>],
    image_providers: &[&ScrapeSource<'_>],
    nfo_write_path: Option<&Path>,
) -> anyhow::Result<ScrapeOutcome> {
    let pool = session.pool;
    let name = session.name;
    let item_type = session.item_type;
    let image_lang = session
        .options
        .preferred_image_language
        .as_deref()
        .unwrap_or(session.lang);

    // Bind the file version to its canonical work before importing artwork.
    // This makes two parallel version scrapes share one entity, normalized
    // identity mapping, image records, and cache filename prefix.
    let existing_row = match bind_and_load_target(session, merged, replace_provider_ids).await? {
        BoundScrapeTarget::Ready(row) => *row,
        BoundScrapeTarget::Finished(outcome) => return Ok(outcome),
    };
    let item_id = existing_row.id;
    let artwork =
        refresh_artwork(session, &existing_row, image_providers, image_lang, merged).await?;
    if session.stale_snapshot.load(Ordering::Relaxed) {
        info!(
            item_id = %item_id,
            entity_id = %existing_row.entity_id,
            name = %name,
            "Parent hierarchy changed during artwork refresh; discarding stale metadata patch without settling queue"
        );
        return Ok(session.stale_outcome());
    }
    let dispatch = artwork.dispatch;
    let update = metadata_update(session, &existing_row, merged);
    // The artwork fetch may have overlapped a user's manual re-identification,
    // reset, hierarchy edit, or field-lock edit. Abort cleanly without settling
    // the scrape queue if the authoritative post-bind snapshot drifted.
    let Some(apply_outcome) = update
        .apply_scraped_if_unchanged(pool, &session.observed_identity)
        .await?
    else {
        info!(
            item_id = %item_id,
            entity_id = %existing_row.entity_id,
            name = %name,
            "Entity identity, hierarchy, or field locks changed during artwork refresh; discarding stale metadata patch without settling queue"
        );
        return Ok(session.stale_outcome());
    };
    session.record_queue_transfer(apply_outcome.transferred_queue);
    let write = apply_outcome.write;
    let metadata_item_id = write.version_id;
    session.item_id = metadata_item_id;
    session.observed_identity = apply_outcome.post_bind_snapshot;
    if write.preserved_locked_target {
        let changed = session.catalog_written.load(Ordering::Relaxed)
            || write.entity_id != existing_row.entity_id
            || metadata_item_id != item_id;
        return Ok(session.preserved_outcome(changed));
    }
    // Metadata is durable even if the episode catalog provider cancels next.
    session.catalog_written.store(true, Ordering::Relaxed);
    refresh_related_metadata(session, write, ordered_providers, merged, &update).await?;
    // ── Step 6: 写入 NFO（SaveLocalMetadata；FillMissing 追更模式不覆盖用户 NFO）──
    if !merged.lock_data
        && let Some(path) = nfo_write_path
    {
        // Re-verify the post-apply entity snapshot (`entity_date_modified`,
        // bindings, locks, hierarchy) and version path while holding the
        // canonical sidecar path lock so concurrent UI edits during related
        // metadata refresh can never be overwritten by an outdated NFO.
        match export_local_nfo_with_verifier(
            path,
            || build_effective_nfo_data(&existing_row, merged, &update, item_type),
            || session.verify_sidecar_export_snapshot(),
        )
        .await?
        {
            Ok(VerifiedNfoExportOutcome::Written) => {}
            Ok(VerifiedNfoExportOutcome::SkippedStaleSnapshot) => {
                info!(
                    item_id = metadata_item_id,
                    entity_id = session.observed_identity.entity_id,
                    path = %path.display(),
                    "Skipping local NFO export because entity snapshot or version path changed concurrently"
                );
            }
            Err(error) => {
                // The catalog and artwork have committed. An export failure must
                // not schedule provider lookup and persistence all over again.
                warn!(
                    item_id = metadata_item_id,
                    path = %path.display(),
                    error = %sanitize_scrape_error(&error.to_string()),
                    "Metadata committed but local NFO export failed"
                );
            }
        }
    }
    info!("Scraped '{}' successfully", name);

    finish_collection(
        session,
        existing_row.library_id,
        image_lang,
        update,
        dispatch,
    )
    .await
}

async fn refresh_related_metadata(
    session: &ScrapeSession<'_>,
    write: MigrationWrite,
    ordered_providers: &[&ScrapeSource<'_>],
    merged: &MetadataResult,
    update: &MediaItemUpdate,
) -> anyhow::Result<()> {
    let pool = session.pool;
    let name = session.name;
    let item_type = session.item_type;
    let lang = session.lang;
    if update.people.is_some()
        && let Some(actor_enrichment) = session.actor_enrichment
    {
        enqueue_person_enrichment(
            actor_enrichment,
            pool,
            write.version_id,
            merged,
            ordered_providers,
            session.cache_dir,
            lang,
            session.proxy_url,
        )
        .await;
    }
    if item_type == "Series"
        && !merged.lock_data
        && let Err(error) =
            persist_series_episode_catalog(pool, write.entity_id, ordered_providers, merged, lang)
                .await
    {
        if is_cancelled_anyhow(&error) {
            return Err(error);
        }
        warn!("Failed to refresh remote episode catalogue for '{name}': {error}");
    }
    Ok(())
}

fn resolve_sort_name(
    existing_row: &MediaItemRow,
    merged: &MetadataResult,
    resolved_name: Option<&str>,
    locked: &[String],
    fill_missing_only: bool,
) -> Option<String> {
    if field_locked(locked, "SortName")
        || (field_locked(&merged.locked_fields, "SortName") && merged.sort_title.is_none())
    {
        return None;
    }
    if fill_missing_only {
        let missing = existing_row
            .sort_name
            .as_deref()
            .is_none_or(|text| text.trim().is_empty());
        if !missing {
            return None;
        }
    }
    merged
        .sort_title
        .clone()
        .or_else(|| resolved_name.map(str::to_lowercase))
}

fn resolve_collection_fields(
    existing_row: &MediaItemRow,
    merged: &MetadataResult,
    locked: &[String],
    fill_missing_only: bool,
) -> (Option<String>, Option<String>) {
    if field_locked(locked, "Collection") {
        return (None, None);
    }
    let existing_id_missing = existing_row
        .tmdb_collection_id
        .as_deref()
        .is_none_or(|v| v.trim().is_empty());
    let existing_name_missing = existing_row
        .tmdb_collection_name
        .as_deref()
        .is_none_or(|v| v.trim().is_empty());
    let incoming_id = merged
        .collection_id
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty());
    let can_fill_name = existing_name_missing
        && (existing_id_missing
            || incoming_id
                .is_some_and(|id| existing_row.tmdb_collection_id.as_deref() == Some(id)));
    let id = incoming_id
        .filter(|_| !fill_missing_only || existing_id_missing)
        .map(str::to_string);
    let name = merged
        .collection_name
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .filter(|_| !fill_missing_only || can_fill_name)
        .map(str::to_string);
    (id, name)
}

fn metadata_update(
    session: &ScrapeSession<'_>,
    existing_row: &MediaItemRow,
    merged: &MetadataResult,
) -> MediaItemUpdate {
    let media_type = session.media_type;
    let item_type = session.item_type;
    let options = session.options;
    // ── Step 5: 构建数据库更新 ────────────────────────────────────────
    let external_urls = build_external_urls(merged, media_type);

    let people = people_json(merged);
    let genres_val = serde_json::to_value(&merged.genres).unwrap_or(serde_json::json!([]));
    let studios_val = serde_json::to_value(&merged.studios).unwrap_or(serde_json::json!([]));
    let tags_val = serde_json::to_value(&merged.tags).unwrap_or(serde_json::json!([]));

    let premiere_date = parse_metadata_date(merged.premiere_date.as_deref());
    let end_date = parse_metadata_date(merged.end_date.as_deref());
    let run_time_ticks = merged
        .runtime_minutes
        .filter(|minutes| *minutes > 0)
        .map(|minutes| minutes as i64 * 60 * 10_000_000);
    let locked: Vec<_> = existing_row
        .locked_fields
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();
    let is_locked = |field: &str| field_locked(&locked, field);
    let extra_data = metadata_extra_data(
        merged,
        &locked,
        &existing_row.extra_data,
        options.fill_missing_only,
    );
    let can_update = |missing: bool| !options.fill_missing_only || missing;
    let existing_json_array_empty =
        |value: &serde_json::Value| value.as_array().is_none_or(Vec::is_empty);

    let replace_title = !options.fill_missing_only
        || is_placeholder_episode_title(&existing_row.name)
        || (options.refresh_non_chinese_title
            && !emby_core::chinese::contains_hanzi(&existing_row.name)
            && merged
                .title
                .as_deref()
                .is_some_and(emby_core::chinese::contains_hanzi));
    let resolved_name = merged
        .title
        .clone()
        .filter(|_| replace_title && !is_locked("Name"));

    let resolved_sort_name = resolve_sort_name(
        existing_row,
        merged,
        resolved_name.as_deref(),
        &locked,
        options.fill_missing_only,
    );

    let resolved_run_time_ticks = if is_locked("Runtime") || existing_row.run_time_ticks.is_some() {
        None
    } else {
        run_time_ticks
    };

    let choose_text = |field: &str, existing: &Option<String>, incoming: &Option<String>| {
        let missing = existing
            .as_deref()
            .is_none_or(|text| text.trim().is_empty());
        if !is_locked(field) && can_update(missing) {
            incoming.clone()
        } else {
            None
        }
    };
    let choose_array = |field: &str, existing: &serde_json::Value, incoming: serde_json::Value| {
        if is_locked(field) {
            return None;
        }
        let incoming_empty = incoming.as_array().is_none_or(Vec::is_empty);
        let existing_empty = existing_json_array_empty(existing);
        if incoming_empty && (merged.lock_data || field_locked(&merged.locked_fields, field)) {
            return None;
        }
        if options.fill_missing_only {
            return (existing_empty && !incoming_empty).then_some(incoming);
        }
        if !options.replace_metadata && !existing_empty && incoming_empty {
            return None;
        }
        Some(incoming)
    };

    let resolved_people = choose_array("Cast", &existing_row.people, people);
    let resolved_genres = choose_array("Genres", &existing_row.genres, genres_val);
    let resolved_studios = choose_array("Studios", &existing_row.studios, studios_val);
    let resolved_tags = choose_array("Tags", &existing_row.tags, tags_val);
    let resolved_external_urls =
        choose_array("ExternalUrls", &existing_row.external_urls, external_urls);
    let (tmdb_collection_id, tmdb_collection_name) =
        resolve_collection_fields(existing_row, merged, &locked, options.fill_missing_only);

    let index_number = match item_type {
        "Season" => merged.season_number,
        "Episode" => merged.episode_number,
        _ => None,
    };
    MediaItemUpdate {
        is_locked: merged.lock_data.then_some(true),
        locked_fields: merged_lock_fields(&locked, &merged.locked_fields),
        name: resolved_name,
        original_title: choose_text(
            "OriginalTitle",
            &existing_row.original_title,
            &merged.original_title,
        ),
        sort_name: resolved_sort_name,
        overview: choose_text("Overview", &existing_row.overview, &merged.overview),
        tagline: choose_text("Tagline", &existing_row.tagline, &merged.tagline),
        production_year: merged.year.filter(|_| {
            !is_locked("ProductionYear") && can_update(existing_row.production_year.is_none())
        }),
        community_rating: merged.community_rating.filter(|_| {
            !is_locked("CommunityRating") && can_update(existing_row.community_rating.is_none())
        }),
        official_rating: choose_text(
            "OfficialRating",
            &existing_row.official_rating,
            &merged.official_rating,
        ),
        premiere_date: premiere_date.filter(|_| {
            !is_locked("PremiereDate") && can_update(existing_row.premiere_date.is_none())
        }),
        end_date: end_date
            .filter(|_| !is_locked("EndDate") && can_update(existing_row.end_date.is_none())),
        run_time_ticks: resolved_run_time_ticks,
        index_number: index_number.filter(|_| {
            !is_locked("IndexNumber") && can_update(existing_row.index_number.is_none())
        }),
        parent_index_number: merged.season_number.filter(|_| {
            item_type == "Episode"
                && !is_locked("ParentIndexNumber")
                && can_update(existing_row.parent_index_number.is_none())
        }),
        people: resolved_people,
        genres: resolved_genres,
        studios: resolved_studios,
        tags: resolved_tags,
        external_urls: resolved_external_urls,
        extra_data,
        tmdb_collection_id,
        tmdb_collection_name,
        ..Default::default()
    }
}

async fn persist_series_episode_catalog(
    pool: &PgPool,
    series_entity_id: i64,
    sources: &[&ScrapeSource<'_>],
    merged: &MetadataResult,
    language: &str,
) -> anyhow::Result<()> {
    for source in sources {
        let Some(provider_id_key) = metadata_provider_key(source.name) else {
            continue;
        };
        let Some(external_id) = merged
            .provider_ids
            .get(provider_id_key)
            .filter(|id| !id.trim().is_empty())
        else {
            continue;
        };

        let catalog = source
            .provider
            .get_episode_catalog(external_id, Some(language))
            .await
            .and_then(catalog_for_replacement);
        match catalog {
            Ok(entries) => {
                publish_scraped_catalog(
                    pool,
                    series_entity_id,
                    source.name,
                    provider_id_key,
                    external_id,
                    &entries,
                )
                .await?;
                info!(
                    "Stored {} remote episode catalogue entries for series {} from {}",
                    entries.len(),
                    series_entity_id,
                    source.name
                );
                return Ok(());
            }
            Err(error) if error.is_cancelled() => return Err(error.into()),
            Err(error) => warn!(
                "{} episode catalogue lookup failed for series {} (id={}): {error}",
                source.name, series_entity_id, external_id
            ),
        }
    }
    Ok(())
}

// The database deletes the old catalogue before inserting the replacement.
// Reject the entire batch if any coordinate is invalid or ambiguous.
fn catalog_for_replacement(
    entries: Vec<EpisodeCatalogEntry>,
) -> ProviderResult<Vec<RemoteEpisodeCatalogEntry>> {
    let mut coordinates = HashSet::with_capacity(entries.len());
    for entry in &entries {
        let key = (entry.season_number, entry.episode_number);
        if key.0 < 0 || key.1 <= 0 || !coordinates.insert(key) {
            return Err(MetadataError::BadGateway(format!(
                "Invalid or duplicate episode coordinate {key:?}"
            )));
        }
    }
    Ok(entries
        .into_iter()
        .map(remote_episode_catalog_entry)
        .collect())
}

fn remote_episode_catalog_entry(entry: EpisodeCatalogEntry) -> RemoteEpisodeCatalogEntry {
    RemoteEpisodeCatalogEntry {
        season_number: entry.season_number,
        episode_number: entry.episode_number,
        name: entry.name,
        overview: entry.overview,
        premiere_date: parse_metadata_date(entry.premiere_date.as_deref()),
        production_year: entry.production_year,
    }
}

fn parse_metadata_date(value: Option<&str>) -> Option<chrono::DateTime<chrono::Utc>> {
    value
        .and_then(|d| chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").ok())
        .map(|d| d.and_time(chrono::NaiveTime::MIN).and_utc())
}

fn normalize_series_status(status: &str) -> String {
    match status.trim().to_ascii_lowercase().as_str() {
        "returning series" | "continuing" | "in production" | "planned" => "Continuing".into(),
        "ended" | "canceled" | "cancelled" => "Ended".into(),
        "" => String::new(),
        _ => status.trim().to_string(),
    }
}

fn extra_data_string_missing(existing: &serde_json::Value, key: &str) -> bool {
    existing
        .as_object()
        .and_then(|obj| obj.get(key))
        .and_then(serde_json::Value::as_str)
        .is_none_or(|value| value.trim().is_empty())
}

fn extra_data_array_missing(existing: &serde_json::Value, key: &str) -> bool {
    existing
        .as_object()
        .and_then(|obj| obj.get(key))
        .and_then(serde_json::Value::as_array)
        .is_none_or(|arr| {
            arr.iter()
                .all(|value| value.as_str().is_none_or(|s| s.trim().is_empty()))
        })
}

fn metadata_extra_data(
    meta: &MetadataResult,
    locked: &[String],
    existing_extra_data: &serde_json::Value,
    fill_missing_only: bool,
) -> Option<serde_json::Value> {
    let mut object = serde_json::Map::new();
    let can_fill_status =
        !fill_missing_only || extra_data_string_missing(existing_extra_data, "Status");
    if !field_locked(locked, "Status")
        && can_fill_status
        && let Some(status) = meta
            .status
            .as_deref()
            .map(normalize_series_status)
            .filter(|status| !status.is_empty())
    {
        object.insert("Status".into(), serde_json::Value::String(status));
    }
    let can_fill_locations =
        !fill_missing_only || extra_data_array_missing(existing_extra_data, "ProductionLocations");
    if !field_locked(locked, "ProductionLocations")
        && can_fill_locations
        && !meta.production_locations.is_empty()
    {
        object.insert(
            "ProductionLocations".into(),
            serde_json::json!(meta.production_locations),
        );
    }
    (!object.is_empty()).then_some(serde_json::Value::Object(object))
}

fn provider_id<'a>(provider_ids: &'a HashMap<String, String>, name: &str) -> Option<&'a str> {
    provider_ids
        .iter()
        .find(|(key, value)| key.eq_ignore_ascii_case(name) && !value.trim().is_empty())
        .map(|(_, value)| value.as_str())
}

fn push_external_url(urls: &mut Vec<serde_json::Value>, name: &str, url: String) {
    urls.push(serde_json::json!({
        "Name": name,
        "Url": url,
    }));
}

fn tmdb_external_url(
    meta: &MetadataResult,
    media_type: MediaType,
    tmdb_id: &str,
) -> Option<String> {
    match media_type {
        MediaType::Movie => Some(format!("https://www.themoviedb.org/movie/{tmdb_id}")),
        MediaType::Series => Some(format!("https://www.themoviedb.org/tv/{tmdb_id}")),
        MediaType::Season => provider_id(&meta.provider_ids, "TmdbSeries").map(|series_id| {
            let season = meta.season_number.unwrap_or(0);
            format!("https://www.themoviedb.org/tv/{series_id}/season/{season}")
        }),
        MediaType::Episode => provider_id(&meta.provider_ids, "TmdbSeries").map(|series_id| {
            let season = meta.season_number.unwrap_or(0);
            let episode = meta.episode_number.unwrap_or(0);
            format!("https://www.themoviedb.org/tv/{series_id}/season/{season}/episode/{episode}")
        }),
        MediaType::Person => None,
    }
}

fn build_external_urls(meta: &MetadataResult, media_type: MediaType) -> serde_json::Value {
    let mut urls = Vec::new();

    if let Some(bangumi) = match media_type {
        MediaType::Season => provider_id(&meta.provider_ids, "BangumiSeries")
            .or_else(|| provider_id(&meta.provider_ids, "Bangumi").filter(|id| !id.contains(':'))),
        _ => provider_id(&meta.provider_ids, "Bangumi"),
    } {
        let url = match media_type {
            MediaType::Episode => Some(format!("https://bgm.tv/ep/{bangumi}")),
            MediaType::Movie | MediaType::Series | MediaType::Season => {
                Some(format!("https://bgm.tv/subject/{bangumi}"))
            }
            MediaType::Person => None,
        };
        if let Some(url) = url {
            push_external_url(&mut urls, "Bangumi", url);
        }
    }
    if let Some(douban) = provider_id(&meta.provider_ids, "Douban") {
        push_external_url(
            &mut urls,
            "Douban",
            format!("https://movie.douban.com/subject/{douban}/"),
        );
    }
    if let Some(imdb) = provider_id(&meta.provider_ids, "Imdb") {
        push_external_url(
            &mut urls,
            "IMDb",
            format!("https://www.imdb.com/title/{imdb}"),
        );
    }
    if let Some(tmdb) = provider_id(&meta.provider_ids, "Tmdb")
        && let Some(url) = tmdb_external_url(meta, media_type, tmdb)
    {
        push_external_url(&mut urls, "TheMovieDb", url);
    }
    if let Some(tvdb) = provider_id(&meta.provider_ids, "Tvdb") {
        let tab = match media_type {
            MediaType::Movie => "movie",
            _ => "series",
        };
        push_external_url(
            &mut urls,
            "TheTVDB",
            format!("https://thetvdb.com/?tab={tab}&id={tvdb}"),
        );
    }
    if let Some(tmdb) = provider_id(&meta.provider_ids, "Tmdb") {
        let id_type = match media_type {
            MediaType::Movie => "movie",
            MediaType::Series | MediaType::Season | MediaType::Episode => "show",
            MediaType::Person => "person",
        };
        push_external_url(
            &mut urls,
            "Trakt",
            format!("https://trakt.tv/search/tmdb/{tmdb}?id_type={id_type}"),
        );
    }

    serde_json::Value::Array(urls)
}

fn provider_ids_json_to_map(value: &serde_json::Value) -> HashMap<String, String> {
    let Some(object) = value.as_object() else {
        return HashMap::new();
    };
    let mut ids = HashMap::new();
    for (key, value) in object {
        if let Some(id) = value.as_str() {
            insert_provider_id(&mut ids, key, id);
        }
    }
    ids
}

struct SeriesContext {
    ids: HashMap<String, String>,
    normalized_provider_ids: Vec<(String, String)>,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
}

impl TryFrom<emby_db::repo::items::SeriesHierarchy> for SeriesContext {
    type Error = emby_db::DbError;

    fn try_from(row: emby_db::repo::items::SeriesHierarchy) -> Result<Self, Self::Error> {
        let normalized_provider_ids = normalize_observed_provider_map(&row.provider_ids)?;
        Ok(Self {
            ids: provider_ids_json_to_map(&row.provider_ids),
            normalized_provider_ids,
            parent_index_number: row.parent_index_number,
            index_number: row.index_number,
        })
    }
}

/// Cache both hits and misses for one stage. Artwork starts a fresh lookup
/// after canonical version binding, which can change the parent series.
struct SeriesLookup<'a> {
    pool: &'a PgPool,
    item_id: i64,
    row: tokio::sync::OnceCell<Option<SeriesContext>>,
}

impl<'a> SeriesLookup<'a> {
    fn new(pool: &'a PgPool, item_id: i64) -> Self {
        Self {
            pool,
            item_id,
            row: tokio::sync::OnceCell::new(),
        }
    }

    async fn get(&self) -> emby_db::DbResult<Option<&SeriesContext>> {
        self.row
            .get_or_try_init(|| async {
                emby_db::repo::items::series_hierarchy(self.pool, self.item_id)
                    .await?
                    .map(SeriesContext::try_from)
                    .transpose()
            })
            .await
            .map(Option::as_ref)
    }

    fn loaded(&self) -> Option<Option<&SeriesContext>> {
        self.row.get().map(Option::as_ref)
    }

    async fn key(
        &self,
        media_type: MediaType,
        provider: &str,
    ) -> emby_db::DbResult<Option<String>> {
        let Some(row) = self.get().await? else {
            return Ok(None);
        };
        let Some(series_id) = row.ids.get(provider) else {
            return Ok(None);
        };
        Ok(match media_type {
            MediaType::Season => row
                .index_number
                .map(|season| format!("{series_id}:{season}")),
            MediaType::Episode => row
                .parent_index_number
                .zip(row.index_number)
                .map(|(season, episode)| format!("{series_id}:{season}:{episode}")),
            _ => None,
        })
    }
}
