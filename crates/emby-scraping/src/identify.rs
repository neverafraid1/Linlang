use crate::execution::{ScrapeError, ScrapeService, lock_version_scrape};
use crate::refresh::{MetadataProviderConfig, refresh_library_config};
use crate::scraper::{ScrapeOptions, ScrapeRequest, ScrapeSource, ScrapeSources, fetcher_matches};
use emby_core::concurrency::until_cancelled;
use emby_db::{
    models::MediaItemRow,
    repo::{
        items,
        scrape_tracking::{QueueRowSnapshot, TransferredScrapeQueue, queue_row_snapshot},
    },
};
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::OwnedMutexGuard;
type ScrapeResult<T> = Result<T, ScrapeError>;
pub type ManualProviderIds = std::collections::BTreeMap<&'static str, String>;

const DESCENDANT_BATCH_SIZE: usize = 500;
const MAX_SEASON_PHASE_CONCURRENCY: usize = 4;
const MAX_EPISODE_PHASE_CONCURRENCY: usize = 16;

const IDENTIFICATION_FIELDS: items::MediaItemFields = items::MediaItemFields {
    images: false,
    locked_fields: true,
    ..items::MediaItemFields::BASIC
};

// Rebinding can move all fields to another work. A locked field on the
// current work must survive even if it isn't an external ID.
fn can_reidentify(row: &MediaItemRow) -> bool {
    !row.is_locked() && matches!(&row.locked_fields, Value::Array(fields) if fields.is_empty())
}

pub struct Identification {
    row: MediaItemRow,
    owned_queue: Option<QueueRowSnapshot>,
    descendants: Vec<i64>,
    guard: OwnedMutexGuard<()>,
    lib_opts: Value,
    providers: MetadataProviderConfig,
    bangumi: bool,
    replace_images: bool,
}

impl ScrapeService {
    /// The caller holds the refresh permit before entering the per-version lock.
    /// Keep it and the version guard through publication of the selected match.
    pub async fn identify(
        &self,
        item_id: i64,
        body: &Value,
        provider_ids: ManualProviderIds,
        replace_images: bool,
    ) -> ScrapeResult<Option<Identification>> {
        let requested_item_id = item_id;
        let mut guard = lock_version_scrape(item_id).await;
        let mut row = items::get_by_id_projected(&self.db, item_id, IDENTIFICATION_FIELDS)
            .await?
            .ok_or(ScrapeError::MissingTarget)?;
        if !can_reidentify(&row) {
            return Ok(None);
        }
        let selected_is_bangumi = is_bangumi_search_result(body, &provider_ids);
        let provider_ids = if body
            .get("SearchResultType")
            .or_else(|| body.get("searchResultType"))
            .and_then(Value::as_str)
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("Series"))
        {
            series_search_ids_for_child(&row, &provider_ids)?
        } else {
            json!(provider_ids)
        };

        let (lib_opts, mut providers) = refresh_library_config(self, row.library_id).await?;
        providers.providers = providers.providers.with_task_scoped_refresh();
        // Identify can supersede a deferred metadata-only attempt, but it
        // neither reads watcher NFOs nor imports the watcher's image paths.
        let mut owned_queue = queue_row_snapshot(&self.db, requested_item_id)
            .await?
            .filter(|job| {
                job.nfo_path.is_none()
                    && job.image_paths.is_empty()
                    && job.replace_local_image_paths.is_empty()
            });
        let Some(outcome) =
            items::apply_manual_identification_with_transfer(&self.db, item_id, &provider_ids)
                .await?
        else {
            return Ok(None);
        };
        let item_id = outcome.version_id;
        if item_id != requested_item_id {
            let moved = TransferredScrapeQueue::MovedUncontested {
                from: requested_item_id,
                to: item_id,
            };
            if outcome.transferred_queue == moved
                && let Some(job) = &mut owned_queue
            {
                job.version_id = item_id;
            } else {
                owned_queue = None;
            }
            drop(guard);
            guard = lock_version_scrape(item_id).await;
            let Some(surviving) =
                items::get_by_id_projected(&self.db, item_id, IDENTIFICATION_FIELDS).await?
            else {
                self.hooks.invalidate().await;
                return Err(ScrapeError::MissingTarget);
            };
            row = surviving;
        }
        self.hooks.invalidate().await;
        if matches!(row.r#type.as_str(), "Movie" | "Episode") {
            self.hooks.identified(row.library_id, vec![item_id], false);
        }
        let selected_name = body
            .get("Name")
            .or_else(|| body.get("name"))
            .and_then(|v| v.as_str())
            .map(String::from)
            .unwrap_or_else(|| row.name.clone());
        let selected_year = body
            .get("ProductionYear")
            .or_else(|| body.get("Year"))
            .and_then(|v| v.as_i64())
            .and_then(|year| i32::try_from(year).ok())
            .or(row.production_year);

        row.name = selected_name;
        row.production_year = selected_year;
        Ok(Some(Identification {
            row,
            owned_queue,
            descendants: outcome.unlocked_descendant_ids,
            guard,
            lib_opts,
            providers,
            bangumi: selected_is_bangumi,
            replace_images,
        }))
    }
}

#[derive(Clone, Copy)]
struct IdentifyScrapeContext<'a> {
    service: &'a ScrapeService,
    lib_opts: &'a Value,
    providers: &'a MetadataProviderConfig,
    sources: &'a [ScrapeSource<'a>],
    bangumi: bool,
    replace_images: bool,
}

#[derive(Default)]
struct IdentifyRunState {
    updated: Vec<String>,
    identified: Vec<i64>,
    failure: Option<ScrapeError>,
    cancelled: bool,
}

impl IdentifyRunState {
    fn record_success(&mut self, id: i64, item_type: &str) {
        self.updated.push(id.to_string());
        if matches!(item_type, "Movie" | "Episode") {
            self.identified.push(id);
        }
    }

    fn record_failure(&mut self, id: i64, err: ScrapeError) {
        tracing::warn!(id, %err, "Identification refresh failed");
        if matches!(err, ScrapeError::Cancelled) {
            self.cancelled = true;
        }
        self.failure.get_or_insert(err);
    }
}

enum DescendantOutcome {
    Updated { id: i64, item_type: String },
    Skipped,
}

async fn scrape_identified_row(
    ctx: IdentifyScrapeContext<'_>,
    row: &MediaItemRow,
    guard: OwnedMutexGuard<()>,
    owned_queue: Option<QueueRowSnapshot>,
) -> ScrapeResult<()> {
    let mut options = ScrapeOptions::from_library_options(ctx.lib_opts, &row.r#type);
    options.library_name.clone_from(&ctx.providers.library_name);
    options.read_local_metadata = false;
    options.replace_metadata = true;
    options.replace_images = ctx.replace_images;
    if ctx.bangumi {
        include_bangumi_in_scrape_options(&mut options, &row.r#type);
    }
    let request = ScrapeRequest {
        item_id: row.id,
        name: &row.name,
        year: row.production_year,
        item_type: &row.r#type,
        sources: ctx.sources,
        media_path: row.path.as_deref().map(std::path::Path::new),
        nfo_path: None,
        image_paths: &[],
        language: &ctx.providers.language,
        proxy_url: ctx.providers.proxy_url.as_deref(),
        options: &options,
    };
    ctx.service
        .refresh_identified(request, guard, owned_queue)
        .await
        .map(|_| ())
}

async fn load_descendants_batched(
    db: &emby_db::PgPool,
    ids: &[i64],
    expected_series_entity_id: Option<i64>,
    state: &mut IdentifyRunState,
) -> Vec<MediaItemRow> {
    let mut seen = HashSet::with_capacity(ids.len());
    let mut unique_ids = Vec::with_capacity(ids.len());
    for &id in ids {
        if seen.insert(id) {
            unique_ids.push(id);
        }
    }
    let mut loaded = Vec::with_capacity(unique_ids.len());
    for chunk in unique_ids.chunks(DESCENDANT_BATCH_SIZE) {
        match items::get_by_ids_projected(db, chunk, IDENTIFICATION_FIELDS).await {
            Ok(rows) => {
                let mut by_id: HashMap<i64, MediaItemRow> =
                    rows.into_iter().map(|row| (row.id, row)).collect();
                for id in chunk {
                    if let Some(child) = by_id.remove(id)
                        && can_reidentify(&child)
                        && expected_series_entity_id
                            .is_none_or(|expected| child.series_entity_id == Some(expected))
                    {
                        loaded.push(child);
                    }
                }
            }
            Err(err) => {
                state.failure.get_or_insert(ScrapeError::Database(err));
            }
        }
    }
    loaded
}

async fn scrape_descendant_row(
    ctx: IdentifyScrapeContext<'_>,
    child: MediaItemRow,
    stop_new: &AtomicBool,
) -> Result<DescendantOutcome, (i64, ScrapeError)> {
    let child_id = child.id;
    if stop_new.load(Ordering::Acquire) {
        return Ok(DescendantOutcome::Skipped);
    }
    if *ctx.service.shutdown.borrow() {
        stop_new.store(true, Ordering::Release);
        return Err((child_id, ScrapeError::Cancelled));
    }
    let Some(guard) =
        until_cancelled(Some(&ctx.service.shutdown), lock_version_scrape(child_id)).await
    else {
        stop_new.store(true, Ordering::Release);
        return Err((child_id, ScrapeError::Cancelled));
    };
    // Re-check current entity, parent, and locks under the per-version lock
    // before scraping so concurrent locks or reparenting are never overwritten.
    let live =
        match items::get_by_id_projected(&ctx.service.db, child_id, IDENTIFICATION_FIELDS).await {
            Ok(Some(row)) => row,
            Ok(None) => return Ok(DescendantOutcome::Skipped),
            Err(err) => return Err((child_id, ScrapeError::Database(err))),
        };
    if !can_reidentify(&live)
        || live.entity_id != child.entity_id
        || live.parent_id != child.parent_id
        || live.series_entity_id != child.series_entity_id
    {
        return Ok(DescendantOutcome::Skipped);
    }
    let item_type = live.r#type.clone();
    scrape_identified_row(ctx, &live, guard, None)
        .await
        .map(|()| DescendantOutcome::Updated {
            id: live.id,
            item_type,
        })
        .map_err(|err| (live.id, err))
}

async fn run_descendant_phase(
    ctx: IdentifyScrapeContext<'_>,
    rows: Vec<MediaItemRow>,
    concurrency: usize,
    state: &mut IdentifyRunState,
) {
    if rows.is_empty() || state.cancelled {
        return;
    }
    let stop_new = AtomicBool::new(false);
    let mut results = stream::iter(rows)
        .map(|child| scrape_descendant_row(ctx, child, &stop_new))
        .buffer_unordered(concurrency);
    // Drain every already-started scrape to completion so no version guard or
    // DB acknowledgement is dropped mid-commit when cancellation triggers.
    while let Some(result) = results.next().await {
        match result {
            Ok(DescendantOutcome::Updated { id, item_type }) => {
                state.record_success(id, &item_type);
            }
            Ok(DescendantOutcome::Skipped) => {}
            Err((id, err)) => {
                if matches!(err, ScrapeError::Cancelled) {
                    stop_new.store(true, Ordering::Release);
                }
                state.record_failure(id, err);
            }
        }
    }
}

async fn complete_descendants(
    ctx: IdentifyScrapeContext<'_>,
    root_id: i64,
    root_type: &str,
    descendants: Vec<i64>,
    state: &mut IdentifyRunState,
) {
    if *ctx.service.shutdown.borrow() {
        state.record_failure(root_id, ScrapeError::Cancelled);
        return;
    }
    let expected_series_entity_id = if root_type == "Series" {
        match items::entity_id_for_version(&ctx.service.db, root_id).await {
            Ok(entity_id) => entity_id,
            Err(err) => {
                state.failure.get_or_insert(ScrapeError::Database(err));
                return;
            }
        }
    } else {
        None
    };

    let loaded = load_descendants_batched(
        &ctx.service.db,
        &descendants,
        expected_series_entity_id,
        state,
    )
    .await;
    let (seasons, other_rows): (Vec<_>, Vec<_>) = loaded
        .into_iter()
        .partition(|child| child.r#type == "Season");
    let ran_seasons = !seasons.is_empty();
    let other_ids: Vec<i64> = other_rows.iter().map(|child| child.id).collect();

    // Phase 1: Seasons (bounded concurrency).
    let season_concurrency = ctx
        .service
        .gate
        .limit()
        .clamp(1, MAX_SEASON_PHASE_CONCURRENCY);
    run_descendant_phase(ctx, seasons, season_concurrency, state).await;

    if state.cancelled || other_ids.is_empty() {
        return;
    }

    // Phase 2: Episodes (re-batch after Phase 1 when seasons ran so any season
    // merges or concurrent locks are reflected; reuses task-scoped season JSON).
    let episodes = if ran_seasons {
        load_descendants_batched(
            &ctx.service.db,
            &other_ids,
            expected_series_entity_id,
            state,
        )
        .await
    } else {
        other_rows
    };
    let episode_concurrency = ctx
        .service
        .gate
        .limit()
        .clamp(1, MAX_EPISODE_PHASE_CONCURRENCY);
    run_descendant_phase(ctx, episodes, episode_concurrency, state).await;
}

impl Identification {
    pub async fn complete(self, service: &ScrapeService) -> ScrapeResult<Vec<String>> {
        let Self {
            row,
            owned_queue,
            descendants,
            guard,
            lib_opts,
            providers,
            bangumi,
            replace_images,
        } = self;
        let sources = providers.providers.manual_sources();
        let ctx = IdentifyScrapeContext {
            service,
            lib_opts: &lib_opts,
            providers: &providers,
            sources: &sources,
            bangumi,
            replace_images,
        };
        let library_id = row.library_id;
        let root_id = row.id;
        let root_type = row.r#type.clone();
        let mut state = IdentifyRunState::default();

        match scrape_identified_row(ctx, &row, guard, owned_queue).await {
            Ok(()) => state.record_success(root_id, &root_type),
            Err(err) => state.record_failure(root_id, err),
        }

        if state.failure.is_none() && !descendants.is_empty() {
            complete_descendants(ctx, root_id, &root_type, descendants, &mut state).await;
        }

        service.hooks.invalidate().await;
        if !state.identified.is_empty() {
            service
                .hooks
                .identified(library_id, state.identified, false);
        }
        match state.failure {
            Some(err) => Err(err),
            None => Ok(state.updated),
        }
    }
}
/// Emby searches for a season/episode through the Series provider endpoint,
/// then applies the selected show identity to the child coordinates. Keep the
/// series IDs out of the child's canonical identity: providers receive a
/// hierarchy key and replace it with the actual season/episode IDs after the
/// scrape succeeds.
pub fn series_search_ids_for_child(
    row: &emby_db::models::MediaItemRow,
    provider_ids: &ManualProviderIds,
) -> ScrapeResult<Value> {
    series_search_ids_for_child_fields(
        &row.r#type,
        row.parent_index_number,
        row.index_number,
        provider_ids,
    )
}

pub fn series_search_ids_for_child_fields(
    item_type: &str,
    parent_index_number: Option<i32>,
    index_number: Option<i32>,
    provider_ids: &ManualProviderIds,
) -> ScrapeResult<Value> {
    let suffix = match (item_type, parent_index_number, index_number) {
        ("Season", _, Some(season)) if season >= 0 => format!(":{season}"),
        ("Episode", Some(season), Some(episode)) if season >= 0 && episode > 0 => {
            format!(":{season}:{episode}")
        }
        ("Season", _, _) => {
            return Err(ScrapeError::ValidationError(
                "A season number is required to apply a series search result to a season".into(),
            ));
        }
        ("Episode", _, _) => {
            return Err(ScrapeError::ValidationError(
                "Season and episode numbers are required to apply a series search result".into(),
            ));
        }
        _ => return Ok(json!(provider_ids)),
    };

    let mut child_ids = serde_json::Map::new();
    if let Some(id) = provider_ids.get("Tmdb") {
        child_ids.insert("Tmdb".into(), json!(format!("{id}{suffix}")));
        child_ids.insert("TmdbSeries".into(), json!(id));
    }
    if let Some(id) = provider_ids.get("Tvdb") {
        child_ids.insert("Tvdb".into(), json!(format!("{id}{suffix}")));
    }
    if let Some(id) = provider_ids.get("Bangumi") {
        child_ids.insert("Bangumi".into(), json!(format!("{id}{suffix}")));
    }
    if child_ids.is_empty() {
        return Err(ScrapeError::ValidationError(
            "A Tmdb, Tvdb or Bangumi series ID is required for a season or episode".into(),
        ));
    }
    Ok(Value::Object(child_ids))
}

pub fn is_bangumi_search_result(body: &Value, provider_ids: &ManualProviderIds) -> bool {
    provider_ids.contains_key("Bangumi")
        || body
            .get("SearchProviderName")
            .or_else(|| body.get("searchProviderName"))
            .and_then(Value::as_str)
            .is_some_and(|name| fetcher_matches(name, "Bangumi"))
}

pub fn include_bangumi_in_scrape_options(
    opts: &mut crate::scraper::ScrapeOptions,
    item_type: &str,
) {
    if !opts
        .metadata_fetcher_order
        .iter()
        .any(|name| fetcher_matches(name, "Bangumi"))
    {
        opts.metadata_fetcher_order.insert(0, "Bangumi".to_string());
        opts.metadata_fetchers_configured = true;
    }
    if !item_type.eq_ignore_ascii_case("Episode")
        && !opts
            .image_fetcher_order
            .iter()
            .any(|name| fetcher_matches(name, "Bangumi"))
    {
        opts.image_fetcher_order.insert(0, "Bangumi".to_string());
        opts.image_fetchers_configured = true;
    }
}
