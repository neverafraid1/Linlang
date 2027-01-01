//! Background probe, scrape and notification work after scan reconciliation.

use emby_scraping::scraper::ScrapeSources;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use emby_core::concurrency::{lock_unpoisoned, until_cancelled};
use emby_db::models::MediaItemRow;
use emby_db::repo::items;
use emby_scraping::execution::ScrapeMode;
use emby_scraping::scraper::ScrapeOutcome;
use emby_scraping::scraper::ScrapeRequest;
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, BufReader};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use super::scan::{LibraryScan, scan_is_cancelled};
use super::source::media_info_requires_background_probe;
use crate::analysis::{intro as intro_detection, previews as video_previews};
use emby_core::library_options::library_option_bool;
use emby_library::mount::{check_probe_mount, path_backed_off};
use emby_library::reconcile::ScanChanges;
use emby_scraping::queue::{MetadataPlan, MetadataWork, ProbePlan, QueuedMetadataItem};

const POST_SCAN_LOAD_CHUNK: usize = 256;

#[derive(Clone, Copy)]
enum MediaPhase {
    Metadata,
    Probe,
}

#[derive(Clone, Copy)]
struct MediaPipelineConfig {
    refresh_metadata: bool,
    metadata_scrape_concurrency: usize,
    media_info_concurrency: usize,
}

trait MediaPhaseOps: Send + Sync + 'static {
    type Phase1Row: Send + 'static;
    type Phase2Row: Send + 'static;

    fn preload_phase1(
        &self,
        batch: &[QueuedMetadataItem],
    ) -> impl std::future::Future<Output = anyhow::Result<HashMap<i64, Self::Phase1Row>>> + Send;

    fn preload_phase2(
        &self,
        batch: &[QueuedMetadataItem],
    ) -> impl std::future::Future<Output = anyhow::Result<HashMap<i64, Self::Phase2Row>>> + Send;

    fn run_phase1_item(
        self: Arc<Self>,
        queued: QueuedMetadataItem,
        preloaded_row: Self::Phase1Row,
    ) -> impl std::future::Future<Output = ()> + Send + 'static;

    fn on_phase1_complete(&self) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;

    fn run_phase2_item(
        self: Arc<Self>,
        queued: QueuedMetadataItem,
        preloaded_row: Self::Phase2Row,
    ) -> impl std::future::Future<Output = ()> + Send + 'static;
}

enum PreloadedPhaseBatch<P1, P2> {
    Metadata(HashMap<i64, P1>),
    Probe(HashMap<i64, P2>),
}

fn spawn_preloaded_item<O: MediaPhaseOps>(
    ops: &Arc<O>,
    preloaded: &mut PreloadedPhaseBatch<O::Phase1Row, O::Phase2Row>,
    queued: QueuedMetadataItem,
    processing_tasks: &mut JoinSet<()>,
) {
    match preloaded {
        PreloadedPhaseBatch::Metadata(rows) => {
            let Some(row) = rows.remove(&queued.id) else {
                debug!(
                    item_id = queued.id,
                    "Skipping missing or merged version after batch load"
                );
                return;
            };
            processing_tasks.spawn(Arc::clone(ops).run_phase1_item(queued, row));
        }
        PreloadedPhaseBatch::Probe(rows) => {
            let Some(row) = rows.remove(&queued.id) else {
                debug!(
                    item_id = queued.id,
                    "Skipping missing or merged version after batch load"
                );
                return;
            };
            processing_tasks.spawn(Arc::clone(ops).run_phase2_item(queued, row));
        }
    }
}

fn media_phase_cancelled(cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>) -> bool {
    cancel_rx.is_some_and(|rx| *rx.borrow())
}

async fn run_media_phase<O: MediaPhaseOps>(
    ops: &Arc<O>,
    media_items: &[QueuedMetadataItem],
    spool: Option<&mut tokio::fs::File>,
    concurrency: usize,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
    phase: MediaPhase,
) -> anyhow::Result<()> {
    let mut processing_tasks = JoinSet::new();
    let mut result = schedule_media_phase(
        ops,
        media_items,
        spool,
        concurrency,
        cancel_rx,
        phase,
        &mut processing_tasks,
    )
    .await;
    // Even a failed batch or spool read must leave earlier writes owned by
    // their tasks until completion. Dropping the JoinSet would abort them.
    while let Some(joined) = processing_tasks.join_next().await {
        if let Err(error) = joined
            && result.is_ok()
        {
            result = Err(error.into());
        }
    }
    result
}

async fn schedule_media_phase<O: MediaPhaseOps>(
    ops: &Arc<O>,
    media_items: &[QueuedMetadataItem],
    spool: Option<&mut tokio::fs::File>,
    concurrency: usize,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
    phase: MediaPhase,
    processing_tasks: &mut JoinSet<()>,
) -> anyhow::Result<()> {
    let limit = concurrency.clamp(1, 16);
    let mut pending_batch: Vec<QueuedMetadataItem> = Vec::with_capacity(POST_SCAN_LOAD_CHUNK);
    let mut spool_lines = spool.map(|file| BufReader::new(file).lines());
    // Filter before cloning and loading rows. A probe-only rescan must
    // never schedule a provider call or a durable scrape retry.
    let scheduled = |item: &QueuedMetadataItem| match phase {
        MediaPhase::Metadata => item.metadata != MetadataPlan::Skip,
        MediaPhase::Probe => item.probe != ProbePlan::Skip,
    };
    let mut media_iter = media_items.iter().filter(|item| scheduled(item));
    let mut source_exhausted = false;

    while !source_exhausted && !media_phase_cancelled(cancel_rx) {
        while pending_batch.len() < POST_SCAN_LOAD_CHUNK && !media_phase_cancelled(cancel_rx) {
            if let Some(lines) = spool_lines.as_mut() {
                if let Some(line) = lines.next_line().await? {
                    let queued: QueuedMetadataItem = serde_json::from_str(&line)?;
                    if scheduled(&queued) {
                        pending_batch.push(queued);
                    }
                    continue;
                }
                spool_lines = None;
            }
            if let Some(queued) = media_iter.next() {
                pending_batch.push(queued.clone());
            } else {
                source_exhausted = true;
                break;
            }
        }
        if pending_batch.is_empty() || media_phase_cancelled(cancel_rx) {
            break;
        }
        let mut preloaded = match phase {
            MediaPhase::Metadata => {
                PreloadedPhaseBatch::Metadata(ops.preload_phase1(&pending_batch).await?)
            }
            MediaPhase::Probe => {
                PreloadedPhaseBatch::Probe(ops.preload_phase2(&pending_batch).await?)
            }
        };
        for queued in pending_batch.drain(..) {
            if media_phase_cancelled(cancel_rx) {
                break;
            }
            while processing_tasks.len() >= limit {
                if let Some(result) = processing_tasks.join_next().await {
                    result?;
                }
            }
            if media_phase_cancelled(cancel_rx) {
                break;
            }
            spawn_preloaded_item(ops, &mut preloaded, queued, processing_tasks);
        }
    }
    Ok(())
}

/// Scrape all `Series` items concurrently up to `concurrency`, wait for the
/// phase barrier so parent provider IDs and any duplicate-series merges commit,
/// and then scrape all `Season` items concurrently up to `concurrency`.
async fn run_hierarchy_phases<O: MediaPhaseOps>(
    ops: &Arc<O>,
    hierarchy_items: &[QueuedMetadataItem],
    concurrency: usize,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
) -> anyhow::Result<()> {
    let mut series_items = Vec::new();
    let mut season_items = Vec::new();
    for item in hierarchy_items {
        if item.item_type.eq_ignore_ascii_case("Series") {
            series_items.push(item.clone());
        } else {
            season_items.push(item.clone());
        }
    }
    if !series_items.is_empty() && !media_phase_cancelled(cancel_rx) {
        run_media_phase(
            ops,
            &series_items,
            None,
            concurrency,
            cancel_rx,
            MediaPhase::Metadata,
        )
        .await?;
    }
    if !season_items.is_empty() && !media_phase_cancelled(cancel_rx) {
        run_media_phase(
            ops,
            &season_items,
            None,
            concurrency,
            cancel_rx,
            MediaPhase::Metadata,
        )
        .await?;
    }
    Ok(())
}

/// Decouple metadata scraping (Phase 1) from slow background `ffprobe` work
/// (Phase 2) so cloud mounts with `media_info_concurrency = 1` never block
/// concurrent metadata enrichment or delay publishing scraped titles/artwork.
async fn run_two_phase_media<O: MediaPhaseOps>(
    ops: &Arc<O>,
    media_items: &[QueuedMetadataItem],
    mut spool: Option<tokio::fs::File>,
    cfg: MediaPipelineConfig,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
) -> anyhow::Result<()> {
    if cfg.refresh_metadata && !media_phase_cancelled(cancel_rx) {
        run_media_phase(
            ops,
            media_items,
            spool.as_mut(),
            cfg.metadata_scrape_concurrency,
            cancel_rx,
            MediaPhase::Metadata,
        )
        .await?;
        if !media_phase_cancelled(cancel_rx)
            && let Some(file) = spool.as_mut()
        {
            file.rewind().await?;
        }
        ops.on_phase1_complete().await?;
    }
    if !media_phase_cancelled(cancel_rx) {
        run_media_phase(
            ops,
            media_items,
            spool.as_mut(),
            cfg.media_info_concurrency,
            cancel_rx,
            MediaPhase::Probe,
        )
        .await?;
    }
    Ok(())
}

struct PostScanState {
    missing_parents: HashSet<PathBuf>,
    pending_new_entities: HashSet<i64>,
    deferred_edits: HashSet<i64>,
    scrape_guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl PostScanState {
    fn shared(pending_new_entities: HashSet<i64>) -> std::sync::Mutex<Self> {
        std::sync::Mutex::new(Self {
            pending_new_entities,
            missing_parents: HashSet::new(),
            deferred_edits: HashSet::new(),
            scrape_guard: None,
        })
    }

    fn claim_notification(&mut self, entity_id: i64) -> bool {
        self.pending_new_entities.remove(&entity_id)
    }
}

struct BaseScrapeOptions {
    movie: emby_scraping::scraper::ScrapeOptions,
    series: emby_scraping::scraper::ScrapeOptions,
    season: emby_scraping::scraper::ScrapeOptions,
    episode: emby_scraping::scraper::ScrapeOptions,
    video: emby_scraping::scraper::ScrapeOptions,
}

impl BaseScrapeOptions {
    fn for_scan(
        lib_opts: &serde_json::Value,
        library_name: &str,
        defer_movie_collection_sync: bool,
    ) -> Self {
        let build = |item_type: &str| {
            let mut opts =
                emby_scraping::scraper::ScrapeOptions::from_library_options(lib_opts, item_type);
            opts.library_name = Some(library_name.to_owned());
            opts.defer_collection_sync =
                defer_movie_collection_sync && item_type.eq_ignore_ascii_case("Movie");
            opts
        };
        Self {
            movie: build("Movie"),
            series: build("Series"),
            season: build("Season"),
            episode: build("Episode"),
            video: build("Video"),
        }
    }

    fn options_for(
        &self,
        lib_opts: &serde_json::Value,
        library_name: &str,
        defer_movie_collection_sync: bool,
        item_type: &str,
    ) -> emby_scraping::scraper::ScrapeOptions {
        if item_type.eq_ignore_ascii_case("Movie") {
            self.movie.clone()
        } else if item_type.eq_ignore_ascii_case("Series") {
            self.series.clone()
        } else if item_type.eq_ignore_ascii_case("Season") {
            self.season.clone()
        } else if item_type.eq_ignore_ascii_case("Episode") {
            self.episode.clone()
        } else if item_type.eq_ignore_ascii_case("Video") {
            self.video.clone()
        } else {
            let mut opts =
                emby_scraping::scraper::ScrapeOptions::from_library_options(lib_opts, item_type);
            opts.library_name = Some(library_name.to_owned());
            opts.defer_collection_sync =
                defer_movie_collection_sync && item_type.eq_ignore_ascii_case("Movie");
            opts
        }
    }
}

fn apply_item_scrape_flags(
    scrape_opts: &mut emby_scraping::scraper::ScrapeOptions,
    automatic: bool,
    force_title_search: bool,
    edited: bool,
    edited_nfo_present: bool,
    edited_images: &[PathBuf],
) {
    if automatic {
        scrape_opts.force_title_search = force_title_search;
        scrape_opts.reuse_existing_canonical = !edited;
        // Queued scrapes load authoritative replacement paths from the locked DB
        // queue row right before execution; do not pass stale in-memory paths.
        scrape_opts.replace_local_image_paths.clear();
    } else {
        scrape_opts.save_local_metadata = false;
        scrape_opts.read_local_metadata &= edited_nfo_present;
        scrape_opts.replace_local_image_paths = edited_images.to_vec();
    }
}

struct PostScan {
    scan: LibraryScan,
    defer_movie_collection_sync: bool,
    base_scrape_options: BaseScrapeOptions,
    touched_tmdb_collections: tokio::sync::Mutex<HashMap<String, Option<String>>>,
    metadata_updated: AtomicBool,
    tracking: std::sync::Mutex<PostScanState>,
}

impl LibraryScan {
    pub(crate) async fn enrich(
        self,
        changes: ScanChanges,
        work: Option<MetadataWork>,
    ) -> anyhow::Result<HashSet<PathBuf>> {
        let Some(work) = work else {
            if !self.is_incremental_scan || !changes.touched_series_ids.is_empty() {
                self.detect_markers(&changes.touched_series_ids).await;
            }
            if changes.has_catalog_changes() {
                self.refresh_smart_collections().await;
            }
            return Ok(HashSet::new());
        };
        let defer_movie_collection_sync =
            emby_core::library_options::is_movie_collection_type(&self.lib.r#type)
                && library_option_bool(&self.opts, "ImportCollections", false);
        let base_scrape_options =
            BaseScrapeOptions::for_scan(&self.opts, &self.lib.name, defer_movie_collection_sync);
        let post = Arc::new(PostScan {
            scan: self,
            defer_movie_collection_sync,
            base_scrape_options,
            touched_tmdb_collections: Default::default(),
            metadata_updated: AtomicBool::new(false),
            tracking: PostScanState::shared(changes.new_entity_ids),
        });
        post.process_work(work).await?;
        post.scan.detect_markers(&changes.touched_series_ids).await;
        post.scan.refresh_smart_collections().await;
        // Make the results of all post-scan work visible to clients at once.
        post.scan
            .state
            .media_cache
            .invalidate_media_read_cache()
            .await;
        Ok(std::mem::take(
            &mut lock_unpoisoned(&post.tracking).missing_parents,
        ))
    }

    async fn refresh_smart_collections(&self) {
        if scan_is_cancelled(&self.cancel_rx) {
            return;
        }
        let affected = [crate::smart_collections::AffectedPhysicalLibrary {
            library_id: self.lib.id,
            library_type: &self.lib.r#type,
        }];
        let enable_pinyin_sort = self
            .state
            .runtime_config
            .read()
            .await
            .enhancements
            .enable_pinyin_sort;
        if let Err(error) = crate::smart_collections::refresh_smart_collections_for_libraries(
            &self.state.jobs,
            &self.state.db,
            &self.state.media_cache,
            enable_pinyin_sort,
            &affected,
            self.cancel_rx.as_ref(),
        )
        .await
        {
            warn!(%error, "Failed to refresh smart collections after library scan");
        }
    }

    async fn detect_markers(&self, touched_series_ids: &HashSet<i64>) {
        if scan_is_cancelled(&self.cancel_rx) || !self.detect_markers_after_scan {
            return;
        }
        let series_scope = self.is_incremental_scan.then_some(touched_series_ids);
        if let Err(error) = intro_detection::detect_intro_markers_scoped(
            &self.state.analysis,
            Some(self.lib.id),
            series_scope,
            self.cancel_rx.clone(),
            None,
        )
        .await
        {
            warn!("Intro marker detection after scan failed: {error:#}");
        }
    }
}

impl MediaPhaseOps for PostScan {
    type Phase1Row = Option<String>;
    type Phase2Row = MediaItemRow;

    async fn preload_phase1(
        &self,
        batch: &[QueuedMetadataItem],
    ) -> anyhow::Result<HashMap<i64, Self::Phase1Row>> {
        // Phase 1 only checks version existence and fallback `path` (preserving
        // missing row vs existing pathless synthetic Series/Season); the scraper
        // reloads canonical metadata under its own ownership.
        let ids: Vec<i64> = batch.iter().map(|item| item.id).collect();
        Ok(items::version_paths_by_ids(&self.scan.state.db, &ids).await?)
    }

    async fn preload_phase2(
        &self,
        batch: &[QueuedMetadataItem],
    ) -> anyhow::Result<HashMap<i64, Self::Phase2Row>> {
        let fields = items::MediaItemFields {
            images: false,
            media_streams: true,
            ..items::MediaItemFields::BASIC
        };
        let ids: Vec<i64> = batch.iter().map(|item| item.id).collect();
        Ok(
            items::get_by_ids_projected(&self.scan.state.db, &ids, fields)
                .await?
                .into_iter()
                .map(|row| (row.id, row))
                .collect(),
        )
    }

    fn run_phase1_item(
        self: Arc<Self>,
        queued: QueuedMetadataItem,
        stored_path: Self::Phase1Row,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        PostScan::scrape_and_notify_item(self, queued, stored_path)
    }

    fn on_phase1_complete(&self) -> impl std::future::Future<Output = anyhow::Result<()>> + Send {
        PostScan::publish_phase1_metadata(self)
    }

    fn run_phase2_item(
        self: Arc<Self>,
        queued: QueuedMetadataItem,
        preloaded_row: Self::Phase2Row,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        PostScan::probe_and_maybe_notify_item(self, queued, preloaded_row)
    }
}

impl PostScan {
    fn release_scrape_guard(&self) {
        let guard = lock_unpoisoned(&self.tracking).scrape_guard.take();
        if let Some(guard) = guard {
            drop(guard);
            // Wake the event-driven resume worker AFTER releasing `LIBRARY_SCRAPES`
            // so any remaining queued items are resumed immediately without hitting
            // the lock and sleeping through a busy-retry interval.
            self.scan.state.indexing.notify_scrape_queue();
        }
    }

    async fn publish_phase1_metadata(&self) -> anyhow::Result<()> {
        self.release_scrape_guard();
        if self.metadata_updated.swap(false, Ordering::AcqRel) {
            self.sync_collections().await;
            self.scan
                .state
                .media_cache
                .invalidate_media_read_cache()
                .await;
        }
        Ok(())
    }

    async fn persist_work(&self, work: &mut MetadataWork) -> anyhow::Result<HashSet<i64>> {
        let scan = &self.scan;
        let has_sources = scan
            .provider_bundle
            .has_effective_sources_for_library(&scan.opts, &scan.lib.r#type);
        // A process exit between two commits leaves no trace of the missing
        // suffix in the queue. Record discovery before publishing page one.
        let checkpoint = work.has_multiple_scrape_batches(has_sources)
            && super::recovery::checkpoint_batches(
                &scan.state.db,
                scan.lib.id,
                &scan.changed_sidecars,
            )
            .await?;
        let edits = work
            .persist_scrapes(
                &scan.state.db,
                scan.lib.id,
                has_sources,
                &scan.changed_sidecars,
                scan.cancel_rx.as_ref(),
            )
            .await?;
        // Full scans acknowledge after enrichment. An incremental pass can
        // only clear its own checkpoint, never an interrupted full scan.
        if checkpoint && scan.is_incremental_scan && !scan_is_cancelled(&scan.cancel_rx) {
            super::recovery::acknowledge_scan(&scan.state, scan.lib.id, &scan.changed_sidecars)
                .await?;
        }
        Ok(edits)
    }

    async fn process_work(self: &Arc<Self>, mut work: MetadataWork) -> anyhow::Result<()> {
        let state = &self.scan.state;
        let cancel_rx = &self.scan.cancel_rx;
        let lock = emby_scraping::resume::LIBRARY_SCRAPES.lock_for(self.scan.lib.id);
        if self.scan.refresh_metadata {
            let Some(guard) = until_cancelled(cancel_rx.as_ref(), lock.lock_owned()).await else {
                return Ok(());
            };
            lock_unpoisoned(&self.tracking).scrape_guard = Some(guard);
        }
        // Even a failed batch may follow committed ones. Always release the
        // library and wake the resume worker before propagating the error.
        let captured_ids = work.captured_ids.take();
        let media_result = async {
            if self.scan.refresh_metadata {
                let local_edits = self.persist_work(&mut work).await?;
                lock_unpoisoned(&self.tracking).deferred_edits = local_edits;
                run_hierarchy_phases(
                    self,
                    &work.hierarchy_items,
                    self.scan.enhancements.metadata_scrape_concurrency,
                    cancel_rx.as_ref(),
                )
                .await?;
            }
            self.process_media(work.media_items, work.spool).await
        }
        .await;
        self.release_scrape_guard();
        media_result?;
        if self.metadata_updated.swap(false, Ordering::AcqRel) {
            state.media_cache.invalidate_media_read_cache().await;
        }
        self.sync_collections().await;
        if !scan_is_cancelled(cancel_rx)
            && let Some(ids) = captured_ids
            && let Err(error) = video_previews::extract_new_video_previews(
                &state.analysis,
                self.scan.lib.id,
                &ids,
                cancel_rx.clone(),
            )
            .await
        {
            warn!("Post-scan video preview extraction failed: {error:#}");
        }
        Ok(())
    }

    async fn process_media(
        self: &Arc<Self>,
        media_items: Vec<QueuedMetadataItem>,
        spool: Option<tokio::fs::File>,
    ) -> anyhow::Result<()> {
        let enhancements = &self.scan.enhancements;
        run_two_phase_media(
            self,
            &media_items,
            spool,
            MediaPipelineConfig {
                refresh_metadata: self.scan.refresh_metadata,
                metadata_scrape_concurrency: enhancements.metadata_scrape_concurrency,
                media_info_concurrency: enhancements.media_info_concurrency,
            },
            self.scan.cancel_rx.as_ref(),
        )
        .await
    }

    async fn scrape_and_notify_item(
        self: Arc<Self>,
        queued: QueuedMetadataItem,
        stored_path: Option<String>,
    ) {
        let cancel_rx = &self.scan.cancel_rx;
        if scan_is_cancelled(cancel_rx) {
            return;
        }
        self.scrape_item(&queued, stored_path.as_deref()).await;
        if !scan_is_cancelled(cancel_rx) && queued.is_new {
            self.notify_new_item(queued.id, &queued.item_type).await;
        }
    }

    async fn probe_and_maybe_notify_item(
        self: Arc<Self>,
        queued: QueuedMetadataItem,
        stored_row: MediaItemRow,
    ) {
        let cancel_rx = &self.scan.cancel_rx;
        if scan_is_cancelled(cancel_rx) {
            return;
        }
        self.probe_item(&queued, &stored_row).await;
        if !self.scan.refresh_metadata && !scan_is_cancelled(cancel_rx) && queued.is_new {
            self.notify_new_item(queued.id, &queued.item_type).await;
        }
    }

    async fn probe_item(&self, queued: &QueuedMetadataItem, stored_row: &MediaItemRow) {
        let state = &self.scan.state;
        let enhancements = &self.scan.enhancements;
        let central_mediainfo_dir_exists = self.scan.central_mediainfo_dir_exists;
        // 媒体探测（统一走 resolve_media_probe，复用目录枚举到的 sidecar 提示避免网盘多余 stat）
        let Some(path) = stored_row.play_path().filter(|_| stored_row.is_playable()) else {
            return;
        };
        let prefer_sidecar =
            queued.probe == ProbePlan::Resolve && enhancements.prefer_strm_mediainfo_sidecar;
        let has_sidecar_candidate = prefer_sidecar
            && (queued.mediainfo_sidecar_path.is_some() || central_mediainfo_dir_exists);
        let needs_media_info = queued.probe == ProbePlan::Live
            || media_info_requires_background_probe(
                &stored_row.media_streams,
                stored_row.strm_target(),
                enhancements.extract_remote_strm_media_info,
                has_sidecar_candidate,
            );
        if !needs_media_info {
            return;
        }
        let source = emby_media::strm::MediaSource::from_resolved_strm_target(path.to_owned());
        if !source.is_remote() && path_backed_off(&self.scan.protection, Path::new(path)) {
            debug!(
                "Skipping media probe for '{}' during mount probe backoff",
                queued.name
            );
            return;
        }
        let known_sibling_sidecar = queued
            .sibling_sidecar_checked
            .then_some(queued.mediainfo_sidecar_path.as_deref());
        let cloud = self.scan.state.indexing.cloud.clone();
        let is_local_strm = !source.is_remote()
            && (stored_row.strm_target().is_some()
                || stored_row
                    .path
                    .as_deref()
                    .is_some_and(|p| emby_core::media_info::is_strm_file(Path::new(p))));
        let isolate = !source.is_remote()
            && self.scan.extract_media_info
            && Path::new(path).is_absolute()
            && match cloud.as_deref() {
                Some(service) => service.isolate_probe(path).await,
                None => false,
            };
        let probe = crate::media_probe::resolve_media_probe_authorized(
            crate::media_probe::MediaProbeRequest {
                content: (stored_row.id, stored_row.content_revision),
                intent: if isolate {
                    crate::media_probe::ProbeIntent::IsolatedScan
                } else {
                    crate::media_probe::ProbeIntent::Scan
                },
                source: &source,
                media_path: stored_row.path.as_deref().map(Path::new),
                data_dir: &state.config.data_dir,
                prefer_sidecar,
                persist_mode: enhancements.persist_media_info_mode,
                allow_live_probe: self.scan.extract_media_info,
                allow_remote_strm_probe: enhancements.extract_remote_strm_media_info,
                remote_strm_interval_ms: enhancements.remote_strm_probe_interval_ms,
                probe_semaphore: &state.budget.probe_semaphore,
                background_cpu_budget: Some(&state.budget.background_cpu_budget),
                background_probe_gate: Some(&state.budget.background_probe_gate),
                remote_strm_throttle: Some(&state.budget.remote_strm_throttle),
                known_sibling_sidecar,
                check_central_sidecar: central_mediainfo_dir_exists,
                known_local_file_size: stored_row.size,
            },
            crate::media_probe::LocalProbeAuth::Library {
                db: &state.db,
                library_id: stored_row.library_id,
                is_local_strm,
                cloud: cloud.as_deref(),
                direct_link: None,
            },
        );
        // Only interrupt read-only remote work. Once persistence starts it
        // must run to completion independently of scan cancellation.
        let cancel_rx = self.scan.cancel_rx.as_ref().filter(|_| source.is_remote());
        let Some(outcome) = until_cancelled(cancel_rx, probe).await else {
            return;
        };
        self.track_missing_parent(stored_row, path, source.is_remote(), outcome.as_ref().err());
        self.record_probe_outcome(stored_row, &queued.name, path, source.is_remote(), outcome)
            .await;
    }

    fn track_missing_parent(
        &self,
        stored_row: &MediaItemRow,
        path: &str,
        is_remote: bool,
        error: Option<&emby_media::MediaError>,
    ) {
        if let Some(parent) = super::recovery::missing_parent(
            path,
            is_remote,
            stored_row.strm_target().is_some(),
            error,
        ) && stored_row.path.as_deref() == Some(path)
        {
            let mut tracking = lock_unpoisoned(&self.tracking);
            if tracking.missing_parents.len() < super::recovery::MAX_RECOVERY_DIRS {
                tracking.missing_parents.insert(parent.to_owned());
            }
        }
    }

    async fn record_probe_outcome(
        &self,
        stored_row: &MediaItemRow,
        name: &str,
        path: &str,
        is_remote: bool,
        outcome: emby_media::MediaResult<Option<crate::media_probe::ProbeResult>>,
    ) {
        match outcome {
            Ok(Some(resolved)) => match resolved.persist(&self.scan.state.db, stored_row).await {
                Err(e) => warn!("Failed to update media info for {}: {e}", stored_row.id),
                Ok(true) => info!("Probed media info for '{name}'"),
                Ok(false) => {}
            },
            Ok(None) => {}
            Err(e) => {
                if !is_remote && emby_media::probe::is_probe_timeout_error(&e) {
                    check_probe_mount(
                        &self.scan.library_paths,
                        Path::new(path),
                        self.scan.delete_policy.sentinel.as_deref(),
                        &self.scan.protection,
                    )
                    .await;
                }
                warn!("Probe failed for '{name}': {e}");
            }
        }
    }

    async fn scrape_item(&self, queued: &QueuedMetadataItem, stored_path: Option<&str>) {
        let state = &self.scan.state;
        let item_id = queued.id;
        let name = &queued.name;
        let item_type = &queued.item_type;
        let defer_movie_collection_sync = self.defer_movie_collection_sync;
        let mut scrape_opts = self.base_scrape_options.options_for(
            &self.scan.opts,
            &self.scan.lib.name,
            defer_movie_collection_sync,
            item_type,
        );

        // Explicit edits must be read even if the canonical work is complete.
        // A due scrape reads them once alongside any missing metadata. During
        // remote backoff only the changed paths participate in the import.
        let edited_nfo = queued
            .nfo_path
            .as_deref()
            .filter(|path| self.scan.changed_sidecars.contains(*path));
        let edited_images = &queued.replace_local_image_paths;
        let edited = edited_nfo.is_some() || !edited_images.is_empty();
        let automatic = queued.metadata == MetadataPlan::Scrape
            && !(edited
                && lock_unpoisoned(&self.tracking)
                    .deferred_edits
                    .contains(&item_id));
        apply_item_scrape_flags(
            &mut scrape_opts,
            automatic,
            queued.force_title_search,
            edited,
            edited_nfo.is_some(),
            edited_images,
        );
        let (scrape_mode, nfo_path, image_paths) = if automatic {
            (
                ScrapeMode::Queued,
                queued.nfo_path.as_deref(),
                &queued.image_paths,
            )
        } else {
            (ScrapeMode::LocalSidecarOnly, edited_nfo, edited_images)
        };
        let sources = if automatic
            && self
                .scan
                .provider_bundle
                .has_effective_sources_for_options(&scrape_opts)
        {
            self.scan.provider_bundle.scrape_sources()
        } else {
            Vec::new()
        };
        if sources.is_empty()
            && nfo_path.is_none()
            && image_paths.is_empty()
            && edited_images.is_empty()
        {
            debug!("No providers or local metadata configured, skipping scrape for '{name}'");
            return;
        }
        let mpath = queued
            .media_path
            .as_deref()
            .or_else(|| stored_path.map(Path::new));
        let request = ScrapeRequest {
            item_id,
            name,
            year: queued.year,
            item_type,
            sources: &sources,
            media_path: mpath,
            nfo_path,
            image_paths,
            language: &self.scan.metadata_lang,
            proxy_url: self.scan.proxy_url.as_deref(),
            options: &scrape_opts,
        };
        match state
            .scraping
            .run(request, scrape_mode, self.scan.cancel_rx.as_ref())
            .await
        {
            Ok(Some(ScrapeOutcome::Updated {
                tmdb_collection_id,
                tmdb_collection_name,
                ..
            })) => {
                self.metadata_updated.store(true, Ordering::Relaxed);
                if let Some(collection_id) = tmdb_collection_id.filter(|_| {
                    defer_movie_collection_sync && item_type.eq_ignore_ascii_case("Movie")
                }) {
                    let mut guard = self.touched_tmdb_collections.lock().await;
                    guard
                        .entry(collection_id)
                        .and_modify(|existing| {
                            if existing.is_none() && tmdb_collection_name.is_some() {
                                *existing = tmdb_collection_name.clone();
                            }
                        })
                        .or_insert(tmdb_collection_name);
                }
            }
            Ok(Some(outcome)) if outcome.catalog_changed() => {
                self.metadata_updated.store(true, Ordering::Relaxed);
            }
            Ok(_) => {}
            Err(e) => warn!("Scrape failed for '{name}': {e}"),
        }
    }

    async fn notify_new_item(&self, item_id: i64, item_type: &str) {
        let state = &self.scan.state;
        let library_id = self.scan.lib.id;
        let want_webhook = state.events.webhook_tx.is_some();
        let want_scrobble = state.events.has_any_active_scrobble_users();
        if !matches!(item_type, "Movie" | "Episode")
            || (!want_webhook && !want_scrobble)
            || state.indexing.is_library_import_active(library_id)
        {
            return;
        }
        // Resolve the version's final canonical entity after scraping:
        // emit exactly once per entity newly created in this scan, so
        // concurrent multi-version scrapes emit once and attaching to
        // an already-existing (even locked) entity never misfires.
        let final_entity_id = match items::entity_id_for_version(&state.db, item_id).await {
            Ok(Some(entity_id)) => entity_id,
            Ok(None) => return,
            Err(error) => {
                warn!(%item_id, %error, "Failed to resolve final entity for library.new webhook");
                return;
            }
        };
        if lock_unpoisoned(&self.tracking).claim_notification(final_entity_id) {
            if want_webhook {
                state
                    .events
                    .emit_webhook(emby_core::webhook::WebhookEvent::LibraryNew {
                        library_id,
                        item_ids: vec![item_id],
                    });
            }
            if want_scrobble {
                state
                    .events
                    .emit_scrobble_library_items(library_id, vec![item_id]);
            }
        }
    }

    async fn sync_collections(&self) {
        if !self.defer_movie_collection_sync || scan_is_cancelled(&self.scan.cancel_rx) {
            return;
        }
        let lib = &self.scan.lib;
        let opts = &self.scan.opts;
        let metadata_lang = &self.scan.metadata_lang;
        let collections: Vec<_> = self.touched_tmdb_collections.lock().await.drain().collect();
        if collections.is_empty() {
            return;
        }
        let min_items = opts
            .get("MinCollectionItems")
            .and_then(serde_json::Value::as_u64)
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(2)
            .clamp(1, 50);
        let image_lang = opts
            .get("PreferredImageLanguage")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .unwrap_or(metadata_lang);
        for (collection_tmdb_id, fallback_name) in collections {
            if scan_is_cancelled(&self.scan.cancel_rx) {
                break;
            }
            if let Err(error) = emby_scraping::scraper::sync_library_tmdb_collection(
                &self.scan.state.db,
                lib.id,
                &collection_tmdb_id,
                fallback_name.as_deref(),
                min_items,
                &self.scan.state.config.cache_dir,
                metadata_lang,
                image_lang,
                self.scan.proxy_url.as_deref(),
                self.scan.provider_bundle.tmdb.as_deref(),
            )
            .await
            {
                if error.chain().any(|cause| {
                    cause
                        .downcast_ref::<emby_metadata::MetadataError>()
                        .is_some_and(emby_metadata::MetadataError::is_cancelled)
                }) {
                    break;
                }
                warn!(
                    collection_tmdb_id,
                    "Failed to sync automatic TMDB collection for library '{}': {error}", lib.name
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use emby_core::concurrency::DynamicGate;
    use tokio::sync::{Barrier, watch};

    use super::*;
    use emby_scraping::queue::{MAX_IN_MEMORY_METADATA_ITEMS, MetadataWorkQueue};

    struct MockRow {
        entity_id: i64,
        path: Option<String>,
        scraped: bool,
    }

    struct MockPostScan {
        refresh_metadata: bool,
        rows: std::sync::Mutex<HashMap<i64, MockRow>>,
        tracking: std::sync::Mutex<PostScanState>,
        notified_events: std::sync::Mutex<Vec<(i64, &'static str)>>,
        timeline: std::sync::Mutex<Vec<&'static str>>,
        scraped_ids: std::sync::Mutex<Vec<i64>>,
        scraped_paths: std::sync::Mutex<Vec<(i64, Option<String>)>>,
        probed_ids: std::sync::Mutex<Vec<i64>>,
        probed_saw_scraped: std::sync::Mutex<Vec<bool>>,
        preload_calls: AtomicUsize,
        phase1_preload_calls: AtomicUsize,
        phase2_preload_calls: AtomicUsize,
        active_scrapes: AtomicUsize,
        max_scrape_concurrency: AtomicUsize,
        active_probes: AtomicUsize,
        max_probe_concurrency: AtomicUsize,
        scrape_barrier: Option<Arc<Barrier>>,
        probe_gate: Arc<DynamicGate>,
        fail_preload: Option<usize>,
        cancel_on_first_scrape: Option<watch::Sender<bool>>,
    }

    impl MockPostScan {
        fn new(refresh_metadata: bool, entity_map: &[(i64, i64)], new_entities: &[i64]) -> Self {
            let rows = entity_map
                .iter()
                .map(|&(item_id, entity_id)| {
                    (
                        item_id,
                        MockRow {
                            entity_id,
                            path: Some(format!("/media/item-{item_id}.mkv")),
                            scraped: false,
                        },
                    )
                })
                .collect();
            Self {
                refresh_metadata,
                rows: std::sync::Mutex::new(rows),
                tracking: PostScanState::shared(new_entities.iter().copied().collect()),
                notified_events: Default::default(),
                timeline: Default::default(),
                scraped_ids: Default::default(),
                scraped_paths: Default::default(),
                probed_ids: Default::default(),
                probed_saw_scraped: Default::default(),
                preload_calls: AtomicUsize::new(0),
                phase1_preload_calls: AtomicUsize::new(0),
                phase2_preload_calls: AtomicUsize::new(0),
                active_scrapes: AtomicUsize::new(0),
                max_scrape_concurrency: AtomicUsize::new(0),
                active_probes: AtomicUsize::new(0),
                max_probe_concurrency: AtomicUsize::new(0),
                scrape_barrier: None,
                probe_gate: Arc::new(DynamicGate::new(1)),
                fail_preload: None,
                cancel_on_first_scrape: None,
            }
        }

        fn maybe_notify(&self, queued: &QueuedMetadataItem, phase: &'static str) {
            if !queued.is_new {
                return;
            }
            let entity_id = self
                .rows
                .lock()
                .unwrap()
                .get(&queued.id)
                .map(|row| row.entity_id);
            if let Some(entity_id) = entity_id
                && lock_unpoisoned(&self.tracking).claim_notification(entity_id)
            {
                self.notified_events
                    .lock()
                    .unwrap()
                    .push((entity_id, phase));
            }
        }
    }

    impl MediaPhaseOps for MockPostScan {
        type Phase1Row = Option<String>;
        type Phase2Row = MockRow;

        async fn preload_phase1(
            &self,
            batch: &[QueuedMetadataItem],
        ) -> anyhow::Result<HashMap<i64, Self::Phase1Row>> {
            self.phase1_preload_calls.fetch_add(1, Ordering::Relaxed);
            let batch_no = self.preload_calls.fetch_add(1, Ordering::Relaxed) + 1;
            if self.fail_preload == Some(batch_no) {
                anyhow::bail!("preload failed");
            }
            let rows = self.rows.lock().unwrap();
            let snapshot = batch
                .iter()
                .filter_map(|item| rows.get(&item.id).map(|row| (item.id, row.path.clone())))
                .collect();
            Ok(snapshot)
        }

        async fn preload_phase2(
            &self,
            batch: &[QueuedMetadataItem],
        ) -> anyhow::Result<HashMap<i64, Self::Phase2Row>> {
            self.phase2_preload_calls.fetch_add(1, Ordering::Relaxed);
            let batch_no = self.preload_calls.fetch_add(1, Ordering::Relaxed) + 1;
            if self.fail_preload == Some(batch_no) {
                anyhow::bail!("preload failed");
            }
            let rows = self.rows.lock().unwrap();
            let snapshot = batch
                .iter()
                .filter_map(|item| {
                    rows.get(&item.id).map(|row| {
                        (
                            item.id,
                            MockRow {
                                entity_id: row.entity_id,
                                path: row.path.clone(),
                                scraped: row.scraped,
                            },
                        )
                    })
                })
                .collect();
            Ok(snapshot)
        }

        async fn run_phase1_item(
            self: Arc<Self>,
            queued: QueuedMetadataItem,
            stored_path: Self::Phase1Row,
        ) {
            let active = self.active_scrapes.fetch_add(1, Ordering::AcqRel) + 1;
            self.max_scrape_concurrency
                .fetch_max(active, Ordering::AcqRel);
            if queued.id <= 3
                && let Some(barrier) = self.scrape_barrier.as_ref()
            {
                barrier.wait().await;
            }
            if let Some(row) = self.rows.lock().unwrap().get_mut(&queued.id) {
                row.scraped = true;
            }
            self.scraped_ids.lock().unwrap().push(queued.id);
            self.scraped_paths
                .lock()
                .unwrap()
                .push((queued.id, stored_path));
            self.timeline.lock().unwrap().push("scrape");
            self.maybe_notify(&queued, "phase1");
            if let Some(cancel_tx) = self.cancel_on_first_scrape.as_ref() {
                let _ = cancel_tx.send(true);
            }
            self.active_scrapes.fetch_sub(1, Ordering::AcqRel);
        }

        fn on_phase1_complete(
            &self,
        ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send {
            self.timeline.lock().unwrap().push("publish");
            async { Ok(()) }
        }

        async fn run_phase2_item(
            self: Arc<Self>,
            queued: QueuedMetadataItem,
            preloaded_row: Self::Phase2Row,
        ) {
            let _permit = self.probe_gate.acquire().await;
            let active = self.active_probes.fetch_add(1, Ordering::AcqRel) + 1;
            self.max_probe_concurrency
                .fetch_max(active, Ordering::AcqRel);
            self.probed_saw_scraped
                .lock()
                .unwrap()
                .push(preloaded_row.scraped);
            self.probed_ids.lock().unwrap().push(queued.id);
            self.timeline.lock().unwrap().push("probe");
            if !self.refresh_metadata {
                self.maybe_notify(&queued, "phase2");
            }
            self.active_probes.fetch_sub(1, Ordering::AcqRel);
        }
    }

    fn queued_episode(id: i64, is_new: bool) -> QueuedMetadataItem {
        QueuedMetadataItem {
            id,
            name: format!("Episode {id}"),
            item_type: "Episode".into(),
            is_new,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn batch_load_skips_removed_rows_and_drains_started_work_on_error() {
        let mut mock = MockPostScan::new(true, &[(1, 100)], &[]);
        mock.fail_preload = Some(2);
        let ops = Arc::new(mock);
        // Only the first ID still exists. The second batch fails before
        // the first worker can run on this current-thread runtime.
        let items: Vec<_> = (1..=POST_SCAN_LOAD_CHUNK as i64 + 1)
            .map(|id| queued_episode(id, false))
            .collect();
        let result = run_two_phase_media(
            &ops,
            &items,
            None,
            MediaPipelineConfig {
                refresh_metadata: true,
                metadata_scrape_concurrency: 2,
                media_info_concurrency: 1,
            },
            None,
        )
        .await;
        assert!(result.is_err());
        assert_eq!(ops.preload_calls.load(Ordering::Relaxed), 2);
        assert_eq!(*ops.scraped_ids.lock().unwrap(), [1]);
        assert!(ops.probed_ids.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn probe_and_sidecar_work_do_not_schedule_provider_scrapes() -> anyhow::Result<()> {
        let mut probe = queued_episode(1, false);
        probe.metadata = MetadataPlan::Skip;
        let mut local = queued_episode(2, false);
        local.metadata = MetadataPlan::LocalSidecars;
        local.nfo_path = Some("episode.nfo".into());
        local.probe = ProbePlan::Skip;
        assert!(!probe.needs_durable_scrape(true));
        assert!(!local.needs_durable_scrape(true));
        let ops = Arc::new(MockPostScan::new(true, &[(1, 100), (2, 200)], &[]));
        run_two_phase_media(
            &ops,
            &[probe, local],
            None,
            MediaPipelineConfig {
                refresh_metadata: true,
                metadata_scrape_concurrency: 2,
                media_info_concurrency: 1,
            },
            None,
        )
        .await?;
        assert_eq!(*ops.scraped_ids.lock().unwrap(), [2]);
        assert_eq!(*ops.probed_ids.lock().unwrap(), [1]);
        Ok(())
    }

    #[tokio::test]
    async fn phase1_scrapes_concurrently_before_probes_without_being_throttled_by_probe_gate()
    -> anyhow::Result<()> {
        let items: Vec<_> = (1..=6).map(|id| queued_episode(id, true)).collect();
        let entities: Vec<_> = (1..=6).map(|id| (id, id * 10)).collect();
        let mut mock = MockPostScan::new(true, &entities, &[10, 20, 30, 40, 50, 60]);
        mock.scrape_barrier = Some(Arc::new(Barrier::new(3)));
        let ops = Arc::new(mock);

        tokio::time::timeout(
            Duration::from_secs(5),
            run_two_phase_media(
                &ops,
                &items,
                None,
                MediaPipelineConfig {
                    refresh_metadata: true,
                    metadata_scrape_concurrency: 3,
                    media_info_concurrency: 1,
                },
                None,
            ),
        )
        .await??;

        // Metadata scraping ran 3-way parallel despite media_info_concurrency=1 & probe_gate=1.
        assert_eq!(ops.max_scrape_concurrency.load(Ordering::Relaxed), 3);
        assert_eq!(ops.max_probe_concurrency.load(Ordering::Relaxed), 1);
        // Phase 2 reloaded fresh rows updated by Phase 1.
        assert_eq!(ops.preload_calls.load(Ordering::Relaxed), 2);
        assert_eq!(*ops.probed_saw_scraped.lock().unwrap(), vec![true; 6]);
        // Strict phase ordering: all scrapes -> publish -> all probes.
        let timeline = ops.timeline.lock().unwrap().clone();
        assert_eq!(
            timeline,
            vec![
                "scrape", "scrape", "scrape", "scrape", "scrape", "scrape", "publish", "probe",
                "probe", "probe", "probe", "probe", "probe",
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn spool_backed_two_phase_pipeline_preserves_all_items_across_both_phases()
    -> anyhow::Result<()> {
        let total = MAX_IN_MEMORY_METADATA_ITEMS + 7;
        let mut queue = MetadataWorkQueue::new(false);
        let mut entities = Vec::with_capacity(total);
        for index in 1..=total {
            let id = index as i64;
            queue.push(queued_episode(id, false)).await?;
            entities.push((id, id));
        }
        let work = queue.finish().await?;
        assert!(work.spool.is_some());
        assert_eq!(work.media_items.len(), 7);

        let ops = Arc::new(MockPostScan::new(true, &entities, &[]));
        run_two_phase_media(
            &ops,
            &work.media_items,
            work.spool,
            MediaPipelineConfig {
                refresh_metadata: true,
                metadata_scrape_concurrency: 4,
                media_info_concurrency: 2,
            },
            None,
        )
        .await?;

        let mut scraped = ops.scraped_ids.lock().unwrap().clone();
        let mut probed = ops.probed_ids.lock().unwrap().clone();
        scraped.sort_unstable();
        probed.sort_unstable();
        let expected: Vec<i64> = (1..=total as i64).collect();
        assert_eq!(scraped, expected);
        assert_eq!(probed, expected);
        assert_eq!(ops.probed_saw_scraped.lock().unwrap().len(), total);
        assert!(ops.probed_saw_scraped.lock().unwrap().iter().all(|v| *v));
        Ok(())
    }

    #[tokio::test]
    async fn new_item_notification_fires_once_per_entity_with_or_without_metadata_refresh()
    -> anyhow::Result<()> {
        // Items 1 & 2 share canonical entity 100 (multi-version), item 3 is new entity 200,
        // item 4 is existing (is_new=false), item 5 is new version bound to pre-existing entity 400.
        let items = vec![
            queued_episode(1, true),
            queued_episode(2, true),
            queued_episode(3, true),
            queued_episode(4, false),
            queued_episode(5, true),
        ];
        let entities = [(1, 100), (2, 100), (3, 200), (4, 300), (5, 400)];
        let new_entities = [100, 200, 300];

        for refresh_metadata in [true, false] {
            let ops = Arc::new(MockPostScan::new(
                refresh_metadata,
                &entities,
                &new_entities,
            ));
            run_two_phase_media(
                &ops,
                &items,
                None,
                MediaPipelineConfig {
                    refresh_metadata,
                    metadata_scrape_concurrency: 3,
                    media_info_concurrency: 1,
                },
                None,
            )
            .await?;

            let mut notified = ops.notified_events.lock().unwrap().clone();
            notified.sort_unstable();
            let expected_phase = if refresh_metadata { "phase1" } else { "phase2" };
            assert_eq!(notified, vec![(100, expected_phase), (200, expected_phase)]);
            assert_eq!(
                ops.scraped_ids.lock().unwrap().len(),
                if refresh_metadata { 5 } else { 0 }
            );
            assert_eq!(ops.probed_ids.lock().unwrap().len(), 5);
        }
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_during_phase1_skips_phase2() -> anyhow::Result<()> {
        let items: Vec<_> = (1..=4).map(|id| queued_episode(id, true)).collect();
        let entities: Vec<_> = (1..=4).map(|id| (id, id)).collect();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let mut mock = MockPostScan::new(true, &entities, &[1, 2, 3, 4]);
        mock.cancel_on_first_scrape = Some(cancel_tx);
        let ops = Arc::new(mock);

        run_two_phase_media(
            &ops,
            &items,
            None,
            MediaPipelineConfig {
                refresh_metadata: true,
                metadata_scrape_concurrency: 1,
                media_info_concurrency: 1,
            },
            Some(&cancel_rx),
        )
        .await?;

        assert_eq!(*ops.scraped_ids.lock().unwrap(), [1]);
        assert!(ops.probed_ids.lock().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn hierarchy_phases_scrape_series_in_parallel_before_parallel_seasons()
    -> anyhow::Result<()> {
        let interleaved = vec![
            QueuedMetadataItem {
                id: 1,
                name: "Show A".into(),
                item_type: "Series".into(),
                ..Default::default()
            },
            QueuedMetadataItem {
                id: 101,
                name: "Show A Season 1".into(),
                item_type: "Season".into(),
                ..Default::default()
            },
            QueuedMetadataItem {
                id: 2,
                name: "Show B".into(),
                item_type: "Series".into(),
                ..Default::default()
            },
            QueuedMetadataItem {
                id: 102,
                name: "Show B Season 1".into(),
                item_type: "Season".into(),
                ..Default::default()
            },
            QueuedMetadataItem {
                id: 3,
                name: "Show C".into(),
                item_type: "Series".into(),
                ..Default::default()
            },
            QueuedMetadataItem {
                id: 103,
                name: "Show C Season 1".into(),
                item_type: "Season".into(),
                ..Default::default()
            },
        ];
        let entities = [(1, 1), (2, 2), (3, 3), (101, 101), (102, 102), (103, 103)];
        let mut mock = MockPostScan::new(true, &entities, &[]);
        // Barrier(3) on ids 1..=3 proves all 3 Series run concurrently.
        mock.scrape_barrier = Some(Arc::new(Barrier::new(3)));
        let ops = Arc::new(mock);

        tokio::time::timeout(
            Duration::from_secs(5),
            run_hierarchy_phases(&ops, &interleaved, 3, None),
        )
        .await??;

        assert_eq!(ops.max_scrape_concurrency.load(Ordering::Relaxed), 3);
        let scraped = ops.scraped_ids.lock().unwrap().clone();
        assert_eq!(scraped.len(), 6);
        // Every Series (1, 2, 3) completed before any Season (101, 102, 103).
        assert!(
            scraped[..3].iter().all(|&id| id <= 3),
            "scraped={scraped:?}"
        );
        assert!(
            scraped[3..].iter().all(|&id| id >= 100),
            "scraped={scraped:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn phase1_lightweight_preload_keeps_pathless_synthetic_rows_and_skips_deleted_rows()
    -> anyhow::Result<()> {
        let mock = MockPostScan::new(true, &[(10, 100), (20, 200)], &[]);
        // Synthetic Series (id 10) exists with `path IS NULL`; id 30 is deleted/missing.
        mock.rows.lock().unwrap().get_mut(&10).unwrap().path = None;
        let ops = Arc::new(mock);

        let items = vec![
            QueuedMetadataItem {
                id: 10,
                name: "Pathless Series".into(),
                item_type: "Series".into(),
                probe: ProbePlan::Skip,
                ..Default::default()
            },
            QueuedMetadataItem {
                id: 20,
                name: "Physical Episode".into(),
                item_type: "Episode".into(),
                ..Default::default()
            },
            QueuedMetadataItem {
                id: 30,
                name: "Deleted Episode".into(),
                item_type: "Episode".into(),
                ..Default::default()
            },
        ];
        run_two_phase_media(
            &ops,
            &items,
            None,
            MediaPipelineConfig {
                refresh_metadata: true,
                metadata_scrape_concurrency: 1,
                media_info_concurrency: 1,
            },
            None,
        )
        .await?;

        assert_eq!(ops.phase1_preload_calls.load(Ordering::Relaxed), 1);
        assert_eq!(ops.phase2_preload_calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            *ops.scraped_paths.lock().unwrap(),
            vec![(10, None), (20, Some("/media/item-20.mkv".to_owned())),]
        );
        // Only the still-existing physical episode ran Phase 2 probe.
        assert_eq!(*ops.probed_ids.lock().unwrap(), vec![20]);
        Ok(())
    }

    #[test]
    fn precomputed_base_scrape_options_match_library_options_and_apply_dynamic_flags() {
        let lib_opts = serde_json::json!({
            "ImportCollections": true,
            "SaveLocalMetadata": true,
            "TypeOptions": [
                {
                    "Type": "Movie",
                    "MetadataFetcherOrder": ["TheMovieDb"],
                    "ImageFetcherOrder": ["TheMovieDb", "FanArt"]
                },
                {
                    "Type": "Series",
                    "MetadataFetcherOrder": ["TheTvDb", "TheMovieDb"],
                    "ImageFetcherOrder": ["TheTvDb"]
                }
            ]
        });
        let cache = BaseScrapeOptions::for_scan(&lib_opts, "Movies", true);

        for item_type in [
            "Movie",
            "Series",
            "Season",
            "Episode",
            "Video",
            "MusicVideo",
        ] {
            let precomputed = cache.options_for(&lib_opts, "Movies", true, item_type);
            let mut expected =
                emby_scraping::scraper::ScrapeOptions::from_library_options(&lib_opts, item_type);
            expected.library_name = Some("Movies".to_owned());
            expected.defer_collection_sync = item_type.eq_ignore_ascii_case("Movie");

            assert_eq!(precomputed.library_name, expected.library_name);
            assert_eq!(
                precomputed.defer_collection_sync,
                expected.defer_collection_sync
            );
            assert_eq!(
                precomputed.metadata_fetcher_order,
                expected.metadata_fetcher_order
            );
            assert_eq!(
                precomputed.image_fetcher_order,
                expected.image_fetcher_order
            );
            assert_eq!(
                precomputed.read_local_metadata,
                expected.read_local_metadata
            );
            assert_eq!(
                precomputed.save_local_metadata,
                expected.save_local_metadata
            );
        }

        let mut auto_opts = cache.options_for(&lib_opts, "Movies", true, "Movie");
        let replaced = vec![PathBuf::from("/movies/A/poster.jpg")];
        apply_item_scrape_flags(&mut auto_opts, true, true, true, false, &replaced);
        assert!(auto_opts.defer_collection_sync);
        assert!(auto_opts.force_title_search);
        assert!(!auto_opts.reuse_existing_canonical);
        assert!(auto_opts.save_local_metadata);
        assert!(auto_opts.replace_local_image_paths.is_empty());

        let mut local_only = cache.options_for(&lib_opts, "Movies", true, "Series");
        apply_item_scrape_flags(&mut local_only, false, true, true, false, &replaced);
        assert!(!local_only.defer_collection_sync);
        assert!(!local_only.force_title_search);
        assert!(!local_only.save_local_metadata);
        assert!(!local_only.read_local_metadata);
        assert_eq!(local_only.replace_local_image_paths, replaced);
    }
}
