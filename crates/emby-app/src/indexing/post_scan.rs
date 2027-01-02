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
use emby_scraping::execution::{ScrapeMode, SingleScrapeDisposition};
use emby_scraping::scraper::ScrapeOutcome;
use emby_scraping::scraper::ScrapeRequest;
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, BufReader};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use super::scan::{LibraryScan, library_changed_item_ids, scan_is_cancelled};
use super::source::media_info_requires_background_probe;
use crate::analysis::{intro as intro_detection, previews as video_previews};
use crate::workers::{MAX_LIBRARY_CHANGED_ITEM_IDS, broadcast_library_changed};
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

    fn on_phase2_complete(&self) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;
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
    media_items: Vec<QueuedMetadataItem>,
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
    media_items: Vec<QueuedMetadataItem>,
    spool: Option<&mut tokio::fs::File>,
    concurrency: usize,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
    phase: MediaPhase,
    processing_tasks: &mut JoinSet<()>,
) -> anyhow::Result<()> {
    let limit = concurrency.clamp(1, 16);
    let mut pending_batch: Vec<QueuedMetadataItem> = Vec::with_capacity(POST_SCAN_LOAD_CHUNK);
    let mut spool_lines = spool.map(|file| BufReader::new(file).lines());
    // Filter before loading rows. A probe-only rescan must never schedule a
    // provider call or a durable scrape retry.
    let scheduled = |item: &QueuedMetadataItem| match phase {
        MediaPhase::Metadata => item.metadata != MetadataPlan::Skip,
        MediaPhase::Probe => item.probe != ProbePlan::Skip,
    };
    let mut media_iter = media_items.into_iter().filter(|item| scheduled(item));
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
                pending_batch.push(queued);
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
    hierarchy_items: Vec<QueuedMetadataItem>,
    concurrency: usize,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
) -> anyhow::Result<()> {
    let (series_items, season_items): (Vec<_>, Vec<_>) = hierarchy_items
        .into_iter()
        .partition(|item| item.item_type.eq_ignore_ascii_case("Series"));
    if !series_items.is_empty() && !media_phase_cancelled(cancel_rx) {
        run_media_phase(
            ops,
            series_items,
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
            season_items,
            None,
            concurrency,
            cancel_rx,
            MediaPhase::Metadata,
        )
        .await?;
    }
    Ok(())
}

fn probe_only_item(item: &QueuedMetadataItem) -> QueuedMetadataItem {
    QueuedMetadataItem {
        id: item.id,
        name: item.name.clone(),
        year: item.year,
        item_type: item.item_type.clone(),
        mediainfo_sidecar_path: item.mediainfo_sidecar_path.clone(),
        sibling_sidecar_checked: item.sibling_sidecar_checked,
        probe: item.probe,
        is_new: item.is_new,
        metadata: MetadataPlan::Skip,
        ..Default::default()
    }
}

fn split_media_for_phases(
    media_items: Vec<QueuedMetadataItem>,
    refresh_metadata: bool,
) -> (Vec<QueuedMetadataItem>, Vec<QueuedMetadataItem>) {
    if !refresh_metadata {
        let phase2 = media_items
            .into_iter()
            .filter(|item| item.probe != ProbePlan::Skip)
            .collect();
        return (Vec::new(), phase2);
    }
    let mut phase1 = Vec::with_capacity(media_items.len());
    let mut phase2 = Vec::new();
    for item in media_items {
        let needs_meta = item.metadata != MetadataPlan::Skip;
        let needs_probe = item.probe != ProbePlan::Skip;
        match (needs_meta, needs_probe) {
            (true, false) => phase1.push(item),
            (false, true) => phase2.push(item),
            (true, true) => {
                phase2.push(probe_only_item(&item));
                phase1.push(item);
            }
            (false, false) => {}
        }
    }
    (phase1, phase2)
}

/// Decouple metadata scraping (Phase 1) from slow background `ffprobe` work
/// (Phase 2) so cloud mounts with `media_info_concurrency = 1` never block
/// concurrent metadata enrichment or delay publishing scraped titles/artwork.
async fn run_two_phase_media<O: MediaPhaseOps>(
    ops: &Arc<O>,
    media_items: Vec<QueuedMetadataItem>,
    mut spool: Option<tokio::fs::File>,
    cfg: MediaPipelineConfig,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
) -> anyhow::Result<()> {
    let (phase1_items, phase2_items) = split_media_for_phases(media_items, cfg.refresh_metadata);
    if cfg.refresh_metadata && !media_phase_cancelled(cancel_rx) {
        run_media_phase(
            ops,
            phase1_items,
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
            phase2_items,
            spool.as_mut(),
            cfg.media_info_concurrency,
            cancel_rx,
            MediaPhase::Probe,
        )
        .await?;
        if !media_phase_cancelled(cancel_rx) {
            ops.on_phase2_complete().await?;
        }
    }
    Ok(())
}

struct LibraryScrapeLockGuard {
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
    scrape_queue_notify: Arc<tokio::sync::Notify>,
}

impl LibraryScrapeLockGuard {
    fn new(
        guard: tokio::sync::OwnedMutexGuard<()>,
        scrape_queue_notify: Arc<tokio::sync::Notify>,
    ) -> Self {
        Self {
            guard: Some(guard),
            scrape_queue_notify,
        }
    }
}

impl Drop for LibraryScrapeLockGuard {
    fn drop(&mut self) {
        if let Some(guard) = self.guard.take() {
            drop(guard);
            // Wake the event-driven resume worker AFTER releasing `LIBRARY_SCRAPES`
            // even if `PostScan` is cancelled or dropped mid-flight.
            self.scrape_queue_notify.notify_one();
        }
    }
}

#[derive(Default)]
struct ChangedVersionSet {
    seen: HashSet<i64>,
    ids: Vec<i64>,
    count: usize,
}

impl ChangedVersionSet {
    fn record(&mut self, version_id: i64) {
        if !self.seen.insert(version_id) {
            return;
        }
        self.count += 1;
        if self.ids.len() <= MAX_LIBRARY_CHANGED_ITEM_IDS {
            self.ids.push(version_id);
        }
    }

    fn is_empty(&self) -> bool {
        self.count == 0
    }
}

struct PostScanState {
    missing_parents: HashSet<PathBuf>,
    pending_new_entities: HashSet<i64>,
    deferred_edits: HashSet<i64>,
    suppressed_probe_notifications: HashSet<i64>,
    phase1_ready_notifications: Vec<(i64, String)>,
    phase2_ready_notifications: Vec<(i64, String)>,
    changed_versions: ChangedVersionSet,
    scrape_guard: Option<LibraryScrapeLockGuard>,
}

impl PostScanState {
    fn shared(pending_new_entities: HashSet<i64>) -> std::sync::Mutex<Self> {
        std::sync::Mutex::new(Self {
            pending_new_entities,
            missing_parents: HashSet::new(),
            deferred_edits: HashSet::new(),
            suppressed_probe_notifications: HashSet::new(),
            phase1_ready_notifications: Vec::new(),
            phase2_ready_notifications: Vec::new(),
            changed_versions: ChangedVersionSet::default(),
            scrape_guard: None,
        })
    }

    fn claim_notification(&mut self, entity_id: i64) -> bool {
        self.pending_new_entities.remove(&entity_id)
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
        let post = Arc::new(PostScan {
            scan: self,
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

    async fn on_phase2_complete(&self) -> anyhow::Result<()> {
        self.publish_post_probe_updates().await;
        Ok(())
    }
}

impl PostScan {
    fn release_scrape_guard(&self) {
        let guard = lock_unpoisoned(&self.tracking).scrape_guard.take();
        drop(guard);
    }

    fn record_catalog_change(&self, version_id: i64) {
        self.metadata_updated.store(true, Ordering::Release);
        lock_unpoisoned(&self.tracking)
            .changed_versions
            .record(version_id);
    }

    async fn publish_settled_stage(&self, phase1: bool) {
        let collections_synced = self.sync_collections().await;
        let was_updated = self.metadata_updated.swap(false, Ordering::AcqRel);
        let (changed, ready_notifications) = {
            let mut tracking = lock_unpoisoned(&self.tracking);
            let changed = std::mem::take(&mut tracking.changed_versions);
            let notifications = if phase1 {
                std::mem::take(&mut tracking.phase1_ready_notifications)
            } else {
                std::mem::take(&mut tracking.phase2_ready_notifications)
            };
            (changed, notifications)
        };
        let should_broadcast = collections_synced || !changed.is_empty();
        if was_updated || should_broadcast || !ready_notifications.is_empty() {
            self.scan
                .state
                .media_cache
                .invalidate_media_read_cache()
                .await;
        }
        if should_broadcast {
            let updated_ids = library_changed_item_ids(&changed.ids, changed.count);
            broadcast_library_changed(
                &self.scan.state,
                &[],
                &[],
                &updated_ids,
                &[self.scan.lib.id.to_string()],
            );
        }
        if !scan_is_cancelled(&self.scan.cancel_rx) {
            for (item_id, item_type) in ready_notifications {
                self.notify_new_item(item_id, &item_type).await;
            }
        }
    }

    async fn publish_phase1_metadata(&self) -> anyhow::Result<()> {
        self.release_scrape_guard();
        self.publish_settled_stage(true).await;
        Ok(())
    }

    async fn publish_post_probe_updates(&self) {
        self.publish_settled_stage(false).await;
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
            lock_unpoisoned(&self.tracking).scrape_guard = Some(LibraryScrapeLockGuard::new(
                guard,
                Arc::clone(&state.indexing.scrape_queue_notify),
            ));
        }
        // Even a failed batch may follow committed ones. Always release the
        // library and wake the resume worker before propagating the error.
        let captured_ids = work.captured_ids.take();
        let media_result = async {
            if self.scan.refresh_metadata {
                let local_edits = self.persist_work(&mut work).await?;
                let hierarchy_items = std::mem::take(&mut work.hierarchy_items);
                lock_unpoisoned(&self.tracking).deferred_edits = local_edits;
                run_hierarchy_phases(
                    self,
                    hierarchy_items,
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
        self.publish_post_probe_updates().await;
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
        let refresh_metadata = self.scan.refresh_metadata;
        let skip_both: Vec<(i64, String)> = media_items
            .iter()
            .filter(|item| {
                item.is_new
                    && item.probe == ProbePlan::Skip
                    && (!refresh_metadata || item.metadata == MetadataPlan::Skip)
            })
            .map(|item| (item.id, item.item_type.clone()))
            .collect();
        if !skip_both.is_empty() {
            lock_unpoisoned(&self.tracking)
                .phase2_ready_notifications
                .extend(skip_both);
        }
        let enhancements = &self.scan.enhancements;
        run_two_phase_media(
            self,
            media_items,
            spool,
            MediaPipelineConfig {
                refresh_metadata,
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
        let disposition = self.scrape_item(&queued, stored_path.as_deref()).await;
        if !queued.is_new {
            return;
        }
        match disposition {
            SingleScrapeDisposition::DeferredToRetryQueue => {
                lock_unpoisoned(&self.tracking)
                    .suppressed_probe_notifications
                    .insert(queued.id);
            }
            SingleScrapeDisposition::SkippedOrCancelled => {
                lock_unpoisoned(&self.tracking)
                    .suppressed_probe_notifications
                    .insert(queued.id);
            }
            SingleScrapeDisposition::Ready { .. } => {
                if !scan_is_cancelled(cancel_rx) && queued.probe == ProbePlan::Skip {
                    lock_unpoisoned(&self.tracking)
                        .phase1_ready_notifications
                        .push((queued.id, queued.item_type));
                }
            }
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
        if !scan_is_cancelled(cancel_rx) && queued.is_new {
            let mut tracking = lock_unpoisoned(&self.tracking);
            if !tracking.suppressed_probe_notifications.contains(&queued.id) {
                tracking
                    .phase2_ready_notifications
                    .push((queued.id, queued.item_type));
            }
        }
    }

    async fn should_skip_already_probed_version(
        &self,
        queued: &QueuedMetadataItem,
        stored_row: &MediaItemRow,
    ) -> bool {
        if self.scan.refresh_metadata && queued.probe == ProbePlan::Live {
            return false;
        }
        let fields = items::MediaItemFields {
            images: false,
            media_streams: true,
            ..items::MediaItemFields::BASIC
        };
        match items::get_by_id_projected(&self.scan.state.db, queued.id, fields).await {
            Ok(Some(fresh)) => {
                fresh.content_revision == stored_row.content_revision
                    && !emby_library::source::media_streams_are_missing(&fresh.media_streams)
            }
            Ok(None) => true,
            Err(error) => {
                warn!(
                    item_id = queued.id,
                    %error,
                    "Failed to recheck media_streams under item probe lock"
                );
                false
            }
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
        let Some(_item_probe_guard) = until_cancelled(
            self.scan.cancel_rx.as_ref(),
            crate::media_probe::lock_item_probe(queued.id),
        )
        .await
        else {
            return;
        };
        if self
            .should_skip_already_probed_version(queued, stored_row)
            .await
        {
            debug!(
                item_id = queued.id,
                "Skipping background probe after concurrent on-demand probe populated media_streams"
            );
            return;
        }
        let known_sibling_sidecar = queued
            .sibling_sidecar_checked
            .then_some(queued.mediainfo_sidecar_path.as_deref());
        let cloud = self.scan.state.indexing.cloud.clone();
        let direct_link = state.streams.direct_link();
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
                direct_link: direct_link.as_deref(),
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
                Ok(true) => {
                    self.record_catalog_change(stored_row.id);
                    info!("Probed media info for '{name}'");
                }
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

    async fn record_scrape_outcome(&self, item_id: i64, item_type: &str, outcome: &ScrapeOutcome) {
        if !outcome.catalog_changed() {
            return;
        }
        self.record_catalog_change(item_id);
        if let ScrapeOutcome::Updated {
            tmdb_collection_id: Some(collection_id),
            tmdb_collection_name,
            ..
        } = outcome
            && self.scan.defer_movie_collection_sync
            && item_type.eq_ignore_ascii_case("Movie")
        {
            let mut guard = self.touched_tmdb_collections.lock().await;
            guard
                .entry(collection_id.clone())
                .and_modify(|existing| {
                    if existing.is_none() && tmdb_collection_name.is_some() {
                        *existing = tmdb_collection_name.clone();
                    }
                })
                .or_insert_with(|| tmdb_collection_name.clone());
        }
    }

    async fn scrape_item(
        &self,
        queued: &QueuedMetadataItem,
        stored_path: Option<&str>,
    ) -> SingleScrapeDisposition {
        let state = &self.scan.state;
        let item_id = queued.id;
        let name = &queued.name;
        let item_type = &queued.item_type;
        let mut scrape_opts = self.scan.scrape_plan.for_item_type(item_type);

        // Explicit edits must be read even if the canonical work is complete.
        // A due scrape reads them once alongside any missing metadata. During
        // remote backoff only the changed paths participate in the import.
        let edited_nfo = queued
            .nfo_path
            .as_deref()
            .filter(|path| self.scan.changed_sidecars.contains(*path));
        let edited_images = &queued.replace_local_image_paths;
        let edited = edited_nfo.is_some() || !edited_images.is_empty();
        let deferred_edit = edited
            && lock_unpoisoned(&self.tracking)
                .deferred_edits
                .contains(&item_id);
        let automatic = queued.metadata == MetadataPlan::Scrape && !deferred_edit;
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
            return if scrape_mode == ScrapeMode::Queued || deferred_edit {
                self.queued_disposition_if_unsettled(item_id).await
            } else {
                SingleScrapeDisposition::Ready {
                    changed: false,
                    outcome: None,
                }
            };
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
            .scrape_single_item(request, scrape_mode, self.scan.cancel_rx.as_ref())
            .await
        {
            Ok(disposition) => {
                if let Some(outcome) = disposition.outcome() {
                    self.record_scrape_outcome(item_id, item_type, outcome)
                        .await;
                }
                if (scrape_mode == ScrapeMode::Queued || deferred_edit)
                    && matches!(disposition, SingleScrapeDisposition::Ready { .. })
                    && self.has_unsettled_queue_row(item_id).await
                {
                    SingleScrapeDisposition::DeferredToRetryQueue
                } else {
                    disposition
                }
            }
            Err(e) => {
                warn!("Scrape failed for '{name}': {e}");
                if scrape_mode == ScrapeMode::Queued || deferred_edit {
                    self.queued_disposition_if_unsettled(item_id).await
                } else {
                    SingleScrapeDisposition::Ready {
                        changed: false,
                        outcome: None,
                    }
                }
            }
        }
    }

    async fn has_unsettled_queue_row(&self, item_id: i64) -> bool {
        !matches!(
            emby_db::repo::scrape_tracking::queue_row_snapshot(&self.scan.state.db, item_id).await,
            Ok(None)
        )
    }

    async fn queued_disposition_if_unsettled(&self, item_id: i64) -> SingleScrapeDisposition {
        if self.has_unsettled_queue_row(item_id).await {
            SingleScrapeDisposition::DeferredToRetryQueue
        } else {
            SingleScrapeDisposition::Ready {
                changed: false,
                outcome: None,
            }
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

    async fn sync_collections(&self) -> bool {
        if !self.scan.defer_movie_collection_sync || scan_is_cancelled(&self.scan.cancel_rx) {
            return false;
        }
        let lib = &self.scan.lib;
        let opts = &self.scan.opts;
        let metadata_lang = &self.scan.metadata_lang;
        let collections: Vec<_> = self.touched_tmdb_collections.lock().await.drain().collect();
        if collections.is_empty() {
            return false;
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
        let mut synced_any = false;
        for (collection_tmdb_id, fallback_name) in collections {
            if scan_is_cancelled(&self.scan.cancel_rx) {
                break;
            }
            match emby_scraping::scraper::sync_library_tmdb_collection(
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
                Ok(()) => synced_any = true,
                Err(error) => {
                    if error.chain().any(|cause| {
                        cause
                            .downcast_ref::<emby_metadata::MetadataError>()
                            .is_some_and(emby_metadata::MetadataError::is_cancelled)
                    }) {
                        break;
                    }
                    warn!(
                        collection_tmdb_id,
                        "Failed to sync automatic TMDB collection for library '{}': {error}",
                        lib.name
                    );
                }
            }
        }
        synced_any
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
        rows: std::sync::Mutex<HashMap<i64, MockRow>>,
        deferred_scrape_ids: HashSet<i64>,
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
        fn new(_refresh_metadata: bool, entity_map: &[(i64, i64)], new_entities: &[i64]) -> Self {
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
                rows: std::sync::Mutex::new(rows),
                deferred_scrape_ids: HashSet::new(),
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

        fn emit_ready_notifications(&self, ready: Vec<(i64, String)>, stage: &'static str) {
            for (item_id, _) in ready {
                let entity_id = self
                    .rows
                    .lock()
                    .unwrap()
                    .get(&item_id)
                    .map(|row| row.entity_id);
                if let Some(entity_id) = entity_id
                    && lock_unpoisoned(&self.tracking).claim_notification(entity_id)
                {
                    self.notified_events
                        .lock()
                        .unwrap()
                        .push((entity_id, stage));
                }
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
            if queued.is_new {
                if self.deferred_scrape_ids.contains(&queued.id) {
                    lock_unpoisoned(&self.tracking)
                        .suppressed_probe_notifications
                        .insert(queued.id);
                } else if queued.probe == ProbePlan::Skip {
                    lock_unpoisoned(&self.tracking)
                        .phase1_ready_notifications
                        .push((queued.id, queued.item_type));
                }
            }
            if let Some(cancel_tx) = self.cancel_on_first_scrape.as_ref() {
                let _ = cancel_tx.send(true);
            }
            self.active_scrapes.fetch_sub(1, Ordering::AcqRel);
        }

        fn on_phase1_complete(
            &self,
        ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send {
            self.timeline.lock().unwrap().push("publish");
            let ready =
                std::mem::take(&mut lock_unpoisoned(&self.tracking).phase1_ready_notifications);
            self.emit_ready_notifications(ready, "phase1_publish");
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
            if queued.is_new {
                let mut tracking = lock_unpoisoned(&self.tracking);
                if !tracking.suppressed_probe_notifications.contains(&queued.id) {
                    tracking
                        .phase2_ready_notifications
                        .push((queued.id, queued.item_type));
                }
            }
            self.active_probes.fetch_sub(1, Ordering::AcqRel);
        }

        fn on_phase2_complete(
            &self,
        ) -> impl std::future::Future<Output = anyhow::Result<()>> + Send {
            let ready =
                std::mem::take(&mut lock_unpoisoned(&self.tracking).phase2_ready_notifications);
            self.emit_ready_notifications(ready, "phase2_publish");
            async { Ok(()) }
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
            items,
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
            vec![probe, local],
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
                items,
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
            work.media_items,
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
                items.clone(),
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
            assert_eq!(
                notified,
                vec![(100, "phase2_publish"), (200, "phase2_publish")]
            );
            assert_eq!(
                ops.scraped_ids.lock().unwrap().len(),
                if refresh_metadata { 5 } else { 0 }
            );
            assert_eq!(ops.probed_ids.lock().unwrap().len(), 5);
        }
        Ok(())
    }

    #[tokio::test]
    async fn deferred_scrape_suppresses_post_scan_notification_while_probe_skip_publishes_after_phase1()
    -> anyhow::Result<()> {
        let mut deferred_ep = queued_episode(1, true);
        deferred_ep.probe = ProbePlan::Resolve;
        let mut probe_skip_ep = queued_episode(2, true);
        probe_skip_ep.probe = ProbePlan::Skip;
        let probed_ready_ep = queued_episode(3, true);

        let entities = [(1, 100), (2, 200), (3, 300)];
        let mut mock = MockPostScan::new(true, &entities, &[100, 200, 300]);
        mock.deferred_scrape_ids.insert(1);
        let ops = Arc::new(mock);

        run_two_phase_media(
            &ops,
            vec![deferred_ep, probe_skip_ep, probed_ready_ep],
            None,
            MediaPipelineConfig {
                refresh_metadata: true,
                metadata_scrape_concurrency: 2,
                media_info_concurrency: 1,
            },
            None,
        )
        .await?;

        // Deferred item 1 STILL probed its streams in Phase 2, but NEVER consumed entity 100's notification.
        assert_eq!(*ops.probed_ids.lock().unwrap(), vec![1, 3]);
        assert_eq!(
            *ops.notified_events.lock().unwrap(),
            vec![(200, "phase1_publish"), (300, "phase2_publish")]
        );
        assert!(
            lock_unpoisoned(&ops.tracking)
                .pending_new_entities
                .contains(&100),
            "deferred entity must remain unclaimed for ScrapeHooks::batch_settled"
        );
        Ok(())
    }

    #[tokio::test]
    async fn library_scrape_lock_guard_releases_mutex_before_waking_resume_on_normal_and_drop_exit()
    {
        let lock = emby_scraping::resume::LIBRARY_SCRAPES.lock_for(-92_401);
        let notify = Arc::new(tokio::sync::Notify::new());

        // 1. Explicit release via `PostScanState.scrape_guard.take()`.
        let waited = notify.notified();
        tokio::pin!(waited);
        waited.as_mut().enable();
        let guard = lock.clone().lock_owned().await;
        let state = PostScanState::shared(HashSet::new());
        lock_unpoisoned(&state).scrape_guard =
            Some(LibraryScrapeLockGuard::new(guard, Arc::clone(&notify)));
        assert!(lock.try_lock().is_err());
        let taken = lock_unpoisoned(&state).scrape_guard.take();
        drop(taken);
        assert!(futures_util::poll!(&mut waited).is_ready());
        assert!(
            lock.try_lock().is_ok(),
            "mutex must already be unlocked when wakeup fires"
        );

        // 2. Implicit Drop on early return / cancellation without explicit `release_scrape_guard()`.
        let waited2 = notify.notified();
        tokio::pin!(waited2);
        waited2.as_mut().enable();
        let guard2 = lock.clone().lock_owned().await;
        {
            let _aborted = LibraryScrapeLockGuard::new(guard2, Arc::clone(&notify));
            assert!(lock.try_lock().is_err());
        }
        assert!(futures_util::poll!(&mut waited2).is_ready());
        assert!(lock.try_lock().is_ok());
    }

    #[test]
    fn changed_version_set_deduplicates_and_degrades_past_ws_cap() {
        let mut set = ChangedVersionSet::default();
        assert!(set.is_empty());
        for id in 1..=MAX_LIBRARY_CHANGED_ITEM_IDS as i64 {
            set.record(id);
            set.record(id); // duplicate ignored
        }
        assert_eq!(set.count, MAX_LIBRARY_CHANGED_ITEM_IDS);
        assert_eq!(
            library_changed_item_ids(&set.ids, set.count).len(),
            MAX_LIBRARY_CHANGED_ITEM_IDS
        );

        set.record(MAX_LIBRARY_CHANGED_ITEM_IDS as i64 + 1);
        assert_eq!(set.count, MAX_LIBRARY_CHANGED_ITEM_IDS + 1);
        assert!(
            library_changed_item_ids(&set.ids, set.count).is_empty(),
            "exceeding MAX_LIBRARY_CHANGED_ITEM_IDS must degrade cleanly to library-level refresh"
        );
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
            items,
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
            run_hierarchy_phases(&ops, interleaved, 3, None),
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
            items,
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
    fn precomputed_scrape_plan_matches_library_options_and_applies_dynamic_flags()
    -> anyhow::Result<()> {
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
        let plan = emby_scraping::LibraryScrapePlan::from_library_options(&lib_opts)?
            .with_scan_context("Movies", true);

        for item_type in [
            "Movie",
            "Series",
            "Season",
            "Episode",
            "Video",
            "MusicVideo",
        ] {
            let precomputed = plan.for_item_type(item_type);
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

        let mut auto_opts = plan.for_item_type("Movie");
        let replaced = vec![PathBuf::from("/movies/A/poster.jpg")];
        apply_item_scrape_flags(&mut auto_opts, true, true, true, false, &replaced);
        assert!(auto_opts.defer_collection_sync);
        assert!(auto_opts.force_title_search);
        assert!(!auto_opts.reuse_existing_canonical);
        assert!(auto_opts.save_local_metadata);
        assert!(auto_opts.replace_local_image_paths.is_empty());

        let mut local_only = plan.for_item_type("Series");
        apply_item_scrape_flags(&mut local_only, false, true, true, false, &replaced);
        assert!(!local_only.defer_collection_sync);
        assert!(!local_only.force_title_search);
        assert!(!local_only.save_local_metadata);
        assert!(!local_only.read_local_metadata);
        assert_eq!(local_only.replace_local_image_paths, replaced);
        Ok(())
    }
}
