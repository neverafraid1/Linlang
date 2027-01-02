//! Background extraction for Emby's video preview thumbnail task.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicI64, Ordering},
};
use std::time::Duration;
use tokio::time::Instant;

use super::{Analysis, AnalysisTaskScope};
use anyhow::{Result, anyhow, bail};
use emby_core::concurrency::lock_unpoisoned;
use emby_db::{
    models::MediaItemRow,
    repo::{items, libraries, tasks},
};
use emby_media::bif::BifGenerateParams;
use emby_media::local_file::{LocalProbeRootPolicy, open_media_in_policy};
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use tracing::{debug, warn};

use crate::runtime::MAX_LIBRARY_CHANGED_ITEM_IDS;
use emby_core::concurrency::ProgressThrottle;
use emby_core::library_options::library_option_bool;

const VIDEO_ITEM_TYPES: [&str; 3] = ["Movie", "Episode", "Video"];
const PREVIEW_QUERY_PAGE_SIZE: i64 = 100;
const CHAPTER_CACHE_FLUSH_INTERVAL: Duration = Duration::from_secs(15);

type PolicyCache = Mutex<HashMap<(i64, bool), Arc<LocalProbeRootPolicy>>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PreviewMode {
    Bif,
    ChapterMarkers,
}

impl PreviewMode {
    fn fields(self) -> items::MediaItemFields {
        items::MediaItemFields {
            images: false,
            chapters: self == Self::ChapterMarkers,
            ..items::MediaItemFields::BASIC
        }
    }
}

struct ChapterFlushState {
    updated_ids: Vec<i64>,
    last_flush: Instant,
}

struct ChapterFlushAccumulator {
    library_id: i64,
    inner: Mutex<ChapterFlushState>,
}

impl ChapterFlushAccumulator {
    fn new(library_id: i64) -> Self {
        Self {
            library_id,
            inner: Mutex::new(ChapterFlushState {
                updated_ids: Vec::new(),
                last_flush: Instant::now(),
            }),
        }
    }

    fn record_and_take_if_due(&self, item_id: i64) -> Option<Vec<i64>> {
        let mut guard = lock_unpoisoned(&self.inner);
        guard.updated_ids.push(item_id);
        if guard.updated_ids.len() >= MAX_LIBRARY_CHANGED_ITEM_IDS
            || guard.last_flush.elapsed() >= CHAPTER_CACHE_FLUSH_INTERVAL
        {
            guard.last_flush = Instant::now();
            Some(std::mem::take(&mut guard.updated_ids))
        } else {
            None
        }
    }

    async fn flush_remaining(&self, analysis: &Analysis) {
        let pending = std::mem::take(&mut lock_unpoisoned(&self.inner).updated_ids);
        if !pending.is_empty() {
            analysis
                .publish_chapter_changes(&pending, &[self.library_id.to_string()])
                .await;
        }
    }
}

/// Run the built-in `RefreshChapterImages` task for libraries that explicitly
/// opt into video preview extraction. This mirrors the native library-options
/// editor: ten-second previews produce BIF files; chapter-marker previews are
/// stored as individual chapter images.
pub async fn extract_video_preview_thumbnails(analysis: &Analysis, task_key: &str) -> Result<()> {
    extract_video_preview_thumbnails_with_scope(analysis, AnalysisTaskScope::Key(task_key), None)
        .await
}

/// Run `RefreshChapterImages` scoped to a specific [`tasks::ClaimedTaskRun`] so
/// progress updates and cancellation checks enforce `(key, started_at)` run identity.
pub async fn extract_video_preview_thumbnails_for_run(
    analysis: &Analysis,
    task_run: &tasks::ClaimedTaskRun,
) -> Result<()> {
    extract_video_preview_thumbnails_with_scope(analysis, AnalysisTaskScope::Run(task_run), None)
        .await
}

/// Variant of [`extract_video_preview_thumbnails_for_run`] accepting an optional
/// pre-registered run-scoped cancellation receiver.
pub async fn extract_video_preview_thumbnails_with_cancel_for_run(
    analysis: &Analysis,
    task_run: &tasks::ClaimedTaskRun,
    external_cancel_rx: Option<tokio::sync::watch::Receiver<bool>>,
) -> Result<()> {
    extract_video_preview_thumbnails_with_scope(
        analysis,
        AnalysisTaskScope::Run(task_run),
        external_cancel_rx,
    )
    .await
}

async fn count_video_preview_items(
    db: &emby_db::PgPool,
    libraries: &[(i64, PreviewMode)],
) -> Result<i64> {
    let mut total = 0i64;
    for &(library_id, _) in libraries {
        let count = items::query_items(
            db,
            &items::ItemQuery {
                library_id: Some(library_id),
                item_types: Some(VIDEO_ITEM_TYPES.into_iter().map(str::to_owned).collect()),
                is_folder: Some(false),
                limit: Some(0),
                ..Default::default()
            },
        )
        .await?
        .total_count;
        total = total.saturating_add(count);
    }
    Ok(total)
}

async fn extract_video_preview_thumbnails_with_scope(
    analysis: &Analysis,
    task_scope: AnalysisTaskScope<'_>,
    external_cancel_rx: Option<tokio::sync::watch::Receiver<bool>>,
) -> Result<()> {
    let (cancel_rx, _cancel_guard) = match external_cancel_rx {
        Some(rx) => (rx, None),
        None => {
            let (rx, guard) = analysis.jobs.register_task_cancellation(task_scope.key());
            (rx, Some(guard))
        }
    };
    if *cancel_rx.borrow() || task_scope.is_cancelling(&analysis.db).await? {
        return Ok(());
    }
    let Some(run_permit) = emby_core::concurrency::until_cancelled(
        Some(&cancel_rx),
        analysis.budget.video_preview_semaphore.acquire(),
    )
    .await
    else {
        return Ok(());
    };
    let _run_permit = run_permit.map_err(|_| anyhow!("video preview worker is unavailable"))?;
    if *cancel_rx.borrow() || task_scope.is_cancelling(&analysis.db).await? {
        return Ok(());
    }

    let libraries = libraries::get_all(&analysis.db)
        .await?
        .into_iter()
        .filter(|library| !library.is_virtual())
        .filter_map(|library| preview_mode(&library.options).map(|mode| (library.id, mode)))
        .collect::<Vec<_>>();
    if libraries.is_empty() {
        task_scope.set_progress(&analysis.db, 100.0).await?;
        return Ok(());
    }

    let total = count_video_preview_items(&analysis.db, &libraries).await?;
    if total == 0 {
        if !*cancel_rx.borrow() && !task_scope.is_cancelling(&analysis.db).await? {
            task_scope.set_progress(&analysis.db, 100.0).await?;
        }
        return Ok(());
    }
    if *cancel_rx.borrow() || task_scope.is_cancelling(&analysis.db).await? {
        return Ok(());
    }

    let concurrency = analysis.budget.analysis_gate.limit().clamp(1, 4);
    let processed = Arc::new(AtomicI64::new(0));
    let succeeded = Arc::new(AtomicI64::new(0));
    let failed = Arc::new(AtomicI64::new(0));
    let progress_throttle = ProgressThrottle::new();
    let policy_cache = PolicyCache::default();

    for (library_id, mode) in libraries {
        let chapter_flush = ChapterFlushAccumulator::new(library_id);
        let mut cursor = None;
        let mut loop_error: Option<anyhow::Error> = None;
        loop {
            if *cancel_rx.borrow() {
                break;
            }
            let page = match items::list_library_video_items_after(
                &analysis.db,
                library_id,
                &VIDEO_ITEM_TYPES,
                cursor,
                PREVIEW_QUERY_PAGE_SIZE,
                mode.fields(),
            )
            .await
            {
                Ok(page) => page,
                Err(error) => {
                    loop_error = Some(error.into());
                    break;
                }
            };
            if page.is_empty() {
                break;
            }
            let page_len = page.len() as i64;
            cursor = page.last().map(|row| row.id);
            let processed_ref = Arc::clone(&processed);
            let succeeded_ref = Arc::clone(&succeeded);
            let failed_ref = Arc::clone(&failed);
            let chapter_flush_ref = &chapter_flush;
            let policy_cache_ref = &policy_cache;
            stream::iter(page)
                .for_each_concurrent(concurrency, |row| {
                    let cancel_rx = cancel_rx.clone();
                    let processed = Arc::clone(&processed_ref);
                    let succeeded = Arc::clone(&succeeded_ref);
                    let failed = Arc::clone(&failed_ref);
                    let progress_throttle = &progress_throttle;
                    async move {
                        if *cancel_rx.borrow() {
                            return;
                        }
                        let outcome = extract_item_preview(
                            analysis,
                            &row,
                            mode,
                            Some(&cancel_rx),
                            policy_cache_ref,
                        )
                        .await;
                        if *cancel_rx.borrow() {
                            return;
                        }
                        match outcome {
                            Ok(chapters_changed) => {
                                succeeded.fetch_add(1, Ordering::Relaxed);
                                if chapters_changed
                                    && let Some(due_ids) =
                                        chapter_flush_ref.record_and_take_if_due(row.id)
                                {
                                    analysis.publish_chapter_changes(&due_ids, &[library_id.to_string()])
                                        .await;
                                }
                            }
                            Err(error) => {
                                failed.fetch_add(1, Ordering::Relaxed);
                                warn!(item_id = %row.id, "Video preview extraction failed: {error}");
                            }
                        }
                        let done = processed.fetch_add(1, Ordering::Relaxed) + 1;
                        // The count can change between pages. Publish 100% only
                        // after the final page and its chapter flush succeed.
                        if done < total {
                            super::report_progress(
                                &analysis.db,
                                task_scope,
                                done,
                                total,
                                progress_throttle,
                            )
                            .await;
                        }
                    }
                })
                .await;
            if page_len < PREVIEW_QUERY_PAGE_SIZE {
                break;
            }
        }
        chapter_flush.flush_remaining(analysis).await;
        if let Some(error) = loop_error {
            return Err(error);
        }
        if *cancel_rx.borrow() {
            break;
        }
    }
    if *cancel_rx.borrow() || task_scope.is_cancelling(&analysis.db).await? {
        return Ok(());
    }
    let failed_count = failed.load(Ordering::Relaxed);
    let succeeded_count = succeeded.load(Ordering::Relaxed);
    if failed_count > 0 && succeeded_count == 0 {
        bail!("Video preview extraction failed for all {failed_count} attempted items");
    }
    task_scope.set_progress(&analysis.db, 100.0).await?;
    Ok(())
}

/// Generate previews for just-discovered items when a library uses Emby's
/// "as a scheduled task and media added" mode. It intentionally does not
/// depend on metadata scraping: preview extraction is media work, not a
/// metadata-provider side effect.
pub async fn extract_new_video_previews(
    analysis: &Analysis,
    library_id: i64,
    item_ids: &[i64],
    cancel_rx: Option<tokio::sync::watch::Receiver<bool>>,
) -> Result<()> {
    let _run_permit = analysis
        .budget
        .video_preview_semaphore
        .acquire()
        .await
        .map_err(|_| anyhow!("video preview worker is unavailable"))?;
    if cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
        return Ok(());
    }
    let Some(library) = libraries::get_by_id(&analysis.db, library_id).await? else {
        return Ok(());
    };
    if library.is_virtual() {
        return Ok(());
    }
    let options = &library.options;
    if !library_option_bool(options, "ExtractChapterImagesDuringLibraryScan", false) {
        return Ok(());
    }
    let Some(mode) = preview_mode(options) else {
        return Ok(());
    };
    let concurrency = analysis.budget.analysis_gate.limit().clamp(1, 4);
    let chapter_flush = ChapterFlushAccumulator::new(library_id);
    let policy_cache = PolicyCache::default();
    let mut chunk_error: Option<anyhow::Error> = None;
    for ids in item_ids.chunks(256) {
        if cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
            break;
        }
        let rows: Vec<MediaItemRow> =
            match items::get_by_ids_projected(&analysis.db, ids, mode.fields()).await {
                Ok(fetched) => fetched
                    .into_iter()
                    .filter(|row| {
                        row.library_id == library_id
                            && !row.is_folder
                            && VIDEO_ITEM_TYPES
                                .iter()
                                .any(|item_type| row.r#type.eq_ignore_ascii_case(item_type))
                    })
                    .collect(),
                Err(error) => {
                    chunk_error = Some(error.into());
                    break;
                }
            };
        let chapter_flush_ref = &chapter_flush;
        let policy_cache_ref = &policy_cache;
        stream::iter(rows)
            .for_each_concurrent(concurrency, |row| {
                let cancel_rx = cancel_rx.clone();
                async move {
                    if cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                        return;
                    }
                    let outcome = extract_item_preview(
                        analysis,
                        &row,
                        mode,
                        cancel_rx.as_ref(),
                        policy_cache_ref,
                    )
                    .await;
                    if cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                        return;
                    }
                    match outcome {
                        Ok(true) => {
                            if let Some(due_ids) = chapter_flush_ref.record_and_take_if_due(row.id)
                            {
                                analysis.publish_chapter_changes(&due_ids, &[library_id.to_string()])
                                    .await;
                            }
                        }
                        Ok(false) => {}
                        Err(error) => {
                            warn!(item_id = %row.id, "Post-scan video preview extraction failed: {error}");
                        }
                    }
                }
            })
            .await;
    }
    chapter_flush.flush_remaining(analysis).await;
    if let Some(error) = chunk_error {
        return Err(error);
    }
    Ok(())
}

async fn authorize_preview_local_input(
    analysis: &Analysis,
    policy_cache: &PolicyCache,
    library_id: i64,
    is_local_strm: bool,
    input: &str,
) -> crate::AppResult<std::path::PathBuf> {
    let key = (library_id, is_local_strm);
    let cached = lock_unpoisoned(policy_cache).get(&key).cloned();
    let policy = match cached {
        Some(policy) => policy,
        None => {
            let loaded = Arc::new(
                crate::delivery::load_library_read_policy(
                    &analysis.db,
                    library_id,
                    is_local_strm,
                    analysis.cloud.as_deref(),
                    None,
                )
                .await?,
            );
            lock_unpoisoned(policy_cache)
                .entry(key)
                .or_insert_with(|| Arc::clone(&loaded))
                .clone()
        }
    };
    Ok(open_media_in_policy(Path::new(input), &policy)
        .await?
        .canonical_path)
}

async fn extract_item_preview(
    analysis: &Analysis,
    row: &MediaItemRow,
    mode: PreviewMode,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
    policy_cache: &PolicyCache,
) -> Result<bool> {
    let Some(input) = media_input(row) else {
        debug!(item_id = %row.id, "Skipping video preview extraction without a media path");
        return Ok(false);
    };
    if mode == PreviewMode::ChapterMarkers && chapters_already_extracted(row) {
        return Ok(false);
    }
    if mode == PreviewMode::Bif
        && emby_media::bif::cached_bif_asset_for_item(
            &analysis.config.cache_dir,
            row.id,
            row.content_revision,
            None,
        )
        .await
        .is_some()
    {
        return Ok(false);
    }
    let is_remote = emby_media::strm::is_remote_target(&input);
    let (allow_remote_strm, remote_strm_interval_ms) = {
        let rt = analysis.runtime_config.read().await;
        (
            rt.enhancements.extract_remote_strm_media_info,
            rt.enhancements.remote_strm_probe_interval_ms,
        )
    };
    if is_remote && !allow_remote_strm {
        debug!(
            item_id = %row.id,
            "Skipping remote STRM preview extraction while remote STRM probing is disabled"
        );
        return Ok(false);
    }
    let input = if is_remote {
        emby_media::strm::validate_remote_media_input(&input).map_err(|reason| anyhow!(reason))?;
        input
    } else {
        let is_local_strm = row.strm_target().is_some()
            || row
                .path
                .as_deref()
                .is_some_and(|p| emby_core::media_info::is_strm_file(Path::new(p)));
        let verified = authorize_preview_local_input(
            analysis,
            policy_cache,
            row.library_id,
            is_local_strm,
            &input,
        )
        .await
        .map_err(|error| anyhow!(error.to_string()))?;
        verified.to_string_lossy().into_owned()
    };

    let Some(permits) = emby_media::analysis::acquire(
        &analysis.budget.analysis_gate,
        &analysis.budget.io_semaphore,
        &analysis.budget.background_cpu_budget,
        &analysis.budget.remote_strm_throttle,
        is_remote.then_some(remote_strm_interval_ms),
        cancel_rx,
    )
    .await
    .map_err(|error| anyhow!(error))?
    else {
        return Ok(false);
    };
    let result = async {
        match mode {
            PreviewMode::Bif => emby_media::bif::ensure_bif_asset_for_item(BifGenerateParams {
                cache_dir: &analysis.config.cache_dir,
                ffmpeg_path: &analysis.config.ffmpeg_path,
                ffprobe_path: &analysis.config.ffprobe_path,
                item_id: row.id,
                content_revision: row.content_revision,
                media_input: &input,
                run_time_ticks: row.run_time_ticks,
                width_px: row.width,
                height_px: row.height,
                requested_width: None,
                cancel_rx,
            })
            .await
            .map(|_| false)
            .map_err(|error| anyhow!(error.to_string())),
            PreviewMode::ChapterMarkers => {
                extract_chapter_marker_images(analysis, row, &input, cancel_rx).await
            }
        }
    }
    .await;
    drop(permits);
    result
}

fn chapters_already_extracted(row: &MediaItemRow) -> bool {
    if row
        .extra_data
        .get("ChaptersProbedEmpty")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return true;
    }
    let Some(entries) = row.chapters.as_array() else {
        return false;
    };
    let mut chapter_count = 0usize;
    let mut chapter_with_tag_count = 0usize;
    for entry in entries {
        let is_chapter = entry
            .get("MarkerType")
            .and_then(Value::as_str)
            .map(|kind| kind.eq_ignore_ascii_case("Chapter"))
            .unwrap_or(true);
        if !is_chapter {
            continue;
        }
        chapter_count += 1;
        if entry
            .get("ImageTag")
            .and_then(Value::as_str)
            .is_some_and(|tag| !tag.trim().is_empty())
        {
            chapter_with_tag_count += 1;
        }
    }
    chapter_count > 0 && chapter_count == chapter_with_tag_count
}

async fn extract_chapter_marker_images(
    analysis: &Analysis,
    row: &MediaItemRow,
    input: &str,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
) -> Result<bool> {
    let existing = row
        .chapters
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|chapter| {
            Some((
                chapter.get("StartPositionTicks")?.as_i64()?,
                Path::new(chapter.get("ImagePath")?.as_str()?),
            ))
        })
        .collect();
    let chapters = emby_media::chapters::extract_chapter_images(
        &analysis.config.ffmpeg_path,
        Path::new(input),
        &analysis.config.ffprobe_path,
        &analysis.config.cache_dir,
        row.id,
        &existing,
        cancel_rx,
    )
    .await?;
    if cancel_rx.is_some_and(|rx| *rx.borrow()) {
        return Ok(false);
    }
    if chapters.is_empty() {
        emby_db::repo::items::mark_chapters_probed_empty(
            &analysis.db,
            row.id,
            row.content_revision,
        )
        .await?;
        return Ok(false);
    }
    let chapters = chapters
        .iter()
        .map(|chapter| {
            json!({
                "StartPositionTicks": chapter.start_position_ticks,
                "Name": chapter.title,
                "ImageTag": chapter.image_tag,
                "MarkerType": "Chapter",
                "ChapterIndex": chapter.index,
                "ImagePath": chapter.image_path.as_ref().map(|path| path.to_string_lossy().to_string()),
            })
        })
        .collect::<Vec<_>>();
    // Preserve IntroStart/IntroEnd/CreditsStart skip markers while replacing ordinary chapters.
    Ok(emby_db::repo::items::merge_chapter_images(
        &analysis.db,
        row.id,
        row.content_revision,
        &chapters,
    )
    .await?)
}

fn media_input(row: &MediaItemRow) -> Option<String> {
    row.play_path().map(str::to_owned)
}

fn preview_mode(options: &Value) -> Option<PreviewMode> {
    if !library_option_bool(options, "EnableChapterImageExtraction", false) {
        return None;
    }
    match options
        .get("ThumbnailImagesIntervalSeconds")
        .and_then(Value::as_i64)
        .unwrap_or(-1)
    {
        10 => Some(PreviewMode::Bif),
        -1 => Some(PreviewMode::ChapterMarkers),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{ChapterFlushAccumulator, MAX_LIBRARY_CHANGED_ITEM_IDS, PreviewMode, preview_mode};
    use serde_json::json;

    #[tokio::test(start_paused = true)]
    async fn chapter_batch_publishes_exact_ids_before_it_can_overflow() {
        let pending = ChapterFlushAccumulator::new(7);
        let ids: Vec<_> = (1..=MAX_LIBRARY_CHANGED_ITEM_IDS as i64).collect();
        let flushed: Vec<_> = ids
            .iter()
            .filter_map(|&id| pending.record_and_take_if_due(id))
            .flatten()
            .collect();
        assert_eq!(flushed, ids);
        assert!(pending.record_and_take_if_due(42).is_none());
        tokio::time::advance(super::CHAPTER_CACHE_FLUSH_INTERVAL).await;
        assert_eq!(pending.record_and_take_if_due(43), Some(vec![42, 43]));
    }

    #[test]
    fn preview_reads_only_load_chapters_for_chapter_extraction() {
        for mode in [PreviewMode::Bif, PreviewMode::ChapterMarkers] {
            let fields = mode.fields();
            assert_eq!(fields.chapters, mode == PreviewMode::ChapterMarkers);
            assert!(
                !fields.images && !fields.people && !fields.media_streams && !fields.media_sources
            );
        }
    }

    #[test]
    fn preview_mode_matches_emby_library_options() {
        assert_eq!(preview_mode(&json!({})), None);
        assert_eq!(
            preview_mode(&json!({
                "EnableChapterImageExtraction": false,
                "ThumbnailImagesIntervalSeconds": 10
            })),
            None
        );
        assert_eq!(
            preview_mode(&json!({
                "EnableChapterImageExtraction": true,
                "ThumbnailImagesIntervalSeconds": 10
            })),
            Some(PreviewMode::Bif)
        );
        assert_eq!(
            preview_mode(&json!({
                "EnableChapterImageExtraction": true,
                "ThumbnailImagesIntervalSeconds": -1
            })),
            Some(PreviewMode::ChapterMarkers)
        );
    }
}
