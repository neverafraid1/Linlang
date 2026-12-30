use super::Analysis;
use anyhow::{Result, anyhow};
use emby_core::library_options::library_option_bool;
use emby_db::repo::{items, libraries, tasks};
use emby_media::markers::{LinlangMediaRunner, SeasonGroups};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::watch;
use tracing::{info, warn};
struct CancellationMonitor(Option<tokio::task::JoinHandle<()>>);

impl CancellationMonitor {
    fn new(
        mut rx: watch::Receiver<bool>,
        already_cancelled: bool,
        cancelled: &Arc<AtomicBool>,
        cancel_tx: &watch::Sender<bool>,
    ) -> Self {
        let cancelled = Arc::clone(cancelled);
        let cancel_tx = cancel_tx.clone();
        let forward = move || {
            cancelled.store(true, Ordering::Relaxed);
            let _ = cancel_tx.send(true);
        };
        if already_cancelled {
            forward();
            return Self(None);
        }
        Self(Some(tokio::spawn(async move {
            if rx.wait_for(|is_cancelled| *is_cancelled).await.is_ok() {
                forward();
            }
        })))
    }
}

impl Drop for CancellationMonitor {
    fn drop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
        }
    }
}

/// Detect recurring audio openings and credits across each eligible TV season.
/// This runs entirely locally: FFmpeg decodes audio and Rust Chromaprint creates
/// the fingerprints, so no external marker service receives library paths.
pub async fn detect_intro_markers_for_task(
    analysis: &Analysis,
    library_scope: Option<i64>,
    task_key: Option<&str>,
) -> Result<()> {
    detect_intro_markers_scoped(analysis, library_scope, None, None, task_key).await
}

#[expect(
    clippy::cognitive_complexity,
    reason = "subproject-3: split episode selection and intro detection"
)]
pub async fn detect_intro_markers_scoped(
    analysis: &Analysis,
    library_scope: Option<i64>,
    series_scope: Option<&HashSet<i64>>,
    external_cancel_rx: Option<watch::Receiver<bool>>,
    task_key: Option<&str>,
) -> Result<()> {
    if series_scope.is_some_and(HashSet::is_empty) {
        return Ok(());
    }
    if external_cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
        return Ok(());
    }
    let _run_permit = analysis
        .budget
        .intro_detection_semaphore
        .acquire()
        .await
        .map_err(|_| anyhow!("intro detection worker is unavailable"))?;
    let enabled_libraries = libraries::get_all(&analysis.db)
        .await?
        .into_iter()
        .filter(|library| !library.is_virtual())
        .filter(|library| library.r#type.eq_ignore_ascii_case("tvshows"))
        .filter(|library| library_option_bool(&library.options, "EnableMarkerDetection", false))
        .filter(|library| library_scope.is_none_or(|id| id == library.id))
        .collect::<Vec<_>>();
    if enabled_libraries.is_empty() {
        return Ok(());
    }
    let (fingerprint_concurrency, allow_remote_strm, remote_strm_interval_ms) = {
        let rt = analysis.runtime_config.read().await;
        (
            rt.enhancements.marker_detection_concurrency.clamp(1, 4),
            rt.enhancements.extract_remote_strm_media_info,
            rt.enhancements.remote_strm_probe_interval_ms,
        )
    };
    let enabled_library_ids: Vec<i64> =
        enabled_libraries.iter().map(|library| library.id).collect();
    let mut series = items::list_marker_series(&analysis.db, &enabled_library_ids).await?;
    if let Some(scope) = series_scope {
        series.retain(|row| scope.contains(&row.id));
    }
    if series.is_empty() {
        if let Some(key) = task_key {
            let _ = tasks::set_progress_by_key(&analysis.db, key, 100.0).await;
        }
        return Ok(());
    }

    let cancelled = Arc::new(AtomicBool::new(false));
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let _external_cancel_monitor = if let Some(rx) = external_cancel_rx {
        let already_cancelled = *rx.borrow();
        CancellationMonitor::new(rx, already_cancelled, &cancelled, &cancel_tx)
    } else {
        CancellationMonitor(None)
    };
    let mut _task_cancel_guard = None;
    let _cancellation_monitor = if let Some(task_key) = task_key {
        let (task_rx, guard) = analysis.jobs.register_task_cancellation(task_key);
        _task_cancel_guard = Some(guard);
        // Perform one DB check after registering the watch channel so a cancel
        // request that arrived before registration is still observed.
        let already_cancelled = tasks_is_cancelling(&analysis.db, task_key).await?;
        CancellationMonitor::new(task_rx, already_cancelled, &cancelled, &cancel_tx)
    } else {
        CancellationMonitor(None)
    };
    let runner: Arc<LinlangMediaRunner> = Arc::new(LinlangMediaRunner {
        ffmpeg_path: analysis.config.ffmpeg_path.clone(),
        io_semaphore: Arc::clone(&analysis.budget.io_semaphore),
        background_cpu_budget: Arc::clone(&analysis.budget.background_cpu_budget),
        analysis_gate: Arc::clone(&analysis.budget.analysis_gate),
        remote_strm_throttle: Arc::clone(&analysis.budget.remote_strm_throttle),
        remote_strm_interval_ms,
        cancel_rx,
    });

    let total_series = series.len();
    for (series_index, series) in series.into_iter().enumerate() {
        if cancelled.load(Ordering::Relaxed) {
            break;
        }
        let episodes = items::list_marker_episodes(&analysis.db, series.id).await?;

        // Detection returns only the version ID. Keep the revision of the
        // actual input so a replacement during fingerprinting wins.
        let mut revisions = HashMap::with_capacity(episodes.len());
        let mut groups = SeasonGroups::default();
        for episode in episodes {
            let Some(stream_url) = episode
                .strm_target
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .or(episode.path)
            else {
                continue;
            };
            if !allow_remote_strm && emby_media::strm::is_remote_target(&stream_url) {
                continue;
            }

            let has_markers =
                episode.intro_end_ticks.is_some() || episode.credits_start_ticks.is_some();
            revisions.insert(episode.id, episode.content_revision);
            groups.add(
                episode.id,
                stream_url,
                episode.run_time_ticks.unwrap_or(0),
                episode.parent_index_number.unwrap_or(0),
                episode.index_number.unwrap_or(0),
                has_markers,
            );
        }
        let results = groups
            .detect(
                series.name,
                external_ids(&series.provider_ids, series.id),
                runner.clone(),
                cancelled.clone(),
                fingerprint_concurrency,
            )
            .await
            .map_err(|e| anyhow!("audio fingerprint pipeline: {e}"))?;
        let mut updated = Vec::new();
        for detected in results {
            let revision = revisions
                .get(&detected.item_id)
                .ok_or_else(|| anyhow!("marker result for unknown episode {}", detected.item_id))?;
            if items::merge_intro_markers(
                &analysis.db,
                detected.item_id,
                *revision,
                detected.intro,
                detected.credits,
            )
            .await?
            {
                updated.push(detected.item_id.to_string());
            }
        }
        if !updated.is_empty() {
            analysis.media_cache.invalidate_media_read_cache().await;
            for chunk in updated.chunks(1_000) {
                analysis.broadcast(chunk, &[]);
            }
            info!(
                count = updated.len(),
                "Persisted detected intro/outro markers"
            );
        }
        if let Some(key) = task_key {
            super::report_progress(
                &analysis.db,
                key,
                (series_index + 1) as i64,
                total_series as i64,
                None,
            )
            .await;
        }
    }
    if !cancelled.load(Ordering::Relaxed)
        && let Some(key) = task_key
        && let Err(error) = tasks::set_progress_by_key(&analysis.db, key, 100.0).await
    {
        warn!(task_key = key, %error, "Failed to finalize intro marker task progress");
    }
    Ok(())
}

pub(crate) async fn tasks_is_cancelling(
    pool: &emby_db::PgPool,
    task_key: &str,
) -> emby_db::DbResult<bool> {
    tasks::is_cancelling(pool, task_key).await
}

fn external_ids(provider_ids: &Value, series_id: i64) -> Vec<String> {
    let mut ids: Vec<String> = provider_ids
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(provider, value)| {
            let prefix = match provider.to_ascii_lowercase().as_str() {
                "tmdb" => "tmdb",
                "tvdb" => "tvdb",
                "imdb" => "imdb",
                _ => return None,
            };
            value
                .as_str()
                .filter(|id| !id.is_empty())
                .map(|id| format!("{prefix}://{id}"))
        })
        .collect();
    if ids.is_empty() {
        // butu uses this only to label the result. Linlang never sends it to a
        // provider and stores the markers against the episode UUID instead.
        ids.push(format!("tmdb://linlang-{series_id}"));
    }
    ids
}
