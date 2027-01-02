use super::{Analysis, AnalysisTaskScope};
use anyhow::{Result, anyhow};
use emby_core::library_options::library_option_bool;
use emby_db::repo::{items, libraries, tasks};
use emby_media::local_file::{LocalProbeRootPolicy, open_media_in_policy};
use emby_media::markers::{LinlangMediaRunner, SeasonGroups};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap, HashSet, hash_map::Entry},
    path::Path,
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
    detect_intro_markers_with_scope(
        analysis,
        library_scope,
        None,
        None,
        task_key.map(AnalysisTaskScope::Key),
    )
    .await
}

/// Detect intro/credits markers scoped to a specific [`tasks::ClaimedTaskRun`]
/// so progress updates and cancellation checks enforce `(key, started_at)` run identity.
pub async fn detect_intro_markers_for_run(
    analysis: &Analysis,
    library_scope: Option<i64>,
    task_run: &tasks::ClaimedTaskRun,
) -> Result<()> {
    detect_intro_markers_with_scope(
        analysis,
        library_scope,
        None,
        None,
        Some(AnalysisTaskScope::Run(task_run)),
    )
    .await
}

pub async fn detect_intro_markers_scoped(
    analysis: &Analysis,
    library_scope: Option<i64>,
    series_scope: Option<&HashSet<i64>>,
    external_cancel_rx: Option<watch::Receiver<bool>>,
    task_key: Option<&str>,
) -> Result<()> {
    detect_intro_markers_with_scope(
        analysis,
        library_scope,
        series_scope,
        external_cancel_rx,
        task_key.map(AnalysisTaskScope::Key),
    )
    .await
}

pub async fn detect_intro_markers_scoped_for_run(
    analysis: &Analysis,
    library_scope: Option<i64>,
    series_scope: Option<&HashSet<i64>>,
    external_cancel_rx: Option<watch::Receiver<bool>>,
    task_run: Option<&tasks::ClaimedTaskRun>,
) -> Result<()> {
    detect_intro_markers_with_scope(
        analysis,
        library_scope,
        series_scope,
        external_cancel_rx,
        task_run.map(AnalysisTaskScope::Run),
    )
    .await
}

async fn detect_intro_markers_with_scope(
    analysis: &Analysis,
    library_scope: Option<i64>,
    series_scope: Option<&HashSet<i64>>,
    external_cancel_rx: Option<watch::Receiver<bool>>,
    task_scope: Option<AnalysisTaskScope<'_>>,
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
    let series =
        items::list_marker_series(&analysis.db, &enabled_library_ids, series_scope).await?;
    if series.is_empty() {
        if let Some(scope) = task_scope
            && !scope.is_cancelling(&analysis.db).await?
        {
            scope.set_progress(&analysis.db, 100.0).await?;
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
    let _cancellation_monitor = if let Some(scope) = task_scope {
        let (task_rx, guard) = analysis.jobs.register_task_cancellation(scope.key());
        _task_cancel_guard = Some(guard);
        // Perform one DB check after registering the watch channel so a cancel
        // request or superseding run before registration is still observed.
        let already_cancelled = scope.is_cancelling(&analysis.db).await?;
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
    let progress = emby_core::concurrency::ProgressThrottle::new();
    let mut policy_cache: HashMap<(i64, bool), LocalProbeRootPolicy> = HashMap::new();
    for (series_index, series) in series.into_iter().enumerate() {
        if cancelled.load(Ordering::Relaxed) {
            break;
        }
        let episodes = items::list_marker_episodes(&analysis.db, series.id).await?;
        let (revisions, groups) = collect_authorized_season_groups(
            analysis,
            episodes,
            allow_remote_strm,
            &cancelled,
            &mut policy_cache,
        )
        .await;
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
        // Each episode commits independently. Publish already committed changes
        // even if the next episode fails or detection is cancelled.
        let result = async {
            for detected in results {
                if cancelled.load(Ordering::Relaxed) {
                    break;
                }
                let revision = revisions.get(&detected.item_id).ok_or_else(|| {
                    anyhow!("marker result for unknown episode {}", detected.item_id)
                })?;
                if items::merge_intro_markers(
                    &analysis.db,
                    detected.item_id,
                    *revision,
                    detected.intro,
                    detected.credits,
                )
                .await?
                {
                    updated.push(detected.item_id);
                }
            }
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if !updated.is_empty() {
            analysis.publish_chapter_changes(&updated, &[]).await;
            info!(
                count = updated.len(),
                "Persisted detected intro/outro markers"
            );
        }
        result?;
        if let Some(scope) = task_scope
            && !cancelled.load(Ordering::Relaxed)
        {
            super::report_progress(
                &analysis.db,
                scope,
                (series_index + 1) as i64,
                total_series as i64,
                &progress,
            )
            .await;
        }
    }
    Ok(())
}

struct MarkerEpisodeCandidate {
    id: i64,
    library_id: i64,
    content_revision: i64,
    raw_input: String,
    is_local_strm: bool,
    run_time_ticks: i64,
    season: i32,
    episode_number: i32,
    has_markers: bool,
}

async fn authorize_local_marker_episode(
    analysis: &Analysis,
    candidate: &MarkerEpisodeCandidate,
    policy_cache: &mut HashMap<(i64, bool), LocalProbeRootPolicy>,
) -> crate::AppResult<std::path::PathBuf> {
    let policy = match policy_cache.entry((candidate.library_id, candidate.is_local_strm)) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(entry) => {
            let loaded = crate::delivery::load_library_read_policy(
                &analysis.db,
                candidate.library_id,
                candidate.is_local_strm,
                analysis.cloud.as_deref(),
                None,
            )
            .await?;
            entry.insert(loaded)
        }
    };
    Ok(
        open_media_in_policy(Path::new(&candidate.raw_input), policy)
            .await?
            .canonical_path,
    )
}

async fn authorize_marker_episode(
    analysis: &Analysis,
    candidate: &MarkerEpisodeCandidate,
    policy_cache: &mut HashMap<(i64, bool), LocalProbeRootPolicy>,
) -> Option<String> {
    if emby_media::strm::is_remote_target(&candidate.raw_input) {
        if let Err(reason) = emby_media::strm::validate_remote_media_input(&candidate.raw_input) {
            warn!(
                episode_id = candidate.id,
                %reason,
                "Skipping episode with invalid remote URL during intro detection"
            );
            return None;
        }
        return Some(candidate.raw_input.clone());
    }
    match authorize_local_marker_episode(analysis, candidate, policy_cache).await {
        Ok(verified) => Some(verified.to_string_lossy().into_owned()),
        Err(error) => {
            warn!(
                episode_id = candidate.id,
                %error,
                "Skipping unauthorized or inaccessible local episode during intro detection"
            );
            None
        }
    }
}

async fn collect_authorized_season_groups(
    analysis: &Analysis,
    episodes: Vec<items::MarkerEpisodeRow>,
    allow_remote_strm: bool,
    cancelled: &AtomicBool,
    policy_cache: &mut HashMap<(i64, bool), LocalProbeRootPolicy>,
) -> (HashMap<i64, i64>, SeasonGroups) {
    let mut by_season: BTreeMap<i32, Vec<MarkerEpisodeCandidate>> = BTreeMap::new();
    for episode in episodes {
        let ticks = episode.run_time_ticks.unwrap_or(0);
        if ticks / 10_000 <= 0 {
            continue;
        }
        let strm_target = episode
            .strm_target
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        let has_strm_target = strm_target.is_some();
        let path_is_strm = episode
            .path
            .as_deref()
            .is_some_and(|p| emby_core::media_info::is_strm_file(Path::new(p)));
        let Some(raw_input) = strm_target.or(episode.path) else {
            continue;
        };
        let is_remote = emby_media::strm::is_remote_target(&raw_input);
        if !allow_remote_strm && is_remote {
            continue;
        }
        let season = episode.parent_index_number.unwrap_or(0);
        let has_markers =
            episode.intro_end_ticks.is_some() || episode.credits_start_ticks.is_some();
        by_season
            .entry(season)
            .or_default()
            .push(MarkerEpisodeCandidate {
                id: episode.id,
                library_id: episode.library_id,
                content_revision: episode.content_revision,
                raw_input,
                is_local_strm: !is_remote && (has_strm_target || path_is_strm),
                run_time_ticks: ticks,
                season,
                episode_number: episode.index_number.unwrap_or(0),
                has_markers,
            });
    }

    // Detection returns only the version ID. Keep the revision of the
    // actual input so a replacement during fingerprinting wins.
    let mut revisions = HashMap::new();
    let mut groups = SeasonGroups::default();
    for candidates in by_season.into_values() {
        // Skip seasons with fewer than 2 episodes or where every episode
        // already has markers before touching any local media paths on disk.
        if candidates.len() < 2 || !candidates.iter().any(|candidate| !candidate.has_markers) {
            continue;
        }
        for candidate in candidates {
            if cancelled.load(Ordering::Relaxed) {
                return (revisions, groups);
            }
            let Some(verified_input) =
                authorize_marker_episode(analysis, &candidate, policy_cache).await
            else {
                continue;
            };
            revisions.insert(candidate.id, candidate.content_revision);
            groups.add(
                candidate.id,
                verified_input,
                candidate.run_time_ticks,
                candidate.season,
                candidate.episode_number,
                candidate.has_markers,
            );
        }
    }
    (revisions, groups)
}

pub(crate) async fn tasks_is_cancelling(
    pool: &emby_db::PgPool,
    task_key: &str,
) -> emby_db::DbResult<bool> {
    tasks::is_cancelling(pool, task_key).await
}

pub(crate) async fn tasks_is_run_cancelling(
    pool: &emby_db::PgPool,
    task_run: &tasks::ClaimedTaskRun,
) -> emby_db::DbResult<bool> {
    tasks::is_run_cancelling_or_superseded(pool, task_run).await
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
