//! Application execution routes and the server-owned scan and media operations.

use std::sync::Arc;

use super::TaskContext;
use crate::error::{AppError, AppResult};
use crate::runtime::TaskCancellationGuard;
use emby_db::repo::tasks::{self, ClaimedTaskRun};
use futures_util::future::BoxFuture;
use tokio::sync::watch;
use tracing::{info, warn};

use crate::scrobble::{
    ScrobbleProvider, ScrobbleState, SyncDirection, run_scheduled_provider_sync,
};

pub trait ScanHandle: Send + Sync {
    fn refresh_library(
        &self,
        cancel_rx: watch::Receiver<bool>,
    ) -> BoxFuture<'_, Result<(), String>>;
}

pub trait BackgroundTaskHooks: Send + Sync {
    fn detect_markers(&self) -> BoxFuture<'_, Result<(), String>>;
    fn refresh_chapter_images(&self) -> BoxFuture<'_, Result<(), String>>;
    fn refresh_recent_episodes(&self) -> BoxFuture<'_, Result<(), String>>;

    fn detect_markers_for_run<'a>(
        &'a self,
        _run: &'a ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        self.detect_markers()
    }

    fn refresh_chapter_images_for_run<'a>(
        &'a self,
        _run: &'a ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        self.refresh_chapter_images()
    }

    fn refresh_recent_episodes_for_run<'a>(
        &'a self,
        _run: &'a ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        self.refresh_recent_episodes()
    }
}

pub struct RunScopedBackgroundJobs(pub crate::analysis::BackgroundJobs);

impl BackgroundTaskHooks for RunScopedBackgroundJobs {
    fn detect_markers(&self) -> BoxFuture<'_, Result<(), String>> {
        BackgroundTaskHooks::detect_markers(&self.0)
    }

    fn refresh_chapter_images(&self) -> BoxFuture<'_, Result<(), String>> {
        BackgroundTaskHooks::refresh_chapter_images(&self.0)
    }

    fn refresh_recent_episodes(&self) -> BoxFuture<'_, Result<(), String>> {
        BackgroundTaskHooks::refresh_recent_episodes(&self.0)
    }

    fn detect_markers_for_run<'a>(
        &'a self,
        run: &'a ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        self.0.detect_markers_for_run(run)
    }

    fn refresh_chapter_images_for_run<'a>(
        &'a self,
        run: &'a ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        self.0.refresh_chapter_images_for_run(run)
    }

    fn refresh_recent_episodes_for_run<'a>(
        &'a self,
        run: &'a ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        self.0.refresh_recent_episodes_for_run(run)
    }
}

#[derive(Clone)]
pub(super) struct TaskExecution {
    pub scan: Arc<dyn ScanHandle>,
    pub hooks: Arc<dyn BackgroundTaskHooks>,
    pub scrobble: Arc<ScrobbleState>,
}

impl TaskExecution {
    pub(super) async fn run(self, state: TaskContext, run: ClaimedTaskRun) -> Result<(), String> {
        let key = run.key.as_str();
        let (provider, direction) = match key {
            super::REFRESH_LIBRARY_TASK_KEY => {
                let Some((cancel_rx, _guard)) = register_task_unless_cancelling(&state, &run)
                    .await
                    .map_err(cancellation_check_error)?
                else {
                    return Ok(());
                };
                return self.scan.refresh_library(cancel_rx).await;
            }
            super::INTRO_MARKERS_TASK_KEY => return self.hooks.detect_markers_for_run(&run).await,
            super::REFRESH_CHAPTER_IMAGES_TASK_KEY => {
                return self.hooks.refresh_chapter_images_for_run(&run).await;
            }
            super::REFRESH_RECENT_EPISODES_TASK_KEY => {
                return self.hooks.refresh_recent_episodes_for_run(&run).await;
            }
            super::CLEAN_PLAYBACK_REPORTING_TASK_KEY => {
                return prune_playback_history(&state, &run).await;
            }
            super::REFRESH_EXTERNAL_LISTS_TASK_KEY => {
                return run_refresh_external_lists_task(&state, &run).await;
            }
            super::REFRESH_LIBRARY_COVERS_TASK_KEY => {
                return run_refresh_library_covers_task(&state, &run).await;
            }
            super::DUCKLOG_IMPORT_TASK_KEY => (ScrobbleProvider::DuckLog, SyncDirection::Import),
            super::DUCKLOG_EXPORT_TASK_KEY => (ScrobbleProvider::DuckLog, SyncDirection::Export),
            super::TRAKT_IMPORT_TASK_KEY => (ScrobbleProvider::Trakt, SyncDirection::Import),
            super::TRAKT_EXPORT_TASK_KEY => (ScrobbleProvider::Trakt, SyncDirection::Export),
            _ => return Err("Scheduled task is not implemented by Linlang.".into()),
        };
        let Some((mut cancel_rx, _guard)) = register_task_unless_cancelling(&state, &run)
            .await
            .map_err(cancellation_check_error)?
        else {
            return Ok(());
        };
        run_scheduled_provider_sync(
            &state.scrobble,
            &self.scrobble,
            provider,
            &run,
            direction,
            &mut cancel_rx,
        )
        .await
    }
}

async fn register_task_unless_cancelling(
    state: &TaskContext,
    run: &ClaimedTaskRun,
) -> AppResult<Option<(watch::Receiver<bool>, TaskCancellationGuard)>> {
    let registration = state.jobs.register_task_cancellation(&run.key);
    if tasks::is_run_cancelling_or_superseded(&state.db, run).await? {
        return Ok(None);
    }
    Ok(Some(registration))
}

fn cancellation_check_error(err: AppError) -> String {
    format!("Failed to check scheduled task cancellation state: {err}")
}

async fn run_refresh_external_lists_task(
    state: &TaskContext,
    run: &ClaimedTaskRun,
) -> Result<(), String> {
    let Some((cancel_rx, _cancel_guard)) = register_task_unless_cancelling(state, run)
        .await
        .map_err(cancellation_check_error)?
    else {
        return Ok(());
    };
    let (succeeded, failed) =
        crate::external_lists::sync_due_external_lists_cancelable(&state.library, Some(&cancel_rx))
            .await
            .map_err(|err| format!("Failed to sync due external lists: {err}"))?;
    if *cancel_rx.borrow() {
        return Ok(());
    }
    let enable_pinyin_sort = state
        .library
        .runtime_config
        .read()
        .await
        .enhancements
        .enable_pinyin_sort;
    let refreshed = crate::smart_collections::refresh_all_smart_collections(
        Some(&state.library.jobs),
        &state.db,
        &state.library.media_cache,
        enable_pinyin_sort,
        Some(&cancel_rx),
    )
    .await
    .map_err(|error| format!("Failed to refresh smart collections: {error}"))?;
    if *cancel_rx.borrow() {
        return Ok(());
    }
    if succeeded > 0 || failed > 0 || refreshed > 0 {
        info!(
            succeeded,
            failed, refreshed, "Finished scheduled list and collection refresh"
        );
    }
    if failed > 0 {
        return Err(format!(
            "External list refresh failed for {failed} list(s), {succeeded} succeeded"
        ));
    }
    Ok(())
}

async fn run_refresh_library_covers_task(
    state: &TaskContext,
    run: &ClaimedTaskRun,
) -> Result<(), String> {
    let Some((cancel_rx, _cancel_guard)) = register_task_unless_cancelling(state, run)
        .await
        .map_err(cancellation_check_error)?
    else {
        return Ok(());
    };
    let outcome = crate::cover_generator::generate_batch_covers_for_run(
        &state.library.images,
        crate::cover_generator::BatchGenerateParams::default(),
        Some(run),
        Some(cancel_rx.clone()),
    )
    .await
    .map_err(|err| format!("Failed to refresh library and collection covers: {err}"))?;
    if *cancel_rx.borrow() {
        return Ok(());
    }
    if outcome.failed > 0 {
        warn!(
            generated = outcome.generated,
            skipped_manual = outcome.skipped_manual,
            skipped_excluded = outcome.skipped_excluded,
            failed = outcome.failed,
            "Finished scheduled library and collection cover refresh with failures"
        );
    } else if outcome.generated > 0 {
        info!(
            generated = outcome.generated,
            skipped_manual = outcome.skipped_manual,
            skipped_excluded = outcome.skipped_excluded,
            "Finished scheduled library and collection cover refresh"
        );
    }
    if outcome.generated == 0 && outcome.failed > 0 {
        return Err(format!(
            "Failed to generate all {} cover target(s)",
            outcome.failed
        ));
    }
    Ok(())
}

pub(super) async fn prune_playback_history(
    task_state: &TaskContext,
    run: &ClaimedTaskRun,
) -> Result<(), String> {
    let Some((cancel_rx, _cancel_guard)) = register_task_unless_cancelling(task_state, run)
        .await
        .map_err(cancellation_check_error)?
    else {
        return Ok(());
    };
    let cfg = crate::playback_reporting::load_config(&task_state.db)
        .await
        .map_err(|err| format!("Cannot load playback reporting config: {err}"))?;
    if cfg.retention_days <= 0 {
        info!("Playback reporting retention_days is 0; skipping history prune");
        return Ok(());
    }
    let cutoff = chrono::Utc::now() - chrono::Duration::days(i64::from(cfg.retention_days));
    let deleted = emby_db::repo::playback_reporting::delete_older_than_batched(
        &task_state.db,
        cutoff,
        1_000,
        Some(&cancel_rx),
    )
    .await
    .map_err(|err| format!("Failed to prune playback history: {err}"))?;
    if deleted > 0 {
        info!(
            deleted,
            retention_days = cfg.retention_days,
            "Pruned expired playback reporting records"
        );
    }
    Ok(())
}
