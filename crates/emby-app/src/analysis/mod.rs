//! Scheduled and post-index marker and preview jobs share one resource budget.
pub mod intro;
mod jobs;
pub use intro::{detect_intro_markers_for_run, detect_intro_markers_scoped_for_run};
pub use jobs::BackgroundJobs;
pub mod previews;
use crate::runtime::{JobRuntime, ResourceBudget, RuntimeConfigStore, ServiceFactory};
use emby_db::repo::tasks;
pub use previews::{
    extract_video_preview_thumbnails_for_run, extract_video_preview_thumbnails_with_cancel_for_run,
};
use std::sync::Arc;
#[derive(Clone)]
pub struct Analysis {
    db: emby_db::PgPool,
    jobs: JobRuntime,
    budget: ResourceBudget,
    config: Arc<emby_core::config::AppConfig>,
    runtime_config: Arc<RuntimeConfigStore>,
    media_cache: emby_catalog::MediaReadCache,
    ws: Arc<tokio::sync::broadcast::Sender<String>>,
    cloud: Option<Arc<emby_clouddrive::CloudDriveService>>,
}
impl ServiceFactory {
    pub fn analysis(&self) -> Analysis {
        Analysis {
            db: self.db.clone(),
            jobs: self.jobs.clone(),
            budget: self.budget.clone(),
            config: self.config.clone(),
            runtime_config: self.runtime_config.clone(),
            media_cache: self.media_cache.clone(),
            ws: self.ws_broadcast_tx.clone(),
            cloud: self.indexing.cloud.clone(),
        }
    }
}
impl Analysis {
    async fn publish_chapter_changes(&self, ids: &[i64], folders: &[String]) {
        // Detail responses for sibling versions also carry these chapters.
        self.media_cache.invalidate_media_read_cache().await;
        for chunk in ids.chunks(crate::runtime::MAX_LIBRARY_CHANGED_ITEM_IDS) {
            let ids: Vec<_> = chunk.iter().map(i64::to_string).collect();
            crate::runtime::broadcast_library_changed(&self.ws, &[], &[], &ids, folders);
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum AnalysisTaskScope<'a> {
    Key(&'a str),
    Run(&'a tasks::ClaimedTaskRun),
}

impl<'a> AnalysisTaskScope<'a> {
    pub(super) fn key(self) -> &'a str {
        match self {
            Self::Key(key) => key,
            Self::Run(run) => &run.key,
        }
    }

    pub(super) async fn is_cancelling(self, pool: &emby_db::PgPool) -> emby_db::DbResult<bool> {
        match self {
            Self::Key(key) => tasks::is_cancelling(pool, key).await,
            Self::Run(run) => tasks::is_run_cancelling_or_superseded(pool, run).await,
        }
    }

    pub(super) async fn set_progress(
        self,
        pool: &emby_db::PgPool,
        progress: f32,
    ) -> emby_db::DbResult<()> {
        match self {
            Self::Key(key) => tasks::set_progress_by_key(pool, key, progress).await,
            Self::Run(run) => tasks::set_progress_for_run(pool, run, progress).await,
        }
    }
}

async fn report_progress(
    pool: &emby_db::PgPool,
    scope: AnalysisTaskScope<'_>,
    done: i64,
    total: i64,
    throttle: &emby_core::concurrency::ProgressThrottle,
) {
    let progress = (done as f32 * 100.0 / total.max(1) as f32).min(100.0);
    if throttle.should_report(progress, done >= total)
        && let Err(error) = scope.set_progress(pool, progress).await
    {
        tracing::warn!(
            task_key = scope.key(),
            %error,
            "Failed to update media analysis progress"
        );
    }
}
