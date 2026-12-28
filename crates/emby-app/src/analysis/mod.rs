//! Scheduled and post-index marker and preview jobs share one resource budget.
pub mod intro;
mod jobs;
pub use jobs::BackgroundJobs;
pub mod previews;
use crate::runtime::{JobRuntime, ResourceBudget, RuntimeConfigStore, ServiceFactory};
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
        }
    }
}
impl Analysis {
    fn broadcast(&self, ids: &[String], folders: &[String]) {
        crate::runtime::broadcast_library_changed(&self.ws, &[], &[], ids, folders);
    }
}

async fn report_progress(
    pool: &emby_db::PgPool,
    key: &str,
    done: i64,
    total: i64,
    throttle: Option<&emby_core::concurrency::ProgressThrottle>,
) {
    let progress = (done as f32 * 100.0 / total.max(1) as f32).min(100.0);
    if throttle.is_none_or(|limit| limit.should_report(progress, done >= total))
        && let Err(error) = emby_db::repo::tasks::set_progress_by_key(pool, key, progress).await
    {
        tracing::warn!(task_key = key, %error, "Failed to update media analysis progress");
    }
}
