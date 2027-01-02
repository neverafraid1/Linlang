use crate::runtime::ServiceFactory;
use crate::tasks::BackgroundTaskHooks;
use emby_db::repo::tasks;
use futures_util::future::BoxFuture;

use super::{Analysis, intro as intro_detection, previews as video_previews};

pub struct BackgroundJobs {
    analysis: Analysis,
    scraping: emby_scraping::execution::ScrapeService,
}

impl ServiceFactory {
    pub fn background_jobs(&self) -> BackgroundJobs {
        BackgroundJobs {
            analysis: self.analysis(),
            scraping: self.scraping(),
        }
    }
}

impl BackgroundTaskHooks for BackgroundJobs {
    fn detect_markers<'a>(
        &'a self,
        task_run: &'a tasks::ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            if tasks::is_run_cancelling_or_superseded(&self.analysis.db, task_run)
                .await
                .map_err(|error| error.to_string())?
            {
                return Ok(());
            }
            intro_detection::detect_intro_markers_for_run(&self.analysis, None, task_run)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn refresh_chapter_images<'a>(
        &'a self,
        task_run: &'a tasks::ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            video_previews::extract_video_preview_thumbnails_for_run(&self.analysis, task_run)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn refresh_recent_episodes<'a>(
        &'a self,
        task_run: &'a tasks::ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let (cancel, _guard) = self.analysis.jobs.register_task_cancellation(&task_run.key);
            emby_scraping::catch_up::refresh_recent_episodes(&self.scraping, task_run, cancel)
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
        })
    }
}
