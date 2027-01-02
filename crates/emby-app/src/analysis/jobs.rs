use crate::runtime::ServiceFactory;
use crate::tasks::{self, BackgroundTaskHooks};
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

impl BackgroundJobs {
    pub fn detect_markers_for_run<'a>(
        &'a self,
        task_run: &'a emby_db::repo::tasks::ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            if intro_detection::tasks_is_run_cancelling(&self.analysis.db, task_run)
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

    pub fn refresh_chapter_images_for_run<'a>(
        &'a self,
        task_run: &'a emby_db::repo::tasks::ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            video_previews::extract_video_preview_thumbnails_for_run(&self.analysis, task_run)
                .await
                .map_err(|error| error.to_string())
        })
    }

    pub fn refresh_recent_episodes_for_run<'a>(
        &'a self,
        task_run: &'a emby_db::repo::tasks::ClaimedTaskRun,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let (cancel, _guard) = self.analysis.jobs.register_task_cancellation(&task_run.key);
            emby_scraping::catch_up::refresh_recent_episodes_for_run(
                &self.scraping,
                task_run,
                cancel,
            )
            .await
            .map_err(|error| error.to_string())
        })
    }
}

impl BackgroundTaskHooks for BackgroundJobs {
    fn detect_markers(&self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            let key = tasks::INTRO_MARKERS_TASK_KEY;
            if intro_detection::tasks_is_cancelling(&self.analysis.db, key)
                .await
                .map_err(|error| error.to_string())?
            {
                return Ok(());
            }
            intro_detection::detect_intro_markers_for_task(&self.analysis, None, Some(key))
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn refresh_chapter_images(&self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            video_previews::extract_video_preview_thumbnails(
                &self.analysis,
                tasks::REFRESH_CHAPTER_IMAGES_TASK_KEY,
            )
            .await
            .map_err(|error| error.to_string())
        })
    }

    fn refresh_recent_episodes(&self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            let key = tasks::REFRESH_RECENT_EPISODES_TASK_KEY;
            let (cancel, _guard) = self.analysis.jobs.register_task_cancellation(key);
            emby_scraping::catch_up::refresh_recent_episodes(&self.scraping, key, cancel)
                .await
                .map_err(|error| error.to_string())
        })
    }
}
