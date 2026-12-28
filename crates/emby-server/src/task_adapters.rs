use emby_app::runtime::AppState;
use emby_app::tasks::{self, ServerTaskHooks};
use futures_util::future::BoxFuture;

use crate::{intro_detection, video_previews};

pub(crate) struct ServerTaskAdapters {
    state: AppState,
}

impl ServerTaskAdapters {
    pub(crate) fn new(state: AppState) -> Self {
        Self { state }
    }
}

impl ServerTaskHooks for ServerTaskAdapters {
    fn detect_markers(&self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            let key = tasks::INTRO_MARKERS_TASK_KEY;
            if intro_detection::tasks_is_cancelling(&self.state.db, key)
                .await
                .map_err(|error| error.to_string())?
            {
                return Ok(());
            }
            intro_detection::detect_intro_markers_for_task(&self.state, None, Some(key))
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn refresh_chapter_images(&self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            video_previews::extract_video_preview_thumbnails(
                &self.state,
                tasks::REFRESH_CHAPTER_IMAGES_TASK_KEY,
            )
            .await
            .map_err(|error| error.to_string())
        })
    }

    fn refresh_recent_episodes(&self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            let key = tasks::REFRESH_RECENT_EPISODES_TASK_KEY;
            let (cancel, _guard) = self.state.jobs.register_task_cancellation(key);
            emby_scraping::catch_up::refresh_recent_episodes(&self.state.scraping(), key, cancel)
                .await
                .map_err(|error| error.to_string())
        })
    }
}

#[cfg(test)]
#[tokio::test]
async fn marker_detection_propagates_cancellation_check_failure() -> anyhow::Result<()> {
    let state = crate::tests::shutdown_test_state()?;
    state.db.close().await;
    let check =
        intro_detection::tasks_is_cancelling(&state.db, tasks::INTRO_MARKERS_TASK_KEY).await;
    let Err(error) = check else {
        anyhow::bail!("closed pool returned a cancellation decision");
    };
    assert!(!error.is_retryable_db_error());
    let adapters = ServerTaskAdapters::new(state);
    assert_eq!(adapters.detect_markers().await, Err(error.to_string()));
    Ok(())
}
