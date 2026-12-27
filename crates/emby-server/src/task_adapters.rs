use emby_app::tasks::ServerTaskHooks;
use emby_core::state::AppState;
use emby_db::repo::tasks;
use futures_util::future::BoxFuture;

use crate::{episode_catch_up, intro_detection, video_previews};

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
            if intro_detection::tasks_is_cancelling(&self.state.db, key).await {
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
            episode_catch_up::refresh_recent_episodes(
                &self.state,
                tasks::REFRESH_RECENT_EPISODES_TASK_KEY,
            )
            .await
            .map_err(|error| error.to_string())
        })
    }
}
