#![recursion_limit = "256"]

pub mod access;
mod artwork;
mod catalog;
mod delivery;
mod encoder;
pub mod error;
pub use error::{ApiError, ApiResult};

pub mod localization_data;
pub(crate) mod media_io;
pub mod middleware;
pub mod query;
mod range;
mod ratings;
pub mod router;
pub mod routes;
mod session;
pub mod state;
mod subtitles;

pub use emby_app::types::{BackupStatus, EMBY_COMPAT_VERSION, ServerControl, emby_date};
pub use emby_app::user_helpers;
pub use emby_app::{
    backup, bif, emby_migration, opensubtitles, playback_reporting, resource_ids, scrobble,
    webhooks,
};

#[cfg(test)]
fn test_state(root: &std::path::Path) -> crate::state::ApiState {
    use emby_app::runtime::AppState;
    use emby_core::config::AppConfig;
    use emby_media::transcode::TranscodeManager;
    use std::sync::Arc;

    let config = AppConfig {
        database_url: "postgres://localhost/unused".into(),
        database_max_connections: 1,
        redis_url: None,
        redis_key_prefix: "test".into(),
        server_host: "127.0.0.1".into(),
        server_port: 0,
        ffmpeg_path: "ffmpeg".into(),
        ffprobe_path: "ffprobe".into(),
        transcode_dir: root.into(),
        cache_dir: root.into(),
        config_dir: root.into(),
        data_dir: root.into(),
        server_id: "render-test".into(),
        web_dir: None,
    };
    let pool = emby_db::PgPool::connect_lazy(&config.database_url).unwrap();
    let transcode = TranscodeManager::new(config.ffmpeg_path.clone(), config.transcode_dir.clone());
    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    let (app, _, _) = AppState::new(pool, config, tx, None);
    crate::state::ApiState::new(app, Arc::new(transcode))
        .with_rendered_image_memory_cache_budget(64 * 1024 * 1024)
}

#[cfg(test)]
mod tests {
    use super::scrobble::ScrobbleClientError;
    use axum::{http::StatusCode, response::IntoResponse};

    #[test]
    fn sessions_and_webhooks_report_the_same_emby_version() {
        assert_eq!(
            super::routes::sessions::EMBY_COMPAT_VERSION,
            super::EMBY_COMPAT_VERSION
        );
    }

    #[test]
    fn account_and_import_defaults_agree() {
        use super::{routes::users, user_helpers};

        assert_eq!(
            users::default_user_policy(),
            user_helpers::default_user_policy()
        );
        assert_eq!(
            users::default_user_configuration(),
            user_helpers::default_user_configuration()
        );
        assert_eq!(
            users::password_hash_for("").unwrap(),
            user_helpers::password_hash_for("").unwrap()
        );
    }

    #[test]
    fn scrobble_reauthentication_preserves_the_local_login() {
        let error = super::ApiError::from(ScrobbleClientError::ReauthRequired("expired".into()));
        assert_eq!(error.into_response().status(), StatusCode::CONFLICT);
    }
}
