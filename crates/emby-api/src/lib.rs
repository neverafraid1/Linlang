#![recursion_limit = "256"]

pub mod access;
mod artwork;
mod catalog;
mod delivery;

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
pub mod state;
mod subtitles;

#[cfg(test)]
fn test_state(root: &std::path::Path) -> emby_app::runtime::ServiceFactory {
    use emby_app::runtime::ServiceFactory;
    use emby_core::config::AppConfig;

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
    ServiceFactory::isolated(config).unwrap()
}

#[cfg(test)]
mod tests {
    use axum::{http::StatusCode, response::IntoResponse};
    use emby_app::scrobble::ScrobbleClientError;

    #[test]
    fn scrobble_reauthentication_preserves_the_local_login() {
        let error = super::ApiError::from(ScrobbleClientError::ReauthRequired("expired".into()));
        assert_eq!(error.into_response().status(), StatusCode::CONFLICT);
    }
}
