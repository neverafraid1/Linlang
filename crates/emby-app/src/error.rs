use thiserror::Error;

pub type AppResult<T> = Result<T, AppError>;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("Sequence contains no matching element")]
    UnknownConfigSection,
    #[error(transparent)]
    Playback(#[from] emby_playback::PlaybackError),
    #[error("{0}")]
    InvalidBrowseFilter(String),
    #[error("Favorite counts require a user")]
    FavoriteCountsWithoutUser,
    #[error("找不到所请求的项目。可能已从服务器中删除了。")]
    MissingShow,
    #[error("远程图片下载超时")]
    RemoteImageTimeout,
    #[error("{0}")]
    RemoteImageGateway(String),
    #[error("{0}")]
    Unauthorized(String),
    #[error("Too many password reset attempts")]
    ResetLimited(std::time::Duration),
    #[error("Scrobble account binding changed")]
    StaleScrobbleBinding,
    #[error("Item cannot be deleted")]
    DeletionDenied,
    #[error("{0}")]
    Forbidden(String),
    #[error("资源未找到: {0}")]
    NotFound(String),

    #[error("{0}")]
    Conflict(String),

    #[error("验证错误: {0}")]
    ValidationError(String),

    #[error("{0}")]
    BadGateway(String),

    #[error("{0}")]
    GatewayTimeout(String),

    #[error("{0}")]
    ServiceUnavailable(String),

    #[error("内部错误: {0}")]
    InternalError(String),

    #[error("I/O 错误: {0}")]
    IoError(#[from] std::io::Error),
    #[error("Unrecognized Guid format.")]
    InvalidMediaId,
    #[error("Object reference not set to an instance of an object.")]
    MissingObject,
    #[error("Value cannot be null. (Parameter '{0}')")]
    MissingParameter(String),
    #[error("The specified path does not exist: {0}.")]
    LibraryPathMissing(String),
    #[error("找不到文件 “{0}” 。")]
    AddedPathMissing(String),
    #[error(
        "Permission denied while accessing media path: {0}. Check the container MEDIA_GID/group_add setting."
    )]
    LibraryPermissionDenied(String),
    #[error(transparent)]
    Db(emby_db::DbError),
    #[error("媒体探测错误: {path} - {reason}")]
    MediaProbeError { path: String, reason: String },

    #[error("Native media probing is unavailable in this build")]
    NativeProbeUnavailable,

    #[error("转码错误: {0}")]
    TranscodeError(String),

    #[error("Transcode capacity reached. Please try again shortly.")]
    TranscodeCapacity,
    #[error(transparent)]
    Domain(#[from] emby_core::DomainError),
}

impl AppError {
    fn database_error(&self) -> Option<&emby_db::DbError> {
        match self {
            Self::Db(error) => Some(error),
            _ => None,
        }
    }

    pub fn is_retryable_db_error(&self) -> bool {
        self.database_error()
            .is_some_and(emby_db::DbError::is_retryable_db_error)
    }

    pub fn sqlstate_code(&self) -> Option<std::borrow::Cow<'_, str>> {
        self.database_error()
            .and_then(emby_db::DbError::sqlstate_code)
    }
}

impl From<emby_scraping::execution::ScrapeError> for AppError {
    fn from(e: emby_scraping::execution::ScrapeError) -> Self {
        use emby_scraping::execution::ScrapeError;
        match e {
            ScrapeError::MissingTarget => Self::MissingObject,
            ScrapeError::ValidationError(msg) => Self::ValidationError(msg),
            ScrapeError::IoError(err) => err.into(),
            ScrapeError::NotFound(msg) => Self::NotFound(msg),
            ScrapeError::Database(err) => err.into(),
            ScrapeError::Failed(msg) => Self::InternalError(msg),
            ScrapeError::Provider(err) => err.into(),
            ScrapeError::Cancelled => Self::ServiceUnavailable(e.to_string()),
        }
    }
}

pub(crate) fn reference_error(error: emby_db::DbError) -> AppError {
    match error.sqlstate_code().as_deref() {
        Some("23503" | "23001") => {
            AppError::Conflict("Resource is referenced or no longer exists".into())
        }
        _ => error.into(),
    }
}

impl From<emby_db::DbError> for AppError {
    fn from(error: emby_db::DbError) -> Self {
        use emby_db::DbError;
        match error {
            DbError::NotFound(inner) => Self::NotFound(inner),
            DbError::MissingParent(_) => Self::NotFound(error.to_string()),
            DbError::Conflict(inner) => Self::Conflict(inner),
            DbError::ValidationError(inner) => Self::ValidationError(inner),
            DbError::InternalError(inner) => Self::InternalError(inner),
            DbError::IoError(inner) => Self::IoError(inner),
            DbError::Driver(_) => Self::Db(error),
            DbError::Orm(_) => Self::Db(error),
        }
    }
}

impl From<emby_media::MediaError> for AppError {
    fn from(error: emby_media::MediaError) -> Self {
        use emby_media::MediaError;
        match error {
            MediaError::GatewayTimeout(inner) => Self::GatewayTimeout(inner),
            MediaError::NotFound(inner) => Self::NotFound(inner),
            MediaError::Forbidden(inner) => Self::Forbidden(inner),
            MediaError::ValidationError(inner) => Self::ValidationError(inner),
            MediaError::InternalError(inner) => Self::InternalError(inner),
            MediaError::MediaProbeError { path, reason }
            | MediaError::ProbeTimeout { path, reason } => Self::MediaProbeError { path, reason },
            MediaError::NativeProbeUnavailable => Self::NativeProbeUnavailable,
            MediaError::TranscodeError(inner) => Self::TranscodeError(inner),
            MediaError::IoError(inner) => Self::IoError(inner),
            MediaError::TranscodeCapacity => Self::TranscodeCapacity,
            MediaError::ServiceUnavailable(inner) => Self::ServiceUnavailable(inner),
        }
    }
}

impl From<emby_scanner::ScannerError> for AppError {
    fn from(error: emby_scanner::ScannerError) -> Self {
        use emby_scanner::ScannerError;
        match error {
            ScannerError::ValidationError(inner) => Self::ValidationError(inner),
            ScannerError::IoError(inner) => Self::IoError(inner),
        }
    }
}

impl From<emby_metadata::MetadataError> for AppError {
    fn from(error: emby_metadata::MetadataError) -> Self {
        use emby_metadata::MetadataError;
        match error {
            MetadataError::NotFound(inner) => Self::NotFound(inner),
            MetadataError::ValidationError(inner) => Self::ValidationError(inner),
            MetadataError::BadGateway(inner) | MetadataError::TransientGateway(inner) => {
                Self::BadGateway(inner)
            }
            MetadataError::GatewayTimeout(inner) => Self::GatewayTimeout(inner),
            MetadataError::ServiceUnavailable(inner)
            | MetadataError::RateLimited(inner)
            | MetadataError::Cancelled(inner) => Self::ServiceUnavailable(inner),
            MetadataError::InternalError(inner) => Self::InternalError(inner),
            MetadataError::IoError(inner) => Self::IoError(inner),
        }
    }
}

pub(crate) fn transient_http_status(status: reqwest::StatusCode) -> bool {
    emby_core::outbound::transient_http_status(status.as_u16())
}

/// A connection failure can also mean an invalid certificate or proxy.
/// Retry only explicit network faults, never a decoding or request-build error.
pub(crate) fn transient_http_transport(error: &reqwest::Error) -> bool {
    if error.is_builder() || error.is_decode() || error.is_redirect() {
        return false;
    }
    error.is_timeout() || emby_core::outbound::transient_network_cause(error)
}

// A shared browse result carries the same client-visible failure to all waiters.
impl From<&AppError> for emby_catalog::media::MediaReadFailure {
    fn from(error: &AppError) -> Self {
        match error {
            AppError::MissingShow => Self::MissingShow,
            AppError::InvalidMediaId => Self::InvalidMediaId,
            AppError::InvalidBrowseFilter(msg) => Self::InvalidBrowseFilter(msg.clone()),
            AppError::NotFound(msg) => Self::NotFound(msg.clone()),
            AppError::Conflict(msg) => Self::Conflict(msg.clone()),
            AppError::ValidationError(msg) => Self::ValidationError(msg.clone()),
            _ => Self::InternalError,
        }
    }
}

impl From<emby_catalog::media::MediaReadFailure> for AppError {
    fn from(error: emby_catalog::media::MediaReadFailure) -> Self {
        use emby_catalog::media::MediaReadFailure;
        match error {
            MediaReadFailure::MissingShow => Self::MissingShow,
            MediaReadFailure::InvalidMediaId => Self::InvalidMediaId,
            MediaReadFailure::InvalidBrowseFilter(msg) => Self::InvalidBrowseFilter(msg),
            other => Self::from(emby_db::DbError::from(other)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn concurrent_missing_episode_pages_keep_the_same_browse_error() {
        let cache = emby_catalog::MediaReadCache::new();
        let release = tokio::sync::Notify::new();
        let read = |owner: bool| {
            let release = &release;
            cache.user_media_bytes(
                "show-episodes:missing",
                (0, 0),
                std::time::Duration::from_secs(60),
                std::future::ready(Ok(())),
                |error| AppError::InternalError(error.to_string()),
                move || async move {
                    assert!(owner, "waiters must not retry a failed load");
                    release.notified().await;
                    Err(AppError::MissingShow)
                },
            )
        };
        let mut owner = std::pin::pin!(read(true));
        let mut waiter = std::pin::pin!(read(false));
        assert!(futures_util::poll!(&mut owner).is_pending());
        assert!(futures_util::poll!(&mut waiter).is_pending());
        release.notify_one();
        assert!(matches!(owner.await, Err(AppError::MissingShow)));
        assert!(matches!(waiter.await, Err(AppError::MissingShow)));
        assert!(
            cache
                .cached_item_detail_response_locally("show-episodes:missing")
                .is_none()
        );
    }

    #[test]
    fn only_transient_http_statuses_are_retried() -> anyhow::Result<()> {
        for code in 400..600 {
            let expected = matches!(code, 408 | 429 | 500 | 502 | 503 | 504);
            assert_eq!(
                transient_http_status(reqwest::StatusCode::from_u16(code)?),
                expected,
                "HTTP {code}"
            );
        }
        Ok(())
    }

    #[test]
    fn malformed_http_request_is_permanent() {
        let error = reqwest::Client::new()
            .post("not a URL")
            .build()
            .unwrap_err();
        assert!(!transient_http_transport(&error));
    }

    #[test]
    fn missing_parent_db_error_maps_to_not_found_app_error() {
        let app_err = AppError::from(emby_db::DbError::MissingParent(42));
        assert!(
            matches!(app_err, AppError::NotFound(ref msg) if msg == "Missing parent 42"),
            "unexpected mapping: {app_err:?}"
        );
    }
}
