use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::json;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum ApiError {
    #[error("{message}")]
    PlainText { status: StatusCode, message: String },

    #[error("资源未找到: {0}")]
    NotFound(String),

    #[error("未授权: {0}")]
    Unauthorized(String),

    #[error("禁止访问: {0}")]
    Forbidden(String),

    #[error("{0}")]
    Conflict(String),

    #[error("{message}")]
    TooManyRequests {
        message: String,
        retry_after_secs: u64,
    },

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

    #[error(transparent)]
    Db(emby_db::DbError),

    #[error("媒体探测错误: {path} - {reason}")]
    MediaProbeError { path: String, reason: String },

    #[error("Native media probing is unavailable in this build")]
    NativeProbeUnavailable,

    #[error("转码错误: {0}")]
    TranscodeError(String),

    #[error("I/O 错误: {0}")]
    IoError(#[from] std::io::Error),
}

impl ApiError {
    pub fn plain_text_status(status: StatusCode, message: impl Into<String>) -> Self {
        Self::PlainText {
            status,
            message: message.into(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        if let ApiError::PlainText { status, message } = self {
            return (
                status,
                [(axum::http::header::CONTENT_TYPE, "text/plain")],
                message,
            )
                .into_response();
        }

        if let ApiError::TooManyRequests {
            message,
            retry_after_secs,
        } = self
        {
            let body = json!({
                "error_code": "TooManyRequests",
                "message": message,
            });
            return (
                StatusCode::TOO_MANY_REQUESTS,
                [(
                    axum::http::header::RETRY_AFTER,
                    retry_after_secs.max(1).to_string(),
                )],
                Json(body),
            )
                .into_response();
        }

        let (status, error_code) = match &self {
            ApiError::PlainText { .. } | ApiError::TooManyRequests { .. } => {
                unreachable!("special errors return above")
            }
            ApiError::NotFound(_) => (StatusCode::NOT_FOUND, "NotFound"),
            ApiError::Unauthorized(_) => (StatusCode::UNAUTHORIZED, "Unauthorized"),
            ApiError::Forbidden(_) => (StatusCode::FORBIDDEN, "Forbidden"),
            ApiError::Conflict(_) => (StatusCode::CONFLICT, "Conflict"),
            ApiError::ValidationError(_) => (StatusCode::BAD_REQUEST, "ValidationError"),
            ApiError::BadGateway(_) => (StatusCode::BAD_GATEWAY, "BadGateway"),
            ApiError::GatewayTimeout(_) => (StatusCode::GATEWAY_TIMEOUT, "GatewayTimeout"),
            ApiError::ServiceUnavailable(_) => {
                (StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
            }
            ApiError::InternalError(_) => (StatusCode::INTERNAL_SERVER_ERROR, "InternalError"),
            ApiError::Db(_) => (StatusCode::INTERNAL_SERVER_ERROR, "DatabaseError"),
            ApiError::MediaProbeError { .. } | ApiError::NativeProbeUnavailable => {
                (StatusCode::INTERNAL_SERVER_ERROR, "MediaProbeError")
            }
            ApiError::TranscodeError(_) => (StatusCode::INTERNAL_SERVER_ERROR, "TranscodeError"),
            ApiError::IoError(_) => (StatusCode::INTERNAL_SERVER_ERROR, "IoError"),
        };

        let message = match &self {
            // Database errors, local paths, FFmpeg commands and internal failures
            // belong in server logs, not in responses visible to clients.
            ApiError::InternalError(_)
            | ApiError::Db(_)
            | ApiError::MediaProbeError { .. }
            | ApiError::NativeProbeUnavailable
            | ApiError::TranscodeError(_)
            | ApiError::IoError(_) => {
                tracing::error!(error = %self, error_code, "request failed");
                "Internal server error".to_string()
            }
            ApiError::BadGateway(_)
            | ApiError::GatewayTimeout(_)
            | ApiError::ServiceUnavailable(_) => {
                tracing::warn!(
                    error = %self,
                    error_code,
                    status = status.as_u16(),
                    "upstream or availability request failed"
                );
                self.to_string()
            }
            _ => self.to_string(),
        };

        let body = json!({
            "error_code": error_code,
            "message": message,
        });

        (status, Json(body)).into_response()
    }
}

pub type ApiResult<T> = Result<T, ApiError>;

impl From<emby_db::DbError> for ApiError {
    fn from(error: emby_db::DbError) -> Self {
        use emby_db::DbError;
        match error {
            DbError::NotFound(inner) => Self::NotFound(inner),
            DbError::Conflict(inner) => Self::Conflict(inner),
            DbError::ValidationError(inner) => Self::ValidationError(inner),
            DbError::InternalError(inner) => Self::InternalError(inner),
            DbError::IoError(inner) => Self::IoError(inner),
            DbError::Driver(_) => Self::Db(error),
            DbError::Orm(_) => Self::Db(error),
        }
    }
}

impl From<emby_media::MediaError> for ApiError {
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
            MediaError::TranscodeCapacity => {
                Self::plain_text_status(StatusCode::SERVICE_UNAVAILABLE, error.to_string())
            }
        }
    }
}

impl From<emby_scanner::ScannerError> for ApiError {
    fn from(error: emby_scanner::ScannerError) -> Self {
        use emby_scanner::ScannerError;
        match error {
            ScannerError::ValidationError(inner) => Self::ValidationError(inner),
            ScannerError::IoError(inner) => Self::IoError(inner),
        }
    }
}

impl From<emby_scraping::execution::ScrapeError> for ApiError {
    fn from(e: emby_scraping::execution::ScrapeError) -> Self {
        Self::from(emby_app::AppError::from(e))
    }
}
impl From<emby_metadata::MetadataError> for ApiError {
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

impl From<emby_core::DomainError> for ApiError {
    fn from(error: emby_core::DomainError) -> Self {
        use emby_core::DomainError;
        match error {
            DomainError::InvalidConfiguration(inner) => Self::InternalError(inner),
        }
    }
}

impl From<emby_playback::PlaybackError> for ApiError {
    fn from(error: emby_playback::PlaybackError) -> Self {
        use emby_playback::PlaybackError;
        match error {
            PlaybackError::Conflict(inner) => Self::Conflict(inner),
            PlaybackError::ValidationError(inner) => Self::ValidationError(inner),
            PlaybackError::InternalError(inner) => Self::InternalError(inner),
            PlaybackError::DirectLinkUnavailable => {
                Self::ServiceUnavailable(emby_playback::direct_link::CONFIG_UNAVAILABLE.into())
            }
            PlaybackError::Db(inner) => inner.into(),
            PlaybackError::Domain(inner) => inner.into(),
        }
    }
}

impl From<emby_app::AppError> for ApiError {
    fn from(error: emby_app::AppError) -> Self {
        use emby_app::AppError;
        match error {
            AppError::MissingShow => {
                Self::plain_text_status(StatusCode::NOT_FOUND, error.to_string())
            }
            AppError::FavoriteCountsWithoutUser => Self::plain_text_status(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Exception of type 'SQLitePCL.pretty.SQLiteException' was thrown.",
            ),
            AppError::InvalidBrowseFilter(message) => {
                Self::plain_text_status(StatusCode::INTERNAL_SERVER_ERROR, message)
            }
            AppError::Playback(inner) => inner.into(),
            AppError::UnknownConfigSection => {
                Self::plain_text_status(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
            }
            AppError::NotFound(inner) => Self::NotFound(inner),
            AppError::Conflict(inner) => Self::Conflict(inner),
            AppError::StaleScrobbleBinding => ScrobbleClientError::StaleBinding.into(),
            AppError::ValidationError(inner) => Self::ValidationError(inner),
            AppError::BadGateway(inner) => Self::BadGateway(inner),
            AppError::GatewayTimeout(inner) => Self::GatewayTimeout(inner),
            AppError::ServiceUnavailable(inner) => Self::ServiceUnavailable(inner),
            AppError::InternalError(inner) => Self::InternalError(inner),
            AppError::IoError(inner) => Self::IoError(inner),
            AppError::Unauthorized(reason) => Self::Unauthorized(reason),
            AppError::ResetLimited(retry_after) => {
                let retry_after_secs = retry_after.as_secs().max(1);
                ApiError::TooManyRequests {
                    message: format!(
                        "Too many password reset attempts. Please try again in {retry_after_secs} seconds."
                    ),
                    retry_after_secs,
                }
            }
            AppError::RemoteImageTimeout => {
                Self::plain_text_status(StatusCode::GATEWAY_TIMEOUT, error.to_string())
            }
            AppError::RemoteImageGateway(message) => {
                Self::plain_text_status(StatusCode::BAD_GATEWAY, message)
            }
            AppError::Forbidden(reason) => Self::Forbidden(reason),
            AppError::DeletionDenied => Self::PlainText {
                status: StatusCode::BAD_REQUEST,
                message: "Item cannot be deleted".into(),
            },
            AppError::MissingObject => crate::access::emby_object_ref_error(),
            AppError::MissingParameter(parameter) => Self::plain_text_status(
                StatusCode::BAD_REQUEST,
                format!("Value cannot be null. (Parameter '{parameter}')"),
            ),
            AppError::InvalidMediaId => {
                Self::plain_text_status(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
            }
            AppError::LibraryPathMissing(_) => {
                Self::plain_text_status(StatusCode::BAD_REQUEST, error.to_string())
            }
            AppError::AddedPathMissing(_) => {
                Self::plain_text_status(StatusCode::NOT_FOUND, error.to_string())
            }
            AppError::LibraryPermissionDenied(_) => {
                Self::plain_text_status(StatusCode::FORBIDDEN, error.to_string())
            }
            AppError::Db(inner) => inner.into(),
            AppError::Media(inner) => inner.into(),
            AppError::Metadata(inner) => inner.into(),
            AppError::Scanner(inner) => inner.into(),
            AppError::Domain(inner) => inner.into(),
        }
    }
}

use emby_app::scrobble::ScrobbleClientError;
impl From<ScrobbleClientError> for ApiError {
    /// Converts an upstream / client error into a safe API error that NEVER
    /// leaks an upstream HTTP 401 back to the browser (which would clear the
    /// user's Linlang login session in `admin-ui/src/api.ts`).
    fn from(error: ScrobbleClientError) -> Self {
        match error {
            ScrobbleClientError::NotConfigured(provider) => Self::PlainText {
                status: StatusCode::SERVICE_UNAVAILABLE,
                message: format!(
                    "当前构建未内置 {} 客户端凭据（请使用官方发布镜像或在编译期配置 CI Secrets）",
                    provider.display_name()
                ),
            },
            ScrobbleClientError::StaleBinding => {
                Self::plain_text_status(StatusCode::CONFLICT, error.to_string())
            }
            ScrobbleClientError::AccountDisconnected => {
                Self::NotFound("Scrobble account is not connected".into())
            }
            ScrobbleClientError::ReauthRequired(msg) => Self::PlainText {
                status: StatusCode::CONFLICT,
                message: format!("授权已失效，请重新连接: {msg}"),
            },
            ScrobbleClientError::RateLimited { retry_after } => Self::PlainText {
                status: StatusCode::TOO_MANY_REQUESTS,
                message: format!(
                    "上游 API 触发限流，请 {} 秒后再试",
                    retry_after.as_secs().max(1)
                ),
            },
            ScrobbleClientError::FavoritesLimitExceeded => Self::PlainText {
                status: StatusCode::CONFLICT,
                message: "收藏数量已达上游上限（100 部）".into(),
            },
            ScrobbleClientError::Cancelled => Self::PlainText {
                status: StatusCode::CONFLICT,
                message: "同步任务已取消".into(),
            },
            ScrobbleClientError::Unsupported(msg) => Self::ValidationError(msg),
            ScrobbleClientError::IncompleteSnapshot(msg) => Self::PlainText {
                status: StatusCode::BAD_GATEWAY,
                message: format!("远端同步快照不完整: {msg}"),
            },
            ScrobbleClientError::Upstream { status, message } => Self::PlainText {
                status: StatusCode::BAD_GATEWAY,
                message: match status {
                    Some(code) => format!("上游服务错误 (HTTP {code}): {message}"),
                    None => format!("上游服务网络错误: {message}"),
                },
            },
            ScrobbleClientError::Database(err) => err.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;

    #[tokio::test]
    async fn retry_after_preserves_positive_seconds_and_clamps_zero() {
        for (secs, header) in [(0, "1"), (9, "9")] {
            let response = ApiError::TooManyRequests {
                message: "busy".into(),
                retry_after_secs: secs,
            }
            .into_response();
            assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
            assert_eq!(response.headers()[axum::http::header::RETRY_AFTER], header);
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
                json!({"error_code":"TooManyRequests","message":"busy"})
            );
        }
    }

    #[tokio::test]
    async fn compatibility_errors_keep_status_and_plain_text() {
        use emby_app::AppError;
        for (error, status, body) in [
            (AppError::InvalidMediaId, 500, "Unrecognized Guid format."),
            (
                AppError::LibraryPathMissing("a".into()),
                400,
                "The specified path does not exist: a.",
            ),
            (
                AppError::AddedPathMissing("a".into()),
                404,
                "找不到文件 “a” 。",
            ),
            (
                AppError::LibraryPermissionDenied("a".into()),
                403,
                "Permission denied while accessing media path: a. Check the container MEDIA_GID/group_add setting.",
            ),
            (
                emby_media::MediaError::TranscodeCapacity.into(),
                503,
                "Transcode capacity reached. Please try again shortly.",
            ),
        ] {
            let response = ApiError::from(error).into_response();
            assert_eq!(response.status(), status);
            assert_eq!(
                response.headers()[axum::http::header::CONTENT_TYPE],
                "text/plain"
            );
            assert_eq!(
                to_bytes(response.into_body(), usize::MAX).await.unwrap(),
                body
            );
        }
    }
    #[tokio::test]
    async fn plain_text_errors_preserve_emby_status_and_body() {
        let response = ApiError::plain_text_status(
            StatusCode::FORBIDDEN,
            "User compat-user does not have access to ManageServer feature.",
        )
        .into_response();

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .unwrap(),
            "text/plain"
        );
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            body,
            "User compat-user does not have access to ManageServer feature."
        );
    }

    #[tokio::test]
    async fn internal_errors_do_not_expose_operational_details() {
        let response = ApiError::InternalError(
            "ffmpeg failed for /private/media/movie.mkv with token secret".into(),
        )
        .into_response();

        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["error_code"], "InternalError");
        assert_eq!(value["message"], "Internal server error");
        assert!(!String::from_utf8_lossy(&body).contains("/private/media"));
        assert!(!String::from_utf8_lossy(&body).contains("secret"));

        let orm_resp = ApiError::from(emby_db::DbError::test_sqlstate("23505")).into_response();
        assert_eq!(orm_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let orm_body = to_bytes(orm_resp.into_body(), usize::MAX).await.unwrap();
        let orm_json: serde_json::Value = serde_json::from_slice(&orm_body).unwrap();
        assert_eq!(orm_json["error_code"], "DatabaseError");
        assert_eq!(orm_json["message"], "Internal server error");
        assert!(!String::from_utf8_lossy(&orm_body).contains("secret"));
    }

    #[tokio::test]
    async fn native_probe_unavailable_does_not_expose_internal_build_details() {
        let err = ApiError::NativeProbeUnavailable;
        assert!(matches!(err, ApiError::NativeProbeUnavailable));
        assert!(err.to_string().contains("Native media probing"));

        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let raw = std::str::from_utf8(&body).unwrap();
        let value: serde_json::Value = serde_json::from_str(raw).unwrap();
        assert_eq!(value["error_code"], "MediaProbeError");
        assert_eq!(value["message"], "Internal server error");

        let lowercase = raw.to_ascii_lowercase();
        for detail in ["native", "build", "unavailable", "ffmpeg"] {
            assert!(!lowercase.contains(detail), "response leaked {detail}");
        }
    }

    #[tokio::test]
    async fn upstream_and_availability_errors_return_non_500_with_actionable_messages() {
        let cases = [
            (
                ApiError::BadGateway("源 Emby 服务返回异常状态（HTTP 502）".into()),
                StatusCode::BAD_GATEWAY,
                "BadGateway",
                "源 Emby 服务返回异常状态（HTTP 502）",
            ),
            (
                ApiError::GatewayTimeout("连接源 Emby 超时".into()),
                StatusCode::GATEWAY_TIMEOUT,
                "GatewayTimeout",
                "连接源 Emby 超时",
            ),
            (
                ApiError::ServiceUnavailable("上游 API 触发限流，请稍后重试".into()),
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailable",
                "上游 API 触发限流，请稍后重试",
            ),
        ];

        for (error, expected_status, expected_code, expected_message) in cases {
            let response = error.into_response();
            assert_eq!(response.status(), expected_status);
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(value["error_code"], expected_code);
            assert_eq!(value["message"], expected_message);
        }
    }
}
