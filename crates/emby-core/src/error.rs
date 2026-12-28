use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::json;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum AppError {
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

    #[error("数据库错误: {0}")]
    DatabaseError(#[from] sqlx::Error),

    #[error("数据库错误: {message}")]
    OrmDatabaseError {
        code: Option<String>,
        message: String,
        /// Connection or transport failure when no SQLSTATE is available.
        retryable: bool,
    },

    #[error("媒体探测错误: {path} - {reason}")]
    MediaProbeError { path: String, reason: String },

    #[error("Native media probing is unavailable in this build")]
    NativeProbeUnavailable,

    #[error("转码错误: {0}")]
    TranscodeError(String),

    #[error("I/O 错误: {0}")]
    IoError(#[from] std::io::Error),
}

impl AppError {
    pub fn plain_text_status(status_code: u16, message: impl Into<String>) -> Self {
        Self::PlainText {
            status: StatusCode::from_u16(status_code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            message: message.into(),
        }
    }

    /// Returns the PostgreSQL SQLSTATE error code (e.g. `"23505"`, `"23503"`)
    /// if this error originated from a database constraint or execution error,
    /// without requiring callers outside `emby-db` to match on `sqlx::Error`.
    pub fn sqlstate_code(&self) -> Option<std::borrow::Cow<'_, str>> {
        match self {
            Self::DatabaseError(sqlx::Error::Database(db_err)) => db_err.code(),
            Self::OrmDatabaseError { code, .. } => code.as_deref().map(std::borrow::Cow::Borrowed),
            _ => None,
        }
    }

    /// A server SQLSTATE takes precedence over connection-level error metadata.
    pub fn is_retryable_db_error(&self) -> bool {
        if let Some(code) = self.sqlstate_code() {
            return matches!(
                code.as_ref(),
                // Lock contention, transaction conflicts and ambiguous completion.
                "55P03" | "40001" | "40P01" | "40003"
                // Connection exceptions other than protocol violations.
                | "08000" | "08001" | "08003" | "08004" | "08006" | "08007"
                // Resource pressure, excluding configuration limits.
                | "53000" | "53100" | "53200" | "53300"
                // Shutdown and temporary unavailability.
                | "57P01" | "57P02" | "57P03" | "57P05"
            );
        }
        match self {
            Self::DatabaseError(error) => Self::is_transient_sqlx_transport(error),
            Self::OrmDatabaseError { retryable, .. } => *retryable,
            _ => false,
        }
    }

    /// Preserve the transport classification when SeaORM shares the driver error.
    pub fn is_transient_sqlx_transport(error: &sqlx::Error) -> bool {
        use std::io::ErrorKind;

        match error {
            sqlx::Error::Io(err) => matches!(
                err.kind(),
                ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::ConnectionRefused
                    | ErrorKind::BrokenPipe
                    | ErrorKind::TimedOut
                    | ErrorKind::UnexpectedEof
                    | ErrorKind::Interrupted
                    | ErrorKind::WouldBlock
                    | ErrorKind::NotConnected
            ),
            sqlx::Error::PoolTimedOut | sqlx::Error::WorkerCrashed => true,
            _ => false,
        }
    }

    /// Returns `true` when a database query expected a row that was not found.
    pub fn is_db_not_found(&self) -> bool {
        matches!(self, Self::DatabaseError(sqlx::Error::RowNotFound))
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        if let AppError::PlainText { status, message } = self {
            return (
                status,
                [(axum::http::header::CONTENT_TYPE, "text/plain")],
                message,
            )
                .into_response();
        }

        if let AppError::TooManyRequests {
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
            AppError::PlainText { .. } | AppError::TooManyRequests { .. } => {
                unreachable!("special errors return above")
            }
            AppError::NotFound(_) => (StatusCode::NOT_FOUND, "NotFound"),
            AppError::Unauthorized(_) => (StatusCode::UNAUTHORIZED, "Unauthorized"),
            AppError::Forbidden(_) => (StatusCode::FORBIDDEN, "Forbidden"),
            AppError::Conflict(_) => (StatusCode::CONFLICT, "Conflict"),
            AppError::ValidationError(_) => (StatusCode::BAD_REQUEST, "ValidationError"),
            AppError::BadGateway(_) => (StatusCode::BAD_GATEWAY, "BadGateway"),
            AppError::GatewayTimeout(_) => (StatusCode::GATEWAY_TIMEOUT, "GatewayTimeout"),
            AppError::ServiceUnavailable(_) => {
                (StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
            }
            AppError::InternalError(_) => (StatusCode::INTERNAL_SERVER_ERROR, "InternalError"),
            AppError::DatabaseError(_) | AppError::OrmDatabaseError { .. } => {
                (StatusCode::INTERNAL_SERVER_ERROR, "DatabaseError")
            }
            AppError::MediaProbeError { .. } | AppError::NativeProbeUnavailable => {
                (StatusCode::INTERNAL_SERVER_ERROR, "MediaProbeError")
            }
            AppError::TranscodeError(_) => (StatusCode::INTERNAL_SERVER_ERROR, "TranscodeError"),
            AppError::IoError(_) => (StatusCode::INTERNAL_SERVER_ERROR, "IoError"),
        };

        let message = match &self {
            // Database errors, local paths, FFmpeg commands and internal failures
            // belong in server logs, not in responses visible to clients.
            AppError::InternalError(_)
            | AppError::DatabaseError(_)
            | AppError::OrmDatabaseError { .. }
            | AppError::MediaProbeError { .. }
            | AppError::NativeProbeUnavailable
            | AppError::TranscodeError(_)
            | AppError::IoError(_) => {
                tracing::error!(error = %self, error_code, "request failed");
                "Internal server error".to_string()
            }
            AppError::BadGateway(_)
            | AppError::GatewayTimeout(_)
            | AppError::ServiceUnavailable(_) => {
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

pub type AppResult<T> = Result<T, AppError>;

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;

    #[test]
    fn sqlstate_retry_allowlist_takes_precedence_over_connection_metadata() {
        let transient = [
            "55P03", "40001", "40P01", "40003", "08000", "08001", "08003", "08004", "08006",
            "08007", "53000", "53100", "53200", "53300", "57P01", "57P02", "57P03", "57P05",
        ];
        let permanent = [
            "22P02", "23514", "42P01", "0A000", "25P02", "26000", "44000", "08P01", "57P04",
            "08002", "53P01", "53400", "57014", "57P99", "55000", "XX000",
        ];
        for (expected, codes) in [(true, &transient[..]), (false, &permanent[..])] {
            for &code in codes {
                let error = AppError::OrmDatabaseError {
                    code: Some(code.into()),
                    message: String::new(),
                    retryable: !expected,
                };
                assert_eq!(error.is_retryable_db_error(), expected, "{code}");
            }
        }
    }

    #[test]
    fn sqlx_io_retries_only_transient_kinds() {
        use std::io::ErrorKind;

        for (kind, retryable) in [
            (ErrorKind::ConnectionReset, true),
            (ErrorKind::ConnectionAborted, true),
            (ErrorKind::ConnectionRefused, true),
            (ErrorKind::BrokenPipe, true),
            (ErrorKind::TimedOut, true),
            (ErrorKind::UnexpectedEof, true),
            (ErrorKind::Interrupted, true),
            (ErrorKind::WouldBlock, true),
            (ErrorKind::NotConnected, true),
            (ErrorKind::PermissionDenied, false),
            (ErrorKind::NotFound, false),
            (ErrorKind::InvalidInput, false),
            (ErrorKind::InvalidData, false),
            (ErrorKind::Unsupported, false),
            (ErrorKind::Other, false),
        ] {
            let error = AppError::DatabaseError(sqlx::Error::Io(kind.into()));
            assert_eq!(error.is_retryable_db_error(), retryable, "{kind:?}");
        }
    }

    #[test]
    fn only_driver_transport_and_pool_errors_retry_without_sqlstate() {
        use sqlx::Error as Driver;

        for error in [Driver::PoolTimedOut, Driver::WorkerCrashed] {
            assert!(AppError::DatabaseError(error).is_retryable_db_error());
        }
        for error in [
            Driver::PoolClosed,
            Driver::Protocol("connection".into()),
            Driver::Tls("handshake".into()),
            Driver::Configuration("url".into()),
            Driver::InvalidArgument("argument".into()),
            Driver::RowNotFound,
            Driver::TypeNotFound {
                type_name: "type".into(),
            },
            Driver::ColumnIndexOutOfBounds { index: 1, len: 1 },
            Driver::ColumnNotFound("column".into()),
            Driver::ColumnDecode {
                index: "column".into(),
                source: "value".into(),
            },
            Driver::Encode("value".into()),
            Driver::Decode("value".into()),
            Driver::AnyDriverError("mapping".into()),
            Driver::Migrate(Box::new(sqlx::migrate::MigrateError::VersionMissing(1))),
            Driver::InvalidSavePointStatement,
            Driver::BeginFailed,
        ] {
            assert!(!AppError::DatabaseError(error).is_retryable_db_error());
        }
        for error in [
            AppError::InternalError("connection reset".into()),
            AppError::ValidationError("bad input".into()),
            AppError::NotFound("task".into()),
            AppError::IoError(std::io::ErrorKind::ConnectionReset.into()),
            AppError::OrmDatabaseError {
                code: None,
                message: "pool timed out".into(),
                retryable: false,
            },
        ] {
            assert!(!error.is_retryable_db_error());
        }
    }

    #[tokio::test]
    async fn plain_text_errors_preserve_emby_status_and_body() {
        let response = AppError::plain_text_status(
            403,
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
        let response = AppError::InternalError(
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

        let orm_resp = AppError::OrmDatabaseError {
            code: Some("23505".into()),
            message: "SELECT secret FROM users".into(),
            retryable: false,
        }
        .into_response();
        assert_eq!(orm_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let orm_body = to_bytes(orm_resp.into_body(), usize::MAX).await.unwrap();
        let orm_json: serde_json::Value = serde_json::from_slice(&orm_body).unwrap();
        assert_eq!(orm_json["error_code"], "DatabaseError");
        assert_eq!(orm_json["message"], "Internal server error");
        assert!(!String::from_utf8_lossy(&orm_body).contains("secret"));
    }

    #[tokio::test]
    async fn native_probe_unavailable_does_not_expose_internal_build_details() {
        let err = AppError::NativeProbeUnavailable;
        assert!(matches!(err, AppError::NativeProbeUnavailable));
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
                AppError::BadGateway("源 Emby 服务返回异常状态（HTTP 502）".into()),
                StatusCode::BAD_GATEWAY,
                "BadGateway",
                "源 Emby 服务返回异常状态（HTTP 502）",
            ),
            (
                AppError::GatewayTimeout("连接源 Emby 超时".into()),
                StatusCode::GATEWAY_TIMEOUT,
                "GatewayTimeout",
                "连接源 Emby 超时",
            ),
            (
                AppError::ServiceUnavailable("上游 API 触发限流，请稍后重试".into()),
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
