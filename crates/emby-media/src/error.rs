use thiserror::Error;

pub type MediaResult<T> = Result<T, MediaError>;

#[derive(Debug, Error)]
pub enum MediaError {
    #[error("{0}")]
    GatewayTimeout(String),
    #[error("资源未找到: {0}")]
    NotFound(String),

    #[error("禁止访问: {0}")]
    Forbidden(String),

    #[error("验证错误: {0}")]
    ValidationError(String),

    #[error("内部错误: {0}")]
    InternalError(String),

    #[error("媒体探测错误: {path} - {reason}")]
    MediaProbeError { path: String, reason: String },

    #[error("Media probe timed out for {path}: {reason}")]
    ProbeTimeout { path: String, reason: String },

    #[error("Native media probing is unavailable in this build")]
    NativeProbeUnavailable,

    #[error("转码错误: {0}")]
    TranscodeError(String),

    #[error("I/O 错误: {0}")]
    IoError(#[from] std::io::Error),
    #[error("Transcode capacity reached. Please try again shortly.")]
    TranscodeCapacity,

    #[error("{0}")]
    ServiceUnavailable(String),
}
