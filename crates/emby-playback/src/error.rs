use thiserror::Error;

pub type PlaybackResult<T> = Result<T, PlaybackError>;

#[derive(Debug, Error)]
pub enum PlaybackError {
    #[error("{0}")]
    Conflict(String),

    #[error("验证错误: {0}")]
    ValidationError(String),

    #[error("内部错误: {0}")]
    InternalError(String),
    #[error("Direct-link configuration unavailable")]
    DirectLinkUnavailable,
    #[error(transparent)]
    Db(#[from] emby_db::DbError),
    #[error(transparent)]
    Domain(#[from] emby_core::DomainError),
}
