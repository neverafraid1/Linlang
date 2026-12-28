use thiserror::Error;

pub type AppResult<T> = Result<T, AppError>;

#[derive(Debug, Error)]
pub enum AppError {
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
    Db(#[from] emby_db::DbError),
    #[error(transparent)]
    Media(#[from] emby_media::MediaError),
    #[error(transparent)]
    Metadata(#[from] emby_metadata::MetadataError),
    #[error(transparent)]
    Scanner(#[from] emby_scanner::ScannerError),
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
