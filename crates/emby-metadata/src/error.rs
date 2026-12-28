use thiserror::Error;

pub type ProviderResult<T> = Result<T, MetadataError>;

#[derive(Debug, Error)]
pub enum MetadataError {
    #[error("资源未找到: {0}")]
    NotFound(String),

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
    #[error(transparent)]
    Db(#[from] emby_db::DbError),
    #[error(transparent)]
    Scanner(#[from] emby_scanner::ScannerError),
}
