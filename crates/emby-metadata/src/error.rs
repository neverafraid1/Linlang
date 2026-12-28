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
    TransientGateway(String),

    #[error("{0}")]
    RateLimited(String),

    #[error("{0}")]
    Cancelled(String),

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

impl MetadataError {
    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled(_))
    }

    /// A gateway response can also indicate malformed JSON or an invalid
    /// upstream contract. Only explicitly classified failures can be retried.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::TransientGateway(_) | Self::GatewayTimeout(_) | Self::RateLimited(_) => true,
            Self::Db(error) => error.is_retryable_db_error(),
            Self::IoError(error) | Self::Scanner(emby_scanner::ScannerError::IoError(error)) => {
                is_transient_io(error.kind())
            }
            _ => false,
        }
    }
}

pub(crate) fn is_transient_io(kind: std::io::ErrorKind) -> bool {
    use std::io::ErrorKind;
    matches!(
        kind,
        ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionRefused
            | ErrorKind::BrokenPipe
            | ErrorKind::TimedOut
            | ErrorKind::UnexpectedEof
            | ErrorKind::Interrupted
            | ErrorKind::WouldBlock
            | ErrorKind::NotConnected
    )
}
