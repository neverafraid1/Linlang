use thiserror::Error;

pub type ScannerResult<T> = Result<T, ScannerError>;

#[derive(Debug, Error)]
pub enum ScannerError {
    #[error("验证错误: {0}")]
    ValidationError(String),

    #[error("I/O 错误: {0}")]
    IoError(#[from] std::io::Error),
}
