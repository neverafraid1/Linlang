//! Errors intrinsic to shared domain values, independent of transport and storage.

pub type DomainResult<T> = Result<T, DomainError>;

#[derive(Clone, Debug, thiserror::Error)]
pub enum DomainError {
    #[error("内部错误: {0}")]
    InvalidConfiguration(String),
}
