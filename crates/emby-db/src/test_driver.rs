//! Deterministic SQLSTATE injection without a live database.
use std::borrow::Cow;
use std::error::Error;

#[derive(Debug)]
struct PgFailure(String);

impl std::fmt::Display for PgFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "injected PostgreSQL error {}", self.0)
    }
}

impl Error for PgFailure {}

impl sqlx::error::DatabaseError for PgFailure {
    fn message(&self) -> &str {
        "injected PostgreSQL error"
    }
    fn code(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Borrowed(&self.0))
    }
    fn as_error(&self) -> &(dyn Error + Send + Sync + 'static) {
        self
    }
    fn as_error_mut(&mut self) -> &mut (dyn Error + Send + Sync + 'static) {
        self
    }
    fn into_error(self: Box<Self>) -> Box<dyn Error + Send + Sync + 'static> {
        self
    }
    fn kind(&self) -> sqlx::error::ErrorKind {
        match self.0.as_str() {
            "23505" => sqlx::error::ErrorKind::UniqueViolation,
            "23503" => sqlx::error::ErrorKind::ForeignKeyViolation,
            _ => sqlx::error::ErrorKind::Other,
        }
    }
}

pub(crate) fn sqlstate(code: &str) -> sqlx::Error {
    sqlx::Error::Database(Box::new(PgFailure(code.to_owned())))
}
