//! Database failures retain their driver source even when SeaORM shares it.
use std::sync::Arc;
use thiserror::Error;

pub type DbResult<T> = Result<T, DbError>;

#[derive(Debug, Error)]
#[error("{0}")]
pub struct DriverError(#[source] Arc<sqlx::Error>);

#[derive(Debug, Error)]
#[error("{0}")]
pub struct OrmError(#[source] sea_orm::DbErr);

#[derive(Debug, Error)]
pub enum DbError {
    #[error("资源未找到: {0}")]
    NotFound(String),

    #[error("Missing parent {0}")]
    MissingParent(i64),

    #[error("{0}")]
    Conflict(String),

    #[error("验证错误: {0}")]
    ValidationError(String),

    #[error("内部错误: {0}")]
    InternalError(String),

    #[error("I/O 错误: {0}")]
    IoError(#[from] std::io::Error),
    #[error("数据库错误: {0}")]
    Driver(#[source] DriverError),
    #[error("数据库错误: {0}")]
    Orm(#[source] OrmError),
}

impl From<sqlx::Error> for DbError {
    fn from(error: sqlx::Error) -> Self {
        Self::Driver(DriverError(Arc::new(error)))
    }
}

impl From<sea_orm::DbErr> for DbError {
    fn from(error: sea_orm::DbErr) -> Self {
        use sea_orm::{DbErr, RuntimeErr};
        match error {
            DbErr::RecordNotFound(_) => sqlx::Error::RowNotFound.into(),
            DbErr::Exec(RuntimeErr::SqlxError(source))
            | DbErr::Query(RuntimeErr::SqlxError(source))
            | DbErr::Conn(RuntimeErr::SqlxError(source)) => Self::Driver(DriverError(source)),
            other => Self::Orm(OrmError(other)),
        }
    }
}

impl DbError {
    pub fn sqlstate_code(&self) -> Option<std::borrow::Cow<'_, str>> {
        match self {
            Self::Driver(error) => error.0.as_database_error()?.code(),
            _ => None,
        }
    }

    pub(crate) fn constraint_name(&self) -> Option<&str> {
        match self {
            Self::Driver(error) => error.0.as_database_error()?.constraint(),
            _ => None,
        }
    }

    pub fn is_db_not_found(&self) -> bool {
        matches!(self, Self::Driver(error) if matches!(*error.0, sqlx::Error::RowNotFound))
    }

    /// Returns the vanished parent version ID when an insert/hierarchy write
    /// failed because a cached parent no longer exists in `media_versions`.
    /// Cross-library, generic `NotFound`, and validation errors always return `None`.
    pub fn missing_parent_id(&self) -> Option<i64> {
        match self {
            Self::MissingParent(id) => Some(*id),
            _ => None,
        }
    }

    #[cfg(feature = "test-support")]
    pub fn test_sqlstate(code: &str) -> Self {
        crate::test_driver::sqlstate(code).into()
    }

    #[cfg(feature = "test-support")]
    pub fn test_transport(error: std::io::Error) -> Self {
        sqlx::Error::Io(error).into()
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
            Self::Driver(error) => Self::is_transient_sqlx_transport(&error.0),
            Self::Orm(error) => matches!(
                error.0,
                sea_orm::DbErr::ConnectionAcquire(sea_orm::ConnAcquireErr::Timeout)
            ),
            _ => false,
        }
    }

    /// Preserve the transport classification when SeaORM shares the driver error.
    fn is_transient_sqlx_transport(error: &sqlx::Error) -> bool {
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
}

#[cfg(test)]
mod tests {
    use super::*;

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
                let error = DbError::from(crate::test_driver::sqlstate(code));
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
            let error = DbError::from(sqlx::Error::Io(kind.into()));
            assert_eq!(error.is_retryable_db_error(), retryable, "{kind:?}");
        }
    }

    #[test]
    fn only_driver_transport_and_pool_errors_retry_without_sqlstate() {
        use sqlx::Error as Driver;

        for error in [Driver::PoolTimedOut, Driver::WorkerCrashed] {
            assert!(DbError::from(error).is_retryable_db_error());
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
            assert!(!DbError::from(error).is_retryable_db_error());
        }
        for error in [
            DbError::InternalError("connection reset".into()),
            DbError::ValidationError("bad input".into()),
            DbError::NotFound("task".into()),
            DbError::MissingParent(42),
            DbError::IoError(std::io::ErrorKind::ConnectionReset.into()),
            DbError::Orm(OrmError(sea_orm::DbErr::Custom("pool timed out".into()))),
        ] {
            assert!(!error.is_retryable_db_error());
        }
    }

    #[test]
    fn typed_missing_parent_error_never_matches_generic_not_found_strings() {
        let missing = DbError::MissingParent(42);
        assert_eq!(missing.missing_parent_id(), Some(42));
        assert_eq!(missing.to_string(), "Missing parent 42");
        assert!(!missing.is_retryable_db_error());

        for other in [
            DbError::NotFound("Missing parent 42".into()),
            DbError::NotFound("Item 42 not found".into()),
            DbError::ValidationError("Missing parent 42".into()),
            DbError::Conflict("Missing parent 42".into()),
        ] {
            assert_eq!(other.missing_parent_id(), None, "{other:?}");
        }
    }
}
