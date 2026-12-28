pub mod error;
pub use error::{DbError, DbResult};

#[allow(dead_code, unused_imports)]
pub(crate) mod entities;
#[allow(dead_code)]
pub(crate) mod entities_ext;
pub mod models;
pub(crate) mod orm;
pub mod pool;
pub(crate) mod projections;
pub mod repo;

#[doc(hidden)]
pub use entities_ext::covered_seaorm_table_names;
pub use orm::{DbTransaction, begin_tx};
pub use sqlx::PgPool;

#[cfg(any(test, feature = "test-support"))]
mod test_driver;
