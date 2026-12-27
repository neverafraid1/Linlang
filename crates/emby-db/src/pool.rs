use emby_core::error::AppResult;
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use std::str::FromStr;
use std::time::Duration;

/// 创建 PostgreSQL 连接池。迁移由 [`run_migrations`] 显式执行。
///
/// Linlang 作为单进程常驻 Rust 服务，直接通过 `sqlx::PgPool` 维护持久化连接池即可
/// （无需额外 PgBouncer 代理，避免破坏服务端 prepared statement 缓存与增加网络跳数）。
/// 调大单连接 prepared statement 缓存至 256 并关闭 `test_before_acquire`，避免每次
/// 借用连接前多做一次 Ping 往返。
pub async fn create_pool(database_url: &str, max_connections: u32) -> AppResult<PgPool> {
    let connect_options = PgConnectOptions::from_str(database_url)?
        .application_name("linlang")
        .statement_cache_capacity(256)
        .options([("jit", "off")]);

    let pool = PgPoolOptions::new()
        .max_connections(max_connections)
        .min_connections(2)
        .acquire_timeout(Duration::from_secs(30))
        .idle_timeout(Duration::from_secs(300))
        .max_lifetime(Duration::from_secs(1800))
        .test_before_acquire(false)
        .connect_with(connect_options)
        .await?;

    Ok(pool)
}

/// 运行所有待执行的数据库迁移
/// 迁移文件位于 workspace 根目录的 migrations/ 目录
/// 注意：此函数在运行时执行，不需要编译时数据库连接
pub async fn run_migrations(pool: &PgPool) -> AppResult<()> {
    // Production images place migrations beside the process working directory,
    // while workspace test packages run with their own package directory as cwd.
    let runtime_path = std::path::Path::new("./migrations");
    let workspace_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../migrations");
    let migration_path = if tokio::fs::metadata(runtime_path)
        .await
        .is_ok_and(|m| m.is_dir())
    {
        runtime_path
    } else {
        workspace_path.as_path()
    };
    let migrator = sqlx::migrate::Migrator::new(migration_path)
        .await
        .map_err(sqlx::Error::from)?;
    migrator.run(pool).await.map_err(sqlx::Error::from)?;
    Ok(())
}

/// Verify the connected database before any ignored PostgreSQL test can migrate it.
#[cfg(test)]
pub(crate) async fn migrated_test_pool(
    max_connections: u32,
) -> Result<PgPool, Box<dyn std::error::Error>> {
    use crate::orm::{fetch_optional_value, orm_db};
    use sea_orm::sea_query::{Expr, Query};

    let url = std::env::var("TEST_DATABASE_URL")?;
    let pool = create_pool(&url, max_connections).await?;
    let mut query = Query::select();
    query.expr(Expr::cust("current_database()"));
    let database = fetch_optional_value::<String>(&orm_db(&pool), &query)
        .await?
        .ok_or("current_database() returned no row")?;
    assert!(
        database.ends_with("_test"),
        "Refusing to migrate non-test database {database}"
    );
    run_migrations(&pool).await?;
    Ok(pool)
}

/// Drops and recreates the `public` schema using a dedicated short-lived
/// connection so a full backup restore can load dumps from older migrations
/// without failing on newer tables' foreign keys to `users(id)` etc.
pub async fn reset_public_schema(database_url: &str) -> AppResult<()> {
    use sqlx::{Connection, Executor};

    let options = PgConnectOptions::from_str(database_url)?;
    let mut conn = sqlx::PgConnection::connect_with(&options).await?;
    conn.execute("DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public;")
        .await?;
    conn.close().await?;
    Ok(())
}

/// Allowlisted lock-free PostgreSQL daily maintenance statements.
///
/// Strictly excludes blocking table-rewrite commands (`VACUUM FULL`, `REINDEX`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockFreeMaintenanceOp {
    AnalyzeMediaEntities,
    AnalyzeMediaVersions,
    AnalyzePersonLibraryCredits,
    AnalyzeImages,
    AnalyzeUserItemData,
    AnalyzeActivityLog,
    VacuumAnalyzeActivityLog,
    VacuumAnalyzeSessions,
    VacuumAnalyzePlaybackActivity,
}

impl LockFreeMaintenanceOp {
    const fn sql(self) -> &'static str {
        match self {
            Self::AnalyzeMediaEntities => "ANALYZE media_entities",
            Self::AnalyzeMediaVersions => "ANALYZE media_versions",
            Self::AnalyzePersonLibraryCredits => "ANALYZE person_library_credits",
            Self::AnalyzeImages => "ANALYZE images",
            Self::AnalyzeUserItemData => "ANALYZE user_item_data",
            Self::AnalyzeActivityLog => "ANALYZE activity_log",
            Self::VacuumAnalyzeActivityLog => "VACUUM (ANALYZE) activity_log",
            Self::VacuumAnalyzeSessions => "VACUUM (ANALYZE) sessions",
            Self::VacuumAnalyzePlaybackActivity => "VACUUM (ANALYZE) playback_activity",
        }
    }

    pub const fn label(self) -> &'static str {
        self.sql()
    }

    /// Returns the `public` table name for pure `ANALYZE` operations so daily
    /// maintenance can skip expensive expression-index sampling when PostgreSQL
    /// `autoanalyze` statistics are already fresh.
    pub const fn analyze_only_table(self) -> Option<&'static str> {
        match self {
            Self::AnalyzeMediaEntities => Some("media_entities"),
            Self::AnalyzeMediaVersions => Some("media_versions"),
            Self::AnalyzePersonLibraryCredits => Some("person_library_credits"),
            Self::AnalyzeImages => Some("images"),
            Self::AnalyzeUserItemData => Some("user_item_data"),
            Self::AnalyzeActivityLog => Some("activity_log"),
            Self::VacuumAnalyzeActivityLog
            | Self::VacuumAnalyzeSessions
            | Self::VacuumAnalyzePlaybackActivity => None,
        }
    }
}

/// Runs a non-transactional PostgreSQL maintenance statement (`ANALYZE` /
/// `VACUUM (ANALYZE)`) on a dedicated short-lived connection with OLTP
/// 1-second slow-statement logging disabled, keeping long catalog sampling off
/// the request pool.
pub(crate) async fn execute_lock_free_maintenance(
    pool: &PgPool,
    op: LockFreeMaintenanceOp,
) -> AppResult<()> {
    use sqlx::{ConnectOptions, Connection, Executor};

    let options = (*pool.connect_options())
        .clone()
        .disable_statement_logging();
    let mut conn = options.connect().await?;
    let res = conn.execute(op.sql()).await;
    let _ = conn.close().await;
    res?;
    Ok(())
}
