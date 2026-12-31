use crate::error::DbResult;
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use std::net::IpAddr;
use std::str::FromStr;
use std::time::Duration;

pub async fn ping(pool: &PgPool) -> DbResult<()> {
    crate::orm::orm_db(pool)
        .ping()
        .await
        .map_err(crate::orm::orm_err)
}

/// 创建 PostgreSQL 连接池。迁移由 [`run_migrations`] 显式执行。
///
/// Linlang 作为单进程常驻 Rust 服务，直接通过 `sqlx::PgPool` 维护持久化连接池即可
/// （无需额外 PgBouncer 代理，避免破坏服务端 prepared statement 缓存与增加网络跳数）。
/// 调大单连接 prepared statement 缓存至 256 并关闭 `test_before_acquire`，避免每次
/// 借用连接前多做一次 Ping 往返。
pub async fn create_pool(database_url: &str, max_connections: u32) -> DbResult<PgPool> {
    let connect_options = PgConnectOptions::from_str(database_url)?
        .application_name("linlang")
        .statement_cache_capacity(256)
        .options([("jit", "off")]);

    connect_pool(connect_options, max_connections).await
}

async fn connect_pool(connect_options: PgConnectOptions, max_connections: u32) -> DbResult<PgPool> {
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

/// 首次启动在空库内建表。后续启动与备份恢复共用二进制内的建库脚本和 SQLx 校验和。
pub async fn run_migrations(pool: &PgPool) -> DbResult<()> {
    static SCHEMA: sqlx::migrate::Migrator = sqlx::migrate!("../../migrations/pg19");
    SCHEMA.run(pool).await.map_err(sqlx::Error::from)?;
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

#[cfg(feature = "test-support")]
async fn prepare_scheduled_task_test_db(url: &str) -> DbResult<PgConnectOptions> {
    use crate::error::DbError;

    const SCHEDULED_TASK_TEST_DB: &str = "linlang_ci_app_test";

    let connect_options = PgConnectOptions::from_str(url)?;
    if connect_options.get_database() != Some(SCHEDULED_TASK_TEST_DB) {
        return Err(DbError::ValidationError(format!(
            "Scheduled task tests require an explicit connection to {SCHEDULED_TASK_TEST_DB}"
        )));
    }

    let prep_pool = PgPoolOptions::new()
        .max_connections(1)
        .min_connections(0)
        .acquire_timeout(Duration::from_secs(30))
        .test_before_acquire(false)
        .connect_with(connect_options.clone())
        .await?;
    let prepared = async {
        let database: String = sqlx::query_scalar("SELECT current_database()")
            .fetch_one(&prep_pool)
            .await?;
        if database != SCHEDULED_TASK_TEST_DB {
            return Err(DbError::ValidationError(format!(
                "Refusing to migrate {database}, expected {SCHEDULED_TASK_TEST_DB}"
            )));
        }
        run_migrations(&prep_pool).await
    }
    .await;
    prep_pool.close().await;
    prepared?;
    Ok(connect_options)
}

/// Open independent sessions for row-lock tests on public.scheduled_tasks.
#[cfg(feature = "test-support")]
pub async fn scheduled_task_multi_conn_test_pool(
    url: &str,
    max_connections: u32,
) -> DbResult<PgPool> {
    let options = prepare_scheduled_task_test_db(url).await?;
    let pool = PgPoolOptions::new()
        .max_connections(max_connections)
        .test_before_acquire(false)
        .connect_with(options.options([("search_path", "public")]))
        .await?;
    Ok(pool)
}

/// Give task tests private schedules, persisted settings and playback history.
#[cfg(feature = "test-support")]
pub async fn scheduled_task_test_pool(url: &str) -> DbResult<PgPool> {
    let connect_options = prepare_scheduled_task_test_db(url).await?;

    // Temporary tables belong to this connection for the life of the test.
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .min_connections(1)
        .idle_timeout(None)
        .max_lifetime(None)
        .acquire_timeout(Duration::from_secs(30))
        .test_before_acquire(false)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query(
                    "CREATE TEMP TABLE scheduled_tasks (LIKE public.scheduled_tasks INCLUDING ALL)",
                )
                .execute(&mut *conn)
                .await?;
                sqlx::query("CREATE TEMP TABLE server_settings (LIKE public.server_settings INCLUDING ALL)")
                    .execute(&mut *conn)
                    .await?;
                sqlx::query("CREATE TEMP TABLE playback_activity (LIKE public.playback_activity INCLUDING ALL)")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect_with(connect_options)
        .await?;
    Ok(pool)
}

/// Transport options without credentials. SQLx exposes its effective paths
/// and hostaddr only through ConnectOptions serialization. Never reparse the
/// lossy URL for a connection (in particular it prefixes paths with "file: ").
pub fn backup_transport(
    pool: &PgPool,
) -> DbResult<std::collections::BTreeMap<&'static str, String>> {
    use sqlx::ConnectOptions;
    let options = pool.connect_options();
    let projection = (*options)
        .clone()
        .host("localhost")
        .username("backup")
        .password("")
        .database("backup")
        .to_url_lossy();
    let mut settings = std::collections::BTreeMap::new();
    for (key, value) in projection.query_pairs() {
        let name = match key.as_ref() {
            "hostaddr" => "PGHOSTADDR",
            "sslmode" => "PGSSLMODE",
            "sslrootcert" => "PGSSLROOTCERT",
            "sslcert" => "PGSSLCERT",
            "sslkey" => "PGSSLKEY",
            _ => continue,
        };
        let raw = if matches!(name, "PGSSLROOTCERT" | "PGSSLCERT" | "PGSSLKEY") {
            value.strip_prefix("file: ").ok_or_else(endpoint_mismatch)?
        } else {
            &value
        };
        settings.insert(name, raw.to_owned());
    }
    Ok(settings)
}

fn endpoint_mismatch() -> crate::DbError {
    crate::DbError::ValidationError(
        "PostgreSQL backup endpoint or transport does not match the live connection".into(),
    )
}

/// A single live server, retaining the configured hostname for TLS/SNI.
/// Both destructive and verification connections reuse these exact options.
pub struct BackupEndpoint {
    options: PgConnectOptions,
    pub address: Option<IpAddr>,
    pub ssl_mode: &'static str,
}

type ServerIdentity = (Option<String>, Option<i32>, String, String, bool);

async fn server_identity(conn: &mut sqlx::PgConnection) -> DbResult<ServerIdentity> {
    // arch-guard: allow-raw-sql(PostgreSQL backend socket and TLS identity)
    Ok(sqlx::query_as(
        "SELECT pg_catalog.host(pg_catalog.inet_server_addr()), pg_catalog.inet_server_port(),
                pg_catalog.current_database()::text, session_user::text, ssl
           FROM pg_catalog.pg_stat_ssl WHERE pid = pg_catalog.pg_backend_pid()",
    )
    .fetch_one(conn)
    .await?)
}

fn effective_ssl_mode(mode: PgSslMode, tls: bool) -> DbResult<(PgSslMode, &'static str)> {
    // libpq may retry prefer in plaintext after a handshake failure. Freeze
    // the live negotiation for the entire backup/rollback operation.
    match (mode, tls) {
        (PgSslMode::Disable | PgSslMode::Prefer, false) => Ok((PgSslMode::Disable, "disable")),
        (PgSslMode::Require | PgSslMode::Prefer, true) => Ok((PgSslMode::Require, "require")),
        (PgSslMode::VerifyCa, true) => Ok((PgSslMode::VerifyCa, "verify-ca")),
        (PgSslMode::VerifyFull, true) => Ok((PgSslMode::VerifyFull, "verify-full")),
        _ => Err(endpoint_mismatch()),
    }
}

async fn verified_address(
    options: &PgConnectOptions,
    configured: Option<&str>,
    address: Option<&str>,
    port: Option<i32>,
) -> DbResult<Option<IpAddr>> {
    if options.get_socket().is_some() || options.get_host().starts_with('/') {
        return if address.is_none() && port.is_none() {
            Ok(None)
        } else {
            Err(endpoint_mismatch())
        };
    }
    let ip: IpAddr = address
        .ok_or_else(endpoint_mismatch)?
        .parse()
        .map_err(|_| endpoint_mismatch())?;
    if port != Some(i32::from(options.get_port())) {
        return Err(endpoint_mismatch());
    }
    let matches = if let Some(configured) = configured {
        configured.parse::<IpAddr>().ok() == Some(ip)
    } else {
        let host = options
            .get_host()
            .trim_start_matches('[')
            .trim_end_matches(']');
        tokio::net::lookup_host((host, options.get_port()))
            .await?
            .any(|candidate| candidate.ip() == ip)
    };
    matches.then_some(Some(ip)).ok_or_else(endpoint_mismatch)
}

impl BackupEndpoint {
    pub async fn verify(pool: &PgPool) -> DbResult<Self> {
        use sqlx::{ConnectOptions, Connection};
        let mut options = (*pool.connect_options()).clone();
        let live = {
            let mut conn = pool.acquire().await?;
            server_identity(&mut conn).await?
        };
        if live.2
            != options
                .get_database()
                .unwrap_or_else(|| options.get_username())
            || live.3 != options.get_username()
        {
            return Err(endpoint_mismatch());
        }
        let transport = backup_transport(pool)?;
        let address = verified_address(
            &options,
            transport.get("PGHOSTADDR").map(String::as_str),
            live.0.as_deref(),
            live.1,
        )
        .await?;
        if let Some(ip) = address {
            options = options.hostaddr(ip);
        }
        let (mode, ssl_mode) = effective_ssl_mode(options.get_ssl_mode(), live.4)?;
        options = options.ssl_mode(mode);
        let mut probe = options.connect().await?;
        let verified = server_identity(&mut probe).await?;
        probe.close().await?;
        if live != verified {
            return Err(endpoint_mismatch());
        }
        Ok(Self {
            options,
            address,
            ssl_mode,
        })
    }

    pub async fn open_pool(&self) -> DbResult<PgPool> {
        connect_pool(self.options.clone(), 2).await
    }
}

/// Only failures before sending the first DDL statement prove the restore
/// never started. In particular, a lost commit reply is not a safe abort.
#[derive(Debug, thiserror::Error)]
pub enum SchemaResetError {
    #[error("Cannot prepare schema reset: {0}")]
    BeforeMutation(#[source] crate::DbError),
    #[error("Schema reset started: {0}")]
    MutationStarted(#[source] crate::DbError),
}

// Quote identifiers on the server, including operator-created public tables.
// ONLY avoids implicitly walking inheritance trees in an unspecified order.
// PostgreSQL supports LOCK TABLE for tables, partitioned tables and views.
const LOCK_PUBLIC_RELATIONS: &str = r#"
DO $locks$
DECLARE relation record;
BEGIN
    FOR relation IN
        SELECT c.relname
        FROM pg_catalog.pg_class AS c
        JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p', 'v')
        ORDER BY c.oid
    LOOP
        EXECUTE pg_catalog.format(
            'LOCK TABLE ONLY public.%I IN ACCESS EXCLUSIVE MODE NOWAIT', relation.relname
        );
    END LOOP;
END;
$locks$;
"#;

/// Prepare an empty schema only through the preflighted endpoint. Hold the
/// NOWAIT locks through the DDL and commit on the same dedicated connection.
pub async fn reset_public_schema(endpoint: &BackupEndpoint) -> Result<(), SchemaResetError> {
    use SchemaResetError::{BeforeMutation, MutationStarted};
    use sqlx::{Connection, Executor};

    let mut conn = sqlx::PgConnection::connect_with(&endpoint.options)
        .await
        .map_err(|error| BeforeMutation(error.into()))?;
    let mut tx = conn
        .begin()
        .await
        .map_err(|error| BeforeMutation(error.into()))?;
    if let Err(error) = tx.execute(LOCK_PUBLIC_RELATIONS).await {
        tx.rollback()
            .await
            .map_err(|error| BeforeMutation(error.into()))?;
        return Err(BeforeMutation(error.into()));
    }
    if let Err(error) = tx
        .execute("DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public;")
        .await
    {
        tx.rollback()
            .await
            .map_err(|error| MutationStarted(error.into()))?;
        return Err(MutationStarted(error.into()));
    }
    tx.commit()
        .await
        .map_err(|error| MutationStarted(error.into()))?;
    conn.close()
        .await
        .map_err(|error| MutationStarted(error.into()))
}

/// Allowlisted lock-free PostgreSQL daily maintenance statements.
///
/// Strictly excludes blocking table-rewrite commands (`VACUUM FULL`, `REINDEX`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockFreeMaintenanceOp {
    AnalyzeMediaEntities,
    AnalyzeMediaVersions,
    AnalyzePersonCredits,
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
            Self::AnalyzePersonCredits => "ANALYZE person_credits",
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
            Self::AnalyzePersonCredits => Some("person_credits"),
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
) -> DbResult<()> {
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

#[cfg(test)]
#[cfg(feature = "test-support")]
mod tests {
    use super::*;
    use crate::error::DbError;
    use futures_util::FutureExt;

    #[tokio::test]
    async fn scheduled_task_test_pool_rejects_shared_and_template_databases() {
        async fn assert_rejected(url: &str) {
            match scheduled_task_test_pool(url).await {
                Err(DbError::ValidationError(_)) => {}
                Err(DbError::Driver(error)) => {
                    let Err(parse_error) = PgConnectOptions::from_str(url) else {
                        panic!("unexpected database error for {url}: {error}");
                    };
                    assert_eq!(error.to_string(), parse_error.to_string(), "{url}");
                }
                other => panic!("expected validation or parse error for {url}, got {other:?}"),
            }
        }

        for url in [
            "postgres://invalid.invalid:1/linlang",
            "postgres://invalid.invalid:1/linger",
            "postgres://invalid.invalid:1/postgres",
            "postgres://invalid.invalid:1/linlang_ci_test",
            "postgres://invalid.invalid:1/linlang_db_unit_test",
            "postgres://invalid.invalid:1/linlang_ci_server_test",
            "postgres://invalid.invalid:1/linlang_ci_integration_test",
            "postgres://invalid.invalid:1/linlang_backup_test",
            "postgres://invalid.invalid:1/linger_live_test",
            "postgres://invalid.invalid:1/linlang_test",
            "postgres://invalid.invalid:1",
            "postgres://invalid.invalid:1/",
            "postgres://linlang_ci_app_test:pass@invalid.invalid:1",
            "postgres://invalid.invalid:1/LINLANG_CI_APP_TEST",
            "",
            "not a PostgreSQL URL",
        ] {
            // Validation must finish on the first poll, before DNS or TCP can block.
            assert!(assert_rejected(url).now_or_never().is_some(), "{url}");
        }
    }
}

#[cfg(test)]
mod backup_tests {
    use super::*;
    use sqlx::ConnectOptions;

    #[tokio::test]
    async fn endpoint_requires_matching_socket_address_and_port() -> DbResult<()> {
        let tcp = PgConnectOptions::new_without_pgpass()
            .host("127.0.0.1")
            .port(5433);
        let ip = Some("127.0.0.1");
        assert!(
            verified_address(&tcp, None, ip, Some(5433))
                .await?
                .is_some()
        );
        assert!(verified_address(&tcp, None, ip, Some(5432)).await.is_err());
        assert!(
            verified_address(&tcp, None, Some("127.0.0.2"), Some(5433))
                .await
                .is_err()
        );
        assert!(verified_address(&tcp, None, None, None).await.is_err());
        let socket = tcp.socket("/run/pg");
        assert!(verified_address(&socket, None, None, None).await?.is_none());
        assert!(
            verified_address(&socket, None, ip, Some(5433))
                .await
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn tls_negotiation_cannot_downgrade_verified_modes() -> DbResult<()> {
        assert_eq!(effective_ssl_mode(PgSslMode::Prefer, false)?.1, "disable");
        assert_eq!(effective_ssl_mode(PgSslMode::Prefer, true)?.1, "require");
        for mode in [
            PgSslMode::Require,
            PgSslMode::VerifyCa,
            PgSslMode::VerifyFull,
        ] {
            assert!(effective_ssl_mode(mode, false).is_err());
            assert!(effective_ssl_mode(mode, true).is_ok());
        }
        assert!(effective_ssl_mode(PgSslMode::Allow, false).is_err());
        assert!(effective_ssl_mode(PgSslMode::Disable, true).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn hostaddr_connects_to_loopback_and_tls_refusal_never_sends_startup()
    -> Result<(), Box<dyn std::error::Error>> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let options = PgConnectOptions::new_without_pgpass()
            .host("database.invalid")
            .hostaddr(address.ip())
            .port(address.port())
            .ssl_mode(PgSslMode::VerifyFull);
        assert_eq!(options.get_host(), "database.invalid");
        let server = async {
            let (mut stream, _) = listener.accept().await?;
            let mut request = [0; 8];
            if stream.read(&mut request[..1]).await? == 0 {
                // Without a TLS feature SQLx must fail before sending any
                // bytes. With rustls enabled it must issue SSLRequest.
                return Ok(false);
            }
            stream.read_exact(&mut request[1..]).await?;
            assert_eq!(request, [0, 0, 0, 8, 4, 210, 22, 47]);
            stream.write_all(b"N").await?;
            assert_eq!(stream.read(&mut [0]).await?, 0);
            Ok::<_, std::io::Error>(true)
        };
        let (result, probe) = tokio::join!(options.connect(), server);
        let Err(sqlx::Error::Tls(error)) = result else {
            panic!("TLS refusal must stop the connection")
        };
        if probe? {
            assert!(error.to_string().contains("server does not support TLS"));
        } else {
            assert!(error.to_string().contains("without TLS support"));
        }
        Ok(())
    }
}
