use super::*;

/// Use the running pool's resolved endpoint and identity (including platform
/// defaults). Only settings without public pool accessors need URL translation.
/// No credentials or connection strings are ever passed on the command line.
pub(super) struct PgConnectionParams {
    pub(super) database: String,
    env: PgEnvironment,
}

pub(super) struct VerifiedEndpoint {
    pub(super) params: PgConnectionParams,
    pub(super) connection: emby_db::pool::BackupEndpoint,
}

impl VerifiedEndpoint {
    pub(super) async fn verify(state: &BackupContext) -> AppResult<Self> {
        let mut params = PgConnectionParams::from_pool(&state.config.database_url, &state.db)?;
        let connection = emby_db::pool::BackupEndpoint::verify(&state.db).await?;
        if let Some(address) = connection.address {
            params.env.insert("PGHOSTADDR", address.to_string());
        }
        params
            .env
            .insert("PGSSLMODE", connection.ssl_mode.to_owned());
        Ok(Self { params, connection })
    }

    /// Exercise the actual libpq client before closing the pool. pg_dump is
    /// also shipped in environments without a separate psql executable.
    pub(super) async fn check_restore_client(&self, state: &BackupContext) -> AppResult<()> {
        let mut command = self.params.command("pg_dump");
        command
            .arg("--schema-only")
            .arg("--exclude-table=*")
            .stdout(Stdio::null());
        run_child(&mut command, "pg_dump", Some(state), false).await
    }
}

fn invalid_parameters() -> AppError {
    AppError::ValidationError("Invalid or ambiguous PostgreSQL backup endpoint".into())
}

fn tool_host(host: &str) -> AppResult<String> {
    if let Some(v6) = host.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        return v6
            .parse::<std::net::Ipv6Addr>()
            .map(|ip| ip.to_string())
            .map_err(|_| invalid_parameters());
    }
    if host.is_empty()
        || host.contains([',', '[', ']', '\0'])
        || host.starts_with('@')
        || (!host.starts_with('/') && host.contains('%'))
    {
        return Err(invalid_parameters());
    }
    Ok(host.to_owned())
}

type PgEnvironment = std::collections::BTreeMap<&'static str, String>;

// libpq service files can supply an endpoint or a second set of credentials.
// Clear overrides even for offline catalog inspection. Reintroduce only
// explicitly resolved settings for commands that need to connect.
fn pg_tool(tool: &str) -> Command {
    let mut command = Command::new(tool);
    for key in [
        "PGSERVICE",
        "PGSERVICEFILE",
        "PGPASSFILE",
        "PGOPTIONS",
        "PGHOST",
        "PGPORT",
        "PGDATABASE",
        "PGUSER",
        "PGHOSTADDR",
        "PGPASSWORD",
        "PGSSLMODE",
        "PGSSLROOTCERT",
        "PGSSLCERT",
        "PGSSLKEY",
        "PGREQUIRESSL",
        "PGTARGETSESSIONATTRS",
        "PGLOADBALANCEHOSTS",
        "PGSSLNEGOTIATION",
        "PGGSSENCMODE",
        "PGSSLCERTMODE",
        "PGSSLSNI",
        "PGSSLCRL",
        "PGSSLCRLDIR",
        "PGSSLMINPROTOCOLVERSION",
        "PGSSLMAXPROTOCOLVERSION",
        "PGCHANNELBINDING",
        "PGREQUIREAUTH",
    ] {
        command.env_remove(key);
    }
    command
}

impl PgConnectionParams {
    #[cfg(test)]
    pub(super) fn parse(database_url: &str) -> AppResult<Self> {
        let pool = emby_db::PgPool::connect_lazy(database_url).map_err(|_| invalid_parameters())?;
        Self::from_pool(database_url, &pool)
    }

    pub(super) fn from_pool(database_url: &str, pool: &emby_db::PgPool) -> AppResult<Self> {
        let url = reqwest::Url::parse(database_url).map_err(|_| invalid_parameters())?;
        if !matches!(url.scheme(), "postgres" | "postgresql") {
            return Err(invalid_parameters());
        }
        if let Some(authority) = url.host_str() {
            let decoded = urlencoding::decode(authority).map_err(|_| invalid_parameters())?;
            tool_host(if decoded.starts_with('/') {
                &decoded
            } else {
                authority
            })?;
        }
        let options = pool.connect_options();
        let host = match options.get_socket() {
            Some(path) => tool_host(path.to_str().ok_or_else(invalid_parameters)?)?,
            None => tool_host(options.get_host())?,
        };
        let database = options
            .get_database()
            .unwrap_or_else(|| options.get_username())
            .to_owned();
        // libpq treats --dbname as a connection string when it contains '='.
        if database.is_empty()
            || database.contains('=')
            || database.starts_with("postgres://")
            || database.starts_with("postgresql://")
            || options.get_username().is_empty()
            || options.get_port() == 0
        {
            return Err(invalid_parameters());
        }
        let mut env = PgEnvironment::from([
            ("PGHOST", host.clone()),
            ("PGPORT", options.get_port().to_string()),
            ("PGUSER", options.get_username().to_owned()),
            ("PGDATABASE", database.clone()),
        ]);
        Self::apply_credentials(&url, &mut env)?;
        if let Some(value) = options.get_options() {
            env.insert("PGOPTIONS", value.to_owned());
        }
        validate_transport(pool, &mut env)?;
        if host.starts_with('/') {
            env.remove("PGHOSTADDR");
        }
        if env.contains_key("PGPASSWORD") {
            env.remove("PGPASSFILE");
        }
        if env.values().any(|s| s.contains('\0') || s.is_empty()) {
            return Err(invalid_parameters());
        }
        Ok(Self { database, env })
    }

    fn apply_credentials(url: &reqwest::Url, env: &mut PgEnvironment) -> AppResult<()> {
        for key in [
            "PGHOSTADDR",
            "PGPASSWORD",
            "PGSSLMODE",
            "PGSSLROOTCERT",
            "PGSSLCERT",
            "PGSSLKEY",
        ] {
            if let Some(value) = std::env::var_os(key) {
                env.insert(key, value.into_string().map_err(|_| invalid_parameters())?);
            }
        }
        if let Some(password) = url.password() {
            env.insert(
                "PGPASSWORD",
                urlencoding::decode(password)
                    .map_err(|_| invalid_parameters())?
                    .into_owned(),
            );
        } else if !env.contains_key("PGPASSWORD")
            && let Ok(path) = std::env::var("PGPASSFILE")
        {
            env.insert("PGPASSFILE", path);
        }
        let mut explicit = std::collections::BTreeSet::new();
        for (key, value) in url.query_pairs() {
            let name = match key.as_ref() {
                "host" => {
                    tool_host(&value)?;
                    continue;
                }
                "hostaddr" => "PGHOSTADDR",
                "password" => "PGPASSWORD",
                "sslmode" | "ssl-mode" => "PGSSLMODE",
                "sslrootcert" | "ssl-root-cert" | "ssl-ca" => "PGSSLROOTCERT",
                "sslcert" | "ssl-cert" => "PGSSLCERT",
                "sslkey" | "ssl-key" => "PGSSLKEY",
                "port"
                | "user"
                | "dbname"
                | "options"
                | "application_name"
                | "statement-cache-capacity" => continue,
                key if key.starts_with("options[") && key.ends_with(']') => continue,
                _ => return Err(invalid_parameters()),
            };
            if !explicit.insert(name) {
                return Err(invalid_parameters());
            }
            env.insert(name, value.into_owned());
        }
        if let Some(mode) = env.get_mut("PGSSLMODE") {
            mode.make_ascii_lowercase();
        }
        if let Some(ip) = env.get_mut("PGHOSTADDR") {
            *ip = ip
                .parse::<std::net::IpAddr>()
                .map_err(|_| invalid_parameters())?
                .to_string();
        }
        Ok(())
    }

    pub(super) fn command(&self, tool: &str) -> Command {
        let mut command = pg_tool(tool);
        command
            .envs(&self.env)
            .env("PGGSSENCMODE", "disable")
            .env(
                "PGSSLCERTMODE",
                if self.env.contains_key("PGSSLCERT") {
                    "allow"
                } else {
                    "disable"
                },
            )
            .arg("--dbname")
            .arg(&self.database);
        if matches!(tool, "pg_dump" | "pg_restore") {
            command.arg("--schema=public");
        }
        command
    }
}

fn validate_transport(pool: &emby_db::PgPool, env: &mut PgEnvironment) -> AppResult<()> {
    // SQLx cannot honor libpq-only TLS policies. Removing them from the
    // child environment alone could silently weaken an operator's policy.
    if std::env::vars_os().any(|(name, _)| {
        let name = name.to_string_lossy();
        name == "PGREQUIRESSL"
            || (name.starts_with("PGSSL")
                && !matches!(
                    name.as_ref(),
                    "PGSSLMODE" | "PGSSLROOTCERT" | "PGSSLCERT" | "PGSSLKEY"
                ))
    }) {
        return Err(invalid_parameters());
    }
    let actual = emby_db::pool::backup_transport(pool)?;
    env.entry("PGSSLMODE")
        .or_insert_with(|| "prefer".to_owned());
    for name in [
        "PGSSLMODE",
        "PGHOSTADDR",
        "PGSSLROOTCERT",
        "PGSSLCERT",
        "PGSSLKEY",
    ] {
        if env.get(name) != actual.get(name) {
            return Err(invalid_parameters());
        }
    }
    let mode = env["PGSSLMODE"].as_str();
    let socket = env["PGHOST"].starts_with('/');
    let client = env.contains_key("PGSSLCERT");
    let root = env.get("PGSSLROOTCERT");
    // SQLx treats allow as plaintext and ignores a CA under require, while
    // libpq can upgrade allow or verify a CA under require. Reject both.
    if client != env.contains_key("PGSSLKEY")
        || client && matches!(mode, "prefer" | "disable")
        || socket && !matches!(mode, "disable" | "prefer")
        || env
            .iter()
            .any(|(key, value)| key.starts_with("PGSSL") && value.contains("-----BEGIN"))
        || root.is_some_and(|path| path == "system")
    {
        return Err(invalid_parameters());
    }
    match (mode, root) {
        ("prefer" | "disable" | "require", None) | ("verify-ca" | "verify-full", Some(_)) => {}
        // SQLx uses native roots in this build. libpq requires an explicit
        // system selection and supports it only with hostname verification.
        ("verify-full", None) => {
            env.insert("PGSSLROOTCERT", "system".to_owned());
        }
        _ => return Err(invalid_parameters()),
    }
    Ok(())
}

fn input_argument(path: &Path) -> PathBuf {
    if path.as_os_str().as_encoded_bytes().starts_with(b"-") {
        Path::new(".").join(path)
    } else {
        path.to_owned()
    }
}

pub(super) fn build_pg_dump_command(params: &PgConnectionParams, output: &Path) -> Command {
    let mut command = params.command("pg_dump");
    command
        .arg("--format=custom")
        .arg("--no-owner")
        .arg("--no-privileges")
        .arg("--file")
        .arg(output);
    command
}

pub(super) fn build_pg_restore_command(params: &PgConnectionParams, input: &Path) -> Command {
    let mut command = params.command("pg_restore");
    command
        .arg("--no-owner")
        .arg("--no-privileges")
        .arg("--exit-on-error")
        .arg("--single-transaction")
        .arg(input_argument(input));
    command
}

pub(super) fn build_pg_restore_list_command(input: &Path) -> Command {
    let mut command = pg_tool("pg_restore");
    command
        .arg("--list")
        .arg(input_argument(input))
        .stdout(Stdio::piped());
    command
}

/// Both the incoming dump and the rollback dump must pass preflight before
/// the first schema reset. Keep the files in private staging until consumed.
pub(super) struct VerifiedDump(PathBuf);

pub(super) async fn verify_database_dump(
    input: &Path,
    state: Option<&BackupContext>,
) -> AppResult<VerifiedDump> {
    run_child(
        &mut build_pg_restore_list_command(input),
        "pg_restore",
        state,
        true,
    )
    .await?;
    Ok(VerifiedDump(input.to_owned()))
}

/// Keep the child outside every cancellable future. Neither a malformed
/// catalog nor its read deadline may release ownership before wait completes.
pub(super) async fn run_child(
    command: &mut Command,
    tool: &str,
    preflight: Option<&BackupContext>,
    catalog: bool,
) -> AppResult<()> {
    let stop = preflight.map(BackupContext::shutdown_signal);
    if let Some(state) = preflight {
        state.check_shutdown()?;
    }
    spawn_and_supervise(command, tool, preflight, stop, catalog).await
}

async fn spawn_and_supervise(
    command: &mut Command,
    tool: &str,
    owner: Option<&BackupContext>,
    stop: Option<watch::Receiver<bool>>,
    catalog: bool,
) -> AppResult<()> {
    let mut child = command
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| AppError::InternalError(format!("Cannot start {tool}: {error}")))?;
    supervise_child(&mut child, tool, owner, stop, catalog).await
}

pub(super) async fn supervise_child(
    child: &mut tokio::process::Child,
    tool: &str,
    owner: Option<&BackupContext>,
    mut stop: Option<watch::Receiver<bool>>,
    catalog: bool,
) -> AppResult<()> {
    let result = tokio::select! {
        biased;
        _ = async {
            if let Some(rx) = &mut stop {
                emby_core::concurrency::wait_for_shutdown(rx).await;
            } else {
                std::future::pending::<()>().await;
            }
        } => Err(AppError::ServiceUnavailable("Server is shutting down".into())),
        status = read_and_wait(child, catalog) => status,
    };
    let status = match result {
        Ok(status) => status,
        Err(error) => {
            if let Err(kill_error) = child.start_kill() {
                warn!(%kill_error, tool, "Cannot signal backup subprocess");
            }
            if let Err(wait_error) = child.wait().await {
                if let Some(state) = owner {
                    state.mark_dirty();
                }
                return Err(AppError::InternalError(format!(
                    "{error}; cannot reap {tool}: {wait_error}"
                )));
            }
            return Err(error);
        }
    };
    if status.success() {
        Ok(())
    } else if catalog {
        Err(AppError::ValidationError(
            "Backup database dump is invalid".into(),
        ))
    } else {
        Err(AppError::InternalError(format!(
            "{tool} exited with {status}"
        )))
    }
}

async fn read_and_wait(
    child: &mut tokio::process::Child,
    catalog: bool,
) -> AppResult<std::process::ExitStatus> {
    if !catalog {
        return Ok(child.wait().await?);
    }
    tokio::time::timeout(DUMP_LIST_TIMEOUT, async {
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| AppError::InternalError("Missing pg_restore catalog output".into()))?;
        check_dump_contents(stdout).await?;
        Ok(child.wait().await?)
    })
    .await
    .map_err(|_| AppError::ValidationError("PostgreSQL dump verification timed out".into()))?
}

/// Both table definitions and data sections are required before closing
/// the live pool. Bound the catalog reader even for untrusted uploads.
async fn check_dump_contents(stdout: tokio::process::ChildStdout) -> AppResult<()> {
    use std::collections::BTreeSet;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

    let mut definitions: BTreeSet<String> =
        emby_db::covered_seaorm_table_names().into_iter().collect();
    definitions.insert("_sqlx_migrations".to_owned());
    let mut data = definitions.clone();
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    loop {
        line.clear();
        let n = (&mut reader)
            .take(65537)
            .read_line(&mut line)
            .await
            .map_err(|_| AppError::ValidationError("Invalid PostgreSQL dump catalog".into()))?;
        if n == 0 {
            break;
        }
        if n > 65536 {
            return Err(AppError::ValidationError(
                "Oversized PostgreSQL dump catalog line".into(),
            ));
        }
        let Some((id, rest)) = line.split_once(';') else {
            continue;
        };
        if id.parse::<u32>().is_err() {
            continue;
        }
        // TOC records start with two object identifiers, then descriptor,
        // namespace, object name and owner. Only public tables are restored.
        let mut fields = rest.split_ascii_whitespace().skip(2);
        if fields.next() != Some("TABLE") {
            continue;
        }
        match (fields.next(), fields.next(), fields.next()) {
            (Some("public"), Some(name), _) => {
                definitions.remove(name);
            }
            (Some("DATA"), Some("public"), Some(name)) => {
                data.remove(name);
            }
            _ => {}
        }
    }
    if let Some(table) = definitions.first().or_else(|| data.first()) {
        return Err(AppError::ValidationError(format!(
            "Backup database dump is incomplete: missing definition or data for {table}"
        )));
    }
    Ok(())
}

pub(super) async fn create_database_dump(
    params: &PgConnectionParams,
    output: &Path,
    state: Option<&BackupContext>,
) -> AppResult<VerifiedDump> {
    run_child(
        &mut build_pg_dump_command(params, output),
        "pg_dump",
        state,
        false,
    )
    .await?;
    verify_database_dump(output, state).await
}

/// The dump and the image owners must see the same commits. Release the
/// exporting transaction before inspecting the dump or reading image files.
pub(super) async fn dump_with_images(
    params: &PgConnectionParams,
    output: &Path,
    snapshot: BackupSnapshot,
    state: Option<&BackupContext>,
) -> AppResult<BackupImagePaths> {
    let mut command = build_pg_dump_command(params, output);
    command.arg("--snapshot").arg(snapshot.name());
    run_child(&mut command, "pg_dump", state, false).await?;
    let paths = snapshot.finish().await?;
    verify_database_dump(output, state).await?;
    Ok(paths)
}

// Inside the destructive window retain ownership but ignore shutdown until
// installation or rollback completes. Never overlap two restore processes.
pub(super) async fn run_protected_restore(
    state: &BackupContext,
    command: &mut Command,
) -> AppResult<()> {
    spawn_and_supervise(command, "pg_restore", Some(state), None, false).await
}

pub(super) async fn run_database_restore(
    state: &BackupContext,
    endpoint: &VerifiedEndpoint,
    input: &VerifiedDump,
    incoming_files: Option<(&AppConfig, &Path)>,
) -> AppResult<()> {
    let mut command = build_pg_restore_command(&endpoint.params, &input.0);
    // The full dump recreates all tables and their foreign keys together.
    emby_db::pool::reset_public_schema(&endpoint.connection)
        .await
        .map_err(|error| {
            AppError::InternalError(format!(
                "Cannot reset database schema before restore: {error}"
            ))
        })?;
    run_protected_restore(state, &mut command).await?;

    // Verify migration checksums and schema compatibility inside the rollback window.
    let verify_pool = endpoint.connection.open_pool().await.map_err(|error| {
        AppError::InternalError(format!(
            "Cannot open restored database for schema verification: {error}"
        ))
    })?;
    let result = async {
        emby_db::pool::run_migrations(&verify_pool)
            .await
            .map_err(|error| {
                AppError::ValidationError(format!(
                    "Restored backup schema is incompatible with this server version: {error}"
                ))
            })?;
        // Startup rejects malformed schedules. Check them while the previous
        // database can still be recovered, before replacing any live files.
        crate::tasks::list_scheduled_tasks(&verify_pool, None).await?;
        // Verify all 7 public-ID tables have no reserved (<10) or duplicate IDs
        // and that emby_public_media_id_seq is strictly ahead of persisted IDs.
        emby_db::repo::resource_ids::verify_public_resource_ids_integrity(&verify_pool).await?;
        if let Some((config, data)) = incoming_files {
            let paths = emby_db::repo::images::restored_image_paths(&verify_pool).await?;
            artwork::verify(config, data, paths).await?;
        }
        Ok(())
    }
    .await;
    verify_pool.close().await;
    result
}
