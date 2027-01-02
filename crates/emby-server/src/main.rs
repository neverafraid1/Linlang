//! Linlang server entry point.
//!
//! Startup sequence:
//! 1. Load configuration from environment
//! 2. Initialize tracing/logging
//! 3. Connect to PostgreSQL and run migrations
//! 4. Verify external dependencies (FFmpeg)
//! 5. Build ServiceFactory and HTTP services
//! 6. Start FS watcher background task
//! 7. Start axum HTTP server with graceful shutdown

mod http_listener;

use emby_app::discovery;
use emby_app::indexing::cloud;

#[cfg(test)]
mod scanner_service;

#[cfg(test)]
mod tests;

use emby_app::workers::{spawn_session_maintenance_worker, start_search_backfill};
use std::net::SocketAddr;
#[cfg(test)]
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use emby_api::router::build_service;
use emby_app::assembly::ServiceWiring;
use emby_app::configuration::RuntimeLimit;
use emby_app::runtime::ServiceFactory;
use emby_app::tasks::{TaskScheduler, TaskSupervisor};
use emby_app::types::ServerControl;
use emby_core::{
    config::{
        AppConfig, DEFAULT_FS_WATCHER_CHANNEL_BUFFER, DEFAULT_ITEM_DETAIL_CACHE_LIMIT,
        DEFAULT_MAX_CONCURRENT_TRANSCODES, DEFAULT_SERVER_NAME, auto_probe_concurrency,
        database_max_connections_env_override, default_image_render_concurrency,
        default_item_dto_concurrency, default_password_verification_concurrency,
        resolved_hardware_acceleration_setting,
    },
    linlang_build_revision, linlang_version,
    redaction::RedactingLineWriter,
    state::FsEvent,
};
use emby_db::pool::{create_pool, run_migrations};
use emby_media::transcode::TranscodeManager;
use emby_playback::direct_link::{
    DIRECT_LINK_SETTING_KEY, DirectLinkLoadFailure, DirectLinkService,
};
use tokio::sync::{broadcast, mpsc, watch};
use tracing::{error, info, warn};
use tracing_appender::{non_blocking::WorkerGuard, rolling};
use tracing_subscriber::{
    EnvFilter, Registry, fmt::time::LocalTime, layer::SubscriberExt, reload,
    util::SubscriberInitExt,
};

use emby_app::indexing::start_fs_watcher;

use emby_app::workers::{
    RenderedDiskCacheBudget, effective_rendered_image_disk_cache_budget, prune_rolled_logs,
    rendered_image_disk_cache_bytes, resolve_log_retention_days, start_activity_updater,
    start_daily_maintenance_worker, start_log_retention_worker,
    start_orphaned_image_cache_retention_worker, start_playback_progress_updater,
    start_rendered_image_cache_retention_worker,
};

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[repr(transparent)]
struct JemallocConf(*const std::ffi::c_char);

// SAFETY: Points to a static NUL-terminated ASCII configuration string read-only
// by jemalloc during early process initialization.
#[cfg(not(target_env = "msvc"))]
unsafe impl Sync for JemallocConf {}

/// Default jemalloc runtime configuration on Linux.
///
/// With `override_allocator_on_supported_platforms` enabled, `tikv-jemalloc-sys`
/// builds unprefixed symbols on Linux so both Rust allocations and C FFI
/// allocations (e.g. libavformat/libavcodec) route through jemalloc, reading
/// this `malloc_conf` symbol. `thp:never` asks jemalloc to issue
/// `MADV_NOHUGEPAGE` on extents before `main()` runs.
#[cfg(target_os = "linux")]
#[unsafe(export_name = "malloc_conf")]
#[used]
static MALLOC_CONF: JemallocConf = JemallocConf(
    c"background_thread:true,dirty_decay_ms:5000,muzzy_decay_ms:5000,narenas:2,thp:never".as_ptr(),
);

#[cfg(all(
    not(target_env = "msvc"),
    not(target_os = "linux"),
    not(any(
        target_os = "android",
        target_os = "dragonfly",
        target_vendor = "apple",
        target_os = "aix",
        target_os = "windows"
    ))
))]
#[unsafe(export_name = "malloc_conf")]
#[used]
static MALLOC_CONF: JemallocConf = JemallocConf(
    c"background_thread:true,dirty_decay_ms:5000,muzzy_decay_ms:5000,narenas:2".as_ptr(),
);

#[cfg(target_vendor = "apple")]
#[unsafe(export_name = "_rjem_malloc_conf")]
#[used]
static MALLOC_CONF: JemallocConf =
    JemallocConf(c"dirty_decay_ms:5000,muzzy_decay_ms:5000,narenas:2".as_ptr());

/// Best-effort process-wide opt-out from Linux Transparent Huge Pages so a host
/// configured with THP=`[always]` does not pin 2 MiB huge pages on small heap
/// fragments.
fn disable_transparent_huge_pages() {
    #[cfg(target_os = "linux")]
    // SAFETY: `PR_SET_THP_DISABLE` takes no pointer arguments and toggles the
    // process THP-disable flag for subsequent anonymous mappings.
    unsafe {
        let _ = libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0);
    }
}

async fn connect_database(config: &AppConfig) -> emby_db::PgPool {
    // 3. Connect to PostgreSQL
    info!("Connecting to PostgreSQL...");
    match create_pool(&config.database_url, config.database_max_connections).await {
        Ok(pool) => {
            info!(
                max_connections = config.database_max_connections,
                "Database connection pool established"
            );
            pool
        }
        Err(error) => {
            error!("FATAL: Cannot connect to database: {error}");
            std::process::exit(1);
        }
    }
}

async fn migrate_database(pool: &emby_db::PgPool) {
    // 4. Run migrations
    info!("Running database migrations...");
    if let Err(error) = run_migrations(pool).await {
        error!("FATAL: Database migration failed: {error}");
        std::process::exit(1);
    }
    info!("Database migrations complete");
}

async fn recover_startup_jobs_and_tasks(pool: &emby_db::PgPool) {
    match emby_db::repo::import_jobs::cancel_interrupted(pool).await {
        Ok(count) if count > 0 => warn!(
            count,
            "Marked interrupted Emby import jobs as cancelled (SERVER_SHUTDOWN)"
        ),
        Ok(_) => {}
        Err(error) => {
            error!("FATAL: Cannot recover interrupted Emby import jobs: {error}");
            std::process::exit(1);
        }
    }
    // Recovery must finish before either HTTP or the scheduler can claim a new run.
    if let Err(error) = emby_app::tasks::initialize_scheduled_tasks(pool).await {
        error!("FATAL: Cannot initialize scheduled tasks: {error}");
        std::process::exit(1);
    }
}

async fn maybe_resize_database_pool(
    config: &mut AppConfig,
    pool: &mut emby_db::PgPool,
    settings: &std::collections::HashMap<String, String>,
) {
    if database_max_connections_env_override().is_some() {
        return;
    }
    let configured_max =
        match RuntimeLimit::DATABASE.read(settings, config.database_max_connections as usize) {
            Ok(value) => value as u32,
            Err(error) => {
                error!(%error, "Invalid PostgreSQL pool size; keeping the active bootstrap pool");
                return;
            }
        };
    if configured_max == config.database_max_connections {
        return;
    }
    match create_pool(&config.database_url, configured_max).await {
        Ok(resized_pool) => {
            pool.close().await;
            *pool = resized_pool;
            config.database_max_connections = configured_max;
            info!(
                max_connections = configured_max,
                "Applied persisted PostgreSQL pool size"
            );
        }
        Err(error) => {
            warn!(
                requested = configured_max,
                %error,
                "Cannot resize PostgreSQL pool to persisted setting; keeping bootstrap pool"
            );
        }
    }
}

async fn initialize_storage(
    config: &mut AppConfig,
) -> (
    emby_db::PgPool,
    emby_db::DbResult<std::collections::HashMap<String, String>>,
) {
    let mut pool = connect_database(config).await;
    migrate_database(&pool).await;
    if let Err(error) =
        emby_app::image_store::verify_artwork_mount(&pool, &config.cache_dir, &config.data_dir)
            .await
    {
        error!("FATAL: Cannot verify artwork storage: {error}");
        std::process::exit(1);
    }
    recover_startup_jobs_and_tasks(&pool).await;

    // 5. Verify FFmpeg
    verify_ffmpeg(&config.ffmpeg_path).await;

    // 6. Create required directories
    if let Err(error) = create_dirs(config).await {
        error!("FATAL: Cannot create required data directories: {error}");
        std::process::exit(1);
    }
    // 7. Load persisted runtime settings from PostgreSQL once so database pool
    // sizing and runtime concurrency gates are configured before building state.
    let settings = emby_db::repo::settings::get_all(&pool).await;
    match &settings {
        Ok(settings) => maybe_resize_database_pool(config, &mut pool, settings).await,
        Err(error) => {
            error!(%error, "Cannot load settings. Scanner deletions, outbound HTTP and LAN discovery suspended")
        }
    }
    (pool, settings)
}

async fn retry_network_settings<F, Fut>(mut shutdown: watch::Receiver<bool>, mut reload: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = emby_app::AppResult<()>>,
{
    let mut delay = Duration::from_secs(1);
    loop {
        tokio::select! {
            biased;
            _ = emby_core::concurrency::wait_for_shutdown(&mut shutdown) => return,
            _ = tokio::time::sleep_until(tokio::time::Instant::now() + delay) => {}
        }
        // Keep ownership of every query through completion, including on shutdown.
        match reload().await {
            Ok(()) => return,
            Err(error) if error.is_retryable_db_error() => {
                warn!(%error, "Retrying network settings read");
                delay = (delay * 2).min(Duration::from_secs(60));
            }
            Err(error) => {
                error!(%error, "Cannot recover network settings");
                return;
            }
        }
    }
}

async fn initialize_posterizarr(
    service: &emby_app::posterizarr::PosterizarrService,
    config: &emby_app::runtime::RuntimeConfigStore,
    settings_loaded: bool,
    raw: Option<&str>,
) {
    if service
        .load_persisted(config, settings_loaded, raw)
        .await
        .is_err()
    {
        warn!("Posterizarr disabled until settings reload succeeds");
    }
}

fn initialize_direct_link(service: &DirectLinkService, settings_loaded: bool, raw: Option<&str>) {
    if !settings_loaded {
        service.mark_load_failed(DirectLinkLoadFailure::DatabaseUnavailable);
    } else if let Err(err) = service.apply_persisted(raw) {
        // Deserialization messages can include values from the stored credentials.
        error!(
            line = err.line(),
            column = err.column(),
            "Malformed persisted direct-link configuration in server_settings"
        );
    }
}

fn initial_clouddrive_config(
    settings_loaded: bool,
    raw: Option<&str>,
) -> Result<emby_clouddrive::CloudDriveConfig, &'static str> {
    if !settings_loaded {
        return Err("Could not read persisted CloudDrive configuration");
    }
    // Never pass deserialization messages containing credentials into diagnostics.
    emby_clouddrive::CloudDriveConfig::parse_persisted(raw)
        .map_err(|_| "Malformed persisted CloudDrive configuration")
}

fn initial_playback_config(
    settings_loaded: bool,
    raw: Option<&str>,
) -> emby_core::playback_reporting::PlaybackReportingConfig {
    use emby_core::playback_reporting::PlaybackReportingConfig;
    if settings_loaded {
        match PlaybackReportingConfig::parse_persisted(raw) {
            Ok(cfg) => return cfg,
            Err(error) => error!(%error, "Playback reporting disabled"),
        }
    } else {
        error!("Cannot read playback reporting settings, reporting disabled");
    }
    // No recording or short-play deletion until a valid policy is available.
    PlaybackReportingConfig {
        enabled: false,
        retention_days: 0,
        ignore_short_plays: false,
        min_duration_secs: 0,
    }
}

async fn load_runtime_config(
    config: &emby_app::runtime::RuntimeConfigStore,
    budget: &emby_app::runtime::ResourceBudget,
    settings: &std::collections::HashMap<String, String>,
    settings_loaded: bool,
) {
    let mut rt = config.write().await;
    config.bump_generation();
    if !settings_loaded {
        rt.suspend_network_services();
        rt.delete_settings_ready = false;
        rt.remote_client_bitrate_limit = None;
        rt.enable_remote_access = None;
        rt.client_network = None;
        rt.ui_culture = None;
    } else if let Err(error) = rt.load_settings(settings) {
        error!(%error, deletion_ready=rt.delete_settings_ready, "Invalid persisted runtime settings");
    }
    budget.sync_enhancement_gates(&rt.enhancements);
    info!(
        "Runtime config loaded: tmdb_key={}, tvdb_key={}, fanart_key={}, bangumi_token={}, opensubtitles_key={}, proxy={}, hw_accel={}, lan_discovery={}",
        if rt.tmdb_api_key.is_some() {
            "set"
        } else {
            "not set"
        },
        if rt.tvdb_api_key.is_some() {
            "set"
        } else {
            "not set"
        },
        if rt.fanart_api_key.is_some() {
            "set"
        } else {
            "not set"
        },
        if rt.bangumi_access_token.is_some() {
            "set"
        } else {
            "not set"
        },
        if rt.opensubtitles_api_key.is_some() {
            "set"
        } else {
            "not set"
        },
        match rt.outbound_proxy() {
            Ok(Some(_)) => "set",
            Ok(None) => "none",
            Err(_) => "unavailable",
        },
        rt.hardware_acceleration,
        match rt.discovery_policy() {
            Ok((true, _)) => "enabled",
            Ok((false, _)) => "disabled",
            Err(_) => "unavailable",
        }
    );
}

fn run_local_probe() -> ExitCode {
    #[cfg(feature = "native-probe")]
    let outcome = emby_media::probe::run_local_probe_worker();
    #[cfg(not(feature = "native-probe"))]
    let outcome: Result<(), &str> = Err("Native media probing is disabled");
    if let Err(error) = outcome {
        eprintln!("{error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn bind_http_listener(config: &AppConfig) -> Result<tokio::net::TcpListener, String> {
    let configured_addr = format!("{}:{}", config.server_host, config.server_port);
    let addr: SocketAddr = configured_addr
        .parse()
        .map_err(|error| format!("Invalid server address {configured_addr:?}: {error}"))?;

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|error| format!("Cannot bind to {addr}: {error}"))?;
    info!("Bound HTTP listener on http://{addr}");
    Ok(listener)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServerExit {
    Success,
    Failure,
}

impl ServerExit {
    fn into_exit_code(self) -> ExitCode {
        match self {
            Self::Success => ExitCode::SUCCESS,
            Self::Failure => ExitCode::FAILURE,
        }
    }
}

fn resolve_server_exit<F>(
    control: ServerControl,
    server_failed: bool,
    backups_clean: bool,
    transcode_shutdown: emby_media::transcode::ShutdownReport,
    log_guards: Option<[WorkerGuard; 2]>,
    restart: F,
) -> ServerExit
where
    F: FnOnce() -> std::io::Result<()>,
{
    match control {
        ServerControl::Restart => {
            if !backups_clean {
                error!("Refusing System/Restart because backup cleanup or recovery is incomplete");
                return ServerExit::Failure;
            }
            if !transcode_shutdown.is_clean() {
                error!(
                    remaining_processes = transcode_shutdown.remaining_processes,
                    remaining_launches = transcode_shutdown.remaining_launches,
                    "Refusing System/Restart exec() because transcode shutdown drain did not complete"
                );
                return ServerExit::Failure;
            }
            info!("Restart requested through System/Restart");
            drop(log_guards);
            if let Err(error) = restart() {
                eprintln!("Cannot restart server process: {error}");
                return ServerExit::Failure;
            }
            ServerExit::Success
        }
        ServerControl::Shutdown => {
            info!("Server stopped through System/Shutdown");
            if server_failed {
                ServerExit::Failure
            } else {
                ServerExit::Success
            }
        }
        ServerControl::None => {
            info!("Server stopped");
            if server_failed {
                ServerExit::Failure
            } else {
                ServerExit::Success
            }
        }
    }
}

struct MaintenanceWorkerInputs<'a> {
    admission: &'a Arc<emby_app::runtime::MaintenanceAdmission>,
    factory: &'a ServiceFactory,
    pool: &'a emby_db::PgPool,
    config: &'a AppConfig,
    task_service: &'a emby_app::tasks::TaskService,
    archive: &'a emby_app::archive::ArchiveService,
    posterizarr: &'a Arc<emby_app::posterizarr::PosterizarrService>,
    scrobble_state: &'a Arc<emby_app::scrobble::ScrobbleState>,
    scrobble_rx: mpsc::Receiver<emby_core::scrobble::ScrobbleEvent>,
    retry_network: bool,
}

fn start_maintenance_workers(
    started: &mut Vec<(&'static str, tokio::task::JoinHandle<()>)>,
    inputs: MaintenanceWorkerInputs<'_>,
) -> emby_app::AppResult<()> {
    let admission = inputs.admission;
    let factory = inputs.factory;
    let pool = inputs.pool;
    let config = inputs.config;
    let retry_network = inputs.retry_network;

    started.push((
        "network_settings",
        admission.start_worker(|stop| {
            let runtime = factory.runtime_config.clone();
            let db = pool.clone();
            tokio::spawn(async move {
                if retry_network {
                    retry_network_settings(stop, || runtime.reload_network_services(&db)).await;
                }
            })
        })?,
    ));
    started.push((
        "search_backfill",
        admission.start_worker(|stop| {
            start_search_backfill(
                pool.clone(),
                factory.media_cache.clone(),
                factory.search_index_rebuild_running.clone(),
                stop,
            )
        })?,
    ));
    started.push((
        "scrobble_dispatcher",
        emby_app::scrobble::start_scrobble_dispatcher(
            factory.scrobble_context(),
            Arc::clone(inputs.scrobble_state),
            inputs.scrobble_rx,
            factory.jobs.subscribe_job_shutdown(),
        )?,
    ));
    let tasks = inputs.task_service.clone();
    started.push((
        "task_claims",
        admission.start_worker(|stop| tokio::spawn(drain_restore_claims(tasks, stop)))?,
    ));
    started.push((
        "rendered_image_retention",
        admission.start_worker(|stop| {
            start_rendered_image_cache_retention_worker(
                config.cache_dir.clone(),
                Arc::clone(&factory.rendered_disk_budget),
                stop,
            )
        })?,
    ));
    started.push((
        "orphaned_image_retention",
        admission.start_worker(|stop| {
            start_orphaned_image_cache_retention_worker(
                pool.clone(),
                config.cache_dir.clone(),
                stop,
            )
        })?,
    ));
    started.push((
        "daily_maintenance",
        admission.start_worker(|stop| {
            start_daily_maintenance_worker(
                pool.clone(),
                inputs.archive.clone(),
                config.cache_dir.clone(),
                stop,
            )
        })?,
    ));
    started.push((
        "posterizarr_sync",
        admission.start_worker(|stop| {
            tokio::spawn(emby_app::posterizarr::ws_sync::run(
                factory.image_store(),
                Arc::clone(inputs.posterizarr),
                stop,
            ))
        })?,
    ));
    started.push((
        "metadata_scrape_resume_worker",
        admission.start_worker(|stop| {
            tokio::spawn(emby_scraping::resume::metadata_scrape_resume_worker(
                factory.scraping(),
                stop,
            ))
        })?,
    ));
    started.push((
        "actor_enrichment",
        admission.start_worker(|stop| {
            tokio::spawn(factory.actor_enrichment.clone().run_until_shutdown(stop))
        })?,
    ));
    started.push(("archive", inputs.archive.start_background_workers()?));
    Ok(())
}

struct PartialStartupShutdown<'a> {
    jobs: &'a emby_app::runtime::JobRuntime,
    admission: &'a Arc<emby_app::runtime::MaintenanceAdmission>,
    task_service: &'a emby_app::tasks::TaskService,
    task_shutdown_tx: &'a watch::Sender<bool>,
    transcode_manager: &'a Arc<TranscodeManager>,
    scheduler: tokio::task::JoinHandle<()>,
    supervisor: tokio::task::JoinHandle<()>,
    worker_shutdown_tx: watch::Sender<bool>,
    flush_handles: Vec<(&'static str, tokio::task::JoinHandle<()>)>,
}

async fn shutdown_partial_startup(ctx: PartialStartupShutdown<'_>) {
    ctx.jobs.close_critical_exchanges();
    ctx.admission.stop_workers();
    let cancel_timeout = TASK_CANCEL_SHUTDOWN_DRAIN_TIMEOUT.min(ACTIVE_JOB_SHUTDOWN_TIMEOUT);
    let started = begin_server_shutdown(
        ctx.task_service,
        ctx.task_shutdown_tx,
        ctx.task_service.begin_shutdown(cancel_timeout),
        ctx.transcode_manager.shutdown_all(),
        async {},
    )
    .await;
    ctx.jobs.drain_critical_exchanges().await;
    ctx.admission.drain_leases().await;
    drain_jobs_and_flush_workers(
        ctx.jobs,
        ctx.task_service,
        ctx.scheduler,
        ctx.supervisor,
        ctx.worker_shutdown_tx,
        ctx.flush_handles,
        started,
    )
    .await;
    let _ = ctx.transcode_manager.shutdown_all().await;
}

async fn initialize_identity(config: AppConfig) -> Result<AppConfig, String> {
    emby_app::backup::check_interrupted_restore(&config)
        .await
        .map_err(|error| error.to_string())?;
    tokio::task::spawn_blocking(move || config.initialize_identity())
        .await
        .map_err(|error| error.to_string())?
}

#[tokio::main]
async fn main() -> ExitCode {
    emby_core::register_build_identity(
        option_env!("LINLANG_VERSION").unwrap_or("dev"),
        option_env!("LINLANG_GIT_REVISION").unwrap_or("local"),
    );
    disable_transparent_huge_pages();
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("--probe-local")) {
        return run_local_probe();
    }
    // 1. Load configuration
    let config = match AppConfig::from_env_before_identity() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("FATAL: Failed to load configuration: {e}");
            std::process::exit(1);
        }
    };

    let mut config = initialize_identity(config).await.unwrap_or_else(|error| {
        eprintln!("FATAL: Cannot start storage: {error}");
        std::process::exit(1)
    });

    let rendered_disk_budget = match rendered_image_disk_cache_bytes(
        std::env::var_os("RENDERED_IMAGE_DISK_CACHE_MB").as_deref(),
    ) {
        Ok(budget) => Arc::new(RenderedDiskCacheBudget::new(
            effective_rendered_image_disk_cache_budget(budget).get(),
        )),
        Err(error) => {
            eprintln!("FATAL: Failed to load configuration: {error}");
            std::process::exit(1);
        }
    };

    let (media_bytes, media_entry_bytes) = emby_core::config::media_cache_byte_limits()
        .unwrap_or_else(|e| {
            eprintln!("FATAL: {e}");
            std::process::exit(1)
        });

    // 2. Initialize tracing (stdout + daily file + in-process admin WS log broadcast)
    let log_dir = config.data_dir.join("logs");
    let (log_filter, log_broadcast_tx, log_guards) = init_tracing(&log_dir);

    info!(
        "Starting Linlang {} ({})",
        linlang_version(),
        linlang_build_revision()
    );
    info!("Server: {} ({})", DEFAULT_SERVER_NAME, config.server_id);
    info!(
        probe_concurrency = auto_probe_concurrency(),
        "Media probe concurrency configured"
    );

    #[cfg(unix)]
    let _backup_directory = match emby_app::backup::own_backup_directory(&config).await {
        Ok(lock) => lock,
        Err(error) => {
            error!("FATAL: Cannot prepare backup storage: {error}");
            std::process::exit(1);
        }
    };
    let (pool, persisted_settings) = initialize_storage(&mut config).await;
    let retry_network = persisted_settings
        .as_ref()
        .is_err_and(|error| error.is_retryable_db_error());
    let settings_loaded = persisted_settings.is_ok();
    let settings = persisted_settings.unwrap_or_default();

    // 8. Build ServiceFactory
    let (fs_event_tx, fs_event_rx) = mpsc::channel::<FsEvent>(DEFAULT_FS_WATCHER_CHANNEL_BUFFER);
    let (webhook_tx, webhook_rx) = mpsc::channel::<emby_core::webhook::WebhookEvent>(1024);
    let (poster_tx, poster_rx) = mpsc::channel(2048);
    let (scrobble_tx, scrobble_rx) = mpsc::channel::<emby_core::scrobble::ScrobbleEvent>(512);
    let playback_reporting_queue = emby_app::playback_reporting::PlaybackReportingQueue::default();
    let (mut app_state, activity_rx, playback_progress_rx) =
        ServiceFactory::new(pool.clone(), config.clone(), fs_event_tx.clone());
    app_state
        .media_cache
        .set_byte_limits(media_bytes, media_entry_bytes);
    let app_state = app_state
        .with_rendered_disk_budget(rendered_disk_budget)
        .with_log_broadcast(log_broadcast_tx)
        .with_webhook_sender(webhook_tx)
        .with_posterizarr_dispatch(poster_tx)
        .with_scrobble_sender(scrobble_tx)
        .with_playback_reporting_queue(playback_reporting_queue.clone());
    let item_detail_cache_limit =
        RuntimeLimit::DETAIL_CACHE.initial(&settings, DEFAULT_ITEM_DETAIL_CACHE_LIMIT);
    app_state
        .media_cache
        .set_item_detail_cache_limit(item_detail_cache_limit);
    let configured_log_level = settings.get("log_level").cloned();
    let log_retention_days = if settings_loaded {
        resolve_log_retention_days(Ok::<_, std::convert::Infallible>(
            settings.get("log_file_retention_days").cloned(),
        ))
    } else {
        warn!("Skipping startup log pruning because persisted settings could not be loaded");
        None
    };

    let hardware_preference = match resolved_hardware_acceleration_setting(&settings) {
        Ok(backend) => backend,
        Err(error) => {
            error!(%error, "Hardware acceleration disabled until configuration is repaired");
            "none"
        }
    };
    let max_concurrent_transcodes =
        RuntimeLimit::TRANSCODES.initial(&settings, DEFAULT_MAX_CONCURRENT_TRANSCODES);
    info!(max_concurrent_transcodes, "Configured transcode capacity");
    let transcode_manager = Arc::new(TranscodeManager::with_max_concurrent(
        config.ffmpeg_path.clone(),
        config.transcode_dir.clone(),
        max_concurrent_transcodes,
    ));
    transcode_manager
        .refresh_hardware_acceleration(hardware_preference)
        .await;
    match transcode_manager.cleanup_orphaned_hls().await {
        Ok(removed) if removed > 0 => info!("Removed {removed} orphaned HLS output directories"),
        Ok(_) => {}
        Err(error) => warn!("Cannot clean orphaned HLS outputs: {error}"),
    }

    let clouddrive_config = initial_clouddrive_config(
        settings_loaded,
        settings
            .get(emby_clouddrive::CLOUDDRIVE_SETTING_KEY)
            .map(String::as_str),
    );
    if let Err(reason) = &clouddrive_config {
        error!(%reason, "CloudDrive disabled until a valid configuration is saved");
    }
    let clouddrive_service =
        emby_clouddrive::CloudDriveService::from_initial_config(clouddrive_config);

    // 9. Build HTTP services & single shared ScrobbleState (shared across API,
    // real-time dispatcher, and scheduled sync tasks).
    let mut app_state = app_state;
    app_state.indexing.cloud = Some(clouddrive_service.clone());
    let scrobble_state = Arc::new(emby_app::scrobble::ScrobbleState::new());
    if let Err(error) = scrobble_state.reload(&app_state.scrobble_context()).await {
        warn!(%error, "Failed to load initial scrobble account cache");
    }
    let playback_reporting_config = initial_playback_config(
        settings_loaded,
        settings
            .get(emby_core::playback_reporting::PLAYBACK_REPORTING_SETTING_KEY)
            .map(String::as_str),
    );
    let playback_reporting_state = Arc::new(
        emby_app::playback_reporting::PlaybackReportingState::new(playback_reporting_config),
    );
    let (server_control_tx, server_control_rx) = watch::channel(ServerControl::None);
    let task_wiring = linlang_server::wiring::build_task_wiring(app_state.task_context());
    let task_service = task_wiring.service;
    let wiring = ServiceWiring::new(&app_state, Arc::clone(&transcode_manager))
        .with_tasks(task_service.clone())
        .with_server_control(server_control_tx)
        .with_log_filter(log_filter)
        .with_scrobble(Arc::clone(&scrobble_state))
        .with_playback_reporting(Arc::clone(&playback_reporting_state));
    initialize_direct_link(
        &wiring.direct_link,
        settings_loaded,
        settings.get(DIRECT_LINK_SETTING_KEY).map(String::as_str),
    );
    initialize_posterizarr(
        &wiring.posterizarr,
        &app_state.runtime_config,
        settings_loaded,
        settings
            .get(emby_app::posterizarr::POSTERIZARR_SETTING_KEY)
            .map(String::as_str),
    )
    .await;
    let image_render_concurrency =
        RuntimeLimit::IMAGES.initial(&settings, default_image_render_concurrency());
    let item_dto_concurrency =
        RuntimeLimit::ITEM_DTO.initial(&settings, default_item_dto_concurrency());
    let password_verification_concurrency =
        RuntimeLimit::PASSWORDS.initial(&settings, default_password_verification_concurrency());
    wiring.set_image_render_concurrency(image_render_concurrency);
    wiring.set_item_dto_concurrency(item_dto_concurrency);
    wiring.set_password_verification_concurrency(password_verification_concurrency);
    info!(
        item_detail_cache_limit,
        image_render_concurrency,
        item_dto_concurrency,
        password_verification_concurrency,
        "Configured runtime concurrency and cache limits"
    );

    // 10. Hydrate RuntimeConfig from persisted database settings
    {
        load_runtime_config(
            &app_state.runtime_config,
            &app_state.budget,
            &settings,
            settings_loaded,
        )
        .await;
        if let Some(level) = configured_log_level
            && let Err(error) = wiring.logging.set_log_level(&level)
        {
            warn!(%error, "Ignoring invalid persisted log level");
        }
        if let Some(log_retention_days) = log_retention_days {
            let log_dir_for_prune = log_dir.clone();
            if let Err(error) = tokio::task::spawn_blocking(move || {
                prune_rolled_logs(&log_dir_for_prune, log_retention_days)
            })
            .await
            .unwrap_or_else(|error| Err(std::io::Error::other(error.to_string())))
            {
                warn!(%error, "Cannot prune rolled log files");
            }
        }
    }

    // Bind the HTTP port before starting any background workers so an occupied
    // port or invalid bind address fails fast with a non-zero exit code instead
    // of abruptly terminating already-started DB writers.
    let tcp_listener = match bind_http_listener(&config).await {
        Ok(listener) => listener,
        Err(error) => {
            error!("FATAL: {error}");
            return ExitCode::FAILURE;
        }
    };

    // 10. Start background workers with a shared shutdown channel so in-memory
    // batching workers can flush pending writes cleanly before process exit.
    let (worker_shutdown_tx, worker_shutdown_rx) = watch::channel(false);
    let protection = emby_library::mount::MountProtectionState::new();
    let mount_protection = Arc::new(std::sync::Mutex::new(protection));
    let admission = app_state.jobs.maintenance.clone();
    let archive = &wiring.archive;
    if let Err(error) = archive.recover_on_startup().await {
        error!(%error, "Archive recovery failed before indexing startup");
        return ExitCode::FAILURE;
    }
    let (scan_workers, scan_handle) = match admission
        .start_worker_group(|stop| {
            start_fs_watcher(fs_event_rx, app_state.indexer(), mount_protection, stop)
        })
        .await
    {
        Ok(group) => group,
        Err(error) => {
            error!(%error, "Cannot start filesystem watchers");
            return ExitCode::FAILURE;
        }
    };
    let (task_shutdown_tx, task_shutdown_rx) = watch::channel(false);
    let supervisor = TaskSupervisor::spawn(
        task_service.clone(),
        task_wiring.commands,
        Arc::new(scan_handle),
        Arc::new(app_state.background_jobs()),
        Arc::clone(&scrobble_state),
        task_shutdown_rx.clone(),
    );
    let scheduler = TaskScheduler::spawn(task_service.clone(), task_shutdown_rx);
    let logs =
        start_log_retention_worker(pool.clone(), log_dir.clone(), worker_shutdown_rx.clone());
    let mut flush_handles: Vec<(&'static str, tokio::task::JoinHandle<()>)> =
        vec![("log_retention", logs)];
    flush_handles.extend(scan_workers);
    if let Err(error) = start_maintenance_workers(
        &mut flush_handles,
        MaintenanceWorkerInputs {
            admission: &admission,
            factory: &app_state,
            pool: &pool,
            config: &config,
            task_service: &task_service,
            archive,
            posterizarr: &wiring.posterizarr,
            scrobble_state: &scrobble_state,
            scrobble_rx,
            retry_network,
        },
    ) {
        error!(%error, "Cannot start maintenance workers");
        shutdown_partial_startup(PartialStartupShutdown {
            jobs: &app_state.jobs,
            admission: &admission,
            task_service: &task_service,
            task_shutdown_tx: &task_shutdown_tx,
            transcode_manager: &transcode_manager,
            scheduler,
            supervisor,
            worker_shutdown_tx,
            flush_handles,
        })
        .await;
        return ExitCode::FAILURE;
    }
    let discovery_handle = discovery::start_lan_discovery(
        app_state.config.clone(),
        app_state.runtime_config.clone(),
        worker_shutdown_rx.clone(),
    )
    .await;
    let prefetch_worker = tokio::spawn(cloud::prefetch_worker(
        clouddrive_service.clone(),
        worker_shutdown_rx.clone(),
    ));
    let cloud_bridge = cloud::start_clouddrive_bridge(
        pool.clone(),
        app_state.indexing.clone(),
        Arc::clone(&clouddrive_service),
        worker_shutdown_rx.clone(),
    );

    // 11. Start activity & playback progress updaters (flushed on graceful shutdown)
    let activity_handle =
        start_activity_updater(activity_rx, pool.clone(), worker_shutdown_rx.clone());
    let progress_handle = start_playback_progress_updater(
        playback_progress_rx,
        pool.clone(),
        app_state.media_cache.clone(),
        worker_shutdown_rx.clone(),
    );
    let webhook_handle =
        Arc::clone(&wiring.webhooks).spawn_dispatcher(webhook_rx, worker_shutdown_rx.clone());
    let playback_reporting_handle = emby_app::playback_reporting::start_playback_reporting_worker(
        pool.clone(),
        Arc::clone(&playback_reporting_state),
        playback_reporting_queue,
        worker_shutdown_rx.clone(),
    );
    let poster_dispatch = tokio::spawn(emby_app::posterizarr::dispatcher::run(
        pool.clone(),
        wiring.posterizarr.clone(),
        poster_rx,
        worker_shutdown_rx.clone(),
    ));
    flush_handles.extend([
        ("clouddrive_bridge", cloud_bridge),
        ("clouddrive_prefetch", prefetch_worker),
        ("activity_updater", activity_handle),
        ("playback_progress_updater", progress_handle),
        ("webhook_dispatcher", webhook_handle),
        ("posterizarr_dispatcher", poster_dispatch),
        ("playback_reporting_worker", playback_reporting_handle),
    ]);

    // 12. 定期维护 sessions：
    //   - 存在活跃播放（或刚结束/启动首轮）时每 60 秒清理残留的 now-playing 状态（2 分钟无心跳）
    //   - 完全空闲时跳过 60 秒查库，每 15 分钟统一执行 now-playing 兜底、24 小时非活跃超时及 30 天清理
    if let Some(discovery) = discovery_handle {
        flush_handles.push(("discovery", discovery));
    }
    let sessions = spawn_session_maintenance_worker(
        pool.clone(),
        app_state.session_cache.clone(),
        wiring.session_updates.clone(),
        wiring.transcode_manager.clone(),
        app_state.playback.clone(),
        wiring.playback_activity(),
        worker_shutdown_rx.clone(),
    );

    flush_handles.push(("session_maintenance", sessions));
    let flushable = Arc::new(tokio::sync::Mutex::new(Some(FlushableRuntime {
        scheduler,
        supervisor,
        worker_shutdown_tx,
        flush_handles,
    })));
    install_restore_quiesce_hooks_for_server(
        &admission,
        &task_service,
        &task_shutdown_tx,
        &app_state.session_cache,
        &transcode_manager,
        &flushable,
    );
    // 11. Build HTTP service (with pre-routing Emby path canonicalization)
    let services = wiring.finish();
    let backups = services.backups.clone();
    let service = build_service(services);

    // 12. Start HTTP servers
    if let Ok(local_addr) = tcp_listener.local_addr() {
        info!("Listening on http://{local_addr}");
    }
    let listener =
        http_listener::HttpListener::new(tcp_listener, admission.subscribe_transfer_shutdown());
    app_state
        .library_events()
        .emit_webhook(emby_core::webhook::WebhookEvent::SystemStartup);

    // Drain HTTP, signal persistent jobs and cancel FFmpeg concurrently. A streaming
    // response may hold an Axum connection open until its child exits.
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let control = server_control_rx.clone();
    let server = axum::serve(
        // Axum implements SocketAddr connect info for TapIo over any listener.
        axum::serve::ListenerExt::tap_io(listener, |_| {}),
        service.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        shutdown_signal(control).await;
        let _ = shutdown_tx.send(());
    });
    let (result, started) = tokio::join!(async { server.await }, async {
        let _ = shutdown_rx.await;
        app_state.jobs.close_critical_exchanges();
        admission.stop_workers();
        let cancel_timeout = TASK_CANCEL_SHUTDOWN_DRAIN_TIMEOUT.min(ACTIVE_JOB_SHUTDOWN_TIMEOUT);
        begin_server_shutdown(
            &task_service,
            &task_shutdown_tx,
            task_service.begin_shutdown(cancel_timeout),
            transcode_manager.shutdown_all(),
            async {
                let remaining = app_state
                    .session_cache
                    .shutdown_websockets(WS_SHUTDOWN_DRAIN_TIMEOUT)
                    .await;
                if remaining > 0 {
                    warn!(
                        remaining,
                        timeout_secs = WS_SHUTDOWN_DRAIN_TIMEOUT.as_secs(),
                        "Timed out waiting for active WebSocket connections to drain during shutdown"
                    );
                }
            },
        )
        .await
    });
    let server_failed = match result {
        Ok(()) => false,
        Err(error) => {
            error!("Server error: {error}");
            true
        }
    };

    // The job shutdown signal has closed admission to destructive restores.
    // Do not let the regular job budget truncate an install or rollback.
    app_state.jobs.drain_critical_exchanges().await;
    backups.wait_for_restore().await;
    let backups_clean = backups.drain_operations().await;
    admission.drain_leases().await;
    if let Some(rt) = flushable.lock().await.take() {
        drain_jobs_and_flush_workers(
            &app_state.jobs,
            &task_service,
            rt.scheduler,
            rt.supervisor,
            rt.worker_shutdown_tx,
            rt.flush_handles,
            started,
        )
        .await;
    } else {
        let remaining = (started + ACTIVE_JOB_SHUTDOWN_TIMEOUT)
            .saturating_duration_since(tokio::time::Instant::now());
        let _ = app_state.jobs.wait_for_active_jobs(remaining).await;
    }

    // Final sweep after the HTTP listener and background jobs have stopped,
    // ensuring no FFmpeg child survives across `System/Restart` `exec()`.
    let transcode_shutdown = transcode_manager.shutdown_all().await;

    resolve_server_exit(
        *server_control_rx.borrow(),
        server_failed,
        backups_clean,
        transcode_shutdown,
        Some(log_guards),
        restart_current_process,
    )
    .into_exit_code()
}

const TASK_CANCEL_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);
const ACTIVE_JOB_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);
const WORKER_SHUTDOWN_FLUSH_TIMEOUT: Duration = Duration::from_secs(5);
const WS_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

/// Stop producers without broadcasting job shutdown. Claims accepted before
/// the stop own their commit/handoff. Only settle unclaimed commands once
/// those handoffs are complete, then let the ordinary job tracker drain.
async fn drain_restore_claims(
    tasks: emby_app::tasks::TaskService,
    mut stop: watch::Receiver<bool>,
) {
    emby_core::concurrency::wait_for_shutdown(&mut stop).await;
    tasks.stop_accepting();
    let diagnostic_interval = Duration::from_secs(60);
    while !tasks.wait_for_claims(diagnostic_interval).await {
        warn!("Waiting for accepted scheduled task claims");
    }
    while !tasks.wait_for_cancels(diagnostic_interval).await {
        warn!("Waiting for accepted task cancellations");
    }
    TaskSupervisor::settle_queued(&tasks);
}

async fn begin_server_shutdown(
    tasks: &emby_app::tasks::TaskService,
    task_shutdown_tx: &watch::Sender<bool>,
    cancel_drain: impl Future,
    shutdown_media: impl Future,
    shutdown_websockets: impl Future,
) -> tokio::time::Instant {
    let started = tokio::time::Instant::now();
    // The supervisor can drop the receiver as soon as either stop signal fires.
    tasks.stop_accepting();
    let _ = task_shutdown_tx.send(true);
    tokio::join!(
        async {
            cancel_drain.await;
            TaskSupervisor::settle_queued(tasks);
        },
        shutdown_media,
        shutdown_websockets,
    );
    started
}

async fn stop_task_producer(
    name: &'static str,
    mut handle: tokio::task::JoinHandle<()>,
    deadline: tokio::time::Instant,
) {
    let mut diagnostics = tokio::time::interval_at(deadline, Duration::from_secs(30));
    diagnostics.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            result = &mut handle => {
                if let Err(error) = result {
                    warn!(name, %error, "Scheduled task producer ended with an error");
                }
                return;
            }
            _ = diagnostics.tick() => warn!(name, "Waiting for scheduled task producer to settle"),
        }
    }
}

// Detached requests can still be committing or delivering a stop after HTTP drains.
async fn drain_task_requests(tasks: &emby_app::tasks::TaskService, remaining: Duration) {
    let (claims_drained, cancels_drained) = tokio::join!(
        tasks.wait_for_claims(remaining),
        tasks.wait_for_cancels(remaining),
    );
    if !claims_drained {
        warn!("Timed out waiting for scheduled task claims during shutdown");
    }
    if !cancels_drained {
        warn!("Timed out waiting for scheduled task cancellations during shutdown");
    }
}

async fn drain_jobs_and_flush_workers(
    jobs: &emby_app::runtime::JobRuntime,
    tasks: &emby_app::tasks::TaskService,
    scheduler: tokio::task::JoinHandle<()>,
    supervisor: tokio::task::JoinHandle<()>,
    worker_shutdown_tx: watch::Sender<bool>,
    flush_handles: impl IntoIterator<Item = (&'static str, tokio::task::JoinHandle<()>)>,
    started: tokio::time::Instant,
) {
    drain_jobs_and_flush_workers_with_budgets(
        jobs,
        tasks,
        scheduler,
        supervisor,
        worker_shutdown_tx,
        flush_handles,
        &ShutdownBudgets {
            started,
            producer_timeout: ACTIVE_JOB_SHUTDOWN_TIMEOUT,
            total_timeout: WORKER_SHUTDOWN_FLUSH_TIMEOUT,
        },
    )
    .await;
}

struct FlushableRuntime {
    scheduler: tokio::task::JoinHandle<()>,
    supervisor: tokio::task::JoinHandle<()>,
    worker_shutdown_tx: watch::Sender<bool>,
    flush_handles: Vec<(&'static str, tokio::task::JoinHandle<()>)>,
}

fn install_restore_quiesce_hooks_for_server(
    admission: &Arc<emby_app::runtime::MaintenanceAdmission>,
    task_service: &emby_app::tasks::TaskService,
    task_shutdown_tx: &watch::Sender<bool>,
    session_cache: &emby_app::runtime::SessionRegistry,
    transcode_manager: &Arc<TranscodeManager>,
    flushable: &Arc<tokio::sync::Mutex<Option<FlushableRuntime>>>,
) {
    let pre_tasks = task_service.clone();
    let pre_task_shutdown = task_shutdown_tx.clone();
    let pre_sessions = session_cache.clone();
    let pre_transcodes = Arc::clone(transcode_manager);

    let post_tasks = task_service.clone();
    let post_transcodes = Arc::clone(transcode_manager);
    let post_flushable = Arc::clone(flushable);

    admission.install_restore_quiesce_hooks(
        move || async move {
            begin_server_shutdown(
                &pre_tasks,
                &pre_task_shutdown,
                async {},
                pre_transcodes.shutdown_all(),
                async {
                    let remaining = pre_sessions
                        .shutdown_websockets(WS_SHUTDOWN_DRAIN_TIMEOUT)
                        .await;
                    if remaining > 0 {
                        warn!(
                            remaining,
                            timeout_secs = WS_SHUTDOWN_DRAIN_TIMEOUT.as_secs(),
                            "Timed out waiting for active WebSocket connections to drain before restore"
                        );
                    }
                },
            )
            .await;
            true
        },
        move || async move {
            flush_runtime_before_restore(&post_tasks, &post_transcodes, &post_flushable).await
        },
    );
}

async fn flush_runtime_before_restore(
    tasks: &emby_app::tasks::TaskService,
    transcode_manager: &Arc<TranscodeManager>,
    flushable: &tokio::sync::Mutex<Option<FlushableRuntime>>,
) -> bool {
    let Some(rt) = flushable.lock().await.take() else {
        return transcode_manager.shutdown_all().await.is_clean();
    };
    let diagnostic_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    tokio::join!(
        stop_task_producer("scheduler", rt.scheduler, diagnostic_deadline),
        stop_task_producer("supervisor", rt.supervisor, diagnostic_deadline),
    );
    TaskSupervisor::settle_queued(tasks);

    let _ = rt.worker_shutdown_tx.send(true);
    let mut workers_clean = true;
    let join_all = futures_util::future::join_all(
        rt.flush_handles
            .into_iter()
            .map(|(worker, handle)| async move { (worker, handle.await) }),
    );
    tokio::pin!(join_all);
    let mut diagnostics = tokio::time::interval_at(diagnostic_deadline, Duration::from_secs(30));
    diagnostics.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let outcomes = loop {
        tokio::select! {
            outcomes = &mut join_all => break outcomes,
            _ = diagnostics.tick() => {
                warn!("Waiting for background batch writers to flush before closing database pool for restore");
            }
        }
    };
    for (worker, outcome) in outcomes {
        if let Err(error) = outcome {
            workers_clean = false;
            warn!(worker, %error, "Background worker failed during pre-restore flush");
        }
    }
    let transcode_report = transcode_manager.shutdown_all().await;
    if !transcode_report.is_clean() {
        warn!(
            remaining_processes = transcode_report.remaining_processes,
            remaining_launches = transcode_report.remaining_launches,
            "Transcode shutdown did not drain cleanly before restore"
        );
        workers_clean = false;
    }
    workers_clean
}

struct ShutdownBudgets {
    started: tokio::time::Instant,
    producer_timeout: Duration,
    total_timeout: Duration,
}

impl ShutdownBudgets {
    fn flush_budget(&self) -> Duration {
        // Reserve at least two seconds for consumers even when a producer stalls.
        self.total_timeout - self.started.elapsed().min(self.producer_timeout)
    }
}

async fn drain_jobs_and_flush_workers_with_budgets(
    jobs: &emby_app::runtime::JobRuntime,
    tasks: &emby_app::tasks::TaskService,
    scheduler: tokio::task::JoinHandle<()>,
    supervisor: tokio::task::JoinHandle<()>,
    worker_shutdown_tx: watch::Sender<bool>,
    flush_handles: impl IntoIterator<Item = (&'static str, tokio::task::JoinHandle<()>)>,
    budgets: &ShutdownBudgets,
) {
    let deadline = budgets.started + budgets.producer_timeout;
    tokio::join!(
        stop_task_producer("scheduler", scheduler, deadline),
        stop_task_producer("supervisor", supervisor, deadline),
    );
    let remaining = || deadline.saturating_duration_since(tokio::time::Instant::now());
    drain_task_requests(tasks, remaining()).await;
    TaskSupervisor::settle_queued(tasks);
    if !jobs.wait_for_active_jobs(remaining()).await {
        warn!(
            timeout_secs = budgets.producer_timeout.as_secs(),
            "Timed out waiting for active jobs to persist terminal state during shutdown"
        );
    }

    // Keep consumers alive for final webhooks and activity.
    let _ = worker_shutdown_tx.send(true);
    let flush_budget = budgets.flush_budget();
    let flush_workers = async {
        let tasks = flush_handles.into_iter().map(|(worker, handle)| async move {
            if let Err(error) = handle.await {
                warn!(worker, %error, "Background worker ended with error during shutdown flush");
            }
        });
        futures_util::future::join_all(tasks).await;
    };
    if tokio::time::timeout(flush_budget, flush_workers)
        .await
        .is_err()
    {
        warn!(
            timeout_secs = flush_budget.as_secs_f64(),
            "Timed out waiting for background workers to flush pending state during shutdown"
        );
    }
}

#[derive(Clone)]
struct RedactingMakeWriter<M> {
    inner: M,
}

impl<M> RedactingMakeWriter<M> {
    fn new(inner: M) -> Self {
        Self { inner }
    }
}

impl<'a, M: tracing_subscriber::fmt::MakeWriter<'a>> tracing_subscriber::fmt::MakeWriter<'a>
    for RedactingMakeWriter<M>
{
    type Writer = RedactingLineWriter<M::Writer>;

    fn make_writer(&'a self) -> Self::Writer {
        RedactingLineWriter::new(self.inner.make_writer())
    }

    fn make_writer_for(&'a self, meta: &tracing::Metadata<'_>) -> Self::Writer {
        RedactingLineWriter::new(self.inner.make_writer_for(meta))
    }
}

#[derive(Clone)]
struct BroadcastMakeWriter {
    tx: Arc<broadcast::Sender<String>>,
}

const MAX_BROADCAST_LINE_BYTES: usize = 64 * 1024;

struct BroadcastLineWriter {
    tx: Arc<broadcast::Sender<String>>,
    buf: Vec<u8>,
    truncated: bool,
}

impl std::io::Write for BroadcastLineWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if !self.truncated && self.tx.receiver_count() > 0 {
            let remaining = MAX_BROADCAST_LINE_BYTES - self.buf.len();
            self.buf.extend_from_slice(&buf[..buf.len().min(remaining)]);
            if buf.len() > remaining {
                const MARKER: &[u8] = b" ... [truncated]";
                let end = MAX_BROADCAST_LINE_BYTES - MARKER.len();
                let boundary = std::str::from_utf8(&self.buf[..end])
                    .map_or_else(|error| error.valid_up_to(), str::len);
                self.buf.truncate(boundary);
                self.buf.extend_from_slice(MARKER);
                self.truncated = true;
            }
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Drop for BroadcastLineWriter {
    fn drop(&mut self) {
        if !self.buf.is_empty() && self.tx.receiver_count() > 0 {
            let text = String::from_utf8_lossy(&self.buf);
            for line in text.lines() {
                if !line.is_empty() {
                    let _ = self.tx.send(line.to_owned());
                }
            }
        }
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BroadcastMakeWriter {
    type Writer = BroadcastLineWriter;

    fn make_writer(&'a self) -> Self::Writer {
        BroadcastLineWriter {
            tx: Arc::clone(&self.tx),
            buf: Vec::new(),
            truncated: false,
        }
    }
}

fn init_tracing(
    log_dir: &std::path::Path,
) -> (
    reload::Handle<EnvFilter, Registry>,
    Arc<broadcast::Sender<String>>,
    [WorkerGuard; 2],
) {
    // runtime-guard: allow-blocking(boot-log-directory)
    if let Err(error) = std::fs::create_dir_all(log_dir) {
        eprintln!(
            "WARN: Cannot create log directory {}: {error}",
            log_dir.display()
        );
    }
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let (filter_layer, filter_handle) = reload::Layer::new(env_filter);
    let file_appender = rolling::daily(log_dir, "linlangserver.log");
    let (stdout_writer, stdout_guard) = tracing_appender::non_blocking(std::io::stdout());
    let (file_writer, file_guard) = tracing_appender::non_blocking(file_appender);
    let (log_broadcast_tx, _) = broadcast::channel::<String>(512);
    let log_broadcast_tx = Arc::new(log_broadcast_tx);

    use tracing_subscriber::fmt::writer::MakeWriterExt;
    // Tee attempts every sink even if an earlier write fails.
    let sinks = stdout_writer.and(file_writer).and(BroadcastMakeWriter {
        tx: Arc::clone(&log_broadcast_tx),
    });
    tracing_subscriber::registry()
        .with(filter_layer)
        .with(
            tracing_subscriber::fmt::layer()
                .with_target(true)
                .with_ansi(false)
                .with_timer(LocalTime::rfc_3339())
                .with_writer(RedactingMakeWriter::new(sinks)),
        )
        .init();

    // Both non-blocking writers require their guards to remain alive until
    // shutdown, otherwise their worker threads stop and queued events vanish.
    (filter_handle, log_broadcast_tx, [stdout_guard, file_guard])
}

async fn verify_ffmpeg(path: &std::path::Path) {
    match emby_media::process::binary_version(path, "ffmpeg").await {
        Ok(version) => info!("FFmpeg found: {version}"),
        Err(error) => warn!(path = %path.display(), %error, "FFmpeg check failed"),
    }
}

/// Create required data directories.
async fn create_dirs(config: &AppConfig) -> std::io::Result<()> {
    for dir in [
        &config.transcode_dir,
        &config.cache_dir,
        &config.config_dir,
        &config.data_dir,
    ] {
        tokio::fs::create_dir_all(dir).await?;
    }
    Ok(())
}

/// Wait for shutdown signal (Ctrl+C, SIGTERM, or an authenticated API command).
async fn shutdown_signal(mut server_control_rx: watch::Receiver<ServerControl>) {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            error!(%error, "Failed to install Ctrl+C handler");
            return "Shutting down after Ctrl+C handler failure";
        }
        "Received Ctrl+C, shutting down..."
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
                "Received SIGTERM, shutting down..."
            }
            Err(error) => {
                error!(%error, "Failed to install SIGTERM handler");
                "Shutting down after SIGTERM handler failure"
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<&str>();

    let message = tokio::select! {
        message = ctrl_c => message,
        message = terminate => message,
        changed = server_control_rx.changed() => {
            if changed.is_err() {
                return;
            }
            match *server_control_rx.borrow() {
                ServerControl::Restart => "Received restart request, shutting down gracefully...",
                ServerControl::Shutdown => "Received shutdown request, shutting down gracefully...",
                ServerControl::None => return,
            }
        }
    };
    info!("{message}");
}

/// Replaces the server process after the listener has been released.
///
/// Unix `exec` keeps the PID and inherited environment, which works for a
/// foreground binary, Docker, launchd, and systemd without a supervisor-only
/// restart convention. The non-Unix fallback starts the same binary after the
/// listener is gone and then lets the current process exit normally.
#[cfg(unix)]
fn restart_current_process() -> std::io::Result<()> {
    use std::os::unix::process::CommandExt;

    let executable = std::env::current_exe()?;
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    // runtime-guard: allow-blocking(main-thread-restart-after-shutdown)
    let error = std::process::Command::new(executable).args(args).exec();
    Err(error)
}

#[cfg(not(unix))]
fn restart_current_process() -> std::io::Result<()> {
    let executable = std::env::current_exe()?;
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    // runtime-guard: allow-blocking(main-thread-restart-after-shutdown)
    std::process::Command::new(executable).args(args).spawn()?;
    Ok(())
}
