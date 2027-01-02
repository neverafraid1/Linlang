//! Administrator-only portable backup and recovery.
//!
//! A backup is a single `tar.gz` archive containing a PostgreSQL custom-format
//! logical dump plus Linlang's configuration, artwork and managed subtitles.
//! Media roots, STRM targets, transcoding work files, and logs are never
//! copied.  Restore only accepts an archive made by this service, validates its
//! paths before extraction, and asks the hosting server to restart afterwards.

mod pg_tools;
use pg_tools::*;
mod archive;
use archive::*;
mod filesystem;
use filesystem::*;
mod artwork;
mod rollback;
pub use rollback::check_interrupted_restore;

use std::{
    path::{Component, Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex as StdMutex, MutexGuard},
    time::Duration,
};

use chrono::Utc;
use emby_db::repo::images::{BackupImagePaths, BackupSnapshot};
use flate2::read::MultiGzDecoder;
use serde::{Deserialize, Serialize};
use tokio::{process::Command, sync::watch};
use tracing::{info, warn};
use uuid::Uuid;

use crate::error::{AppError, AppResult};
use crate::runtime::ServiceFactory;
use emby_core::config::AppConfig;
use emby_dto::admin::{BackupFile, UploadedBackup};

use crate::{
    temp_file::TempFileGuard,
    types::{BackupStatus, ServerControl},
};

const BACKUP_FORMAT: &str = "linlang-backup";
const BACKUP_VERSION: u32 = 1;
const BACKUP_DIR_NAME: &str = "backups";
const MAX_ARCHIVE_ENTRIES: usize = 1_000_000;
const MAX_UNCOMPRESSED_BACKUP_BYTES: u64 = 1_u64 << 40;
const MAX_MANIFEST_BYTES: u64 = 64 * 1024;
const DUMP_LIST_TIMEOUT: Duration = Duration::from_secs(60);

/// Names are relative to the archive's data/ directory and to the recovery point.
struct BackupDirectorySpec {
    name: &'static str,
    // Older v1 archives omit some trees. Absence does not mean they were empty.
    preserve_if_missing: bool,
    live_path: fn(&AppConfig) -> PathBuf,
}

const BACKUP_DIRECTORIES: [BackupDirectorySpec; 5] = [
    BackupDirectorySpec {
        name: "config",
        preserve_if_missing: false,
        live_path: |config| config.config_dir.clone(),
    },
    BackupDirectorySpec {
        name: "cache",
        preserve_if_missing: false,
        live_path: |config| config.cache_dir.clone(),
    },
    BackupDirectorySpec {
        name: "images",
        preserve_if_missing: false,
        live_path: |config| config.data_dir.join("images"),
    },
    BackupDirectorySpec {
        name: "subtitles",
        preserve_if_missing: true,
        live_path: |config| config.data_dir.join("subtitles"),
    },
    BackupDirectorySpec {
        name: "fonts",
        preserve_if_missing: true,
        live_path: |config| config.data_dir.join("fonts"),
    },
];

#[derive(Clone)]
pub struct BackupContext {
    db: emby_db::PgPool,
    config: Arc<AppConfig>,
    jobs: crate::runtime::JobRuntime,
    caches: crate::runtime::CacheInvalidation,
    session_cache: crate::runtime::SessionRegistry,
    transcode_manager: Option<Arc<emby_media::transcode::TranscodeManager>>,
    pub status: Arc<StdMutex<BackupStatus>>,
    pub server_control_tx: Option<watch::Sender<ServerControl>>,
}

impl ServiceFactory {
    pub fn backups(
        &self,
        status: Arc<StdMutex<BackupStatus>>,
        server_control_tx: Option<watch::Sender<ServerControl>>,
    ) -> BackupContext {
        self.backups_with_transcode(status, server_control_tx, None)
    }

    pub fn backups_with_transcode(
        &self,
        status: Arc<StdMutex<BackupStatus>>,
        server_control_tx: Option<watch::Sender<ServerControl>>,
        transcode_manager: Option<Arc<emby_media::transcode::TranscodeManager>>,
    ) -> BackupContext {
        BackupContext {
            db: self.db.clone(),
            config: self.config.clone(),
            jobs: self.jobs.clone(),
            caches: self.caches(),
            session_cache: self.session_cache.clone(),
            transcode_manager,
            status,
            server_control_tx,
        }
    }
}
impl BackupContext {
    /// Called after job shutdown is signalled. Only the restore phase which
    /// can leave the database and live directories mismatched must drain.
    pub async fn wait_for_restore(&self) {
        self.jobs.backup_owners.restore.closed().await;
    }

    /// Called only after job shutdown has closed admission. A failed or
    /// interrupted cleanup is sticky and forbids process replacement.
    pub async fn drain_operations(&self) -> bool {
        let owners = &self.jobs.backup_owners;
        owners.operations.closed().await;
        self.check_cleanup().is_ok() && self.jobs.maintenance.restart_safe()
    }

    fn check_cleanup(&self) -> AppResult<()> {
        if self
            .jobs
            .backup_owners
            .dirty
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(AppError::ServiceUnavailable(
                "Backup subprocess or filesystem cleanup is incomplete".into(),
            ));
        }
        Ok(())
    }

    fn mark_dirty(&self) {
        self.jobs
            .backup_owners
            .dirty
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub fn shutdown_signal(&self) -> watch::Receiver<bool> {
        self.jobs.subscribe_job_shutdown()
    }

    pub fn can_control_server(&self) -> bool {
        self.server_control_tx
            .as_ref()
            .is_some_and(|tx| !tx.is_closed())
    }

    pub fn status_snapshot(&self) -> BackupStatus {
        lock_status(&self.status).clone()
    }

    fn set_message(&self, message: &str) {
        lock_status(&self.status).message = Some(message.into());
    }

    fn shutting_down(&self) -> bool {
        *self.jobs.subscribe_job_shutdown().borrow()
    }

    fn check_shutdown(&self) -> AppResult<()> {
        if self.shutting_down() {
            return Err(AppError::ServiceUnavailable(
                "Server is shutting down".into(),
            ));
        }
        Ok(())
    }
}

fn lock_status(status: &StdMutex<BackupStatus>) -> MutexGuard<'_, BackupStatus> {
    status
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BackupManifest {
    format: String,
    version: u32,
    created_at: chrono::DateTime<Utc>,
    // Earlier v1 archives have no root metadata. Record only directories
    // referenced by the dump, so external sidecars impose no local mapping.
    #[serde(skip_serializing_if = "Option::is_none")]
    cache_image_root: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    legacy_image_root: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    managed_subtitle_root: Option<PathBuf>,
}

impl BackupManifest {
    fn check_image_roots(&self, config: &AppConfig) -> AppResult<()> {
        for (label, source, target) in [
            ("image", &self.cache_image_root, config.cache_dir.clone()),
            (
                "image",
                &self.legacy_image_root,
                config.data_dir.join("images"),
            ),
            (
                "subtitle",
                &self.managed_subtitle_root,
                config.data_dir.join("subtitles"),
            ),
        ] {
            if let Some(source) = source
                && source != &target
            {
                return Err(AppError::ValidationError(format!(
                    "Backup requires managed {label} root {} but the server uses {}",
                    source.display(),
                    target.display()
                )));
            }
        }
        Ok(())
    }
}

struct RestorePoint {
    root: PathBuf,
    directories: Vec<ReplacedDirectory>,
    durability: RestoreDurability,
}

struct ReplacedDirectory {
    live: PathBuf,
    previous: Option<PathBuf>,
}

pub async fn list_backups(app: &BackupContext) -> AppResult<Vec<BackupFile>> {
    let backup_dir = backups_dir(app);
    if !directory_exists(&backup_dir).await? {
        return Ok(Vec::new());
    }
    let mut entries = tokio::fs::read_dir(&backup_dir).await?;
    let mut backups = Vec::new();
    while let Some(entry) = entries.next_entry().await? {
        let file_type = entry.file_type().await?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if !file_type.is_file() || !is_backup_name(&name) {
            continue;
        }
        let metadata = entry.metadata().await?;
        #[cfg(unix)]
        report_backup_permissions(&entry.path(), &metadata);
        backups.push(BackupFile {
            name,
            size: metadata.len(),
            modified_at: metadata.modified().ok().map(chrono::DateTime::<Utc>::from),
        });
    }
    backups.sort_by(|a, b| {
        b.modified_at
            .cmp(&a.modified_at)
            .then_with(|| a.name.cmp(&b.name))
    });
    Ok(backups)
}

/// Releases the shared operation slot even if a worker panics or is cancelled.
pub struct BackupOperationGuard {
    status: Arc<StdMutex<BackupStatus>>,
    finished: bool,
}

impl BackupOperationGuard {
    pub fn begin(
        shared: &Arc<StdMutex<BackupStatus>>,
        operation: &str,
        backup_name: Option<String>,
        message: &str,
    ) -> AppResult<(BackupStatus, Self)> {
        let mut status = lock_status(shared);
        if status.running {
            return Err(AppError::ValidationError(
                "A backup or restore operation is already running".into(),
            ));
        }
        *status = BackupStatus {
            running: true,
            operation: Some(operation.into()),
            started_at: Some(Utc::now()),
            completed_at: None,
            backup_name,
            message: Some(message.into()),
        };
        let snapshot = status.clone();
        drop(status);
        Ok((
            snapshot,
            Self {
                status: Arc::clone(shared),
                finished: false,
            },
        ))
    }

    pub fn finish<T>(mut self, result: &AppResult<T>, success_message: &str) {
        self.finished = true;
        let mut status = lock_status(&self.status);
        status.running = false;
        status.completed_at = Some(Utc::now());
        status.message = match result {
            Ok(_) => Some(success_message.into()),
            Err(error) => {
                warn!(%error, "Backup operation failed");
                Some(format!("Backup operation failed: {error}"))
            }
        };
    }
}

impl Drop for BackupOperationGuard {
    fn drop(&mut self) {
        if !self.finished {
            let mut status = lock_status(&self.status);
            status.running = false;
            status.completed_at = Some(Utc::now());
            status.message = Some("Backup operation terminated unexpectedly".into());
            warn!("Backup operation exited without finishing cleanly");
        }
    }
}

struct OperationOwner {
    _active: watch::Receiver<()>,
    owners: Arc<crate::runtime::BackupOwners>,
    settled: bool,
}

impl OperationOwner {
    fn new(state: &BackupContext) -> AppResult<Self> {
        let owners = state.jobs.backup_owners.clone();
        let active = owners.operations.subscribe();
        state.check_shutdown()?;
        // Rejection before the task is polled has no side effects to clean.
        Ok(Self {
            _active: active,
            owners,
            settled: true,
        })
    }

    fn start(mut self) -> Self {
        self.settled = false;
        self
    }

    fn settle(mut self) {
        self.settled = true;
    }
}

impl Drop for OperationOwner {
    fn drop(&mut self) {
        if !self.settled {
            self.owners
                .dirty
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }
}

pub fn spawn_backup_job(context: BackupContext) -> AppResult<BackupStatus> {
    let (response, guard) =
        BackupOperationGuard::begin(&context.status, "backup", None, "Preparing full backup")?;
    let owner = OperationOwner::new(&context)?;
    context.jobs.clone().spawn_owned(async move {
        let owner = owner.start();
        let result = create_backup(&context).await;
        guard.finish(&result, "Backup completed");
        owner.settle();
    })?;
    Ok(response)
}

pub async fn spawn_restore_job(context: BackupContext, name: String) -> AppResult<BackupStatus> {
    let archive = open_backup(&context, &name).await?;
    let (response, guard) = BackupOperationGuard::begin(
        &context.status,
        "restore",
        Some(name),
        "Validating backup before restore",
    )?;
    let owner = OperationOwner::new(&context)?;
    context.jobs.clone().spawn_restore_coordinator(async move {
        let owner = owner.start();
        run_restore(context, archive, guard).await;
        owner.settle();
    })?;
    Ok(response)
}

/// Only disposable staging trees use this guard. Recovery points must survive
/// errors, cancellation and successful restores alike.
struct StagingDirectory {
    path: PathBuf,
    cleaned: bool,
}

impl StagingDirectory {
    async fn create(backups: &Path, operation: &str) -> AppResult<Self> {
        let path = backups.join(format!(".{operation}-{}", Uuid::new_v4()));
        create_private_dir(&path).await?;
        Ok(Self {
            path,
            cleaned: false,
        })
    }

    async fn cleanup(mut self, state: &BackupContext) -> AppResult<()> {
        let result = tokio::fs::remove_dir_all(&self.path).await;
        self.cleaned = true;
        if let Err(error) = result
            && error.kind() != std::io::ErrorKind::NotFound
        {
            state.mark_dirty();
            return Err(error.into());
        }
        Ok(())
    }
}

impl Drop for StagingDirectory {
    fn drop(&mut self) {
        if !self.cleaned
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let path = self.path.clone();
            runtime.spawn(async move { remove_staging(&path).await });
        }
    }
}

async fn remove_partial(
    state: &BackupContext,
    mut guard: TempFileGuard,
    path: &Path,
) -> AppResult<()> {
    guard.disarm();
    if let Err(error) = tokio::fs::remove_file(path).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        state.mark_dirty();
        return Err(error.into());
    }
    Ok(())
}

async fn remove_staging(path: &Path) {
    if let Err(error) = tokio::fs::remove_dir_all(path).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        warn!(path = %path.display(), %error, "Cannot remove backup staging directory");
    }
}

/// Creates an archive while the caller holds the backup operation guard.
async fn create_backup(state: &BackupContext) -> AppResult<()> {
    let config = &state.config;
    let endpoint = VerifiedEndpoint::verify(state).await?;
    let backups = ensure_backup_directory(state).await?;
    check_backup_roots(config, &backups).await?;
    let name = new_backup_name("linlang");
    let archive = backups.join(&name);
    let temporary_archive = backups.join(format!(".{name}.part"));
    let staging = StagingDirectory::create(&backups, "backup").await?;
    let mut partial = None;
    let result: AppResult<()> = async {
        state.check_shutdown()?;
        state.set_message("Creating PostgreSQL logical dump");
        let snapshot_pool = endpoint.connection.open_pool().await?;
        let paths = async {
            let snapshot = BackupSnapshot::export(&snapshot_pool).await?;
            dump_with_images(
                &endpoint.params,
                &staging.path.join("database.dump"),
                snapshot,
                Some(state),
            )
            .await
        }
        .await;
        snapshot_pool.close().await;
        let paths = paths?;
        state.set_message("Archiving configuration, artwork and managed subtitles");
        state.check_shutdown()?;
        let file = create_private_file(&temporary_archive).await?;
        partial = Some(TempFileGuard::new(temporary_archive.clone()));
        write_archive(
            config,
            &staging.path,
            paths,
            file,
            Some(state.shutdown_signal()),
        )
        .await?;
        inspect_archive_until(&temporary_archive, Some(state.shutdown_signal())).await?;
        // Only a fully inspected archive may become visible to downloads.
        state.check_shutdown()?;
        tokio::fs::rename(&temporary_archive, &archive).await?;
        if let Some(mut guard) = partial.take() {
            guard.disarm();
        }
        Ok(())
    }
    .await;
    let cleanup = match partial {
        Some(guard) => remove_partial(state, guard, &temporary_archive).await,
        None => Ok(()),
    };
    staging.cleanup(state).await?;
    cleanup?;
    result?;
    lock_status(&state.status).backup_name = Some(name.clone());
    info!(backup = %name, "Created Linlang backup");
    Ok(())
}

fn manifest_bytes(config: &AppConfig, paths: &BackupImagePaths) -> AppResult<Vec<u8>> {
    let legacy = config.data_dir.join("images");
    let subtitles = config.data_dir.join("subtitles");
    let references = |root: &Path| {
        paths
            .originals
            .iter()
            .any(|path| Path::new(path).starts_with(root))
    };
    let manifest = BackupManifest {
        format: BACKUP_FORMAT.into(),
        version: BACKUP_VERSION,
        created_at: Utc::now(),
        cache_image_root: (!paths.chapters.is_empty() || references(&config.cache_dir))
            .then(|| config.cache_dir.clone()),
        legacy_image_root: references(&legacy).then_some(legacy),
        managed_subtitle_root: paths.has_managed_subtitles(&subtitles).then_some(subtitles),
    };
    let bytes = serde_json::to_vec_pretty(&manifest).map_err(|error| {
        AppError::InternalError(format!("Cannot encode backup manifest: {error}"))
    })?;
    if bytes.len() as u64 > MAX_MANIFEST_BYTES {
        return Err(AppError::ValidationError(
            "Backup manifest exceeds the 64 KiB limit".into(),
        ));
    }
    Ok(bytes)
}

async fn run_restore(state: BackupContext, archive: tokio::fs::File, guard: BackupOperationGuard) {
    let mut restart = false;
    let result = restore_backup(&state, archive, &mut restart).await;
    let success = if state.server_control_tx.is_some() {
        "Restore completed. Server is restarting"
    } else {
        "Restore completed. Restart the server before serving requests"
    };
    guard.finish(&result, success);
    request_restart(&state, restart);
}

fn request_restart(state: &BackupContext, restart: bool) {
    if restart
        && !state.shutting_down()
        && let Some(tx) = &state.server_control_tx
    {
        tx.send_replace(ServerControl::Restart);
    }
}

/// Restores under the operation guard. The caller must honor `restart` even on
/// error if the database pool closed and rollback succeeded.
async fn restore_backup(
    state: &BackupContext,
    archive: tokio::fs::File,
    restart: &mut bool,
) -> AppResult<()> {
    *restart = false;
    state.check_shutdown()?;
    check_interrupted_restore(&state.config).await?;
    state.set_message("Validating backup archive");
    let backups = backups_dir(state);
    check_backup_roots(&state.config, &backups).await?;
    let staging = StagingDirectory::create(&backups, "restore").await?;
    let result = async {
        extract_archive_until(archive, &staging.path, Some(state.shutdown_signal()))
            .await?
            .check_image_roots(&state.config)?;
        validate_and_sync_staging(&staging.path).await?;
        state.set_message("Verifying PostgreSQL backup dump");
        let incoming =
            verify_database_dump(&staging.path.join("database.dump"), Some(state)).await?;
        let endpoint = VerifiedEndpoint::verify(state).await?;
        endpoint.check_restore_client(state).await?;
        restore_verified_backup(state, &endpoint, &incoming, &staging.path, restart).await
    }
    .await;
    staging.cleanup(state).await?;
    result
}

async fn cleanup_unused_restore_point(root: &Path) {
    match tokio::fs::remove_dir_all(root).await {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            warn!(
                path = %root.display(),
                %error,
                "Failed to remove unused pre-restore directory"
            );
        }
    }
}

async fn create_restore_point_and_quiesce(
    state: &BackupContext,
    restart: &mut bool,
) -> AppResult<RestorePoint> {
    let point = RestorePoint::create(&backups_dir(state)).await?;
    state.set_message("Entering restore maintenance window");
    if let Err(error) = quiesce_for_restore(state, restart).await {
        cleanup_unused_restore_point(&point.root).await;
        return Err(error);
    }
    Ok(point)
}

async fn prepare_rollback_dump(
    state: &BackupContext,
    endpoint: &VerifiedEndpoint,
    point: &RestorePoint,
) -> AppResult<VerifiedDump> {
    let rollback = create_database_dump(&endpoint.params, &point.database(), Some(state)).await?;
    tokio::fs::File::open(point.database())
        .await?
        .sync_all()
        .await?;
    Ok(rollback)
}

async fn run_rollback_dump_step<R>(
    point: &RestorePoint,
    dump: impl Future<Output = AppResult<R>>,
) -> AppResult<R> {
    match dump.await {
        Ok(rollback) => Ok(rollback),
        Err(error) => {
            cleanup_unused_restore_point(&point.root).await;
            Err(error)
        }
    }
}

async fn begin_restore_or_cleanup(
    state: &BackupContext,
    point: &RestorePoint,
    restart: &mut bool,
) -> AppResult<rollback::RestoreWindow> {
    begin_restore_or_cleanup_with(state, point, restart, point.begin_restore(state)).await
}

async fn begin_restore_or_cleanup_with(
    state: &BackupContext,
    point: &RestorePoint,
    restart: &mut bool,
    begin: impl Future<Output = AppResult<rollback::RestoreWindow>>,
) -> AppResult<rollback::RestoreWindow> {
    *restart = false;
    match begin.await {
        Ok(window) => Ok(window),
        Err(error) => {
            // If directory sync failed after publication, retain the marker
            // and never request automatic restart.
            let unpublished = check_interrupted_restore(&state.config).await.is_ok();
            *restart = unpublished;
            if unpublished {
                cleanup_unused_restore_point(&point.root).await;
            }
            Err(error)
        }
    }
}

async fn settle_restore_window(
    window: rollback::RestoreWindow,
    point: &RestorePoint,
    restart: &mut bool,
    cleanup_unused: bool,
    result: AppResult<()>,
) -> AppResult<()> {
    settle_restore_window_with(point, restart, cleanup_unused, result, window.finish(point)).await
}

async fn settle_restore_window_with(
    point: &RestorePoint,
    restart: &mut bool,
    cleanup_unused: bool,
    result: AppResult<()>,
    finish: impl Future<Output = AppResult<()>>,
) -> AppResult<()> {
    finish.await?;
    if cleanup_unused {
        cleanup_unused_restore_point(&point.root).await;
    }
    *restart = true;
    result
}

async fn restore_verified_backup(
    state: &BackupContext,
    endpoint: &VerifiedEndpoint,
    incoming: &VerifiedDump,
    staging: &Path,
    restart: &mut bool,
) -> AppResult<()> {
    state.check_shutdown()?;
    state.check_cleanup()?;
    let mut point = create_restore_point_and_quiesce(state, restart).await?;
    let result =
        install_verified_backup(state, endpoint, incoming, staging, restart, &mut point).await;
    state.jobs.maintenance.complete(*restart);
    result
}

const WS_RESTORE_DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

async fn quiesce_for_restore(state: &BackupContext, restart: &mut bool) -> AppResult<()> {
    let pre_drain = async {
        let stop_ws = async {
            let remaining = state
                .session_cache
                .shutdown_websockets(WS_RESTORE_DRAIN_TIMEOUT)
                .await;
            if remaining > 0 {
                warn!(
                    remaining,
                    timeout_secs = WS_RESTORE_DRAIN_TIMEOUT.as_secs(),
                    "Timed out waiting for active WebSocket connections to drain before restore"
                );
            }
        };
        let stop_transcodes = async {
            if let Some(tm) = &state.transcode_manager {
                let _ = tm.shutdown_all().await;
            }
        };
        tokio::join!(stop_ws, stop_transcodes);
    };
    let post_drain = async {
        if let Some(tm) = &state.transcode_manager {
            let _ = tm.shutdown_all().await;
        }
    };
    state
        .jobs
        .maintenance
        .quiesce_with(pre_drain, post_drain)
        .await
        .inspect_err(|_| {
            *restart = state.jobs.maintenance.restart_required();
        })
}

async fn install_verified_backup(
    state: &BackupContext,
    endpoint: &VerifiedEndpoint,
    incoming: &VerifiedDump,
    staging: &Path,
    restart: &mut bool,
    point: &mut RestorePoint,
) -> AppResult<()> {
    state.db.close().await;
    // Until the first schema reset, a failed rollback dump only requires reopening the pool.
    *restart = true;
    state.set_message("Creating a pre-restore database rollback point");
    let rollback =
        run_rollback_dump_step(point, prepare_rollback_dump(state, endpoint, point)).await?;

    // A large rollback dump can outlast a shutdown request. This is the
    // last safe place to stop before changing the live database.
    let window = begin_restore_or_cleanup(state, point, restart).await?;
    state.set_message("Restoring PostgreSQL database");
    let data = staging.join("data");
    let install =
        match run_database_restore(state, endpoint, incoming, Some((&state.config, &data))).await {
            Ok(()) => {
                state.set_message(
                    "Replacing configuration, cache, artwork, managed subtitles and fonts",
                );
                point
                    .replace_directories(&state.config, &data)
                    .await
                    .map_err(RestoreFailure::MutationStarted)
            }
            Err(error) => Err(error),
        };
    let mut cleanup_unused = false;
    let result = match install {
        // The pool is closed, so a restart is still required. The schema
        // and live trees are intact and must not be reset a second time.
        Err(RestoreFailure::BeforeMutation(error)) => {
            cleanup_unused = true;
            Err(error)
        }
        Err(RestoreFailure::MutationStarted(error)) => {
            // Never race a second schema reset against a possibly unreaped writer.
            if state.check_cleanup().is_err() {
                return Err(error);
            }
            state.set_message("Restore failed. Rolling back files and database");
            let files = point.rollback_directories().await;
            let database = run_database_restore(state, endpoint, &rollback, None)
                .await
                .map_err(RestoreFailure::into_error);
            point.check_rollback(&error, files, database)?;
            Err(error)
        }
        Ok(()) => {
            state.set_message("Invalidating shared caches");
            state.caches.invalidate_all_caches().await;
            info!(rollback = %point.root.display(), "Restored backup and retained previous files");
            Ok(())
        }
    };
    settle_restore_window(window, point, restart, cleanup_unused, result).await
}

pub fn backups_dir(app: &BackupContext) -> PathBuf {
    app.config.data_dir.join(BACKUP_DIR_NAME)
}

fn new_backup_name(prefix: &str) -> String {
    let stamp = Utc::now().format("%Y%m%dT%H%M%SZ");
    format!("{prefix}-{stamp}-{}.tar.gz", Uuid::new_v4())
}

/// Retain the directory lock for the whole server lifetime. A second
/// supervisor must not collect another instance's active private staging.
#[cfg(unix)]
pub async fn own_backup_directory(config: &AppConfig) -> AppResult<tokio::fs::File> {
    let dir = config.data_dir.join(BACKUP_DIR_NAME);
    prepare_backup_directory(&dir).await?;
    let lock = tokio::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(&dir)
        .await?
        .into_std()
        .await;
    let lock = tokio::task::spawn_blocking(move || -> AppResult<_> {
        lock.try_lock().map_err(|e| {
            AppError::ServiceUnavailable(format!("Cannot own backup directory: {e}"))
        })?;
        Ok(lock)
    })
    .await
    .map_err(|e| AppError::InternalError(format!("Backup lock task failed: {e}")))??;
    check_interrupted_restore(config).await?;
    check_backup_roots(config, &dir).await?;
    let mut entries = tokio::fs::read_dir(&dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        let kind = entry.file_type().await?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if kind.is_dir()
            && [".backup-", ".restore-"]
                .iter()
                .any(|prefix| name.strip_prefix(*prefix).is_some_and(generated_id))
        {
            tokio::fs::remove_dir_all(entry.path()).await?;
        } else if kind.is_file() && generated_partial(name) {
            tokio::fs::remove_file(entry.path()).await?;
        } else if kind.is_file() && is_backup_name(name) {
            report_backup_permissions(&entry.path(), &entry.metadata().await?);
        }
    }
    Ok(tokio::fs::File::from_std(lock))
}

#[cfg(unix)]
fn generated_id(id: &str) -> bool {
    Uuid::parse_str(id).is_ok_and(|uuid| {
        uuid.get_version_num() == 4
            && uuid.get_variant() == uuid::Variant::RFC4122
            && uuid.to_string() == id
    })
}

#[cfg(unix)]
fn generated_partial(name: &str) -> bool {
    let Some((stamp, id)) = name
        .strip_prefix(".linlang-")
        .or_else(|| name.strip_prefix(".uploaded-"))
        .and_then(|s| s.strip_suffix(".tar.gz.part"))
        .and_then(|s| s.split_once('-'))
    else {
        return false;
    };
    generated_id(id)
        && stamp.len() == 16
        && chrono::NaiveDateTime::parse_from_str(stamp, "%Y%m%dT%H%M%SZ")
            .is_ok_and(|date| date.format("%Y%m%dT%H%M%SZ").to_string() == stamp)
}

pub fn new_upload_name() -> String {
    new_backup_name("uploaded")
}

/// List, download and restore use the same archive namespace. Keep the open
/// handle through validation and extraction if a file is renamed concurrently.
pub async fn open_backup(app: &BackupContext, name: &str) -> AppResult<tokio::fs::File> {
    validate_backup_name(name)?;
    let dir = backups_dir(app);
    if !directory_exists(&dir).await? {
        return Err(AppError::NotFound("Backup not found".into()));
    }
    open_archive_file(&dir.join(name)).await
}

async fn ensure_backup_directory(state: &BackupContext) -> AppResult<PathBuf> {
    let dir = backups_dir(state);
    prepare_backup_directory(&dir).await?;
    Ok(dir)
}

/// The upload owns its unique temporary path through validation and publication,
/// even when the HTTP request stops waiting for its response.
pub async fn upload<Fut>(
    state: BackupContext,
    receive: impl FnOnce(tokio::fs::File) -> Fut + Send + 'static,
) -> AppResult<UploadedBackup>
where
    Fut: Future<Output = AppResult<u64>> + Send + 'static,
{
    let name = new_upload_name();
    let (_, guard) = BackupOperationGuard::begin(
        &state.status,
        "upload",
        Some(name.clone()),
        "Receiving backup archive",
    )?;
    let owner = OperationOwner::new(&state)?;
    state
        .jobs
        .clone()
        .run_owned(async move {
            let owner = owner.start();
            let result = async {
                let dir = ensure_backup_directory(&state).await?;
                let temp = dir.join(format!(".{name}.part"));
                let file = create_private_file(&temp).await?;
                let mut partial = TempFileGuard::new(temp.clone());
                let saved = async {
                    let size = receive(file).await?;
                    state.check_shutdown()?;
                    inspect_archive_until(&temp, Some(state.shutdown_signal())).await?;
                    state.check_shutdown()?;
                    tokio::fs::rename(&temp, dir.join(&name)).await?;
                    Ok(size)
                }
                .await;
                match saved {
                    Ok(size) => {
                        partial.disarm();
                        Ok(UploadedBackup { name, size })
                    }
                    Err(error) => {
                        remove_partial(&state, partial, &temp).await?;
                        Err(error)
                    }
                }
            }
            .await;
            guard.finish(&result, "Backup uploaded");
            owner.settle();
            result
        })
        .await
}

pub fn validate_backup_name(name: &str) -> AppResult<()> {
    if !is_backup_name(name) {
        return Err(AppError::ValidationError("Invalid backup name".into()));
    }
    Ok(())
}

pub fn is_backup_name(name: &str) -> bool {
    name.ends_with(".tar.gz")
        && !name.is_empty()
        && name.len() <= 200
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
}

#[cfg(test)]
mod tests;
