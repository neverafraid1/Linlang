//! Administrator-only portable backup and recovery.
//!
//! A backup is a single `tar.gz` archive containing a PostgreSQL custom-format
//! logical dump plus Linlang's configuration, artwork and managed subtitles.
//! Media roots, STRM targets, transcoding work files, logs and Redis are never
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
    restore_window: watch::Sender<()>,
    caches: crate::runtime::CacheInvalidation,
    pub status: Arc<StdMutex<BackupStatus>>,
    pub server_control_tx: Option<watch::Sender<ServerControl>>,
}

impl ServiceFactory {
    pub fn backups(
        &self,
        status: Arc<StdMutex<BackupStatus>>,
        server_control_tx: Option<watch::Sender<ServerControl>>,
    ) -> BackupContext {
        BackupContext {
            db: self.db.clone(),
            config: self.config.clone(),
            jobs: self.jobs.clone(),
            restore_window: watch::channel(()).0,
            caches: self.caches(),
            status,
            server_control_tx,
        }
    }
}
impl BackupContext {
    /// Called after job shutdown is signalled. Only the restore phase which
    /// can leave the database and live directories mismatched must drain.
    pub async fn wait_for_restore(&self) {
        self.restore_window.closed().await;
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

pub fn spawn_backup_job(context: BackupContext) -> AppResult<BackupStatus> {
    let (response, guard) =
        BackupOperationGuard::begin(&context.status, "backup", None, "Preparing full backup")?;
    context.jobs.clone().spawn_owned(async move {
        let result = create_backup(&context).await;
        guard.finish(&result, "Backup completed");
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
    context.jobs.clone().spawn_owned(async move {
        run_restore(context, archive, guard).await;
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
        tokio::fs::create_dir(&path).await?;
        Ok(Self {
            path,
            cleaned: false,
        })
    }

    async fn cleanup(mut self) {
        remove_staging(&self.path).await;
        self.cleaned = true;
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

async fn remove_staging(path: &Path) {
    if let Err(error) = tokio::fs::remove_dir_all(path).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        warn!(path = %path.display(), %error, "Cannot remove backup staging directory");
    }
}

/// Creates an archive while the caller holds the backup operation guard.
pub async fn create_backup(state: &BackupContext) -> AppResult<()> {
    let config = &state.config;
    let params = PgConnectionParams::parse(&config.database_url)?;
    let backups = ensure_backup_directory(state).await?;
    check_backup_roots(config, &backups).await?;
    let name = new_backup_name("linlang");
    let archive = backups.join(&name);
    let temporary_archive = backups.join(format!(".{name}.part"));
    let mut partial = TempFileGuard::new(temporary_archive.clone());
    let staging = StagingDirectory::create(&backups, "backup").await?;
    let result: AppResult<()> = async {
        state.set_message("Creating PostgreSQL logical dump");
        let snapshot = BackupSnapshot::export(&state.db).await?;
        let paths =
            dump_with_images(&params, &staging.path.join("database.dump"), snapshot).await?;
        state.set_message("Archiving configuration, artwork and managed subtitles");
        stage_files(config, &staging.path, paths).await?;
        run_tar_create(&staging.path, &temporary_archive).await?;
        inspect_archive(&temporary_archive).await?;
        // Only a fully inspected archive may become visible to downloads.
        tokio::fs::rename(&temporary_archive, &archive).await?;
        partial.disarm();
        Ok(())
    }
    .await;
    staging.cleanup().await;
    result?;
    lock_status(&state.status).backup_name = Some(name.clone());
    info!(backup = %name, "Created Linlang backup");
    Ok(())
}

async fn stage_files(config: &AppConfig, staging: &Path, paths: BackupImagePaths) -> AppResult<()> {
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
        managed_subtitle_root: (!paths.managed_subtitles.is_empty()).then_some(subtitles),
    };
    let bytes = serde_json::to_vec_pretty(&manifest).map_err(|error| {
        AppError::InternalError(format!("Cannot encode backup manifest: {error}"))
    })?;
    let dump = tokio::fs::metadata(staging.join("database.dump")).await?;
    let mut limits = ArchiveLimits::default();
    limits.record_entry(bytes.len() as u64)?;
    limits.record_entry(dump.len())?;
    limits.record_entry(0)?; // data/
    tokio::fs::write(staging.join("manifest.json"), bytes).await?;
    let data = staging.join("data");
    tokio::fs::create_dir(&data).await?;
    for spec in &BACKUP_DIRECTORIES {
        if spec.name == "cache" {
            continue;
        }
        let source = (spec.live_path)(config);
        let target = data.join(spec.name);
        if directory_exists(&source).await? {
            copy_directory(&source, &target, Some(&mut limits)).await?;
        } else if !spec.preserve_if_missing {
            // A fresh installation may have no artwork yet.
            limits.record_entry(0)?;
            tokio::fs::create_dir(&target).await?;
        }
    }
    artwork::stage(config, &data, paths, limits).await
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
    check_interrupted_restore(&state.config).await?;
    let params = PgConnectionParams::parse(&state.config.database_url)?;
    state.set_message("Validating backup archive");
    let backups = backups_dir(state);
    check_backup_roots(&state.config, &backups).await?;
    let staging = StagingDirectory::create(&backups, "restore").await?;
    let result = async {
        extract_archive(archive, &staging.path)
            .await?
            .check_image_roots(&state.config)?;
        ensure_no_symlinks(&staging.path).await?;
        state.set_message("Verifying PostgreSQL backup dump");
        let incoming = verify_database_dump(&staging.path.join("database.dump")).await?;
        restore_verified_backup(state, &params, &incoming, &staging.path, restart).await
    }
    .await;
    staging.cleanup().await;
    result
}

async fn restore_verified_backup(
    state: &BackupContext,
    params: &PgConnectionParams<'_>,
    incoming: &VerifiedDump,
    staging: &Path,
    restart: &mut bool,
) -> AppResult<()> {
    state.check_shutdown()?;
    let mut point = RestorePoint::create(&backups_dir(state)).await?;
    state.set_message("Entering restore maintenance window");
    state.db.close().await;
    // Until the first schema reset, a failed rollback dump only requires reopening the pool.
    *restart = true;
    state.set_message("Creating a pre-restore database rollback point");
    let rollback = create_database_dump(params, &point.database()).await?;

    // A large rollback dump can outlast a shutdown request. This is the
    // last safe place to stop before changing the live database.
    let window = point.begin_restore(state).await?;
    *restart = false;
    let result = async {
        state.set_message("Restoring PostgreSQL database");
        let data = staging.join("data");
        run_database_restore(params, incoming, Some((&state.config, &data))).await?;
        state.set_message("Replacing configuration, cache, artwork, managed subtitles and fonts");
        point.replace_directories(&state.config, &data).await
    }
    .await;
    if let Err(error) = &result {
        state.set_message("Restore failed. Rolling back files and database");
        let files = point.rollback_directories().await;
        let database = run_database_restore(params, &rollback, None).await;
        point.check_rollback(error, files, database)?;
    } else {
        state.set_message("Invalidating shared caches");
        state.caches.invalidate_all_caches().await;
        info!(rollback = %point.root.display(), "Restored backup and retained previous files");
    }
    window.finish().await?;
    *restart = true;
    result
}

pub fn backups_dir(app: &BackupContext) -> PathBuf {
    app.config.data_dir.join(BACKUP_DIR_NAME)
}

fn new_backup_name(prefix: &str) -> String {
    let stamp = Utc::now().format("%Y%m%dT%H%M%SZ");
    format!("{prefix}-{stamp}-{}.tar.gz", Uuid::new_v4())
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
    if !directory_exists(&dir).await? {
        tokio::fs::create_dir_all(&dir).await?;
    }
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
    state
        .jobs
        .clone()
        .run_owned(async move {
            let result = async {
                let dir = ensure_backup_directory(&state).await?;
                let temp = dir.join(format!(".{name}.part"));
                let file = tokio::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&temp)
                    .await?;
                let mut partial = TempFileGuard::new(temp.clone());
                let saved = async {
                    let size = receive(file).await?;
                    inspect_archive(&temp).await?;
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
                        partial.remove_now().await;
                        Err(error)
                    }
                }
            }
            .await;
            guard.finish(&result, "Backup uploaded");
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

async fn run_command(command: &mut Command, tool: &str) -> AppResult<()> {
    command.stdin(Stdio::null()).kill_on_drop(true);
    let status = command
        .status()
        .await
        .map_err(|error| AppError::InternalError(format!("Cannot start {tool}: {error}")))?;
    if status.success() {
        Ok(())
    } else {
        Err(AppError::InternalError(format!(
            "{tool} exited with {status}"
        )))
    }
}

#[cfg(test)]
mod tests;
