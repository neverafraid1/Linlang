use super::*;

pub(super) async fn create_private_dir(path: &Path) -> std::io::Result<()> {
    let mut builder = tokio::fs::DirBuilder::new();
    #[cfg(unix)]
    builder.mode(0o700);
    builder.create(path).await
}

/// Set permissions before the first byte is written, including partial archives.
pub(super) async fn create_private_file(path: &Path) -> std::io::Result<tokio::fs::File> {
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    options.open(path).await
}

pub(super) async fn prepare_backup_directory(dir: &Path) -> AppResult<()> {
    let mut builder = tokio::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    builder.mode(0o700);
    builder.create(dir).await?;
    let metadata = tokio::fs::symlink_metadata(dir).await?;
    if !metadata.is_dir() {
        return Err(AppError::ServiceUnavailable(format!(
            "Expected a real backup directory at {}",
            dir.display()
        )));
    }
    #[cfg(unix)]
    report_backup_permissions(dir, &metadata);
    Ok(())
}

#[cfg(unix)]
pub(super) fn report_backup_permissions(path: &Path, metadata: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt;
    let mode = metadata.permissions().mode() & 0o777;
    if mode & 0o077 == 0 {
        return false;
    }
    let recommended = if metadata.is_dir() { "0700" } else { "0600" };
    warn!(
        path = %path.display(), mode = %format_args!("{mode:04o}"), recommended,
        "Unsafe backup permissions allow group or other access to sensitive storage"
    );
    true
}

/// Staging and the rollback point live below backups/. Copying an ancestor
/// would recurse into the snapshot itself. Overlapping live trees also make
/// replacing one directory destructive to another.
pub(super) async fn check_backup_roots(config: &AppConfig, backups: &Path) -> AppResult<()> {
    let mut roots = vec![tokio::fs::canonicalize(backups).await?];
    for spec in &BACKUP_DIRECTORIES {
        let root = (spec.live_path)(config);
        let resolved = resolve_directory(&root).await?;
        if let Some(other) = roots
            .iter()
            .find(|other| resolved.starts_with(other) || other.starts_with(&resolved))
        {
            return Err(AppError::ValidationError(format!(
                "Backup directories overlap: {} and {}",
                resolved.display(),
                other.display()
            )));
        }
        roots.push(resolved);
    }
    Ok(())
}

// An unused config, artwork or subtitle tree need not exist yet. Resolve
// its nearest existing parent so that aliases do not hide nested paths.
async fn resolve_directory(path: &Path) -> AppResult<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_owned()
    } else {
        tokio::fs::canonicalize(".").await?.join(path)
    };
    let mut existing = absolute.as_path();
    let mut pending = Vec::new();
    while !directory_exists(existing).await? {
        let Some((parent, name)) = existing.parent().zip(existing.file_name()) else {
            return Err(AppError::ValidationError("Invalid backup directory".into()));
        };
        pending.push(name);
        existing = parent;
    }
    let mut resolved = tokio::fs::canonicalize(existing).await?;
    resolved.extend(pending.into_iter().rev());
    Ok(resolved)
}

pub(super) async fn validate_and_sync_staging(root: &Path) -> AppResult<()> {
    let mut dirs = Vec::new();
    let mut pending = vec![root.to_owned()];
    while let Some(directory) = pending.pop() {
        let mut entries = tokio::fs::read_dir(&directory).await?;
        while let Some(entry) = entries.next_entry().await? {
            let kind = entry.file_type().await?;
            if kind.is_symlink() {
                return Err(AppError::ValidationError(
                    "Backup archive contains symbolic links".into(),
                ));
            }
            if kind.is_dir() {
                pending.push(entry.path());
            } else if !kind.is_file() {
                return Err(AppError::ValidationError(
                    "Backup archive contains unsupported file types".into(),
                ));
            }
        }
        dirs.push(directory);
    }
    // Extraction has already synced every file on its original descriptor.
    dirs.reverse();
    RestoreDurability::default().sync_dirs(dirs).await
}

#[cfg(test)]
type SyncHook = Arc<dyn Fn(&Path) -> std::io::Result<()> + Send + Sync>;

/// Once a durability barrier fails, even a successful compensating rollback
/// cannot prove that the volume is healthy enough for automatic restart.
#[derive(Default)]
pub(super) struct RestoreDurability {
    failure: Option<String>,
    #[cfg(test)]
    before_sync: Option<SyncHook>,
}

impl RestoreDurability {
    #[cfg(test)]
    pub(super) fn with_sync_hook(
        check: impl Fn(&Path) -> std::io::Result<()> + Send + Sync + 'static,
    ) -> Self {
        Self {
            before_sync: Some(Arc::new(check)),
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(super) fn before_sync(&self) -> Option<SyncHook> {
        self.before_sync.clone()
    }

    pub(super) fn check(&self) -> AppResult<()> {
        if let Some(cause) = &self.failure {
            return Err(AppError::ServiceUnavailable(format!(
                "Restore synchronization failed ({cause}). Recovery marker retained for manual verification"
            )));
        }
        Ok(())
    }

    fn record_failure(&mut self, error: &AppError) {
        self.failure.get_or_insert_with(|| error.to_string());
    }

    async fn sync_file(&mut self, path: &Path, file: &tokio::fs::File) -> AppResult<()> {
        // Tokio dispatches sync_all to the blocking pool. Use the original
        // write handle so delayed writeback errors cannot be lost on reopen.
        #[cfg(test)]
        if let Some(check) = &self.before_sync {
            let result = check(path).map_err(AppError::from);
            result.inspect_err(|error| self.record_failure(error))?;
        }
        file.sync_all()
            .await
            .map_err(|error| {
                AppError::InternalError(format!("Cannot sync {}: {error}", path.display()))
            })
            .inspect_err(|error| self.record_failure(error))
    }

    /// Parents are supplied in publication order, deepest first. For a
    /// rename the destination must be durable before the source disappears.
    pub(super) async fn sync_dirs(&mut self, dirs: Vec<PathBuf>) -> AppResult<()> {
        #[cfg(test)]
        let before_sync = self.before_sync.clone();
        let result = tokio::task::spawn_blocking(move || -> AppResult<()> {
            for dir in dirs {
                #[cfg(test)]
                if let Some(check) = &before_sync {
                    check(&dir)?;
                }
                sync_directory(&dir).map_err(|error| {
                    AppError::InternalError(format!("Cannot sync {}: {error}", dir.display()))
                })?;
            }
            Ok(())
        })
        .await
        .map_err(|error| AppError::InternalError(format!("Directory sync failed: {error}")))
        .flatten();
        result.inspect_err(|error| self.record_failure(error))
    }
}

#[cfg(unix)]
// runtime-guard: allow-blocking(spawn_blocking-restore-durability)
pub(super) fn sync_directory(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(if path.as_os_str().is_empty() {
            Path::new(".")
        } else {
            path
        })?
        .sync_all()
}

#[cfg(not(unix))]
pub(super) fn sync_directory(_path: &Path) -> std::io::Result<()> {
    // std does not expose directory synchronization on this platform.
    Ok(())
}

pub(super) fn parent_dir(path: &Path) -> std::io::Result<PathBuf> {
    path.parent()
        .map(Path::to_owned)
        .ok_or_else(|| std::io::ErrorKind::InvalidInput.into())
}

/// Cross-device restore/rollback only. Preserve the full previous tree,
/// even if it is larger than the incoming archive.
pub(super) async fn copy_directory(
    source: &Path,
    destination: &Path,
    durability: &mut RestoreDurability,
) -> AppResult<()> {
    let mut pending = vec![(source.to_owned(), destination.to_owned())];
    let mut dirs = vec![parent_dir(destination)?];
    while let Some((from, to)) = pending.pop() {
        let mut entries = tokio::fs::read_dir(&from).await?;
        tokio::fs::create_dir_all(&to).await?;
        while let Some(entry) = entries.next_entry().await? {
            let destination = to.join(entry.file_name());
            let kind = entry.file_type().await?;
            if kind.is_dir() {
                pending.push((entry.path(), destination));
            } else if kind.is_file() {
                copy_regular(source, &entry.path(), &destination, durability).await?;
            } else {
                return Err(AppError::ValidationError(format!(
                    "Cannot snapshot unsupported file {}",
                    entry.path().display()
                )));
            }
        }
        dirs.push(to);
    }
    dirs.reverse();
    durability.sync_dirs(dirs).await
}

async fn copy_regular(
    source: &Path,
    path: &Path,
    destination: &Path,
    durability: &mut RestoreDurability,
) -> AppResult<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let relative = path
        .strip_prefix(source)
        .map_err(|_| AppError::ValidationError("Invalid backup source".into()))?
        .to_owned();
    let root = source.to_owned();
    let file = tokio::task::spawn_blocking(move || artwork::open_regular(&root, &relative))
        .await
        .map_err(|e| AppError::InternalError(format!("Cannot open backup source: {e}")))??;
    let file = tokio::fs::File::from_std(file);
    let meta = file.metadata().await?;
    if !meta.is_file() {
        return Err(AppError::ValidationError(
            "Expected a regular backup file".into(),
        ));
    }
    let mut output = create_private_file(destination).await?;
    let copied = tokio::io::copy(&mut file.take(meta.len().saturating_add(1)), &mut output).await?;
    output
        .flush()
        .await
        .map_err(AppError::from)
        .inspect_err(|error| durability.record_failure(error))?;
    if copied != meta.len() {
        return Err(AppError::ValidationError(
            "Backup source changed while copying".into(),
        ));
    }
    output.set_permissions(meta.permissions()).await?;
    durability.sync_file(destination, &output).await
}

pub(super) fn is_cross_device_or_busy(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::CrossesDevices | std::io::ErrorKind::ResourceBusy
    ) || matches!(error.raw_os_error(), Some(16 | 18))
}

pub(super) async fn clear_directory_contents(dir: &Path) -> std::io::Result<()> {
    let mut entries = tokio::fs::read_dir(dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        let kind = entry.file_type().await?;
        let path = entry.path();
        if kind.is_dir() {
            tokio::fs::remove_dir_all(&path).await?;
        } else {
            tokio::fs::remove_file(&path).await?;
        }
    }
    Ok(())
}

pub(super) async fn directory_exists(path: &Path) -> std::io::Result<bool> {
    match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) if metadata.is_dir() => Ok(true),
        Ok(_) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("Expected a directory at {}", path.display()),
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub(super) async fn install_directory(
    restored: &Path,
    live: &Path,
    durability: &mut RestoreDurability,
) -> AppResult<()> {
    if directory_exists(live).await? {
        clear_directory_contents(live).await?;
        return copy_directory(restored, live, durability).await;
    }
    // A fresh installation can create multiple live ancestors. Include the
    // first existing ancestor to persist its new child entry as well.
    let mut parent = parent_dir(live)?;
    let mut parents = vec![parent.clone()];
    while !parent.as_os_str().is_empty() && !tokio::fs::try_exists(&parent).await? {
        parent = parent_dir(&parent)?;
        parents.push(parent.clone());
    }
    tokio::fs::create_dir_all(&parents[0]).await?;
    match tokio::fs::rename(restored, live).await {
        Ok(()) => {
            // Extracted files and nested directories were synced in staging.
            parents.insert(0, live.to_owned());
            parents.push(parent_dir(restored)?);
        }
        Err(error) if is_cross_device_or_busy(&error) => {
            copy_directory(restored, live, durability).await?;
            parents.remove(0);
        }
        Err(error) => return Err(error.into()),
    }
    durability.sync_dirs(parents).await
}
