use super::*;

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

pub(super) async fn ensure_no_symlinks(root: &Path) -> AppResult<()> {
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
    }
    Ok(())
}

/// Recovery copies preserve the previous tree even if it is larger than the
/// incoming archive. Online backups select cache files by DB ownership in artwork.
pub(super) async fn copy_directory(
    source: &Path,
    destination: &Path,
    mut limits: Option<&mut ArchiveLimits>,
) -> AppResult<()> {
    let mut pending = vec![(source.to_owned(), destination.to_owned())];
    while let Some((from, to)) = pending.pop() {
        let mut entries = tokio::fs::read_dir(&from).await?;
        if let Some(budget) = limits.as_deref_mut() {
            budget.record_entry(0)?;
        }
        tokio::fs::create_dir_all(&to).await?;
        while let Some(entry) = entries.next_entry().await? {
            let destination = to.join(entry.file_name());
            let kind = entry.file_type().await?;
            if kind.is_dir() {
                pending.push((entry.path(), destination));
            } else if kind.is_file() {
                if let Some(budget) = limits.as_deref_mut() {
                    budget.record_entry(entry.metadata().await?.len())?;
                }
                tokio::fs::copy(entry.path(), destination).await?;
            } else {
                return Err(AppError::ValidationError(format!(
                    "Cannot snapshot unsupported file {}",
                    entry.path().display()
                )));
            }
        }
    }
    Ok(())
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

pub(super) async fn install_directory(restored: &Path, live: &Path) -> AppResult<()> {
    if directory_exists(live).await? {
        clear_directory_contents(live).await?;
        return copy_directory(restored, live, None).await;
    }
    if let Some(parent) = live.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    match tokio::fs::rename(restored, live).await {
        Ok(()) => Ok(()),
        Err(error) if is_cross_device_or_busy(&error) => copy_directory(restored, live, None).await,
        Err(error) => Err(error.into()),
    }
}
