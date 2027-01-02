use super::*;
use std::io::Write;

fn sync_parent(path: &Path) -> std::io::Result<()> {
    sync_directory(path.parent().ok_or(std::io::ErrorKind::InvalidInput)?)
}

fn restore_marker(config: &AppConfig) -> PathBuf {
    config
        .data_dir
        .join(BACKUP_DIR_NAME)
        .join(".restore-in-progress")
}

/// Never migrate or serve a possibly half-installed database after a forced
/// stop. The marker names the recovery point for manual reconciliation.
pub async fn check_interrupted_restore(config: &AppConfig) -> AppResult<()> {
    let path = restore_marker(config);
    match tokio::fs::symlink_metadata(&path).await {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
        Ok(_) => Err(AppError::ServiceUnavailable(format!(
            "Unfinished restore. Verify database and files against the recovery point named in {} before removing the marker",
            path.display()
        ))),
    }
}

/// A dropped window releases shutdown, but only a successful install or
/// complete rollback may remove the persistent startup interlock.
pub(super) struct RestoreWindow {
    _active: watch::Receiver<()>,
    marker: PathBuf,
    recovery_root: PathBuf,
}

impl RestoreWindow {
    pub(super) async fn finish(self, point: &RestorePoint) -> AppResult<()> {
        point.durability.check()?;
        #[cfg(test)]
        let before_sync = point.durability.before_sync();
        tokio::task::spawn_blocking(move || {
            let _window = self._active;
            retire_marker(
                &self.marker,
                &self.recovery_root,
                #[cfg(test)]
                before_sync.as_deref(),
            )
        })
        .await
        .map_err(|e| AppError::InternalError(format!("Restore marker removal failed: {e}")))??;
        Ok(())
    }
}

#[cfg(test)]
type BeforeSyncHook<'a> = &'a (dyn Fn(&Path) -> std::io::Result<()> + Send + Sync);

// Keep the original inode in the retained recovery point. If either parent
// sync fails, republish it without allocating a new file on a failing volume.
// runtime-guard: allow-blocking(spawn_blocking-restore-durability)
fn retire_marker(
    marker: &Path,
    root: &Path,
    #[cfg(test)] before_sync: Option<BeforeSyncHook<'_>>,
) -> std::io::Result<()> {
    let retired = root.join(".restore-marker");
    std::fs::rename(marker, &retired)?;
    let sync_result = sync_directory(root).and_then(|()| {
        #[cfg(test)]
        if let Some(check) = before_sync {
            check(marker)?;
        }
        sync_parent(marker)
    });
    if let Err(error) = sync_result {
        std::fs::rename(&retired, marker)
            .and_then(|()| sync_parent(marker))
            .map_err(|recovery| {
                std::io::Error::other(format!(
                    "Marker sync failed ({error}), cannot confirm republication: {recovery}"
                ))
            })?;
        return Err(error);
    }
    Ok(())
}

impl RestorePoint {
    pub(super) async fn begin_restore(&self, state: &BackupContext) -> AppResult<RestoreWindow> {
        // Register first so shutdown either sees our receiver or wins the
        // final check before any mutation of the live database.
        let active = state.jobs.backup_owners.restore.subscribe();
        state.check_shutdown()?;
        let marker = restore_marker(&state.config);
        // Publish only a complete recovery path. An interrupted write (e.g.
        // ENOSPC after the rollback dump) must leave startup unblocked.
        let root = self.root.clone();
        #[cfg(test)]
        let before_sync = self.durability.before_sync();
        tokio::task::spawn_blocking(move || -> AppResult<RestoreWindow> {
            sync_directory(&root)?;
            sync_parent(&root)?;
            let mut file = tempfile::NamedTempFile::new_in(&root)?;
            file.write_all(root.as_os_str().as_encoded_bytes())?;
            file.as_file().sync_all()?;
            file.persist_noclobber(&marker)
                .map_err(|error| error.error)?;
            #[cfg(test)]
            if let Some(check) = &before_sync {
                check(&marker)?;
            }
            sync_parent(&marker)?;
            Ok(RestoreWindow {
                _active: active,
                marker,
                recovery_root: root,
            })
        })
        .await
        .map_err(|error| {
            AppError::InternalError(format!("Restore marker publication failed: {error}"))
        })?
    }

    pub(super) async fn create(backups: &Path) -> AppResult<Self> {
        let root = backups.join(format!(".pre-restore-{}", Uuid::new_v4()));
        create_private_dir(&root).await?;
        Ok(Self {
            root,
            directories: Vec::new(),
            durability: RestoreDurability::default(),
        })
    }

    pub(super) fn database(&self) -> PathBuf {
        self.root.join("database-before-restore.dump")
    }

    pub(super) async fn snapshot_directory(&mut self, live: &Path, name: &str) -> AppResult<()> {
        let mut replacement = ReplacedDirectory {
            live: live.to_owned(),
            previous: None,
        };
        if directory_exists(live).await? {
            let previous = self.root.join(name);
            replacement.previous = Some(previous.clone());
            match tokio::fs::rename(live, &previous).await {
                Ok(()) => {
                    // The move changed live state. Register it even if fsync fails.
                    self.directories.push(replacement);
                    return self
                        .durability
                        .sync_dirs(vec![previous, self.root.clone(), parent_dir(live)?])
                        .await;
                }
                Err(error) if is_cross_device_or_busy(&error) => {
                    // Do not register an incomplete copy or allow clearing a
                    // mounted live tree until its entire copy is durable.
                    copy_directory(live, &previous, &mut self.durability).await?;
                }
                Err(error) => return Err(error.into()),
            }
        }
        self.directories.push(replacement);
        Ok(())
    }

    pub(super) async fn replace_directories(
        &mut self,
        config: &AppConfig,
        restored_data: &Path,
    ) -> AppResult<()> {
        for spec in &BACKUP_DIRECTORIES {
            let restored = restored_data.join(spec.name);
            if !directory_exists(&restored).await? {
                tokio::fs::create_dir_all(&restored).await?;
            }
            let live = (spec.live_path)(config);
            self.snapshot_directory(&live, spec.name)
                .await
                .map_err(|error| {
                    AppError::InternalError(format!("Cannot snapshot {}: {error}", live.display()))
                })?;
            install_directory(&restored, &live, &mut self.durability)
                .await
                .map_err(|error| {
                    AppError::InternalError(format!("Cannot install {}: {error}", live.display()))
                })?;
        }
        Ok(())
    }

    pub(super) async fn rollback_directories(&mut self) -> AppResult<()> {
        let mut failures = Vec::new();
        for directory in self.directories.iter().rev() {
            if let Err(error) = directory.rollback(&mut self.durability).await {
                warn!(path = %directory.live.display(), %error, "Cannot roll back persistent directory");
                failures.push(format!("{}: {error}", directory.live.display()));
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(AppError::InternalError(failures.join(", ")))
        }
    }

    pub(super) fn check_rollback(
        &self,
        original: &AppError,
        files: AppResult<()>,
        database: AppResult<()>,
    ) -> AppResult<()> {
        let mut failures = Vec::new();
        if let Err(error) = files {
            failures.push(format!("file rollback failed ({error})"));
        }
        if let Err(error) = database {
            failures.push(format!("database rollback failed ({error})"));
        }
        if failures.is_empty() {
            return Ok(());
        }
        let message = format!(
            "Restore failed ({original}). {}. Automatic restart disabled. Recovery files retained at {}",
            failures.join(", "),
            self.root.display()
        );
        tracing::error!("{message}");
        Err(AppError::InternalError(message))
    }
}

impl ReplacedDirectory {
    pub(super) async fn rollback(&self, durability: &mut RestoreDurability) -> AppResult<()> {
        let exists = directory_exists(&self.live).await?;
        let Some(previous) = &self.previous else {
            if exists {
                tokio::fs::remove_dir_all(&self.live).await?;
                durability.sync_dirs(vec![parent_dir(&self.live)?]).await?;
            }
            return Ok(());
        };
        // Never consume the recovery copy. Database rollback may still fail.
        let _ = tokio::fs::read_dir(previous).await?;
        if exists {
            clear_directory_contents(&self.live).await?;
        }
        copy_directory(previous, &self.live, durability).await
    }
}
