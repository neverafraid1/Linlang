use super::*;

pub(super) async fn run_tar_create(staging: &Path, archive: &Path) -> AppResult<()> {
    run_command(
        Command::new("tar")
            .arg("--create")
            .arg("--gzip")
            .arg("--file")
            .arg(archive)
            .arg("--directory")
            .arg(staging)
            .arg("manifest.json")
            .arg("database.dump")
            .arg("data"),
        "tar",
    )
    .await
}

pub(super) async fn open_archive_file(path: &Path) -> AppResult<tokio::fs::File> {
    fn not_found() -> AppError {
        AppError::NotFound("Backup not found".into())
    }
    let map_error = |err: std::io::Error| match err.kind() {
        std::io::ErrorKind::NotFound => not_found(),
        _ => AppError::IoError(err),
    };
    if !tokio::fs::symlink_metadata(path)
        .await
        .map_err(map_error)?
        .is_file()
    {
        return Err(not_found());
    }
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    let file = options.open(path).await.map_err(map_error)?;
    if !file.metadata().await?.is_file() {
        return Err(not_found());
    }
    Ok(file)
}

pub(super) async fn inspect_archive(path: &Path) -> AppResult<()> {
    let file = open_archive_file(path).await?.into_std().await;
    tokio::task::spawn_blocking(move || process_archive(file, None))
        .await
        .map_err(|error| {
            AppError::InternalError(format!("Backup archive inspection stopped: {error}"))
        })?
        .map(|_| ())
}

/// Restore validates while extracting into a private staging directory. No
/// second decompression or second path lookup is needed before maintenance.
pub(super) async fn extract_archive(
    archive: tokio::fs::File,
    target: &Path,
) -> AppResult<BackupManifest> {
    let file = archive.into_std().await;
    let target = target.to_owned();
    tokio::task::spawn_blocking(move || process_archive(file, Some(&target)))
        .await
        .map_err(|error| {
            AppError::InternalError(format!("Backup archive extraction stopped: {error}"))
        })?
}

/// Inspect (and optionally extract) structured tar headers rather than parsing
/// `tar --verbose` output. That output cannot safely distinguish spaces in a
/// file name from owner and timestamp columns. Bounds protect the persistent
/// volume from compressed bombs before the archive is extracted.
// runtime-guard: allow-blocking(spawn_blocking-archive-validation-and-extraction)
fn process_archive(file: std::fs::File, extract_to: Option<&Path>) -> AppResult<BackupManifest> {
    use std::io::Read;
    let decoder = MultiGzDecoder::new(file);
    let mut archive = tar::Archive::new(decoder);
    let mut contents = ArchiveContents::default();
    let mut parsed_manifest = None;
    // Inspection has no staging filesystem to reject duplicate files or a
    // file in place of an ancestor directory. Keep only normalized paths.
    let mut inspected = Vec::new();
    let entries = archive.entries().map_err(|error| {
        AppError::ValidationError(format!("Backup is not a readable tar.gz archive: {error}"))
    })?;
    for entry in entries {
        let entry = entry.map_err(|error| {
            AppError::ValidationError(format!("Backup archive entry is invalid: {error}"))
        })?;
        let entry_type = entry.header().entry_type();
        if !(entry_type.is_file() || entry_type.is_dir()) {
            return Err(AppError::ValidationError(
                "Backup archives may contain only regular files and directories".into(),
            ));
        }
        let path = entry.path().map_err(|error| {
            AppError::ValidationError(format!("Backup archive path is invalid: {error}"))
        })?;
        let path_str = path.to_str().ok_or_else(|| {
            AppError::ValidationError("Backup archive contains non-UTF-8 file names".into())
        })?;
        let size = entry.size();
        contents.validate_path(path_str, entry_type.is_file(), size)?;
        if path_str == "manifest.json" {
            let manifest: BackupManifest = serde_json::from_reader(entry.take(size + 1))
                .map_err(|_| AppError::ValidationError("Backup manifest is invalid".into()))?;
            if manifest.format != BACKUP_FORMAT || manifest.version != BACKUP_VERSION {
                return Err(AppError::ValidationError(
                    "Backup format or version is unsupported".into(),
                ));
            }
            parsed_manifest = Some(manifest);
            continue;
        }

        let Some(target) = extract_to else {
            inspected.push((path.into_owned(), entry_type.is_file()));
            continue;
        };
        let dest = target.join(path_str);
        if entry_type.is_dir() {
            std::fs::create_dir_all(&dest)?;
            continue;
        }
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent)?;
        }
        // Only write the bytes already charged against the archive limit.
        let mut out = std::fs::File::create_new(&dest).map_err(|error| {
            if error.kind() == std::io::ErrorKind::AlreadyExists {
                AppError::ValidationError("Backup archive contains a duplicate path".into())
            } else {
                AppError::IoError(error)
            }
        })?;
        if std::io::copy(&mut entry.take(size + 1), &mut out)? != size {
            return Err(AppError::ValidationError(
                "Backup entry size does not match its header".into(),
            ));
        }
    }
    contents.finish()?;
    // Path ordering puts each subtree immediately after its parent.
    inspected.sort_unstable();
    for pair in inspected.windows(2) {
        let (first, file) = &pair[0];
        let (next, next_file) = &pair[1];
        if (*file && next.starts_with(first)) || (*next_file && next == first) {
            return Err(AppError::ValidationError(
                "Backup archive contains conflicting paths".into(),
            ));
        }
    }
    ensure_no_trailing_archive_data(archive.into_inner())?;
    parsed_manifest.ok_or_else(|| AppError::ValidationError("Missing backup manifest".into()))
}

#[derive(Default)]
pub(super) struct ArchiveLimits {
    pub(super) entries: usize,
    pub(super) uncompressed_bytes: u64,
}

impl ArchiveLimits {
    pub(super) fn record_entry(&mut self, size: u64) -> AppResult<()> {
        if self.entries >= MAX_ARCHIVE_ENTRIES {
            return Err(AppError::ValidationError(
                "Backup archive contains too many entries".into(),
            ));
        }
        if size > MAX_UNCOMPRESSED_BACKUP_BYTES - self.uncompressed_bytes {
            return Err(AppError::ValidationError(
                "Backup archive uncompressed size exceeds the 1 TiB limit".into(),
            ));
        }
        self.entries += 1;
        self.uncompressed_bytes += size;
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct ArchiveContents {
    pub(super) manifest: bool,
    pub(super) database: bool,
    pub(super) limits: ArchiveLimits,
}

impl ArchiveContents {
    pub(super) fn validate_path(&mut self, path: &str, is_file: bool, size: u64) -> AppResult<()> {
        self.limits.record_entry(size)?;
        match (path, is_file) {
            ("manifest.json", true) if size > MAX_MANIFEST_BYTES => {
                return Err(AppError::ValidationError(
                    "Backup manifest exceeds the 64 KiB limit".into(),
                ));
            }
            ("manifest.json", true) if !self.manifest => self.manifest = true,
            ("database.dump", true) if !self.database && size > 0 => self.database = true,
            ("manifest.json" | "database.dump", _) => {
                return Err(AppError::ValidationError(format!(
                    "Duplicate or invalid backup entry {path}"
                )));
            }
            _ => Self::validate_persistent_path(path, is_file)?,
        }
        Ok(())
    }

    pub(super) fn validate_persistent_path(value: &str, is_file: bool) -> AppResult<()> {
        let path = Path::new(value);
        if path
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
        {
            return Err(AppError::ValidationError(
                "Backup archive contains an unsafe path".into(),
            ));
        }
        let relative = path.strip_prefix("data").map_err(|_| {
            AppError::ValidationError("Backup archive contains an unsupported path".into())
        })?;
        if is_file && relative.components().count() <= 1 {
            return Err(AppError::ValidationError(format!(
                "Persistent path {value} must be a directory"
            )));
        }
        let Some(directory) = relative.iter().next() else {
            return Ok(()); // The data/ directory itself.
        };
        if !BACKUP_DIRECTORIES.iter().any(|spec| directory == spec.name) {
            return Err(AppError::ValidationError(
                "Backup archive contains an unsupported persistent directory".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn finish(&self) -> AppResult<()> {
        if !self.manifest || !self.database {
            return Err(AppError::ValidationError(
                "Backup archive is missing manifest.json or database.dump".into(),
            ));
        }
        Ok(())
    }
}

/// After `tar::Archive::entries()` stops at the first tar EOF zero-block pair,
/// drain the remaining decompressed gzip stream (across any concatenated gzip
/// members) and reject non-zero trailing payload or stream errors so smuggled
/// second-member tar archives are always caught.
pub(super) fn ensure_no_trailing_archive_data<R: std::io::Read>(mut reader: R) -> AppResult<()> {
    let mut buf = [0u8; 8192];
    let mut trailing_zero_bytes = 0_u64;
    loop {
        let n = reader.read(&mut buf).map_err(|error| {
            AppError::ValidationError(format!("Backup archive has corrupt trailing data: {error}"))
        })?;
        if n == 0 {
            return Ok(());
        }
        if buf[..n].iter().any(|&b| b != 0) {
            return Err(AppError::ValidationError(
                "Backup archive contains unexpected trailing data after tar EOF".into(),
            ));
        }
        trailing_zero_bytes = trailing_zero_bytes.saturating_add(n as u64);
        if trailing_zero_bytes > 1024 * 1024 {
            return Err(AppError::ValidationError(
                "Backup archive contains excessive trailing padding".into(),
            ));
        }
    }
}
