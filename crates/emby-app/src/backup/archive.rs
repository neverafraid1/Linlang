use super::*;

use std::collections::BTreeSet;

pub(super) async fn write_archive(
    config: &AppConfig,
    staging: &Path,
    paths: BackupImagePaths,
    file: tokio::fs::File,
    shutdown: Option<watch::Receiver<bool>>,
) -> AppResult<()> {
    let config = config.clone();
    let staging = staging.to_owned();
    let file = file.into_std().await;
    tokio::task::spawn_blocking(move || -> AppResult<()> {
        let manifest = manifest_bytes(&config, &paths)?;
        let mut selected = artwork::managed_files(
            &config.cache_dir,
            &config.data_dir.join("images"),
            &config.data_dir.join("subtitles"),
            paths,
        )?;
        let encoder = flate2::write::GzEncoder::new(file, flate2::Compression::default());
        let mut archive = BackupArchive::new(ArchiveWriter { encoder, shutdown });
        archive.manifest(&manifest)?;
        let dump = Path::new("database.dump");
        archive.file(dump, artwork::open_regular(&staging, dump)?, false)?;
        archive.directory(Path::new("data"))?;
        for spec in &BACKUP_DIRECTORIES {
            if spec.name != "cache" {
                archive.tree(spec, &(spec.live_path)(&config), &mut selected)?;
            }
        }
        archive.cache(&config.cache_dir, selected)?;
        archive.contents.finish()?;
        archive.tar.into_inner()?.encoder.finish()?.sync_all()?;
        Ok(())
    })
    .await
    .map_err(|e| AppError::InternalError(format!("Backup compression failed: {e}")))?
}

struct BackupArchive<W: std::io::Write> {
    tar: tar::Builder<W>,
    contents: ArchiveContents,
}

impl<W: std::io::Write> BackupArchive<W> {
    fn new(writer: W) -> Self {
        Self {
            tar: tar::Builder::new(writer),
            contents: ArchiveContents::default(),
        }
    }

    fn header(&mut self, path: &Path, regular: bool, size: u64) -> AppResult<tar::Header> {
        let name = path
            .to_str()
            .ok_or_else(|| AppError::ValidationError("Non-UTF-8 backup path".into()))?;
        self.contents.validate_path(name, regular, size)?;
        let mut header = tar::Header::new_gnu();
        header.set_size(size);
        header.set_mode(if regular { 0o600 } else { 0o700 });
        header.set_entry_type(if regular {
            tar::EntryType::Regular
        } else {
            tar::EntryType::Directory
        });
        Ok(header)
    }

    fn directory(&mut self, path: &Path) -> AppResult<()> {
        let mut header = self.header(path, false, 0)?;
        self.tar.append_data(&mut header, path, std::io::empty())?;
        Ok(())
    }

    fn manifest(&mut self, bytes: &[u8]) -> AppResult<()> {
        let path = Path::new("manifest.json");
        let mut header = self.header(path, true, bytes.len() as u64)?;
        self.tar.append_data(&mut header, path, bytes)?;
        Ok(())
    }

    // runtime-guard: allow-blocking(spawn_blocking-backup-file-stream)
    fn file(&mut self, path: &Path, file: std::fs::File, managed: bool) -> AppResult<()> {
        let meta = file.metadata()?;
        if !meta.is_file() || (managed && meta.len() == 0) {
            return Err(AppError::ValidationError(format!(
                "Invalid backup file {}",
                path.display()
            )));
        }
        let mut header = self.header(path, true, meta.len())?;
        let relative = path.strip_prefix("data").unwrap_or(path);
        let mut reader = artwork::SourceReader::new(file, meta.len(), relative)?;
        self.tar.append_data(&mut header, path, &mut reader)?;
        reader.finish()
    }

    // runtime-guard: allow-blocking(spawn_blocking-backup-traversal)
    fn tree(
        &mut self,
        spec: &BackupDirectorySpec,
        root: &Path,
        selected: &mut BTreeSet<PathBuf>,
    ) -> AppResult<()> {
        let target = Path::new("data").join(spec.name);
        match std::fs::symlink_metadata(root) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if !spec.preserve_if_missing {
                    self.directory(&target)?;
                }
                return Ok(());
            }
            Err(error) => return Err(error.into()),
            Ok(meta) if !meta.is_dir() => {
                return Err(AppError::ValidationError("Invalid backup directory".into()));
            }
            Ok(_) => {}
        }
        self.directory(&target)?;
        let mut pending = vec![PathBuf::new()];
        while let Some(parent) = pending.pop() {
            for entry in source_directory(root, &parent)? {
                let entry = entry?;
                let relative = parent.join(entry.file_name());
                let name = target.join(&relative);
                let kind = entry.file_type()?;
                if kind.is_dir() {
                    self.directory(&name)?;
                    pending.push(relative);
                } else if kind.is_file() {
                    let managed = selected.remove(&Path::new(spec.name).join(&relative));
                    self.file(&name, artwork::open_regular(root, &relative)?, managed)?;
                } else {
                    return Err(AppError::ValidationError(format!(
                        "Unsupported backup entry {}",
                        name.display()
                    )));
                }
            }
        }
        Ok(())
    }

    // All referenced legacy images and subtitles must have been consumed by
    // tree(). Only explicitly selected cache paths may remain.
    fn cache(&mut self, root: &Path, selected: BTreeSet<PathBuf>) -> AppResult<()> {
        let target = Path::new("data/cache");
        self.directory(target)?;
        let mut previous = PathBuf::new();
        for name in selected {
            let relative = name.strip_prefix("cache").map_err(|_| {
                AppError::ValidationError(format!(
                    "Missing managed image or subtitle {}",
                    name.display()
                ))
            })?;
            let mut parent = PathBuf::new();
            if let Some(dir) = relative.parent() {
                for part in dir {
                    parent.push(part);
                    if !previous.starts_with(&parent) {
                        self.directory(&target.join(&parent))?;
                    }
                }
            }
            previous = parent;
            self.file(
                &target.join(relative),
                artwork::open_regular(root, relative)?,
                true,
            )?;
        }
        Ok(())
    }
}

// Keep traversal on the no-follow directory descriptor on Linux. File
// contents are always opened independently beneath the source root.
// runtime-guard: allow-blocking(spawn_blocking-backup-traversal)
fn source_directory(root: &Path, relative: &Path) -> AppResult<std::fs::ReadDir> {
    #[cfg(target_os = "linux")]
    let directory = artwork::open_regular(root, relative)?;
    #[cfg(target_os = "linux")]
    let path = {
        use std::os::fd::AsRawFd;
        if !directory.metadata()?.is_dir() {
            return Err(AppError::ValidationError(
                "Backup directory changed during traversal".into(),
            ));
        }
        PathBuf::from(format!("/proc/self/fd/{}", directory.as_raw_fd()))
    };
    #[cfg(not(target_os = "linux"))]
    let path = {
        let mut path = root.to_owned();
        for part in relative {
            path.push(part);
            if !std::fs::symlink_metadata(&path)?.is_dir() {
                return Err(AppError::ValidationError(
                    "Backup directory changed during traversal".into(),
                ));
            }
        }
        path
    };
    Ok(std::fs::read_dir(path)?)
}

struct ArchiveWriter<W: std::io::Write> {
    encoder: W,
    shutdown: Option<watch::Receiver<bool>>,
}

impl<W: std::io::Write> std::io::Write for ArchiveWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.shutdown.as_ref().is_some_and(|rx| *rx.borrow()) {
            return Err(std::io::Error::other("Backup stopped for server shutdown"));
        }
        self.encoder.write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.encoder.flush()
    }
}

#[cfg(test)]
#[test]
fn compression_stops_before_writing_more_input_on_shutdown() -> std::io::Result<()> {
    use std::io::Write;
    let (stop, signal) = watch::channel(false);
    let mut writer = ArchiveWriter {
        encoder: Vec::new(),
        shutdown: Some(signal),
    };
    writer.write_all(b"first")?;
    assert!(stop.send(true).is_ok());
    assert!(writer.write_all(b"second").is_err());
    assert_eq!(writer.encoder, b"first");
    Ok(())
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
    let metadata = file.metadata().await?;
    if !metadata.is_file() {
        return Err(not_found());
    }
    #[cfg(unix)]
    report_backup_permissions(path, &metadata);
    Ok(file)
}

#[cfg(test)]
pub(super) async fn inspect_archive(path: &Path) -> AppResult<()> {
    inspect_archive_until(path, None).await
}

pub(super) async fn inspect_archive_until(
    path: &Path,
    shutdown: Option<watch::Receiver<bool>>,
) -> AppResult<()> {
    let file = open_archive_file(path).await?.into_std().await;
    tokio::task::spawn_blocking(move || process_archive(file, None, shutdown))
        .await
        .map_err(|error| {
            AppError::InternalError(format!("Backup archive inspection stopped: {error}"))
        })?
        .map(|_| ())
}

#[cfg(test)]
pub(super) async fn extract_archive(
    archive: tokio::fs::File,
    target: &Path,
) -> AppResult<BackupManifest> {
    extract_archive_until(archive, target, None).await
}

/// Restore validates while extracting into a private staging directory. No
/// second decompression or second path lookup is needed before maintenance.
pub(super) async fn extract_archive_until(
    archive: tokio::fs::File,
    target: &Path,
    shutdown: Option<watch::Receiver<bool>>,
) -> AppResult<BackupManifest> {
    let file = archive.into_std().await;
    let target = target.to_owned();
    tokio::task::spawn_blocking(move || process_archive(file, Some(&target), shutdown))
        .await
        .map_err(|error| {
            AppError::InternalError(format!("Backup archive extraction stopped: {error}"))
        })?
}

// Cooperate between OS reads. Never drop a blocking extraction while it owns
// the staging tree, including during a single very large physical entry.
struct ArchiveInput<R> {
    inner: R,
    shutdown: Option<watch::Receiver<bool>>,
}

impl<R: std::io::Read> std::io::Read for ArchiveInput<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.shutdown.as_ref().is_some_and(|stop| *stop.borrow()) {
            return Err(std::io::Error::other("Backup stopped for server shutdown"));
        }
        self.inner.read(buf)
    }
}

/// Inspect (and optionally extract) structured tar headers rather than parsing
/// `tar --verbose` output. That output cannot safely distinguish spaces in a
/// file name from owner and timestamp columns. Bounds protect the persistent
/// volume from compressed bombs before the archive is extracted.
// runtime-guard: allow-blocking(spawn_blocking-archive-validation-and-extraction)
fn process_archive(
    file: std::fs::File,
    extract_to: Option<&Path>,
    shutdown: Option<watch::Receiver<bool>>,
) -> AppResult<BackupManifest> {
    use std::io::Read;
    let decoder = MultiGzDecoder::new(file);
    let mut archive = tar::Archive::new(ArchiveInput {
        inner: decoder,
        shutdown,
    });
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
        if entry_type.is_dir() && size != 0 {
            return Err(AppError::ValidationError(
                "Backup directory has a nonzero size".into(),
            ));
        }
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
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut out = options.open(&dest).map_err(|error| {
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
        out.sync_all()?;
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
        if value.contains('\\')
            || value.split('/').any(|part| part == ".")
            || path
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

#[cfg(test)]
#[test]
fn streaming_rejects_size_changes_and_over_budget_entries() -> AppResult<()> {
    use std::io::{Seek, Write};
    let mut file = tempfile::tempfile()?;
    file.write_all(b"source")?;
    let size = file.metadata()?.len();
    for length in [size - 1, size + 1] {
        file.set_len(length)?;
        file.rewind()?;
        let mut source = artwork::SourceReader::new(file.try_clone()?, size, Path::new("file"))?;
        std::io::copy(&mut source, &mut std::io::sink())?;
        assert!(source.finish().is_err());
    }
    let mut archive = BackupArchive::new(Vec::new());
    archive.contents.limits.uncompressed_bytes = MAX_UNCOMPRESSED_BACKUP_BYTES - 1;
    assert!(
        archive
            .file(Path::new("data/config/file"), file, false)
            .is_err()
    );
    assert!(archive.tar.get_ref().is_empty());
    archive.contents.limits.entries = MAX_ARCHIVE_ENTRIES;
    assert!(archive.directory(Path::new("data/config")).is_err());
    Ok(())
}
