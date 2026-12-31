//! Keep the v1 archive layout. Only the database owns the list of required
//! cache files. Original media-side artwork stays at its external location.
use super::*;
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, io::Read};

pub(super) async fn verify(
    config: &AppConfig,
    data: &Path,
    paths: BackupImagePaths,
) -> AppResult<()> {
    let cache = config.cache_dir.clone();
    let legacy = config.data_dir.join("images");
    let subtitles = config.data_dir.join("subtitles");
    let data = data.to_owned();
    tokio::task::spawn_blocking(move || {
        let selected = managed_files(&cache, &legacy, &subtitles, paths)?;
        for relative in selected {
            let file = open_regular(&data, &relative)?;
            // runtime-guard: allow-blocking(spawn_blocking-managed-artwork)
            let meta = file.metadata()?;
            if !meta.is_file() || meta.len() == 0 {
                return Err(invalid_image(&relative));
            }
            if relative.starts_with("cache/images/blobs") {
                let mut reader = SourceReader::new(file, meta.len(), &relative)?;
                std::io::copy(&mut reader, &mut std::io::sink())?;
                reader.finish()?;
            }
        }
        Ok(())
    })
    .await
    .map_err(|error| AppError::InternalError(format!("Backup image check stopped: {error}")))?
}

pub(super) fn managed_files(
    cache: &Path,
    legacy: &Path,
    subtitles: &Path,
    paths: BackupImagePaths,
) -> AppResult<BTreeSet<PathBuf>> {
    let mut files = BTreeSet::new();
    for path in paths.originals {
        let path = Path::new(&path);
        if let Ok(relative) = path.strip_prefix(cache) {
            let relative = checked_path(relative)?;
            if relative.starts_with("images/rendered")
                || !(relative.starts_with("images")
                    || relative.starts_with("emby-import-images")
                    || relative.components().count() == 1)
            {
                return Err(AppError::ValidationError(format!(
                    "Unsupported original image path {}",
                    path.display()
                )));
            }
            files.insert(Path::new("cache").join(relative));
        } else if let Ok(relative) = path.strip_prefix(legacy) {
            files.insert(Path::new("images").join(checked_path(relative)?));
        } else if is_managed_blob(path) {
            // Old v1 manifests did not record the cache root. A recognizable
            // blob outside it cannot be treated as an external media sidecar.
            return Err(AppError::ValidationError(format!(
                "Managed image {} is outside the configured cache root {}",
                path.display(),
                cache.display()
            )));
        }
    }
    for (id, path) in paths.chapters {
        let root = Path::new("chapters").join(id.to_string());
        let relative = Path::new(&path)
            .strip_prefix(cache)
            .ok()
            .filter(|p| p.parent() == Some(root.as_path()))
            .ok_or_else(|| {
                AppError::ValidationError(format!("Invalid chapter image path for version {id}"))
            })?;
        files.insert(Path::new("cache").join(checked_path(relative)?));
    }
    for entry in paths.managed_subtitles {
        let id = entry.version_id;
        let expected_dir = PathBuf::from(id.to_string());
        if entry.managed {
            let raw_path = entry.path.as_deref().ok_or_else(|| {
                AppError::ValidationError(format!(
                    "Managed subtitle stream for version {id} is missing a valid path"
                ))
            })?;
            let relative = Path::new(raw_path)
                .strip_prefix(subtitles)
                .ok()
                .filter(|p| p.parent() == Some(expected_dir.as_path()))
                .ok_or_else(|| {
                    AppError::ValidationError(format!(
                        "Managed subtitle path for version {id} is outside the configured subtitle root {}",
                        subtitles.display()
                    ))
                })?;
            files.insert(Path::new("subtitles").join(checked_path(relative)?));
            continue;
        }
        let Some(raw_path) = entry.path.as_deref() else {
            continue;
        };
        let path = Path::new(raw_path);
        if let Ok(relative) = path.strip_prefix(subtitles) {
            let relative = checked_path(relative)?;
            if relative.parent() != Some(expected_dir.as_path()) {
                return Err(AppError::ValidationError(format!(
                    "Managed subtitle path for version {id} is outside its version directory in {}",
                    subtitles.display()
                )));
            }
            files.insert(Path::new("subtitles").join(relative));
        } else if is_legacy_managed_subtitle_path(path, id) {
            // Legacy untagged managed subtitles stored under another data_dir
            // cannot be silently treated as external media sidecars.
            return Err(AppError::ValidationError(format!(
                "Managed subtitle {} for version {id} is outside the configured subtitle root {}",
                path.display(),
                subtitles.display()
            )));
        }
    }
    Ok(files)
}

fn is_legacy_managed_subtitle_path(path: &Path, version_id: i64) -> bool {
    let expected_parent = Path::new("subtitles").join(version_id.to_string());
    path.file_name().is_some()
        && path
            .parent()
            .is_some_and(|dir| dir.ends_with(&expected_parent))
}

fn is_managed_blob(path: &Path) -> bool {
    let Some(hash) = path.file_stem().and_then(|s| s.to_str()) else {
        return false;
    };
    hash.len() == 64
        && hash.bytes().all(|b| b.is_ascii_hexdigit())
        && path.extension().is_some_and(|ext| !ext.is_empty())
        && path
            .parent()
            .is_some_and(|dir| dir.ends_with(Path::new("images/blobs").join(&hash[..2])))
}

fn checked_path(path: &Path) -> AppResult<&Path> {
    if path.as_os_str().is_empty()
        || path
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err(AppError::ValidationError(
            "Unsafe managed image path".into(),
        ));
    }
    Ok(path)
}

// Walk beneath the configured root by directory descriptor. A concurrent
// replacement of a parent with a symlink must never redirect a backup read.
#[cfg(unix)]
// runtime-guard: allow-blocking(spawn_blocking-managed-artwork)
pub(super) fn open_regular(root: &Path, relative: &Path) -> AppResult<std::fs::File> {
    use std::os::{
        fd::{AsRawFd, FromRawFd},
        unix::{ffi::OsStrExt, fs::OpenOptionsExt},
    };
    if !relative.as_os_str().is_empty() {
        checked_path(relative)?;
    }
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(root)?;
    for part in relative {
        let name = std::ffi::CString::new(part.as_bytes())
            .map_err(|_| AppError::ValidationError("Invalid image filename".into()))?;
        // SAFETY: file remains open and name is a live NUL-terminated string.
        // O_CREAT is absent, so openat takes no mode argument.
        let fd = unsafe {
            libc::openat(
                file.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK,
            )
        };
        if fd < 0 {
            let error = std::io::Error::last_os_error();
            return Err(AppError::ValidationError(format!(
                "Cannot open managed image {}: {error}",
                relative.display()
            )));
        }
        // SAFETY: openat returned a fresh descriptor owned by this function.
        file = unsafe { std::fs::File::from_raw_fd(fd) };
    }
    Ok(file)
}

#[cfg(not(unix))]
// runtime-guard: allow-blocking(spawn_blocking-managed-artwork)
pub(super) fn open_regular(root: &Path, relative: &Path) -> AppResult<std::fs::File> {
    checked_path(relative)?;
    if !std::fs::symlink_metadata(root)?.is_dir() {
        return Err(AppError::ValidationError("Invalid backup directory".into()));
    }
    let mut path = root.to_owned();
    for part in relative {
        path.push(part);
        if std::fs::symlink_metadata(&path)?.is_symlink() {
            return Err(AppError::ValidationError(
                "Symbolic link in managed image path".into(),
            ));
        }
    }
    Ok(std::fs::File::open(path)?)
}

fn invalid_image(relative: &Path) -> AppError {
    AppError::ValidationError(format!("Invalid managed image {}", relative.display()))
}

/// tar::Builder copies until EOF, irrespective of the declared header size.
/// Limit the stream and verify both EOF and descriptor length after append.
pub(super) struct SourceReader<'a> {
    // runtime-guard: allow-blocking(spawn_blocking-backup-file-stream)
    file: std::io::Take<std::fs::File>,
    size: u64,
    checksum: Option<(&'a str, Sha256)>,
}

impl<'a> SourceReader<'a> {
    // runtime-guard: allow-blocking(spawn_blocking-backup-file-stream)
    pub(super) fn new(file: std::fs::File, size: u64, relative: &'a Path) -> AppResult<Self> {
        let checksum = if relative.starts_with("cache/images/blobs") {
            let expected = relative
                .file_stem()
                .and_then(|v| v.to_str())
                .ok_or_else(|| invalid_image(relative))?;
            Some((expected, Sha256::new()))
        } else {
            None
        };
        Ok(Self {
            file: file.take(size),
            size,
            checksum,
        })
    }

    // runtime-guard: allow-blocking(spawn_blocking-backup-file-stream)
    pub(super) fn finish(self) -> AppResult<()> {
        let remaining = self.file.limit();
        let mut file = self.file.into_inner();
        if remaining != 0 || file.read(&mut [0])? != 0 || file.metadata()?.len() != self.size {
            return Err(AppError::ValidationError(
                "Backup source changed while archiving".into(),
            ));
        }
        if let Some((expected, digest)) = self.checksum
            && hex::encode(digest.finalize()) != expected
        {
            return Err(AppError::ValidationError(
                "Invalid managed image checksum".into(),
            ));
        }
        Ok(())
    }
}

impl Read for SourceReader<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let n = self.file.read(bytes)?;
        if let Some((_, digest)) = &mut self.checksum {
            digest.update(&bytes[..n]);
        }
        Ok(n)
    }
}
