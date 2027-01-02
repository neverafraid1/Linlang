//! Opened-FD local file containment and single-file media header verification.
//!
//! Centralizes canonical root policy evaluation, `O_NONBLOCK` regular-file opens
//! (preventing FIFO hangs), kernel FD path verification (`/proc/self/fd/{fd}` on
//! Linux and device/inode identity fallback elsewhere), and 8 KiB playlist/manifest
//! header sniffing across both isolated probe workers and async HTTP delivery.

use std::io::{ErrorKind, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use crate::error::MediaError;
pub use crate::probe::LocalProbeRootPolicy;
use crate::strm::{LOCAL_HEADER_BYTES, validate_local_media};

/// An opened regular file whose canonical path has been verified via the opened
/// file descriptor against an explicit list of canonicalized allowed roots.
#[derive(Debug)]
pub struct VerifiedLocalFile {
    pub file: tokio::fs::File,
    pub metadata: std::fs::Metadata,
    pub canonical_path: PathBuf,
}

/// Synchronous counterpart of [`VerifiedLocalFile`] backed by [`std::fs::File`].
#[derive(Debug)]
pub struct VerifiedStdFile {
    // runtime-guard: allow-blocking(sync-verified-file-handle)
    pub file: std::fs::File,
    pub metadata: std::fs::Metadata,
    pub canonical_path: PathBuf,
}

impl VerifiedStdFile {
    pub fn into_async(self) -> VerifiedLocalFile {
        VerifiedLocalFile {
            file: tokio::fs::File::from_std(self.file),
            metadata: self.metadata,
            canonical_path: self.canonical_path,
        }
    }
}

/// Error classification for opened-FD local file security checks.
#[derive(Debug, thiserror::Error)]
pub enum LocalFileOpenError {
    /// Missing file or non-regular entry (directory, FIFO, socket, device).
    #[error("File not found")]
    NotFound,
    /// Relative path, empty allowed roots, or symlink/path escape outside allowed roots.
    #[error("{0}")]
    OutsideAllowedRoots(String),
    /// Local playlist or multi-resource manifest rejected by single-file media policy.
    #[error("{0}")]
    PlaylistOrManifest(String),
    /// Underlying OS / storage I/O error (e.g. FUSE EIO, EACCES inside authorized root).
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl From<LocalFileOpenError> for MediaError {
    fn from(error: LocalFileOpenError) -> Self {
        match error {
            LocalFileOpenError::NotFound => MediaError::NotFound("File not found".into()),
            LocalFileOpenError::OutsideAllowedRoots(reason)
            | LocalFileOpenError::PlaylistOrManifest(reason) => MediaError::Forbidden(reason),
            LocalFileOpenError::Io(io_err) => MediaError::IoError(io_err),
        }
    }
}

fn validate_local_media_header(path: &Path, header: &[u8]) -> Result<(), LocalFileOpenError> {
    validate_local_media(path, header).map_err(|err| match err {
        MediaError::IoError(io) => LocalFileOpenError::Io(io),
        MediaError::Forbidden(reason) => LocalFileOpenError::PlaylistOrManifest(reason),
        other => LocalFileOpenError::PlaylistOrManifest(other.to_string()),
    })
}

#[cfg(unix)]
fn same_file_identity(a: &std::fs::Metadata, b: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    a.dev() == b.dev() && a.ino() == b.ino()
}

#[cfg(not(unix))]
fn same_file_identity(a: &std::fs::Metadata, b: &std::fs::Metadata) -> bool {
    a.len() == b.len() && a.modified().ok() == b.modified().ok()
}

/// Canonicalize `candidate` if it is an existing absolute path and push it into
/// `out` without duplicates (silently skipping missing directories).
// runtime-guard: allow-blocking(sync-local-file-policy)
pub fn push_canonical_root_sync(out: &mut Vec<PathBuf>, candidate: &Path) -> std::io::Result<()> {
    if !candidate.is_absolute() {
        return Ok(());
    }
    match std::fs::canonicalize(candidate) {
        Ok(canon) => {
            if !out.contains(&canon) {
                out.push(canon);
            }
            Ok(())
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

/// Canonicalize an un-canonicalized [`LocalProbeRootPolicy`] synchronously on disk.
// runtime-guard: allow-blocking(sync-local-file-policy)
pub fn canonicalize_read_policy_sync(
    raw: &LocalProbeRootPolicy,
) -> std::io::Result<LocalProbeRootPolicy> {
    let mut direct_roots = Vec::with_capacity(raw.direct_roots.len());
    for root in &raw.direct_roots {
        push_canonical_root_sync(&mut direct_roots, root)?;
    }
    let mut shared_roots = Vec::with_capacity(raw.shared_roots.len());
    for root in &raw.shared_roots {
        push_canonical_root_sync(&mut shared_roots, root)?;
    }
    let mut excluded_roots = Vec::with_capacity(raw.excluded_roots.len());
    if !shared_roots.is_empty() {
        for root in &raw.excluded_roots {
            push_canonical_root_sync(&mut excluded_roots, root)?;
        }
    }
    Ok(LocalProbeRootPolicy {
        direct_roots,
        shared_roots,
        excluded_roots,
    })
}

// runtime-guard: allow-blocking(sync-local-file-policy)
fn path_known_outside_policy_sync(path: &Path, policy: &LocalProbeRootPolicy) -> bool {
    if let Ok(canon) = std::fs::canonicalize(path) {
        return !policy.allows(&canon);
    }
    if let Some(parent) = path.parent()
        && let Ok(canon_parent) = std::fs::canonicalize(parent)
    {
        return !policy.allows(&canon_parent);
    }
    false
}

// runtime-guard: allow-blocking(sync-local-file-policy)
fn resolve_opened_file_canonical_path_sync(
    file: &std::fs::File,
    original_path: &Path,
    opened_meta: &std::fs::Metadata,
) -> Result<PathBuf, LocalFileOpenError> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        let fd_link = format!("/proc/self/fd/{}", file.as_raw_fd());
        if let Ok(resolved) = std::fs::read_link(&fd_link) {
            if resolved
                .to_str()
                .is_some_and(|text| text.ends_with(" (deleted)"))
            {
                return Err(LocalFileOpenError::NotFound);
            }
            if resolved.is_absolute() {
                return Ok(resolved);
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = file;

    let canonical = std::fs::canonicalize(original_path).map_err(|err| {
        if err.kind() == ErrorKind::NotFound {
            LocalFileOpenError::NotFound
        } else {
            LocalFileOpenError::Io(err)
        }
    })?;
    let canon_meta = std::fs::metadata(&canonical).map_err(|err| {
        if err.kind() == ErrorKind::NotFound {
            LocalFileOpenError::NotFound
        } else {
            LocalFileOpenError::Io(err)
        }
    })?;
    if !same_file_identity(opened_meta, &canon_meta) {
        return Err(LocalFileOpenError::OutsideAllowedRoots(
            "File changed during path verification".into(),
        ));
    }
    Ok(canonical)
}

// runtime-guard: allow-blocking(sync-local-file-policy)
fn precheck_file_in_policy_sync(
    path: &Path,
    policy: &LocalProbeRootPolicy,
) -> Result<(), LocalFileOpenError> {
    if !path.is_absolute() {
        return Err(LocalFileOpenError::OutsideAllowedRoots(
            "File path must be absolute".into(),
        ));
    }
    // Fast pre-check via stat/canonicalize so missing files (including files
    // under a removed library directory) return `NotFound` and special files or
    // out-of-root targets are never even passed to `open()`.
    let pre_meta = match std::fs::metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound => return Err(LocalFileOpenError::NotFound),
        Err(err) if err.kind() == ErrorKind::PermissionDenied => {
            if policy.is_empty() || path_known_outside_policy_sync(path, policy) {
                return Err(LocalFileOpenError::OutsideAllowedRoots(
                    "File path is outside authorized storage roots".into(),
                ));
            }
            return Err(LocalFileOpenError::Io(err));
        }
        Err(err) => return Err(LocalFileOpenError::Io(err)),
    };
    if !pre_meta.is_file() {
        return Err(LocalFileOpenError::NotFound);
    }
    if policy.is_empty() {
        return Err(LocalFileOpenError::OutsideAllowedRoots(
            "No authorized storage roots available".into(),
        ));
    }
    if let Ok(canon) = std::fs::canonicalize(path)
        && !policy.allows(&canon)
    {
        tracing::warn!(
            path = %path.display(),
            resolved = %canon.display(),
            "Rejected local file read outside authorized roots"
        );
        return Err(LocalFileOpenError::OutsideAllowedRoots(
            "File path is outside authorized storage roots".into(),
        ));
    }
    Ok(())
}

// runtime-guard: allow-blocking(sync-local-file-policy)
fn open_nonblocking_readonly_sync(
    path: &Path,
    policy: &LocalProbeRootPolicy,
) -> Result<std::fs::File, LocalFileOpenError> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }

    match options.open(path) {
        Ok(file) => Ok(file),
        Err(err) if err.kind() == ErrorKind::NotFound => Err(LocalFileOpenError::NotFound),
        Err(err) if err.kind() == ErrorKind::PermissionDenied => {
            if path_known_outside_policy_sync(path, policy) {
                Err(LocalFileOpenError::OutsideAllowedRoots(
                    "File path is outside authorized storage roots".into(),
                ))
            } else {
                Err(LocalFileOpenError::Io(err))
            }
        }
        Err(err) => Err(LocalFileOpenError::Io(err)),
    }
}

/// Synchronously open `path` for read and verify via the opened file descriptor that:
/// 1. `path` is absolute and `policy` has at least one allowed root,
/// 2. the opened object is a regular file (rejecting directories, FIFOs, sockets),
/// 3. the opened object's kernel-resolved canonical path satisfies `policy.allows`
///    (blocking leaf symlink escapes, parent symlink escapes, cross-library root
///    escapes through shared STRM prefixes, and TOCTOU races).
// runtime-guard: allow-blocking(sync-local-file-policy)
pub fn open_verified_file_in_policy_sync(
    path: &Path,
    policy: &LocalProbeRootPolicy,
) -> Result<VerifiedStdFile, LocalFileOpenError> {
    precheck_file_in_policy_sync(path, policy)?;
    let file = open_nonblocking_readonly_sync(path, policy)?;
    let metadata = file.metadata().map_err(LocalFileOpenError::Io)?;
    if !metadata.is_file() {
        return Err(LocalFileOpenError::NotFound);
    }
    let canonical_path = resolve_opened_file_canonical_path_sync(&file, path, &metadata)?;
    if !policy.allows(&canonical_path) {
        tracing::warn!(
            path = %path.display(),
            resolved = %canonical_path.display(),
            "Rejected local file read outside authorized roots"
        );
        return Err(LocalFileOpenError::OutsideAllowedRoots(
            "File path is outside authorized storage roots".into(),
        ));
    }
    Ok(VerifiedStdFile {
        file,
        metadata,
        canonical_path,
    })
}

/// Synchronously open `path` for read and verify via the opened file descriptor
/// that it lies within `allowed_roots`.
// runtime-guard: allow-blocking(sync-local-file-policy)
pub fn open_verified_file_in_roots_sync(
    path: &Path,
    allowed_roots: &[PathBuf],
) -> Result<VerifiedStdFile, LocalFileOpenError> {
    let policy = LocalProbeRootPolicy::direct_only(allowed_roots.to_vec());
    open_verified_file_in_policy_sync(path, &policy)
}

/// Synchronously open `path` under `policy`, verify single-file media extension and
/// 8 KiB header against playlist/manifest disguise, and rewind the FD to byte 0.
// runtime-guard: allow-blocking(sync-local-file-policy)
pub fn open_media_in_policy_sync(
    path: &Path,
    policy: &LocalProbeRootPolicy,
) -> Result<VerifiedStdFile, LocalFileOpenError> {
    validate_local_media_header(path, &[])?;
    let mut verified = open_verified_file_in_policy_sync(path, policy)?;
    let mut header = Vec::with_capacity(LOCAL_HEADER_BYTES as usize);
    (&mut verified.file)
        .take(LOCAL_HEADER_BYTES)
        .read_to_end(&mut header)
        .map_err(LocalFileOpenError::Io)?;
    validate_local_media_header(&verified.canonical_path, &header)?;
    verified
        .file
        .seek(SeekFrom::Start(0))
        .map_err(LocalFileOpenError::Io)?;
    Ok(verified)
}

/// Canonicalize a raw read root policy on disk in a single `spawn_blocking` call.
pub async fn canonicalize_read_policy(
    raw: &LocalProbeRootPolicy,
) -> std::io::Result<LocalProbeRootPolicy> {
    if raw.direct_roots.is_empty() && raw.shared_roots.is_empty() {
        return Ok(LocalProbeRootPolicy::default());
    }
    let raw = raw.clone();
    tokio::task::spawn_blocking(move || canonicalize_read_policy_sync(&raw))
        .await
        .map_err(|err| {
            std::io::Error::other(format!(
                "Blocking file policy canonicalization failed: {err}"
            ))
        })?
}

/// Asynchronously open `path` and verify its opened file descriptor against `policy`
/// inside a single `spawn_blocking` round-trip.
pub async fn open_verified_file_in_policy(
    path: &Path,
    policy: &LocalProbeRootPolicy,
) -> Result<VerifiedLocalFile, LocalFileOpenError> {
    if !path.is_absolute() {
        return Err(LocalFileOpenError::OutsideAllowedRoots(
            "File path must be absolute".into(),
        ));
    }
    let path = path.to_path_buf();
    let policy = policy.clone();
    let verified =
        tokio::task::spawn_blocking(move || open_verified_file_in_policy_sync(&path, &policy))
            .await
            .map_err(|err| {
                LocalFileOpenError::Io(std::io::Error::other(format!(
                    "Blocking file verification task failed: {err}"
                )))
            })??;
    Ok(verified.into_async())
}

/// Asynchronously open a local media file under `policy`, sniff its first 8 KiB
/// against playlist/manifest headers, and rewind to offset 0 in a single
/// `spawn_blocking` round-trip.
pub async fn open_media_in_policy(
    path: &Path,
    policy: &LocalProbeRootPolicy,
) -> Result<VerifiedLocalFile, LocalFileOpenError> {
    validate_local_media_header(path, &[])?;
    if !path.is_absolute() {
        return Err(LocalFileOpenError::OutsideAllowedRoots(
            "File path must be absolute".into(),
        ));
    }
    let path = path.to_path_buf();
    let policy = policy.clone();
    let verified = tokio::task::spawn_blocking(move || open_media_in_policy_sync(&path, &policy))
        .await
        .map_err(|err| {
            LocalFileOpenError::Io(std::io::Error::other(format!(
                "Blocking media verification task failed: {err}"
            )))
        })??;
    Ok(verified.into_async())
}

/// Asynchronously open `path` and verify via the opened file descriptor that it
/// lies within `allowed_roots` in a single `spawn_blocking` round-trip.
pub async fn open_verified_file_in_roots(
    path: &Path,
    allowed_roots: &[PathBuf],
) -> Result<VerifiedLocalFile, LocalFileOpenError> {
    if !path.is_absolute() {
        return Err(LocalFileOpenError::OutsideAllowedRoots(
            "File path must be absolute".into(),
        ));
    }
    let path = path.to_path_buf();
    let policy = LocalProbeRootPolicy::direct_only(allowed_roots.to_vec());
    let verified =
        tokio::task::spawn_blocking(move || open_verified_file_in_policy_sync(&path, &policy))
            .await
            .map_err(|err| {
                LocalFileOpenError::Io(std::io::Error::other(format!(
                    "Blocking file verification task failed: {err}"
                )))
            })??;
    Ok(verified.into_async())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn verified_open_enforces_roots_symlinks_playlists_and_rewinds_media() {
        let dir = tempfile::tempdir().unwrap();
        let lib_root = dir.path().join("lib");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&lib_root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();

        let media_path = lib_root.join("movie.mkv");
        let secret_path = outside.join("secret.env");
        let disguised_playlist = lib_root.join("fake.mkv");
        let ext_playlist = lib_root.join("list.m3u8");
        std::fs::write(&media_path, b"\x1a\x45\xdf\xa3matroska-payload").unwrap();
        std::fs::write(&secret_path, b"SECRET=1").unwrap();
        std::fs::write(&disguised_playlist, b"#EXTM3U\n/etc/passwd\n").unwrap();
        std::fs::write(&ext_playlist, b"#EXTM3U\n").unwrap();

        let raw_policy = LocalProbeRootPolicy::direct_only(vec![lib_root.clone()]);
        let policy = canonicalize_read_policy(&raw_policy).await.unwrap();

        // Valid media opens and rewinds to byte 0 after 8 KiB header check.
        let mut opened = open_media_in_policy(&media_path, &policy).await.unwrap();
        let mut body = Vec::new();
        opened.file.read_to_end(&mut body).await.unwrap();
        assert_eq!(body, b"\x1a\x45\xdf\xa3matroska-payload");

        // Relative, outside, empty-policy existing, missing, and directory checks.
        assert!(matches!(
            open_verified_file_in_policy(Path::new("relative.mkv"), &policy).await,
            Err(LocalFileOpenError::OutsideAllowedRoots(_))
        ));
        assert!(matches!(
            open_verified_file_in_policy(&secret_path, &policy).await,
            Err(LocalFileOpenError::OutsideAllowedRoots(_))
        ));
        assert!(matches!(
            open_verified_file_in_roots(&media_path, &[]).await,
            Err(LocalFileOpenError::OutsideAllowedRoots(_))
        ));
        assert!(matches!(
            open_verified_file_in_roots(&lib_root.join("missing.mkv"), &[]).await,
            Err(LocalFileOpenError::NotFound)
        ));
        assert!(matches!(
            open_verified_file_in_policy(&lib_root, &policy).await,
            Err(LocalFileOpenError::NotFound)
        ));

        // Both playlist extension and disguised playlist header map to PlaylistOrManifest -> Forbidden.
        for bad_media in [&disguised_playlist, &ext_playlist] {
            let err = open_media_in_policy(bad_media, &policy).await.unwrap_err();
            assert!(matches!(err, LocalFileOpenError::PlaylistOrManifest(_)));
            assert!(matches!(MediaError::from(err), MediaError::Forbidden(_)));
        }

        #[cfg(unix)]
        {
            let escape_link = lib_root.join("escape.mkv");
            std::os::unix::fs::symlink(&secret_path, &escape_link).unwrap();
            assert!(matches!(
                open_verified_file_in_policy(&escape_link, &policy).await,
                Err(LocalFileOpenError::OutsideAllowedRoots(_))
            ));

            let internal_link = lib_root.join("alias.mkv");
            std::os::unix::fs::symlink(&media_path, &internal_link).unwrap();
            let linked = open_media_in_policy(&internal_link, &policy).await.unwrap();
            assert_eq!(linked.canonical_path, opened.canonical_path);

            // Readerless FIFO inside authorized root rejects immediately as NotFound without hanging.
            let fifo = lib_root.join("pipe.mkv");
            let c_fifo = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
            // SAFETY: `c_fifo` is a valid NUL-terminated path inside our owned tempdir.
            assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);
            assert!(matches!(
                open_nonblocking_readonly_sync(&fifo, &policy).and_then(|f| {
                    let m = f.metadata()?;
                    if m.is_file() {
                        Ok(())
                    } else {
                        Err(LocalFileOpenError::NotFound)
                    }
                }),
                Err(LocalFileOpenError::NotFound)
            ));
            assert!(matches!(
                open_verified_file_in_policy(&fifo, &policy).await,
                Err(LocalFileOpenError::NotFound)
            ));
        }
    }
}
