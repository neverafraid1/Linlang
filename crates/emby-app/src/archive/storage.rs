//! Filesystem identities, shared removal ownership and no-clobber moves.
use super::{AppError, AppResult, conflict, internal, invalid};
use crate::runtime::IndexingState;
use chrono::{DateTime, Utc};
use emby_clouddrive::{
    CloudDriveWriteSession, Reconciliation, StorageRoute,
    proto::{CloudDriveFile, MoveFileConflictPolicy},
};
use emby_core::{library_options::valid_library_path, state::PathProtectionGuard};
use emby_db::repo::archive::ObservedSource;
use emby_scanner::{formats::is_media_file, scanner::CompanionIndex};
use serde::{Deserialize, Serialize};
use std::{
    io::{self, ErrorKind},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::task::spawn_blocking;

/// Only for metadata reads and watch registration. A stalled mount keeps its
/// permit until the system call returns, bounding detached blocking work.
pub(super) async fn read_local<T: Send + 'static>(
    read: impl FnOnce() -> AppResult<T> + Send + 'static,
) -> AppResult<T> {
    static SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);
    let read = async {
        let permit = SLOTS.acquire().await.map_err(internal)?;
        spawn_blocking(move || {
            let _permit = permit;
            read()
        })
        .await
        .map_err(internal)?
    };
    tokio::time::timeout(std::time::Duration::from_secs(30), read)
        .await
        .map_err(|_| AppError::GatewayTimeout("Archive filesystem read timed out".into()))?
}

pub(super) fn text(p: &Path) -> AppResult<&str> {
    p.to_str().ok_or_else(|| invalid("Non-UTF-8 archive path"))
}
pub(super) fn parent(p: &Path) -> AppResult<&Path> {
    p.parent()
        .ok_or_else(|| invalid("Missing parent directory"))
}
pub(super) fn name(p: &Path) -> AppResult<&str> {
    p.file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| invalid("Invalid basename"))
}
pub(super) fn relative(p: &str) -> AppResult<&Path> {
    if p.len() > 4096
        || p.contains(['\\', ':', '\0'])
        || p.split('/').any(|s| matches!(s, "" | "." | ".."))
    {
        return Err(invalid("Expected a bounded relative path"));
    }
    Ok(Path::new(p))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Backend {
    Local(u64),
    Cloud(String),
}

// Mount IDs are local to a live mount namespace. Keep them out of persisted
// Backend values, which must survive a restart or a container remount.
#[cfg(target_os = "linux")]
#[derive(Debug)]
struct MountLocation {
    device: (u32, u32),
    mount_id: u64,
    superblock_path: PathBuf,
}

#[cfg(target_os = "linux")]
fn parse_mountinfo(input: &str) -> AppResult<Vec<(PathBuf, MountLocation)>> {
    use crate::media_probe::unescape_mountinfo_field;
    let malformed = || invalid("Invalid Linux mountinfo record");
    input
        .lines()
        .map(|line| {
            // Propagation fields between the mount options and separator are optional.
            let (left, _) = line.split_once(" - ").ok_or_else(malformed)?;
            let mut fields = left.split_ascii_whitespace();
            let mut next = || fields.next().ok_or_else(malformed);
            let mount_id = next()?.parse().map_err(invalid)?;
            let _parent = next()?;
            let (major, minor) = next()?.split_once(':').ok_or_else(malformed)?;
            let superblock_path = PathBuf::from(unescape_mountinfo_field(next()?));
            let mount_point = PathBuf::from(unescape_mountinfo_field(next()?));
            let _options = next()?;
            if !mount_point.is_absolute() {
                return Err(malformed());
            }
            Ok((
                mount_point,
                MountLocation {
                    device: (
                        major.parse().map_err(invalid)?,
                        minor.parse().map_err(invalid)?,
                    ),
                    mount_id,
                    superblock_path,
                },
            ))
        })
        .collect()
}

#[cfg(target_os = "linux")]
fn resolve_mountinfo_location(
    mounts: &[(PathBuf, MountLocation)],
    path: &Path,
) -> AppResult<MountLocation> {
    let (point, mount) = mounts
        .iter()
        .filter(|(point, _)| path.starts_with(point))
        .max_by_key(|(point, _)| point.as_os_str().len())
        .ok_or_else(|| invalid("No Linux mount for archive path"))?;
    // Unrelated nsfs mounts have roots like net:[4026531833]. Only require
    // a filesystem path for the mount that actually covers this location.
    if !mount.superblock_path.is_absolute() {
        return Err(invalid("Archive mount has no filesystem root"));
    }
    Ok(MountLocation {
        device: mount.device,
        mount_id: mount.mount_id,
        superblock_path: mount
            .superblock_path
            .join(path.strip_prefix(point).map_err(invalid)?),
    })
}

#[derive(Debug)]
pub(super) struct Location {
    pub backend: Backend,
    #[cfg(target_os = "linux")]
    mount: Option<MountLocation>,
    // Keep the server namespace too. A local watcher above a cloud mount
    // also sees its children, even if the remote paths have different names.
    server_path: PathBuf,
    pub path: PathBuf,
    // Relative path below each existing directory, including a missing suffix.
    // Two bind mounts can share a directory without sharing a server prefix.
    directories: Vec<((u64, u64), PathBuf)>,
}
impl Location {
    pub fn overlaps(&self, other: &Self) -> bool {
        #[cfg(target_os = "linux")]
        if let (Some(a), Some(b)) = (&self.mount, &other.mount)
            && a.device == b.device
            && (a.superblock_path.starts_with(&b.superblock_path)
                || b.superblock_path.starts_with(&a.superblock_path))
        {
            return true;
        }
        self.server_path.starts_with(&other.server_path)
            || other.server_path.starts_with(&self.server_path)
            || (self.backend == other.backend
                && (self.path.starts_with(&other.path) || other.path.starts_with(&self.path)))
            || self.directories.iter().any(|(id, suffix)| {
                other.directories.iter().any(|(other_id, other_suffix)| {
                    id == other_id
                        && (suffix.starts_with(other_suffix) || other_suffix.starts_with(suffix))
                })
            })
    }
    pub fn same_backend(&self, other: &Self) -> AppResult<()> {
        if self.backend != other.backend {
            return Err(invalid("Cross-device or cross-drive archive operation"));
        }
        // renameat2 returns EXDEV even between bind mounts of the same device.
        #[cfg(target_os = "linux")]
        if self.mount.as_ref().map(|m| m.mount_id) != other.mount.as_ref().map(|m| m.mount_id) {
            return Err(invalid("Cross-mount archive operation"));
        }
        Ok(())
    }
    pub fn local(&self) -> bool {
        matches!(self.backend, Backend::Local(_))
    }
}

#[cfg(unix)]
// runtime-guard: allow-blocking(spawn_blocking-archive-location)
fn existing_local(p: &Path) -> AppResult<(&Path, std::fs::Metadata)> {
    // Even a nonexistent suffix must not hide a dangling symlink.
    for ancestor in p.ancestors() {
        match std::fs::symlink_metadata(ancestor) {
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
            Ok(meta) => {
                if meta.is_symlink() || std::fs::canonicalize(ancestor)? != ancestor {
                    return Err(invalid("Archive paths must be canonical and symlink-free"));
                }
                return Ok((ancestor, meta));
            }
        }
    }
    Err(invalid("No local filesystem for archive path"))
}
#[cfg(unix)]
// runtime-guard: allow-blocking(spawn_blocking-archive-directory-identities)
fn local_location(p: &Path) -> AppResult<Location> {
    use std::os::unix::fs::MetadataExt;
    let (existing, meta) = existing_local(p)?;
    let mut directories = Vec::new();
    if meta.is_dir() {
        for dir in existing.ancestors() {
            let m = std::fs::symlink_metadata(dir)?;
            if !m.is_dir() {
                return Err(conflict("Archive directory changed during resolution"));
            }
            directories.push((
                (m.dev(), m.ino()),
                p.strip_prefix(dir).map_err(invalid)?.to_owned(),
            ));
        }
    }
    Ok(Location {
        backend: Backend::Local(meta.dev()),
        #[cfg(target_os = "linux")]
        mount: Some(resolve_mountinfo_location(
            &parse_mountinfo(&std::fs::read_to_string("/proc/self/mountinfo")?)?,
            p,
        )?),
        server_path: p.into(),
        path: p.into(),
        directories,
    })
}

#[cfg(not(unix))]
fn local_location(_: &Path) -> AppResult<Location> {
    Err(invalid("Cannot verify local archive volume"))
}

pub(super) struct Stamp {
    pub source: ObservedSource,
    pub dir: bool,
}
impl Stamp {
    pub fn fp(&self) -> &str {
        &self.source.source_fingerprint
    }
}
// runtime-guard: allow-blocking(spawn_blocking-archive-fingerprint)
fn local_stat(p: &Path) -> AppResult<Option<Stamp>> {
    #[cfg(unix)]
    let m = {
        let (ancestor, meta) = existing_local(p)?;
        if ancestor != p {
            return Ok(None);
        }
        meta
    };
    #[cfg(not(unix))]
    let m = {
        local_location(p)?;
        match std::fs::symlink_metadata(p) {
            Ok(m) => m,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        }
    };
    if !m.is_file() && !m.is_dir() {
        return Err(invalid("Expected a regular file or directory"));
    }
    let modified: DateTime<Utc> = m.modified()?.into();
    #[cfg(unix)]
    let id = {
        use std::os::unix::fs::MetadataExt;
        format!("{}:{}", m.dev(), m.ino())
    };
    #[cfg(not(unix))]
    let id = String::new();
    Ok(Some(Stamp {
        dir: m.is_dir(),
        source: ObservedSource {
            source_path: text(p)?.into(),
            source_size: i64::try_from(m.len()).map_err(invalid)?,
            source_mtime: Some(modified),
            source_remote_id: None,
            source_fingerprint: format!("local:{id}:{}:{}", m.len(), modified.to_rfc3339()),
        },
    }))
}

// runtime-guard: allow-blocking(spawn_blocking-archive-listing)
fn local_list(p: &Path) -> AppResult<Vec<PathBuf>> {
    #[cfg(unix)]
    existing_local(p)?;
    #[cfg(not(unix))]
    local_location(p)?;
    let mut files = Vec::new();
    for entry in std::fs::read_dir(p)? {
        let entry = entry?;
        if !entry.file_type()?.is_symlink() {
            files.push(entry.path());
        }
    }
    Ok(files)
}
fn cloud_stamp(path: &Path, f: CloudDriveFile) -> AppResult<Stamp> {
    if f.size < 0 || (f.id.is_empty() && f.write_time_unix_secs.is_none()) {
        return Err(conflict("Insufficient CloudDrive file identity"));
    }
    Ok(Stamp {
        dir: f.is_directory,
        source: ObservedSource {
            source_path: text(path)?.into(),
            source_size: f.size,
            source_mtime: f
                .write_time_unix_secs
                .map(|s| {
                    DateTime::from_timestamp(s, 0).ok_or_else(|| invalid("Bad cloud timestamp"))
                })
                .transpose()?,
            source_fingerprint: format!("cloud:{}:{:?}:{}", f.size, f.write_time_unix_secs, f.id),
            source_remote_id: Some(f.id),
        },
    })
}

pub(super) struct Ownership {
    _locks: Vec<tokio::sync::OwnedMutexGuard<()>>,
    _protection: PathProtectionGuard,
}
pub(super) type Lease = Arc<Ownership>;
pub(super) async fn own(state: &IndexingState, paths: &[PathBuf]) -> Lease {
    let guard = state.path_protection.protect(None, paths.iter().cloned());
    Arc::new(Ownership {
        _locks: crate::media_cleanup::lock_removals(state, paths, &[]).await,
        _protection: guard,
    })
}

#[cfg(target_os = "linux")]
fn open_parent(p: &Path, create: bool) -> io::Result<std::os::fd::OwnedFd> {
    use rustix::fs::{CWD, Mode, OFlags, mkdirat, openat};
    let flags = OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::RDONLY;
    let mut fd = openat(CWD, "/", flags, Mode::empty())?;
    let dir = p.parent().ok_or(ErrorKind::InvalidInput)?;
    for part in dir.components() {
        match part {
            std::path::Component::RootDir => continue,
            std::path::Component::Normal(name) => {
                if create
                    && let Err(e) = mkdirat(&fd, name, Mode::from_raw_mode(0o755))
                    && e != rustix::io::Errno::EXIST
                {
                    return Err(e.into());
                }
                fd = openat(fd, name, flags, Mode::empty())?;
            }
            _ => return Err(ErrorKind::InvalidInput.into()),
        }
    }
    Ok(fd)
}
#[cfg(target_os = "linux")]
fn rename_exclusive(src: &Path, dst: &Path) -> io::Result<()> {
    use rustix::fs::{RenameFlags, renameat_with};
    Ok(renameat_with(
        open_parent(src, false)?,
        src.file_name().ok_or(ErrorKind::InvalidInput)?,
        open_parent(dst, true)?,
        dst.file_name().ok_or(ErrorKind::InvalidInput)?,
        RenameFlags::NOREPLACE,
    )?)
}
#[cfg(not(target_os = "linux"))]
fn rename_exclusive(_: &Path, _: &Path) -> io::Result<()> {
    Err(ErrorKind::Unsupported.into())
}

#[cfg(target_os = "linux")]
fn unlink(p: &Path, dir: bool) -> io::Result<()> {
    use rustix::fs::{AtFlags, unlinkat};
    Ok(unlinkat(
        open_parent(p, false)?,
        p.file_name().ok_or(ErrorKind::InvalidInput)?,
        if dir {
            AtFlags::REMOVEDIR
        } else {
            AtFlags::empty()
        },
    )?)
}
#[cfg(not(target_os = "linux"))]
fn unlink(_: &Path, _: bool) -> io::Result<()> {
    Err(ErrorKind::Unsupported.into())
}

fn remove_empty(dir: &Path, root: &Path) -> io::Result<()> {
    for current in dir
        .ancestors()
        .take_while(|p| *p != root && p.starts_with(root))
    {
        // rmdir itself is the atomic emptiness check, including hidden download markers.
        match unlink(current, true) {
            Ok(()) => {}
            Err(e) if matches!(e.kind(), ErrorKind::DirectoryNotEmpty | ErrorKind::NotFound) => {
                break;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

pub(super) fn standalone_video(path: &Path) -> bool {
    use emby_archive::eligibility::{FileEligibility, classify_candidate};
    let filter = emby_archive::config::ArchiveFilterConfig {
        ignore_keywords: vec![],
        min_filesize_mb: 0,
        ..Default::default()
    };
    path.to_str()
        .is_some_and(|s| classify_candidate(s, 0, false, &filter) == FileEligibility::Video)
}

pub(super) fn companions(video: &Path, files: &[PathBuf]) -> Vec<PathBuf> {
    let media: Vec<_> = files.iter().filter(|p| is_media_file(p)).cloned().collect();
    let Some(stem) = video.file_stem().and_then(|n| n.to_str()) else {
        return vec![];
    };
    if media
        .iter()
        .filter_map(|p| p.file_stem()?.to_str())
        .filter(|s| s.eq_ignore_ascii_case(stem))
        .count()
        != 1
    {
        return vec![];
    }
    let mut subs = CompanionIndex::for_directory(&media, files.to_vec()).subtitles(stem);
    subs.retain(|p| {
        let Some(ext) = p.extension().and_then(|s| s.to_str()) else {
            return false;
        };
        let other = match ext.to_ascii_lowercase().as_str() {
            "idx" => "sub",
            "sub" => "idx",
            _ => return true,
        };
        files.iter().any(|f| {
            f.file_stem() == p.file_stem()
                && f.extension().is_some_and(|e| e.eq_ignore_ascii_case(other))
        })
    });
    subs
}

fn remote_error(e: emby_clouddrive::GrpcWebError) -> AppError {
    if e.is_transient() {
        AppError::ServiceUnavailable(e.to_string())
    } else {
        AppError::BadGateway(e.to_string())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    LibraryRoot,
    Writable,
}

fn cloud_location(p: &Path, route: StorageRoute, access: Access) -> AppResult<Option<Location>> {
    match route {
        StorageRoute::Local => Ok(None),
        StorageRoute::CloudDrive {
            cloud_path,
            drive_key,
            read_only,
            is_mounted: true,
            ..
        } if drive_key != "/" && (!read_only || access == Access::LibraryRoot) => {
            Ok(Some(Location {
                backend: Backend::Cloud(drive_key),
                #[cfg(target_os = "linux")]
                mount: None,
                server_path: p.into(),
                path: cloud_path.into(),
                directories: vec![],
            }))
        }
        StorageRoute::CloudDriveUnavailable { reason } => Err(conflict(reason)),
        _ => Err(invalid("Read-only, unmounted or virtual CloudDrive root")),
    }
}

pub(super) struct Storage {
    session: Option<CloudDriveWriteSession>,
}
impl Storage {
    pub fn new(state: &IndexingState) -> Self {
        Self {
            session: state.cloud.as_ref().map(|c| c.open_write_session()),
        }
    }
    fn cloud(&self) -> AppResult<&CloudDriveWriteSession> {
        self.session
            .as_ref()
            .ok_or_else(|| conflict("No active CloudDrive session"))
    }
    pub async fn library_root(&self, p: &Path) -> AppResult<Location> {
        self.resolve(p, Access::LibraryRoot).await
    }
    pub async fn locate(&self, p: &Path) -> AppResult<Location> {
        self.resolve(p, Access::Writable).await
    }
    async fn cloud_route(&self, p: &Path, access: Access) -> AppResult<Option<Location>> {
        if !valid_library_path(p) || text(p)?.contains('\\') {
            return Err(invalid("Invalid absolute archive path"));
        }
        let Some(session) = &self.session else {
            return Ok(None);
        };
        let route = session.try_classify_route(p).await.map_err(remote_error)?;
        cloud_location(p, route, access)
    }
    async fn cloud_path(&self, p: &Path) -> AppResult<Option<PathBuf>> {
        Ok(self
            .cloud_route(p, Access::Writable)
            .await?
            .map(|loc| loc.path))
    }
    async fn resolve(&self, p: &Path, access: Access) -> AppResult<Location> {
        if let Some(location) = self.cloud_route(p, access).await? {
            return Ok(location);
        }
        let p = p.to_owned();
        read_local(move || local_location(&p)).await
    }
    pub async fn stat(&self, p: &Path) -> AppResult<Option<Stamp>> {
        if let Some(cloud_path) = self.cloud_path(p).await? {
            let file = self
                .cloud()?
                .stat_cloud_file(text(&cloud_path)?)
                .await
                .map_err(remote_error)?;
            return file.map(|f| cloud_stamp(p, f)).transpose();
        }
        let p = p.to_owned();
        read_local(move || local_stat(&p)).await
    }
    pub async fn require(&self, p: &Path) -> AppResult<Stamp> {
        self.stat(p)
            .await?
            .ok_or_else(|| conflict(format!("Archive path missing: {}", p.display())))
    }
    pub async fn verify(&self, p: &Path, expected: &str) -> AppResult<()> {
        if self.require(p).await?.fp() != expected {
            return Err(conflict("Archive fingerprint changed"));
        }
        Ok(())
    }
    pub async fn list(&self, p: &Path, refresh: bool) -> AppResult<Vec<PathBuf>> {
        if let Some(cloud_path) = self.cloud_path(p).await? {
            return self
                .cloud()?
                .list_sub_files(text(&cloud_path)?, refresh)
                .await
                .map_err(remote_error)?
                .into_iter()
                .map(|f| {
                    let n = relative(&f.name)?;
                    if n.components().count() != 1 {
                        return Err(invalid("Bad cloud listing"));
                    }
                    Ok(p.join(n))
                })
                .collect();
        }
        let p = p.to_owned();
        read_local(move || local_list(&p)).await
    }

    pub async fn cleanup(&self, lease: &Lease, dir: &Path, root: &Path) -> AppResult<()> {
        let location = self.locate(root).await?;
        let current = self.locate(dir).await?;
        location.same_backend(&current)?;
        if !current.path.starts_with(&location.path) {
            return Err(conflict("Cleanup escaped source"));
        }
        // CD2 DeleteFile may remove an entire tree. It has no atomic rmdir-if-empty.
        if !location.local() {
            return Ok(());
        }
        let (lease, dir, root) = (lease.clone(), dir.to_owned(), root.to_owned());
        spawn_blocking(move || {
            let _owner = lease;
            remove_empty(&dir, &root)
        })
        .await
        .map_err(internal)??;
        Ok(())
    }

    pub async fn change(
        &self,
        lease: &Lease,
        src: &Path,
        dst: Option<&Path>,
        expected: &str,
        backend: &Backend,
    ) -> AppResult<()> {
        let from = self.locate(src).await?;
        if &from.backend != backend {
            return Err(conflict("Storage route changed"));
        }
        let to = if let Some(dst) = dst {
            let to = self.locate(dst).await?;
            from.same_backend(&to)?;
            if self.stat(dst).await?.is_some() {
                return Err(conflict("Destination already occupied"));
            }
            Some(to.path)
        } else {
            None
        };
        if from.local() {
            let (src, fp, owner) = (src.to_owned(), expected.to_owned(), lease.clone());
            spawn_blocking(move || -> AppResult<()> {
                let _owner = owner;
                if !local_stat(&src)?.is_some_and(|s| !s.dir && s.fp() == fp) {
                    return Err(conflict("Source changed before mutation"));
                }
                match to {
                    Some(target) => rename_exclusive(&src, &target)?,
                    None => unlink(&src, false)?,
                }
                Ok(())
            })
            .await
            .map_err(internal)??;
        } else {
            self.cloud_change(&from.path, to.as_deref(), expected)
                .await?;
        }
        if let Some(target) = dst {
            self.verify(target, expected).await?
        }
        Ok(())
    }

    async fn ensure_folder(&self, dir: &Path) -> AppResult<()> {
        let session = self.cloud()?;
        let mut missing = Vec::new();
        for p in dir.ancestors() {
            if p.parent().is_none() {
                return Err(conflict("Missing drive root"));
            }
            if let Some(file) = session
                .stat_cloud_file(text(p)?)
                .await
                .map_err(remote_error)?
            {
                if !file.is_directory {
                    return Err(conflict("Cloud folder occupied"));
                }
                break;
            }
            missing.push(p);
        }
        for folder in missing.into_iter().rev() {
            let result = session
                .create_folder(text(parent(folder)?)?, name(folder)?)
                .await
                .map_err(remote_error)?;
            if !result.result.is_some_and(|r| r.success)
                || !result
                    .folder_created
                    .is_some_and(|f| f.is_directory && Path::new(&f.full_path_name) == folder)
            {
                return Err(conflict("Cloud folder creation failed"));
            }
        }
        Ok(())
    }
    async fn cloud_change(&self, src: &Path, dst: Option<&Path>, fp: &str) -> AppResult<()> {
        let session = self.cloud()?;
        let path = text(src)?;
        let before = session
            .stat_cloud_file(path)
            .await
            .map_err(remote_error)?
            .ok_or_else(|| conflict("Missing cloud source"))?;
        if before.is_directory
            || before.id.is_empty()
            || cloud_stamp(src, before.clone())?.fp() != fp
        {
            return Err(conflict("Cloud object changed"));
        }
        let Some(dst) = dst else {
            let result = session.delete_file(path).await.map_err(remote_error)?;
            if !result.success
                || session
                    .stat_cloud_file(path)
                    .await
                    .map_err(remote_error)?
                    .is_some()
            {
                return Err(conflict("Cloud deletion not confirmed"));
            }
            return Ok(());
        };
        let folder = parent(dst)?;
        self.ensure_folder(folder).await?;
        let target = text(dst)?;
        if session
            .stat_cloud_file(target)
            .await
            .map_err(remote_error)?
            .is_some()
        {
            return Err(conflict("Cloud destination occupied"));
        }
        let result = if parent(src)? == folder {
            session.rename_file(path, name(dst)?).await
        } else {
            if name(src)? != name(dst)? {
                return Err(conflict("Cloud move requires a separate rename step"));
            }
            session
                .move_file(path, text(folder)?, MoveFileConflictPolicy::Skip)
                .await
        };
        if let Ok(r) = result
            && !r.success
        {
            return Err(conflict(r.error_message));
        }
        let reconciliation = session.reconcile_uncertain_move(&before, target).await;
        if reconciliation.map_err(remote_error)? != Reconciliation::Applied {
            return Err(conflict("Cloud mutation could not be verified"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn archive_roots_reject_aliases_and_cross_device() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let source = tmp.path().join("in");
        fs::create_dir(&source)?;
        #[cfg(unix)]
        {
            let alias = tmp.path().join("alias");
            std::os::unix::fs::symlink(&source, &alias)?;
            assert!(local_location(&alias.join("child")).is_err());
            assert!(local_stat(&alias).is_err());
            assert!(local_stat(&alias.join("child")).is_err());
            assert!(local_list(&alias).is_err());
        }
        assert!(local_stat(&source.join("missing.mkv"))?.is_none());
        let a = local_location(&source)?;
        assert!(a.overlaps(&local_location(&source.join("sub"))?));
        assert!(!a.overlaps(&local_location(&tmp.path().join("input"))?));
        assert!(
            a.same_backend(&Location {
                backend: Backend::Local(u64::MAX),
                #[cfg(target_os = "linux")]
                mount: None,
                server_path: "/other".into(),
                path: "/other".into(),
                directories: vec![]
            })
            .is_err()
        );
        let remote = Location {
            backend: Backend::Cloud("A".into()),
            #[cfg(target_os = "linux")]
            mount: None,
            server_path: source.join("mount"),
            path: "/A/out".into(),
            directories: vec![],
        };
        assert!(a.same_backend(&remote).is_err());
        assert!(a.overlaps(&remote));
        assert!(remote.overlaps(&Location {
            backend: Backend::Cloud("A".into()),
            #[cfg(target_os = "linux")]
            mount: None,
            server_path: "/alias".into(),
            path: "/A/out/sub".into(),
            directories: vec![]
        }));
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn archive_bind_mount_aliases_compare_relative_suffixes() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = local_location(tmp.path())?;
        // Model a second mount namespace with the same real directory IDs.
        let alias = |suffix: &str| -> AppResult<Location> {
            let mut location = local_location(&tmp.path().join(suffix))?;
            location.server_path = Path::new("/alias").join(suffix);
            location.path = location.server_path.clone();
            Ok(location)
        };
        assert!(root.overlaps(&alias("")?));
        assert!(root.overlaps(&alias("missing/sub")?));
        let dest = local_location(&tmp.path().join("missing"))?;
        assert!(dest.overlaps(&alias("missing/sub")?));
        assert!(!dest.overlaps(&alias("missing-other")?));
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn archive_linux_bind_mounts_compare_superblock_paths_and_mount_ids() -> AppResult<()> {
        let mounts = parse_mountinfo(
            r"10 1 8:2 /media /data rw shared:7 master:2 - ext4 /dev/sda2 rw
11 1 8:2 /media/downloads /downloads rw - ext4 /dev/sda2 rw
12 1 8:2 /media-old /backup rw - ext4 /dev/sda2 rw
13 10 8:3 /media /data/other rw - ext4 /dev/sda3 rw
15 1 0:4 net:[4026531833] /run/netns/default rw - nsfs nsfs rw
14 1 8:2 /media/a\040b\011c\012d\134040 /spaced\040mount rw - ext4 /dev/sda2 rw
1 0 0:1 / / rw - overlay overlay rw",
        )?;
        let locate = |path: &str| -> AppResult<Location> {
            let mount = resolve_mountinfo_location(&mounts, Path::new(path))?;
            Ok(Location {
                backend: Backend::Local(rustix::fs::makedev(mount.device.0, mount.device.1)),
                mount: Some(mount),
                server_path: path.into(),
                path: path.into(),
                directories: vec![],
            })
        };
        let data = locate("/data")?;
        let downloads = locate("/downloads")?;
        assert!(data.overlaps(&downloads) && downloads.overlaps(&data));
        assert!(data.same_backend(&downloads).is_err());
        assert!(downloads.overlaps(&locate("/data/downloads/missing/sub")?));
        assert!(!downloads.overlaps(&locate("/data/downloads-old")?));
        assert!(!downloads.overlaps(&locate("/data/other/downloads")?));
        let backup = locate("/backup")?;
        assert!(!data.overlaps(&backup));
        assert!(data.same_backend(&backup).is_err());
        let movies = locate("/data/movies")?;
        movies.same_backend(&locate("/data/shows")?)?;
        assert!(!movies.overlaps(&locate("/data/shows")?));
        let escaped = resolve_mountinfo_location(&mounts, Path::new("/spaced mount/new"))?;
        assert_eq!(escaped.mount_id, 14);
        assert_eq!(
            escaped.superblock_path,
            Path::new("/media/a b\tc\nd\\040/new")
        );
        assert!(parse_mountinfo("10 1 bad / /data rw - ext4 /dev/sda2 rw").is_err());
        assert!(locate("/run/netns/default").is_err());
        assert!(resolve_mountinfo_location(&[], Path::new("/data")).is_err());
        Ok(())
    }

    #[test]
    fn archive_read_only_library_participates_only_in_overlap_checks() -> AppResult<()> {
        let route = || StorageRoute::CloudDrive {
            cloud_path: "/drive/movies".into(),
            drive_key: "drive".into(),
            mount_root: "/mnt".into(),
            is_mounted: true,
            read_only: true,
        };
        let path = Path::new("/mnt/movies");
        assert!(cloud_location(path, route(), Access::Writable).is_err());
        let root = cloud_location(path, route(), Access::LibraryRoot)?
            .ok_or_else(|| invalid("no route"))?;
        let alias = cloud_location(Path::new("/alias"), route(), Access::LibraryRoot)?
            .ok_or_else(|| invalid("no route"))?;
        assert!(root.overlaps(&alias));
        assert!(!root.overlaps(&local_location(Path::new("/tmp"))?));
        Ok(())
    }

    #[test]
    fn archive_move_and_cleanup_do_not_clobber_or_cross_root() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path().join("sub");
        fs::create_dir(&dir)?;
        let a = dir.join("a.mkv");
        let b = dir.join("b.mkv");
        fs::write(&a, "a")?;
        fs::write(&b, "b")?;
        assert!(rename_exclusive(&a, &b).is_err());
        assert_eq!(fs::read(&b)?, b"b");
        rename_exclusive(&a, &tmp.path().join("a"))?;
        rename_exclusive(&b, &tmp.path().join("b"))?;
        for marker in ["x.!qb", "x.tmp", "x.part"] {
            fs::write(dir.join(marker), "")?;
            remove_empty(&dir, tmp.path())?;
            assert!(dir.exists());
            fs::remove_file(dir.join(marker))?;
        }
        remove_empty(&dir, tmp.path())?;
        assert!(!dir.exists() && tmp.path().exists());
        Ok(())
    }

    #[test]
    fn archive_isolates_sibling_subtitles() {
        let paths = [
            "Film.mkv",
            "Film.2.mkv",
            "Film.zh.srt",
            "Film.2.en.srt",
            "Film.idx",
        ]
        .map(PathBuf::from);
        assert_eq!(companions(&paths[0], &paths), [paths[2].clone()]);
        let shared = ["Film.mkv", "Film.mp4", "Film.zh.srt"].map(PathBuf::from);
        assert!(companions(&shared[0], &shared).is_empty());
    }
}
