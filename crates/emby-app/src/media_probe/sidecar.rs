use super::*;
use emby_core::concurrency::KeyedAsyncLocks;
use std::io::{self, Write};
use std::sync::LazyLock;

fn sidecar_file_name(media_path: &Path) -> Option<String> {
    let stem = media_path.file_stem()?.to_str().filter(|s| !s.is_empty())?;
    Some(format!("{stem}-mediainfo.json"))
}

/// Return candidate sibling `-mediainfo.json` sidecar paths for any media file
/// (`.strm` or local/mounted video file).
pub fn mediainfo_sidecar_candidates(media_path: &Path) -> Vec<PathBuf> {
    let Some(parent) = media_path.parent() else {
        return Vec::new();
    };
    let mut candidates = Vec::with_capacity(3);
    if let Some(stem) = media_path.file_stem().and_then(|s| s.to_str())
        && !stem.is_empty()
    {
        candidates.push(parent.join(format!("{stem}-mediainfo.json")));
        candidates.push(parent.join(format!("{stem}.mediainfo.json")));
    }
    if let Some(file_name) = media_path.file_name().and_then(|s| s.to_str())
        && !file_name.is_empty()
    {
        candidates.push(parent.join(format!("{file_name}-mediainfo.json")));
    }
    candidates
}

fn is_strm_path(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("strm"))
}

/// Build the central mirrored `-mediainfo.json` path under `{data_dir}/mediainfo/...`
/// for a media or `.strm` path, stripping root/parent traversal segments.
pub fn central_mediainfo_sidecar_path(data_dir: &Path, media_path: &Path) -> Option<PathBuf> {
    let file_name = sidecar_file_name(media_path)?;
    let mut out = data_dir.join("mediainfo");
    if let Some(parent) = media_path.parent() {
        for component in parent.components() {
            if let std::path::Component::Normal(segment) = component {
                out.push(segment);
            }
        }
    }
    out.push(file_name);
    Some(out)
}

/// Attempt to load pre-computed technical media info from a sibling
/// `-mediainfo.json` sidecar or the central `{data_dir}/mediainfo/...` mirror
/// without opening or probing the media target.
///
/// Supports StrmAssistant root-array `[ { "MediaSourceInfo": ... } ]`,
/// Emby `MediaSources` / `MediaSourceInfo` JSON, and raw `ffprobe` JSON.
/// For local non-`.strm` video files, verifies that the cached byte size matches
/// the current file size on disk so replaced files are automatically re-probed.
pub async fn probe_mediainfo_sidecar(
    media_path: &Path,
    resolved_target: &str,
    central_data_dir: Option<&Path>,
) -> Option<ProbeResult> {
    probe_mediainfo_sidecar_with_hints(
        media_path,
        resolved_target,
        central_data_dir,
        None,
        None,
        None,
    )
    .await
}

async fn sidecar_read_io<T>(operation: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    tokio::time::timeout(std::time::Duration::from_secs(15), operation)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "MediaInfo I/O timed out"))?
}

async fn read_mediainfo_sidecar(candidate: &Path) -> io::Result<Option<Vec<u8>>> {
    use tokio::io::AsyncReadExt;

    let meta = tokio::fs::metadata(candidate).await?;
    if !meta.is_file() || meta.len() == 0 || meta.len() > MAX_MEDIAINFO_SIDECAR_BYTES {
        tracing::warn!(
            path = %candidate.display(),
            bytes = meta.len(),
            "Ignoring invalid mediainfo sidecar file"
        );
        return Ok(None);
    }
    let file = tokio::fs::File::open(candidate).await?;
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    file.take(MAX_MEDIAINFO_SIDECAR_BYTES + 1)
        .read_to_end(&mut bytes)
        .await?;
    Ok((bytes.len() as u64 <= MAX_MEDIAINFO_SIDECAR_BYTES).then_some(bytes))
}

async fn local_media_size(path: &Path) -> io::Result<Option<i64>> {
    let meta = tokio::fs::metadata(path).await?;
    Ok(i64::try_from(meta.len())
        .ok()
        .filter(|size| meta.is_file() && *size > 0))
}

fn collect_mediainfo_candidates(
    media_path: &Path,
    central_data_dir: Option<&Path>,
    known_sibling_sidecar: Option<Option<&Path>>,
) -> Vec<std::path::PathBuf> {
    let mut candidates = match known_sibling_sidecar {
        Some(Some(path)) => vec![path.to_path_buf()],
        Some(None) => Vec::new(),
        None => mediainfo_sidecar_candidates(media_path),
    };
    if let Some(data_dir) = central_data_dir
        && let Some(central) = central_mediainfo_sidecar_path(data_dir, media_path)
        && !candidates.contains(&central)
    {
        candidates.push(central);
    }
    candidates
}

enum SidecarReadOutcome {
    Bytes(Vec<u8>),
    Skip,
    Retry,
    TimedOut,
}

async fn read_mediainfo_candidate(candidate: &Path) -> SidecarReadOutcome {
    match sidecar_read_io(read_mediainfo_sidecar(candidate)).await {
        Ok(Some(bytes)) => SidecarReadOutcome::Bytes(bytes),
        Ok(None) => SidecarReadOutcome::Skip,
        Err(error) if error.kind() == io::ErrorKind::TimedOut => {
            tracing::warn!(path = %candidate.display(), %error, "Sidecar read timed out");
            SidecarReadOutcome::TimedOut
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => SidecarReadOutcome::Skip,
        Err(error) => {
            tracing::warn!(
                path = %candidate.display(),
                %error,
                "Failed to read mediainfo sidecar"
            );
            SidecarReadOutcome::Retry
        }
    }
}

/// Hint-aware variant of [`probe_mediainfo_sidecar`] used by directory scanners
/// to avoid redundant `stat` syscalls on FUSE / cloud-drive mounts when the
/// directory walk already determined which sibling sidecar (if any) exists.
pub async fn probe_mediainfo_sidecar_with_hints(
    media_path: &Path,
    resolved_target: &str,
    central_data_dir: Option<&Path>,
    known_sibling_sidecar: Option<Option<&Path>>,
    known_local_file_size: Option<i64>,
    content: Option<(i64, i64)>,
) -> Option<ProbeResult> {
    match lookup_sidecar(
        media_path,
        resolved_target,
        central_data_dir,
        known_sibling_sidecar,
        known_local_file_size,
        content,
    )
    .await
    {
        SidecarLookup::Found(result) => Some(*result),
        SidecarLookup::Missing | SidecarLookup::Retry => None,
    }
}

pub enum SidecarLookup {
    Found(Box<ProbeResult>),
    Missing,
    Retry,
}

pub async fn lookup_sidecar(
    media_path: &Path,
    resolved_target: &str,
    central_data_dir: Option<&Path>,
    known_sibling_sidecar: Option<Option<&Path>>,
    known_local_file_size: Option<i64>,
    content: Option<(i64, i64)>,
) -> SidecarLookup {
    let candidates =
        collect_mediainfo_candidates(media_path, central_data_dir, known_sibling_sidecar);
    if candidates.is_empty() {
        return SidecarLookup::Missing;
    }

    let is_strm = is_strm_path(media_path);
    let mut local_disk_size = known_local_file_size.filter(|size| *size > 0);
    let mut local_size_checked = is_strm || local_disk_size.is_some();

    let mut retry = false;
    for candidate in candidates {
        let raw = match read_mediainfo_candidate(&candidate).await {
            SidecarReadOutcome::Bytes(bytes) => bytes,
            SidecarReadOutcome::Skip => continue,
            SidecarReadOutcome::Retry => {
                retry = true;
                continue;
            }
            SidecarReadOutcome::TimedOut => return SidecarLookup::Retry,
        };
        let result = match parse::parse_for_content(&raw, resolved_target, content) {
            Ok(result) => result,
            Err(reason) => {
                tracing::warn!(
                    path = %candidate.display(),
                    %reason,
                    "Ignoring invalid mediainfo sidecar; falling back to probe"
                );
                continue;
            }
        };
        if !local_size_checked {
            local_size_checked = true;
            local_disk_size = match sidecar_read_io(local_media_size(media_path)).await {
                Ok(size) => size,
                Err(error) if error.kind() == io::ErrorKind::TimedOut => {
                    return SidecarLookup::Retry;
                }
                Err(_) => None,
            };
        }
        if let (Some(disk_size), Some(cached_size)) = (
            local_disk_size,
            result.source_info.size.filter(|size| *size > 0),
        ) && disk_size != cached_size
        {
            tracing::debug!(
                path = %candidate.display(),
                disk_size,
                cached_size,
                "Ignoring stale mediainfo sidecar after local file size change"
            );
            continue;
        }
        return SidecarLookup::Found(Box::new(result));
    }
    if retry {
        SidecarLookup::Retry
    } else {
        SidecarLookup::Missing
    }
}

static MUTATIONS: LazyLock<KeyedAsyncLocks<PathBuf>> = LazyLock::new(KeyedAsyncLocks::default);

// Normalize the lock key lexically. The mirror directories and target may
// not exist yet, and the OS must still resolve the original path for I/O.
fn mutation_key(target: &Path) -> io::Result<PathBuf> {
    let mut key = PathBuf::new();
    for component in std::path::absolute(target)?.components() {
        if component == std::path::Component::ParentDir {
            key.pop();
        } else {
            key.push(component);
        }
    }
    Ok(key)
}

async fn mutate_sidecar(
    target: &Path,
    operation: impl FnOnce(&Path) -> io::Result<()> + Send + 'static,
) -> io::Result<()> {
    let guard = MUTATIONS.lock_for(mutation_key(target)?).lock_owned().await;
    let target = target.to_owned();
    // Cancelling the caller drops only the join handle. The blocking worker
    // owns the lock through the syscall and any temporary file cleanup.
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        operation(&target)
    })
    .await?
}

// runtime-guard: allow-blocking(spawn_blocking via mutate_sidecar)
fn remove_sidecar(target: &Path) -> io::Result<()> {
    std::fs::remove_file(target)
}

// runtime-guard: allow-blocking(spawn_blocking via mutate_sidecar)
fn stage_sidecar(
    target: &Path,
    create_parent: bool,
    bytes: &[u8],
) -> io::Result<tempfile::TempPath> {
    let parent = target.parent().ok_or(io::ErrorKind::InvalidInput)?;
    if create_parent {
        std::fs::create_dir_all(parent)?;
    }
    let mut builder = tempfile::Builder::new();
    builder.prefix(".linlang-").suffix(".tmp");
    #[cfg(unix)]
    {
        // Preserve create_new's normal file mode subject to the process umask.
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o666));
    }
    let mut file = builder.tempfile_in(parent)?;
    file.write_all(bytes)?;
    file.flush()?;
    Ok(file.into_temp_path())
}

/// Remove any centrally mirrored `-mediainfo.json` sidecar for `media_path`
/// under `{data_dir}/mediainfo/...` (e.g. when a file is replaced or deleted).
pub async fn delete_central_mediainfo_sidecar(data_dir: &Path, media_path: &Path) {
    let Some(path) = central_mediainfo_sidecar_path(data_dir, media_path) else {
        return;
    };
    if let Err(error) = mutate_sidecar(&path, remove_sidecar).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(
            path = %path.display(),
            %error,
            "Failed to remove stale central mediainfo sidecar"
        );
    }
}

/// Acquire the same path owner used by deletion before checking the observed
/// content in PostgreSQL. A replacement racing a committed write can only
/// remove that mirror after publication. No database lock spans file I/O.
pub(super) struct Mirror {
    target: PathBuf,
    create_parent: bool,
    guard: tokio::sync::OwnedMutexGuard<()>,
    media_path: PathBuf,
}

impl Mirror {
    pub(super) async fn prepare(
        mode: emby_core::settings::MediaInfoPersistMode,
        data_dir: &Path,
        media_path: &Path,
    ) -> io::Result<Option<Self>> {
        use emby_core::settings::MediaInfoPersistMode;
        let target = match mode {
            MediaInfoPersistMode::Off => return Ok(None),
            MediaInfoPersistMode::Central => central_mediainfo_sidecar_path(data_dir, media_path),
            MediaInfoPersistMode::Alongside => media_path
                .parent()
                .and_then(|parent| sidecar_file_name(media_path).map(|name| parent.join(name))),
        };
        let Some(target) = target else {
            return Ok(None);
        };
        let guard = MUTATIONS
            .lock_for(mutation_key(&target)?)
            .lock_owned()
            .await;
        Ok(Some(Self {
            target,
            create_parent: mode == MediaInfoPersistMode::Central,
            guard,
            media_path: media_path.to_owned(),
        }))
    }

    pub(super) async fn publish(
        self,
        probe_result: &ProbeResult,
        content: (i64, i64),
    ) -> io::Result<PathBuf> {
        let media_path = &self.media_path;
        // Never persist raw remote STRM URLs (which may contain expiring signed
        // query tokens or embedded credentials) into `-mediainfo.json` files.
        // On read, `parse_emby_media_source_sidecar` always binds `path` and
        // `protocol` from the live `resolved_target`.
        let mut sanitized_source = probe_result.source_info.clone();
        sanitized_source.path = Some(media_path.to_string_lossy().into_owned());
        sanitized_source.protocol = Some(MediaProtocol::File);
        sanitized_source.is_remote = is_strm_path(media_path);

        let payload = serde_json::json!([{
            "LinlangContent": content,
            "MediaSourceInfo": &sanitized_source
        }]);
        let bytes = serde_json::to_vec_pretty(&payload)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;

        tokio::task::spawn_blocking(move || {
            let Self {
                target,
                create_parent,
                guard: _guard,
                ..
            } = self;
            // On rename failure, drop the returned TempPath here, under the lock.
            stage_sidecar(&target, create_parent, &bytes)?
                .persist(&target)
                .map_err(|e| e.error)?;
            Ok(target)
        })
        .await?
    }
}

#[cfg(test)]
pub(super) async fn persist_mediainfo_sidecar(
    mode: emby_core::settings::MediaInfoPersistMode,
    data_dir: &Path,
    media_path: &Path,
    probe_result: &ProbeResult,
) -> io::Result<Option<PathBuf>> {
    let Some(mirror) = Mirror::prepare(mode, data_dir, media_path).await? else {
        return Ok(None);
    };
    mirror.publish(probe_result, (1, 0)).await.map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use emby_core::settings::MediaInfoPersistMode;
    use tokio::sync::oneshot;

    fn sample() -> io::Result<ProbeResult> {
        parse_mediainfo_sidecar(
            br#"{"MediaStreams":[{"Index":0,"Type":"Video","Codec":"h264"}]}"#,
            "movie.mkv",
        )
        .map_err(io::Error::other)
    }

    #[tokio::test]
    async fn persist_and_delete_queue_in_order_for_the_same_target() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let media = Path::new("movie.mkv");
        let target = central_mediainfo_sidecar_path(root.path(), media)
            .ok_or(io::ErrorKind::InvalidInput)?;
        let sample = sample()?;

        // Hold the FIFO lock so both public operations queue before either runs.
        let lock = MUTATIONS.lock_for(mutation_key(&target)?);
        let held = lock.lock().await;
        let persist =
            persist_mediainfo_sidecar(MediaInfoPersistMode::Central, root.path(), media, &sample);
        let delete = delete_central_mediainfo_sidecar(root.path(), media);
        tokio::pin!(persist, delete);
        assert!(futures_util::poll!(&mut persist).is_pending());
        assert!(futures_util::poll!(&mut delete).is_pending());
        drop(held);

        let (written, ()) = tokio::join!(persist, delete);
        assert_eq!(written?.as_ref(), Some(&target));
        assert_eq!(std::fs::read_dir(root.path().join("mediainfo"))?.count(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn dropped_caller_cannot_release_a_staged_rename() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let target = root.path().join("movie-mediainfo.json");
        let alias = root.path().join("child/../movie-mediainfo.json");
        std::fs::create_dir(root.path().join("child"))?;
        let (staged, ready) = oneshot::channel();
        let (release, resume) = oneshot::channel();
        let mut caller = Box::pin(mutate_sidecar(&alias, move |path| {
            let temp = stage_sidecar(path, false, b"first")?;
            assert!(staged.send(temp.to_path_buf()).is_ok());
            resume.blocking_recv().map_err(io::Error::other)?;
            temp.persist(path).map_err(|e| e.error)
        }));
        assert!(futures_util::poll!(&mut caller).is_pending());
        let temporary = ready.await.map_err(io::Error::other)?;
        drop(caller);

        let lock = MUTATIONS.lock_for(mutation_key(&target)?);
        assert!(lock.try_lock().is_err());
        assert_eq!(std::fs::read(&temporary)?, b"first");
        let second = mutate_sidecar(&target, remove_sidecar);
        tokio::pin!(second);
        assert!(futures_util::poll!(&mut second).is_pending());
        assert!(release.send(()).is_ok());
        second.await?;
        assert!(!target.try_exists()?);
        assert!(!temporary.try_exists()?);
        Ok(())
    }

    #[tokio::test]
    async fn failed_rename_cleans_up_before_the_next_mutation() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let media = Path::new("movie.mkv");
        let target = central_mediainfo_sidecar_path(root.path(), media)
            .ok_or(io::ErrorKind::InvalidInput)?;
        std::fs::create_dir_all(&target)?;
        let sample = sample()?;
        let persist =
            persist_mediainfo_sidecar(MediaInfoPersistMode::Central, root.path(), media, &sample);
        let check = mutate_sidecar(&target, |path| {
            assert_eq!(
                std::fs::read_dir(path.parent().ok_or(io::ErrorKind::InvalidInput)?)?.count(),
                1
            );
            assert!(path.is_dir());
            Ok(())
        });
        let (failed, checked) = tokio::join!(biased; persist, check);
        assert!(failed.is_err());
        checked
    }

    #[tokio::test(start_paused = true)]
    async fn sidecar_reads_keep_their_own_deadline() {
        use std::time::Duration;

        let start = tokio::time::Instant::now();
        let read = sidecar_read_io::<()>(std::future::pending());
        tokio::pin!(read);
        assert!(futures_util::poll!(&mut read).is_pending());
        tokio::time::advance(Duration::from_secs(14)).await;
        assert!(futures_util::poll!(&mut read).is_pending());
        // The paused clock advances to the timer's next tick.
        assert!(matches!(read.await, Err(error) if error.kind() == io::ErrorKind::TimedOut));
        assert_eq!(start.elapsed().as_secs(), 15);
    }
}
