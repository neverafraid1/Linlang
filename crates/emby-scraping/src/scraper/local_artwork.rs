use super::*;
use emby_core::concurrency::until_cancelled;
use emby_metadata::images::{MAX_STORED_IMAGE_BYTES, authorized_artwork_path, open_artwork};
use emby_scanner::scanner::named_image_type;
use std::{
    io::{self, Read},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{Semaphore, watch};

static LOCAL_READS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(8)));
const READ_DEADLINE: Duration = Duration::from_secs(15);

/// Admission and OS reads share one deadline. On cancellation the blocking
/// worker retains its permit, even when the mount never returns.
async fn bounded_read<T: Send + 'static>(
    gate: Arc<Semaphore>,
    deadline: Duration,
    cancel: Option<&watch::Receiver<bool>>,
    shutdown: Option<&watch::Receiver<bool>>,
    read: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> ProviderResult<T> {
    let work = async move {
        let permit = gate.acquire_owned().await.map_err(io::Error::other)?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            read()
        })
        .await
        .map_err(io::Error::other)?
    };
    until_cancelled(
        shutdown,
        until_cancelled(cancel, tokio::time::timeout(deadline, work)),
    )
    .await
    .flatten()
    .ok_or_else(|| MetadataError::Cancelled("Local artwork read cancelled".into()))?
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Local artwork read timed out"))?
    .map_err(MetadataError::IoError)
}

impl ScrapeSession<'_> {
    async fn read_artwork<T: Send + 'static>(
        &self,
        read: impl FnOnce() -> io::Result<T> + Send + 'static,
    ) -> ProviderResult<T> {
        bounded_read(
            LOCAL_READS.clone(),
            READ_DEADLINE,
            self.local_cancel_rx,
            self.shutdown_rx,
            read,
        )
        .await
    }

    async fn library_roots(&self) -> anyhow::Result<Arc<[PathBuf]>> {
        let roots = self
            .library_roots
            .get_or_try_init(|| async {
                let library = emby_db::repo::libraries::get_by_id(self.pool, self.row.library_id)
                    .await?
                    .ok_or_else(|| emby_db::DbError::NotFound("Artwork library".into()))?;
                let paths: Vec<PathBuf> = serde_json::from_value(library.paths)?;
                if paths.is_empty() || paths.iter().any(|path| !path.is_absolute()) {
                    anyhow::bail!(
                        "Invalid artwork library roots for library {}",
                        self.row.library_id
                    );
                }
                Ok::<Arc<[PathBuf]>, anyhow::Error>(Arc::from(paths))
            })
            .await?;
        Ok(Arc::clone(roots))
    }
}

/// Scans fill missing artwork. A watcher can also request an update to a
/// specific existing file. Only backdrops have multiple local slots.
pub(crate) fn local_artwork_candidates<'a>(
    media_type: MediaType,
    media_path: Option<&Path>,
    paths: &'a [PathBuf],
    replacements: &[PathBuf],
    has_image: impl Fn(&str) -> bool,
    stored_backdrops: usize,
) -> Vec<(&'static str, &'a PathBuf)> {
    let mut candidates = Vec::new();
    let mut backdrops = 0;
    for path in paths {
        let Some(kind) = local_image_type(media_type, media_path, path) else {
            continue;
        };
        if kind == "Backdrop" {
            backdrops += 1;
        } else if has_image(kind) && !replacements.contains(path) {
            continue;
        }
        candidates.push((kind, path));
    }
    if backdrops <= stored_backdrops {
        candidates.retain(|(kind, path)| *kind != "Backdrop" || replacements.contains(path));
    }
    candidates
}

fn backdrop_number(path: &Path) -> u32 {
    let stem = path
        .file_stem()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    let prefix = stem.trim_end_matches(|c: char| c.is_ascii_digit());
    stem[prefix.len()..].parse().unwrap_or(0)
}

const ARTWORK_SIZE_CHANGED_MSG: &str = "Artwork size changed during read";

enum LocalImageErrorDisposition {
    Skip(&'static str),
    Fail(MetadataError),
}

fn classify_local_image_error(path: &Path, error: std::io::Error) -> LocalImageErrorDisposition {
    match error.kind() {
        std::io::ErrorKind::NotFound => LocalImageErrorDisposition::Skip("missing local artwork"),
        std::io::ErrorKind::InvalidData => {
            if error.to_string().contains(ARTWORK_SIZE_CHANGED_MSG) {
                LocalImageErrorDisposition::Fail(MetadataError::IoError(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    format!("{ARTWORK_SIZE_CHANGED_MSG}: {}", path.display()),
                )))
            } else {
                LocalImageErrorDisposition::Skip("empty or invalid local artwork")
            }
        }
        _ => LocalImageErrorDisposition::Fail(MetadataError::IoError(error)),
    }
}

pub(super) async fn apply_local_images(
    session: &ScrapeSession<'_>,
    image_tags: &mut HashMap<String, String>,
    backdrop_tags: &mut Vec<String>,
) -> anyhow::Result<bool> {
    let item_id = session.item_id;
    let replace_local_image_paths = &session.options.replace_local_image_paths;
    let candidates = local_artwork_candidates(
        session.media_type,
        session.media_path,
        session.local_image_paths,
        replace_local_image_paths,
        |kind| image_tags.contains_key(kind),
        backdrop_tags.len(),
    );
    if candidates.is_empty() {
        return Ok(false);
    }
    let roots = session.library_roots().await?;
    let mut staged = Vec::with_capacity(candidates.len());
    for (image_type, path) in candidates {
        let source = path.clone();
        let allowed = Arc::clone(&roots);
        let (tag, size) = match session
            .read_artwork(move || compute_tag_blocking(&source, &allowed))
            .await
        {
            Ok(pair) => pair,
            Err(MetadataError::IoError(error)) => match classify_local_image_error(path, error) {
                LocalImageErrorDisposition::Skip(reason) => {
                    warn!(
                        item_id,
                        image_type,
                        path = %path.display(),
                        reason,
                        "Skipping unusable local sidecar artwork"
                    );
                    continue;
                }
                LocalImageErrorDisposition::Fail(err) => return Err(err.into()),
            },
            Err(error) => return Err(error.into()),
        };
        if image_type != "Backdrop" && image_tags.get(image_type) == Some(&tag) {
            continue;
        }
        staged.push(StagedImage {
            reused_blob: false,
            image_type: image_type.to_owned(),
            image_index: 0,
            path: path.to_string_lossy().into_owned(),
            tag,
            width: None,
            height: None,
            size: Some(i64::try_from(size)?),
            format: path
                .extension()
                .and_then(|e| e.to_str())
                .unwrap_or("jpg")
                .to_lowercase(),
        });
    }
    if staged.is_empty() {
        return Ok(false);
    }
    // The suffix orders new files only. A user may have reordered existing images.
    // Revalidate live version ownership and stored path atomically inside the
    // publication transaction under entity, version and queue locks so
    // a concurrent rename, detach, or re-identification cannot publish obsolete
    // sidecar artwork onto a moved item.
    staged.sort_by_key(|image| backdrop_number(Path::new(&image.path)));
    let Some((tags, backdrops)) = emby_db::repo::images::publish_local_images(
        session.pool,
        session.observed_identity.entity_id,
        Some((item_id, session.expected_version_path)),
        Some(&session.observed_identity),
        Some(&session.queue_settlement),
        &staged,
        replace_local_image_paths,
    )
    .await?
    else {
        return Ok(false);
    };
    *image_tags = tags;
    *backdrop_tags = backdrops;
    Ok(true)
}

pub fn local_image_type(
    media_type: MediaType,
    media_path: Option<&Path>,
    image_path: &Path,
) -> Option<&'static str> {
    let stem = image_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    let media_stem = media_path
        .and_then(|p| p.file_stem())
        .and_then(|s| s.to_str())
        .map(|s| s.to_ascii_lowercase());

    if media_stem.as_deref() == Some(stem.as_str()) {
        return Some("Primary");
    }

    if let Some(media_stem) = media_stem
        && let Some(suffix) = stem.strip_prefix(&media_stem)
        && let Some(suffix) = suffix.strip_prefix(['-', '.'])
    {
        let image_type = named_image_type(suffix);
        if media_type == MediaType::Episode && image_type == Some("Thumb") {
            return Some("Primary");
        }
        return image_type;
    }
    named_image_type(&stem)
}

pub(super) fn local_artwork_destination(
    media_path: &Path,
    item_type: &str,
    image_type: &str,
    image_index: i32,
    format: &str,
    is_directory: bool,
    shared_movie_folder: bool,
) -> Option<PathBuf> {
    let ext = format.trim().trim_start_matches('.');
    let ext = if ext.is_empty() { "jpg" } else { ext };
    if item_type.eq_ignore_ascii_case("Episode") {
        let parent = media_path.parent()?;
        if image_type.eq_ignore_ascii_case("Primary") {
            let stem = media_path.file_stem()?.to_str()?;
            return Some(parent.join(format!("{stem}-thumb.{ext}")));
        }
        return None;
    }
    let is_folder_target = is_directory
        || item_type.eq_ignore_ascii_case("Series")
        || item_type.eq_ignore_ascii_case("Season");
    let target_dir = if is_folder_target {
        media_path
    } else {
        media_path.parent()?
    };
    let base_name = match image_type {
        "Primary" => format!("poster.{ext}"),
        "Backdrop" => {
            if image_index <= 0 {
                format!("fanart.{ext}")
            } else {
                format!("fanart{image_index}.{ext}")
            }
        }
        "Logo" => format!("clearlogo.{ext}"),
        "Thumb" => format!("landscape.{ext}"),
        "Banner" => format!("banner.{ext}"),
        "Disc" => format!("disc.{ext}"),
        "Art" => format!("clearart.{ext}"),
        _ => return None,
    };
    let file_name = if !is_folder_target && shared_movie_folder {
        let stem = media_path.file_stem()?.to_str()?;
        format!("{stem}-{base_name}")
    } else {
        base_name
    };
    Some(target_dir.join(file_name))
}

// runtime-guard: allow-blocking(spawn_blocking-artwork-directory)
fn parent_has_multiple_videos(media_path: &Path) -> io::Result<bool> {
    let Some(parent) = media_path.parent() else {
        return Ok(false);
    };
    let mut videos = 0;
    for entry in std::fs::read_dir(parent)? {
        if emby_scanner::formats::is_media_file(&entry?.path()) {
            videos += 1;
            if videos == 2 {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

struct CopyRequest {
    media: PathBuf,
    item_type: String,
    image_type: String,
    index: i32,
    format: String,
    overwrite: bool,
    blob: PathBuf,
    cache: PathBuf,
    roots: Arc<[PathBuf]>,
}

impl CopyRequest {
    // runtime-guard: allow-blocking(spawn_blocking-artwork-copy-preparation)
    fn prepare(self) -> io::Result<Option<(PathBuf, Vec<u8>)>> {
        if !self.format.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let media = authorized_artwork_path(&self.media, &self.roots)?;
        let directory = std::fs::metadata(&media)?.is_dir();
        let shared = !directory
            && !["Series", "Season", "Episode"]
                .iter()
                .any(|kind| self.item_type.eq_ignore_ascii_case(kind))
            && parent_has_multiple_videos(&media)?;
        let Some(dest) = local_artwork_destination(
            &self.media,
            &self.item_type,
            &self.image_type,
            self.index,
            &self.format,
            directory,
            shared,
        ) else {
            return Ok(None);
        };
        let parent = authorized_artwork_path(
            dest.parent().ok_or(io::ErrorKind::InvalidInput)?,
            &self.roots,
        )?;
        let dest = parent.join(dest.file_name().ok_or(io::ErrorKind::InvalidInput)?);
        match std::fs::symlink_metadata(&dest) {
            Ok(meta) if !meta.is_file() => return Err(io::ErrorKind::PermissionDenied.into()),
            Ok(_) if !self.overwrite => return Ok(None),
            Ok(_) => (),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error),
        }
        let (file, length) = open_artwork(&self.blob, &[self.cache])?;
        if length > MAX_STORED_IMAGE_BYTES {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut bytes = Vec::with_capacity(length as usize);
        file.take(length + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 != length {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                ARTWORK_SIZE_CHANGED_MSG,
            ));
        }
        Ok(Some((dest, bytes)))
    }
}

pub(super) async fn save_local_artwork_copy_verified(
    session: &ScrapeSession<'_>,
    image_type: &str,
    image_index: i32,
    blob_path: &Path,
    format: &str,
    expected_entity_slot_tag: Option<(i64, &str)>,
) -> anyhow::Result<()> {
    let Some(media) = session.media_path else {
        return Ok(());
    };
    let overwrite = session.options.replace_images;
    let request = CopyRequest {
        media: media.to_owned(),
        item_type: session.item_type.to_owned(),
        image_type: image_type.to_owned(),
        index: image_index,
        format: format.to_owned(),
        overwrite,
        blob: blob_path.to_owned(),
        cache: session.cache_dir.to_owned(),
        roots: session.library_roots().await?,
    };
    if let Some((dest, bytes)) = session.read_artwork(move || request.prepare()).await? {
        let verifier =
            expected_entity_slot_tag
                .filter(|_| overwrite)
                .map(|(entity_id, expected_tag)| {
                    move || async move {
                        if !session.verify_sidecar_export_snapshot().await? {
                            return Ok(false);
                        }
                        emby_db::repo::scrape_tracking::entity_image_slot_matches_tag(
                            session.pool,
                            entity_id,
                            image_type,
                            image_index,
                            expected_tag,
                        )
                        .await
                        .map_err(anyhow::Error::from)
                    }
                });
        // Atomic publication retains the scanner's path lock and temp guard
        // until the OS completes. It is never part of the read deadline.
        let written = publish_artwork_copy_with_verifier(&dest, bytes, overwrite, verifier).await?;
        if !written {
            info!(
                item_id = session.item_id,
                entity_id = session.observed_identity.entity_id,
                image_type,
                image_index,
                path = %dest.display(),
                "Skipping local artwork overwrite because entity snapshot or image slot tag changed concurrently"
            );
        }
    }
    Ok(())
}

pub(super) async fn publish_artwork_copy_with_verifier<V, VFut>(
    dest: &Path,
    bytes: Vec<u8>,
    overwrite: bool,
    verify_overwrite: Option<V>,
) -> anyhow::Result<bool>
where
    V: FnOnce() -> VFut,
    VFut: std::future::Future<Output = anyhow::Result<bool>>,
{
    if overwrite && let Some(verify) = verify_overwrite {
        let lock = emby_scanner::sidecar::lock_sidecar_path(dest)
            .await
            .map_err(MetadataError::IoError)?;
        if !verify().await? {
            return Ok(false);
        }
        emby_scanner::sidecar::publish_with_held_lock(
            lock,
            dest,
            bytes,
            emby_scanner::sidecar::PublishMode::Replace,
        )
        .await
        .map_err(MetadataError::IoError)?;
        return Ok(true);
    }
    write_artwork_copy(dest, bytes, overwrite)
        .await
        .map_err(MetadataError::IoError)?;
    Ok(true)
}

pub(super) async fn write_artwork_copy(
    dest: &Path,
    bytes: impl Into<Vec<u8>>,
    overwrite: bool,
) -> std::io::Result<()> {
    if overwrite {
        emby_scanner::atomic_write_bytes(dest, bytes, "artwork").await
    } else {
        emby_scanner::create_sidecar_if_absent(dest, bytes).await
    }
}

/// 计算图片文件的 tag
const MAX_LOCAL_IMAGE_HASH_BYTES: u64 = 32 * 1024 * 1024;

#[cfg(test)]
pub(super) async fn compute_tag(path: &Path) -> io::Result<(String, u64)> {
    let path = path.to_owned();
    let root = path.parent().ok_or(io::ErrorKind::InvalidInput)?.to_owned();
    bounded_read(LOCAL_READS.clone(), READ_DEADLINE, None, None, move || {
        compute_tag_blocking(&path, &[root])
    })
    .await
    .map_err(|err| match err {
        MetadataError::IoError(error) => error,
        other => io::Error::other(other),
    })
}

// runtime-guard: allow-blocking(spawn_blocking-artwork-hashing)
fn compute_tag_blocking(path: &Path, roots: &[PathBuf]) -> io::Result<(String, u64)> {
    use sha2::{Digest, Sha256};
    use std::hash::{DefaultHasher, Hash, Hasher};
    let (file, length) = open_artwork(path, roots)?;
    let meta = file.metadata()?;
    if meta.len() != length {
        return Err(io::Error::new(
            io::ErrorKind::Interrupted,
            ARTWORK_SIZE_CHANGED_MSG,
        ));
    }
    if meta.len() > MAX_LOCAL_IMAGE_HASH_BYTES {
        // Keep the existing bounded-I/O policy for unusually large artwork.
        let mut hash = DefaultHasher::new();
        path.hash(&mut hash);
        meta.len().hash(&mut hash);
        if let Ok(elapsed) = meta.modified()?.duration_since(std::time::UNIX_EPOCH) {
            elapsed.as_nanos().hash(&mut hash);
        }
        return Ok((format!("{:016x}", hash.finish()), meta.len()));
    }
    let mut file = file.take(length + 1);
    let mut hasher = Sha256::new();
    let mut buf = vec![0_u8; 16 * 1024];
    let mut total = 0;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        total += n as u64;
        hasher.update(&buf[..n]);
    }
    if total != meta.len() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            ARTWORK_SIZE_CHANGED_MSG,
        ));
    }
    Ok((hex::encode(&hasher.finalize()[..8]), total))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn copy_rejects_both_source_and_destination_links_before_publication()
    -> anyhow::Result<()> {
        let library = tempfile::tempdir()?;
        let cache = tempfile::tempdir()?;
        let media = library.path().join("Film.mkv");
        let poster = library.path().join("poster.jpg");
        let blob = cache.path().join("original.jpg");
        let linked_blob = cache.path().join("link.jpg");
        tokio::fs::write(&media, b"movie").await?;
        tokio::fs::write(&blob, b"\xff\xd8\xfftest").await?;
        tokio::fs::symlink(&blob, &linked_blob).await?;
        let prepare = |source: &Path| {
            let request = CopyRequest {
                media: media.clone(),
                item_type: "Movie".into(),
                image_type: "Primary".into(),
                index: 0,
                format: "jpg".into(),
                overwrite: true,
                blob: source.to_owned(),
                cache: cache.path().to_owned(),
                roots: Arc::from([library.path().to_owned()]),
            };
            bounded_read(LOCAL_READS.clone(), READ_DEADLINE, None, None, move || {
                request.prepare()
            })
        };
        assert!(prepare(&linked_blob).await.is_err());
        let Some((_, bytes)) = prepare(&blob).await? else {
            anyhow::bail!("authorized original was skipped");
        };
        assert_eq!(bytes, b"\xff\xd8\xfftest");
        tokio::fs::symlink(&media, &poster).await?;
        assert!(prepare(&blob).await.is_err());
        assert_eq!(tokio::fs::read(&media).await?, b"movie");
        Ok(())
    }

    #[tokio::test]
    async fn timeout_is_transient_and_cancelled_worker_keeps_admission() -> anyhow::Result<()> {
        let gate = Arc::new(Semaphore::new(1));
        let (started, entered) = tokio::sync::oneshot::channel();
        let (release, paused) = tokio::sync::oneshot::channel();
        let (cancel, rx) = watch::channel(false);
        let worker = bounded_read(gate.clone(), READ_DEADLINE, Some(&rx), None, move || {
            let _ = started.send(());
            paused.blocking_recv().map_err(io::Error::other)
        });
        tokio::pin!(worker);
        assert!(futures_util::poll!(&mut worker).is_pending());
        entered.await?;
        cancel.send_replace(true);
        assert!(matches!(worker.await, Err(MetadataError::Cancelled(_))));
        assert_eq!(gate.available_permits(), 0);
        let timed = bounded_read(gate.clone(), Duration::ZERO, None, None, || Ok(())).await;
        let _ = release.send(());
        assert!(timed.is_err_and(|error| error.is_retryable()));
        let _permit = gate.acquire().await?;
        Ok(())
    }

    #[tokio::test]
    async fn local_image_error_classification_skips_missing_and_empty_but_keeps_midwrite_and_permission_errors()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let missing = dir.path().join("missing.jpg");
        let empty = dir.path().join("empty.jpg");
        let subdir = dir.path().join("subdir.jpg");
        tokio::fs::write(&empty, b"").await?;
        tokio::fs::create_dir(&subdir).await?;

        let Err(missing_err) = compute_tag(&missing).await else {
            anyhow::bail!("missing sidecar must return NotFound from compute_tag");
        };
        assert_eq!(missing_err.kind(), std::io::ErrorKind::NotFound);
        assert!(matches!(
            classify_local_image_error(&missing, missing_err),
            LocalImageErrorDisposition::Skip(_)
        ));

        let Err(empty_err) = compute_tag(&empty).await else {
            anyhow::bail!("empty sidecar must return InvalidData from compute_tag");
        };
        assert_eq!(empty_err.kind(), std::io::ErrorKind::InvalidData);
        assert!(matches!(
            classify_local_image_error(&empty, empty_err),
            LocalImageErrorDisposition::Skip(_)
        ));

        let Err(dir_err) = compute_tag(&subdir).await else {
            anyhow::bail!("directory sidecar must return NotFound from compute_tag");
        };
        assert_eq!(dir_err.kind(), std::io::ErrorKind::NotFound);
        assert!(matches!(
            classify_local_image_error(&subdir, dir_err),
            LocalImageErrorDisposition::Skip(_)
        ));

        let mid_write_err =
            std::io::Error::new(std::io::ErrorKind::InvalidData, ARTWORK_SIZE_CHANGED_MSG);
        match classify_local_image_error(&empty, mid_write_err) {
            LocalImageErrorDisposition::Fail(meta_err) => {
                assert!(
                    meta_err.is_retryable(),
                    "mid-write size change must be classified as retryable"
                );
            }
            _ => anyhow::bail!("mid-write size change must produce Fail disposition"),
        }

        let timed_out_err = std::io::Error::new(std::io::ErrorKind::TimedOut, "fuse timeout");
        match classify_local_image_error(&empty, timed_out_err) {
            LocalImageErrorDisposition::Fail(meta_err) => {
                assert!(
                    meta_err.is_retryable(),
                    "transient I/O timeout must be classified as retryable MetadataError::IoError"
                );
            }
            _ => anyhow::bail!("transient timeout must produce Fail disposition"),
        }

        let perm_err = std::io::Error::new(std::io::ErrorKind::PermissionDenied, "denied");
        match classify_local_image_error(&empty, perm_err) {
            LocalImageErrorDisposition::Fail(meta_err) => {
                assert!(
                    !meta_err.is_retryable(),
                    "permission denied must remain non-retryable"
                );
                assert!(matches!(
                    meta_err,
                    MetadataError::IoError(ref io_err)
                        if io_err.kind() == std::io::ErrorKind::PermissionDenied
                ));
            }
            _ => anyhow::bail!("permission error must produce Fail disposition"),
        }
        Ok(())
    }
}
