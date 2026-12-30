use super::*;
use emby_scanner::scanner::named_image_type;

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

#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_local_images(
    pool: &PgPool,
    item_id: i64,
    media_type: MediaType,
    media_path: Option<&Path>,
    local_image_paths: &[PathBuf],
    replace_local_image_paths: &[PathBuf],
    image_tags: &mut HashMap<String, String>,
    backdrop_tags: &mut Vec<String>,
) -> anyhow::Result<bool> {
    let candidates = local_artwork_candidates(
        media_type,
        media_path,
        local_image_paths,
        replace_local_image_paths,
        |kind| image_tags.contains_key(kind),
        backdrop_tags.len(),
    );
    if candidates.is_empty() {
        return Ok(false);
    }
    let Some(entity_id) = entity_id_for_version(pool, item_id).await? else {
        return Ok(false);
    };
    let mut staged = Vec::with_capacity(candidates.len());
    for (image_type, path) in candidates {
        let (tag, size) = compute_tag(path).await?;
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
    // The suffix orders new files only. A user may have reordered existing images.
    staged.sort_by_key(|image| backdrop_number(Path::new(&image.path)));
    let Some((tags, backdrops)) = emby_db::repo::images::publish_local_images(
        pool,
        entity_id,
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

async fn parent_has_multiple_videos(media_path: &Path) -> bool {
    let Some(parent) = media_path.parent() else {
        return false;
    };
    let Ok(mut entries) = tokio::fs::read_dir(parent).await else {
        return false;
    };
    let mut video_count = 0usize;
    while let Ok(Some(entry)) = entries.next_entry().await {
        if emby_scanner::formats::is_media_file(&entry.path()) {
            video_count += 1;
            if video_count >= 2 {
                return true;
            }
        }
    }
    false
}

pub(super) async fn save_local_artwork_copy(
    media_path: Option<&Path>,
    item_type: &str,
    image_type: &str,
    image_index: i32,
    blob_path: &Path,
    format: &str,
    overwrite: bool,
) {
    let Some(media_path) = media_path else {
        return;
    };
    let is_directory = tokio::fs::metadata(media_path)
        .await
        .map(|meta| meta.is_dir())
        .unwrap_or(false);
    let shared_movie_folder = if !is_directory
        && !item_type.eq_ignore_ascii_case("Series")
        && !item_type.eq_ignore_ascii_case("Season")
        && !item_type.eq_ignore_ascii_case("Episode")
    {
        parent_has_multiple_videos(media_path).await
    } else {
        false
    };
    let Some(dest) = local_artwork_destination(
        media_path,
        item_type,
        image_type,
        image_index,
        format,
        is_directory,
        shared_movie_folder,
    ) else {
        return;
    };
    if !overwrite && tokio::fs::try_exists(&dest).await.unwrap_or(false) {
        return;
    }
    let bytes = match tokio::fs::read(blob_path).await {
        Ok(bytes) => bytes,
        Err(error) => {
            warn!(
                src = %blob_path.display(),
                %error,
                "Cannot read cached artwork blob for local folder export"
            );
            return;
        }
    };
    write_artwork_copy(&dest, &bytes, overwrite).await;
}

pub(super) async fn write_artwork_copy(dest: &Path, bytes: &[u8], overwrite: bool) {
    let result = if overwrite {
        emby_scanner::atomic_write_bytes(dest, bytes, "artwork").await
    } else {
        emby_scanner::create_sidecar_if_absent(dest, bytes).await
    };
    if let Err(error) = result {
        warn!(dest = %dest.display(), %error, "Cannot save local artwork copy alongside media file");
    }
}

/// 计算图片文件的 tag
const MAX_LOCAL_IMAGE_HASH_BYTES: u64 = 32 * 1024 * 1024;

pub(super) async fn compute_tag(path: &Path) -> std::io::Result<(String, u64)> {
    use sha2::{Digest, Sha256};
    use std::hash::{DefaultHasher, Hash, Hasher};
    use tokio::io::AsyncReadExt;

    let meta = tokio::fs::metadata(path).await?;
    if !meta.is_file() || meta.len() == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Expected a non-empty artwork file",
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
    let mut file = tokio::fs::File::open(path).await?.take(meta.len() + 1);
    let mut hasher = Sha256::new();
    let mut buf = vec![0_u8; 16 * 1024];
    let mut total = 0;
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        total += n as u64;
        hasher.update(&buf[..n]);
    }
    if total != meta.len() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Artwork size changed during read",
        ));
    }
    Ok((hex::encode(&hasher.finalize()[..8]), total))
}
