//! Seek-preview BIF archive generation and disk cache reading.
//!
//! Lives in `emby-media` so both API routes and background video preview
//! workers share the exact same implementation without cross-layer coupling.

use crate::thumbnail;
pub(crate) use crate::thumbnail::*;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use crate::error::{MediaError, MediaResult};
use emby_core::concurrency::KeyedAsyncLocks;
use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

use crate::process::media_command;

const DEFAULT_WIDTH: i32 = 320;
const MIN_WIDTH: i32 = 120;
const MAX_WIDTH: i32 = 640;
const DEFAULT_INTERVAL_SECS: u32 = 10;
const MAX_THUMBNAILS: u32 = 720;
const BIF_TAG_METADATA_CONCURRENCY: usize = 16;
const FFPROBE_DURATION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
const FFMPEG_BIF_EXTRACT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15 * 60);

static BIF_GENERATION_LOCKS: LazyLock<KeyedAsyncLocks<PathBuf>> =
    LazyLock::new(KeyedAsyncLocks::default);
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct BifFrame {
    pub position_ticks: i64,
    pub image_tag: String,
    pub file_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct BifManifest {
    pub width: i32,
    pub interval_ms: u32,
    pub aspect_ratio: Option<f64>,
    pub thumbnails: Vec<BifFrame>,
}

#[derive(Debug, Clone)]
pub struct BifAsset {
    pub manifest: BifManifest,
    pub bif_path: PathBuf,
}

/// Parameters required to generate a cached BIF preview archive for one media item.
pub struct BifGenerateParams<'a> {
    pub cache_dir: &'a Path,
    pub ffmpeg_path: &'a Path,
    pub ffprobe_path: &'a Path,
    pub item_id: i64,
    pub content_revision: i64,
    pub media_input: &'a str,
    pub run_time_ticks: Option<i64>,
    pub width_px: Option<i32>,
    pub height_px: Option<i32>,
    pub requested_width: Option<i32>,
    pub cancel_rx: Option<&'a tokio::sync::watch::Receiver<bool>>,
}

// A queued extraction may start after replacement has cleared the old cache.
// Reuse the original layout only while the source is still the original file.
fn bif_dir(cache_dir: &Path, item_id: i64, revision: i64, width: i32) -> PathBuf {
    let key = if revision == 0 {
        width.to_string()
    } else {
        format!("{width}-{revision}")
    };
    cache_dir.join("bif").join(item_id.to_string()).join(key)
}

/// Read an already-generated BIF asset from the disk cache without invoking FFmpeg.
pub async fn cached_bif_asset_for_item(
    cache_dir: &Path,
    item_id: i64,
    content_revision: i64,
    requested_width: Option<i32>,
) -> Option<BifAsset> {
    let width = normalize_width(requested_width);
    let dir = bif_dir(cache_dir, item_id, content_revision, width);
    let manifest_path = dir.join("manifest.json");
    let bif_path = dir.join("index.bif");
    read_cached_manifest(&manifest_path, &bif_path)
        .await
        .map(|manifest| BifAsset { manifest, bif_path })
}

/// The reference server represents a missing thumbnail set as an otherwise
/// valid empty BIF file. Its fixed ten-second interval is part of the binary
/// header even though no frames are present.
pub fn empty_bif_bytes() -> Vec<u8> {
    let mut data = Vec::with_capacity(72);
    data.extend_from_slice(&[0x89, b'B', b'I', b'F', b'\r', b'\n', 0x1a, b'\n']);
    data.extend_from_slice(&0u32.to_le_bytes());
    data.extend_from_slice(&0u32.to_le_bytes());
    data.extend_from_slice(&(DEFAULT_INTERVAL_SECS * 1000).to_le_bytes());
    data.extend_from_slice(&[0u8; 44]);
    data.extend_from_slice(&u32::MAX.to_le_bytes());
    data.extend_from_slice(&72u32.to_le_bytes());
    data
}

/// Ensure a BIF preview archive exists on disk for the target media item,
/// returning the cached asset immediately if present.
pub async fn ensure_bif_asset_for_item(params: BifGenerateParams<'_>) -> MediaResult<BifAsset> {
    let width = normalize_width(params.requested_width);
    let dir = bif_dir(
        params.cache_dir,
        params.item_id,
        params.content_revision,
        width,
    );
    let manifest_path = dir.join("manifest.json");
    let bif_path = dir.join("index.bif");

    if let Some(manifest) = read_cached_manifest(&manifest_path, &bif_path).await {
        return Ok(BifAsset { manifest, bif_path });
    }

    let lock = BIF_GENERATION_LOCKS.lock_for(dir.clone());
    let _guard = lock.lock().await;
    if let Some(manifest) = read_cached_manifest(&manifest_path, &bif_path).await {
        return Ok(BifAsset { manifest, bif_path });
    }

    generate_bif_asset(params, width, &dir, &manifest_path, &bif_path).await
}

fn normalize_width(width: Option<i32>) -> i32 {
    width
        .filter(|v| *v > 0)
        .unwrap_or(DEFAULT_WIDTH)
        .clamp(MIN_WIDTH, MAX_WIDTH)
}

async fn read_cached_manifest(manifest_path: &Path, bif_path: &Path) -> Option<BifManifest> {
    match tokio::fs::metadata(bif_path).await {
        Ok(meta) if meta.len() == 0 => return None,
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        Err(error) => {
            tracing::warn!(
                path = %bif_path.display(),
                %error,
                "Failed to inspect cached BIF file; regenerating"
            );
            return None;
        }
    }
    let bytes = match tokio::fs::read(manifest_path).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        Err(error) => {
            tracing::warn!(
                path = %manifest_path.display(),
                %error,
                "Failed to read cached BIF manifest; regenerating"
            );
            return None;
        }
    };
    let manifest: BifManifest = match serde_json::from_slice(&bytes) {
        Ok(manifest) => manifest,
        Err(error) => {
            tracing::warn!(
                path = %manifest_path.display(),
                %error,
                "Failed to parse cached BIF manifest; regenerating"
            );
            return None;
        }
    };
    (!manifest.thumbnails.is_empty()).then_some(manifest)
}

async fn generate_bif_asset(
    params: BifGenerateParams<'_>,
    width: i32,
    dir: &Path,
    manifest_path: &Path,
    bif_path: &Path,
) -> MediaResult<BifAsset> {
    if params.cancel_rx.is_some_and(|rx| *rx.borrow()) {
        return Err(MediaError::InternalError("BIF extraction cancelled".into()));
    }
    let protocol_whitelist = crate::strm::input_protocol_whitelist(params.media_input)
        .map_err(MediaError::ValidationError)?;
    tokio::fs::create_dir_all(dir).await.map_err(|e| {
        MediaError::IoError(std::io::Error::new(
            e.kind(),
            format!("Cannot create BIF cache directory: {e}"),
        ))
    })?;
    clear_generated_frames(dir).await?;

    let known = params
        .run_time_ticks
        .filter(|ticks| *ticks > 0)
        .map(|ticks| ticks as f64 / 10_000_000.0);
    let (duration_secs, is_hdr) = probe_duration_and_hdr(
        params.ffprobe_path,
        params.media_input,
        protocol_whitelist,
        params.cancel_rx,
        known,
    )
    .await?;
    if duration_secs <= 0.0 {
        return Err(MediaError::NotFound(
            "Cannot determine video duration".into(),
        ));
    }

    let interval_secs = choose_interval_secs(duration_secs);
    let staging_dir = dir.join(format!(".frames-{}", Uuid::new_v4().simple()));
    tokio::fs::create_dir_all(&staging_dir)
        .await
        .map_err(MediaError::IoError)?;

    let build_result = async {
        run_ffmpeg_thumbnail_extract(
            params.ffmpeg_path,
            params.media_input,
            protocol_whitelist,
            &staging_dir,
            width,
            interval_secs,
            is_hdr,
            params.cancel_rx,
        )
        .await?;

        let (frames, sizes) = collect_frames(&staging_dir, interval_secs).await?;
        if frames.is_empty() {
            return Err(MediaError::NotFound(
                "No seek thumbnails were generated".into(),
            ));
        }

        let aspect_ratio = params
            .width_px
            .zip(params.height_px)
            .and_then(|(w, h)| (h > 0).then_some(w as f64 / h as f64));
        let manifest = BifManifest {
            width,
            interval_ms: interval_secs * 1000,
            aspect_ratio,
            thumbnails: frames,
        };
        write_bif_file(bif_path, &manifest, &staging_dir, &sizes).await?;
        write_manifest_file(manifest_path, &manifest).await?;

        Ok(BifAsset {
            manifest,
            bif_path: bif_path.to_path_buf(),
        })
    }
    .await;

    // Always clean up raw extracted JPEG frames now that they are packed into
    // `index.bif` (or if extraction failed/cancelled), preventing 2x disk bloat.
    if let Err(error) = tokio::fs::remove_dir_all(&staging_dir).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(
            path = %staging_dir.display(),
            %error,
            "Failed to remove BIF staging frame directory"
        );
    }

    build_result
}

async fn write_manifest_file(manifest_path: &Path, manifest: &BifManifest) -> MediaResult<()> {
    let manifest_bytes = serde_json::to_vec_pretty(manifest)
        .map_err(|e| MediaError::InternalError(format!("Cannot encode BIF manifest: {e}")))?;
    let parent = manifest_path
        .parent()
        .ok_or_else(|| MediaError::InternalError("BIF manifest has no parent directory".into()))?;
    let temporary = parent.join(format!(".manifest-{}.json.tmp", Uuid::new_v4().simple()));
    let write_res = async {
        let mut file = tokio::fs::File::create(&temporary).await?;
        file.write_all(&manifest_bytes).await?;
        file.flush().await?;
        drop(file);
        tokio::fs::rename(&temporary, manifest_path).await
    }
    .await;
    if let Err(error) = write_res {
        let _ = tokio::fs::remove_file(&temporary).await;
        return Err(MediaError::IoError(error));
    }
    Ok(())
}

fn choose_interval_secs(duration_secs: f64) -> u32 {
    let capped = (duration_secs / MAX_THUMBNAILS as f64).ceil() as u32;
    DEFAULT_INTERVAL_SECS.max(capped)
}

async fn clear_generated_frames(dir: &Path) -> MediaResult<()> {
    let mut entries = tokio::fs::read_dir(dir)
        .await
        .map_err(MediaError::IoError)?;
    while let Some(entry) = entries.next_entry().await.map_err(MediaError::IoError)? {
        let path = entry.path();
        let name = path.file_name().and_then(|v| v.to_str()).unwrap_or("");
        // Never remove an existing `index.bif` or `manifest.json` here; both are
        // replaced atomically via `tokio::fs::rename` only after staged extraction succeeds.
        if name.starts_with("frame_") && name.ends_with(".jpg") {
            match tokio::fs::remove_file(&path).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(MediaError::IoError(std::io::Error::new(
                        error.kind(),
                        format!("Cannot remove stale BIF frame {}: {error}", path.display()),
                    )));
                }
            }
        }
    }
    Ok(())
}

async fn probe_duration_and_hdr(
    ffprobe_path: &Path,
    input: &str,
    protocol_whitelist: &str,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
    known: Option<f64>,
) -> MediaResult<(f64, bool)> {
    if cancel_rx.is_some_and(|rx| *rx.borrow()) {
        return Err(MediaError::InternalError("BIF extraction cancelled".into()));
    }
    let mut command = media_command(ffprobe_path);
    command.args(["-protocol_whitelist", protocol_whitelist]);
    thumbnail::apply_remote_input_timeout(&mut command, input);
    if known.is_none() {
        command.arg("-show_format");
    }
    command
        .args([
            "-v",
            "error",
            "-print_format",
            "json",
            "-select_streams",
            "v:0",
            "-show_streams",
            input,
        ])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let output =
        match thumbnail::run_cancellable_output(command, FFPROBE_DURATION_TIMEOUT, cancel_rx)
            .await
            .map_err(|e| MediaError::InternalError(format!("ffprobe failed: {e}")))?
        {
            thumbnail::SubprocessOutcome::Exited(output) => output,
            thumbnail::SubprocessOutcome::TimedOut => {
                return Err(MediaError::GatewayTimeout(
                    "ffprobe timed out reading duration".into(),
                ));
            }
            thumbnail::SubprocessOutcome::Cancelled => {
                return Err(MediaError::InternalError("BIF extraction cancelled".into()));
            }
        };
    if !output.status.success() {
        return Err(thumbnail::format_redacted_process_error(
            "ffprobe duration/HDR probe",
            output.status,
            &output.stderr,
        ));
    }
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).map_err(|error| {
        MediaError::InternalError(format!("ffprobe returned invalid duration JSON: {error}"))
    })?;
    let duration_secs = json
        .get("format")
        .and_then(|f| f.get("duration"))
        .and_then(|v| v.as_str())
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0);
    Ok((
        known.unwrap_or(duration_secs),
        ffprobe_json_has_hdr_video(&json),
    ))
}

#[allow(clippy::too_many_arguments)]
async fn run_ffmpeg_thumbnail_extract_once(
    ffmpeg_path: &Path,
    input: &str,
    protocol_whitelist: &str,
    output_pattern: &Path,
    filter: &str,
    use_vulkan: bool,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
) -> MediaResult<std::process::Output> {
    let mut command = media_command(ffmpeg_path);
    command.args([
        "-hide_banner",
        "-nostdin",
        "-loglevel",
        "error",
        "-threads",
        "1",
        "-filter_threads",
        "1",
        "-protocol_whitelist",
        protocol_whitelist,
    ]);
    thumbnail::configure_vulkan(&mut command, use_vulkan);
    thumbnail::apply_remote_input_timeout(&mut command, input);
    command
        .args([
            "-y",
            "-skip_frame",
            "nokey",
            "-i",
            input,
            "-vf",
            filter,
            "-q:v",
            "5",
        ])
        .arg(output_pattern)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());
    match thumbnail::run_cancellable_output(command, FFMPEG_BIF_EXTRACT_TIMEOUT, cancel_rx)
        .await
        .map_err(|e| {
            MediaError::InternalError(format!("ffmpeg thumbnail extraction failed: {e}"))
        })? {
        thumbnail::SubprocessOutcome::Exited(output) => Ok(output),
        thumbnail::SubprocessOutcome::TimedOut => Err(MediaError::GatewayTimeout(
            "ffmpeg thumbnail extraction timed out".into(),
        )),
        thumbnail::SubprocessOutcome::Cancelled => {
            Err(MediaError::InternalError("BIF extraction cancelled".into()))
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_ffmpeg_thumbnail_extract(
    ffmpeg_path: &Path,
    input: &str,
    protocol_whitelist: &str,
    dir: &Path,
    width: i32,
    interval_secs: u32,
    is_hdr: bool,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
) -> MediaResult<()> {
    if cancel_rx.is_some_and(|rx| *rx.borrow()) {
        return Err(MediaError::InternalError("BIF extraction cancelled".into()));
    }
    let output_pattern = dir.join("frame_%05d.jpg");
    let fps_prefix = format!("fps=1/{interval_secs}");
    let plain_filter = format!("{fps_prefix},scale={width}:-2");

    thumbnail::extract(
        is_hdr,
        width,
        Some(&fps_prefix),
        plain_filter,
        |filter, vulkan, last| {
            let output_pattern = output_pattern.clone();
            async move {
                let output = run_ffmpeg_thumbnail_extract_once(
                    ffmpeg_path,
                    input,
                    protocol_whitelist,
                    &output_pattern,
                    &filter,
                    vulkan,
                    cancel_rx,
                )
                .await?;
                if output.status.success() {
                    return Ok(thumbnail::FilterAttempt::Succeeded);
                }
                if !last && thumbnail::is_retryable_hdr_filter_error(&output.stderr) {
                    clear_generated_frames(dir).await?;
                    return Ok(thumbnail::FilterAttempt::FallbackToNextFilter);
                }
                Err(thumbnail::format_redacted_process_error(
                    "ffmpeg thumbnail extraction",
                    output.status,
                    &output.stderr,
                ))
            }
        },
    )
    .await?;
    Ok(())
}

async fn collect_frames(dir: &Path, interval_secs: u32) -> MediaResult<(Vec<BifFrame>, Vec<u64>)> {
    let mut paths = Vec::new();
    let mut entries = tokio::fs::read_dir(dir)
        .await
        .map_err(MediaError::IoError)?;
    while let Some(entry) = entries.next_entry().await.map_err(MediaError::IoError)? {
        let path = entry.path();
        if path.extension().and_then(|v| v.to_str()) == Some("jpg") {
            paths.push(path);
        }
    }
    paths.sort();

    let entries = stream::iter(paths)
        .map(|path| async move {
            let file_name = path
                .file_name()
                .and_then(|v| v.to_str())
                .unwrap_or("frame.jpg")
                .to_string();
            let meta = tokio::fs::metadata(&path).await?;
            Ok::<_, std::io::Error>((file_name, hash_file_tag(&path, &meta), meta.len()))
        })
        .buffered(BIF_TAG_METADATA_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
    let mut frames = Vec::with_capacity(entries.len());
    let mut sizes = Vec::with_capacity(entries.len());
    for (index, entry) in entries.into_iter().enumerate() {
        let (file_name, image_tag, size) = entry?;
        frames.push(BifFrame {
            position_ticks: index as i64 * interval_secs as i64 * 10_000_000,
            image_tag,
            file_name,
        });
        sizes.push(size);
    }
    Ok((frames, sizes))
}

async fn write_bif_file(
    bif_path: &Path,
    manifest: &BifManifest,
    dir: &Path,
    sizes: &[u64],
) -> MediaResult<()> {
    let parent = bif_path
        .parent()
        .ok_or_else(|| MediaError::InternalError("BIF output has no parent directory".into()))?;
    let temporary = parent.join(format!(".index-{}.bif.tmp", Uuid::new_v4().simple()));
    if let Err(error) = write_bif_file_inner(&temporary, manifest, dir, sizes).await {
        let _ = tokio::fs::remove_file(&temporary).await;
        return Err(error);
    }
    if let Err(error) = tokio::fs::rename(&temporary, bif_path).await {
        let _ = tokio::fs::remove_file(&temporary).await;
        return Err(MediaError::IoError(std::io::Error::new(
            error.kind(),
            format!("Cannot publish BIF file: {error}"),
        )));
    }
    Ok(())
}

async fn write_bif_file_inner(
    path: &Path,
    manifest: &BifManifest,
    dir: &Path,
    sizes: &[u64],
) -> MediaResult<()> {
    let count = u32::try_from(manifest.thumbnails.len())
        .map_err(|_| MediaError::InternalError("Too many BIF thumbnails".into()))?;
    let mut offset = 64_u64
        .checked_add(u64::from(count + 1) * 8)
        .ok_or_else(|| MediaError::InternalError("BIF index is too large".into()))?;
    let mut offsets = Vec::with_capacity(manifest.thumbnails.len());
    for &size in sizes {
        offsets.push(u32::try_from(offset).map_err(|_| {
            MediaError::InternalError("BIF output exceeds the 4 GiB format limit".into())
        })?);
        offset = offset
            .checked_add(size)
            .ok_or_else(|| MediaError::InternalError("BIF output size overflow".into()))?;
    }
    let final_offset = u32::try_from(offset).map_err(|_| {
        MediaError::InternalError("BIF output exceeds the 4 GiB format limit".into())
    })?;

    let mut output = tokio::fs::File::create(path)
        .await
        .map_err(MediaError::IoError)?;
    output
        .write_all(&[0x89, b'B', b'I', b'F', b'\r', b'\n', 0x1a, b'\n'])
        .await?;
    output.write_all(&0u32.to_le_bytes()).await?;
    output.write_all(&count.to_le_bytes()).await?;
    output
        .write_all(&manifest.interval_ms.to_le_bytes())
        .await?;
    output.write_all(&[0u8; 44]).await?;
    for (index, offset) in offsets.into_iter().enumerate() {
        output.write_all(&(index as u32).to_le_bytes()).await?;
        output.write_all(&offset.to_le_bytes()).await?;
    }
    output.write_all(&u32::MAX.to_le_bytes()).await?;
    output.write_all(&final_offset.to_le_bytes()).await?;

    for (frame, &size) in manifest.thumbnails.iter().zip(sizes) {
        let mut image = tokio::fs::File::open(dir.join(&frame.file_name))
            .await
            .map_err(MediaError::IoError)?;
        let copied = tokio::io::copy(&mut image, &mut output).await?;
        if copied != size {
            return Err(MediaError::InternalError(
                "BIF frame size changed during encoding".into(),
            ));
        }
    }
    output.flush().await.map_err(MediaError::IoError)
}

fn hash_file_tag(path: &Path, meta: &std::fs::Metadata) -> String {
    use std::collections::hash_map::DefaultHasher;

    let mut h = DefaultHasher::new();
    path.hash(&mut h);
    meta.len().hash(&mut h);
    if let Ok(modified) = meta.modified() {
        modified.hash(&mut h);
    }
    format!("{:016x}", h.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn empty_bif_binary_matches_reference_emby_header() {
        let bytes = empty_bif_bytes();
        assert_eq!(bytes.len(), 72);
        assert_eq!(
            &bytes[..8],
            &[0x89, b'B', b'I', b'F', b'\r', b'\n', 0x1a, b'\n']
        );
        assert_eq!(&bytes[8..12], &0u32.to_le_bytes());
        assert_eq!(&bytes[12..16], &0u32.to_le_bytes());
        assert_eq!(&bytes[16..20], &10_000u32.to_le_bytes());
        assert_eq!(&bytes[64..68], &u32::MAX.to_le_bytes());
        assert_eq!(&bytes[68..72], &72u32.to_le_bytes());
    }

    #[test]
    fn detects_hdr10_hlg_bt2020_and_dovi_video_streams_and_builds_filters() {
        assert!(!ffprobe_json_has_hdr_video(&json!({
            "streams": [{
                "color_transfer": "bt709",
                "color_primaries": "bt709",
                "color_space": "bt709"
            }]
        })));
        assert!(ffprobe_json_has_hdr_video(&json!({
            "streams": [{ "color_transfer": "smpte2084" }]
        })));
        assert!(ffprobe_json_has_hdr_video(&json!({
            "streams": [{ "color_transfer": "arib-std-b67" }]
        })));
        assert!(ffprobe_json_has_hdr_video(&json!({
            "streams": [{ "color_primaries": "bt2020" }]
        })));
        assert!(ffprobe_json_has_hdr_video(&json!({
            "streams": [{
                "color_transfer": "bt709",
                "side_data_list": [{ "side_data_type": "DOVI configuration record", "dv_profile": 5 }]
            }]
        })));

        let vk = vulkan_libplacebo_tonemap_filter(320, Some("fps=1/10"));
        assert!(vk.starts_with("fps=1/10,libplacebo=w=320:h=-2:"));
        assert!(!vk.contains("hwupload") && !vk.contains("hwdownload"));
        assert!(vk.contains("range=pc:tonemapping=hable:apply_dolbyvision=1:format=yuvj420p"));
        let sw = software_zscale_tonemap_filter(320, Some("fps=1/10"));
        assert!(sw.starts_with("fps=1/10,zscale=t=linear:npl=100"));
        assert!(sw.contains("zscale=t=bt709:m=bt709:r=pc,format=yuvj420p"));
        assert!(sw.ends_with("scale=320:-2:in_range=pc:out_range=pc"));
    }

    #[tokio::test]
    async fn detects_nvidia_and_any_dri_render_node_and_expires_vulkan_cooldown() {
        let root = std::env::temp_dir().join(format!("linlang-vk-detect-{}", Uuid::new_v4()));
        let nvidiactl = root.join("nvidiactl");
        let dri_dir = root.join("dri");
        tokio::fs::create_dir_all(&dri_dir).await.unwrap();

        assert!(!has_vulkan_gpu_node_at(&nvidiactl, &dri_dir).await);
        tokio::fs::write(dri_dir.join("card0"), b"").await.unwrap();
        assert!(!has_vulkan_gpu_node_at(&nvidiactl, &dri_dir).await);

        // Non-128 render node (e.g. renderD129 on multi-GPU systems) is detected.
        let render129 = dri_dir.join("renderD129");
        tokio::fs::write(&render129, b"").await.unwrap();
        assert!(has_vulkan_gpu_node_at(&nvidiactl, &dri_dir).await);
        tokio::fs::remove_file(&render129).await.unwrap();

        // Headless NVIDIA container with `/dev/nvidiactl` and no `/dev/dri/renderD*` is detected.
        tokio::fs::write(&nvidiactl, b"").await.unwrap();
        assert!(has_vulkan_gpu_node_at(&nvidiactl, &dri_dir).await);

        let cooldown = VulkanCooldown::new();
        assert!(!cooldown.is_in_cooldown_at(1));
        cooldown.record_failure_at(10);
        assert!(cooldown.is_in_cooldown_at(10));
        assert!(cooldown.is_in_cooldown_at(10 + VULKAN_RETRY_COOLDOWN_SECS - 1));
        assert!(!cooldown.is_in_cooldown_at(10 + VULKAN_RETRY_COOLDOWN_SECS));

        let _ = tokio::fs::remove_dir_all(&root).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ensure_bif_singleflights_passes_skip_frame_nokey_and_preserves_index_on_failure() {
        use std::os::unix::fs::PermissionsExt;

        let root = std::env::temp_dir().join(format!("linlang-bif-test-{}", Uuid::new_v4()));
        tokio::fs::create_dir_all(&root).await.unwrap();
        let invocations = root.join("invocations.log");

        let fake_ffprobe = root.join("fake-ffprobe.sh");
        tokio::fs::write(
            &fake_ffprobe,
            r#"#!/bin/sh
printf '{"format":{"duration":"20.0"},"streams":[{"color_transfer":"smpte2084"}]}'
"#,
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&fake_ffprobe, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        let fake_ffmpeg = root.join("fake-ffmpeg.sh");
        tokio::fs::write(
            &fake_ffmpeg,
            format!(
                r#"#!/bin/sh
echo "$@" >> "{}"
# Verify -skip_frame nokey appears BEFORE -i
seen_skip=0
for arg in "$@"; do
  if [ "$arg" = "nokey" ]; then seen_skip=1; fi
  if [ "$arg" = "-i" ] && [ "$seen_skip" != "1" ]; then
    echo "missing -skip_frame nokey before -i" >&2
    exit 2
  fi
done
# Simulate Vulkan failure so fallback exercises zscale
case "$*" in
  *libplacebo*) echo "Failed to configure libplacebo vulkan hwdevice" >&2; exit 1 ;;
esac
for last in "$@"; do :; done
out_dir="$(dirname "$last")"
printf 'jpeg-bytes' > "$out_dir/frame_00001.jpg"
exit 0
"#,
                invocations.display()
            ),
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&fake_ffmpeg, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        let cache_dir = root.join("cache");
        let run_one = |revision| {
            ensure_bif_asset_for_item(BifGenerateParams {
                cache_dir: &cache_dir,
                ffmpeg_path: &fake_ffmpeg,
                ffprobe_path: &fake_ffprobe,
                item_id: 9001,
                content_revision: revision,
                media_input: "/media/hdr.mkv",
                run_time_ticks: None,
                width_px: Some(3840),
                height_px: Some(2160),
                requested_width: Some(320),
                cancel_rx: None,
            })
        };
        let (first, second) = tokio::join!(run_one(0), run_one(0));
        let asset = first.unwrap();
        assert_eq!(
            asset.manifest.thumbnails.len(),
            second.unwrap().manifest.thumbnails.len()
        );
        let log = tokio::fs::read_to_string(&invocations).await.unwrap();
        // Singleflight guarantees only the leader invoked FFmpeg (1 zscale run, or 1 vk + 1 zscale).
        let zscale_runs = log.lines().filter(|l| l.contains("zscale=")).count();
        assert_eq!(
            zscale_runs, 1,
            "expected singleflight 1 zscale extraction, log:\n{log}"
        );

        // Even if the previous generation remains on disk, it cannot satisfy
        // a request for the replacement that kept the same public media ID.
        assert!(
            cached_bif_asset_for_item(&cache_dir, 9001, 1, None)
                .await
                .is_none()
        );
        let replacement = run_one(1).await.unwrap();
        assert_ne!(asset.bif_path, replacement.bif_path);
        assert_eq!(
            cached_bif_asset_for_item(&cache_dir, 9001, 1, None)
                .await
                .unwrap()
                .bif_path,
            replacement.bif_path
        );

        // Verify an existing `index.bif` is NOT deleted if a regeneration fails (missing manifest).
        let item_dir = cache_dir.join("bif/9001/320");
        tokio::fs::remove_file(item_dir.join("manifest.json"))
            .await
            .unwrap();
        let existing_bif = tokio::fs::read(&asset.bif_path).await.unwrap();
        let failing_ffmpeg = root.join("fail-ffmpeg.sh");
        tokio::fs::write(&failing_ffmpeg, "#!/bin/sh\nexit 1\n")
            .await
            .unwrap();
        tokio::fs::set_permissions(&failing_ffmpeg, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();
        let failed = ensure_bif_asset_for_item(BifGenerateParams {
            cache_dir: &cache_dir,
            ffmpeg_path: &failing_ffmpeg,
            ffprobe_path: &fake_ffprobe,
            item_id: 9001,
            content_revision: 0,
            media_input: "/media/hdr.mkv",
            run_time_ticks: Some(200_000_000),
            width_px: None,
            height_px: None,
            requested_width: Some(320),
            cancel_rx: None,
        })
        .await;
        assert!(failed.is_err());
        assert_eq!(
            tokio::fs::read(&asset.bif_path).await.unwrap(),
            existing_bif,
            "existing index.bif must remain intact when staged extraction fails"
        );

        let _ = tokio::fs::remove_dir_all(&root).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn bif_propagates_ffprobe_failure_instead_of_degrading_hdr_and_passes_rw_timeout() {
        use std::os::unix::fs::PermissionsExt;

        let root = std::env::temp_dir().join(format!("linlang-bif-guard-{}", Uuid::new_v4()));
        tokio::fs::create_dir_all(&root).await.unwrap();
        let cache_dir = root.join("cache");

        // Even when run_time_ticks is known, a failed ffprobe must fail instead of
        // silently assuming SDR (is_hdr = false) and caching washed-out HDR thumbnails.
        let fail_ffprobe = root.join("fail-ffprobe.sh");
        tokio::fs::write(
            &fail_ffprobe,
            "#!/bin/sh\necho \"https://user:pw@cdn.example.com/hdr.mkv?token=leak failed\" >&2\nexit 1\n",
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&fail_ffprobe, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        let err = ensure_bif_asset_for_item(BifGenerateParams {
            cache_dir: &cache_dir,
            ffmpeg_path: Path::new("/bin/false"),
            ffprobe_path: &fail_ffprobe,
            item_id: 9002,
            content_revision: 0,
            media_input: "https://cdn.example.com/hdr.mkv?token=leak",
            run_time_ticks: Some(600_000_000),
            width_px: Some(3840),
            height_px: Some(2160),
            requested_width: Some(320),
            cancel_rx: None,
        })
        .await
        .unwrap_err()
        .to_string();
        assert!(!err.contains("leak") && !err.contains("pw"), "{err}");

        // Unsafe URI schemes, IMDS URLs, and embedded credentials are rejected before spawning ffprobe.
        for blocked in [
            "file:///etc/passwd",
            "subfile://etc/passwd",
            "http://169.254.169.254/latest/meta-data/",
            "https://user:pw@cdn.example.com/hdr.mkv",
        ] {
            let blocked_err = ensure_bif_asset_for_item(BifGenerateParams {
                cache_dir: &cache_dir,
                ffmpeg_path: Path::new("/bin/false"),
                ffprobe_path: Path::new("/bin/false"),
                item_id: 9004,
                content_revision: 0,
                media_input: blocked,
                run_time_ticks: Some(200_000_000),
                width_px: Some(1920),
                height_px: Some(1080),
                requested_width: Some(320),
                cancel_rx: None,
            })
            .await;
            assert!(
                matches!(blocked_err, Err(MediaError::ValidationError(_))),
                "expected ValidationError for {blocked}, got {blocked_err:?}"
            );
        }

        // Remote HTTP(S) inputs receive -rw_timeout for both ffprobe and ffmpeg.
        let log = root.join("remote-args.log");
        let ok_ffprobe = root.join("ok-ffprobe.sh");
        tokio::fs::write(
            &ok_ffprobe,
            format!(
                r#"#!/bin/sh
echo "probe: $@" >> "{}"
printf '{{"format":{{"duration":"20.0"}},"streams":[{{"color_transfer":"bt709"}}]}}'
"#,
                log.display()
            ),
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&ok_ffprobe, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        let ok_ffmpeg = root.join("ok-ffmpeg.sh");
        tokio::fs::write(
            &ok_ffmpeg,
            format!(
                r#"#!/bin/sh
echo "ffmpeg: $@" >> "{}"
for last in "$@"; do :; done
out_dir="$(dirname "$last")"
printf 'jpeg-bytes' > "$out_dir/frame_00001.jpg"
exit 0
"#,
                log.display()
            ),
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&ok_ffmpeg, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        ensure_bif_asset_for_item(BifGenerateParams {
            cache_dir: &cache_dir,
            ffmpeg_path: &ok_ffmpeg,
            ffprobe_path: &ok_ffprobe,
            item_id: 9003,
            content_revision: 0,
            media_input: "https://cdn.example.com/sdr.mkv?token=xyz",
            run_time_ticks: Some(200_000_000),
            width_px: Some(1920),
            height_px: Some(1080),
            requested_width: Some(320),
            cancel_rx: None,
        })
        .await
        .unwrap();

        let args = tokio::fs::read_to_string(&log).await.unwrap();
        assert_eq!(
            args.matches("-rw_timeout").count(),
            2,
            "expected -rw_timeout on both ffprobe and ffmpeg: {args}"
        );
        assert_eq!(
            args.matches("-protocol_whitelist http,https,tcp,tls,crypto")
                .count(),
            2,
            "expected remote -protocol_whitelist on both ffprobe and ffmpeg: {args}"
        );

        // Permanent FFmpeg input error must abort on attempt 1 without HDR fallback retries.
        let hdr_probe = root.join("hdr-ffprobe.sh");
        tokio::fs::write(
            &hdr_probe,
            "#!/bin/sh\nprintf '{\"format\":{\"duration\":\"20.0\"},\"streams\":[{\"color_transfer\":\"smpte2084\"}]}'\n",
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&hdr_probe, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();
        let perm_log = root.join("perm-ffmpeg.log");
        let perm_ffmpeg = root.join("perm-ffmpeg.sh");
        tokio::fs::write(
            &perm_ffmpeg,
            format!(
                "#!/bin/sh\necho call >> \"{}\"\necho \"[https] HTTP error 403 Forbidden\" >&2\nexit 1\n",
                perm_log.display()
            ),
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&perm_ffmpeg, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();
        let perm_err = ensure_bif_asset_for_item(BifGenerateParams {
            cache_dir: &cache_dir,
            ffmpeg_path: &perm_ffmpeg,
            ffprobe_path: &hdr_probe,
            item_id: 9005,
            content_revision: 0,
            media_input: "https://cdn.example.com/forbidden.mkv",
            run_time_ticks: Some(200_000_000),
            width_px: Some(3840),
            height_px: Some(2160),
            requested_width: Some(320),
            cancel_rx: None,
        })
        .await;
        assert!(perm_err.is_err());
        let perm_calls = tokio::fs::read_to_string(&perm_log).await.unwrap();
        assert_eq!(
            perm_calls.lines().count(),
            1,
            "permanent 403 error must not retry HDR fallback filters: {perm_calls}"
        );

        let _ = tokio::fs::remove_dir_all(&root).await;
    }
}
