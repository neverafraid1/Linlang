use super::*;
use crate::delivery::VerifiedLocalFile;

/// Resolve and open a subtitle file (external, managed, or extracted-to-cache)
/// via opened-FD canonical containment verification so callers read directly
/// from the verified handle without symlink escape or TOCTOU.
pub async fn open_resolved_subtitle(
    state: &SubtitleState,
    row: &DeliverySource,
    source: Option<&Value>,
    index: i32,
    requested_format: &str,
) -> AppResult<VerifiedLocalFile> {
    let streams = source
        .and_then(|source| source.get("MediaStreams"))
        .and_then(Value::as_array)
        .filter(|streams| !streams.is_empty())
        .or_else(|| row.media_streams.as_array());
    let stream = streams
        .into_iter()
        .flatten()
        .find(|stream| {
            stream.get("Index").and_then(Value::as_i64) == Some(i64::from(index))
                && stream
                    .get("Type")
                    .and_then(Value::as_str)
                    .is_some_and(|value| value.eq_ignore_ascii_case("Subtitle"))
        })
        .ok_or_else(|| AppError::NotFound("Subtitle stream not found".into()))?;
    // An internal track can carry the container path. Only external tracks
    // (including legacy records without a flag) may serve their path directly.
    let path = stream
        .get("Path")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    match (emby_core::media_info::subtitle_is_external(stream), path) {
        (Some(true), Some(path)) => {
            if emby_media::subtitle::delivery_extension(None, Some(path), true).is_none() {
                return Err(AppError::ValidationError(
                    "Unsupported subtitle file".into(),
                ));
            }
            return state
                .delivery
                .open_item_subtitle(row.library_id, row.id, path)
                .await;
        }
        (Some(true), None) => {
            return Err(AppError::NotFound("Subtitle file not found".into()));
        }
        (Some(false), _) => {}
        (None, _) => return Err(AppError::ValidationError("Invalid subtitle stream".into())),
    }
    if !is_text_subtitle_stream(stream) {
        return Err(AppError::ValidationError(
            "Unsupported embedded subtitle codec".into(),
        ));
    }
    let path = extract_embedded_subtitle_to_cache(state, row, index, requested_format).await?;
    state
        .delivery
        .open_item_subtitle(row.library_id, row.id, &path.to_string_lossy())
        .await
}

pub async fn resolve_subtitle_path(
    state: &SubtitleState,
    row: &DeliverySource,
    source: Option<&Value>,
    index: i32,
    requested_format: &str,
) -> AppResult<String> {
    let verified = open_resolved_subtitle(state, row, source, index, requested_format).await?;
    Ok(verified.canonical_path.to_string_lossy().into_owned())
}

pub async fn extract_embedded_subtitle_to_cache(
    state: &SubtitleState,
    row: &DeliverySource,
    index: i32,
    requested_format: &str,
) -> AppResult<std::path::PathBuf> {
    if !state.runtime_config.read().await.enable_subtitle_extraction {
        return Err(AppError::NotFound(
            "On-the-fly embedded subtitle extraction is disabled".into(),
        ));
    }
    let format = subtitle_output_format(requested_format)?;
    let extension = format.ffmpeg_output().0;
    let ffmpeg_path = state.config.ffmpeg_path.clone();
    cached_extraction(
        state,
        row,
        "subtitles",
        format!("embedded-{index}.{extension}"),
        move |input, temp_path| async move {
            let input = input.as_str();
            let temp_path = temp_path.as_path();
            emby_media::subtitle::extract_embedded(&ffmpeg_path, input, index, temp_path, format)
                .await?;
            Ok(())
        },
    )
    .await
}

pub fn is_text_subtitle_stream(stream: &Value) -> bool {
    stream
        .get("Codec")
        .and_then(Value::as_str)
        .and_then(embedded_delivery_extension)
        .is_some()
}

pub fn subtitle_output_format(format: &str) -> AppResult<SubtitleFormat> {
    SubtitleFormat::from_extension(format)
        .ok_or_else(|| AppError::ValidationError(format!("Unsupported subtitle format: {format}")))
}

pub async fn cached_extraction<F: Future<Output = AppResult<()>> + Send + 'static>(
    state: &SubtitleState,
    row: &DeliverySource,
    folder: &str,
    filename: String,
    extract: impl FnOnce(String, PathBuf) -> F + Send + 'static,
) -> AppResult<PathBuf> {
    let subtitle = folder == "subtitles";
    let input = row
        .play_path()
        .ok_or_else(|| AppError::NotFound(format!("Item {} has no file path", row.id)))?;
    if emby_media::strm::is_remote_target(input) {
        let kind = if subtitle {
            "Embedded subtitle"
        } else {
            "Attachment"
        };
        return Err(AppError::NotFound(format!(
            "{kind} extraction is not supported for remote media streams"
        )));
    }
    let dir = state.config.cache_dir.join(folder).join(row.id.to_string());
    // A replacement at the same path may reuse the same stream index.
    let output_path = dir.join(format!("{}-{filename}", row.content_revision));
    let cache_lock = state.media_extraction_lock(output_path.to_string_lossy().into_owned());
    let cache_guard = cache_lock.lock_owned().await;
    match tokio::fs::metadata(&output_path).await {
        Ok(metadata) if metadata.is_file() && metadata.len() > 0 => return Ok(output_path),
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(AppError::IoError(error)),
    }

    // Both embedded subtitles and embedded attachments share CloudDrive2/302
    // mount protection and opened-FD root authorization on cache miss.
    state
        .delivery
        .check_subtitle_extraction(row.library_id, input)
        .await?;
    let verified_input = state
        .delivery
        .authorize_local_media_path(row, input)
        .await?;
    let verified_path = verified_input.to_string_lossy().into_owned();
    state
        .delivery
        .check_subtitle_extraction(row.library_id, &verified_path)
        .await?;
    if !tokio::fs::try_exists(&verified_input).await? {
        return Err(AppError::NotFound(
            "Extraction source file not found".into(),
        ));
    }
    let permit = state.acquire_media_extraction_permit().await?;
    let input = verified_path;
    // A disconnected client must not release the per-output lock while FFmpeg
    // or the blocking rename is still mutating files.
    state
        .jobs
        .run_owned(async move {
            let _ownership = (cache_guard, permit);
            tokio::fs::create_dir_all(&dir).await?;
            let extension = output_path
                .extension()
                .and_then(|ext| ext.to_str())
                .unwrap_or("bin");
            let temp_path = dir.join(format!(".extract-{}.{extension}", Uuid::new_v4().simple()));
            let mut guard = TempFileGuard::new(temp_path.clone());
            if let Err(error) = extract(input, temp_path.clone()).await {
                guard.remove_now().await;
                return Err(error);
            }
            if let Err(error) = tokio::fs::rename(&temp_path, &output_path).await {
                guard.remove_now().await;
                return Err(error.into());
            }
            guard.disarm();
            Ok(output_path)
        })
        .await
}
