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
    open_embedded_subtitle_from_cache(state, row, index, requested_format).await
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
    open_or_extract_embedded_subtitle(state, row, index, requested_format)
        .await
        .map(|(path, _)| path)
}

async fn open_embedded_subtitle_from_cache(
    state: &SubtitleState,
    row: &DeliverySource,
    index: i32,
    requested_format: &str,
) -> AppResult<VerifiedLocalFile> {
    open_or_extract_embedded_subtitle(state, row, index, requested_format)
        .await
        .map(|(_, verified)| verified)
}

async fn open_or_extract_embedded_subtitle(
    state: &SubtitleState,
    row: &DeliverySource,
    index: i32,
    requested_format: &str,
) -> AppResult<(std::path::PathBuf, VerifiedLocalFile)> {
    if !state.runtime_config.read().await.enable_subtitle_extraction {
        return Err(AppError::NotFound(
            "On-the-fly embedded subtitle extraction is disabled".into(),
        ));
    }
    let format = subtitle_output_format(requested_format)?;
    let extension = format.ffmpeg_output().0;
    let ffmpeg_path = state.config.ffmpeg_path.clone();
    open_or_extract_cached(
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

async fn try_open_nonempty_cached_file(
    delivery: &crate::delivery::Delivery,
    folder: &str,
    item_id: i64,
    output_path: &std::path::Path,
) -> AppResult<Option<VerifiedLocalFile>> {
    match delivery
        .open_cached_item_file(folder, item_id, output_path)
        .await
    {
        Ok(verified) if verified.metadata.len() > 0 => Ok(Some(verified)),
        Ok(_) | Err(AppError::NotFound(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

pub async fn cached_extraction<F: Future<Output = AppResult<()>> + Send + 'static>(
    state: &SubtitleState,
    row: &DeliverySource,
    folder: &str,
    filename: String,
    extract: impl FnOnce(String, PathBuf) -> F + Send + 'static,
) -> AppResult<PathBuf> {
    open_or_extract_cached(state, row, folder, filename, extract)
        .await
        .map(|(path, _)| path)
}

pub(super) async fn open_or_extract_cached<F: Future<Output = AppResult<()>> + Send + 'static>(
    state: &SubtitleState,
    row: &DeliverySource,
    folder: &str,
    filename: String,
    extract: impl FnOnce(String, PathBuf) -> F + Send + 'static,
) -> AppResult<(PathBuf, VerifiedLocalFile)> {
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
    if let Some(verified) =
        try_open_nonempty_cached_file(&state.delivery, folder, row.id, &output_path).await?
    {
        return Ok((output_path, verified));
    }
    let cache_lock = state.media_extraction_lock(output_path.to_string_lossy().into_owned());
    let cache_guard = cache_lock.lock_owned().await;
    if let Some(verified) =
        try_open_nonempty_cached_file(&state.delivery, folder, row.id, &output_path).await?
    {
        return Ok((output_path, verified));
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
    if verified_path != input {
        state
            .delivery
            .check_subtitle_extraction(row.library_id, &verified_path)
            .await?;
    }
    let permit = state.acquire_media_extraction_permit().await?;
    let input = verified_path;
    let folder_owned = folder.to_owned();
    let item_id = row.id;
    let delivery = state.delivery.clone();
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
            let verified = delivery
                .open_cached_item_file(&folder_owned, item_id, &output_path)
                .await?;
            Ok((output_path, verified))
        })
        .await
}
