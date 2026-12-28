use super::*;

pub(crate) async fn resolve_subtitle_path(
    state: &SubtitleState,
    row: &emby_db::models::MediaItemRow,
    source: Option<&Value>,
    index: i32,
    requested_format: &str,
) -> ApiResult<String> {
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
        .ok_or_else(|| ApiError::NotFound("Subtitle stream not found".into()))?;
    if let Some(path) = stream
        .get("Path")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        return Ok(path.to_owned());
    }
    if stream.get("IsExternal").and_then(Value::as_bool) == Some(true) {
        return Err(ApiError::NotFound("Subtitle file not found".into()));
    }
    if !is_text_subtitle_stream(stream) {
        return Err(ApiError::ValidationError(
            "Unsupported embedded subtitle codec".into(),
        ));
    }
    let path = extract_embedded_subtitle_to_cache(state, row, index, requested_format).await?;
    Ok(path.to_string_lossy().into_owned())
}

pub(crate) async fn extract_embedded_subtitle_to_cache(
    state: &SubtitleState,
    row: &emby_db::models::MediaItemRow,
    index: i32,
    requested_format: &str,
) -> ApiResult<std::path::PathBuf> {
    if !state.runtime_config.read().await.enable_subtitle_extraction {
        return Err(ApiError::NotFound(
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
        format!("subtitle:{}:{}:{}", row.id, index, extension),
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

pub(crate) fn is_text_subtitle_stream(stream: &Value) -> bool {
    stream
        .get("Codec")
        .and_then(Value::as_str)
        .and_then(embedded_delivery_extension)
        .is_some()
}

pub(crate) fn subtitle_output_format(format: &str) -> ApiResult<SubtitleFormat> {
    SubtitleFormat::from_extension(format)
        .ok_or_else(|| ApiError::ValidationError(format!("Unsupported subtitle format: {format}")))
}

pub(crate) fn subtitle_io_error_response(
    path: &str,
    not_found_message: &'static str,
    error: std::io::Error,
) -> Response {
    crate::media_io::file_io_error_response(
        path,
        "subtitle",
        "read",
        || (StatusCode::NOT_FOUND, not_found_message).into_response(),
        error,
    )
}

pub(crate) async fn cached_extraction<F: Future<Output = ApiResult<()>> + Send + 'static>(
    state: &SubtitleState,
    row: &emby_db::models::MediaItemRow,
    folder: &str,
    filename: String,
    lock_key: String,
    extract: impl FnOnce(String, PathBuf) -> F + Send + 'static,
) -> ApiResult<PathBuf> {
    let subtitle = folder == "subtitles";
    let input = row
        .play_path()
        .ok_or_else(|| ApiError::NotFound(format!("Item {} has no file path", row.id)))?;
    if emby_media::strm::is_remote_target(input) {
        let kind = if subtitle {
            "Embedded subtitle"
        } else {
            "Attachment"
        };
        return Err(ApiError::NotFound(format!(
            "{kind} extraction is not supported for remote media streams"
        )));
    }
    let dir = state.config.cache_dir.join(folder).join(row.id.to_string());
    let output_path = dir.join(filename);
    let cache_lock = state.media_extraction_lock(lock_key);
    let cache_guard = cache_lock.lock_owned().await;
    match tokio::fs::metadata(&output_path).await {
        Ok(metadata) if metadata.len() > 0 => return Ok(output_path),
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(ApiError::IoError(error)),
    }

    if subtitle
        && crate::delivery::is_managed_subtitle_path(
            &state.direct_link,
            &state.clouddrive,
            row.library_id,
            input,
        )
        .await
    {
        return Err(ApiError::NotFound(
            "Embedded subtitle extraction is disabled for CloudDrive2 and 302 direct-link mounts"
                .into(),
        ));
    }
    if subtitle && !tokio::fs::try_exists(input).await? {
        return Err(ApiError::NotFound("Subtitle source file not found".into()));
    }
    let permit = state.acquire_media_extraction_permit().await?;
    let input = input.to_owned();
    // A disconnected client must not release the per-output lock while FFmpeg
    // or the blocking rename is still mutating files.
    tokio::spawn(async move {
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
    .map_err(|error| ApiError::InternalError(format!("Extraction worker failed: {error}")))?
}
