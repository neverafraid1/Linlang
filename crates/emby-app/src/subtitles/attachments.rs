use super::*;

pub async fn resolve_attachment(
    state: &SubtitleState,
    row: &DeliverySource,
    index: i32,
) -> AppResult<(PathBuf, String)> {
    // FFmpeg's dump_attachment also dumps codec headers for video streams.
    // Resolve the requested track before consulting either file or cache.
    let stream = row
        .media_streams
        .as_array()
        .and_then(|streams| {
            streams
                .iter()
                .find(|s| s["Index"].as_i64() == Some(i64::from(index)))
        })
        .filter(|s| {
            index >= 0
                && s["Type"]
                    .as_str()
                    .is_some_and(|t| t.eq_ignore_ascii_case("Attachment"))
        })
        .ok_or_else(|| AppError::NotFound("Attachment stream not found".into()))?;
    if let Some(path) = external_attachment_path(row, stream)? {
        let path = PathBuf::from(path);
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("attachment.bin");
        let filename = sanitize_attachment_filename(name);
        return Ok((path, filename));
    }
    let name = stream["Title"]
        .as_str()
        .or_else(|| stream["DisplayTitle"].as_str())
        .unwrap_or("attachment.bin");
    let filename = sanitize_attachment_filename(name);
    let path = extract_attachment_to_cache(state, row, index, &filename).await?;
    Ok((path, filename))
}

fn external_attachment_path<'a>(
    row: &DeliverySource,
    stream: &'a Value,
) -> AppResult<Option<&'a str>> {
    // Imported embedded tracks may repeat the containing file's path.
    let path = stream["Path"].as_str().filter(|path| {
        !path.is_empty() && Some(*path) != row.path.as_deref() && Some(*path) != row.play_path()
    });
    match stream.get("IsExternal") {
        None => Ok(path),
        Some(Value::Bool(false)) => Ok(None),
        Some(Value::Bool(true)) if path.is_some() => Ok(path),
        Some(Value::Bool(true)) => Err(AppError::NotFound("Attachment path not found".into())),
        Some(_) => Err(AppError::ValidationError(
            "Invalid attachment stream".into(),
        )),
    }
}

pub fn sanitize_attachment_filename(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|ch| match ch {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            ch if ch.is_control() => '_',
            ch => ch,
        })
        .collect();
    let trimmed = cleaned.trim_matches('.').trim();
    if trimmed.is_empty() {
        "attachment.bin".into()
    } else {
        trimmed.to_string()
    }
}

async fn extract_attachment_to_cache(
    state: &SubtitleState,
    row: &DeliverySource,
    index: i32,
    filename: &str,
) -> AppResult<std::path::PathBuf> {
    if !state
        .runtime_config
        .read()
        .await
        .enable_on_the_fly_attachment_extraction
    {
        return Err(AppError::NotFound(
            "On-the-fly attachment extraction is disabled".into(),
        ));
    }
    let ffmpeg_path = state.config.ffmpeg_path.clone();
    cached_extraction(
        state,
        row,
        "attachments",
        attachment_cache_name(index, filename),
        move |input, temp_path| async move {
            let input = input.as_str();
            let temp_path = temp_path.as_path();
            // FFmpeg dumps attachments while opening the input. With no normal
            // output specified it can then exit nonzero despite a complete dump.
            for dump in [true, false] {
                let mut command = emby_media::process::extraction_command(&ffmpeg_path);
                if dump {
                    command
                        .arg(format!("-dump_attachment:{index}"))
                        .arg(temp_path)
                        .args(["-i", input]);
                } else {
                    command
                        .args(["-i", input, "-map", &format!("0:{index}"), "-c", "copy"])
                        .arg(temp_path);
                }
                command.stderr(std::process::Stdio::null());
                let status =
                    tokio::time::timeout(std::time::Duration::from_secs(60), command.status())
                        .await
                        .map_err(|_| {
                            AppError::GatewayTimeout("提取内嵌附件超时（60 秒）".into())
                        })??;
                if (dump || status.success()) && has_attachment_data(temp_path).await? {
                    return Ok(());
                }
            }
            Err(AppError::NotFound(
                "Attachment stream could not be extracted".into(),
            ))
        },
    )
    .await
}

pub async fn has_attachment_data(path: &std::path::Path) -> std::io::Result<bool> {
    match tokio::fs::metadata(path).await {
        Ok(metadata) => Ok(metadata.is_file() && metadata.len() > 0),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub fn attachment_cache_name(index: i32, filename: &str) -> String {
    format!("{index}_{filename}")
}
