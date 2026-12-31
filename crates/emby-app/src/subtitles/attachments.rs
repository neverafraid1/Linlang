use super::*;
use crate::delivery::VerifiedLocalFile;

/// Open and FD-verify an attachment file (external or extracted-to-cache) so
/// callers stream directly from the verified handle with zero TOCTOU window.
pub async fn open_attachment(
    state: &SubtitleState,
    row: &DeliverySource,
    index: i32,
) -> AppResult<(VerifiedLocalFile, String)> {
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
        let name = std::path::Path::new(path)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("attachment.bin");
        let filename = sanitize_attachment_filename(name);
        let verified = state
            .delivery
            .open_item_attachment(row.library_id, row.id, path)
            .await?;
        return Ok((verified, filename));
    }
    let name = stream["Title"]
        .as_str()
        .or_else(|| stream["DisplayTitle"].as_str())
        .unwrap_or("attachment.bin");
    let filename = sanitize_attachment_filename(name);
    let path = extract_attachment_to_cache(state, row, index, &filename).await?;
    let verified = state
        .delivery
        .open_item_attachment(row.library_id, row.id, &path.to_string_lossy())
        .await?;
    Ok((verified, filename))
}

pub async fn resolve_attachment(
    state: &SubtitleState,
    row: &DeliverySource,
    index: i32,
) -> AppResult<(PathBuf, String)> {
    let (verified, filename) = open_attachment(state, row, index).await?;
    Ok((verified.canonical_path, filename))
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

async fn run_attachment_ffmpeg_attempt(
    mut command: tokio::process::Command,
    timeout: std::time::Duration,
) -> AppResult<std::process::ExitStatus> {
    let mut child = command.spawn()?;
    match tokio::time::timeout(timeout, child.wait()).await {
        Ok(Ok(status)) => Ok(status),
        Ok(Err(error)) => {
            let _ = child.kill().await;
            Err(error.into())
        }
        Err(_) => {
            // Kill AND reap the child before the caller cleans up temp files.
            let _ = child.kill().await;
            Err(AppError::GatewayTimeout("提取内嵌附件超时（60 秒）".into()))
        }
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
            let parent = temp_path.parent().ok_or_else(|| {
                AppError::InternalError("Attachment temp path has no parent".into())
            })?;
            let ext = temp_path
                .extension()
                .and_then(|e| e.to_str())
                .unwrap_or("bin");
            let timeout = std::time::Duration::from_secs(60);

            // Attempt 1 uses `-dump_attachment:{index}` paired with `-c copy -t 0 -f null -`
            // so FFmpeg has a deterministic zero-exit success condition instead of exiting
            // non-zero for missing output, while avoiding decoding any media frames.
            // Attempt 2 falls back to explicit stream copy for containers that prefer `-map`.
            // Each attempt uses an isolated temp file cleaned up strictly after child exit.
            for dump in [true, false] {
                let attempt_path =
                    parent.join(format!(".attempt-{}.{ext}", Uuid::new_v4().simple()));
                let mut attempt_guard = TempFileGuard::new(attempt_path.clone());
                let mut command = emby_media::process::extraction_command(&ffmpeg_path);
                command.args([
                    "-protocol_whitelist",
                    "file",
                    "-format_whitelist",
                    emby_media::strm::LOCAL_MEDIA_FORMATS,
                ]);
                if dump {
                    command
                        .arg(format!("-dump_attachment:{index}"))
                        .arg(&attempt_path)
                        .args(["-i", input, "-c", "copy", "-t", "0", "-f", "null", "-"]);
                } else {
                    command
                        .args(["-i", input, "-map", &format!("0:{index}"), "-c", "copy"])
                        .arg(&attempt_path);
                }
                command
                    .stdin(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null());
                let status = match run_attachment_ffmpeg_attempt(command, timeout).await {
                    Ok(status) => status,
                    Err(error) => {
                        attempt_guard.remove_now().await;
                        return Err(error);
                    }
                };
                if status.success() && has_attachment_data(&attempt_path).await? {
                    tokio::fs::rename(&attempt_path, temp_path).await?;
                    attempt_guard.disarm();
                    return Ok(());
                }
                attempt_guard.remove_now().await;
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
