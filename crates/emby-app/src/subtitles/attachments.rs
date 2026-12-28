use super::*;
pub async fn extract_attachment_to_cache(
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
        format!("attachment:{}:{index}", row.id),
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
