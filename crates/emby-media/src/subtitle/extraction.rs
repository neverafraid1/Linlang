use super::{MediaError, MediaResult, SubtitleFormat};
use crate::{process::extraction_command, strm::redact_media_urls_in_text};
use std::path::Path;

pub async fn extract_embedded(
    ffmpeg_path: &Path,
    input: &str,
    index: i32,
    temp_path: &Path,
    format: SubtitleFormat,
) -> MediaResult<()> {
    let (extension, encoder, muxer) = format.ffmpeg_output();
    let map = format!("0:{index}");
    let mut command = extraction_command(ffmpeg_path);
    command
        .args(["-i", input, "-map", &map, "-c:s", encoder, "-f", muxer])
        .arg(temp_path)
        .stderr(std::process::Stdio::piped());
    let output = tokio::time::timeout(std::time::Duration::from_secs(60), command.output())
        .await
        .map_err(|_| MediaError::GatewayTimeout("提取内嵌字幕超时（60 秒）".into()))?
        .map_err(|error| {
            MediaError::InternalError(format!("ffmpeg subtitle extraction failed: {error}"))
        })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let redacted = redact_media_urls_in_text(stderr.trim());
        return Err(MediaError::InternalError(format!(
            "ffmpeg subtitle extraction exited with {}: {}",
            output.status, redacted
        )));
    }
    // A successful extraction of a track with no cues is still a valid
    // WebVTT resource. Cache its header so later windows can reuse it.
    match (tokio::fs::metadata(temp_path).await?.len(), extension) {
        (0, "vtt") => tokio::fs::write(temp_path, b"WEBVTT\n\n").await?,
        (0, _) => {
            return Err(MediaError::TranscodeError(
                "Embedded subtitle extraction produced no data".into(),
            ));
        }
        _ => {}
    }
    Ok(())
}
