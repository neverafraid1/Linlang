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
        .args([
            "-protocol_whitelist",
            "file",
            "-format_whitelist",
            crate::strm::LOCAL_MEDIA_FORMATS,
        ])
        .args(["-i", input, "-map", &map, "-c:s", encoder, "-f", muxer])
        .arg(temp_path)
        .stderr(std::process::Stdio::piped());
    let mut child = command.spawn()?;
    let (status, stderr) =
        wait_for_extraction(&mut child, std::time::Duration::from_secs(60)).await?;
    if !status.success() {
        let stderr = String::from_utf8_lossy(&stderr);
        let redacted = redact_media_urls_in_text(stderr.trim());
        return Err(MediaError::InternalError(format!(
            "ffmpeg subtitle extraction exited with {status}: {redacted}"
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

async fn wait_for_extraction(
    child: &mut tokio::process::Child,
    timeout: std::time::Duration,
) -> MediaResult<(std::process::ExitStatus, Vec<u8>)> {
    use tokio::io::AsyncReadExt;
    // stdout goes to /dev/null. Drain the entire diagnostic pipe concurrently
    // with wait, retaining only a bounded prefix even for malformed inputs.
    let mut stderr = child.stderr.take();
    let drain = async {
        let mut bytes = Vec::new();
        if let Some(pipe) = &mut stderr {
            (&mut *pipe).take(32 * 1024).read_to_end(&mut bytes).await?;
            tokio::io::copy(pipe, &mut tokio::io::sink()).await?;
        }
        Ok::<_, std::io::Error>(bytes)
    };
    let result =
        tokio::time::timeout(timeout, async { tokio::try_join!(child.wait(), drain) }).await;
    let error = match result {
        Ok(Ok(output)) => return Ok(output),
        Ok(Err(error)) => MediaError::IoError(error),
        Err(_) => MediaError::GatewayTimeout("提取内嵌字幕超时（60 秒）".into()),
    };
    let _ = child.start_kill();
    child.wait().await?;
    Err(error)
}

#[cfg(all(test, unix))]
#[tokio::test]
async fn timed_out_extraction_is_reaped_before_return() -> MediaResult<()> {
    let mut child = crate::process::media_command("sh")
        .args(["-c", "while :; do echo diagnostic >&2; done"])
        .stderr(std::process::Stdio::piped())
        .spawn()?;
    assert!(matches!(
        wait_for_extraction(&mut child, std::time::Duration::ZERO).await,
        Err(MediaError::GatewayTimeout(_))
    ));
    assert!(child.id().is_none());
    Ok(())
}
