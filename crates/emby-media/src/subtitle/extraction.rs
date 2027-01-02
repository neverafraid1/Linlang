use super::{MediaError, MediaResult, SubtitleFormat};
use crate::process::{
    SubprocessOutcome, SubprocessOutputLimits, extraction_command, run_child_cancellable,
};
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
        return Err(MediaError::InternalError(format!(
            "ffmpeg subtitle extraction exited with {status}: {}",
            stderr.trim()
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
) -> MediaResult<(std::process::ExitStatus, String)> {
    const LIMITS: SubprocessOutputLimits = SubprocessOutputLimits {
        max_stdout_bytes: 0,
        max_stderr_bytes: 32 * 1024,
    };
    match run_child_cancellable(child, timeout, None, LIMITS).await? {
        SubprocessOutcome::Exited(output) => Ok((output.status, output.stderr)),
        SubprocessOutcome::TimedOut => Err(MediaError::GatewayTimeout(
            "提取内嵌字幕超时（60 秒）".into(),
        )),
        SubprocessOutcome::Cancelled => Err(MediaError::InternalError("提取内嵌字幕已取消".into())),
    }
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
