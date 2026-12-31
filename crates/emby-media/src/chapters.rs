//! Chapter image extraction — uses ffmpeg to capture frames at chapter timestamps.
//!
//! For each chapter in a video file, seeks to the chapter start time and
//! captures a JPEG thumbnail. Images are saved to the cache directory.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::error::{MediaError, MediaResult};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::process::media_command;
use crate::thumbnail::{self, SubprocessOutcome, ffprobe_json_has_hdr_video};

const FFPROBE_TIMEOUT: Duration = Duration::from_secs(60);
const CHAPTER_FRAME_TIMEOUT: Duration = Duration::from_secs(90);
const CHAPTER_THUMBNAIL_WIDTH: i32 = 320;

/// A chapter with its start time and optional title.
#[derive(Debug, Clone)]
pub struct ChapterInfo {
    pub index: usize,
    pub title: Option<String>,
    /// Start time in seconds
    pub start_time_secs: f64,
    /// Start time in ticks (100ns units, Emby format)
    pub start_position_ticks: i64,
    /// Path to the extracted thumbnail image (after extraction)
    pub image_path: Option<PathBuf>,
    /// Image tag (hash of the image file)
    pub image_tag: Option<String>,
}

async fn probe_chapters_and_hdr(
    ffprobe_path: &Path,
    media_path: &Path,
    protocol_whitelist: &str,
    cancelled: Option<&tokio::sync::watch::Receiver<bool>>,
) -> MediaResult<Option<(Vec<ChapterInfo>, bool)>> {
    let media_input = media_path.to_string_lossy();
    let mut command = media_command(ffprobe_path);
    command.args(["-protocol_whitelist", protocol_whitelist]);
    thumbnail::apply_remote_input_timeout(&mut command, &media_input);
    command
        .args([
            "-v",
            "error",
            "-print_format",
            "json",
            "-show_chapters",
            "-show_streams",
            "-select_streams",
            "v:0",
        ])
        .arg(media_path)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let output = match thumbnail::run_cancellable_output(command, FFPROBE_TIMEOUT, cancelled)
        .await
        .map_err(|e| MediaError::InternalError(format!("ffprobe failed: {e}")))?
    {
        SubprocessOutcome::Exited(output) => output,
        SubprocessOutcome::TimedOut => {
            return Err(MediaError::GatewayTimeout(
                "ffprobe chapter scan timed out".into(),
            ));
        }
        SubprocessOutcome::Cancelled => return Ok(None),
    };

    if !output.status.success() {
        let context = format!(
            "ffprobe chapter scan for {}",
            thumbnail::redact_input_for_error(&media_input)
        );
        return Err(thumbnail::format_redacted_process_error(
            &context,
            output.status,
            &output.stderr,
        ));
    }

    let json: serde_json::Value = serde_json::from_slice(&output.stdout).map_err(|error| {
        MediaError::InternalError(format!("ffprobe returned invalid chapter JSON: {error}"))
    })?;

    let is_hdr = ffprobe_json_has_hdr_video(&json);
    let chapters = json
        .get("chapters")
        .and_then(|c| c.as_array())
        .cloned()
        .unwrap_or_default();

    let result = chapters
        .iter()
        .enumerate()
        .map(|(i, ch)| {
            let start_time_secs = ch
                .get("start_time")
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(0.0);

            let title = ch
                .get("tags")
                .and_then(|t| t.get("title"))
                .and_then(|v| v.as_str())
                .map(String::from);

            // Emby ticks = 100ns units
            let start_position_ticks = (start_time_secs * 10_000_000.0) as i64;

            ChapterInfo {
                index: i,
                title,
                start_time_secs,
                start_position_ticks,
                image_path: None,
                image_tag: None,
            }
        })
        .collect();

    Ok(Some((result, is_hdr)))
}

#[allow(clippy::too_many_arguments)]
async fn run_chapter_ffmpeg_once(
    ffmpeg_path: &Path,
    media_path: &Path,
    protocol_whitelist: &str,
    seek_time: &str,
    filter: &str,
    use_vulkan: bool,
    output_path: &Path,
    timeout: Duration,
    cancelled: Option<&tokio::sync::watch::Receiver<bool>>,
) -> std::io::Result<SubprocessOutcome> {
    let media_input = media_path.to_string_lossy();
    let mut command = media_command(ffmpeg_path);
    command.args([
        "-nostdin",
        // Chapter artwork is generated in the background. A
        // single decode thread prevents a 4K input from creating
        // a large decoder-frame queue for each thumbnail.
        "-threads",
        "1",
        "-filter_threads",
        "1",
        "-protocol_whitelist",
        protocol_whitelist,
    ]);
    thumbnail::configure_vulkan(&mut command, use_vulkan);
    thumbnail::apply_remote_input_timeout(&mut command, &media_input);
    command
        .args(["-ss", seek_time, "-i"])
        .arg(media_path)
        .args([
            "-vframes", "1", "-q:v", "5", "-vf", filter, "-y", "-f", "image2", "-c:v", "mjpeg",
        ])
        .arg(output_path)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());

    thumbnail::run_cancellable_output(command, timeout, cancelled).await
}

async fn staged_frame_is_nonempty(path: &Path) -> bool {
    tokio::fs::metadata(path)
        .await
        .is_ok_and(|meta| meta.is_file() && meta.len() > 0)
}

#[allow(clippy::too_many_arguments)]
async fn extract_single_chapter_frame(
    ffmpeg_path: &Path,
    media_path: &Path,
    protocol_whitelist: &str,
    chapter_index: usize,
    start_time_secs: f64,
    is_hdr: bool,
    img_path: &Path,
    timeout: Duration,
    cancelled: Option<&tokio::sync::watch::Receiver<bool>>,
) -> MediaResult<bool> {
    let seek_time = format!("{start_time_secs:.3}");
    let tmp_path = img_path.with_extension("jpg.tmp");
    let plain_filter = format!("scale={CHAPTER_THUMBNAIL_WIDTH}:-1");

    let extract_res = thumbnail::extract(
        is_hdr,
        CHAPTER_THUMBNAIL_WIDTH,
        None,
        plain_filter,
        |filter, vulkan, last| {
            let seek_time = seek_time.clone();
            let tmp_path = tmp_path.clone();
            async move {
                let outcome = run_chapter_ffmpeg_once(
                    ffmpeg_path,
                    media_path,
                    protocol_whitelist,
                    &seek_time,
                    &filter,
                    vulkan,
                    &tmp_path,
                    timeout,
                    cancelled,
                )
                .await;
                match outcome {
                    Ok(SubprocessOutcome::Exited(output)) => {
                        if output.status.success() {
                            if staged_frame_is_nonempty(&tmp_path).await {
                                return Ok(thumbnail::FilterAttempt::Succeeded);
                            }
                            let _ = tokio::fs::remove_file(&tmp_path).await;
                            return Ok(thumbnail::FilterAttempt::StopWithoutFallback);
                        }
                        let _ = tokio::fs::remove_file(&tmp_path).await;
                        if !last && thumbnail::is_retryable_hdr_filter_error(&output.stderr) {
                            return Ok(thumbnail::FilterAttempt::FallbackToNextFilter);
                        }
                        let detail = thumbnail::format_redacted_process_error(
                            &format!("Chapter {chapter_index} ffmpeg"),
                            output.status,
                            &output.stderr,
                        );
                        warn!("{detail}");
                        if !last || thumbnail::is_permanent_media_input_error(&output.stderr) {
                            return Err(detail);
                        }
                        Ok(thumbnail::FilterAttempt::StopWithoutFallback)
                    }
                    Ok(SubprocessOutcome::TimedOut) => {
                        let _ = tokio::fs::remove_file(&tmp_path).await;
                        Err(MediaError::GatewayTimeout(format!(
                            "Chapter {chapter_index}: ffmpeg timed out after {}s",
                            timeout.as_secs()
                        )))
                    }
                    Ok(SubprocessOutcome::Cancelled) => {
                        let _ = tokio::fs::remove_file(&tmp_path).await;
                        Err(MediaError::InternalError(
                            "Chapter image extraction cancelled".into(),
                        ))
                    }
                    Err(err) => {
                        let _ = tokio::fs::remove_file(&tmp_path).await;
                        Err(MediaError::InternalError(format!(
                            "Chapter {chapter_index}: ffmpeg failed: {err}"
                        )))
                    }
                }
            }
        },
    )
    .await;

    let succeeded = match extract_res {
        Ok(ok) => ok,
        Err(error) => {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(error);
        }
    };
    if succeeded && tokio::fs::rename(&tmp_path, img_path).await.is_ok() {
        debug!("Chapter {chapter_index}: extracted image at {start_time_secs}s");
        return Ok(true);
    }
    let _ = tokio::fs::remove_file(&tmp_path).await;
    Ok(false)
}

async fn cleanup_written_chapter_files(paths: &[PathBuf]) {
    for path in paths {
        let _ = tokio::fs::remove_file(path).await;
    }
}

/// Extract thumbnail images for all chapters.
///
/// - `ffmpeg_path`: path to ffmpeg binary
/// - `media_path`: source video file
/// - `ffprobe_path`: path to ffprobe binary
/// - `cache_dir`: directory to save images (will create `chapters/{item_id}/` subdir)
/// - `item_id`: used to namespace the output directory
/// - `existing`: paths already published for the source, by chapter start time
pub async fn extract_chapter_images(
    ffmpeg_path: &Path,
    media_path: &Path,
    ffprobe_path: &Path,
    cache_dir: &Path,
    item_id: i64,
    existing: &HashMap<i64, &Path>,
    cancelled: Option<&tokio::sync::watch::Receiver<bool>>,
) -> MediaResult<Vec<ChapterInfo>> {
    extract_chapter_images_with_timeout(
        ffmpeg_path,
        media_path,
        ffprobe_path,
        cache_dir,
        item_id,
        existing,
        cancelled,
        CHAPTER_FRAME_TIMEOUT,
    )
    .await
}

async fn try_reuse_existing_chapter_image(
    chapter: &mut ChapterInfo,
    existing: &HashMap<i64, &Path>,
    out_dir: &Path,
) -> MediaResult<bool> {
    if let Some(&path) = existing.get(&chapter.start_position_ticks)
        && path.parent() == Some(out_dir)
        && tokio::fs::try_exists(path).await?
    {
        chapter.image_path = Some(path.to_owned());
        chapter.image_tag = compute_file_tag(path).await;
        return Ok(true);
    }
    Ok(false)
}

#[allow(clippy::too_many_arguments)]
async fn extract_chapter_images_with_timeout(
    ffmpeg_path: &Path,
    media_path: &Path,
    ffprobe_path: &Path,
    cache_dir: &Path,
    item_id: i64,
    existing: &HashMap<i64, &Path>,
    cancelled: Option<&tokio::sync::watch::Receiver<bool>>,
    frame_timeout: Duration,
) -> MediaResult<Vec<ChapterInfo>> {
    let media_input = media_path.to_string_lossy();
    let protocol_whitelist =
        crate::strm::input_protocol_whitelist(&media_input).map_err(MediaError::ValidationError)?;
    let Some((mut chapters, is_hdr)) =
        probe_chapters_and_hdr(ffprobe_path, media_path, protocol_whitelist, cancelled).await?
    else {
        info!(
            "Chapter image extraction cancelled during probe for item {item_id}; discarding partial chapter list"
        );
        return Ok(Vec::new());
    };

    if chapters.is_empty() {
        return Ok(vec![]);
    }

    let out_dir = cache_dir.join("chapters").join(item_id.to_string());
    tokio::fs::create_dir_all(&out_dir).await.map_err(|e| {
        MediaError::IoError(std::io::Error::new(
            e.kind(),
            format!("Cannot create chapter dir: {e}"),
        ))
    })?;

    info!(
        "Extracting {} chapter images for item {item_id} (hdr={is_hdr})",
        chapters.len()
    );

    let mut newly_written = Vec::new();
    let mut attempted_new = 0usize;
    let mut extracted_new = 0usize;

    for chapter in &mut chapters {
        if cancelled.is_some_and(|rx| *rx.borrow()) {
            cleanup_written_chapter_files(&newly_written).await;
            info!(
                "Chapter image extraction cancelled for item {item_id}; discarding partial chapter list"
            );
            return Ok(Vec::new());
        }
        if try_reuse_existing_chapter_image(chapter, existing, &out_dir).await? {
            continue;
        }
        // Never recreate a path that an older database snapshot may still
        // reference, even after cleanup removes the entire chapter directory.
        let img_path = out_dir.join(format!(
            "chapter_{:04}.{}.jpg",
            chapter.index,
            Uuid::new_v4().simple()
        ));
        attempted_new += 1;

        match extract_single_chapter_frame(
            ffmpeg_path,
            media_path,
            protocol_whitelist,
            chapter.index,
            chapter.start_time_secs,
            is_hdr,
            &img_path,
            frame_timeout,
            cancelled,
        )
        .await
        {
            Ok(true) => {
                extracted_new += 1;
                newly_written.push(img_path.clone());
                chapter.image_tag = compute_file_tag(&img_path).await;
                chapter.image_path = Some(img_path);
            }
            Ok(false) => {}
            Err(error) => {
                cleanup_written_chapter_files(&newly_written).await;
                if cancelled.is_some_and(|rx| *rx.borrow()) {
                    info!(
                        "Chapter image extraction cancelled for item {item_id}; discarding partial chapter list"
                    );
                    return Ok(Vec::new());
                }
                return Err(error);
            }
        }
    }

    if attempted_new > 0 && extracted_new == 0 {
        cleanup_written_chapter_files(&newly_written).await;
        return Err(MediaError::InternalError(format!(
            "Failed to extract any of {attempted_new} chapter images for item {item_id}"
        )));
    }

    let extracted = chapters.iter().filter(|c| c.image_path.is_some()).count();
    info!(
        "Extracted {extracted}/{} chapter images for item {item_id}",
        chapters.len()
    );

    Ok(chapters)
}

/// Compute a simple tag (hash) for a file based on its size and path.
async fn compute_file_tag(path: &Path) -> Option<String> {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    path.hash(&mut h);
    if let Ok(meta) = tokio::fs::metadata(path).await {
        meta.len().hash(&mut h);
    }
    Some(format!("{:016x}", h.finish()))
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[tokio::test]
    async fn single_ffprobe_call_detects_hdr_and_falls_back_from_zscale_to_plain_scale_on_dovi_p5()
    {
        let root = std::env::temp_dir().join(format!("linlang-chapters-hdr-{}", Uuid::new_v4()));
        tokio::fs::create_dir_all(&root).await.unwrap();
        let probe_log = root.join("probe.log");
        let ffmpeg_log = root.join("ffmpeg.log");

        let fake_ffprobe = root.join("fake-ffprobe.sh");
        tokio::fs::write(
            &fake_ffprobe,
            format!(
                r#"#!/bin/sh
echo "$@" >> "{}"
printf '{{"chapters":[{{"start_time":"5.0","tags":{{"title":"Intro"}}}}],"streams":[{{"side_data_list":[{{"side_data_type":"DOVI configuration record","dv_profile":5}}]}}]}}'
"#,
                probe_log.display()
            ),
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&fake_ffprobe, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        // Simulate DoVi Profile 5 where both Vulkan and zscale fail, ensuring
        // plain `scale=320:-1` fallback still produces the chapter thumbnail.
        let fake_ffmpeg = root.join("fake-ffmpeg.sh");
        tokio::fs::write(
            &fake_ffmpeg,
            format!(
                r#"#!/bin/sh
echo "$@" >> "{}"
case "$*" in
  *libplacebo*) echo "Failed to configure libplacebo vulkan hwdevice" >&2; exit 1 ;;
  *zscale=*) echo "zscale: unsupported colorspace conversion" >&2; exit 1 ;;
esac
for last in "$@"; do :; done
printf 'chapter-jpeg' > "$last"
exit 0
"#,
                ffmpeg_log.display()
            ),
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&fake_ffmpeg, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        let media_path = root.join("dovi_p5.mp4");
        let cache_dir = root.join("cache");
        let frame_dir = cache_dir.join("chapters/77");
        tokio::fs::create_dir_all(&frame_dir).await.unwrap();
        let legacy = frame_dir.join("chapter_0000.jpg");
        let previous = frame_dir.join("chapter_0000.r0.jpg");
        for path in [&legacy, &previous] {
            tokio::fs::write(path, b"old").await.unwrap();
        }
        let chapters = extract_chapter_images(
            &fake_ffmpeg,
            &media_path,
            &fake_ffprobe,
            &cache_dir,
            77,
            &HashMap::new(),
            None,
        )
        .await
        .unwrap();

        assert_eq!(chapters.len(), 1);
        assert_eq!(chapters[0].title.as_deref(), Some("Intro"));
        let current = chapters[0].image_path.as_ref().unwrap();
        assert_eq!(current.parent(), Some(frame_dir.as_path()));
        assert_eq!(tokio::fs::read(current).await.unwrap(), b"chapter-jpeg");
        for path in [&legacy, &previous] {
            assert_eq!(tokio::fs::read(path).await.unwrap(), b"old");
        }

        let probe_calls = tokio::fs::read_to_string(&probe_log).await.unwrap();
        assert_eq!(probe_calls.lines().count(), 1);
        assert!(probe_calls.contains("-show_chapters") && probe_calls.contains("-show_streams"));

        let ffmpeg_calls = tokio::fs::read_to_string(&ffmpeg_log).await.unwrap();
        assert!(ffmpeg_calls.contains("zscale="));
        assert!(ffmpeg_calls.contains("scale=320:-1"));
        assert!(ffmpeg_calls.contains("-f image2 -c:v mjpeg"));
        assert!(ffmpeg_calls.contains(".jpg.tmp"));

        let known = HashMap::from([(chapters[0].start_position_ticks, current.as_path())]);
        let reused = extract_chapter_images(
            &fake_ffmpeg,
            &media_path,
            &fake_ffprobe,
            &cache_dir,
            77,
            &known,
            None,
        )
        .await
        .unwrap();
        assert_eq!(reused[0].image_path.as_ref(), Some(current));
        assert_eq!(
            tokio::fs::read_to_string(&ffmpeg_log).await.unwrap(),
            ffmpeg_calls
        );

        tokio::fs::remove_dir_all(&frame_dir).await.unwrap();
        let retried = extract_chapter_images(
            &fake_ffmpeg,
            &media_path,
            &fake_ffprobe,
            &cache_dir,
            77,
            &known,
            None,
        )
        .await
        .unwrap();
        assert_ne!(retried[0].image_path.as_ref().unwrap(), current);
        assert!(!current.exists());

        let _ = tokio::fs::remove_dir_all(&root).await;
    }

    #[tokio::test]
    async fn chapter_extraction_redacts_urls_passes_rw_timeout_fails_on_all_failed_and_aborts_on_timeout_and_cancel()
     {
        let root = std::env::temp_dir().join(format!("linlang-chapters-guard-{}", Uuid::new_v4()));
        tokio::fs::create_dir_all(&root).await.unwrap();
        let cache_dir = root.join("cache");

        // 1. ffprobe error must redact signed query tokens and credentials.
        let fail_ffprobe = root.join("fail-ffprobe.sh");
        tokio::fs::write(
            &fail_ffprobe,
            "#!/bin/sh\necho \"Cannot open https://user:secret@cdn.example.com/v.mkv?token=topsecret\" >&2\nexit 1\n",
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&fail_ffprobe, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        let err = extract_chapter_images(
            Path::new("/bin/true"),
            Path::new("https://cdn.example.com/v.mkv?token=topsecret"),
            &fail_ffprobe,
            &cache_dir,
            88,
            &HashMap::new(),
            None,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            !err.contains("secret") && !err.contains("topsecret"),
            "{err}"
        );

        // 1b. Unsafe schemes and IMDS endpoints are rejected before spawning ffprobe.
        for blocked in [
            "file:///etc/passwd",
            "concat:///etc/passwd",
            "http://169.254.169.254/latest/meta-data/",
            "https://user:secret@cdn.example.com/v.mkv",
        ] {
            let res = extract_chapter_images(
                Path::new("/bin/false"),
                Path::new(blocked),
                Path::new("/bin/false"),
                &cache_dir,
                88,
                &HashMap::new(),
                None,
            )
            .await;
            assert!(
                matches!(res, Err(MediaError::ValidationError(_))),
                "expected ValidationError for {blocked}, got {res:?}"
            );
        }

        // 2. Total chapter extraction failure returns Err (not Ok(imageless chapters))
        //    and passes -rw_timeout for HTTP(S) inputs.
        let args_log = root.join("args.log");
        let two_chapters_ffprobe = root.join("two-chapters-ffprobe.sh");
        tokio::fs::write(
            &two_chapters_ffprobe,
            format!(
                r#"#!/bin/sh
echo "probe: $@" >> "{}"
printf '{{"chapters":[{{"start_time":"1.0"}},{{"start_time":"10.0"}}],"streams":[{{"color_transfer":"smpte2084"}}]}}'
"#,
                args_log.display()
            ),
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(
            &two_chapters_ffprobe,
            std::fs::Permissions::from_mode(0o755),
        )
        .await
        .unwrap();

        let always_fail_ffmpeg = root.join("fail-ffmpeg.sh");
        tokio::fs::write(
            &always_fail_ffmpeg,
            format!(
                "#!/bin/sh\necho \"ffmpeg: $@\" >> \"{}\"\necho \"Server returned 403 Forbidden\" >&2\nexit 1\n",
                args_log.display()
            ),
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&always_fail_ffmpeg, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        let total_fail = extract_chapter_images(
            &always_fail_ffmpeg,
            Path::new("https://cdn.example.com/hdr.mkv?token=abc"),
            &two_chapters_ffprobe,
            &cache_dir,
            89,
            &HashMap::new(),
            None,
        )
        .await;
        assert!(total_fail.is_err(), "all-failed chapters must return Err");
        let logged = tokio::fs::read_to_string(&args_log).await.unwrap();
        assert!(logged.contains("-rw_timeout"), "{logged}");
        assert!(
            logged.contains("-protocol_whitelist http,https,tcp,tls,crypto"),
            "{logged}"
        );
        let ffmpeg_attempts = logged
            .lines()
            .filter(|line| line.starts_with("ffmpeg: "))
            .count();
        assert_eq!(
            ffmpeg_attempts, 1,
            "permanent 403 error must abort on attempt 1 without retrying HDR filters or chapter 2: {logged}"
        );

        // 3. Timeout on chapter 1 aborts immediately (does not retry remaining filters or chapter 2)
        //    and cleans up staged temp files.
        let timeout_log = root.join("timeout.log");
        let fifo = root.join("stall.fifo");
        assert!(
            tokio::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .await
                .unwrap()
                .success()
        );
        let hang_ffmpeg = root.join("hang-ffmpeg.sh");
        tokio::fs::write(
            &hang_ffmpeg,
            format!(
                "#!/bin/sh\necho call >> \"{}\"\nexec cat \"{}\"\n",
                timeout_log.display(),
                fifo.display()
            ),
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&hang_ffmpeg, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        let timed_out = extract_chapter_images_with_timeout(
            &hang_ffmpeg,
            &root.join("movie.mkv"),
            &two_chapters_ffprobe,
            &cache_dir,
            90,
            &HashMap::new(),
            None,
            Duration::from_millis(50),
        )
        .await;
        assert!(matches!(timed_out, Err(MediaError::GatewayTimeout(_))));
        let timeout_calls = tokio::fs::read_to_string(&timeout_log).await.unwrap();
        assert_eq!(
            timeout_calls.lines().count(),
            1,
            "timeout must bail out on first attempt without retrying filters or later chapters"
        );

        // 4. Cancellation terminates running child immediately and discards newly written chapter images.
        let cancel_ready_fifo = root.join("ready.fifo");
        let cancel_block_fifo = root.join("block.fifo");
        for path in [&cancel_ready_fifo, &cancel_block_fifo] {
            assert!(
                tokio::process::Command::new("mkfifo")
                    .arg(path)
                    .status()
                    .await
                    .unwrap()
                    .success()
            );
        }
        let cancel_ffmpeg = root.join("cancel-ffmpeg.sh");
        tokio::fs::write(
            &cancel_ffmpeg,
            format!(
                r#"#!/bin/sh
case "$*" in
  *1.000*)
    for last in "$@"; do :; done
    printf 'first-frame' > "$last"
    exit 0
    ;;
esac
printf 'started\n' > "{}"
exec cat "{}"
"#,
                cancel_ready_fifo.display(),
                cancel_block_fifo.display()
            ),
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&cancel_ffmpeg, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        let cancel_task = {
            let cancel_ffmpeg = cancel_ffmpeg.clone();
            let media = root.join("movie.mkv");
            let probe = two_chapters_ffprobe.clone();
            let cache_dir = cache_dir.clone();
            tokio::spawn(async move {
                extract_chapter_images_with_timeout(
                    &cancel_ffmpeg,
                    &media,
                    &probe,
                    &cache_dir,
                    91,
                    &HashMap::new(),
                    Some(&cancel_rx),
                    Duration::from_secs(30),
                )
                .await
            })
        };
        // Deterministically wait for chapter 2 ffmpeg to start (zero sleep!).
        let _ready = tokio::fs::read_to_string(&cancel_ready_fifo).await.unwrap();
        cancel_tx.send_replace(true);
        let cancelled_res = cancel_task.await.unwrap().unwrap();
        assert!(cancelled_res.is_empty());
        let item_dir = cache_dir.join("chapters/91");
        let mut remaining = tokio::fs::read_dir(&item_dir).await.unwrap();
        assert!(
            remaining.next_entry().await.unwrap().is_none(),
            "newly written chapter 1 image must be cleaned up on cancellation"
        );

        let _ = tokio::fs::remove_dir_all(&root).await;
    }
}
