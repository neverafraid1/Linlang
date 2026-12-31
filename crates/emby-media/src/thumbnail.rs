//! Shared thumbnail filters and Vulkan fallback cooldown.

use std::path::Path;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};

pub(crate) const VULKAN_RETRY_COOLDOWN_SECS: u64 = 300;

static VULKAN_CLOCK_START: LazyLock<std::time::Instant> = LazyLock::new(std::time::Instant::now);

pub(crate) struct VulkanCooldown {
    retry_after_secs: AtomicU64,
}

impl VulkanCooldown {
    pub(crate) const fn new() -> Self {
        Self {
            retry_after_secs: AtomicU64::new(0),
        }
    }

    pub(crate) fn is_in_cooldown_at(&self, now_secs: u64) -> bool {
        now_secs < self.retry_after_secs.load(Ordering::Relaxed)
    }

    pub(crate) fn record_failure_at(&self, now_secs: u64) {
        self.retry_after_secs.store(
            now_secs.saturating_add(VULKAN_RETRY_COOLDOWN_SECS),
            Ordering::Relaxed,
        );
    }
}

static VULKAN_TONEMAP_COOLDOWN: VulkanCooldown = VulkanCooldown::new();

fn vulkan_monotonic_now_secs() -> u64 {
    // Offset by 1 so `0` always represents "no active failure cooldown".
    VULKAN_CLOCK_START.elapsed().as_secs().saturating_add(1)
}

pub(crate) fn is_vulkan_tonemap_disabled() -> bool {
    VULKAN_TONEMAP_COOLDOWN.is_in_cooldown_at(vulkan_monotonic_now_secs())
}

pub(crate) fn mark_vulkan_tonemap_disabled() {
    VULKAN_TONEMAP_COOLDOWN.record_failure_at(vulkan_monotonic_now_secs());
}

pub(crate) async fn has_vulkan_gpu_node_at(nvidiactl: &Path, dri_dir: &Path) -> bool {
    if tokio::fs::try_exists(nvidiactl).await.unwrap_or(false) {
        return true;
    }
    let Ok(mut entries) = tokio::fs::read_dir(dri_dir).await else {
        return false;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with("renderD") && name.len() > "renderD".len())
        {
            return true;
        }
    }
    false
}

pub(crate) async fn can_attempt_vulkan_tonemap() -> bool {
    !is_vulkan_tonemap_disabled()
        && has_vulkan_gpu_node_at(Path::new("/dev/nvidiactl"), Path::new("/dev/dri")).await
}

pub(crate) fn is_hdr_video_stream_json(stream: &serde_json::Value) -> bool {
    let field_matches = |key: &str, pred: fn(&str) -> bool| -> bool {
        stream
            .get(key)
            .and_then(serde_json::Value::as_str)
            .is_some_and(|val| pred(&val.to_ascii_lowercase()))
    };

    if field_matches("color_transfer", |trc| {
        matches!(trc, "smpte2084" | "smpte428" | "arib-std-b67")
    }) {
        return true;
    }
    if field_matches("color_primaries", |pri| pri.starts_with("bt2020"))
        || field_matches("color_space", |spc| spc.starts_with("bt2020"))
    {
        return true;
    }
    if field_matches("codec_tag_string", |tag| {
        matches!(tag, "dvh1" | "dvhe" | "dvav" | "dav1")
    }) {
        return true;
    }
    if let Some(side_data) = stream
        .get("side_data_list")
        .and_then(serde_json::Value::as_array)
    {
        for entry in side_data {
            if entry.get("dv_profile").is_some() {
                return true;
            }
            if entry
                .get("side_data_type")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|kind| kind.to_ascii_lowercase().contains("dovi"))
            {
                return true;
            }
        }
    }
    false
}

pub(crate) fn ffprobe_json_has_hdr_video(json: &serde_json::Value) -> bool {
    json.get("streams")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|streams| streams.iter().any(is_hdr_video_stream_json))
}

pub(crate) fn vulkan_libplacebo_tonemap_filter(width: i32, prefix: Option<&str>) -> String {
    let core = format!(
        "libplacebo=w={width}:h=-2:colorspace=bt709:color_primaries=bt709:color_trc=iec61966-2-1:range=pc:tonemapping=hable:apply_dolbyvision=1:format=yuvj420p"
    );
    match prefix {
        Some(pre) if !pre.is_empty() => format!("{pre},{core}"),
        _ => core,
    }
}

pub(crate) fn software_zscale_tonemap_filter(width: i32, prefix: Option<&str>) -> String {
    let core = format!(
        "zscale=t=linear:npl=100,format=gbrpf32le,zscale=p=bt709,tonemap=tonemap=hable:desat=0,zscale=t=bt709:m=bt709:r=pc,format=yuvj420p,scale={width}:-2:in_range=pc:out_range=pc"
    );
    match prefix {
        Some(pre) if !pre.is_empty() => format!("{pre},{core}"),
        _ => core,
    }
}

pub(crate) fn configure_vulkan(command: &mut tokio::process::Command, enabled: bool) {
    if enabled {
        command.args(["-init_hw_device", "vulkan=vk", "-filter_hw_device", "vk"]);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FilterAttempt {
    Succeeded,
    FallbackToNextFilter,
    StopWithoutFallback,
}

const PERMANENT_MEDIA_INPUT_ERRORS: &[&str] = &[
    "invalid data found when processing input",
    "moov atom not found",
    "end of file",
    "server returned 4",
    "server returned 5",
    "http error 4",
    "http error 5",
    "connection refused",
    "connection reset",
    "connection timed out",
    "name or service not known",
    "temporary failure in name resolution",
    "protocol not on whitelist",
    "protocol not found",
    "input/output error",
    "no space left on device",
    "read-only file system",
];

const OS_PATH_OR_PERMISSION_ERRORS: &[&str] = &[
    "no such file or directory",
    "permission denied",
    "operation not permitted",
    "is a directory",
];

/// Unambiguous GPU / Vulkan hardware device initialization markers that remain
/// retryable even when the underlying OS message contains `Permission denied`
/// or `No such file or directory` (e.g. Docker `/dev/dri/renderD128: Permission
/// denied`). Deliberately omits bare `"vulkan"` / `"libplacebo"` so media paths
/// like `/media/vulkan_hdr.mkv: No such file or directory` stay permanent errors.
const GPU_DEVICE_INIT_MARKERS: &[&str] = &[
    "avhwdevicecontext",
    "device creation failed",
    "init_hw_device",
    "/dev/dri/",
    "failed to create a hardware device",
    "cannot load libvulkan",
    "vk_error_",
];

const RETRYABLE_HDR_FILTER_ERRORS: &[&str] = &[
    "libplacebo",
    "vulkan",
    "zscale",
    "tonemap",
    "no such filter",
    "failed to configure",
    "cannot create filter",
    "cannot create buffer",
    "function not implemented",
    "unsupported pixel format",
    "unsupported color",
    "unsupported transfer",
    "unsupported format",
    "hwdevice",
    "init_hw_device",
    "device creation failed",
    "failed to create a hardware device",
    "failed to set value",
    "impossible to convert between the formats",
    "error reinitializing filters",
    "filtergraph",
    "vk_",
    "colorspace",
    "color transfer",
    "color primaries",
    "color matrix",
    "code 3074",
];

pub(crate) fn is_permanent_media_input_error(stderr: &[u8]) -> bool {
    let text = String::from_utf8_lossy(stderr).to_ascii_lowercase();
    PERMANENT_MEDIA_INPUT_ERRORS
        .iter()
        .any(|needle| text.contains(needle))
        || (OS_PATH_OR_PERMISSION_ERRORS
            .iter()
            .any(|needle| text.contains(needle))
            && !GPU_DEVICE_INIT_MARKERS
                .iter()
                .any(|marker| text.contains(marker)))
}

/// Explicit allowlist of HDR filter/device initialization errors eligible for
/// fallback (`vulkan/libplacebo` -> `zscale` -> plain `scale`). Fails closed on
/// empty stderr or any permanent input/permission/HTTP/corrupt-media error so
/// non-filter failures propagate immediately without retrying or tripping
/// Vulkan cooldown.
pub(crate) fn is_retryable_hdr_filter_error(stderr: &[u8]) -> bool {
    let text = String::from_utf8_lossy(stderr).to_ascii_lowercase();
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return false;
    }
    if PERMANENT_MEDIA_INPUT_ERRORS
        .iter()
        .any(|needle| trimmed.contains(needle))
    {
        return false;
    }
    if OS_PATH_OR_PERMISSION_ERRORS
        .iter()
        .any(|needle| trimmed.contains(needle))
    {
        return GPU_DEVICE_INIT_MARKERS
            .iter()
            .any(|marker| trimmed.contains(marker));
    }
    RETRYABLE_HDR_FILTER_ERRORS
        .iter()
        .any(|needle| trimmed.contains(needle))
}

/// A failed Vulkan attempt only triggers cooldown if a fallback actually succeeds.
/// Errors (such as timeouts, cancellation, spawn failures, or non-allowlisted
/// permanent FFmpeg errors) propagate immediately without retrying fallback
/// filters or tripping Vulkan cooldown.
pub(crate) async fn extract<F, Fut>(
    hdr: bool,
    width: i32,
    prefix: Option<&str>,
    plain: String,
    mut attempt: F,
) -> crate::error::MediaResult<bool>
where
    F: FnMut(String, bool, bool) -> Fut,
    Fut: std::future::Future<Output = crate::error::MediaResult<FilterAttempt>>,
{
    let vulkan = hdr && can_attempt_vulkan_tonemap().await;
    if vulkan {
        match attempt(vulkan_libplacebo_tonemap_filter(width, prefix), true, false).await? {
            FilterAttempt::Succeeded => return Ok(true),
            FilterAttempt::StopWithoutFallback => return Ok(false),
            FilterAttempt::FallbackToNextFilter => {}
        }
    }
    let success = if hdr {
        match attempt(software_zscale_tonemap_filter(width, prefix), false, false).await? {
            FilterAttempt::Succeeded => true,
            FilterAttempt::StopWithoutFallback => false,
            FilterAttempt::FallbackToNextFilter => {
                matches!(attempt(plain, false, true).await?, FilterAttempt::Succeeded)
            }
        }
    } else {
        matches!(attempt(plain, false, true).await?, FilterAttempt::Succeeded)
    };
    if vulkan && success {
        mark_vulkan_tonemap_disabled();
    }
    Ok(success)
}

/// Apply input restrictions before both FFmpeg and FFprobe open the source.
pub(crate) fn apply_input_options(command: &mut tokio::process::Command, input: &str) {
    if !crate::strm::is_remote_target(input) {
        command.args(["-format_whitelist", crate::strm::LOCAL_MEDIA_FORMATS]);
    } else if crate::command::supports_rw_timeout(input) {
        command.args(["-rw_timeout", crate::command::REMOTE_IO_TIMEOUT_MICROS]);
    }
}

pub(crate) fn redact_input_for_error(input: &str) -> String {
    if crate::strm::is_remote_target(input) {
        crate::strm::redact_media_url(input)
    } else {
        input.to_owned()
    }
}

pub(crate) fn format_redacted_process_error(
    context: &str,
    status: std::process::ExitStatus,
    stderr: &[u8],
) -> crate::error::MediaError {
    let raw = String::from_utf8_lossy(stderr);
    let redacted = crate::strm::redact_media_urls_in_text(raw.trim());
    let detail: String = redacted.chars().take(1_000).collect();
    if detail.is_empty() {
        crate::error::MediaError::InternalError(format!("{context} exited with {status}"))
    } else {
        crate::error::MediaError::InternalError(format!("{context} exited with {status}: {detail}"))
    }
}

#[derive(Debug)]
pub(crate) enum SubprocessOutcome {
    Exited(std::process::Output),
    TimedOut,
    Cancelled,
}

enum WaitResult {
    Exited(std::process::ExitStatus),
    TimedOut,
    Cancelled,
    IoError(std::io::Error),
}

const MAX_CAPTURED_STDOUT_BYTES: usize = 8 * 1024 * 1024;
const MAX_CAPTURED_STDERR_BYTES: usize = 64 * 1024;

async fn read_pipe_bounded(
    pipe: Option<impl tokio::io::AsyncRead + Unpin>,
    limit: usize,
) -> std::io::Result<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    let Some(pipe) = pipe else {
        return Ok(Vec::new());
    };
    let mut buf = Vec::new();
    let mut limited = pipe.take(limit as u64);
    limited.read_to_end(&mut buf).await?;
    let mut rest = limited.into_inner();
    let mut discard = [0_u8; 4096];
    while rest.read(&mut discard).await? > 0 {}
    Ok(buf)
}

async fn wait_child_with_timeout_and_cancel(
    child: &mut tokio::process::Child,
    timeout: std::time::Duration,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
) -> WaitResult {
    let wait_with_timeout = async {
        match tokio::time::timeout(timeout, child.wait()).await {
            Ok(Ok(status)) => WaitResult::Exited(status),
            Ok(Err(err)) => WaitResult::IoError(err),
            Err(_) => WaitResult::TimedOut,
        }
    };
    let Some(rx) = cancel_rx else {
        return wait_with_timeout.await;
    };
    let mut rx = rx.clone();
    if *rx.borrow() {
        return WaitResult::Cancelled;
    }
    tokio::select! {
        biased;
        _ = rx.wait_for(|cancelled| *cancelled) => WaitResult::Cancelled,
        outcome = wait_with_timeout => outcome,
    }
}

/// Shared cancellable subprocess runner for chapter and BIF extraction.
///
/// Drains stdout/stderr concurrently to prevent pipe deadlocks and ALWAYS
/// kills and reaps the child (`child.kill().await`) before returning on
/// timeout, cancellation, or wait error so callers can safely clean up
/// temporary files without racing a still-running FFmpeg process.
pub(crate) async fn run_cancellable_output(
    mut command: tokio::process::Command,
    timeout: std::time::Duration,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
) -> std::io::Result<SubprocessOutcome> {
    if cancel_rx.is_some_and(|rx| *rx.borrow()) {
        return Ok(SubprocessOutcome::Cancelled);
    }
    let mut child = command.spawn()?;
    let stdout_task = tokio::spawn(read_pipe_bounded(
        child.stdout.take(),
        MAX_CAPTURED_STDOUT_BYTES,
    ));
    let stderr_task = tokio::spawn(read_pipe_bounded(
        child.stderr.take(),
        MAX_CAPTURED_STDERR_BYTES,
    ));

    match wait_child_with_timeout_and_cancel(&mut child, timeout, cancel_rx).await {
        WaitResult::Exited(status) => {
            let stdout = stdout_task
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or_default();
            let stderr = stderr_task
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or_default();
            Ok(SubprocessOutcome::Exited(std::process::Output {
                status,
                stdout,
                stderr,
            }))
        }
        WaitResult::TimedOut => {
            let _ = child.kill().await;
            stdout_task.abort();
            stderr_task.abort();
            Ok(SubprocessOutcome::TimedOut)
        }
        WaitResult::Cancelled => {
            let _ = child.kill().await;
            stdout_task.abort();
            stderr_task.abort();
            Ok(SubprocessOutcome::Cancelled)
        }
        WaitResult::IoError(err) => {
            let _ = child.kill().await;
            stdout_task.abort();
            stderr_task.abort();
            Err(err)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn extract_propagates_timeout_errors_immediately_without_retrying_filters() {
        let mut attempts = 0usize;
        let result = extract(
            true,
            320,
            None,
            "scale=320:-1".into(),
            |_filter, _vulkan, _last| {
                attempts += 1;
                async { Err(crate::error::MediaError::GatewayTimeout("timed out".into())) }
            },
        )
        .await;
        assert!(matches!(
            result,
            Err(crate::error::MediaError::GatewayTimeout(_))
        ));
        assert_eq!(
            attempts, 1,
            "timeout must abort immediately instead of retrying fallback filters"
        );
    }

    #[tokio::test]
    async fn extract_stops_without_fallback_when_attempt_requests_stop() {
        let mut attempts = 0usize;
        let result = extract(
            true,
            320,
            None,
            "scale=320:-1".into(),
            |_filter, _vulkan, _last| {
                attempts += 1;
                async { Ok(FilterAttempt::StopWithoutFallback) }
            },
        )
        .await
        .unwrap();
        assert!(!result);
        assert_eq!(attempts, 1);
    }

    #[test]
    fn retryable_hdr_filter_error_allowlists_filter_failures_and_rejects_permanent_errors() {
        for retryable in [
            b"Device creation failed: -12\nFailed to set value 'vulkan=vk' for option 'init_hw_device'".as_slice(),
            b"/dev/dri/renderD128: Permission denied".as_slice(),
            b"[AVHWDeviceContext @ 0x1] Failed to open /dev/dri/renderD128: Permission denied\nDevice creation failed: -13".as_slice(),
            b"Cannot load libvulkan.so.1: No such file or directory".as_slice(),
            b"No such filter: 'libplacebo'".as_slice(),
            b"[Parsed_zscale_0] code 3074: no path between colorspaces".as_slice(),
            b"Error reinitializing filters! Function not implemented".as_slice(),
            b"Failed to configure input pad on Parsed_tonemap_3".as_slice(),
            b"Impossible to convert between the formats supported by the filter 'graph 0 input'".as_slice(),
        ] {
            assert!(
                is_retryable_hdr_filter_error(retryable),
                "expected HDR filter error to be retryable: {}",
                String::from_utf8_lossy(retryable)
            );
        }

        assert!(!is_permanent_media_input_error(
            b"/dev/dri/renderD128: Permission denied"
        ));
        assert!(is_permanent_media_input_error(
            b"/media/vulkan_hdr.mkv: No such file or directory"
        ));
        assert!(is_permanent_media_input_error(
            b"/media/libplacebo.mkv: Permission denied"
        ));

        for permanent in [
            b"".as_slice(),
            b"   \n".as_slice(),
            b"/media/vulkan_hdr.mkv: No such file or directory".as_slice(),
            b"/media/libplacebo.mkv: Permission denied".as_slice(),
            b"[https @ 0x1] HTTP error 403 Forbidden".as_slice(),
            b"Server returned 404 Not Found".as_slice(),
            b"Invalid data found when processing input".as_slice(),
            b"moov atom not found".as_slice(),
            b"Protocol 'file' not on whitelist 'http,https,tcp,tls,crypto'!".as_slice(),
            b"Cannot allocate memory".as_slice(),
            b"Cannot create thread: Resource temporarily unavailable".as_slice(),
            b"Unsupported codec id 999".as_slice(),
        ] {
            assert!(
                !is_retryable_hdr_filter_error(permanent),
                "expected permanent/unknown error NOT to retry HDR fallback: {}",
                String::from_utf8_lossy(permanent)
            );
        }
    }

    #[test]
    fn redacted_process_error_strips_remote_credentials_and_tokens() {
        assert_eq!(
            redact_input_for_error("https://u:pw@cdn.example.com/v.mkv?token=secret"),
            "https://***@cdn.example.com/v.mkv?***"
        );
        assert_eq!(redact_input_for_error("/media/v.mkv"), "/media/v.mkv");
    }
}
