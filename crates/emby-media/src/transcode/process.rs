use super::*;

#[derive(Default)]
pub(super) struct StderrCapture {
    pub(super) tail: String,
    pub(super) total_bytes: u64,
}

impl TranscodeManager {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn track_child(
        &self,
        mut child: Child,
        stderr: Option<ChildStderr>,
        mode: &'static str,
        task: TranscodeTaskInfo,
        hls_storage_id: Option<String>,
        hls_outcome_tx: Option<watch::Sender<ProcessOutcome>>,
        permit: DynamicGatePermit,
    ) -> (watch::Sender<bool>, watch::Receiver<ProcessOutcome>) {
        let session_id = task.session_id.clone();
        let generation = task.generation;
        let uses_hardware = task.plan.hardware.is_some();
        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        let (proc_outcome_tx, proc_outcome_rx) = watch::channel(ProcessOutcome::Running);
        let stderr_handle = stderr.map(spawn_stderr_collector);

        if let Some(previous) = self.process_controls.insert(
            session_id.clone(),
            ProcessControl {
                generation,
                cancel_tx: cancel_tx.clone(),
                outcome_rx: proc_outcome_rx.clone(),
            },
        ) {
            let _ = previous.cancel_tx.send(true);
        }
        // Register before the monitor starts so an immediately exiting process
        // cannot leave behind a stale task entry.
        self.active_tasks.insert(session_id.clone(), task);
        self.transcode_started_notify.notify_waiters();

        let clock_base = self.clock_base;
        let tasks = Arc::clone(&self.active_tasks);
        let controls = Arc::clone(&self.process_controls);
        let hls_outputs = Arc::clone(&self.hls_outputs);
        let hls_sessions = Arc::clone(&self.hls_sessions);
        let hls_reaper_notify = Arc::clone(&self.hls_reaper_notify);
        let transcode_ended = Arc::clone(&self.transcode_ended_notify);
        tokio::spawn(async move {
            let mut was_cancelled = false;
            let status = tokio::select! {
                status = child.wait() => status,
                changed = cancel_rx.changed() => {
                    if changed.is_ok()
                        && *cancel_rx.borrow()
                    {
                        was_cancelled = true;
                        if let Err(error) = child.start_kill() {
                            warn!(%session_id, mode, %error, "FFmpeg kill error");
                        }
                    }
                    child.wait().await
                }
            };
            // Release the concurrency permit once the OS child has exited and
            // BEFORE signalling `outcome_tx`, so a software fallback triggered
            // on unexpected exit can acquire a slot even when
            // `MaxConcurrentTranscodes == 1`.
            drop(permit);

            let stderr_capture = collect_stderr_tail(stderr_handle).await;
            let completed_successfully = status.as_ref().is_ok_and(|status| status.success());
            let outcome = classify_process_exit(
                &session_id,
                mode,
                uses_hardware,
                status,
                was_cancelled,
                &stderr_capture,
            );

            tasks.remove_if(&session_id, |_, task| task.generation == generation);
            controls.remove_if(&session_id, |_, control| control.generation == generation);

            if let Some(storage_id) = hls_storage_id {
                // Keep completed VOD sessions mapped in `hls_sessions` until
                // `stop_for_caller` or the reaper removes them so playlist
                // refreshes near EOF still serve `#EXT-X-ENDLIST` instead of
                // restarting a new FFmpeg transcode from 00:00.
                if !completed_successfully {
                    hls_sessions
                        .remove_if(&session_id, |_, session| session.storage_id == storage_id);
                }
                if let Some(output) = hls_outputs.get(&storage_id) {
                    let prev_completed = output.completed_at_unix.load(Ordering::Acquire);
                    output
                        .completed_successfully
                        .store(completed_successfully, Ordering::Release);
                    if prev_completed <= 0 {
                        output
                            .completed_at_unix
                            .store(monotonic_now_secs(clock_base), Ordering::Release);
                    }
                    if !completed_successfully || prev_completed > 0 {
                        hls_reaper_notify.notify_one();
                    }
                }
            }
            transcode_ended.notify_waiters();
            if let Some(outcome_tx) = hls_outcome_tx {
                let _ = outcome_tx.send(outcome.clone());
            }
            let _ = proc_outcome_tx.send(outcome);
        });
        (cancel_tx, proc_outcome_rx)
    }
}

const PERMANENT_INPUT_OR_NETWORK_PATTERNS: &[&str] = &[
    "error opening input",
    "invalid data found when processing input",
    "moov atom not found",
    "server returned 4",
    "server returned 5",
    "connection refused",
    "connection timed out",
    "name or service not known",
    "temporary failure in name resolution",
    "protocol not on whitelist",
    "could not find codec parameters",
];

const OS_PATH_ERROR_PATTERNS: &[&str] = &[
    "no such file or directory",
    "permission denied",
    "operation not permitted",
    "is a directory",
];

const HARDWARE_DEVICE_INIT_MARKERS: &[&str] = &[
    "avhwdevicecontext",
    "device creation failed",
    "failed to initialise vaapi",
    "failed to initialize vaapi",
    "cannot load libcuda",
    "cannot load libnvcuvid",
    "/dev/dri/",
];

const HARDWARE_FALLBACK_ALLOWLIST_PATTERNS: &[&str] = &[
    "cannot load libcuda",
    "cannot load libnvcuvid",
    "no nvenc capable devices",
    "no capable devices found",
    "device creation failed",
    "failed to initialise vaapi",
    "failed to initialize vaapi",
    "failed to create a hardware device",
    "failed to create direct3d",
    "avhwdevicecontext",
    "avhwframescontext",
    "h264_nvenc",
    "hevc_nvenc",
    "av1_nvenc",
    "h264_vaapi",
    "hevc_vaapi",
    "h264_qsv",
    "hevc_qsv",
    "h264_videotoolbox",
    "hevc_videotoolbox",
    "nvenc",
    "cuda_error",
    "cuvid",
    "vaapi_",
    "vaapi ",
    " vaapi",
    "qsv_",
    "qsv ",
    " qsv",
    "libmfx",
    "mfx_",
    "videotoolbox",
    "hwaccel",
    "hwupload",
    "hwdownload",
    "scale_cuda",
    "scale_vaapi",
    "scale_qsv",
    "vpp_qsv",
    "impossible to convert between the formats",
    "error while opening encoder",
    "openencodesessionex failed",
    "openencode session failed",
    "incompatible client key",
    "driver does not support",
];

/// Explicit allowlist classifying whether an FFmpeg non-zero exit stderr tail
/// reflects a hardware init/device/encoder/hwfilter failure eligible for CPU
/// fallback, excluding permanent input, permission, HTTP, and corrupt-media errors.
pub(super) fn is_hardware_fallback_eligible_stderr(stderr_tail: &str) -> bool {
    let lower = stderr_tail.to_ascii_lowercase();
    if PERMANENT_INPUT_OR_NETWORK_PATTERNS
        .iter()
        .any(|pattern| lower.contains(pattern))
    {
        return false;
    }
    if OS_PATH_ERROR_PATTERNS
        .iter()
        .any(|pattern| lower.contains(pattern))
    {
        return HARDWARE_DEVICE_INIT_MARKERS
            .iter()
            .any(|marker| lower.contains(marker));
    }
    HARDWARE_FALLBACK_ALLOWLIST_PATTERNS
        .iter()
        .any(|pattern| lower.contains(pattern))
}

fn classify_process_exit(
    session_id: &str,
    mode: &'static str,
    uses_hardware: bool,
    status: std::io::Result<std::process::ExitStatus>,
    was_cancelled: bool,
    stderr: &StderrCapture,
) -> ProcessOutcome {
    if was_cancelled {
        if let Ok(exit) = status
            && !exit.success()
        {
            debug!(
                %session_id,
                mode,
                %exit,
                stderr_bytes = stderr.total_bytes,
                "FFmpeg cancelled"
            );
        }
        return ProcessOutcome::Cancelled;
    }
    match status {
        Ok(exit) if exit.success() => {
            if !stderr.tail.is_empty() {
                debug!(
                    %session_id,
                    mode,
                    stderr_bytes = stderr.total_bytes,
                    stderr_tail = %stderr.tail,
                    "FFmpeg completed with stderr output"
                );
            }
            ProcessOutcome::Succeeded
        }
        Ok(exit) => {
            let hardware_fallback_eligible =
                uses_hardware && is_hardware_fallback_eligible_stderr(&stderr.tail);
            warn!(
                %session_id,
                mode,
                %exit,
                hardware_fallback_eligible,
                stderr_bytes = stderr.total_bytes,
                stderr_tail = %stderr.tail,
                "FFmpeg exited unexpectedly with non-zero status"
            );
            ProcessOutcome::Failed {
                reason: format!("FFmpeg {mode} exited with status {exit}"),
                hardware_fallback_eligible,
            }
        }
        Err(error) => {
            error!(
                %session_id,
                mode,
                %error,
                stderr_bytes = stderr.total_bytes,
                stderr_tail = %stderr.tail,
                "FFmpeg process wait failed"
            );
            ProcessOutcome::Failed {
                reason: format!("FFmpeg {mode} wait failed: {error}"),
                hardware_fallback_eligible: false,
            }
        }
    }
}

async fn collect_stderr_tail(
    handle: Option<tokio::task::JoinHandle<StderrCapture>>,
) -> StderrCapture {
    let Some(handle) = handle else {
        return StderrCapture::default();
    };
    match tokio::time::timeout(Duration::from_millis(250), handle).await {
        Ok(Ok(capture)) => capture,
        _ => StderrCapture::default(),
    }
}

pub(super) fn redacted_ffmpeg_args(args: &[String]) -> Vec<String> {
    let mut redact_next_input = false;
    args.iter()
        .map(|arg| {
            if redact_next_input {
                redact_next_input = false;
                if arg.contains("://") {
                    return redact_media_url(arg);
                }
            }
            if arg == "-i" {
                redact_next_input = true;
            }
            arg.clone()
        })
        .collect()
}

pub(super) fn spawn_stderr_collector(
    stderr: ChildStderr,
) -> tokio::task::JoinHandle<StderrCapture> {
    tokio::spawn(async move {
        let mut stderr = stderr;
        let mut chunk = [0_u8; 8 * 1024];
        let mut tail = Vec::with_capacity(FFMPEG_STDERR_TAIL_LIMIT);
        let mut total_bytes = 0_u64;

        loop {
            match stderr.read(&mut chunk).await {
                Ok(0) => break,
                Ok(read) => {
                    total_bytes = total_bytes.saturating_add(read as u64);
                    append_bounded_tail(&mut tail, &chunk[..read]);
                }
                Err(_) => break,
            }
        }

        let tail = if tail.is_empty() {
            String::new()
        } else {
            let text = String::from_utf8_lossy(&tail);
            redact_media_urls_in_text(&text)
        };
        StderrCapture { tail, total_bytes }
    })
}

pub(super) fn append_bounded_tail(tail: &mut Vec<u8>, chunk: &[u8]) {
    if chunk.len() >= FFMPEG_STDERR_TAIL_LIMIT {
        tail.clear();
        tail.extend_from_slice(&chunk[chunk.len() - FFMPEG_STDERR_TAIL_LIMIT..]);
        return;
    }
    let overflow = tail
        .len()
        .saturating_add(chunk.len())
        .saturating_sub(FFMPEG_STDERR_TAIL_LIMIT);
    if overflow > 0 {
        tail.drain(..overflow);
    }
    tail.extend_from_slice(chunk);
}
