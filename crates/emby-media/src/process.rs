//! Process helpers for media subprocesses.

use std::ffi::OsStr;

/// Proxy-related environment variables that media subprocesses must not inherit.
pub const MEDIA_PROXY_ENV_VARS: [&str; 8] = [
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
];

/// Force media subprocesses to access STRM/remote media targets directly.
///
/// Metadata providers may use Linlang's configured proxy, but media traffic is a
/// user-provided source and must not be routed through process or system proxy
/// configuration.
pub fn force_direct_media_network(
    command: &mut tokio::process::Command,
) -> &mut tokio::process::Command {
    for var in MEDIA_PROXY_ENV_VARS {
        command.env_remove(var);
    }
    command
}

/// Start with direct media networking and terminate the child if its owner is dropped.
pub fn media_command(path: impl AsRef<OsStr>) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(path);
    force_direct_media_network(&mut command).kill_on_drop(true);
    command
}

/// Shared by the startup check and administrator diagnostics. A successful
/// exit alone would also accept an unrelated executable.
pub async fn binary_version(path: &std::path::Path, tool: &str) -> crate::MediaResult<String> {
    use crate::MediaError;
    let mut command = media_command(path);
    command.arg("-version");
    let output = tokio::time::timeout(std::time::Duration::from_secs(10), command.output())
        .await
        .map_err(|_| MediaError::GatewayTimeout(format!("{tool} 版本检查超时")))??;
    if !output.status.success() {
        return Err(MediaError::InternalError(format!(
            "{tool} 退出状态为 {}",
            output.status
        )));
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let version = text
        .lines()
        .next()
        .and_then(|line| line.strip_prefix(&format!("{tool} version ")))
        .and_then(|line| line.split_whitespace().next())
        .ok_or_else(|| MediaError::InternalError(format!("未识别到 {tool} 版本")))?;
    Ok(version.to_owned())
}

pub fn extraction_command(ffmpeg_path: &std::path::Path) -> tokio::process::Command {
    let mut command = media_command(ffmpeg_path);
    command
        .args(["-hide_banner", "-nostdin", "-loglevel", "error", "-y"])
        .stdout(std::process::Stdio::null());
    command
}

pub fn encoder_is_available(encoders: &str, name: &str) -> bool {
    encoders.lines().any(|line| {
        let mut parts = line.split_whitespace();
        matches!(parts.next(), Some(flags) if flags.starts_with('V')) && parts.next() == Some(name)
    })
}

pub async fn video_encoders(path: &std::path::Path) -> crate::MediaResult<String> {
    use crate::MediaError;
    let mut command = media_command(path);
    command.args(["-hide_banner", "-encoders"]);
    let output = tokio::time::timeout(std::time::Duration::from_secs(10), command.output())
        .await
        .map_err(|_| MediaError::GatewayTimeout("FFmpeg encoder probe timed out".into()))??;
    if !output.status.success() {
        return Err(MediaError::InternalError(format!(
            "FFmpeg encoder probe exited with {}",
            output.status
        )));
    }
    String::from_utf8(output.stdout)
        .map_err(|_| MediaError::InternalError("Invalid FFmpeg encoder listing".into()))
}
/// Upper bounds for captured stdout and stderr when running a short-lived media
/// subprocess. Both pipes are always drained to EOF while capturing only up to
/// these limits so a chatty FFmpeg/FFprobe process can neither deadlock a full
/// OS pipe buffer nor exhaust memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubprocessOutputLimits {
    pub max_stdout_bytes: usize,
    pub max_stderr_bytes: usize,
}

impl SubprocessOutputLimits {
    pub const DEFAULT_MAX_STDOUT_BYTES: usize = 8 * 1024 * 1024;
    pub const DEFAULT_MAX_STDERR_BYTES: usize = 64 * 1024;
}

impl Default for SubprocessOutputLimits {
    fn default() -> Self {
        Self {
            max_stdout_bytes: Self::DEFAULT_MAX_STDOUT_BYTES,
            max_stderr_bytes: Self::DEFAULT_MAX_STDERR_BYTES,
        }
    }
}

/// Output captured from a completed media subprocess with URL credentials and
/// query tokens already redacted from `stderr`.
#[derive(Debug)]
pub struct RedactedSubprocessOutput {
    pub status: std::process::ExitStatus,
    pub stdout: Vec<u8>,
    pub stderr: String,
}

/// Terminal state of a cancellable, timeout-bounded media subprocess.
#[derive(Debug)]
pub enum SubprocessOutcome {
    Exited(RedactedSubprocessOutput),
    TimedOut,
    Cancelled,
}

enum ChildWaitOutcome {
    Finished {
        status: std::io::Result<std::process::ExitStatus>,
        stdout: std::io::Result<Vec<u8>>,
        stderr: std::io::Result<Vec<u8>>,
    },
    TimedOut,
    Cancelled,
}

async fn read_pipe_bounded<R>(pipe: Option<R>, limit: usize) -> std::io::Result<Vec<u8>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    use tokio::io::AsyncReadExt;

    let Some(mut pipe) = pipe else {
        return Ok(Vec::new());
    };
    let mut captured = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        let read = pipe.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        let remaining = limit.saturating_sub(captured.len());
        if remaining > 0 {
            captured.extend_from_slice(&chunk[..read.min(remaining)]);
        }
    }
    Ok(captured)
}

async fn kill_and_reap(child: &mut tokio::process::Child) {
    let _ = child.start_kill();
    let _ = child.wait().await;
}

/// Wait for an already-spawned media subprocess while concurrently draining
/// piped stdout/stderr up to `limits`, honouring `timeout` and `cancel_rx`.
///
/// On timeout, cancellation, or wait error, explicitly terminates and reaps the
/// child (`start_kill()` followed by `wait().await`) before returning so
/// concurrency permits are never released and temporary files are never removed
/// while the child is still alive in the kernel. Captured `stderr` is redacted
/// via [`crate::strm::redact_media_urls_in_text`].
pub async fn run_child_cancellable(
    child: &mut tokio::process::Child,
    timeout: std::time::Duration,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
    limits: SubprocessOutputLimits,
) -> std::io::Result<SubprocessOutcome> {
    if cancel_rx.is_some_and(|rx| *rx.borrow()) {
        kill_and_reap(child).await;
        return Ok(SubprocessOutcome::Cancelled);
    }

    let outcome = {
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let run = async {
            let (status, stdout, stderr) = tokio::join!(
                child.wait(),
                read_pipe_bounded(stdout, limits.max_stdout_bytes),
                read_pipe_bounded(stderr, limits.max_stderr_bytes),
            );
            ChildWaitOutcome::Finished {
                status,
                stdout,
                stderr,
            }
        };
        match emby_core::concurrency::until_cancelled(cancel_rx, tokio::time::timeout(timeout, run))
            .await
        {
            None => ChildWaitOutcome::Cancelled,
            Some(Err(_)) => ChildWaitOutcome::TimedOut,
            Some(Ok(finished)) => finished,
        }
    };

    match outcome {
        ChildWaitOutcome::Finished {
            status,
            stdout,
            stderr,
        } => {
            let status = match status {
                Ok(status) => status,
                Err(error) => {
                    kill_and_reap(child).await;
                    return Err(error);
                }
            };
            let stdout = stdout?;
            let raw_stderr = stderr?;
            let stderr_text = String::from_utf8_lossy(&raw_stderr);
            let stderr = crate::strm::redact_media_urls_in_text(&stderr_text);
            Ok(SubprocessOutcome::Exited(RedactedSubprocessOutput {
                status,
                stdout,
                stderr,
            }))
        }
        ChildWaitOutcome::TimedOut => {
            kill_and_reap(child).await;
            Ok(SubprocessOutcome::TimedOut)
        }
        ChildWaitOutcome::Cancelled => {
            kill_and_reap(child).await;
            Ok(SubprocessOutcome::Cancelled)
        }
    }
}

/// Spawn `command` and run it via [`run_child_cancellable`]. Skips spawning
/// entirely when `cancel_rx` is already asserted.
pub async fn run_cancellable_output(
    mut command: tokio::process::Command,
    timeout: std::time::Duration,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
    limits: SubprocessOutputLimits,
) -> std::io::Result<SubprocessOutcome> {
    if cancel_rx.is_some_and(|rx| *rx.borrow()) {
        return Ok(SubprocessOutcome::Cancelled);
    }
    let mut child = command.spawn()?;
    run_child_cancellable(&mut child, timeout, cancel_rx, limits).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_media_network_strips_proxy_variables() {
        let command = media_command("ffmpeg");
        let environment: std::collections::HashMap<_, _> = command
            .as_std()
            .get_envs()
            .map(|(name, value)| {
                (
                    name.to_string_lossy().into_owned(),
                    value.map(|value| value.to_string_lossy().into_owned()),
                )
            })
            .collect();

        assert_eq!(environment.get("HTTP_PROXY"), Some(&None));
        assert_eq!(environment.get("HTTPS_PROXY"), Some(&None));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_cancellable_output_redacts_stderr_urls_and_bounds_capture() {
        let mut command = media_command("sh");
        command
            .args([
                "-c",
                "echo 'failed opening https://user:pw@cdn.example.com/v.mkv?token=topsecret' >&2; exit 1",
            ])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        let outcome = run_cancellable_output(
            command,
            std::time::Duration::from_secs(5),
            None,
            SubprocessOutputLimits::default(),
        )
        .await
        .unwrap();
        let SubprocessOutcome::Exited(output) = outcome else {
            panic!("expected process exit, got {outcome:?}");
        };
        assert!(!output.status.success());
        assert!(!output.stderr.contains("pw"));
        assert!(!output.stderr.contains("topsecret"));
        assert!(
            output
                .stderr
                .contains("https://***@cdn.example.com/v.mkv?***"),
            "unexpected stderr: {}",
            output.stderr
        );

        let mut noisy = media_command("sh");
        noisy
            .args(["-c", "printf '%0100d' 0 >&2"])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped());
        let SubprocessOutcome::Exited(bounded) = run_cancellable_output(
            noisy,
            std::time::Duration::from_secs(5),
            None,
            SubprocessOutputLimits {
                max_stdout_bytes: 0,
                max_stderr_bytes: 16,
            },
        )
        .await
        .unwrap() else {
            panic!("expected bounded process exit");
        };
        assert_eq!(bounded.stderr.len(), 16);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_child_cancellable_reaps_child_on_cancel_and_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let ready_fifo = dir.path().join("ready.fifo");
        let block_fifo = dir.path().join("block.fifo");
        for fifo in [&ready_fifo, &block_fifo] {
            assert!(
                tokio::process::Command::new("mkfifo")
                    .arg(fifo)
                    .status()
                    .await
                    .unwrap()
                    .success()
            );
        }

        let script = format!(
            "printf 'ready\\n' > '{}'; exec cat '{}'",
            ready_fifo.display(),
            block_fifo.display()
        );
        let mut child = media_command("sh")
            .args(["-c", &script])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        let cancel_trigger = tokio::spawn(async move {
            let _ = tokio::fs::read_to_string(&ready_fifo).await.unwrap();
            let _ = cancel_tx.send(true);
        });
        let outcome = run_child_cancellable(
            &mut child,
            std::time::Duration::from_secs(30),
            Some(&cancel_rx),
            SubprocessOutputLimits::default(),
        )
        .await
        .unwrap();
        cancel_trigger.await.unwrap();
        assert!(matches!(outcome, SubprocessOutcome::Cancelled));
        assert!(child.id().is_none(), "cancelled child must be reaped");
    }
}
