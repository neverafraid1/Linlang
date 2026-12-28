//! An FFmpeg interrupt callback cannot run inside a blocked FUSE read.
//! The worker owns only a read. All sidecar and database writes stay in the parent.
use super::{
    MEDIA_PROBE_TIMEOUT, MediaError, MediaResult, MediaSourceInfo, ProbeResult, probe_sync,
};
use std::process::Stdio;
use tokio::process::Command;

#[derive(serde::Serialize, serde::Deserialize)]
enum Reply {
    Probed(Box<MediaSourceInfo>),
    Missing,
    Timeout(String),
    Failed(String),
}

/// Invoked by the server before loading configuration or opening the database.
pub fn run_local_probe_worker() -> Result<(), String> {
    let mut args = std::env::args_os().skip(2);
    let path = args
        .next()
        .and_then(|p| p.into_string().ok())
        .filter(|p| std::path::Path::new(p).is_absolute() && args.next().is_none())
        .ok_or("Expected a single absolute media path")?;
    let reply = match probe_sync(&path, false) {
        Ok(result) => Reply::Probed(Box::new(result.source_info)),
        Err(MediaError::NotFound(_)) => Reply::Missing,
        Err(MediaError::ProbeTimeout { reason, .. }) => Reply::Timeout(reason),
        Err(MediaError::MediaProbeError { reason, .. }) => Reply::Failed(reason),
        Err(error) => Reply::Failed(error.to_string()),
    };
    serde_json::to_writer(std::io::stdout().lock(), &reply).map_err(|e| e.to_string())
}

pub(super) async fn probe_local(path: &str) -> MediaResult<ProbeResult> {
    let mut command = Command::new(std::env::current_exe()?);
    command
        .env("TOKIO_WORKER_THREADS", "1")
        .arg("--probe-local")
        .arg(path);
    run(&mut command, path, MEDIA_PROBE_TIMEOUT).await
}

async fn run(
    command: &mut Command,
    path: &str,
    deadline: std::time::Duration,
) -> MediaResult<ProbeResult> {
    let failed = |reason: String| MediaError::MediaProbeError {
        path: path.into(),
        reason,
    };
    let output = tokio::time::timeout(
        deadline,
        command
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?
            .wait_with_output(),
    )
    .await
    .map_err(|_| MediaError::ProbeTimeout {
        path: path.into(),
        reason: format!("worker deadline {deadline:?}"),
    })??;
    if !output.status.success() {
        return Err(failed(format!("Local probe exited with {}", output.status)));
    }
    match serde_json::from_slice(&output.stdout)
        .map_err(|e| failed(format!("Invalid local probe reply: {e}")))?
    {
        Reply::Probed(source_info) => Ok(ProbeResult {
            source_info: *source_info,
        }),
        Reply::Missing => Err(MediaError::NotFound(path.into())),
        Reply::Timeout(reason) => Err(MediaError::ProbeTimeout {
            path: path.into(),
            reason,
        }),
        Reply::Failed(reason) => Err(failed(reason)),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    #[tokio::test]
    async fn blocked_worker_times_out_and_missing_file_remains_distinct() {
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("no-writer");
        assert!(
            Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .await
                .unwrap()
                .success()
        );
        let mut blocked = Command::new("cat");
        blocked.arg(fifo);
        let err = run(&mut blocked, "/file", std::time::Duration::from_millis(50))
            .await
            .unwrap_err();
        assert!(crate::probe::is_probe_timeout_error(&err));
        assert!(!crate::probe::is_probe_timeout_error(
            &MediaError::MediaProbeError {
                path: "/file".into(),
                reason: "unrelated request timed out".into()
            }
        ));
        let mut missing = Command::new("printf");
        missing.arg(r#""Missing""#);
        assert!(
            matches!(run(&mut missing, "/file", MEDIA_PROBE_TIMEOUT).await, Err(MediaError::NotFound(path)) if path == "/file")
        );
    }
}
