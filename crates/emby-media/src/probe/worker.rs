//! An FFmpeg interrupt callback cannot run inside a blocked FUSE read.
//! The worker owns only a read. All sidecar and database writes stay in the parent.
use super::{
    LocalProbeRootPolicy, MEDIA_PROBE_TIMEOUT, MediaError, MediaFacts, MediaResult, probe_sync,
};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use tokio::process::Command;

const PROBE_AUTH_POLICY_ENV: &str = "LINLANG_LOCAL_PROBE_AUTH_POLICY";

#[derive(serde::Serialize, serde::Deserialize)]
enum Reply {
    Probed(Box<MediaFacts>),
    Missing,
    Forbidden(String),
    Timeout(String),
    Failed(String),
}

enum WorkerAuthError {
    Forbidden(String),
    Missing,
    Io(std::io::Error),
}

// runtime-guard: allow-blocking(isolated-probe-subprocess)
fn push_canonical_root_sync(out: &mut Vec<PathBuf>, candidate: &Path) -> std::io::Result<()> {
    if !candidate.is_absolute() {
        return Ok(());
    }
    match std::fs::canonicalize(candidate) {
        Ok(canon) => {
            if !out.contains(&canon) {
                out.push(canon);
            }
            Ok(())
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

// runtime-guard: allow-blocking(isolated-probe-subprocess)
fn canonicalize_policy_sync(raw: &LocalProbeRootPolicy) -> std::io::Result<LocalProbeRootPolicy> {
    let mut direct_roots = Vec::with_capacity(raw.direct_roots.len());
    for root in &raw.direct_roots {
        push_canonical_root_sync(&mut direct_roots, root)?;
    }
    let mut shared_roots = Vec::with_capacity(raw.shared_roots.len());
    for root in &raw.shared_roots {
        push_canonical_root_sync(&mut shared_roots, root)?;
    }
    let mut excluded_roots = Vec::with_capacity(raw.excluded_roots.len());
    if !shared_roots.is_empty() {
        for root in &raw.excluded_roots {
            push_canonical_root_sync(&mut excluded_roots, root)?;
        }
    }
    Ok(LocalProbeRootPolicy {
        direct_roots,
        shared_roots,
        excluded_roots,
    })
}

#[cfg(unix)]
fn same_file_identity(a: &std::fs::Metadata, b: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    a.dev() == b.dev() && a.ino() == b.ino()
}

#[cfg(not(unix))]
fn same_file_identity(a: &std::fs::Metadata, b: &std::fs::Metadata) -> bool {
    a.len() == b.len() && a.modified().ok() == b.modified().ok()
}

// runtime-guard: allow-blocking(isolated-probe-subprocess)
fn path_known_outside_policy_sync(path: &Path, policy: &LocalProbeRootPolicy) -> bool {
    if let Ok(canon) = std::fs::canonicalize(path) {
        return !policy.allows(&canon);
    }
    if let Some(parent) = path.parent()
        && let Ok(canon_parent) = std::fs::canonicalize(parent)
    {
        return !policy.allows(&canon_parent);
    }
    false
}

// runtime-guard: allow-blocking(isolated-probe-subprocess)
fn resolve_opened_fd_canonical_sync(
    file: &std::fs::File,
    original_path: &Path,
    opened_meta: &std::fs::Metadata,
) -> Result<PathBuf, WorkerAuthError> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        let fd_link = format!("/proc/self/fd/{}", file.as_raw_fd());
        if let Ok(resolved) = std::fs::read_link(&fd_link) {
            if resolved
                .to_str()
                .is_some_and(|text| text.ends_with(" (deleted)"))
            {
                return Err(WorkerAuthError::Missing);
            }
            if resolved.is_absolute() {
                return Ok(resolved);
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = file;

    let canonical = std::fs::canonicalize(original_path).map_err(|err| {
        if err.kind() == ErrorKind::NotFound {
            WorkerAuthError::Missing
        } else {
            WorkerAuthError::Io(err)
        }
    })?;
    let canon_meta = std::fs::metadata(&canonical).map_err(|err| {
        if err.kind() == ErrorKind::NotFound {
            WorkerAuthError::Missing
        } else {
            WorkerAuthError::Io(err)
        }
    })?;
    if !same_file_identity(opened_meta, &canon_meta) {
        return Err(WorkerAuthError::Forbidden(
            "File changed during path verification".into(),
        ));
    }
    Ok(canonical)
}

// runtime-guard: allow-blocking(isolated-probe-subprocess)
fn authorize_local_probe_target_sync(
    path: &Path,
    raw_policy: &LocalProbeRootPolicy,
) -> Result<PathBuf, WorkerAuthError> {
    if !path.is_absolute() {
        return Err(WorkerAuthError::Forbidden(
            "File path must be absolute".into(),
        ));
    }
    let policy = canonicalize_policy_sync(raw_policy).map_err(WorkerAuthError::Io)?;
    let pre_meta = match std::fs::metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound => return Err(WorkerAuthError::Missing),
        Err(err) if err.kind() == ErrorKind::PermissionDenied => {
            if policy.is_empty() || path_known_outside_policy_sync(path, &policy) {
                return Err(WorkerAuthError::Forbidden(
                    "File path is outside authorized storage roots".into(),
                ));
            }
            return Err(WorkerAuthError::Io(err));
        }
        Err(err) => return Err(WorkerAuthError::Io(err)),
    };
    if !pre_meta.is_file() {
        return Err(WorkerAuthError::Missing);
    }
    if policy.is_empty() {
        return Err(WorkerAuthError::Forbidden(
            "No authorized storage roots available".into(),
        ));
    }
    if let Ok(canon) = std::fs::canonicalize(path)
        && !policy.allows(&canon)
    {
        return Err(WorkerAuthError::Forbidden(
            "File path is outside authorized storage roots".into(),
        ));
    }

    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Err(WorkerAuthError::Missing),
        Err(err) if err.kind() == ErrorKind::PermissionDenied => {
            if path_known_outside_policy_sync(path, &policy) {
                return Err(WorkerAuthError::Forbidden(
                    "File path is outside authorized storage roots".into(),
                ));
            }
            return Err(WorkerAuthError::Io(err));
        }
        Err(err) => return Err(WorkerAuthError::Io(err)),
    };
    let opened_meta = file.metadata().map_err(WorkerAuthError::Io)?;
    if !opened_meta.is_file() {
        return Err(WorkerAuthError::Missing);
    }
    let canonical_path = resolve_opened_fd_canonical_sync(&file, path, &opened_meta)?;
    if !policy.allows(&canonical_path) {
        return Err(WorkerAuthError::Forbidden(
            "File path is outside authorized storage roots".into(),
        ));
    }
    crate::strm::validate_local_media(path, &[])
        .and_then(|()| super::native::validate_probe_file(&canonical_path, file))
        .map_err(|error| match error {
            MediaError::IoError(error) => WorkerAuthError::Io(error),
            other => WorkerAuthError::Forbidden(other.to_string()),
        })?;
    Ok(canonical_path)
}

fn load_probe_auth_policy_from_env() -> Result<Option<LocalProbeRootPolicy>, String> {
    match std::env::var(PROBE_AUTH_POLICY_ENV) {
        Ok(raw) => serde_json::from_str::<LocalProbeRootPolicy>(&raw)
            .map(Some)
            .map_err(|_| "Malformed local probe root policy".to_string()),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err("Invalid local probe root policy encoding".to_string())
        }
    }
}

/// Invoked by the server before loading configuration or opening the database.
pub fn run_local_probe_worker() -> Result<(), String> {
    let mut args = std::env::args_os().skip(2);
    let path = args
        .next()
        .and_then(|p| p.into_string().ok())
        .filter(|p| Path::new(p).is_absolute() && args.next().is_none())
        .ok_or("Expected a single absolute media path")?;
    let probe_path = match load_probe_auth_policy_from_env() {
        Ok(Some(policy)) => match authorize_local_probe_target_sync(Path::new(&path), &policy) {
            Ok(canonical) => canonical.to_string_lossy().into_owned(),
            Err(WorkerAuthError::Forbidden(reason)) => {
                return serde_json::to_writer(std::io::stdout().lock(), &Reply::Forbidden(reason))
                    .map_err(|e| e.to_string());
            }
            Err(WorkerAuthError::Missing) => {
                return serde_json::to_writer(std::io::stdout().lock(), &Reply::Missing)
                    .map_err(|e| e.to_string());
            }
            Err(WorkerAuthError::Io(err)) => {
                return serde_json::to_writer(
                    std::io::stdout().lock(),
                    &Reply::Failed(err.to_string()),
                )
                .map_err(|e| e.to_string());
            }
        },
        Ok(None) => path,
        Err(reason) => {
            return serde_json::to_writer(std::io::stdout().lock(), &Reply::Forbidden(reason))
                .map_err(|e| e.to_string());
        }
    };
    let reply = match probe_sync(&probe_path, false) {
        Ok(result) => Reply::Probed(Box::new(result)),
        Err(MediaError::NotFound(_)) => Reply::Missing,
        Err(MediaError::Forbidden(reason)) => Reply::Forbidden(reason),
        Err(MediaError::ProbeTimeout { reason, .. }) => Reply::Timeout(reason),
        Err(MediaError::MediaProbeError { reason, .. }) => Reply::Failed(reason),
        Err(error) => Reply::Failed(error.to_string()),
    };
    serde_json::to_writer(std::io::stdout().lock(), &reply).map_err(|e| e.to_string())
}

pub async fn probe_local(
    path: &str,
    auth_policy: Option<&LocalProbeRootPolicy>,
) -> MediaResult<MediaFacts> {
    let mut command = Command::new(std::env::current_exe()?);
    command
        .env("TOKIO_WORKER_THREADS", "1")
        .arg("--probe-local")
        .arg(path);
    match auth_policy {
        Some(policy) => {
            let encoded = serde_json::to_string(policy).map_err(|error| {
                MediaError::InternalError(format!("Failed to encode probe root policy: {error}"))
            })?;
            command.env(PROBE_AUTH_POLICY_ENV, encoded);
        }
        None => {
            command.env_remove(PROBE_AUTH_POLICY_ENV);
        }
    }
    run(&mut command, path, MEDIA_PROBE_TIMEOUT).await
}

async fn run(
    command: &mut Command,
    path: &str,
    deadline: std::time::Duration,
) -> MediaResult<MediaFacts> {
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
        Reply::Probed(source_info) => Ok(*source_info),
        Reply::Missing => Err(MediaError::NotFound(path.into())),
        Reply::Forbidden(reason) => Err(MediaError::Forbidden(reason)),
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
        let mut forbidden = Command::new("printf");
        forbidden.arg(r#"{"Forbidden":"outside"}"#);
        assert!(
            matches!(run(&mut forbidden, "/file", MEDIA_PROBE_TIMEOUT).await, Err(MediaError::Forbidden(msg)) if msg == "outside")
        );
    }

    #[test]
    fn worker_rejects_disguised_playlists() -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let movie = dir.path().join("movie.mkv");
        std::fs::write(&movie, b"ffconcat version 1.0\n")?;
        let policy = LocalProbeRootPolicy::direct_only(vec![dir.path().to_path_buf()]);
        assert!(matches!(
            authorize_local_probe_target_sync(&movie, &policy),
            Err(WorkerAuthError::Forbidden(_))
        ));
        Ok(())
    }

    #[test]
    fn worker_auth_policy_enforces_direct_shared_exclusions_and_symlink_escapes() {
        let dir = tempfile::tempdir().unwrap();
        let lib_b = dir.path().join("strm_b");
        let cd2_root = dir.path().join("cd2");
        let lib_a_on_cd2 = cd2_root.join("lib_a");
        let unassigned_cd2 = cd2_root.join("shared");
        let outside = dir.path().join("outside");
        for d in [&lib_b, &lib_a_on_cd2, &unassigned_cd2, &outside] {
            std::fs::create_dir_all(d).unwrap();
        }
        let own_file = lib_b.join("own.mkv");
        let lib_a_file = lib_a_on_cd2.join("private.mkv");
        let shared_file = unassigned_cd2.join("movie.mkv");
        let secret_file = outside.join("secret.env");
        for (p, body) in [
            (&own_file, b"own".as_slice()),
            (&lib_a_file, b"priv".as_slice()),
            (&shared_file, b"pub".as_slice()),
            (&secret_file, b"sec".as_slice()),
        ] {
            std::fs::write(p, body).unwrap();
        }

        let escaping_link = lib_b.join("escape.mkv");
        std::os::unix::fs::symlink(&secret_file, &escaping_link).unwrap();

        let policy = LocalProbeRootPolicy {
            direct_roots: vec![lib_b.clone()],
            shared_roots: vec![cd2_root.clone()],
            excluded_roots: vec![lib_a_on_cd2.clone()],
        };

        assert!(authorize_local_probe_target_sync(&own_file, &policy).is_ok());
        assert!(authorize_local_probe_target_sync(&shared_file, &policy).is_ok());
        assert!(matches!(
            authorize_local_probe_target_sync(&lib_a_file, &policy),
            Err(WorkerAuthError::Forbidden(_))
        ));
        assert!(matches!(
            authorize_local_probe_target_sync(&escaping_link, &policy),
            Err(WorkerAuthError::Forbidden(_))
        ));
        assert!(matches!(
            authorize_local_probe_target_sync(&lib_b.join("missing.mkv"), &policy),
            Err(WorkerAuthError::Missing)
        ));
        assert!(matches!(
            authorize_local_probe_target_sync(&lib_b, &policy),
            Err(WorkerAuthError::Missing)
        ));
    }
}
