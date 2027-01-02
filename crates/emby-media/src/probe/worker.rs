//! An FFmpeg interrupt callback cannot run inside a blocked FUSE read.
//! The worker owns only a read. All sidecar and database writes stay in the parent.
use super::{
    LocalProbeRootPolicy, MEDIA_PROBE_TIMEOUT, MediaError, MediaFacts, MediaResult, probe_sync,
};
use crate::local_file::{
    LocalFileOpenError, canonicalize_read_policy_sync, open_media_in_policy_sync,
};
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

// runtime-guard: allow-blocking(isolated-probe-subprocess)
fn authorize_local_probe_target_sync(
    path: &Path,
    raw_policy: &LocalProbeRootPolicy,
) -> Result<PathBuf, LocalFileOpenError> {
    if !path.is_absolute() {
        return Err(LocalFileOpenError::OutsideAllowedRoots(
            "File path must be absolute".into(),
        ));
    }
    let policy = canonicalize_read_policy_sync(raw_policy)?;
    Ok(open_media_in_policy_sync(path, &policy)?.canonical_path)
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
            Err(
                LocalFileOpenError::OutsideAllowedRoots(reason)
                | LocalFileOpenError::PlaylistOrManifest(reason),
            ) => {
                return serde_json::to_writer(std::io::stdout().lock(), &Reply::Forbidden(reason))
                    .map_err(|e| e.to_string());
            }
            Err(LocalFileOpenError::NotFound) => {
                return serde_json::to_writer(std::io::stdout().lock(), &Reply::Missing)
                    .map_err(|e| e.to_string());
            }
            Err(LocalFileOpenError::Io(err)) => {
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
            Err(LocalFileOpenError::PlaylistOrManifest(_))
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

        let fifo = lib_b.join("pipe.mkv");
        let c_fifo = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
        // SAFETY: `c_fifo` is a valid NUL-terminated path inside our owned tempdir.
        assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);

        let policy = LocalProbeRootPolicy {
            direct_roots: vec![lib_b.clone()],
            shared_roots: vec![cd2_root.clone()],
            excluded_roots: vec![lib_a_on_cd2.clone()],
        };

        assert!(authorize_local_probe_target_sync(&own_file, &policy).is_ok());
        assert!(authorize_local_probe_target_sync(&shared_file, &policy).is_ok());
        assert!(matches!(
            authorize_local_probe_target_sync(&lib_a_file, &policy),
            Err(LocalFileOpenError::OutsideAllowedRoots(_))
        ));
        assert!(matches!(
            authorize_local_probe_target_sync(&escaping_link, &policy),
            Err(LocalFileOpenError::OutsideAllowedRoots(_))
        ));
        assert!(matches!(
            authorize_local_probe_target_sync(&lib_b.join("missing.mkv"), &policy),
            Err(LocalFileOpenError::NotFound)
        ));
        assert!(matches!(
            authorize_local_probe_target_sync(&lib_b, &policy),
            Err(LocalFileOpenError::NotFound)
        ));
        assert!(matches!(
            authorize_local_probe_target_sync(&fifo, &policy),
            Err(LocalFileOpenError::NotFound)
        ));
    }
}
