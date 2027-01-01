use super::*;

/// Execution mode for local media probes, decided uniformly at the pipeline
/// boundary from CloudDrive2 mount ownership and kernel mount-table inspection
/// (covering scan, playback on-demand, manual refresh, and force refresh).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LocalProbeExecution {
    InProcess,
    IsolatedWorker,
}

pub(crate) fn unescape_mountinfo_field(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 3 < bytes.len()
            && bytes[i + 1..i + 4]
                .iter()
                .all(|b| (b'0'..=b'7').contains(b))
        {
            let val =
                ((bytes[i + 1] - b'0') << 6) | ((bytes[i + 2] - b'0') << 3) | (bytes[i + 3] - b'0');
            out.push(val);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn lexically_normalize_absolute(path: &Path) -> Option<PathBuf> {
    if !path.is_absolute() {
        return None;
    }
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    Some(out)
}

/// Pure `/proc/self/mountinfo` parser: returns the filesystem type of the
/// longest matching mount point covering `path` without touching the target
/// filesystem (so a wedged FUSE mount can never block detection).
pub(crate) fn mountinfo_fstype_for_path(mountinfo: &str, path: &Path) -> Option<String> {
    let normalized = lexically_normalize_absolute(path)?;
    let mut best: Option<(usize, String)> = None;
    for line in mountinfo.lines() {
        let Some((left, right)) = line.split_once(" - ") else {
            continue;
        };
        let Some(raw_mount_point) = left.split_whitespace().nth(4) else {
            continue;
        };
        let Some(fstype) = right.split_whitespace().next() else {
            continue;
        };
        let mount_point = PathBuf::from(unescape_mountinfo_field(raw_mount_point));
        if normalized.starts_with(&mount_point) {
            let depth = mount_point.as_os_str().len();
            if best.as_ref().is_none_or(|(best_len, _)| depth >= *best_len) {
                best = Some((depth, fstype.to_owned()));
            }
        }
    }
    best.map(|(_, fstype)| fstype)
}

pub(crate) fn is_isolated_mount_fstype(fstype: &str) -> bool {
    fstype == "fuse"
        || fstype.starts_with("fuse.")
        || matches!(
            fstype,
            "fuseblk"
                | "nfs"
                | "nfs4"
                | "cifs"
                | "smb"
                | "smb3"
                | "smbfs"
                | "9p"
                | "ceph"
                | "glusterfs"
                | "afs"
                | "davfs"
                | "sshfs"
                | "autofs"
        )
}

async fn is_network_or_fuse_mount(path: &Path) -> bool {
    #[cfg(target_os = "linux")]
    {
        let Ok(mountinfo) = tokio::fs::read_to_string("/proc/self/mountinfo").await else {
            return false;
        };
        mountinfo_fstype_for_path(&mountinfo, path)
            .is_some_and(|fstype| is_isolated_mount_fstype(&fstype))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        false
    }
}

pub(crate) async fn decide_local_probe_execution(
    intent: ProbeIntent,
    resolved_target: &str,
    cloud: Option<&emby_clouddrive::CloudDriveService>,
) -> LocalProbeExecution {
    if intent == ProbeIntent::IsolatedScan {
        return LocalProbeExecution::IsolatedWorker;
    }
    let path = Path::new(resolved_target);
    if !path.is_absolute() {
        return LocalProbeExecution::InProcess;
    }
    if let Some(cloud) = cloud
        && cloud.isolate_probe(resolved_target).await
    {
        return LocalProbeExecution::IsolatedWorker;
    }
    if is_network_or_fuse_mount(path).await {
        return LocalProbeExecution::IsolatedWorker;
    }
    LocalProbeExecution::InProcess
}

/// Local file authorization context for live media probes.
///
/// Carried into the unified probe pipeline so:
/// 1. Sidecar cache hits never touch the underlying media filesystem.
/// 2. Managed/FUSE/CD2 mounts defer canonicalization and opened-FD containment
///    into the killable `--probe-local` worker instead of blocking host threads.
/// 3. Non-isolated local paths are opened and verified once, retaining the
///    canonical path to re-check mount isolation and execute the probe while
///    projecting logical paths into persisted `MediaSourceInfo`.
pub enum LocalProbeAuth<'a> {
    Library {
        db: &'a emby_db::PgPool,
        library_id: i64,
        is_local_strm: bool,
        cloud: Option<&'a emby_clouddrive::CloudDriveService>,
        direct_link: Option<&'a emby_playback::direct_link::DirectLinkService>,
    },
    Policy {
        policy: emby_media::probe::LocalProbeRootPolicy,
        cloud: Option<&'a emby_clouddrive::CloudDriveService>,
    },
}

impl<'a> LocalProbeAuth<'a> {
    fn cloud(&self) -> Option<&'a emby_clouddrive::CloudDriveService> {
        match self {
            Self::Library { cloud, .. } | Self::Policy { cloud, .. } => *cloud,
        }
    }

    async fn load_raw_policy(&self) -> MediaResult<emby_media::probe::LocalProbeRootPolicy> {
        match self {
            Self::Library {
                db,
                library_id,
                is_local_strm,
                cloud,
                direct_link,
            } => crate::delivery::load_raw_library_read_policy(
                db,
                *library_id,
                *is_local_strm,
                *cloud,
                *direct_link,
            )
            .await
            .map_err(app_error_to_media_error),
            Self::Policy { policy, .. } => Ok(policy.clone()),
        }
    }
}

fn app_error_to_media_error(error: crate::AppError) -> MediaError {
    match error {
        crate::AppError::Forbidden(msg) => MediaError::Forbidden(msg),
        crate::AppError::NotFound(msg) => MediaError::NotFound(msg),
        crate::AppError::ValidationError(msg) => MediaError::ValidationError(msg),
        crate::AppError::IoError(err) => MediaError::IoError(err),
        crate::AppError::ServiceUnavailable(msg) => MediaError::ServiceUnavailable(msg),
        crate::AppError::GatewayTimeout(msg) => MediaError::GatewayTimeout(msg),
        other => MediaError::InternalError(other.to_string()),
    }
}

fn local_open_error_to_media_error(error: crate::delivery::LocalFileOpenError) -> MediaError {
    match error {
        crate::delivery::LocalFileOpenError::OutsideAllowedRoots(msg) => MediaError::Forbidden(msg),
        crate::delivery::LocalFileOpenError::NotFound => {
            MediaError::NotFound("File not found".into())
        }
        crate::delivery::LocalFileOpenError::Io(err) => MediaError::IoError(err),
    }
}

#[derive(Debug)]
pub(super) enum PreparedLiveProbe {
    Remote {
        input: String,
    },
    Local {
        input: String,
        execution: Option<LocalProbeExecution>,
        auth_policy: Option<emby_media::probe::LocalProbeRootPolicy>,
    },
}

pub(super) async fn prepare_live_probe(
    req: &MediaProbeRequest<'_>,
    resolved_target: &str,
    auth: Option<&LocalProbeAuth<'_>>,
) -> MediaResult<PreparedLiveProbe> {
    if req.source.is_remote() {
        return Ok(PreparedLiveProbe::Remote {
            input: resolved_target.to_owned(),
        });
    }
    let Some(auth) = auth else {
        return Ok(PreparedLiveProbe::Local {
            input: resolved_target.to_owned(),
            execution: None,
            auth_policy: None,
        });
    };

    let cloud = auth.cloud();
    let initial_execution = decide_local_probe_execution(req.intent, resolved_target, cloud).await;
    let raw_policy = auth.load_raw_policy().await?;
    if initial_execution == LocalProbeExecution::IsolatedWorker {
        // Never touch a managed/FUSE/CD2 path on a host thread: pass the raw
        // policy to the killable `--probe-local` worker so canonicalization
        // and opened-FD containment execute inside the worker.
        return Ok(PreparedLiveProbe::Local {
            input: resolved_target.to_owned(),
            execution: Some(LocalProbeExecution::IsolatedWorker),
            auth_policy: Some(raw_policy),
        });
    }

    let canon_policy = crate::delivery::canonicalize_read_policy(&raw_policy)
        .await
        .map_err(app_error_to_media_error)?;
    let verified =
        crate::delivery::open_verified_file_in_policy(Path::new(resolved_target), &canon_policy)
            .await
            .map_err(local_open_error_to_media_error)?;
    let canonical_input = verified.canonical_path.to_string_lossy().into_owned();
    drop(verified);

    // Re-evaluate managed-mount isolation on the canonical path so an
    // intra-library symlink resolving onto a FUSE/CD2 mount still runs inside
    // the killable worker subprocess.
    let execution = decide_local_probe_execution(req.intent, &canonical_input, cloud).await;
    Ok(PreparedLiveProbe::Local {
        input: canonical_input,
        execution: Some(execution),
        auth_policy: Some(raw_policy),
    })
}

/// Unified media-info resolution pipeline without library root policy
/// (retained for isolated low-level probe tests). Production callers must use
/// [`resolve_media_probe_authorized`].
pub async fn resolve_media_probe(req: MediaProbeRequest<'_>) -> MediaResult<Option<ProbeResult>> {
    resolve_media_probe_inner(req, None).await
}

/// Unified media-info resolution pipeline shared by scanner ingestion,
/// on-demand `PlaybackInfo`, and manual/forced metadata refreshes.
///
/// Checks sidecar caches before touching disk, validates remote URLs against
/// protocol and outbound SSRF rules, enforces local storage root authorization
/// across all local files and local STRMs, and respects CloudDrive2/FUSE
/// subprocess isolation.
pub async fn resolve_media_probe_authorized(
    req: MediaProbeRequest<'_>,
    auth: LocalProbeAuth<'_>,
) -> MediaResult<Option<ProbeResult>> {
    resolve_media_probe_inner(req, Some(auth)).await
}

async fn resolve_media_probe_inner(
    req: MediaProbeRequest<'_>,
    auth: Option<LocalProbeAuth<'_>>,
) -> MediaResult<Option<ProbeResult>> {
    let resolved_target = req.source.as_ffmpeg_input();

    // 1. Try pre-computed `-mediainfo.json` sidecar unless force-reprobing.
    if req.intent != ProbeIntent::ForceRefresh
        && req.prefer_sidecar
        && let Some(media_path) = req.media_path
        && let Some(sidecar) = probe_mediainfo_sidecar_with_hints(
            media_path,
            &resolved_target,
            req.check_central_sidecar.then_some(req.data_dir),
            req.known_sibling_sidecar,
            req.known_local_file_size,
            Some(req.content),
        )
        .await
    {
        if req.intent != ProbeIntent::Playback || sidecar.is_complete_for_playback() {
            return Ok(Some(sidecar));
        }
        tracing::debug!(
            path = %media_path.display(),
            "Skipping incomplete mediainfo sidecar during PlaybackInfo; falling back to live probe"
        );
    }

    if !req.allow_live_probe {
        return Ok(None);
    }
    if req.intent.is_scan() && req.source.is_remote() && !req.allow_remote_strm_probe {
        return Ok(None);
    }

    // Unknown schemes and blocked HTTP(S) destinations (cloud metadata IPs,
    // embedded credentials) can have offline sidecars, but must NEVER be
    // passed to libavformat.
    if req.source.is_remote() {
        emby_media::strm::validate_remote_media_input(&resolved_target)
            .map_err(MediaError::ValidationError)?;
    }

    resolve_live_probe(req, resolved_target, auth).await
}

async fn resolve_live_probe(
    req: MediaProbeRequest<'_>,
    resolved_target: String,
    auth: Option<LocalProbeAuth<'_>>,
) -> MediaResult<Option<ProbeResult>> {
    let prepared = prepare_live_probe(&req, &resolved_target, auth.as_ref()).await?;
    if !emby_media::probe::NATIVE_PROBE_AVAILABLE {
        return Err(MediaError::NativeProbeUnavailable);
    }
    // 2. Acquire background concurrency permits BEFORE taking the shared
    // process-wide FFmpeg `probe_semaphore` so waiting/sleeping background
    // scan tasks never starve foreground `PlaybackInfo` probes:
    //   `background_probe_gate` -> remote STRM pacing -> `background_cpu_budget`
    //   (Scan only) -> `probe_semaphore` right before launching FFmpeg.
    let gate_permit = match req.background_probe_gate {
        Some(gate) if req.intent != ProbeIntent::Playback => Some(gate.acquire().await),
        _ => None,
    };
    if req.intent != ProbeIntent::Playback
        && req.source.is_remote()
        && let Some(throttle) = req.remote_strm_throttle
    {
        throttle.pace(req.remote_strm_interval_ms).await;
    }

    // Acquire the shared background CPU budget ONLY for background scan probes
    // and AFTER remote STRM pacing so rate-limit sleeping never occupies a CPU
    // slot. Foreground PlaybackInfo probes always bypass this budget.
    let cpu_permit = match req.background_cpu_budget {
        Some(budget) if req.intent.is_scan() => Some(
            Arc::clone(budget)
                .acquire_owned()
                .await
                .map_err(|_| MediaError::InternalError("Background CPU budget closed".into()))?,
        ),
        _ => None,
    };

    let probe_permit = Arc::clone(req.probe_semaphore)
        .acquire_owned()
        .await
        .map_err(|_| MediaError::InternalError("Probe semaphore closed".into()))?;

    // Release the budgets when FFmpeg exits, before follow-up HEAD / sidecar I/O.
    let is_remote = req.source.is_remote();
    let permits = (gate_permit, probe_permit, cpu_permit);
    let facts = match prepared {
        PreparedLiveProbe::Remote { input } => {
            emby_media::probe::probe_with_permits(input, true, permits).await?
        }
        PreparedLiveProbe::Local {
            input,
            execution,
            auth_policy,
        } => {
            let execution = match execution {
                Some(mode) => mode,
                None => decide_local_probe_execution(req.intent, &input, None).await,
            };
            if execution == LocalProbeExecution::IsolatedWorker {
                let result = emby_media::probe::probe_local(&input, auth_policy.as_ref()).await;
                drop(permits);
                result?
            } else {
                emby_media::probe::probe_with_permits(input, false, permits).await?
            }
        }
    };
    let mut result = parse::project(facts, &resolved_target);
    complete_probe_metadata(&mut result, &resolved_target, is_remote).await;

    if req.persist_mode != emby_core::settings::MediaInfoPersistMode::Off {
        result.mirror = Some((req.persist_mode, req.data_dir.to_owned()));
    }
    Ok(Some(result))
}

async fn complete_probe_metadata(result: &mut ProbeResult, input: &str, is_remote: bool) {
    if is_remote && result.source_info.size.is_none() {
        result.source_info.size = remote_content_length(input).await;
    }
    if result.source_info.bitrate.is_none()
        && let (Some(size), Some(ticks)) =
            (result.source_info.size, result.source_info.run_time_ticks)
    {
        result.source_info.bitrate = estimate_bitrate_from_size_and_ticks(size, ticks);
    }
}

async fn remote_content_length(url: &str) -> Option<i64> {
    // Reject cloud metadata targets, embedded credentials, and non-HTTP(S)
    // URLs before opening a connection, and enforce the same policy on every
    // redirect hop.
    emby_core::outbound::validate_http_url(url).ok()?;
    // Probes can be triggered in batches after a scan. Reuse keep-alive
    // connections rather than opening a new TCP/TLS connection for every
    // fallback HEAD request; the media source is persisted after a successful
    // probe, so this remains one lightweight metadata request per item.
    static CLIENT: OnceLock<Option<reqwest::Client>> = OnceLock::new();
    let client = CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .no_proxy()
            .dns_resolver(emby_media::strm::metadata_blocking_dns_resolver())
            .redirect(emby_media::strm::strm_redirect_policy())
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .ok()
    });
    let client = client.as_ref()?;
    let response = client.head(url).send().await.ok()?;
    if !response.status().is_success() {
        return None;
    }
    response
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<i64>().ok())
}
