//! Direct-link resolution shared by streams, downloads and administrator diagnostics.
use crate::{
    AppError, AppResult,
    authentication::{Accounts, AuthenticatedUser},
    clouddrive::{CloudDriveObserver, local_media_path},
    resource_ids::parse_media_id,
};
use emby_db::{models::MediaItemRow, repo::users::get_name_by_id};
use emby_dto::admin::{
    DirectLinkConfigView, DirectLinkNetworkPolicy, DirectLinkTestRequest,
    UpdateDirectLinkConfigPayload,
};
use emby_media::probe::LocalProbeRootPolicy;
use emby_playback::{
    delivery::{DeliveryPlan, DirectPlay},
    direct_link::{
        CONFIG_UNAVAILABLE, DIRECT_LINK_SETTING_KEY, DirectLinkConfig, DirectLinkContext,
        DirectLinkRequestType, DirectLinkService, ResolvedDirectLink,
    },
};
use serde_json::Value;
use std::{
    io::ErrorKind,
    net::IpAddr,
    path::{Component, Path, PathBuf},
    sync::Arc,
};

pub const NETWORK_UNAVAILABLE: &str = "Unable to verify client network for direct-link policy";
pub const CONTEXT_UNAVAILABLE: &str = "Unable to resolve direct-link context";

/// Selected version facts consumed by direct play and HLS manifests.
#[derive(Default, Debug)]
pub struct DeliverySource {
    pub id: i64,
    pub library_id: i64,
    pub name: String,
    pub path: Option<String>,
    pub etag: Option<String>,
    pub content_revision: i64,
    pub size: Option<i64>,
    pub container: Option<String>,
    pub video_codec: Option<String>,
    pub audio_codec: Option<String>,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub average_frame_rate: Option<f32>,
    pub run_time_ticks: Option<i64>,
    pub media_streams: Value,
    pub media_sources: Value,
    pub target: Option<String>,
}
impl DeliverySource {
    pub fn play_path(&self) -> Option<&str> {
        self.target
            .as_deref()
            .or(self.path.as_deref().filter(|s| !s.is_empty()))
    }
    pub fn remote(&self) -> bool {
        self.play_path()
            .is_some_and(emby_media::strm::is_remote_target)
    }
    pub fn is_local_strm(&self) -> bool {
        !self.remote()
            && (self.target.is_some()
                || self
                    .path
                    .as_deref()
                    .is_some_and(|p| emby_core::media_info::is_strm_file(Path::new(p))))
    }
}
impl From<MediaItemRow> for DeliverySource {
    fn from(row: MediaItemRow) -> Self {
        let target = row.strm_target().map(str::to_owned);
        Self {
            id: row.id,
            library_id: row.library_id,
            name: row.name,
            path: row.path,
            etag: row.etag,
            content_revision: row.content_revision,
            size: row.size,
            container: row.container,
            video_codec: row.video_codec,
            audio_codec: row.audio_codec,
            width: row.width,
            height: row.height,
            average_frame_rate: row.average_frame_rate,
            run_time_ticks: row.run_time_ticks,
            media_streams: row.media_streams,
            media_sources: row.media_sources,
            target,
        }
    }
}

#[derive(Clone)]
pub struct Delivery {
    pub accounts: Accounts,
    pub direct_link: Arc<DirectLinkService>,
    jobs: crate::runtime::JobRuntime,
    clouddrive: Arc<emby_clouddrive::CloudDriveService>,
    relay: emby_media::strm::StrmRelayHandler,
    data_dir: PathBuf,
    cache_dir: PathBuf,
    #[cfg(test)]
    test_library_roots: Option<Vec<PathBuf>>,
    #[cfg(test)]
    test_other_library_roots: Vec<PathBuf>,
}
impl crate::runtime::ServiceFactory {
    pub fn delivery(
        &self,
        direct_link: Arc<DirectLinkService>,
        clouddrive: Arc<emby_clouddrive::CloudDriveService>,
    ) -> Delivery {
        Delivery {
            accounts: self.accounts(),
            jobs: self.jobs.clone(),
            direct_link,
            clouddrive,
            relay: emby_media::strm::StrmRelayHandler::new(),
            data_dir: self.config.data_dir.clone(),
            cache_dir: self.config.cache_dir.clone(),
            #[cfg(test)]
            test_library_roots: None,
            #[cfg(test)]
            test_other_library_roots: Vec::new(),
        }
    }
}
impl Delivery {
    async fn is_subtitle_path_managed_lexical(
        &self,
        library_id: i64,
        path: &str,
    ) -> AppResult<bool> {
        if self.direct_link.manages_subtitle_path(library_id, path)? {
            return Ok(true);
        }
        self.clouddrive
            .is_managed_media_path(path)
            .await
            .map_err(|message| AppError::ServiceUnavailable(message.into()))
    }

    async fn resolve_local_path_checking_managed(
        &self,
        library_id: i64,
        initial_path: &str,
    ) -> AppResult<Option<PathBuf>> {
        let mut current = normalize_lexical_path(Path::new(initial_path));
        if !current.is_absolute() {
            return Ok(Some(current));
        }
        let normalized_managed = {
            let normalized_str = current.to_string_lossy();
            normalized_str.as_ref() != initial_path
                && self
                    .is_subtitle_path_managed_lexical(library_id, &normalized_str)
                    .await?
        };
        if normalized_managed {
            return Ok(None);
        }
        for _ in 0..MAX_SUBTITLE_SYMLINK_HOPS {
            let Some(next) = next_symlink_hop(&current, &[]).await else {
                return Ok(Some(current));
            };
            let managed = {
                let next_str = next.to_string_lossy();
                self.is_subtitle_path_managed_lexical(library_id, &next_str)
                    .await?
            };
            if managed {
                return Ok(None);
            }
            current = next;
        }
        // Symlink loop -> fail closed.
        Ok(None)
    }

    async fn collect_managed_subtitle_prefixes(&self, library_id: i64) -> Vec<String> {
        let mut prefixes = Vec::new();
        let dl_cfg = self.direct_link.config();
        if dl_cfg.enabled
            && !dl_cfg.path_prefixes.is_empty()
            && (dl_cfg.library_ids.is_empty() || dl_cfg.library_ids.contains(&library_id))
        {
            prefixes.extend(dl_cfg.path_prefixes);
        }
        let cd_cfg = self.clouddrive.config();
        if cd_cfg.is_configured() {
            prefixes.extend(self.clouddrive.authorized_mount_roots().await);
            if let Ok(overrides) =
                emby_clouddrive::path::parse_prefix_overrides(&cd_cfg.path_prefix_overrides)
            {
                for rule in overrides {
                    if !prefixes.contains(&rule.to) {
                        prefixes.push(rule.to);
                    }
                }
            }
        }
        prefixes
    }

    async fn matches_canonical_managed_prefix(&self, library_id: i64, resolved: &Path) -> bool {
        let prefixes = self.collect_managed_subtitle_prefixes(library_id).await;
        if prefixes.is_empty() {
            return false;
        }
        let stop_parents: Vec<PathBuf> = prefixes
            .iter()
            .map(|p| normalize_lexical_path(Path::new(p.trim())))
            .filter(|p| p.is_absolute() && p.parent().is_some())
            .collect();
        for prefix in &prefixes {
            if let Some(canon_prefix) = resolve_prefix_symlinks(prefix, &stop_parents).await
                && resolved.starts_with(&canon_prefix)
            {
                return true;
            }
        }
        false
    }

    async fn check_subtitle_extraction_inner(
        &self,
        library_id: i64,
        path: &str,
        canonicalize_prefixes: bool,
    ) -> AppResult<()> {
        self.load().await?;
        if self
            .is_subtitle_path_managed_lexical(library_id, path)
            .await?
        {
            return Err(subtitle_extraction_blocked_error());
        }
        let dl_cfg = self.direct_link.config();
        let dl_has_scoped_prefixes = dl_cfg.enabled
            && !dl_cfg.path_prefixes.is_empty()
            && (dl_cfg.library_ids.is_empty() || dl_cfg.library_ids.contains(&library_id));
        let cd2_active = self.clouddrive.config().is_configured();
        if !dl_has_scoped_prefixes && !cd2_active {
            return Ok(());
        }
        let Some(resolved) = self
            .resolve_local_path_checking_managed(library_id, path)
            .await?
        else {
            return Err(subtitle_extraction_blocked_error());
        };
        if canonicalize_prefixes
            && self
                .matches_canonical_managed_prefix(library_id, &resolved)
                .await
        {
            return Err(subtitle_extraction_blocked_error());
        }
        Ok(())
    }

    pub async fn check_subtitle_extraction(&self, library_id: i64, path: &str) -> AppResult<()> {
        self.check_subtitle_extraction_inner(library_id, path, true)
            .await
    }

    /// Lightweight variant for PlaybackInfo hot paths: verifies lexical rules
    /// and local symlink ancestors of `path` without touching unrelated
    /// configured 302 prefixes that might point at a hung FUSE mount.
    pub async fn check_subtitle_extraction_for_playback_info(
        &self,
        library_id: i64,
        path: &str,
    ) -> AppResult<()> {
        self.check_subtitle_extraction_inner(library_id, path, false)
            .await
    }
    pub async fn relay(
        &self,
        url: &str,
        range: Option<&str>,
        head: bool,
    ) -> AppResult<emby_media::strm::RelayResponse> {
        self.relay.relay(url,range,head).await.map_err(|error|{
 tracing::warn!(url=%emby_media::strm::redact_media_url(url),%error,"Remote STRM direct relay failed");
 error.into()
 })
    }
    pub async fn load(&self) -> emby_playback::PlaybackResult<()> {
        self.direct_link.ensure_loaded(&self.accounts.db).await
    }
    pub async fn update(
        &self,
        patch: UpdateDirectLinkConfigPayload,
    ) -> AppResult<DirectLinkConfigView> {
        // A disconnected admin must not leave a committed policy paired with
        // the old resolver and cache.
        let service = Arc::clone(&self.direct_link);
        let pool = self.accounts.db.clone();
        self.jobs
            .run_owned(async move { service.update(&pool, patch).await.map_err(AppError::from) })
            .await
    }
    pub async fn username(&self, auth: &AuthenticatedUser) -> AppResult<String> {
        if auth.user_id.is_nil() {
            // Server-wide admin API keys have no associated user row.
            Ok("API Key".into())
        } else if let Some(name) = auth
            .user_name
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
        {
            Ok(name.to_owned())
        } else {
            get_name_by_id(&self.accounts.db, auth.user_id)
                .await?
                .ok_or_else(|| AppError::Unauthorized("User no longer exists".into()))
        }
    }

    pub async fn test_source(
        &self,
        req: &DirectLinkTestRequest,
    ) -> AppResult<(String, Option<DeliverySource>)> {
        let Some(item_id) = req.item_id.as_deref() else {
            let path = req
                .path
                .as_deref()
                .map(str::trim)
                .filter(|path| !path.is_empty())
                .ok_or_else(|| AppError::ValidationError("ItemId or Path is required".into()))?;
            return Ok((path.to_owned(), None));
        };

        let id = parse_media_id(item_id)
            .ok_or_else(|| AppError::ValidationError("Invalid ItemId".into()))?;
        let row = emby_db::repo::items::get_by_id_projected(
            &self.accounts.db,
            id,
            emby_db::repo::items::MediaItemFields::PLAYBACK,
        )
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Item {id} not found")))?;
        let path = row
            .play_path()
            .filter(|path| !path.trim().is_empty())
            .ok_or_else(|| AppError::ValidationError("Item has no playback path".into()))?;
        Ok((path.to_owned(), Some(row.into())))
    }

    pub async fn decide<E>(
        &self,
        auth: &AuthenticatedUser,
        mut ctx: DirectLinkContext,
        network: impl Future<Output = Result<(Option<IpAddr>, bool), E>>,
    ) -> AppResult<DeliveryPlan<ResolvedDirectLink>> {
        if self.load().await.is_err() {
            return Ok(self.rejected(ctx, false, CONFIG_UNAVAILABLE));
        }
        let config = self.direct_link.config();
        let download = ctx.request_type == DirectLinkRequestType::Download;
        if !config.matches_scope(ctx.library_id, &ctx.path, false, download) {
            return Ok(DeliveryPlan::Continue);
        }
        let wan_only = config.network_policy == DirectLinkNetworkPolicy::WanOnly;
        match network.await {
            Ok((_, true)) if wan_only => return Ok(DeliveryPlan::Continue),
            Ok((ip, lan)) => {
                ctx.client_ip = ip;
                ctx.is_lan = lan;
            }
            Err(_) if wan_only => {
                return Ok(self.rejected(ctx, config.allow_fallback, NETWORK_UNAVAILABLE));
            }
            Err(_) => {}
        }
        ctx.username = match self.username(auth).await {
            Ok(name) => name,
            Err(error @ AppError::Unauthorized(_)) => return Err(error),
            Err(_) => return Ok(self.rejected(ctx, config.allow_fallback, CONTEXT_UNAVAILABLE)),
        };
        let intent = ctx.request_type;
        let path = local_media_path(&ctx.path).map(str::to_owned);
        let resolution = self.direct_link.resolve(ctx).await;
        let observer = CloudDriveObserver(&self.clouddrive);
        let local = path.as_deref().map(|local_media_path| DirectPlay {
            session_id: &auth.session_id,
            local_media_path,
            observer: &observer,
        });
        Ok(resolution.into_plan(intent, local))
    }
    fn rejected(
        &self,
        ctx: DirectLinkContext,
        allow_fallback: bool,
        message: &'static str,
    ) -> DeliveryPlan<ResolvedDirectLink> {
        let intent = ctx.request_type;
        self.direct_link
            .record_error(ctx, allow_fallback, message)
            .into_plan(intent, None)
    }

    #[cfg(test)]
    pub(crate) fn with_test_library_roots(mut self, roots: Vec<PathBuf>) -> Self {
        self.test_library_roots = Some(roots);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_test_other_library_roots(mut self, roots: Vec<PathBuf>) -> Self {
        self.test_other_library_roots = roots;
        self
    }

    async fn resolve_base_library_policy(
        &self,
        library_id: i64,
        include_local_strm_roots: bool,
    ) -> AppResult<LocalProbeRootPolicy> {
        #[cfg(test)]
        if let Some(roots) = &self.test_library_roots {
            let mut raw = LocalProbeRootPolicy::direct_only(roots.clone());
            if include_local_strm_roots {
                append_runtime_local_strm_roots_raw(
                    &mut raw.shared_roots,
                    None,
                    library_id,
                    Some(&self.clouddrive),
                    Some(&self.direct_link),
                )
                .await?;
                if !raw.shared_roots.is_empty() {
                    raw.excluded_roots = self.test_other_library_roots.clone();
                }
            }
            return canonicalize_read_policy(&raw).await;
        }
        load_library_read_policy(
            &self.accounts.db,
            library_id,
            include_local_strm_roots,
            Some(&self.clouddrive),
            Some(&self.direct_link),
        )
        .await
    }

    /// Open a local media file (or local STRM target) and validate via its
    /// opened file descriptor that it is a regular file contained within the
    /// item's authorized read roots.
    pub async fn open_local_media(
        &self,
        row: &DeliverySource,
        path: &str,
    ) -> AppResult<VerifiedLocalFile> {
        if row.is_local_strm() {
            self.load().await?;
        }
        let policy = self
            .resolve_base_library_policy(row.library_id, row.is_local_strm())
            .await?;
        open_media_in_policy(Path::new(path), &policy).await
    }

    /// Authorize before consulting any redirect cache. Keep the opened file
    /// for local fallback and the logical mount path for resolver matching.
    pub async fn open_media_for_delivery(
        &self,
        row: &DeliverySource,
        path: &str,
    ) -> AppResult<Option<VerifiedLocalFile>> {
        if row.remote() {
            return Ok(None);
        }
        self.open_local_media(row, path).await.map(Some)
    }

    /// Verify a local media or local STRM path via opened-FD containment and
    /// return its verified canonical path (suitable for FFmpeg/transcode/HEAD
    /// callers such as `hls_playlist.rs` and `progressive.rs`).
    pub async fn authorize_local_media_path(
        &self,
        row: &DeliverySource,
        path: &str,
    ) -> AppResult<PathBuf> {
        self.open_local_media(row, path)
            .await
            .map(|verified| verified.canonical_path)
    }

    /// Open an external, managed, or cached-extracted subtitle file for an
    /// item, verifying regular-file type and canonical containment via the
    /// opened file descriptor.
    pub async fn open_item_subtitle(
        &self,
        library_id: i64,
        item_id: i64,
        path: &str,
    ) -> AppResult<VerifiedLocalFile> {
        let mut roots = self
            .resolve_base_library_policy(library_id, false)
            .await?
            .direct_roots;
        push_canonical_root(
            &mut roots,
            &self.data_dir.join("subtitles").join(item_id.to_string()),
        )
        .await?;
        push_canonical_root(
            &mut roots,
            &self.cache_dir.join("subtitles").join(item_id.to_string()),
        )
        .await?;
        open_verified_file_in_roots(Path::new(path), &roots)
            .await
            .map_err(AppError::from)
    }

    /// Open an external or cached-extracted attachment file for an item,
    /// verifying regular-file type and canonical containment via the opened
    /// file descriptor.
    pub async fn open_item_attachment(
        &self,
        library_id: i64,
        item_id: i64,
        path: &str,
    ) -> AppResult<VerifiedLocalFile> {
        let mut roots = self
            .resolve_base_library_policy(library_id, false)
            .await?
            .direct_roots;
        push_canonical_root(
            &mut roots,
            &self.cache_dir.join("attachments").join(item_id.to_string()),
        )
        .await?;
        open_verified_file_in_roots(Path::new(path), &roots)
            .await
            .map_err(AppError::from)
    }

    /// Validate a subtitle deletion target using parent canonical containment
    /// inside the item's library roots or `{data_dir}/subtitles/{item_id}`.
    /// Never grants delete permission from local STRM target roots.
    pub async fn authorize_subtitle_delete(
        &self,
        library_id: i64,
        item_id: i64,
        path: &Path,
    ) -> AppResult<Option<PathBuf>> {
        let mut roots = self
            .resolve_base_library_policy(library_id, false)
            .await?
            .direct_roots;
        push_canonical_root(
            &mut roots,
            &self.data_dir.join("subtitles").join(item_id.to_string()),
        )
        .await?;
        authorize_file_delete_in_roots(path, &roots).await
    }
}

const MAX_SUBTITLE_SYMLINK_HOPS: usize = 40;

fn subtitle_extraction_blocked_error() -> AppError {
    AppError::NotFound(
        "Embedded subtitle extraction is disabled for CloudDrive2 and 302 direct-link mounts"
            .into(),
    )
}

fn normalize_lexical_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(prefix) => out.push(prefix.as_os_str()),
            Component::RootDir => out.push(Component::RootDir.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(part) => out.push(part),
        }
    }
    out
}

fn expand_symlink_step(
    prefix: &Path,
    link_target: PathBuf,
    rest: &[std::ffi::OsString],
) -> PathBuf {
    let base = if link_target.is_absolute() {
        link_target
    } else {
        prefix
            .parent()
            .unwrap_or_else(|| Path::new("/"))
            .join(link_target)
    };
    let mut next = normalize_lexical_path(&base);
    for tail in rest {
        next.push(tail);
    }
    normalize_lexical_path(&next)
}

fn normal_path_components(path: &Path) -> Vec<std::ffi::OsString> {
    path.components()
        .filter_map(|c| match c {
            Component::Normal(part) => Some(part.to_os_string()),
            _ => None,
        })
        .collect()
}

fn path_under_any_known_root(path: &Path, known_roots: &[PathBuf]) -> bool {
    known_roots.iter().any(|root| path.starts_with(root))
}

async fn next_symlink_hop(current: &Path, stop_parents: &[PathBuf]) -> Option<PathBuf> {
    let components = normal_path_components(current);
    let mut prefix = PathBuf::from(Component::RootDir.as_os_str());
    for (idx, part) in components.iter().enumerate() {
        if idx > 0 && path_under_any_known_root(&prefix, stop_parents) {
            return None;
        }
        prefix.push(part);
        match tokio::fs::read_link(&prefix).await {
            Ok(target) => {
                return Some(expand_symlink_step(&prefix, target, &components[idx + 1..]));
            }
            Err(err) if err.kind() == ErrorKind::NotFound => return None,
            Err(_) => {}
        }
    }
    None
}

async fn resolve_prefix_symlinks(raw_prefix: &str, stop_parents: &[PathBuf]) -> Option<PathBuf> {
    let path = Path::new(raw_prefix.trim());
    if !path.is_absolute() {
        return None;
    }
    let mut current = normalize_lexical_path(path);
    for _ in 0..MAX_SUBTITLE_SYMLINK_HOPS {
        let Some(next) = next_symlink_hop(&current, stop_parents).await else {
            return Some(current);
        };
        current = next;
    }
    None
}

/// An opened regular file whose canonical path has been verified via the opened
/// file descriptor against an explicit list of canonicalized allowed roots.
#[derive(Debug)]
pub struct VerifiedLocalFile {
    pub file: tokio::fs::File,
    pub metadata: std::fs::Metadata,
    pub canonical_path: PathBuf,
}

/// Error classification for opened-FD local file security checks.
#[derive(Debug)]
pub enum LocalFileOpenError {
    /// Relative path, empty allowed roots, or symlink/path escape outside allowed roots.
    OutsideAllowedRoots(String),
    /// Missing file or non-regular entry (directory, FIFO, socket, device).
    NotFound,
    /// Underlying OS / storage I/O error (e.g. FUSE EIO, EACCES inside authorized root).
    Io(std::io::Error),
}

impl From<LocalFileOpenError> for AppError {
    fn from(error: LocalFileOpenError) -> Self {
        match error {
            LocalFileOpenError::OutsideAllowedRoots(message) => AppError::Forbidden(message),
            LocalFileOpenError::NotFound => AppError::NotFound("File not found".into()),
            LocalFileOpenError::Io(io_err) => AppError::IoError(io_err),
        }
    }
}

fn canonical_path_in_roots(path: &Path, roots: &[PathBuf]) -> bool {
    roots.iter().any(|root| path.starts_with(root))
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

async fn resolve_opened_file_canonical_path(
    file: &tokio::fs::File,
    original_path: &Path,
    opened_meta: &std::fs::Metadata,
) -> Result<PathBuf, LocalFileOpenError> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        let fd_link = format!("/proc/self/fd/{}", file.as_raw_fd());
        if let Ok(resolved) = tokio::fs::read_link(&fd_link).await {
            if resolved
                .to_str()
                .is_some_and(|text| text.ends_with(" (deleted)"))
            {
                return Err(LocalFileOpenError::NotFound);
            }
            if resolved.is_absolute() {
                return Ok(resolved);
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = file;

    let canonical = tokio::fs::canonicalize(original_path)
        .await
        .map_err(|err| {
            if err.kind() == ErrorKind::NotFound {
                LocalFileOpenError::NotFound
            } else {
                LocalFileOpenError::Io(err)
            }
        })?;
    let canon_meta = tokio::fs::metadata(&canonical).await.map_err(|err| {
        if err.kind() == ErrorKind::NotFound {
            LocalFileOpenError::NotFound
        } else {
            LocalFileOpenError::Io(err)
        }
    })?;
    if !same_file_identity(opened_meta, &canon_meta) {
        return Err(LocalFileOpenError::OutsideAllowedRoots(
            "File changed during path verification".into(),
        ));
    }
    Ok(canonical)
}

/// Open `path` for read and verify via the opened file descriptor that:
/// 1. `path` is absolute and `policy` has at least one allowed root,
/// 2. the opened object is a regular file (rejecting directories, FIFOs, sockets),
/// 3. the opened object's kernel-resolved canonical path satisfies `policy.allows`
///    (blocking leaf symlink escapes, parent symlink escapes, cross-library root
///    escapes through shared STRM prefixes, and TOCTOU races).
pub async fn open_verified_file_in_policy(
    path: &Path,
    policy: &LocalProbeRootPolicy,
) -> Result<VerifiedLocalFile, LocalFileOpenError> {
    if !path.is_absolute() {
        return Err(LocalFileOpenError::OutsideAllowedRoots(
            "File path must be absolute".into(),
        ));
    }

    // Fast pre-check via stat/canonicalize so missing files (including files
    // under a removed library directory) return `NotFound` and special files or
    // out-of-root targets are never even passed to `open()`.
    let pre_meta = match tokio::fs::metadata(path).await {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound => return Err(LocalFileOpenError::NotFound),
        Err(err) if err.kind() == ErrorKind::PermissionDenied => {
            if policy.is_empty() || path_known_outside_policy(path, policy).await {
                return Err(LocalFileOpenError::OutsideAllowedRoots(
                    "File path is outside authorized storage roots".into(),
                ));
            }
            return Err(LocalFileOpenError::Io(err));
        }
        Err(err) => return Err(LocalFileOpenError::Io(err)),
    };
    if !pre_meta.is_file() {
        return Err(LocalFileOpenError::NotFound);
    }
    if policy.is_empty() {
        return Err(LocalFileOpenError::OutsideAllowedRoots(
            "No authorized storage roots available".into(),
        ));
    }
    if let Ok(canon) = tokio::fs::canonicalize(path).await
        && !policy.allows(&canon)
    {
        tracing::warn!(
            path = %path.display(),
            resolved = %canon.display(),
            "Rejected local file read outside authorized roots"
        );
        return Err(LocalFileOpenError::OutsideAllowedRoots(
            "File path is outside authorized storage roots".into(),
        ));
    }

    let mut options = tokio::fs::File::options();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK);

    let file = match options.open(path).await {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Err(LocalFileOpenError::NotFound),
        Err(err) if err.kind() == ErrorKind::PermissionDenied => {
            if path_known_outside_policy(path, policy).await {
                return Err(LocalFileOpenError::OutsideAllowedRoots(
                    "File path is outside authorized storage roots".into(),
                ));
            }
            return Err(LocalFileOpenError::Io(err));
        }
        Err(err) => return Err(LocalFileOpenError::Io(err)),
    };

    let metadata = file.metadata().await.map_err(LocalFileOpenError::Io)?;
    if !metadata.is_file() {
        return Err(LocalFileOpenError::NotFound);
    }

    let canonical_path = resolve_opened_file_canonical_path(&file, path, &metadata).await?;
    if !policy.allows(&canonical_path) {
        tracing::warn!(
            path = %path.display(),
            resolved = %canonical_path.display(),
            "Rejected local file read outside authorized roots"
        );
        return Err(LocalFileOpenError::OutsideAllowedRoots(
            "File path is outside authorized storage roots".into(),
        ));
    }

    Ok(VerifiedLocalFile {
        file,
        metadata,
        canonical_path,
    })
}

async fn open_media_in_policy(
    path: &Path,
    policy: &LocalProbeRootPolicy,
) -> AppResult<VerifiedLocalFile> {
    use emby_media::strm::{LOCAL_HEADER_BYTES, validate_local_media};
    use tokio::io::{AsyncReadExt, AsyncSeekExt};

    validate_local_media(path, &[])?;
    let mut verified = open_verified_file_in_policy(path, policy).await?;
    let mut header = Vec::new();
    (&mut verified.file)
        .take(LOCAL_HEADER_BYTES)
        .read_to_end(&mut header)
        .await?;
    validate_local_media(&verified.canonical_path, &header)?;
    verified.file.rewind().await?;
    Ok(verified)
}

/// Open `path` for read and verify via the opened file descriptor that it lies
/// within `allowed_roots`.
pub async fn open_verified_file_in_roots(
    path: &Path,
    allowed_roots: &[PathBuf],
) -> Result<VerifiedLocalFile, LocalFileOpenError> {
    let policy = LocalProbeRootPolicy::direct_only(allowed_roots.to_vec());
    open_verified_file_in_policy(path, &policy).await
}

async fn path_known_outside_policy(path: &Path, policy: &LocalProbeRootPolicy) -> bool {
    if let Ok(canon) = tokio::fs::canonicalize(path).await {
        return !policy.allows(&canon);
    }
    if let Some(parent) = path.parent()
        && let Ok(canon_parent) = tokio::fs::canonicalize(parent).await
    {
        return !policy.allows(&canon_parent);
    }
    false
}

/// Authorize a file unlink using parent canonical containment (suitable for
/// delete semantics: unlinking a leaf symlink removes the link entry itself
/// rather than following it, while escaping parent symlinks are rejected).
///
/// Returns `Ok(None)` when the target file is already absent on disk (after
/// still checking that an existing parent directory lies within `allowed_roots`).
pub async fn authorize_file_delete_in_roots(
    path: &Path,
    allowed_roots: &[PathBuf],
) -> AppResult<Option<PathBuf>> {
    if !path.is_absolute() {
        return Err(AppError::Forbidden(
            "Refusing to delete file outside authorized storage roots".into(),
        ));
    }
    let parent = path
        .parent()
        .ok_or_else(|| AppError::Forbidden("Delete target has no parent directory".into()))?;
    let file_name = path
        .file_name()
        .ok_or_else(|| AppError::Forbidden("Delete target has no file name".into()))?;

    let exists = match tokio::fs::symlink_metadata(path).await {
        Ok(meta) if meta.is_dir() => {
            return Err(AppError::Forbidden("Refusing to delete a directory".into()));
        }
        Ok(_) => true,
        Err(err) if err.kind() == ErrorKind::NotFound => false,
        Err(err) => return Err(AppError::IoError(err)),
    };

    let canon_parent = match tokio::fs::canonicalize(parent).await {
        Ok(canon) => canon,
        Err(err) if err.kind() == ErrorKind::NotFound && !exists => return Ok(None),
        Err(err) => return Err(AppError::IoError(err)),
    };
    if !canonical_path_in_roots(&canon_parent, allowed_roots) {
        tracing::warn!(
            path = %path.display(),
            parent = %canon_parent.display(),
            "Refusing to delete file outside authorized storage roots"
        );
        return Err(AppError::Forbidden(
            "Refusing to delete file outside authorized storage roots".into(),
        ));
    }
    Ok(exists.then(|| canon_parent.join(file_name)))
}

async fn push_canonical_root(out: &mut Vec<PathBuf>, candidate: &Path) -> AppResult<()> {
    if !candidate.is_absolute() {
        return Ok(());
    }
    match tokio::fs::canonicalize(candidate).await {
        Ok(canon) => {
            if !out.contains(&canon) {
                out.push(canon);
            }
            Ok(())
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(AppError::IoError(err)),
    }
}

/// Fail-closed parser for the optional library option `AllowedLocalStrmRoots`.
pub fn allowed_local_strm_roots_from_options(options: &Value) -> AppResult<Vec<PathBuf>> {
    let Some(raw) = options
        .as_object()
        .and_then(|obj| obj.get("AllowedLocalStrmRoots"))
    else {
        return Ok(Vec::new());
    };
    let entries = raw.as_array().ok_or_else(|| {
        AppError::ValidationError("AllowedLocalStrmRoots must be an array of absolute paths".into())
    })?;
    let mut roots = Vec::with_capacity(entries.len());
    for entry in entries {
        let Some(text) = entry.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
            return Err(AppError::ValidationError(
                "AllowedLocalStrmRoots entries must be non-empty strings".into(),
            ));
        };
        let path = PathBuf::from(text);
        if !path.is_absolute()
            || path
                .components()
                .any(|component| component == Component::ParentDir)
        {
            return Err(AppError::ValidationError(
                "AllowedLocalStrmRoots entries must be absolute paths without '..'".into(),
            ));
        }
        if !roots.contains(&path) {
            roots.push(path);
        }
    }
    Ok(roots)
}

fn push_raw_root(out: &mut Vec<PathBuf>, candidate: &Path) {
    if !candidate.is_absolute()
        || candidate
            .components()
            .any(|component| component == Component::ParentDir)
    {
        return;
    }
    let path = candidate.to_path_buf();
    if !out.contains(&path) {
        out.push(path);
    }
}

fn append_direct_link_prefixes_for_library(
    shared_roots: &mut Vec<PathBuf>,
    library_id: i64,
    cfg: &DirectLinkConfig,
) {
    if !cfg.enabled {
        return;
    }
    if !cfg.library_ids.is_empty() && !cfg.library_ids.contains(&library_id) {
        return;
    }
    for prefix in &cfg.path_prefixes {
        push_raw_root(shared_roots, Path::new(prefix.trim()));
    }
}

async fn append_runtime_local_strm_roots_raw(
    shared_roots: &mut Vec<PathBuf>,
    db: Option<&emby_db::PgPool>,
    library_id: i64,
    clouddrive: Option<&emby_clouddrive::CloudDriveService>,
    direct_link: Option<&DirectLinkService>,
) -> AppResult<()> {
    let env_roots = emby_core::settings::allowed_local_strm_roots_from_env()
        .map_err(|err| AppError::InternalError(err.into()))?;
    for root in env_roots {
        push_raw_root(shared_roots, &root);
    }
    if let Some(cloud) = clouddrive {
        for root in cloud.authorized_mount_roots().await {
            push_raw_root(shared_roots, Path::new(&root));
        }
    }
    if let Some(dl) = direct_link {
        if dl.load_failure().is_some() {
            if let Some(pool) = db {
                dl.ensure_loaded(pool)
                    .await
                    .map_err(|_| AppError::ServiceUnavailable(CONFIG_UNAVAILABLE.into()))?;
            } else {
                return Err(AppError::ServiceUnavailable(CONFIG_UNAVAILABLE.into()));
            }
        }
        if dl.load_failure().is_some() {
            return Err(AppError::ServiceUnavailable(CONFIG_UNAVAILABLE.into()));
        }
        let cfg = dl.config();
        append_direct_link_prefixes_for_library(shared_roots, library_id, &cfg);
    } else if let Some(pool) = db
        && let Some(raw) = emby_db::repo::settings::get(pool, DIRECT_LINK_SETTING_KEY).await?
    {
        match DirectLinkConfig::parse_json_str(&raw) {
            Ok(cfg) => append_direct_link_prefixes_for_library(shared_roots, library_id, &cfg),
            Err(error) => {
                tracing::warn!(
                    library_id,
                    %error,
                    "Malformed persisted DirectLink configuration when resolving local STRM roots"
                );
                return Err(AppError::ServiceUnavailable(CONFIG_UNAVAILABLE.into()));
            }
        }
    }
    Ok(())
}

/// Load un-canonicalized authorized read root policy for `library_id` using
/// strictly database + in-memory configuration (zero target filesystem I/O).
///
/// Ordinary media uses ONLY the library's configured roots (`direct_roots`).
/// Local STRM targets additionally authorize:
/// - explicit per-library `AllowedLocalStrmRoots` (`direct_roots`),
/// - runtime `ALLOWED_LOCAL_STRM_ROOTS`, active mounted CloudDrive2 roots, and
///   enabled DirectLink `path_prefixes` scoped to `library_id` (`shared_roots`),
///   while excluding any root belonging exclusively to another library
///   (`excluded_roots`) so a shared mount prefix cannot leak across libraries.
pub async fn load_raw_library_read_policy(
    db: &emby_db::PgPool,
    library_id: i64,
    include_local_strm_roots: bool,
    clouddrive: Option<&emby_clouddrive::CloudDriveService>,
    direct_link: Option<&DirectLinkService>,
) -> AppResult<LocalProbeRootPolicy> {
    let library = emby_db::repo::libraries::get_by_id(db, library_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Library {library_id} not found")))?;
    let mut direct_roots = Vec::new();
    for raw in crate::library_helpers::library_paths(&library)? {
        push_raw_root(&mut direct_roots, Path::new(&raw));
    }
    let mut shared_roots = Vec::new();
    let mut excluded_roots = Vec::new();
    if include_local_strm_roots {
        for opt_root in allowed_local_strm_roots_from_options(&library.options)? {
            push_raw_root(&mut direct_roots, &opt_root);
        }
        append_runtime_local_strm_roots_raw(
            &mut shared_roots,
            Some(db),
            library_id,
            clouddrive,
            direct_link,
        )
        .await?;
        if !shared_roots.is_empty() {
            for (other_id, paths) in
                crate::library_helpers::physical_library_paths(db, None).await?
            {
                if other_id == library_id {
                    continue;
                }
                for raw in paths {
                    push_raw_root(&mut excluded_roots, Path::new(&raw));
                }
            }
        }
    }
    Ok(LocalProbeRootPolicy {
        direct_roots,
        shared_roots,
        excluded_roots,
    })
}

/// Canonicalize a raw read root policy on disk for in-process verification.
pub async fn canonicalize_read_policy(
    raw: &LocalProbeRootPolicy,
) -> AppResult<LocalProbeRootPolicy> {
    let mut direct_roots = Vec::with_capacity(raw.direct_roots.len());
    for root in &raw.direct_roots {
        push_canonical_root(&mut direct_roots, root).await?;
    }
    let mut shared_roots = Vec::with_capacity(raw.shared_roots.len());
    for root in &raw.shared_roots {
        push_canonical_root(&mut shared_roots, root).await?;
    }
    let mut excluded_roots = Vec::with_capacity(raw.excluded_roots.len());
    if !shared_roots.is_empty() {
        for root in &raw.excluded_roots {
            push_canonical_root(&mut excluded_roots, root).await?;
        }
    }
    Ok(LocalProbeRootPolicy {
        direct_roots,
        shared_roots,
        excluded_roots,
    })
}

/// Load canonicalized authorized read root policy for a library.
pub async fn load_library_read_policy(
    db: &emby_db::PgPool,
    library_id: i64,
    include_local_strm_roots: bool,
    clouddrive: Option<&emby_clouddrive::CloudDriveService>,
    direct_link: Option<&DirectLinkService>,
) -> AppResult<LocalProbeRootPolicy> {
    let raw = load_raw_library_read_policy(
        db,
        library_id,
        include_local_strm_roots,
        clouddrive,
        direct_link,
    )
    .await?;
    canonicalize_read_policy(&raw).await
}

/// Shared local media/STRM path verifier for background probe and preview
/// workers that hold a DB pool and optional CloudDrive handle.
pub async fn authorize_local_media_target(
    db: &emby_db::PgPool,
    clouddrive: Option<&emby_clouddrive::CloudDriveService>,
    direct_link: Option<&DirectLinkService>,
    library_id: i64,
    is_local_strm: bool,
    path: &str,
) -> AppResult<PathBuf> {
    let policy =
        load_library_read_policy(db, library_id, is_local_strm, clouddrive, direct_link).await?;
    Ok(open_media_in_policy(Path::new(path), &policy)
        .await?
        .canonical_path)
}

#[cfg(test)]
mod file_access_tests {
    use super::*;

    #[tokio::test]
    async fn opened_fd_read_allows_in_root_and_rejects_escapes_leaf_symlinks_and_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let lib_root = dir.path().join("library");
        let outside_dir = dir.path().join("outside");
        let cd2_mount = dir.path().join("cd2_mount");
        for d in [&lib_root, &outside_dir, &cd2_mount] {
            tokio::fs::create_dir_all(d).await.unwrap();
        }
        let in_lib = lib_root.join("movie.mkv");
        let secret = outside_dir.join("secret.env");
        let cd2_movie = cd2_mount.join("mounted.mkv");
        tokio::fs::write(&in_lib, b"media").await.unwrap();
        tokio::fs::write(&secret, b"DB_PASS=123").await.unwrap();
        tokio::fs::write(&cd2_movie, b"cd2-media").await.unwrap();

        let canon_lib = tokio::fs::canonicalize(&lib_root).await.unwrap();
        let canon_cd2 = tokio::fs::canonicalize(&cd2_mount).await.unwrap();

        // 1. Regular file inside library root succeeds.
        let opened = open_verified_file_in_roots(&in_lib, std::slice::from_ref(&canon_lib))
            .await
            .unwrap();
        assert_eq!(opened.metadata.len(), 5);
        assert_eq!(
            opened.canonical_path,
            tokio::fs::canonicalize(&in_lib).await.unwrap()
        );

        // 2. Direct outside path, relative path, empty roots on existing file,
        //    missing file under deleted root, and directory are handled accurately.
        assert!(matches!(
            open_verified_file_in_roots(&secret, std::slice::from_ref(&canon_lib)).await,
            Err(LocalFileOpenError::OutsideAllowedRoots(_))
        ));
        assert!(matches!(
            open_verified_file_in_roots(&secret, &[]).await,
            Err(LocalFileOpenError::OutsideAllowedRoots(_))
        ));
        assert!(matches!(
            open_verified_file_in_roots(&dir.path().join("removed-root/movie.srt"), &[]).await,
            Err(LocalFileOpenError::NotFound)
        ));
        assert!(matches!(
            open_verified_file_in_roots(
                Path::new("relative/movie.mkv"),
                std::slice::from_ref(&canon_lib)
            )
            .await,
            Err(LocalFileOpenError::OutsideAllowedRoots(_))
        ));
        assert!(matches!(
            open_verified_file_in_roots(&lib_root, std::slice::from_ref(&canon_lib)).await,
            Err(LocalFileOpenError::NotFound)
        ));

        // 3. Local STRM targeting CD2 mount is rejected when only library root is allowed,
        //    and allowed once CD2 mount root is included.
        assert!(matches!(
            open_verified_file_in_roots(&cd2_movie, std::slice::from_ref(&canon_lib)).await,
            Err(LocalFileOpenError::OutsideAllowedRoots(_))
        ));
        let opened_cd2 = open_verified_file_in_roots(&cd2_movie, &[canon_lib.clone(), canon_cd2])
            .await
            .unwrap();
        assert_eq!(opened_cd2.metadata.len(), 9);

        #[cfg(unix)]
        {
            // 4. Leaf symlink escaping library root MUST be rejected on READ,
            //    while intra-library symlink is allowed.
            let escaping_leaf = lib_root.join("evil.srt");
            std::os::unix::fs::symlink(&secret, &escaping_leaf).unwrap();
            assert!(matches!(
                open_verified_file_in_roots(&escaping_leaf, std::slice::from_ref(&canon_lib)).await,
                Err(LocalFileOpenError::OutsideAllowedRoots(_))
            ));

            let escaping_parent = lib_root.join("escaped_dir");
            std::os::unix::fs::symlink(&outside_dir, &escaping_parent).unwrap();
            assert!(matches!(
                open_verified_file_in_roots(
                    &escaping_parent.join("secret.env"),
                    std::slice::from_ref(&canon_lib)
                )
                .await,
                Err(LocalFileOpenError::OutsideAllowedRoots(_))
            ));

            let internal_link = lib_root.join("alias.mkv");
            std::os::unix::fs::symlink(&in_lib, &internal_link).unwrap();
            assert!(
                open_verified_file_in_roots(&internal_link, std::slice::from_ref(&canon_lib))
                    .await
                    .is_ok()
            );

            // 5. Delete semantics: leaf symlink inside root CAN be authorized
            //    (unlinking removes the link itself, not the target), while parent
            //    symlink escape or outside path is rejected!
            let del_leaf =
                authorize_file_delete_in_roots(&escaping_leaf, std::slice::from_ref(&canon_lib))
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(del_leaf, canon_lib.join("evil.srt"));

            assert!(matches!(
                authorize_file_delete_in_roots(
                    &escaping_parent.join("secret.env"),
                    std::slice::from_ref(&canon_lib)
                )
                .await,
                Err(AppError::Forbidden(_))
            ));
            assert!(matches!(
                authorize_file_delete_in_roots(&secret, std::slice::from_ref(&canon_lib)).await,
                Err(AppError::Forbidden(_))
            ));
        }
    }

    #[test]
    fn allowed_local_strm_roots_option_fails_closed_on_malformed_values() {
        assert_eq!(
            allowed_local_strm_roots_from_options(&serde_json::json!({})).unwrap(),
            Vec::<PathBuf>::new()
        );
        assert_eq!(
            allowed_local_strm_roots_from_options(
                &serde_json::json!({"AllowedLocalStrmRoots": ["/mnt/cd2", "/mnt/fuse", "/mnt/cd2"]})
            )
            .unwrap(),
            vec![PathBuf::from("/mnt/cd2"), PathBuf::from("/mnt/fuse")]
        );
        for bad in [
            serde_json::json!({"AllowedLocalStrmRoots": "/mnt/cd2"}),
            serde_json::json!({"AllowedLocalStrmRoots": ["relative/dir"]}),
            serde_json::json!({"AllowedLocalStrmRoots": ["/mnt/cd2/../etc"]}),
            serde_json::json!({"AllowedLocalStrmRoots": [123]}),
            serde_json::json!({"AllowedLocalStrmRoots": [""]}),
        ] {
            assert!(
                allowed_local_strm_roots_from_options(&bad).is_err(),
                "expected invalid option to fail closed: {bad}"
            );
        }
    }

    #[tokio::test]
    async fn local_strm_roots_enforce_direct_link_scope_and_cross_library_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let lib_a_root = dir.path().join("mnt/cd2/libA_private");
        let lib_b_strm = dir.path().join("strm/libB");
        let shared_cd2 = dir.path().join("mnt/cd2");
        let unassigned_dir = shared_cd2.join("unassigned");
        for d in [&lib_a_root, &lib_b_strm, &unassigned_dir] {
            tokio::fs::create_dir_all(d).await.unwrap();
        }
        let lib_a_secret = lib_a_root.join("secret.mkv");
        let unassigned_movie = unassigned_dir.join("public.mkv");
        tokio::fs::write(&lib_a_secret, b"lib-a-secret")
            .await
            .unwrap();
        tokio::fs::write(&unassigned_movie, b"public-media")
            .await
            .unwrap();

        let config = emby_core::config::AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 1,
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: PathBuf::from("/nonexistent/ffmpeg"),
            ffprobe_path: PathBuf::from("/nonexistent/ffprobe"),
            transcode_dir: dir.path().join("transcodes"),
            cache_dir: dir.path().join("cache"),
            config_dir: dir.path().join("config"),
            data_dir: dir.path().join("data"),
            server_id: "c1-test".into(),
            web_dir: None,
        };
        let pool = emby_db::PgPool::connect_lazy(&config.database_url).unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let (factory, _, _) = crate::runtime::ServiceFactory::new(pool, config, tx);
        let dl = Arc::new(DirectLinkService::new());
        let cloud = emby_clouddrive::CloudDriveService::new(Default::default());
        let delivery = factory
            .delivery(dl.clone(), cloud)
            .with_test_library_roots(vec![lib_b_strm.clone()])
            .with_test_other_library_roots(vec![lib_a_root.clone()]);
        delivery.accounts.db.close().await;

        let lib_b_strm_row = |target: &Path| DeliverySource {
            id: 20,
            library_id: 2,
            path: Some(lib_b_strm.join("movie.strm").to_string_lossy().into_owned()),
            target: Some(target.to_string_lossy().into_owned()),
            ..Default::default()
        };

        // (a) Disabled DirectLink prefix MUST NOT authorize local STRM targets.
        dl.apply_config(DirectLinkConfig {
            enabled: false,
            resolver_url: "https://resolver.example.com/resolve".into(),
            library_ids: vec![],
            path_prefixes: vec![shared_cd2.to_string_lossy().into_owned()],
            ..Default::default()
        });
        assert!(matches!(
            delivery
                .open_local_media(
                    &lib_b_strm_row(&unassigned_movie),
                    unassigned_movie.to_str().unwrap(),
                )
                .await,
            Err(AppError::Forbidden(_))
        ));

        // (b) DirectLink scoped to Library A (1) MUST NOT authorize Library B (2),
        //     and DirectLink with a load failure MUST fail closed.
        dl.apply_config(DirectLinkConfig {
            enabled: true,
            resolver_url: "https://resolver.example.com/resolve".into(),
            library_ids: vec![1],
            path_prefixes: vec![shared_cd2.to_string_lossy().into_owned()],
            ..Default::default()
        });
        assert!(matches!(
            delivery
                .open_local_media(
                    &lib_b_strm_row(&unassigned_movie),
                    unassigned_movie.to_str().unwrap(),
                )
                .await,
            Err(AppError::Forbidden(_))
        ));
        dl.mark_load_failed(emby_playback::direct_link::DirectLinkLoadFailure::MalformedJson);
        assert!(matches!(
            delivery
                .open_local_media(
                    &lib_b_strm_row(&unassigned_movie),
                    unassigned_movie.to_str().unwrap(),
                )
                .await,
            Err(AppError::Playback(
                emby_playback::PlaybackError::DirectLinkUnavailable
            ))
        ));

        // (c) Enabled DirectLink covering Library B authorizes unassigned paths under
        //     `/mnt/cd2`, while STILL blocking escape into Library A's exclusive root!
        dl.apply_config(DirectLinkConfig {
            enabled: true,
            resolver_url: "https://resolver.example.com/resolve".into(),
            library_ids: vec![2],
            path_prefixes: vec![shared_cd2.to_string_lossy().into_owned()],
            ..Default::default()
        });
        assert!(matches!(
            delivery
                .open_media_for_delivery(
                    &lib_b_strm_row(&lib_a_secret),
                    &lib_a_secret.to_string_lossy()
                )
                .await,
            Err(AppError::Forbidden(_))
        ));

        // (d) Legitimate `/strm/libB -> /mnt/cd2/unassigned/public.mkv` succeeds!
        let opened = delivery
            .open_local_media(
                &lib_b_strm_row(&unassigned_movie),
                unassigned_movie.to_str().unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            opened.canonical_path,
            tokio::fs::canonicalize(&unassigned_movie).await.unwrap()
        );

        let row = lib_b_strm_row(&unassigned_movie);
        let Some(path) = row.play_path() else {
            panic!("missing logical target");
        };
        assert!(
            dl.config()
                .matches_scope(Some(row.library_id), path, false, false)
        );
        assert!(matches!(
            delivery.open_media_for_delivery(&row, path).await,
            Ok(Some(_))
        ));
        assert!(tokio::fs::write(path, b"#EXTM3U\nsecret.ts").await.is_ok());
        assert!(matches!(
            delivery.open_media_for_delivery(&row, path).await,
            Err(AppError::Forbidden(_))
        ));

        // (e) Explicitly listing a root in `direct_roots` (own root / AllowedLocalStrmRoots)
        //     overrides `excluded_roots` when two libraries intentionally share storage.
        let shared_delivery =
            delivery.with_test_library_roots(vec![lib_b_strm.clone(), lib_a_root]);
        assert!(
            shared_delivery
                .open_local_media(
                    &lib_b_strm_row(&lib_a_secret),
                    lib_a_secret.to_str().unwrap()
                )
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn direct_link_load_failure_fails_closed_as_service_unavailable_and_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let strm_dir = dir.path().join("strm");
        let cd2_dir = dir.path().join("mnt/cd2");
        for d in [&strm_dir, &cd2_dir] {
            tokio::fs::create_dir_all(d).await.unwrap();
        }
        let target_movie = cd2_dir.join("movie.mkv");
        tokio::fs::write(&target_movie, b"media-bytes")
            .await
            .unwrap();

        let config = emby_core::config::AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 1,
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: PathBuf::from("/nonexistent/ffmpeg"),
            ffprobe_path: PathBuf::from("/nonexistent/ffprobe"),
            transcode_dir: dir.path().join("transcodes"),
            cache_dir: dir.path().join("cache"),
            config_dir: dir.path().join("config"),
            data_dir: dir.path().join("data"),
            server_id: "m4-6-test".into(),
            web_dir: None,
        };
        let pool = emby_db::PgPool::connect_lazy(&config.database_url).unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let (factory, _, _) = crate::runtime::ServiceFactory::new(pool, config, tx);
        let dl = Arc::new(DirectLinkService::new());
        let cloud = emby_clouddrive::CloudDriveService::new(Default::default());
        let delivery = factory
            .delivery(dl.clone(), cloud.clone())
            .with_test_library_roots(vec![strm_dir.clone()]);
        delivery.accounts.db.close().await;

        let strm_row = DeliverySource {
            id: 77,
            library_id: 3,
            path: Some(strm_dir.join("movie.strm").to_string_lossy().into_owned()),
            target: Some(target_movie.to_string_lossy().into_owned()),
            ..Default::default()
        };
        let target_str = target_movie.to_str().unwrap();

        // 1. Transient DB failure on DirectLink must fail closed (never silently
        //    skip prefixes into 403 Forbidden).
        dl.mark_load_failed(emby_playback::direct_link::DirectLinkLoadFailure::DatabaseUnavailable);

        let mut shared_roots = Vec::new();
        assert!(matches!(
            append_runtime_local_strm_roots_raw(
                &mut shared_roots,
                None,
                3,
                Some(&cloud),
                Some(&dl),
            )
            .await,
            Err(AppError::ServiceUnavailable(_))
        ));
        assert!(matches!(
            delivery.check_subtitle_extraction(3, target_str).await,
            Err(AppError::Playback(
                emby_playback::PlaybackError::DirectLinkUnavailable
            ))
        ));
        assert!(matches!(
            delivery.open_local_media(&strm_row, target_str).await,
            Err(AppError::Playback(
                emby_playback::PlaybackError::DirectLinkUnavailable
            ))
        ));
        assert!(matches!(
            delivery
                .authorize_local_media_path(&strm_row, target_str)
                .await,
            Err(AppError::Playback(
                emby_playback::PlaybackError::DirectLinkUnavailable
            ))
        ));

        // 2. Once DirectLink recovers via its persisted loader, both local STRM
        //    authorization and subtitle extraction protection resume cleanly.
        let recovered_json = serde_json::to_string(&DirectLinkConfig {
            enabled: true,
            resolver_url: "https://resolver.example.com/resolve".into(),
            library_ids: vec![3],
            path_prefixes: vec![cd2_dir.to_string_lossy().into_owned()],
            ..Default::default()
        })
        .unwrap();
        dl.ensure_loaded_with(std::future::ready(Ok(Some(recovered_json))))
            .await
            .unwrap();
        assert!(dl.load_failure().is_none());

        let authorized = delivery
            .authorize_local_media_path(&strm_row, target_str)
            .await
            .unwrap();
        assert_eq!(
            authorized,
            tokio::fs::canonicalize(&target_movie).await.unwrap()
        );
        assert!(matches!(
            delivery.check_subtitle_extraction(3, target_str).await,
            Err(AppError::NotFound(msg)) if msg.contains("CloudDrive2")
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn subtitle_extraction_guard_blocks_symlinks_and_canonicalized_302_prefixes() {
        let dir = tempfile::tempdir().unwrap();
        let cd2_real = dir.path().join("real_cd2");
        let local_dir = dir.path().join("local_disk");
        for d in [&cd2_real, &local_dir] {
            tokio::fs::create_dir_all(d).await.unwrap();
        }
        let cd2_movie = cd2_real.join("movie.mkv");
        let local_movie = local_dir.join("local.mkv");
        tokio::fs::write(&cd2_movie, b"cloud-mkv").await.unwrap();
        tokio::fs::write(&local_movie, b"local-mkv").await.unwrap();

        let lib_symlink = dir.path().join("lib_link");
        let prefix_symlink = dir.path().join("prefix_link");
        std::os::unix::fs::symlink(&cd2_real, &lib_symlink).unwrap();
        std::os::unix::fs::symlink(&cd2_real, &prefix_symlink).unwrap();

        let config = emby_core::config::AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 1,
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: PathBuf::from("/nonexistent/ffmpeg"),
            ffprobe_path: PathBuf::from("/nonexistent/ffprobe"),
            transcode_dir: dir.path().join("transcodes"),
            cache_dir: dir.path().join("cache"),
            config_dir: dir.path().join("config"),
            data_dir: dir.path().join("data"),
            server_id: "m4-2-delivery-test".into(),
            web_dir: None,
        };
        let pool = emby_db::PgPool::connect_lazy(&config.database_url).unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let (factory, _, _) = crate::runtime::ServiceFactory::new(pool, config, tx);
        let dl = Arc::new(DirectLinkService::new());
        let cloud = emby_clouddrive::CloudDriveService::new(Default::default());
        let delivery = factory.delivery(dl.clone(), cloud);
        delivery.accounts.db.close().await;

        // 1. Symlinked library pointing at a direct 302 prefix is blocked on both full and hot-path checks.
        dl.apply_config(DirectLinkConfig {
            enabled: true,
            resolver_url: "https://resolver.example.com/resolve".into(),
            library_ids: vec![5],
            path_prefixes: vec![cd2_real.to_string_lossy().into_owned()],
            ..Default::default()
        });
        let symlinked_movie = lib_symlink.join("movie.mkv");
        assert!(matches!(
            delivery
                .check_subtitle_extraction(5, symlinked_movie.to_str().unwrap())
                .await,
            Err(AppError::NotFound(msg)) if msg.contains("CloudDrive2")
        ));
        assert!(matches!(
            delivery
                .check_subtitle_extraction_for_playback_info(5, symlinked_movie.to_str().unwrap())
                .await,
            Err(AppError::NotFound(msg)) if msg.contains("CloudDrive2")
        ));
        assert!(
            delivery
                .check_subtitle_extraction(5, local_movie.to_str().unwrap())
                .await
                .is_ok()
        );

        // 2. When the 302 prefix itself is a symlink, checking the canonical verified target still blocks.
        dl.apply_config(DirectLinkConfig {
            enabled: true,
            resolver_url: "https://resolver.example.com/resolve".into(),
            library_ids: vec![5],
            path_prefixes: vec![prefix_symlink.to_string_lossy().into_owned()],
            ..Default::default()
        });
        let canonical_cd2_movie = tokio::fs::canonicalize(&cd2_movie).await.unwrap();
        assert!(matches!(
            delivery
                .check_subtitle_extraction(5, canonical_cd2_movie.to_str().unwrap())
                .await,
            Err(AppError::NotFound(msg)) if msg.contains("CloudDrive2")
        ));
        assert!(
            delivery
                .check_subtitle_extraction(5, local_movie.to_str().unwrap())
                .await
                .is_ok()
        );
    }
}
