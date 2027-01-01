//! Typed CloudDrive2 gRPC-Web client with shared connection pool, dynamic JWT
//! refresh across unary & streaming calls, and short-TTL mount-point caching.

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{Mutex, RwLock, watch};
use tracing::warn;

use crate::{
    config::CloudDriveConfig,
    grpc_web::{GrpcStatus, GrpcWebChannel, GrpcWebError, GrpcWebStream},
    models::{
        CloudAccountDto, CloudAccountsDto, CloudDriveInfoDto, NotifyFolderResultDto, PathMapping,
        PathMappingsDto, ResolveResultDto,
    },
    path::{
        PathFormat, PathResolver, PrefixOverride, apply_prefix_overrides, drive_key,
        join_canonical, parse_prefix_overrides,
    },
    proto::{
        CancelFilePrefetchRequest, CloudDriveFile, CloudDrivePushMessage, CloudDriveSystemInfo,
        CreateFolderRequest, CreateFolderResult, EmptyReply, EmptyRequest, FileOperationResult,
        FileRequest, FindFileByPathRequest, GetMountPointsResult, GetTokenRequest, JwtToken,
        ListSubFileRequest, MountPoint, MoveFileConflictPolicy, MoveFileRequest,
        PrefetchFileRangesReply, PrefetchFileRangesRequest, ProtoDecode, ProtoEncode,
        RenameFileRequest, SubFilesReply, WireMoveFileConflictPolicy,
    },
};

pub const CLOUDDRIVE_SERVICE: &str = "clouddrive.CloudDriveFileSrv";
pub const DEFAULT_MOUNT_CACHE_TTL: Duration = Duration::from_secs(60);
pub const MOUNT_FAILURE_BACKOFF: Duration = Duration::from_secs(5);
pub const JWT_CACHE_TTL: Duration = Duration::from_secs(30 * 60);
pub(crate) const MAX_JWT_REFRESHES_PER_CALL: u8 = 1;
const MAX_READ_ATTEMPTS: u8 = 3;

/// Observation after an uncertain move or rename. No variant replays a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reconciliation {
    Applied,
    NotApplied,
    /// Both paths, neither path, or insufficient evidence of object identity.
    Ambiguous,
}

#[derive(Clone, Copy)]
pub(crate) enum MountReadMode {
    Fresh,
    Cached,
}

// reqwest errors are not Clone. Keep status, response evidence and retry
// classification intact across token waiters and cached discovery failures.
#[derive(Clone)]
struct SharedFailure {
    status: GrpcStatus,
    message: String,
    saw_data_frame: bool,
}

impl From<&GrpcWebError> for SharedFailure {
    fn from(error: &GrpcWebError) -> Self {
        match error {
            GrpcWebError::Grpc {
                status,
                message,
                saw_data_frame,
            } => Self {
                status: *status,
                message: message.clone(),
                saw_data_frame: *saw_data_frame,
            },
            other => Self {
                status: if other.is_transient() {
                    GrpcStatus::Unavailable
                } else {
                    GrpcStatus::Unknown
                },
                message: other.to_string(),
                saw_data_frame: false,
            },
        }
    }
}

impl From<SharedFailure> for GrpcWebError {
    fn from(error: SharedFailure) -> Self {
        Self::Grpc {
            status: error.status,
            message: error.message,
            saw_data_frame: error.saw_data_frame,
        }
    }
}

type TokenResult = Result<String, SharedFailure>;

#[derive(Default)]
struct JwtState {
    cached: Option<CachedJwt>,
    refresh: Option<watch::Receiver<Option<TokenResult>>>,
}

struct CachedJwt {
    token: String,
    expires_at: Instant,
}

#[derive(Default)]
struct MountCacheState {
    /// Last-known-good mount points for this client's connection identity.
    /// Preserved across transient RPC failures and monitor reconnects so
    /// FUSE/path protections and monitor events never drop back to an empty
    /// or unknown mount table.
    last_good: Option<Vec<MountPoint>>,
    /// Expiration timestamp for freshness. Clearing `fresh_until` via
    /// [`CloudDriveClient::mark_mount_cache_stale`] forces a refresh without
    /// erasing `last_good`.
    fresh_until: Option<Instant>,
    /// Most recent refresh failure and timestamp used for error-retry cooldown.
    last_failure: Option<(SharedFailure, Instant)>,
}

pub struct CloudDriveClient {
    config: CloudDriveConfig,
    overrides: Vec<PrefixOverride>,
    channel: GrpcWebChannel,
    jwt_cache: Arc<Mutex<JwtState>>,
    mount_cache: RwLock<MountCacheState>,
    mount_refresh_lock: Mutex<()>,
    mount_cache_ttl: Duration,
    mount_failure_backoff: Duration,
}

impl CloudDriveClient {
    pub fn new(config: CloudDriveConfig) -> Result<Self, GrpcWebError> {
        let config = config.sanitized();
        let url = config.cloud_drive_url.clone();
        let overrides = parse_prefix_overrides(&config.path_prefix_overrides)
            .map_err(GrpcWebError::InvalidMapping)?;
        let channel = GrpcWebChannel::new(url)?;
        Ok(Self {
            config,
            overrides,
            channel,
            jwt_cache: Arc::default(),
            mount_cache: RwLock::new(MountCacheState::default()),
            mount_refresh_lock: Mutex::new(()),
            mount_cache_ttl: DEFAULT_MOUNT_CACHE_TTL,
            mount_failure_backoff: MOUNT_FAILURE_BACKOFF,
        })
    }

    #[cfg(test)]
    pub(crate) fn set_mount_failure_backoff_for_test(&mut self, backoff: Duration) {
        self.mount_failure_backoff = backoff;
    }

    pub fn overrides(&self) -> &[PrefixOverride] {
        &self.overrides
    }

    pub(crate) fn uses_password_auth(&self) -> bool {
        self.config.api_token.is_empty() && !self.config.username.is_empty()
    }

    pub async fn invalidate_mount_cache(&self) {
        let _refresh_guard = self.mount_refresh_lock.lock().await;
        *self.mount_cache.write().await = MountCacheState::default();
    }

    /// Expire cached freshness so the next mount lookup refreshes from
    /// CloudDrive2 while preserving `last_good` across transient reconnects
    /// for the same connection identity.
    pub async fn mark_mount_cache_stale(&self) {
        let mut cache = self.mount_cache.write().await;
        cache.fresh_until = None;
        cache.last_failure = None;
    }

    pub async fn last_known_good_mounts(&self) -> Option<Vec<MountPoint>> {
        self.mount_cache.read().await.last_good.clone()
    }

    pub(crate) async fn seed_mounts_for_test(&self, mounts: Vec<MountPoint>) {
        let mut cache = self.mount_cache.write().await;
        cache.last_good = Some(mounts);
        cache.fresh_until = Some(std::time::Instant::now() + self.mount_cache_ttl);
        cache.last_failure = None;
    }

    /// Local server path prefixes backed by active mounted CloudDrive2 mounts.
    ///
    /// Uses the TTL-cached mount list on the hot path (0 RPCs during TTL) and
    /// performs a single-flight bounded refresh (500ms) on cold start or expiry
    /// so local STRM playback works even when background refresh and playback
    /// prefetch are disabled, while unmounted mounts expire cleanly.
    ///
    /// Disconnected or unmounted override strings are never returned unless
    /// backed by an active `is_mounted` mount point.
    pub async fn authorized_mount_roots(&self) -> Vec<String> {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        let mounts = match self.cached_mounts(Some(deadline)).await {
            Ok(mounts) => mounts,
            Err(_) => match self.last_known_good_mounts().await {
                Some(mounts) => mounts,
                None => return Vec::new(),
            },
        };
        let mut roots = Vec::new();
        for mount in mounts {
            if !mount.is_mounted || mount.mount_path.is_empty() || mount.source_dir.is_empty() {
                continue;
            }
            if let Some(mapped) = apply_prefix_overrides(&mount.mount_path, &self.overrides)
                && !roots.contains(&mapped)
            {
                roots.push(mapped);
            }
            // Include subdirectory override targets that sit strictly beneath
            // this active mounted CloudDrive2 mount point.
            for rule in &self.overrides {
                if PathFormat::is_under(&rule.from, &mount.mount_path).is_some()
                    && !rule.to.is_empty()
                    && !roots.contains(&rule.to)
                {
                    roots.push(rule.to.clone());
                }
            }
        }
        roots
    }

    /// Conditionally clear the cached password-minted JWT when a streaming or
    /// unary RPC reports `Unauthenticated` for `rejected_token`.
    pub async fn invalidate_jwt_if_matches(&self, rejected_token: &str) {
        if !self.config.api_token.is_empty() || rejected_token.is_empty() {
            return;
        }
        let mut guard = self.jwt_cache.lock().await;
        if guard
            .cached
            .as_ref()
            .is_some_and(|cached| cached.token == rejected_token)
        {
            guard.cached = None;
        }
    }

    async fn resolve_bearer_token(
        &self,
        rejected_token: Option<&str>,
    ) -> Result<String, GrpcWebError> {
        if !self.config.api_token.is_empty() {
            return Ok(self.config.api_token.clone());
        }

        if self.config.username.is_empty() {
            return Err(GrpcWebError::Grpc {
                status: GrpcStatus::Unauthenticated,
                message: "No CloudDrive API token or username configured.".into(),
                saw_data_frame: false,
            });
        }

        let mut receiver = {
            let mut state = self.jwt_cache.lock().await;
            if let Some(cached) = &state.cached
                && Instant::now() < cached.expires_at
                && rejected_token.is_none_or(|rejected| rejected != cached.token)
            {
                return Ok(cached.token.clone());
            }
            state.cached = None;
            state
                .refresh
                .get_or_insert_with(|| self.start_token_refresh())
                .clone()
        };
        receiver
            .changed()
            .await
            .map_err(|_| GrpcWebError::Framing("Token refresh interrupted".into()))?;
        let result = receiver
            .borrow_and_update()
            .clone()
            .ok_or_else(|| GrpcWebError::Framing("Missing token refresh result".into()))?;
        result.map_err(GrpcWebError::from)
    }

    // The refresh owns its RPC even if the first waiting request disconnects.
    fn start_token_refresh(&self) -> watch::Receiver<Option<TokenResult>> {
        let (tx, rx) = watch::channel(None);
        let cache = Arc::clone(&self.jwt_cache);
        let channel = self.channel.clone();
        let request = GetTokenRequest {
            user_name: self.config.username.clone(),
            password: self.config.password.clone(),
        };
        tokio::spawn(async move {
            let result = Self::mint_token(&channel, &request)
                .await
                .map_err(|error| SharedFailure::from(&error));
            let mut state = cache.lock().await;
            state.cached = result.as_ref().ok().map(|token| CachedJwt {
                token: token.clone(),
                expires_at: Instant::now() + JWT_CACHE_TTL,
            });
            state.refresh = None;
            let _ = tx.send_replace(Some(result));
        });
        rx
    }

    async fn mint_token(
        channel: &GrpcWebChannel,
        request: &GetTokenRequest,
    ) -> Result<String, GrpcWebError> {
        let reply: JwtToken = channel
            .unary(CLOUDDRIVE_SERVICE, "GetToken", request, None)
            .await?;
        if !reply.success || reply.token.is_empty() {
            return Err(GrpcWebError::Grpc {
                status: GrpcStatus::Unauthenticated,
                saw_data_frame: true,
                message: if reply.error_message.is_empty() {
                    "Login failed.".into()
                } else {
                    reply.error_message
                },
            });
        }
        Ok(reply.token)
    }

    async fn refresh_token_for_retry(
        &self,
        error: GrpcWebError,
        rejected_token: &str,
    ) -> Result<String, GrpcWebError> {
        match error {
            // A mutation may already have taken effect once any message
            // arrived. Only an explicit, payload-free rejection permits retry.
            GrpcWebError::Grpc {
                status: GrpcStatus::Unauthenticated,
                saw_data_frame: false,
                ..
            } if self.uses_password_auth() => self.resolve_bearer_token(Some(rejected_token)).await,
            other => Err(other),
        }
    }

    async fn with_auth_retry_budget<F, Fut, T>(
        &self,
        jwt_refreshes_remaining: &mut u8,
        mut call: F,
    ) -> Result<T, GrpcWebError>
    where
        F: FnMut(String) -> Fut,
        Fut: Future<Output = Result<T, GrpcWebError>>,
    {
        let mut token = self.resolve_bearer_token(None).await?;
        loop {
            match call(token.clone()).await {
                Ok(value) => return Ok(value),
                Err(err) if *jwt_refreshes_remaining > 0 => {
                    token = self.refresh_token_for_retry(err, &token).await?;
                    *jwt_refreshes_remaining = jwt_refreshes_remaining.saturating_sub(1);
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn with_auth_retry<F, Fut, T>(&self, call: F) -> Result<T, GrpcWebError>
    where
        F: FnMut(String) -> Fut,
        Fut: Future<Output = Result<T, GrpcWebError>>,
    {
        let mut budget = MAX_JWT_REFRESHES_PER_CALL;
        self.with_auth_retry_budget(&mut budget, call).await
    }

    async fn authenticated_unary<Req: ProtoEncode, Rep: ProtoDecode>(
        &self,
        method: &str,
        request: &Req,
    ) -> Result<Rep, GrpcWebError> {
        self.with_auth_retry(|token| async move {
            self.channel
                .unary(CLOUDDRIVE_SERVICE, method, request, Some(&token))
                .await
        })
        .await
    }

    /// Public call — verifies reachability without credentials.
    pub async fn get_system_info(&self) -> Result<CloudDriveSystemInfo, GrpcWebError> {
        self.channel
            .unary(CLOUDDRIVE_SERVICE, "GetSystemInfo", &EmptyRequest, None)
            .await
    }

    pub async fn get_mount_points(&self) -> Result<Vec<MountPoint>, GrpcWebError> {
        self.get_mount_points_cached().await
    }

    pub async fn get_mount_points_cached(&self) -> Result<Vec<MountPoint>, GrpcWebError> {
        self.cached_mounts(None).await
    }

    fn matches_override(&self, path: &str) -> bool {
        self.overrides.iter().any(|r| {
            PathFormat::is_under(path, &r.to).is_some()
                || PathFormat::is_under(path, &r.from).is_some()
        })
    }

    pub(crate) async fn isolate_probe(&self, path: &str) -> bool {
        self.matches_override(path)
            || self
                .mount_cache
                .read()
                .await
                .last_good
                .as_ref()
                .is_none_or(|mounts| self.matches_mount(path, mounts))
    }

    pub(crate) async fn manages_path(&self, path: &str) -> bool {
        if self.matches_override(path) {
            return true;
        }
        // Include waiting for an in-flight admin or monitor refresh in the playback budget.
        let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        let mounts = match self.cached_mounts(Some(deadline)).await {
            Ok(mounts) => mounts,
            Err(_) => match self.last_known_good_mounts().await {
                Some(mounts) => mounts,
                None => return true,
            },
        };
        self.matches_mount(path, &mounts)
    }

    fn matches_mount(&self, path: &str, mounts: &[MountPoint]) -> bool {
        mounts.iter().any(|m| {
            m.is_mounted
                && !m.mount_path.is_empty()
                && !m.source_dir.is_empty()
                && apply_prefix_overrides(&m.mount_path, &self.overrides)
                    .is_some_and(|prefix| PathFormat::is_under(path, &prefix).is_some())
        })
    }

    async fn cached_mounts(
        &self,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Vec<MountPoint>, GrpcWebError> {
        if let Some(result) = self.read_mount_cache_state().await {
            return result;
        }
        // Single-flight coalescing so concurrent cache misses/refreshes only trigger one RPC.
        let lock = self.mount_refresh_lock.lock();
        let _refresh_guard = match deadline {
            Some(end) => {
                tokio::time::timeout_at(end, lock)
                    .await
                    .map_err(|_| GrpcWebError::Grpc {
                        status: GrpcStatus::Unavailable,
                        message: "Mount refresh in progress".into(),
                        saw_data_frame: false,
                    })?
            }
            None => lock.await,
        };
        if let Some(result) = self.read_mount_cache_state().await {
            return result;
        }
        match self.fetch_mount_points_inner(deadline).await {
            Ok(mounts) => Ok(mounts),
            Err(error) => {
                if let Some(stale_mounts) = self.last_known_good_mounts().await {
                    warn!(
                        %error,
                        mount_count = stale_mounts.len(),
                        "CloudDrive2 GetMountPoints refresh failed transiently; retaining last-known-good mounts"
                    );
                    Ok(stale_mounts)
                } else {
                    Err(error)
                }
            }
        }
    }

    async fn read_mount_cache_state(&self) -> Option<Result<Vec<MountPoint>, GrpcWebError>> {
        let guard = self.mount_cache.read().await;
        if let (Some(mounts), Some(fresh_until)) = (guard.last_good.as_ref(), guard.fresh_until)
            && Instant::now() < fresh_until
        {
            return Some(Ok(mounts.clone()));
        }
        if let Some((error, failed_at)) = guard.last_failure.as_ref()
            && failed_at.elapsed() < self.mount_failure_backoff
        {
            if let Some(stale_mounts) = guard.last_good.as_ref() {
                return Some(Ok(stale_mounts.clone()));
            }
            return Some(Err(error.clone().into()));
        }
        None
    }

    pub async fn get_mount_points_fresh(&self) -> Result<Vec<MountPoint>, GrpcWebError> {
        let _refresh_guard = self.mount_refresh_lock.lock().await;
        self.fetch_mount_points_inner(None).await
    }

    async fn fetch_mount_points_inner(
        &self,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Vec<MountPoint>, GrpcWebError> {
        let rpc = self.authenticated_unary("GetMountPoints", &EmptyRequest);
        let res: Result<GetMountPointsResult, _> = match deadline {
            Some(end) => tokio::time::timeout_at(end, rpc).await.unwrap_or_else(|_| {
                Err(GrpcWebError::Grpc {
                    status: GrpcStatus::Unavailable,
                    message: "Playback mount discovery timed out".into(),
                    saw_data_frame: false,
                })
            }),
            None => rpc.await,
        };
        match res {
            Ok(result) => {
                let mut cache = self.mount_cache.write().await;
                cache.last_good = Some(result.mount_points.clone());
                cache.fresh_until = Some(Instant::now() + self.mount_cache_ttl);
                cache.last_failure = None;
                Ok(result.mount_points)
            }
            Err(error) => {
                let mut cache = self.mount_cache.write().await;
                if !error.is_transient() {
                    cache.last_good = None;
                    cache.fresh_until = None;
                }
                cache.last_failure = Some((SharedFailure::from(&error), Instant::now()));
                Err(error)
            }
        }
    }

    pub async fn find_file_by_path(&self, path: &str) -> Result<CloudDriveFile, GrpcWebError> {
        let req = FindFileByPathRequest {
            parent_path: String::new(),
            path: path.to_string(),
        };
        self.authenticated_unary("FindFileByPath", &req).await
    }

    // Each attempt owns its output. A failed stream cannot append partial
    // results to the next attempt. JWT refresh also consumes an attempt.
    async fn file_read<T, F, Fut>(&self, mut read: F) -> Result<T, GrpcWebError>
    where
        F: FnMut(String) -> Fut,
        Fut: Future<Output = Result<T, GrpcWebError>>,
    {
        let mut token = self.resolve_bearer_token(None).await?;
        let mut refreshed = false;
        let mut attempts = 0;
        loop {
            attempts += 1;
            match read(token.clone()).await {
                Err(err) if attempts < MAX_READ_ATTEMPTS && err.is_transient() => continue,
                Err(err) if attempts < MAX_READ_ATTEMPTS && !refreshed => {
                    token = self.refresh_token_for_retry(err, &token).await?;
                    refreshed = true;
                }
                result => return result,
            }
        }
    }

    /// Only a FindFileByPath NotFound response establishes absence.
    pub async fn stat_cloud_file(
        &self,
        cloud_path: &str,
    ) -> Result<Option<CloudDriveFile>, GrpcWebError> {
        validate_cloud_path(cloud_path)?;
        let request = &FindFileByPathRequest {
            parent_path: String::new(),
            path: cloud_path.into(),
        };
        self.file_read(|token| async move {
            let reply: Result<CloudDriveFile, _> = self
                .channel
                .unary(CLOUDDRIVE_SERVICE, "FindFileByPath", request, Some(&token))
                .await;
            match reply {
                Ok(file) if file.full_path_name == cloud_path && file.size >= 0 => Ok(Some(file)),
                Ok(_) => Err(GrpcWebError::Framing(
                    "FindFileByPath returned inconsistent file metadata".into(),
                )),
                Err(GrpcWebError::Grpc {
                    status: GrpcStatus::NotFound,
                    saw_data_frame: false,
                    ..
                }) => Ok(None),
                Err(error) => Err(error),
            }
        })
        .await
    }

    pub async fn list_sub_files(
        &self,
        cloud_dir: &str,
        force_refresh: bool,
    ) -> Result<Vec<CloudDriveFile>, GrpcWebError> {
        validate_cloud_path(cloud_dir)?;
        let request = &ListSubFileRequest {
            path: cloud_dir.into(),
            force_refresh,
        };
        self.file_read(|token| async move {
            let mut files = Vec::new();
            self.stream_sub_files_once(request, &token, &mut |file| {
                files.push(file);
                Ok(())
            })
            .await?;
            Ok(files)
        })
        .await
    }

    // Mutations use only the existing explicit JWT rejection handling. A
    // transport or framing error may mean the server already applied the RPC.
    pub async fn create_folder(
        &self,
        parent: &str,
        name: &str,
    ) -> Result<CreateFolderResult, GrpcWebError> {
        validate_cloud_path(parent)?;
        validate_leaf(name)?;
        self.authenticated_unary(
            "CreateFolder",
            &CreateFolderRequest {
                parent_path: parent.into(),
                folder_name: name.into(),
            },
        )
        .await
    }

    async fn require_absent(&self, destination: &str) -> Result<(), GrpcWebError> {
        if self.stat_cloud_file(destination).await?.is_some() {
            return Err(GrpcWebError::Grpc {
                status: GrpcStatus::AlreadyExists,
                message: "CloudDrive2 destination exists".into(),
                saw_data_frame: true,
            });
        }
        Ok(())
    }

    /// Abort is a local policy. Skip protects against a concurrent creation
    /// between the preflight and MoveFile. Never send an unknown enum to CD2.
    pub async fn move_file(
        &self,
        src: &str,
        dst_parent: &str,
        conflict: MoveFileConflictPolicy,
    ) -> Result<FileOperationResult, GrpcWebError> {
        let (_, name) = split_file_path(src)?;
        validate_cloud_path(dst_parent)?;
        let destination = child_path(dst_parent, name);
        let conflict_policy = match conflict {
            MoveFileConflictPolicy::Overwrite => WireMoveFileConflictPolicy::Overwrite,
            MoveFileConflictPolicy::Rename => WireMoveFileConflictPolicy::Rename,
            MoveFileConflictPolicy::Skip => WireMoveFileConflictPolicy::Skip,
            MoveFileConflictPolicy::Abort => {
                self.require_absent(&destination).await?;
                WireMoveFileConflictPolicy::Skip
            }
        };
        let result: FileOperationResult = self
            .authenticated_unary(
                "MoveFile",
                &MoveFileRequest {
                    the_file_paths: vec![src.into()],
                    dest_path: dst_parent.into(),
                    conflict_policy,
                },
            )
            .await?;
        if conflict == MoveFileConflictPolicy::Abort
            && result.success
            && result.result_file_paths != [destination]
        {
            return Err(GrpcWebError::Grpc {
                status: GrpcStatus::FailedPrecondition,
                saw_data_frame: true,
                message: "MoveFile did not confirm the destination. Reconcile before continuing."
                    .into(),
            });
        }
        Ok(result)
    }

    /// CD2 exposes no conflict policy on RenameFile. The caller must also
    /// serialize mutations of both paths across the check and the RPC.
    pub async fn rename_file(
        &self,
        src: &str,
        new_name: &str,
    ) -> Result<FileOperationResult, GrpcWebError> {
        let (parent, _) = split_file_path(src)?;
        validate_leaf(new_name)?;
        self.require_absent(&child_path(parent, new_name)).await?;
        self.authenticated_unary(
            "RenameFile",
            &RenameFileRequest {
                the_file_path: src.into(),
                new_name: new_name.into(),
            },
        )
        .await
    }

    pub async fn delete_file(&self, path: &str) -> Result<FileOperationResult, GrpcWebError> {
        split_file_path(path)?;
        self.authenticated_unary("DeleteFile", &FileRequest { path: path.into() })
            .await
    }

    /// Supply a pre-write stat and the full expected destination path. A
    /// matching pathname alone cannot identify the file after response loss.
    pub async fn reconcile_uncertain_move(
        &self,
        before: &CloudDriveFile,
        dst: &str,
    ) -> Result<Reconciliation, GrpcWebError> {
        let src = &before.full_path_name;
        split_file_path(src)?;
        split_file_path(dst)?;
        let source = self.stat_cloud_file(src).await?;
        let destination = self.stat_cloud_file(dst).await?;
        // IDs are scoped to a drive. Reused IDs on different backends do
        // not establish that the requested operation succeeded.
        if src == dst || drive_key(src) != drive_key(dst) {
            return Ok(Reconciliation::Ambiguous);
        }
        let same_file = |file: &CloudDriveFile| {
            !before.id.is_empty()
                && file.id == before.id
                && file.cloud_api == before.cloud_api
                && file.size == before.size
                && file.is_directory == before.is_directory
                && file.write_time_unix_secs == before.write_time_unix_secs
        };
        Ok(match (source, destination) {
            (None, Some(file)) if same_file(&file) => Reconciliation::Applied,
            (Some(file), None) if same_file(&file) => Reconciliation::NotApplied,
            _ => Reconciliation::Ambiguous,
        })
    }

    /// Like move reconciliation, takes a full destination path.
    pub async fn reconcile_uncertain_rename(
        &self,
        before: &CloudDriveFile,
        dst: &str,
    ) -> Result<Reconciliation, GrpcWebError> {
        self.reconcile_uncertain_move(before, dst).await
    }

    /// Incrementally stream `GetSubFiles`, invoking `on_file` for each child
    /// without buffering the entire directory listing in memory.
    pub async fn stream_sub_files<F>(
        &self,
        path: &str,
        force_refresh: bool,
        mut on_file: F,
    ) -> Result<(), GrpcWebError>
    where
        F: FnMut(CloudDriveFile) -> Result<(), GrpcWebError>,
    {
        let req = ListSubFileRequest {
            path: path.to_string(),
            force_refresh,
        };
        let token = self.resolve_bearer_token(None).await?;
        match self.stream_sub_files_once(&req, &token, &mut on_file).await {
            Ok(()) => Ok(()),
            Err(err) => {
                let refreshed = self.refresh_token_for_retry(err, &token).await?;
                self.stream_sub_files_once(&req, &refreshed, &mut on_file)
                    .await
            }
        }
    }

    async fn stream_sub_files_once<F>(
        &self,
        req: &ListSubFileRequest,
        token: &str,
        on_file: &mut F,
    ) -> Result<(), GrpcWebError>
    where
        F: FnMut(CloudDriveFile) -> Result<(), GrpcWebError>,
    {
        self.channel
            .server_stream_for_each(
                CLOUDDRIVE_SERVICE,
                "GetSubFiles",
                req,
                Some(token),
                crate::grpc_web::MAX_FINITE_STREAM_BYTES,
                |reply: SubFilesReply| {
                    for file in reply.sub_files {
                        on_file(file)?;
                    }
                    Ok(())
                },
            )
            .await
    }

    pub async fn open_push_stream(
        &self,
    ) -> Result<(GrpcWebStream<CloudDrivePushMessage>, String), GrpcWebError> {
        let mut budget = MAX_JWT_REFRESHES_PER_CALL;
        self.open_push_stream_with_budget(&mut budget).await
    }

    pub(crate) async fn open_push_stream_with_budget(
        &self,
        jwt_refreshes_remaining: &mut u8,
    ) -> Result<(GrpcWebStream<CloudDrivePushMessage>, String), GrpcWebError> {
        self.with_auth_retry_budget(jwt_refreshes_remaining, |token| async move {
            let stream = self
                .channel
                .open_stream(
                    CLOUDDRIVE_SERVICE,
                    "PushMessage",
                    &EmptyRequest,
                    Some(&token),
                )
                .await?;
            Ok((stream, token))
        })
        .await
    }

    pub async fn prefetch_file_ranges(
        &self,
        request: &PrefetchFileRangesRequest,
    ) -> Result<PrefetchFileRangesReply, GrpcWebError> {
        self.authenticated_unary("PrefetchFileRanges", request)
            .await
    }

    pub async fn cancel_file_prefetch(&self, path: &str) -> Result<(), GrpcWebError> {
        let req = CancelFilePrefetchRequest {
            path: path.to_string(),
        };
        let _: EmptyReply = self.authenticated_unary("CancelFilePrefetch", &req).await?;
        Ok(())
    }

    pub async fn close_file_reader(&self, path: &str) -> Result<(), GrpcWebError> {
        let req = FileRequest {
            path: path.to_string(),
        };
        let _: EmptyReply = self.authenticated_unary("CloseFileReader", &req).await?;
        Ok(())
    }

    pub async fn get_info(&self, plugin_version: &str, server_kind: &str) -> CloudDriveInfoDto {
        let mut info = CloudDriveInfoDto {
            plugin_version: plugin_version.to_string(),
            server_kind: server_kind.to_string(),
            cloud_drive_url: self.config.redacted_url(),
            ..Default::default()
        };

        match self.get_system_info().await {
            Ok(sys) => {
                info.connected = true;
                info.account_name = sys.user_name;
            }
            Err(err) => {
                info.error = Some(err.to_string());
                return info;
            }
        }

        match self.get_mount_points_fresh().await {
            Ok(mounts) => {
                info.authenticated = true;
                info.cloud_drive_version = format!("{} mount(s)", mounts.len());
            }
            Err(err) => {
                info.error = Some(err.to_string());
            }
        }

        info
    }

    /// Cached non-admin capability summary: never forces a live fresh mount RPC
    /// and never returns admin-only internal URLs or account names.
    pub async fn get_info_cached(
        &self,
        plugin_version: &str,
        server_kind: &str,
    ) -> CloudDriveInfoDto {
        let mut info = CloudDriveInfoDto {
            plugin_version: plugin_version.to_string(),
            server_kind: server_kind.to_string(),
            ..Default::default()
        };

        match self.get_mount_points_cached().await {
            Ok(mounts) => {
                info.connected = true;
                info.authenticated = true;
                info.cloud_drive_version = format!("{} mount(s)", mounts.len());
            }
            Err(_) => {
                info.error = Some("CloudDrive2 service is unavailable.".into());
            }
        }

        info
    }

    pub(crate) fn map_mounts(&self, mounts: Vec<MountPoint>) -> Vec<PathMapping> {
        mounts
            .into_iter()
            .filter(|m| !m.mount_path.is_empty() && !m.source_dir.is_empty())
            .filter_map(|m| {
                let server_prefix = apply_prefix_overrides(&m.mount_path, &self.overrides)?;
                Some(PathMapping {
                    server_prefix,
                    cloud_path: m.source_dir,
                    is_mounted: m.is_mounted,
                    local_mount: m.local_mount,
                    read_only: m.read_only,
                })
            })
            .collect()
    }

    async fn read_mounts(&self, mode: MountReadMode) -> Result<Vec<MountPoint>, GrpcWebError> {
        match mode {
            MountReadMode::Fresh => self.get_mount_points_fresh().await,
            MountReadMode::Cached => self.get_mount_points_cached().await,
        }
    }

    pub async fn get_path_mappings(&self) -> PathMappingsDto {
        self.path_mappings(MountReadMode::Fresh).await
    }

    pub async fn get_path_mappings_cached(&self) -> PathMappingsDto {
        self.path_mappings(MountReadMode::Cached).await
    }

    pub(crate) async fn path_mappings(&self, mode: MountReadMode) -> PathMappingsDto {
        match self.read_mounts(mode).await {
            Ok(mounts) => PathMappingsDto {
                mappings: self.map_mounts(mounts),
                error: None,
            },
            Err(err) => {
                let fallback = self.last_known_good_mounts().await.unwrap_or_default();
                PathMappingsDto {
                    mappings: self.map_mounts(fallback),
                    error: Some(err.to_string()),
                }
            }
        }
    }

    pub async fn get_cloud_accounts(&self) -> CloudAccountsDto {
        self.cloud_accounts(MountReadMode::Fresh).await
    }

    pub async fn get_cloud_accounts_cached(&self) -> CloudAccountsDto {
        self.cloud_accounts(MountReadMode::Cached).await
    }

    pub(crate) async fn cloud_accounts(&self, mode: MountReadMode) -> CloudAccountsDto {
        let mounts = match self.read_mounts(mode).await {
            Ok(mounts) => mounts,
            Err(err) => {
                return CloudAccountsDto {
                    clouds: Vec::new(),
                    error: Some(err.to_string()),
                };
            }
        };
        self.collect_cloud_accounts(mounts).await
    }

    async fn collect_cloud_accounts(&self, mounts: Vec<MountPoint>) -> CloudAccountsDto {
        let mut clouds = Vec::new();
        for mount in mounts {
            if !mount.is_mounted || mount.mount_path.is_empty() || mount.source_dir.is_empty() {
                continue;
            }
            let Some(server_prefix) = apply_prefix_overrides(&mount.mount_path, &self.overrides)
            else {
                continue;
            };
            let Some(source) = PathFormat::canonical(&mount.source_dir) else {
                continue;
            };

            if source != "/" {
                match self.find_file_by_path(&source).await {
                    Ok(file) => {
                        if let Some(api) = file.cloud_api
                            && !api.user_name.is_empty()
                        {
                            clouds.push(CloudAccountDto {
                                server_path: server_prefix,
                                cloud_path: source,
                                api_name: api.name,
                                user_name: api.user_name,
                                nick_name: api.nick_name,
                            });
                        }
                    }
                    Err(err) => {
                        return CloudAccountsDto {
                            clouds,
                            error: Some(err.to_string()),
                        };
                    }
                }
                continue;
            }

            if let Err(err) = self
                .stream_sub_files(&source, false, |child| {
                    if !child.is_directory {
                        return Ok(());
                    }
                    let Some(api) = child.cloud_api else {
                        return Ok(());
                    };
                    if api.user_name.is_empty() {
                        return Ok(());
                    }
                    let Some(raw_child_mounted) =
                        join_canonical(&mount.mount_path, &format!("/{}", child.name))
                    else {
                        return Ok(());
                    };
                    let Some(child_server_path) =
                        apply_prefix_overrides(&raw_child_mounted, &self.overrides)
                    else {
                        return Ok(());
                    };
                    let child_cloud_path = if child.full_path_name.is_empty() {
                        format!("/{}", child.name)
                    } else {
                        child.full_path_name
                    };
                    clouds.push(CloudAccountDto {
                        server_path: child_server_path,
                        cloud_path: child_cloud_path,
                        api_name: api.name,
                        user_name: api.user_name,
                        nick_name: api.nick_name,
                    });
                    Ok(())
                })
                .await
            {
                return CloudAccountsDto {
                    clouds,
                    error: Some(err.to_string()),
                };
            }
        }

        CloudAccountsDto {
            clouds,
            error: None,
        }
    }

    pub async fn resolve_path(&self, server_path: &str) -> ResolveResultDto {
        match self.resolve_file(server_path).await {
            Ok((cloud_path, size)) => ResolveResultDto {
                found: true,
                cloud_path: Some(cloud_path),
                size,
                error: None,
            },
            Err(err) => ResolveResultDto::failed(err.to_string()),
        }
    }

    pub(crate) async fn resolve_file(
        &self,
        server_path: &str,
    ) -> Result<(String, i64), GrpcWebError> {
        let mounts = self.get_mount_points_cached().await?;
        let path = PathResolver::server_path_to_cloud_path(server_path, &mounts, &self.overrides)
            .ok_or_else(|| {
            GrpcWebError::InvalidMapping("No CloudDrive mount covers this path.".into())
        })?;
        let file = self.find_file_by_path(&path).await?;
        Ok((path, file.size))
    }

    pub async fn notify_folder_changed(&self, path: &str) -> NotifyFolderResultDto {
        let mounts = match self.get_mount_points_cached().await {
            Ok(mounts) => mounts,
            Err(err) => return NotifyFolderResultDto::failed(err.to_string()),
        };

        // Shared longest-prefix resolution; if the caller passed a CloudDrive
        // virtual path directly, fall back to its canonical form (fail closed
        // on empty or dot-segment traversal paths).
        let Some(cloud_path) =
            PathResolver::server_path_to_cloud_path(path, &mounts, &self.overrides)
                .or_else(|| PathFormat::canonical(path))
        else {
            return NotifyFolderResultDto::failed("Invalid path.");
        };

        self.refresh_cloud_folder(cloud_path).await
    }

    /// Scoped folder refresh for non-admin callers: requires an active mounted
    /// CloudDrive server path mapping and never accepts raw unmounted virtual
    /// paths.
    pub async fn notify_mounted_folder_changed(&self, path: &str) -> NotifyFolderResultDto {
        let mounts = match self.get_mount_points_cached().await {
            Ok(mounts) => mounts,
            Err(err) => return NotifyFolderResultDto::failed(err.to_string()),
        };

        let Some(cloud_path) =
            PathResolver::server_path_to_cloud_path(path, &mounts, &self.overrides)
        else {
            return NotifyFolderResultDto::failed("No CloudDrive mount covers this path.");
        };

        self.refresh_cloud_folder(cloud_path).await
    }

    // A scanner path is always local. Never reinterpret an unmatched path
    // as a virtual CloudDrive path or fetch a mount list for a local failure.
    pub(crate) async fn refresh_mounted_folder(&self, path: &str) -> Option<NotifyFolderResultDto> {
        let mounts = self.last_known_good_mounts().await?;
        let cloud_path = PathResolver::server_path_to_cloud_path(path, &mounts, &self.overrides)?;
        Some(self.refresh_cloud_folder(cloud_path).await)
    }

    async fn refresh_cloud_folder(&self, cloud_path: String) -> NotifyFolderResultDto {
        // Drain GetSubFiles incrementally without buffering child objects in memory.
        match self.stream_sub_files(&cloud_path, true, |_| Ok(())).await {
            Ok(()) => NotifyFolderResultDto {
                refreshed: true,
                cloud_path: Some(cloud_path),
                error: None,
            },
            Err(err) => NotifyFolderResultDto::failed(err.to_string()),
        }
    }
}

fn validate_cloud_path(path: &str) -> Result<(), GrpcWebError> {
    if !path.starts_with('/')
        || path.starts_with("//")
        || path.contains('\0')
        || PathFormat::canonical(path).as_deref() != Some(path)
    {
        return Err(GrpcWebError::InvalidMapping(
            "Expected an absolute canonical CloudDrive2 path".into(),
        ));
    }
    Ok(())
}

fn validate_leaf(name: &str) -> Result<(), GrpcWebError> {
    if matches!(name, "" | "." | "..") || name.contains(['/', '\\', '\0']) {
        return Err(GrpcWebError::InvalidMapping(
            "Invalid CloudDrive2 file name".into(),
        ));
    }
    Ok(())
}

fn split_file_path(path: &str) -> Result<(&str, &str), GrpcWebError> {
    validate_cloud_path(path)?;
    let (parent, name) = path
        .rsplit_once('/')
        .ok_or_else(|| GrpcWebError::InvalidMapping("Missing CloudDrive2 parent".into()))?;
    validate_leaf(name)?;
    Ok((if parent.is_empty() { "/" } else { parent }, name))
}

fn child_path(parent: &str, name: &str) -> String {
    format!("{}/{name}", parent.trim_end_matches('/'))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::test_mock::{MockCloudFile, MockServer, MockState, RecordedWrite};

    async fn file_client(state: &Arc<MockState>) -> (MockServer, CloudDriveClient) {
        let server = MockServer::start(state.clone()).await;
        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            ..Default::default()
        })
        .unwrap();
        (server, client)
    }

    async fn password_client(
        state: &Arc<MockState>,
    ) -> Result<(MockServer, CloudDriveClient), GrpcWebError> {
        let server = MockServer::start(state.clone()).await;
        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            username: "alice".into(),
            password: "secret".into(),
            ..Default::default()
        })?;
        Ok((server, client))
    }

    #[tokio::test]
    async fn stat_and_listing_retry_transients_only_and_discard_partial_streams() {
        let state = MockState::new();
        let (_server, client) = file_client(&state).await;
        let file = MockState::file("/drive/in/a");
        state.remote_files.lock().unwrap().push(file.clone());
        state.find_failures.lock().unwrap().extend([14, 4]);
        assert_eq!(
            client.stat_cloud_file("/drive/in/a").await.unwrap(),
            Some(file.clone())
        );
        assert_eq!(state.find_file_calls.load(Ordering::SeqCst), 3);
        assert_eq!(
            client.stat_cloud_file("/drive/in/missing").await.unwrap(),
            None
        );
        state.find_failures.lock().unwrap().extend([7, 14, 14, 14]);
        assert!(
            client
                .stat_cloud_file("/drive/in/a")
                .await
                .unwrap_err()
                .is_auth_failure()
        );
        assert_eq!(state.find_file_calls.load(Ordering::SeqCst), 5);
        assert!(
            client
                .stat_cloud_file("/drive/in/a")
                .await
                .unwrap_err()
                .is_transient()
        );
        assert_eq!(state.find_file_calls.load(Ordering::SeqCst), 8);
        state.truncated_listings.store(2, Ordering::SeqCst);
        assert_eq!(
            client.list_sub_files("/drive/in", true).await.unwrap(),
            [file]
        );
        assert_eq!(
            *state.force_refreshed_folders.lock().unwrap(),
            ["/drive/in"; 3]
        );
        state.truncated_listings.store(4, Ordering::SeqCst);
        assert!(
            client
                .list_sub_files("/drive/in", false)
                .await
                .unwrap_err()
                .is_transient()
        );
        assert_eq!(state.truncated_listings.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn abort_move_uses_documented_skip_and_rejects_existing_destinations() {
        let state = MockState::new();
        let (_server, client) = file_client(&state).await;
        state.remote_files.lock().unwrap().extend([
            MockState::file("/drive/in/a"),
            MockState::file("/drive/out/a"),
        ]);
        assert!(matches!(
            client
                .move_file("/drive/in/a", "/drive/out", MoveFileConflictPolicy::Abort)
                .await,
            Err(GrpcWebError::Grpc {
                status: GrpcStatus::AlreadyExists,
                ..
            })
        ));
        assert!(state.write_calls.lock().unwrap().is_empty());
        let moved = client
            .move_file("/drive/in/a", "/drive/new", Default::default())
            .await
            .unwrap();
        assert_eq!(moved.result_file_paths, ["/drive/new/a"]);
        assert!(matches!(
            state.write_calls.lock().unwrap().as_slice(),
            [RecordedWrite::Move(MoveFileRequest {
                conflict_policy: WireMoveFileConflictPolicy::Skip,
                ..
            })]
        ));
    }

    #[tokio::test]
    async fn abort_rejects_a_skipped_move_when_destination_appears_after_preflight() {
        let state = MockState::new();
        let (_server, client) = file_client(&state).await;
        let before = MockState::file("/drive/in/a");
        let competitor = MockState::file("/drive/out/a");
        state.remote_files.lock().unwrap().push(before.clone());
        state.write_pause.arm();
        let (result, ()) = tokio::join!(
            client.move_file("/drive/in/a", "/drive/out", MoveFileConflictPolicy::Abort),
            async {
                state.write_pause.wait_for_call().await;
                state.remote_files.lock().unwrap().push(competitor.clone());
                state.write_pause.resume();
            },
        );
        assert!(matches!(
            result,
            Err(GrpcWebError::Grpc {
                status: GrpcStatus::FailedPrecondition,
                ..
            })
        ));
        assert_eq!(
            client
                .reconcile_uncertain_move(&before, "/drive/out/a")
                .await
                .unwrap(),
            Reconciliation::Ambiguous
        );
        assert_eq!(*state.remote_files.lock().unwrap(), [before, competitor]);
        assert_eq!(state.write_calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn missing_or_foreign_identity_cannot_confirm_relocation() {
        let state = MockState::new();
        let (_server, client) = file_client(&state).await;
        let mut before = MockState::file("/drive/in/a");
        for (dst, id) in [("/other/out/a", "same-id"), ("/drive/out/a", "")] {
            before.id = id.into();
            *state.remote_files.lock().unwrap() = vec![CloudDriveFile {
                id: id.into(),
                ..MockState::file(dst)
            }];
            assert_eq!(
                client.reconcile_uncertain_move(&before, dst).await.unwrap(),
                Reconciliation::Ambiguous
            );
        }
    }

    #[tokio::test]
    async fn contradictory_backend_identity_blocks_both_reconciliation_outcomes()
    -> Result<(), GrpcWebError> {
        use crate::proto::CloudApi;

        let state = MockState::new();
        let (_server, client) = file_client(&state).await;
        let api = CloudApi {
            name: "provider".into(),
            user_name: "account".into(),
            nick_name: "label".into(),
        };
        let before = CloudDriveFile {
            cloud_api: Some(api.clone()),
            ..MockState::file("/drive/in/a")
        };
        let dst = "/drive/out/a";
        for other in [
            Some(CloudApi {
                name: "other".into(),
                ..api.clone()
            }),
            Some(CloudApi {
                user_name: "other".into(),
                ..api.clone()
            }),
            Some(CloudApi {
                nick_name: "other".into(),
                ..api.clone()
            }),
            None,
        ] {
            for path in [&before.full_path_name, dst] {
                *state.remote_files.lock().unwrap() = vec![CloudDriveFile {
                    full_path_name: path.into(),
                    cloud_api: other.clone(),
                    ..before.clone()
                }];
                assert_eq!(
                    client.reconcile_uncertain_move(&before, dst).await?,
                    Reconciliation::Ambiguous
                );
            }
        }
        *state.remote_files.lock().unwrap() = vec![CloudDriveFile {
            full_path_name: dst.into(),
            ..before.clone()
        }];
        assert_eq!(
            client.reconcile_uncertain_move(&before, dst).await?,
            Reconciliation::Applied
        );
        let unknown = CloudDriveFile {
            cloud_api: None,
            ..before
        };
        assert_eq!(
            client.reconcile_uncertain_move(&unknown, dst).await?,
            Reconciliation::Ambiguous
        );
        Ok(())
    }

    #[tokio::test]
    async fn delete_does_not_refresh_or_replay_after_payload_and_unauthenticated_trailer()
    -> Result<(), GrpcWebError> {
        let state = MockState::new();
        let (_server, client) = password_client(&state).await?;
        let path = "/drive/a";
        state
            .remote_files
            .lock()
            .unwrap()
            .push(MockState::file(path));
        state.write_trailer_status.store(16, Ordering::SeqCst);
        let result = client.delete_file(path).await;
        assert!(state.remote_files.lock().unwrap().is_empty());
        assert_eq!(state.write_calls.lock().unwrap().len(), 1);
        assert_eq!(state.get_token_calls.load(Ordering::SeqCst), 1);
        assert!(matches!(
            result,
            Err(GrpcWebError::Grpc {
                status: GrpcStatus::Unauthenticated,
                saw_data_frame: true,
                ..
            })
        ));
        Ok(())
    }

    #[tokio::test]
    async fn delete_refreshes_expired_password_token_on_empty_rejection() -> Result<(), GrpcWebError>
    {
        let state = MockState::new();
        let (_server, client) = password_client(&state).await?;
        client.resolve_bearer_token(None).await?;
        state.valid_tokens.lock().unwrap().clear();
        let path = "/drive/a";
        state
            .remote_files
            .lock()
            .unwrap()
            .push(MockState::file(path));
        assert!(client.delete_file(path).await?.success);
        assert_eq!(state.get_token_calls.load(Ordering::SeqCst), 2);
        assert_eq!(state.write_calls.lock().unwrap().len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn stat_payload_with_not_found_trailer_cannot_authorize_a_write() {
        let state = MockState::new();
        let (_server, client) = file_client(&state).await;
        state
            .remote_files
            .lock()
            .unwrap()
            .extend([MockState::file("/drive/a"), MockState::file("/drive/b")]);
        state.stat_trailer_status.store(5, Ordering::SeqCst);
        assert!(matches!(
            client.rename_file("/drive/a", "b").await,
            Err(GrpcWebError::Grpc {
                status: GrpcStatus::NotFound,
                saw_data_frame: true,
                ..
            })
        ));
        assert!(state.write_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn write_failures_do_not_replay_after_the_server_committed() {
        let state = MockState::new();
        let (_server, client) = file_client(&state).await;
        let before = MockState::file("/drive/in/a");
        state.remote_files.lock().unwrap().push(before.clone());
        state.truncate_write_reply.store(true, Ordering::SeqCst);
        assert!(
            client
                .create_folder("/drive", "out")
                .await
                .unwrap_err()
                .is_transient()
        );
        assert!(
            client
                .move_file("/drive/in/a", "/drive/out", MoveFileConflictPolicy::Abort)
                .await
                .unwrap_err()
                .is_transient()
        );
        assert_eq!(
            client
                .reconcile_uncertain_move(&before, "/drive/out/a")
                .await
                .unwrap(),
            Reconciliation::Applied
        );
        let moved = client
            .stat_cloud_file("/drive/out/a")
            .await
            .unwrap()
            .unwrap();
        assert!(
            client
                .rename_file("/drive/out/a", "b")
                .await
                .unwrap_err()
                .is_transient()
        );
        assert_eq!(
            client
                .reconcile_uncertain_rename(&moved, "/drive/out/b")
                .await
                .unwrap(),
            Reconciliation::Applied
        );
        assert!(
            client
                .delete_file("/drive/out/b")
                .await
                .unwrap_err()
                .is_transient()
        );
        assert!(
            client
                .stat_cloud_file("/drive/out/b")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(state.write_calls.lock().unwrap().len(), 4);
    }

    #[tokio::test]
    async fn reconciliation_checks_both_paths_and_stable_identity_without_writing() {
        use Reconciliation::*;
        let state = MockState::new();
        let (_server, client) = file_client(&state).await;
        let before = MockState::file("/drive/in/a");
        for (rename, dst) in [(false, "/drive/out/a"), (true, "/drive/in/b")] {
            let mut moved = MockState::file(dst);
            moved.id.clone_from(&before.id);
            for (files, expected) in [
                (vec![moved.clone()], Applied),
                (vec![before.clone()], NotApplied),
                (vec![before.clone(), moved.clone()], Ambiguous),
                (vec![], Ambiguous),
                (vec![MockState::file(dst)], Ambiguous),
                (
                    vec![CloudDriveFile {
                        size: before.size + 1,
                        ..moved.clone()
                    }],
                    Ambiguous,
                ),
            ] {
                *state.remote_files.lock().unwrap() = files;
                state.stat_paths.lock().unwrap().clear();
                let result = if rename {
                    client.reconcile_uncertain_rename(&before, dst).await
                } else {
                    client.reconcile_uncertain_move(&before, dst).await
                };
                assert_eq!(result.unwrap(), expected);
                assert_eq!(*state.stat_paths.lock().unwrap(), ["/drive/in/a", dst]);
            }
        }
        state.find_failures.lock().unwrap().extend([5, 7]);
        assert!(
            client
                .reconcile_uncertain_move(&before, "/drive/out/a")
                .await
                .unwrap_err()
                .is_auth_failure()
        );
        assert!(state.write_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn invalid_names_and_failed_preconditions_send_no_writes() {
        let state = MockState::new();
        let (_server, client) = file_client(&state).await;
        for bad in ["", ".", "..", "a/b", "a\\b", "a\0b"] {
            assert!(client.create_folder("/drive", bad).await.is_err());
            assert!(client.rename_file("/drive/a", bad).await.is_err());
        }
        for bad in ["/", "relative", "/drive/../a", "/drive//a"] {
            assert!(client.delete_file(bad).await.is_err());
        }
        state.find_failures.lock().unwrap().push_back(7);
        assert!(
            client
                .move_file("/drive/in/a", "/drive/out", Default::default())
                .await
                .unwrap_err()
                .is_auth_failure()
        );
        assert!(state.write_calls.lock().unwrap().is_empty());
    }

    fn test_mount(mount_path: &str, source_dir: &str) -> MountPoint {
        MountPoint {
            mount_path: mount_path.into(),
            source_dir: source_dir.into(),
            local_mount: true,
            read_only: false,
            is_mounted: true,
        }
    }

    #[tokio::test]
    async fn playback_guard_bounds_the_wait_for_an_existing_mount_refresh() {
        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: "http://127.0.0.1:1".into(),
            ..Default::default()
        })
        .unwrap();
        let _refresh = client.mount_refresh_lock.lock().await;
        let managed = tokio::time::timeout(
            Duration::from_secs(2),
            client.manages_path("/unknown/movie.mkv"),
        )
        .await
        .expect("a concurrent refresh must not stall playback");
        assert!(managed);
    }

    #[tokio::test]
    async fn playback_guard_distinguishes_empty_and_stale_mounts() {
        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: "http://localhost:1234".into(),
            path_prefix_overrides: "/CloudNAS=>/media".into(),
            ..Default::default()
        })
        .unwrap();
        assert!(client.isolate_probe("/unknown/a").await);
        assert!(client.isolate_probe("/media/a").await);
        assert!(client.manages_path("/media/a").await);
        {
            let mut cache = client.mount_cache.write().await;
            cache.last_good = Some(vec![]);
            cache.fresh_until = Some(Instant::now() + DEFAULT_MOUNT_CACHE_TTL);
        }
        assert!(!client.isolate_probe("/local/a").await);
        assert!(!client.manages_path("/local/a").await);
        *client.mount_cache.write().await = MountCacheState {
            last_good: Some(vec![MountPoint {
                mount_path: "/mnt/cd2".into(),
                source_dir: "/".into(),
                is_mounted: true,
                ..Default::default()
            }]),
            fresh_until: None,
            last_failure: Some((
                SharedFailure {
                    status: GrpcStatus::Unavailable,
                    message: "offline".into(),
                    saw_data_frame: false,
                },
                Instant::now(),
            )),
        };
        assert!(client.isolate_probe("/mnt/cd2/a").await);
        assert!(client.manages_path("/mnt/cd2/a").await);
        assert!(!client.isolate_probe("/local/a").await);
        assert!(!client.manages_path("/local/a").await);
    }

    #[tokio::test]
    async fn api_token_auth_caches_mounts_and_invalidates_on_request() {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![test_mount("/CloudNAS", "/")];
        let server = MockServer::start(state.clone()).await;

        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            ..Default::default()
        })
        .unwrap();

        let m1 = client.get_mount_points_cached().await.unwrap();
        let m2 = client.get_mount_points_cached().await.unwrap();
        assert_eq!(m1.len(), 1);
        assert_eq!(m2.len(), 1);
        assert_eq!(state.get_mount_points_calls.load(Ordering::SeqCst), 1);

        client.invalidate_mount_cache().await;
        let _ = client.get_mount_points_cached().await.unwrap();
        assert_eq!(state.get_mount_points_calls.load(Ordering::SeqCst), 2);

        state.push_fail_auth_count.store(1, Ordering::SeqCst);
        assert!(client.open_push_stream().await.is_err());
        assert_eq!(state.push_stream_calls.load(Ordering::SeqCst), 1);
        assert_eq!(state.get_token_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn mappings_and_accounts_share_cached_mounts_and_force_fresh_reads()
    -> Result<(), GrpcWebError> {
        let state = MockState::new();
        let server = MockServer::start(state.clone()).await;
        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            ..Default::default()
        })?;
        assert!(client.get_path_mappings_cached().await.error.is_none());
        assert!(client.get_cloud_accounts_cached().await.error.is_none());
        assert_eq!(state.get_mount_points_calls.load(Ordering::SeqCst), 1);
        assert!(client.get_path_mappings().await.error.is_none());
        assert!(client.get_cloud_accounts().await.error.is_none());
        assert_eq!(state.get_mount_points_calls.load(Ordering::SeqCst), 3);
        Ok(())
    }

    #[tokio::test]
    async fn failed_token_refresh_is_shared_and_does_not_lock_credentials()
    -> Result<(), GrpcWebError> {
        let state = MockState::new();
        let server = MockServer::start(state.clone()).await;
        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            username: "alice".into(),
            password: "incorrect".into(),
            ..Default::default()
        })?;
        let (first, second, ()) = tokio::join!(
            biased;
            client.resolve_bearer_token(None),
            client.resolve_bearer_token(None),
            async {
                assert!(
                    client
                        .jwt_cache
                        .try_lock()
                        .is_ok_and(|state| state.refresh.is_some())
                );
                client.invalidate_jwt_if_matches("previous").await;
            },
        );
        assert!(first.is_err_and(|err| err.is_auth_failure()));
        assert!(second.is_err_and(|err| err.is_auth_failure()));
        assert_eq!(state.get_token_calls.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn password_jwt_auto_remints_on_unauthenticated_including_push_stream() {
        let state = MockState::new();
        state.valid_tokens.lock().unwrap().clear();
        *state.minted_tokens.lock().unwrap() = vec!["jwt-1".into(), "jwt-2".into()];
        *state.mounts.lock().unwrap() = vec![test_mount("/CloudNAS", "/")];
        let server = MockServer::start(state.clone()).await;

        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            username: "alice".into(),
            password: "secret".into(),
            ..Default::default()
        })
        .unwrap();

        // First call mints jwt-1.
        let mounts = client.get_mount_points_cached().await.unwrap();
        assert_eq!(mounts.len(), 1);
        assert_eq!(state.get_token_calls.load(Ordering::SeqCst), 1);

        // Revoke jwt-1 on server side -> open_push_stream must re-mint jwt-2 and succeed!
        state.valid_tokens.lock().unwrap().clear();
        let (_stream, used_token) = client.open_push_stream().await.unwrap();
        assert_eq!(used_token, "jwt-2");
        assert_eq!(state.get_token_calls.load(Ordering::SeqCst), 2);

        let denied = GrpcWebError::Grpc {
            status: GrpcStatus::PermissionDenied,
            message: "Permission denied".into(),
            saw_data_frame: false,
        };
        assert!(matches!(
            client.refresh_token_for_retry(denied, &used_token).await,
            Err(GrpcWebError::Grpc {
                status: GrpcStatus::PermissionDenied,
                ..
            })
        ));

        state.valid_tokens.lock().unwrap().clear();
        client
            .stream_sub_files("/", false, |_| Ok(()))
            .await
            .unwrap();
        assert_eq!(state.get_token_calls.load(Ordering::SeqCst), 3);

        state.push_fail_auth_count.store(2, Ordering::SeqCst);
        assert!(client.open_push_stream().await.is_err());
        assert_eq!(state.push_stream_calls.load(Ordering::SeqCst), 4);
        assert_eq!(state.get_token_calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn notify_folder_changed_uses_longest_matching_mount() {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![
            test_mount("/CloudNAS", "/"),
            test_mount("/CloudNAS/115", "/115open/Media"),
        ];
        let server = MockServer::start(state.clone()).await;

        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            path_prefix_overrides: "/CloudNAS=>/media".into(),
            ..Default::default()
        })
        .unwrap();

        assert!(
            client
                .refresh_mounted_folder("/media/115/Movies")
                .await
                .is_none()
        );
        client.get_mount_points_cached().await.unwrap();
        assert!(
            client
                .refresh_mounted_folder("/local/Movies")
                .await
                .is_none()
        );
        let res = client
            .refresh_mounted_folder("/media/115/Movies")
            .await
            .unwrap();
        assert!(res.refreshed, "expected refresh success: {res:?}");
        assert_eq!(res.cloud_path.as_deref(), Some("/115open/Media/Movies"));
        assert_eq!(
            state.force_refreshed_folders.lock().unwrap().as_slice(),
            &["/115open/Media/Movies".to_string()]
        );
    }

    #[tokio::test]
    async fn get_info_and_get_cloud_accounts_handle_root_and_nested_mounts() {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![
            test_mount("/CloudNAS", "/"),
            test_mount("/mnt/ali", "/AliDrive/Movies"),
        ];
        state.files.lock().unwrap().push(MockCloudFile {
            name: "Movies".into(),
            full_path: "/AliDrive/Movies".into(),
            size: 0,
            is_dir: true,
            cloud_api: Some(("alidrive".into(), "u-ali".into(), "MyAli".into())),
        });
        state.subfiles.lock().unwrap().insert(
            "/".into(),
            vec![MockCloudFile {
                name: "115(10001)".into(),
                full_path: "/115(10001)".into(),
                size: 0,
                is_dir: true,
                cloud_api: Some(("115open".into(), "10001".into(), "My115".into())),
            }],
        );
        let server = MockServer::start(state.clone()).await;

        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            ..Default::default()
        })
        .unwrap();

        let info = client.get_info("0.1.0", "Emby").await;
        assert!(info.connected);
        assert!(info.authenticated);
        assert_eq!(info.account_name, "cd2-user");
        assert_eq!(info.cloud_drive_version, "2 mount(s)");
        assert!(info.error.is_none());

        let clouds = client.get_cloud_accounts().await;
        assert!(clouds.error.is_none());
        assert_eq!(clouds.clouds.len(), 2);
        assert_eq!(clouds.clouds[0].server_path, "/CloudNAS/115(10001)");
        assert_eq!(clouds.clouds[0].user_name, "10001");
        assert_eq!(clouds.clouds[1].server_path, "/mnt/ali");
        assert_eq!(clouds.clouds[1].user_name, "u-ali");
    }

    #[tokio::test]
    async fn resolve_path_returns_size_or_unmounted_error() {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![test_mount("/CloudNAS", "/")];
        state.files.lock().unwrap().push(MockCloudFile {
            name: "movie.mkv".into(),
            full_path: "/115/Movies/movie.mkv".into(),
            size: 4_200_000_000,
            is_dir: false,
            cloud_api: None,
        });
        let server = MockServer::start(state.clone()).await;

        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            ..Default::default()
        })
        .unwrap();

        let ok = client.resolve_path("/CloudNAS/115/Movies/movie.mkv").await;
        assert!(ok.found);
        assert_eq!(ok.cloud_path.as_deref(), Some("/115/Movies/movie.mkv"));
        assert_eq!(ok.size, 4_200_000_000);
        assert!(ok.error.is_none());

        let unmounted = client.resolve_path("/local/other/movie.mkv").await;
        assert!(!unmounted.found);
        assert!(unmounted.error.is_some());
    }

    #[tokio::test]
    async fn mount_cache_coalesces_concurrent_misses_and_backs_off_failures() {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![test_mount("/CloudNAS", "/")];
        let server = MockServer::start(state.clone()).await;

        let client = std::sync::Arc::new(
            CloudDriveClient::new(CloudDriveConfig {
                cloud_drive_url: server.url.clone(),
                api_token: "valid-api-token".into(),
                ..Default::default()
            })
            .unwrap(),
        );

        let (r1, r2, r3) = tokio::join!(
            client.get_mount_points_cached(),
            client.get_mount_points_cached(),
            client.get_mount_points_cached(),
        );
        assert_eq!(r1.unwrap().len(), 1);
        assert_eq!(r2.unwrap().len(), 1);
        assert_eq!(r3.unwrap().len(), 1);
        assert_eq!(
            state.get_mount_points_calls.load(Ordering::SeqCst),
            1,
            "concurrent mount cache misses must coalesce into a single RPC"
        );

        // Failure backoff: after invalidation + upstream failure, immediate cached retries
        // must not hammer GetMountPoints on every push event.
        client.invalidate_mount_cache().await;
        state
            .get_mount_points_fail_count
            .store(10, Ordering::SeqCst);
        assert!(client.get_mount_points_cached().await.is_err());
        assert!(client.get_mount_points_cached().await.is_err());
        assert_eq!(
            state.get_mount_points_calls.load(Ordering::SeqCst),
            2,
            "consecutive mount lookup failures must back off instead of retrying every call"
        );
    }

    #[tokio::test]
    async fn invalidation_waits_for_refresh_and_rejected_credentials_clear_mounts() {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![test_mount("/CloudNAS", "/")];
        let server = MockServer::start(state.clone()).await;
        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            ..Default::default()
        })
        .unwrap();
        state.get_mount_points_pause.arm();
        let mut first = std::pin::pin!(client.get_mount_points());
        tokio::select! {
            _ = &mut first => panic!("mount request must still be in flight"),
            _ = state.get_mount_points_pause.wait_for_call() => {}
        }
        let mut invalidation = std::pin::pin!(client.invalidate_mount_cache());
        tokio::select! {
            biased;
            _ = &mut invalidation => panic!("must not invalidate ahead of the active refresh"),
            _ = std::future::ready(()) => {}
        }
        state.get_mount_points_pause.resume();
        first.await.unwrap();
        invalidation.await;
        assert!(client.last_known_good_mounts().await.is_none());
        client.get_mount_points().await.unwrap();
        state.valid_tokens.lock().unwrap().clear();
        assert!(
            client
                .get_mount_points_fresh()
                .await
                .unwrap_err()
                .is_auth_failure()
        );
        assert!(client.last_known_good_mounts().await.is_none());
        assert!(client.get_mount_points().await.is_err());
    }

    #[tokio::test]
    async fn transient_refresh_failure_preserves_last_known_good_mounts_with_cooldown() {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![test_mount("/CloudNAS", "/")];
        let server = MockServer::start(state.clone()).await;

        let mut client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            path_prefix_overrides: "/CloudNAS=>/media".into(),
            ..Default::default()
        })
        .unwrap();
        client.mount_cache_ttl = Duration::from_millis(20);
        let client = std::sync::Arc::new(client);

        let initial = client.get_mount_points().await.unwrap();
        assert_eq!(initial.len(), 1);
        assert_eq!(state.get_mount_points_calls.load(Ordering::SeqCst), 1);

        // Let TTL expire, then simulate a transient CloudDrive2 outage during concurrent refreshes.
        client.mount_cache.write().await.fresh_until = None;
        state
            .get_mount_points_fail_count
            .store(10, Ordering::SeqCst);

        let (r1, r2, r3) = tokio::join!(
            client.get_mount_points(),
            client.get_mount_points(),
            client.get_mount_points(),
        );
        assert_eq!(
            r1.unwrap()[0].mount_path,
            "/CloudNAS",
            "transient refresh error must not wipe last-known-good mounts"
        );
        assert_eq!(r2.unwrap().len(), 1);
        assert_eq!(r3.unwrap().len(), 1);
        assert_eq!(
            state.get_mount_points_calls.load(Ordering::SeqCst),
            2,
            "concurrent expired refreshes must coalesce into one RPC and enter failure cooldown"
        );

        // Follow-up cached lookup within cooldown returns last-known-good mounts with 0 extra RPCs.
        let during_cooldown = client.get_mount_points().await.unwrap();
        assert_eq!(during_cooldown.len(), 1);
        assert_eq!(state.get_mount_points_calls.load(Ordering::SeqCst), 2);

        // Even an explicit fresh diagnostic failure must report its error without wiping last_good.
        let mappings = client.get_path_mappings().await;
        assert!(mappings.error.is_some());
        assert_eq!(mappings.mappings.len(), 1);
        assert_eq!(mappings.mappings[0].server_prefix, "/media");
        assert_eq!(client.get_mount_points().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn notify_folder_changed_fails_when_response_lacks_grpc_status_trailer() {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![test_mount("/CloudNAS", "/")];
        state
            .get_sub_files_empty_no_trailer
            .store(true, Ordering::SeqCst);
        let server = MockServer::start(state.clone()).await;

        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            ..Default::default()
        })
        .unwrap();

        let res = client.notify_folder_changed("/CloudNAS/115/Movies").await;
        assert!(
            !res.refreshed && res.error.is_some(),
            "empty HTTP 200 without grpc-status trailer must NOT be reported as Refreshed=true: {res:?}"
        );
    }

    #[tokio::test]
    async fn get_cloud_accounts_handles_root_override_and_backslash_source_dir() {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![test_mount("/CloudNAS", r"\")];
        state.subfiles.lock().unwrap().insert(
            "/".into(),
            vec![MockCloudFile {
                name: "115(10001)".into(),
                full_path: "/115(10001)".into(),
                size: 0,
                is_dir: true,
                cloud_api: Some(("115".into(), "u10001".into(), "My115".into())),
            }],
        );
        let server = MockServer::start(state).await;

        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            path_prefix_overrides: "/CloudNAS=>/".into(),
            ..Default::default()
        })
        .unwrap();

        let accounts = client.get_cloud_accounts().await;
        assert!(accounts.error.is_none(), "unexpected error: {accounts:?}");
        assert_eq!(accounts.clouds.len(), 1);
        assert_eq!(
            accounts.clouds[0].server_path, "/115(10001)",
            "root override must not produce corrupted UNC double-slash path"
        );
    }

    #[tokio::test]
    async fn mark_mount_cache_stale_preserves_last_good_while_forcing_refresh_and_scoped_notify_rejects_raw_virtual_paths()
     {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![test_mount("/CloudNAS", "/")];
        let server = MockServer::start(state.clone()).await;

        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            path_prefix_overrides: "/CloudNAS=>/media".into(),
            ..Default::default()
        })
        .unwrap();

        assert_eq!(client.get_mount_points_cached().await.unwrap().len(), 1);
        assert_eq!(state.get_mount_points_calls.load(Ordering::SeqCst), 1);

        // Marking stale must NOT erase last_good so local non-CD2 paths remain
        // unclassified as CD2 during transient reconnects.
        client.mark_mount_cache_stale().await;
        assert!(client.last_known_good_mounts().await.is_some());
        assert!(!client.isolate_probe("/local/movie.mkv").await);
        assert!(client.isolate_probe("/media/115/movie.mkv").await);

        // Next cached read refreshes mounts from CD2.
        assert_eq!(client.get_mount_points_cached().await.unwrap().len(), 1);
        assert_eq!(state.get_mount_points_calls.load(Ordering::SeqCst), 2);

        // Scoped notify rejects raw unmounted virtual paths and dot-segment escapes.
        let raw_virtual = client.notify_mounted_folder_changed("/115/Private").await;
        assert!(!raw_virtual.refreshed && raw_virtual.error.is_some());
        let traversal = client.notify_mounted_folder_changed("/media/../etc").await;
        assert!(!traversal.refreshed && traversal.error.is_some());
        assert!(state.force_refreshed_folders.lock().unwrap().is_empty());

        // Valid mounted path refreshes cleanly.
        let mounted = client
            .notify_mounted_folder_changed("/media/115/Movies")
            .await;
        assert!(mounted.refreshed, "{mounted:?}");
        assert_eq!(mounted.cloud_path.as_deref(), Some("/115/Movies"));
    }

    #[tokio::test]
    async fn authorized_mount_roots_requires_active_mounted_mounts_not_bare_overrides() {
        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: "http://127.0.0.1:19798".into(),
            path_prefix_overrides: "/CloudNAS=>/media\n/CloudNAS/115=>/media/fast115\n/Other=>/etc"
                .into(),
            ..Default::default()
        })
        .unwrap();

        // Disconnected / no cached mounts: bare override strings MUST NOT be authorized!
        assert!(client.authorized_mount_roots().await.is_empty());

        // Unmounted mount MUST NOT authorize either its mount path or overrides.
        client
            .seed_mounts_for_test(vec![MountPoint {
                mount_path: "/CloudNAS".into(),
                source_dir: "/".into(),
                is_mounted: false,
                ..Default::default()
            }])
            .await;
        assert!(client.authorized_mount_roots().await.is_empty());

        // Active mounted mount authorizes its overridden root AND nested subdirectory
        // override, while keeping unmounted `/Other=>/etc` excluded!
        client
            .seed_mounts_for_test(vec![
                test_mount("/CloudNAS", "/"),
                MountPoint {
                    mount_path: "/Other".into(),
                    source_dir: "/other".into(),
                    is_mounted: false,
                    ..Default::default()
                },
            ])
            .await;
        let roots = client.authorized_mount_roots().await;
        assert_eq!(
            roots,
            vec!["/media".to_string(), "/media/fast115".to_string()]
        );
    }

    #[tokio::test]
    async fn authorized_mount_roots_populates_on_cold_start_caches_in_ttl_and_expires_unmounted() {
        let state = MockState::new();
        *state.mounts.lock().unwrap() = vec![test_mount("/CloudNAS", "/")];
        let server = MockServer::start(state.clone()).await;

        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: server.url.clone(),
            api_token: "valid-api-token".into(),
            path_prefix_overrides: "/CloudNAS=>/media".into(),
            enable_library_refresh: false,
            enable_playback_prefetch: false,
            ..Default::default()
        })
        .unwrap();

        // Cold start populates mounts in a single bounded RPC even with monitor & prefetch off.
        assert_eq!(
            client.authorized_mount_roots().await,
            vec!["/media".to_string()]
        );
        assert_eq!(state.get_mount_points_calls.load(Ordering::SeqCst), 1);

        // Hot path within TTL serves cached roots with 0 additional RPCs.
        assert_eq!(
            client.authorized_mount_roots().await,
            vec!["/media".to_string()]
        );
        assert_eq!(state.get_mount_points_calls.load(Ordering::SeqCst), 1);

        // Once freshness expires and the mount is unmounted upstream, stale roots expire cleanly.
        *state.mounts.lock().unwrap() = vec![MountPoint {
            mount_path: "/CloudNAS".into(),
            source_dir: "/".into(),
            is_mounted: false,
            ..Default::default()
        }];
        client.mark_mount_cache_stale().await;
        assert!(client.authorized_mount_roots().await.is_empty());
        assert_eq!(state.get_mount_points_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    #[ignore = "live local CloudDrive2 read-only wire probe; set CLOUDDRIVE_LIVE_URL"]
    async fn live_clouddrive2_readonly_system_info_and_auth_probe() {
        let url = std::env::var("CLOUDDRIVE_LIVE_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:19798".into());
        let client = CloudDriveClient::new(CloudDriveConfig {
            cloud_drive_url: url,
            api_token: "invalid-probe-token".into(),
            ..Default::default()
        })
        .unwrap();

        let sys = client
            .get_system_info()
            .await
            .expect("GetSystemInfo must decode real CloudDrive2 protobuf response");
        assert!(
            sys.system_ready,
            "expected local CloudDrive2 SystemReady=true, got {sys:?}"
        );

        let err = client
            .get_mount_points_fresh()
            .await
            .expect_err("invalid probe token must fail authentication cleanly");
        assert!(
            err.is_auth_failure(),
            "expected gRPC auth failure from real CloudDrive2, got {err:?}"
        );

        if let Ok(token) = std::env::var("CLOUDDRIVE_LIVE_TOKEN")
            && !token.trim().is_empty()
        {
            let auth_client = CloudDriveClient::new(CloudDriveConfig {
                cloud_drive_url: std::env::var("CLOUDDRIVE_LIVE_URL")
                    .unwrap_or_else(|_| "http://127.0.0.1:19798".into()),
                api_token: token,
                ..Default::default()
            })
            .unwrap();
            let info = auth_client.get_info("0.1.0", "Emby").await;
            assert!(info.connected && info.authenticated, "info={info:?}");
            let mappings = auth_client.get_path_mappings().await;
            assert!(mappings.error.is_none(), "mappings={mappings:?}");
            let clouds = auth_client.get_cloud_accounts().await;
            assert!(clouds.error.is_none(), "clouds={clouds:?}");
            let _stream = auth_client
                .open_push_stream()
                .await
                .expect("PushMessage stream must open cleanly with valid token");
            println!(
                "LIVE CD2 OK: account={}, version={}, mappings={:?}, clouds={:?}",
                info.account_name,
                info.cloud_drive_version,
                mappings.mappings,
                clouds
                    .clouds
                    .iter()
                    .map(|c| (&c.api_name, &c.server_path, &c.cloud_path))
                    .collect::<Vec<_>>()
            );
        }
    }
}
