//! CloudDrive administration and protocol projections.
use crate::{AppError, AppResult, authentication::AuthenticatedUser};
use emby_clouddrive::{
    CLOUDDRIVE_SETTING_KEY, ChangeMonitorStatusDto, CloudAccountsDto, CloudDriveConfig,
    CloudDriveInfoDto, CloudDriveService, DirectPlaybackResultDto, NotifyFolderResultDto,
    PathMapping, PathMappingsDto, PrefetchStatusDto, ResolveResultDto, TestConnectionResult,
    path::{PathFormat, join_canonical},
};
use emby_core::{concurrency::lock_unpoisoned, linlang_version};
use emby_dto::admin::clouddrive::CloudDrivePathMapping;
use emby_dto::admin::{CloudDriveConfigView, CloudDriveTestResult, UpdateCloudDriveConfigPayload};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use uuid::Uuid;

const EMBY_SERVER_KIND: &str = "Emby";
const NON_ADMIN_NOTIFY_COOLDOWN: Duration = Duration::from_secs(30);
const MAX_NOTIFY_COOLDOWN_ENTRIES_PER_USER: usize = 32;
const MAX_NOTIFY_COOLDOWN_ENTRIES: usize = 4096;

/// Scoped authorization model for Emby-compatible `/CloudDrive/*` routes.
///
/// Administrators receive the full global CloudDrive view, while non-admin
/// callers are strictly scoped to their visible physical library roots so
/// official CD2 plugin workflows keep working without exposing unshared mounts,
/// internal CD2 host URLs/accounts, or arbitrary virtual paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloudDriveAccessScope {
    Admin,
    Scoped {
        user_id: Uuid,
        authorized_roots: Vec<String>,
    },
}

impl CloudDriveAccessScope {
    pub fn is_admin(&self) -> bool {
        matches!(self, Self::Admin)
    }

    pub fn authorizes_path(&self, path: &str) -> bool {
        match self {
            Self::Admin => true,
            Self::Scoped {
                authorized_roots, ..
            } => {
                let Some(canon) = PathFormat::canonical(path) else {
                    return false;
                };
                authorized_roots
                    .iter()
                    .any(|root| PathFormat::is_under(&canon, root).is_some())
            }
        }
    }

    pub fn intersects_prefix(&self, prefix: &str) -> bool {
        match self {
            Self::Admin => true,
            Self::Scoped {
                authorized_roots, ..
            } => {
                let Some(canon) = PathFormat::canonical(prefix) else {
                    return false;
                };
                authorized_roots.iter().any(|root| {
                    PathFormat::is_under(root, &canon).is_some()
                        || PathFormat::is_under(&canon, root).is_some()
                })
            }
        }
    }
}

/// Outcome of a scoped `/CloudDrive/NotifyFolderChanged` request.
#[derive(Debug)]
pub enum NotifyFolderOutcome {
    Completed(NotifyFolderResultDto),
    RateLimited { retry_after_secs: u64 },
}

#[derive(Clone)]
pub struct CloudDriveAdmin {
    jobs: crate::runtime::JobRuntime,
    pool: emby_db::PgPool,
    authorization: emby_catalog::AuthorizationCache,
    service: Arc<CloudDriveService>,
    notify_cooldowns: Arc<Mutex<HashMap<(Uuid, String), Instant>>>,
}

impl crate::runtime::ServiceFactory {
    pub fn cloud_admin(&self, service: Arc<CloudDriveService>) -> CloudDriveAdmin {
        CloudDriveAdmin {
            jobs: self.jobs.clone(),
            pool: self.db.clone(),
            authorization: self.authorization.clone(),
            service,
            notify_cooldowns: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

impl CloudDriveAdmin {
    async fn access_scope(&self, auth: &AuthenticatedUser) -> AppResult<CloudDriveAccessScope> {
        if auth.is_admin {
            return Ok(CloudDriveAccessScope::Admin);
        }
        let service = emby_catalog::access::AccessService {
            db: &self.pool,
            authorization: &self.authorization,
        };
        let ctx = emby_catalog::access::UserAccessContext::load(service, auth.user_id).await?;
        if ctx.is_admin {
            return Ok(CloudDriveAccessScope::Admin);
        }
        let authorized_roots = if ctx.visible_library_ids.is_empty() {
            Vec::new()
        } else {
            crate::library_helpers::physical_library_paths(
                &self.pool,
                Some(&ctx.visible_library_ids),
            )
            .await?
            .into_iter()
            .flat_map(|(_, paths)| paths)
            .collect()
        };
        Ok(CloudDriveAccessScope::Scoped {
            user_id: auth.user_id,
            authorized_roots,
        })
    }

    pub async fn info(&self) -> CloudDriveInfoDto {
        self.service
            .get_info(linlang_version(), EMBY_SERVER_KIND)
            .await
    }

    pub async fn info_for(&self, auth: &AuthenticatedUser) -> AppResult<CloudDriveInfoDto> {
        if self.access_scope(auth).await?.is_admin() {
            return Ok(self.info().await);
        }
        let dto = self
            .service
            .get_info_cached(linlang_version(), EMBY_SERVER_KIND)
            .await;
        Ok(redact_info_for_non_admin(
            dto,
            self.service.config().is_configured(),
        ))
    }

    pub async fn mappings(&self) -> PathMappingsResponse {
        mappings_response(self.service.get_path_mappings().await)
    }

    pub async fn mappings_for(&self, auth: &AuthenticatedUser) -> AppResult<PathMappingsResponse> {
        let scope = self.access_scope(auth).await?;
        if scope.is_admin() {
            return Ok(self.mappings().await);
        }
        let dto = self.service.get_path_mappings_cached().await;
        Ok(mappings_response(scope_path_mappings(dto, &scope)))
    }

    pub async fn accounts(&self) -> CloudAccountsDto {
        self.service.get_cloud_accounts().await
    }

    pub async fn accounts_for(&self, auth: &AuthenticatedUser) -> AppResult<CloudAccountsDto> {
        let scope = self.access_scope(auth).await?;
        if scope.is_admin() {
            return Ok(self.accounts().await);
        }
        let dto = self.service.get_cloud_accounts_cached().await;
        Ok(scope_cloud_accounts(dto, &scope))
    }

    pub async fn resolve(&self, path: &str) -> ResolveResultDto {
        self.service.resolve_path(path).await
    }

    pub async fn resolve_for(
        &self,
        auth: &AuthenticatedUser,
        path: &str,
    ) -> AppResult<ResolveResultDto> {
        let scope = self.access_scope(auth).await?;
        if scope.is_admin() {
            return Ok(self.resolve(path).await);
        }
        if !scope.authorizes_path(path) {
            return Err(AppError::Forbidden(
                "Path is outside your authorized libraries".into(),
            ));
        }
        Ok(redact_resolve_for_non_admin(
            self.service.resolve_path(path).await,
        ))
    }

    pub fn monitor(&self, admin: bool) -> ChangeMonitorStatusDto {
        redact_monitor_status(self.service.monitor_status(), admin)
    }

    pub fn prefetch(&self, admin: bool) -> PrefetchStatusDto {
        redact_prefetch_status(self.service.prefetch_status(), admin)
    }

    pub async fn notify(&self, path: &str) -> NotifyFolderResultDto {
        self.service.notify_folder_changed(path).await
    }

    pub async fn notify_for(
        &self,
        auth: &AuthenticatedUser,
        path: &str,
    ) -> AppResult<NotifyFolderOutcome> {
        let scope = self.access_scope(auth).await?;
        let CloudDriveAccessScope::Scoped { user_id, .. } = &scope else {
            return Ok(NotifyFolderOutcome::Completed(self.notify(path).await));
        };
        let Some(canon) = PathFormat::canonical(path) else {
            return Err(AppError::Forbidden(
                "Path is outside your authorized libraries".into(),
            ));
        };
        if !scope.authorizes_path(&canon) {
            return Err(AppError::Forbidden(
                "Path is outside your authorized libraries".into(),
            ));
        }
        if let Err(retry_after_secs) = check_and_record_notify_cooldown(
            &self.notify_cooldowns,
            *user_id,
            &canon,
            Instant::now(),
        ) {
            return Ok(NotifyFolderOutcome::RateLimited { retry_after_secs });
        }
        Ok(NotifyFolderOutcome::Completed(redact_notify_for_non_admin(
            self.service.notify_mounted_folder_changed(&canon).await,
        )))
    }

    pub fn direct(&self, id: &str, path: &str, direct: bool) -> DirectPlaybackResultDto {
        self.service.mark_direct(id, path, direct)
    }

    pub async fn direct_for(
        &self,
        auth: &AuthenticatedUser,
        path: &str,
        direct: bool,
    ) -> AppResult<DirectPlaybackResultDto> {
        let scope = self.access_scope(auth).await?;
        if scope.is_admin() {
            return Ok(self.direct(&auth.session_id, path, direct));
        }
        let Some(canon) = PathFormat::canonical(path) else {
            return Err(AppError::Forbidden(
                "Path is outside your authorized libraries".into(),
            ));
        };
        if !scope.authorizes_path(&canon) {
            return Err(AppError::Forbidden(
                "Path is outside your authorized libraries".into(),
            ));
        }
        Ok(self.direct(&auth.session_id, &canon, direct))
    }
    pub async fn config(
        &self,
        patch: Option<UpdateCloudDriveConfigPayload>,
    ) -> AppResult<CloudDriveConfigView> {
        let cfg = update_config(self, patch).await?;
        Ok(config_view(&cfg))
    }
    pub async fn test(&self, body: &[u8]) -> AppResult<CloudDriveTestResult> {
        let draft = test_config_draft(update_config(self, None).await?, body)?;
        Ok(test_result_dto(
            CloudDriveService::test_connection(draft).await,
        ))
    }
}

fn check_and_record_notify_cooldown(
    cooldowns: &Mutex<HashMap<(Uuid, String), Instant>>,
    user_id: Uuid,
    canon_path: &str,
    now: Instant,
) -> Result<(), u64> {
    check_and_record_notify_cooldown_with_limits(
        cooldowns,
        user_id,
        canon_path,
        now,
        MAX_NOTIFY_COOLDOWN_ENTRIES_PER_USER,
        MAX_NOTIFY_COOLDOWN_ENTRIES,
    )
}

fn check_and_record_notify_cooldown_with_limits(
    cooldowns: &Mutex<HashMap<(Uuid, String), Instant>>,
    user_id: Uuid,
    canon_path: &str,
    now: Instant,
    max_per_user: usize,
    max_global: usize,
) -> Result<(), u64> {
    let mut map = lock_unpoisoned(cooldowns);
    let key = (user_id, canon_path.to_string());
    if let Some(&last) = map.get(&key) {
        let elapsed = now.saturating_duration_since(last);
        if elapsed < NON_ADMIN_NOTIFY_COOLDOWN {
            let remaining = NON_ADMIN_NOTIFY_COOLDOWN.saturating_sub(elapsed);
            return Err(remaining.as_secs().max(1));
        }
        map.insert(key, now);
        return Ok(());
    }

    let user_entries = map.keys().filter(|(uid, _)| *uid == user_id).count();
    if user_entries >= max_per_user || map.len() >= max_global {
        map.retain(|_, recorded| {
            now.saturating_duration_since(*recorded) < NON_ADMIN_NOTIFY_COOLDOWN
        });
        let active_user_entries = map.keys().filter(|(uid, _)| *uid == user_id).count();
        if active_user_entries >= max_per_user {
            return Err(min_retry_after(
                map.iter()
                    .filter(|((uid, _), _)| *uid == user_id)
                    .map(|(_, recorded)| *recorded),
                now,
            ));
        }
        if map.len() >= max_global {
            return Err(min_retry_after(map.values().copied(), now));
        }
    }
    map.insert(key, now);
    Ok(())
}

fn min_retry_after(recorded: impl Iterator<Item = Instant>, now: Instant) -> u64 {
    recorded
        .map(|ts| {
            NON_ADMIN_NOTIFY_COOLDOWN
                .saturating_sub(now.saturating_duration_since(ts))
                .as_secs()
                .max(1)
        })
        .min()
        .unwrap_or_else(|| NON_ADMIN_NOTIFY_COOLDOWN.as_secs().max(1))
}

fn redact_info_for_non_admin(mut dto: CloudDriveInfoDto, is_configured: bool) -> CloudDriveInfoDto {
    dto.cloud_drive_url.clear();
    dto.account_name.clear();
    dto.cloud_drive_version.clear();
    if is_configured && dto.error.is_some() {
        dto.error = Some("CloudDrive2 is currently unavailable".into());
    }
    dto
}

fn scope_path_mappings(dto: PathMappingsDto, scope: &CloudDriveAccessScope) -> PathMappingsDto {
    let CloudDriveAccessScope::Scoped {
        authorized_roots, ..
    } = scope
    else {
        return dto;
    };
    let mut seen = HashSet::new();
    let mut scoped = Vec::new();
    for mapping in dto.mappings {
        let Some(prefix_canon) = PathFormat::canonical(&mapping.server_prefix) else {
            continue;
        };
        let Some(cloud_canon) = PathFormat::canonical(&mapping.cloud_path) else {
            continue;
        };
        for root in authorized_roots {
            let Some(root_canon) = PathFormat::canonical(root) else {
                continue;
            };
            let projected = if let Some(tail) = PathFormat::is_under(&root_canon, &prefix_canon) {
                let Some(cloud_path) = join_canonical(&cloud_canon, &tail) else {
                    continue;
                };
                PathMapping {
                    server_prefix: root_canon,
                    cloud_path,
                    is_mounted: mapping.is_mounted,
                    local_mount: mapping.local_mount,
                    read_only: mapping.read_only,
                }
            } else if PathFormat::is_under(&prefix_canon, &root_canon).is_some() {
                PathMapping {
                    server_prefix: prefix_canon.clone(),
                    cloud_path: cloud_canon.clone(),
                    is_mounted: mapping.is_mounted,
                    local_mount: mapping.local_mount,
                    read_only: mapping.read_only,
                }
            } else {
                continue;
            };
            if seen.insert((
                projected.server_prefix.clone(),
                projected.cloud_path.clone(),
            )) {
                scoped.push(projected);
            }
        }
    }
    PathMappingsDto {
        mappings: scoped,
        error: dto
            .error
            .map(|_| "CloudDrive2 path mappings are unavailable".into()),
    }
}

fn scope_cloud_accounts(
    mut dto: CloudAccountsDto,
    scope: &CloudDriveAccessScope,
) -> CloudAccountsDto {
    if !scope.is_admin() {
        dto.clouds
            .retain(|cloud| scope.intersects_prefix(&cloud.server_path));
        if dto.error.is_some() {
            dto.error = Some("CloudDrive2 cloud list is unavailable".into());
        }
    }
    dto
}

fn redact_resolve_for_non_admin(mut dto: ResolveResultDto) -> ResolveResultDto {
    if dto.error.is_some() {
        dto.error = Some("Unable to resolve CloudDrive path".into());
    }
    dto
}

fn redact_notify_for_non_admin(mut dto: NotifyFolderResultDto) -> NotifyFolderResultDto {
    if dto.error.is_some() {
        dto.error = Some("Unable to refresh CloudDrive folder".into());
    }
    dto
}
fn config_view(cfg: &CloudDriveConfig) -> CloudDriveConfigView {
    CloudDriveConfigView {
        cloud_drive_url: cfg.cloud_drive_url.clone(),
        has_api_token: !cfg.api_token.is_empty(),
        username: cfg.username.clone(),
        has_password: !cfg.password.is_empty(),
        enable_library_refresh: cfg.enable_library_refresh,
        enable_playback_prefetch: cfg.enable_playback_prefetch,
        prefetch_head_megabytes: cfg.prefetch_head_megabytes,
        path_prefix_overrides: cfg.path_prefix_overrides.clone(),
    }
}

fn mapping_dto(value: PathMapping) -> CloudDrivePathMapping {
    CloudDrivePathMapping {
        server_prefix: value.server_prefix,
        cloud_path: value.cloud_path,
        is_mounted: value.is_mounted,
        local_mount: value.local_mount,
        read_only: value.read_only,
    }
}

fn test_result_dto(value: TestConnectionResult) -> CloudDriveTestResult {
    CloudDriveTestResult {
        ok: value.ok,
        connected: value.connected,
        authenticated: value.authenticated,
        system_ready: value.system_ready,
        account_name: value.account_name,
        mount_count: value.mount_count,
        mappings: value.mappings.into_iter().map(mapping_dto).collect(),
        error: value.error,
    }
}

#[derive(serde::Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct PathMappingsResponse {
    mappings: Vec<CloudDrivePathMapping>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

fn mappings_response(value: PathMappingsDto) -> PathMappingsResponse {
    PathMappingsResponse {
        mappings: value.mappings.into_iter().map(mapping_dto).collect(),
        error: value.error,
    }
}

/// Merge an incoming admin config patch over the current config, preserving
/// stored secrets when omitted (unless the target service origin changed) and
/// validating non-empty URLs.
pub(crate) fn merge_config_update(
    current: &CloudDriveConfig,
    patch: UpdateCloudDriveConfigPayload,
) -> AppResult<CloudDriveConfig> {
    if let Some(expected) = patch.expected_origin.as_deref().map(str::trim) {
        let matches = if expected.is_empty() {
            !current.is_configured()
        } else {
            let baseline = CloudDriveConfig {
                cloud_drive_url: expected.to_owned(),
                ..Default::default()
            };
            baseline.normalized_url().is_ok() && baseline.url_origin() == current.url_origin()
        };
        if !matches {
            return Err(AppError::Conflict(
                "CloudDrive origin has changed. Refresh and reconcile the server address.".into(),
            ));
        }
    }
    merge_fields(current, patch).map_err(AppError::ValidationError)
}

fn validate_clouddrive_endpoint(url: &str) -> Result<(), String> {
    emby_core::outbound::validate_http_url(url)
        .map(|_| ())
        .map_err(|reason| format!("CloudDrive2 URL {reason}"))
}

fn merge_fields(
    current: &CloudDriveConfig,
    patch: UpdateCloudDriveConfigPayload,
) -> Result<CloudDriveConfig, String> {
    use emby_clouddrive::config::{MAX_PREFETCH_HEAD_MEGABYTES, MIN_PREFETCH_HEAD_MEGABYTES};

    // Normalize only submitted fields. Omitted values come from the validated row.
    let mut next = current.clone();
    let mut origin_changed = false;
    if let Some(url) = patch.cloud_drive_url {
        next.cloud_drive_url = url.trim().to_owned();
        if next.is_configured() {
            next.cloud_drive_url = next.normalized_url()?;
            validate_clouddrive_endpoint(&next.cloud_drive_url)?;
        }
        if current.is_configured() && next.url_origin() != current.url_origin() {
            origin_changed = true;
        }
    }
    if patch.clear_api_token == Some(true) {
        next.api_token.clear();
    } else if let Some(token) = patch.api_token {
        next.api_token = token.trim().to_owned();
    } else if origin_changed {
        next.api_token.clear();
    }
    if let Some(username) = patch.username {
        next.username = username.trim().to_owned();
    }
    if patch.clear_password == Some(true) {
        next.password.clear();
    } else if let Some(password) = patch.password {
        next.password = password;
    } else if origin_changed {
        next.password.clear();
    }
    if let Some(enable_refresh) = patch.enable_library_refresh {
        next.enable_library_refresh = enable_refresh;
    }
    if let Some(enable_prefetch) = patch.enable_playback_prefetch {
        next.enable_playback_prefetch = enable_prefetch;
    }
    if let Some(head_mb) = patch.prefetch_head_megabytes {
        next.prefetch_head_megabytes =
            head_mb.clamp(MIN_PREFETCH_HEAD_MEGABYTES, MAX_PREFETCH_HEAD_MEGABYTES);
    }
    if let Some(overrides) = patch.path_prefix_overrides {
        emby_clouddrive::path::parse_prefix_overrides(&overrides)?;
        next.path_prefix_overrides = overrides.trim().to_owned();
    }

    Ok(next)
}

fn redact_monitor_status(
    mut status: ChangeMonitorStatusDto,
    is_admin: bool,
) -> ChangeMonitorStatusDto {
    if !is_admin {
        status.recent.clear();
        status.last_error = None;
    }
    status
}

fn redact_prefetch_status(mut status: PrefetchStatusDto, is_admin: bool) -> PrefetchStatusDto {
    if !is_admin {
        status.recent.clear();
        status.last_error = None;
    }
    status
}

fn persisted_config(raw: Option<&str>) -> AppResult<CloudDriveConfig> {
    CloudDriveConfig::parse_persisted(raw)
        .map_err(|_| AppError::InternalError("Malformed persisted CloudDrive configuration".into()))
}

/// All admin reads and drafts use the same persisted baseline as a save.
/// A missing patch is read-only, even when the runtime client is disabled.
async fn update_config(
    state: &CloudDriveAdmin,
    patch: Option<UpdateCloudDriveConfigPayload>,
) -> AppResult<CloudDriveConfig> {
    let pool = &state.pool;
    let Some(patch) = patch else {
        let raw = emby_db::repo::settings::get(pool, CLOUDDRIVE_SETTING_KEY).await?;
        return persisted_config(raw.as_deref());
    };
    let service = state.service.clone();
    let pool = pool.clone();
    state
        .jobs
        .run_owned(async move {
            let _update_guard = service.config_update_lock().lock().await;
            let next = emby_db::repo::settings::update_locked(
                &pool,
                CLOUDDRIVE_SETTING_KEY,
                |raw| -> AppResult<_> {
                    let current = persisted_config(raw)?;
                    let next = merge_config_update(&current, patch)?;
                    let serialized = serde_json::to_string(&next).map_err(|error| {
                        AppError::InternalError(format!(
                            "Failed to serialize CloudDrive config: {error}"
                        ))
                    })?;
                    Ok((Some(serialized), next))
                },
            )
            .await?;
            service.reconfigure(next.clone());
            Ok(next)
        })
        .await
}

fn test_config_draft(current: CloudDriveConfig, body: &[u8]) -> AppResult<CloudDriveConfig> {
    let draft = if body.is_empty() {
        current
    } else {
        let patch: UpdateCloudDriveConfigPayload =
            serde_json::from_slice(body).map_err(|error| {
                // This endpoint exposes Serde's expected struct name in the JSON validation error.
                let detail = error.to_string();
                let location = format!(" at line {} column {}", error.line(), error.column());
                let expected = format!("expected struct UpdateCloudDriveConfigPayload{location}");
                let message = match detail.strip_suffix(&expected) {
                    Some(prefix) => {
                        format!("{prefix}expected struct UpdateCloudDriveConfigRequest{location}")
                    }
                    None => detail,
                };
                AppError::ValidationError(format!("Invalid request body: {message}"))
            })?;
        merge_config_update(&current, patch)?
    };
    if draft.is_configured() {
        let normalized = draft.normalized_url().map_err(AppError::ValidationError)?;
        validate_clouddrive_endpoint(&normalized).map_err(AppError::ValidationError)?;
    }
    Ok(draft)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn partial_save_requires_a_decodable_persisted_baseline() -> AppResult<()> {
        assert_eq!(persisted_config(None)?, CloudDriveConfig::default());
        let raw = r#"{"CloudDriveUrl":"https://nas/","Username":"user","ApiToken":" token ","Password":"pw"}"#;
        let patch = UpdateCloudDriveConfigPayload {
            enable_library_refresh: Some(false),
            ..Default::default()
        };
        let saved = merge_config_update(&persisted_config(Some(raw))?, patch)?;
        assert_eq!(saved.cloud_drive_url, "https://nas/");
        assert_eq!(saved.api_token, " token ");
        assert_eq!(saved.password, "pw");
        assert!(!saved.enable_library_refresh);
        let corrupt = r#"{"ApiToken":"token","EnableLibraryRefresh":"secret"}"#;
        assert!(
            matches!(persisted_config(Some(corrupt)), Err(AppError::InternalError(msg)) if !msg.contains("secret"))
        );
        Ok(())
    }

    #[test]
    fn driver_path_mapping_preserves_all_admin_wire_fields() -> serde_json::Result<()> {
        let mapping = emby_clouddrive::PathMapping {
            server_prefix: "/media".into(),
            cloud_path: "/cloud".into(),
            is_mounted: true,
            local_mount: false,
            read_only: true,
        };
        let dto: emby_dto::admin::clouddrive::CloudDrivePathMapping = mapping_dto(mapping);
        assert_eq!(
            serde_json::to_value(dto)?,
            json!({
                "ServerPrefix": "/media",
                "CloudPath": "/cloud",
                "IsMounted": true,
                "LocalMount": false,
                "ReadOnly": true
            })
        );
        Ok(())
    }

    #[test]
    fn driver_test_result_preserves_mount_count_and_omits_absent_error() -> serde_json::Result<()> {
        let result = emby_clouddrive::TestConnectionResult {
            ok: true,
            connected: true,
            authenticated: true,
            system_ready: true,
            account_name: "account".into(),
            mount_count: 2,
            mappings: vec![emby_clouddrive::PathMapping {
                server_prefix: "/media".into(),
                cloud_path: "/cloud".into(),
                is_mounted: true,
                local_mount: false,
                read_only: true,
            }],
            error: None,
        };
        let dto = test_result_dto(result);
        let wire = serde_json::to_value(dto)?;
        assert_eq!(
            wire,
            json!({
                "Ok": true,
                "Connected": true,
                "Authenticated": true,
                "SystemReady": true,
                "AccountName": "account",
                "MountCount": 2,
                "Mappings": [{
                    "ServerPrefix": "/media",
                    "CloudPath": "/cloud",
                    "IsMounted": true,
                    "LocalMount": false,
                    "ReadOnly": true
                }]
            })
        );
        assert!(wire.get("Error").is_none());
        Ok(())
    }

    #[test]
    fn driver_test_result_preserves_partial_status_and_error() -> serde_json::Result<()> {
        let result = emby_clouddrive::TestConnectionResult {
            ok: false,
            connected: true,
            authenticated: false,
            system_ready: true,
            account_name: "account".into(),
            mount_count: 0,
            mappings: vec![],
            error: Some("Unauthenticated".into()),
        };
        let dto = test_result_dto(result);
        assert_eq!(
            serde_json::to_value(dto)?,
            json!({
                "Ok": false,
                "Connected": true,
                "Authenticated": false,
                "SystemReady": true,
                "AccountName": "account",
                "MountCount": 0,
                "Mappings": [],
                "Error": "Unauthenticated"
            })
        );
        Ok(())
    }

    #[test]
    fn path_mappings_response_preserves_cached_mappings_on_error() -> serde_json::Result<()> {
        let response = mappings_response(PathMappingsDto {
            mappings: vec![emby_clouddrive::PathMapping {
                server_prefix: "/media".into(),
                cloud_path: "/cloud".into(),
                is_mounted: true,
                local_mount: false,
                read_only: true,
            }],
            error: Some("transient outage".into()),
        });
        assert_eq!(
            serde_json::to_value(response)?,
            json!({
                "Mappings": [{
                    "ServerPrefix": "/media",
                    "CloudPath": "/cloud",
                    "IsMounted": true,
                    "LocalMount": false,
                    "ReadOnly": true
                }],
                "Error": "transient outage"
            })
        );

        let response = mappings_response(PathMappingsDto {
            mappings: vec![],
            error: None,
        });
        let wire = serde_json::to_value(response)?;
        assert!(wire.get("Error").is_none());
        Ok(())
    }

    #[test]
    fn connection_test_distinguishes_empty_body_patch_and_invalid_json() -> AppResult<()> {
        let current = CloudDriveConfig {
            prefetch_head_megabytes: 0,
            ..Default::default()
        };
        assert_eq!(test_config_draft(current.clone(), b"")?, current);
        let draft = test_config_draft(current.clone(), br#"{"PrefetchHeadMegabytes":12}"#)?;
        assert_eq!(draft.prefetch_head_megabytes, 12);
        assert!(matches!(
            test_config_draft(current, b"null"),
            Err(AppError::ValidationError(message))
                if message.contains("expected struct UpdateCloudDriveConfigRequest")
        ));
        Ok(())
    }

    #[test]
    fn expected_origin_matches_canonical_origin_before_merging_fields() -> AppResult<()> {
        let current = CloudDriveConfig {
            cloud_drive_url: "https://NAS:443/base".into(),
            ..Default::default()
        };
        let patch = UpdateCloudDriveConfigPayload {
            expected_origin: Some(" https://nas ".into()),
            cloud_drive_url: Some("https://new-nas".into()),
            api_token: Some("new-token".into()),
            ..Default::default()
        };
        let saved = merge_config_update(&current, patch)?;
        assert_eq!(saved.cloud_drive_url, "https://new-nas");
        assert_eq!(saved.api_token, "new-token");
        Ok(())
    }

    #[test]
    fn empty_expected_origin_requires_an_unconfigured_server() -> AppResult<()> {
        let patch = UpdateCloudDriveConfigPayload {
            expected_origin: Some(" ".into()),
            cloud_drive_url: Some("https://nas".into()),
            ..Default::default()
        };
        let configured = merge_config_update(&CloudDriveConfig::default(), patch.clone())?;
        assert!(matches!(
            merge_config_update(&configured, patch),
            Err(AppError::Conflict(_))
        ));
        Ok(())
    }

    #[test]
    fn stale_or_invalid_expected_origin_rejects_both_save_and_connection_test() {
        let current = CloudDriveConfig {
            cloud_drive_url: "https://nas".into(),
            ..Default::default()
        };
        for expected in [
            "https://old",
            "http://nas",
            "https://nas:8443",
            "https://nas?q",
        ] {
            let patch = UpdateCloudDriveConfigPayload {
                expected_origin: Some(expected.into()),
                password: Some("draft".into()),
                ..Default::default()
            };
            assert!(matches!(
                merge_config_update(&current, patch),
                Err(AppError::Conflict(_))
            ));
        }
        assert!(matches!(
            test_config_draft(
                current,
                br#"{"ExpectedOrigin":"https://old","ApiToken":"draft"}"#
            ),
            Err(AppError::Conflict(_))
        ));
    }

    #[test]
    fn merge_config_update_clears_old_secrets_when_service_origin_changes() -> AppResult<()> {
        let current = CloudDriveConfig {
            cloud_drive_url: "http://127.0.0.1:19798".into(),
            api_token: "old-host-token".into(),
            username: "alice".into(),
            password: "old-host-password".into(),
            ..Default::default()
        };

        let switched = merge_config_update(
            &current,
            UpdateCloudDriveConfigPayload {
                cloud_drive_url: Some("http://192.168.1.99:19798".into()),
                ..Default::default()
            },
        )?;
        assert!(
            switched.api_token.is_empty(),
            "old token must not leak to a different CD2 host"
        );
        assert!(
            switched.password.is_empty(),
            "old password must not leak to a different CD2 host"
        );

        let switched_with_new = merge_config_update(
            &current,
            UpdateCloudDriveConfigPayload {
                cloud_drive_url: Some("http://192.168.1.99:19798".into()),
                api_token: Some("new-host-token".into()),
                ..Default::default()
            },
        )?;
        assert_eq!(switched_with_new.api_token, "new-host-token");
        assert!(switched_with_new.password.is_empty());

        // URL with embedded credentials or query string must be rejected.
        assert!(
            merge_config_update(
                &current,
                UpdateCloudDriveConfigPayload {
                    cloud_drive_url: Some("http://user:pass@127.0.0.1:19798".into()),
                    ..Default::default()
                },
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn merge_config_update_preserves_secrets_when_omitted_and_clears_when_requested()
    -> AppResult<()> {
        let current = CloudDriveConfig {
            cloud_drive_url: "http://127.0.0.1:19798".into(),
            api_token: "saved-token".into(),
            username: "alice".into(),
            password: "saved-password".into(),
            enable_library_refresh: true,
            enable_playback_prefetch: true,
            prefetch_head_megabytes: 16,
            path_prefix_overrides: "/CloudNAS=>/media".into(),
        };

        // Omitting secrets preserves them
        let merged = merge_config_update(
            &current,
            UpdateCloudDriveConfigPayload {
                prefetch_head_megabytes: Some(32),
                ..Default::default()
            },
        )?;
        assert_eq!(merged.api_token, "saved-token");
        assert_eq!(merged.password, "saved-password");
        assert_eq!(merged.prefetch_head_megabytes, 32);

        // Explicit clear removes them
        let cleared = merge_config_update(
            &current,
            UpdateCloudDriveConfigPayload {
                clear_api_token: Some(true),
                password: Some(String::new()),
                ..Default::default()
            },
        )?;
        assert!(cleared.api_token.is_empty());
        assert!(cleared.password.is_empty());

        // Invalid URL scheme rejected
        let bad = merge_config_update(
            &current,
            UpdateCloudDriveConfigPayload {
                cloud_drive_url: Some("ftp://127.0.0.1:19798".into()),
                ..Default::default()
            },
        );
        assert!(matches!(bad, Err(AppError::ValidationError(_))));
        Ok(())
    }

    #[test]
    fn non_admin_status_responses_redact_global_file_paths_and_errors() {
        let monitor = ChangeMonitorStatusDto {
            enabled: true,
            running: true,
            connected: false,
            changes_received: 5,
            paths_reported: 3,
            last_change_utc: Some("2026-01-01T00:00:00Z".into()),
            last_error: Some("gRPC Unavailable: internal host 10.0.0.5:19798".into()),
            recent: vec!["12:00:00  Create /115/PrivateVault/Secret.mkv".into()],
        };
        let redacted_monitor = redact_monitor_status(monitor.clone(), false);
        assert!(redacted_monitor.recent.is_empty());
        assert!(redacted_monitor.last_error.is_none());
        assert_eq!(redacted_monitor.changes_received, 5);
        assert_eq!(redact_monitor_status(monitor.clone(), true), monitor);

        let prefetch = PrefetchStatusDto {
            enabled: true,
            running: true,
            head_megabytes: 16,
            starts: 2,
            next_file_hints: 1,
            readers_closed: 1,
            direct_skips: 0,
            direct_paths: 1,
            last_error: Some("Prefetch failed on /115/PrivateVault/Secret.mkv".into()),
            recent: vec!["12:00:01  direct /media/PrivateVault/Secret.mkv".into()],
        };
        let redacted_prefetch = redact_prefetch_status(prefetch.clone(), false);
        assert!(redacted_prefetch.recent.is_empty());
        assert!(redacted_prefetch.last_error.is_none());
        assert_eq!(redacted_prefetch.starts, 2);
        assert_eq!(redact_prefetch_status(prefetch.clone(), true), prefetch);
    }

    #[test]
    fn non_admin_scope_projects_mappings_filters_accounts_redacts_info_and_limits_notify() {
        let user_id = Uuid::new_v4();
        let scope = CloudDriveAccessScope::Scoped {
            user_id,
            authorized_roots: vec!["/media/115(10001)/TV".into()],
        };
        assert!(scope.authorizes_path("/media/115(10001)/TV/Show/S01E01.mkv"));
        assert!(!scope.authorizes_path("/media/115(10001)/Private/Secret.mkv"));
        assert!(!scope.authorizes_path("/media/115(10001)/TV/../Private/Secret.mkv"));
        assert!(!scope.authorizes_path("/115(10001)/TV"));
        assert!(!scope.authorizes_path(""));

        let mappings = scope_path_mappings(
            PathMappingsDto {
                mappings: vec![
                    PathMapping {
                        server_prefix: "/media".into(),
                        cloud_path: "/".into(),
                        is_mounted: true,
                        local_mount: false,
                        read_only: false,
                    },
                    PathMapping {
                        server_prefix: "/other".into(),
                        cloud_path: "/OtherCloud".into(),
                        is_mounted: true,
                        local_mount: false,
                        read_only: false,
                    },
                ],
                error: Some("internal gRPC error at http://10.0.0.5:19798".into()),
            },
            &scope,
        );
        assert_eq!(mappings.mappings.len(), 1);
        assert_eq!(mappings.mappings[0].server_prefix, "/media/115(10001)/TV");
        assert_eq!(mappings.mappings[0].cloud_path, "/115(10001)/TV");
        assert!(
            mappings
                .error
                .as_deref()
                .is_some_and(|err| !err.contains("10.0.0.5"))
        );

        let accounts = scope_cloud_accounts(
            CloudAccountsDto {
                clouds: vec![
                    emby_clouddrive::CloudAccountDto {
                        server_path: "/media/115(10001)".into(),
                        cloud_path: "/115(10001)".into(),
                        api_name: "115".into(),
                        user_name: "10001".into(),
                        nick_name: "Public".into(),
                    },
                    emby_clouddrive::CloudAccountDto {
                        server_path: "/media/aliyun(99999)".into(),
                        cloud_path: "/aliyun(99999)".into(),
                        api_name: "aliyun".into(),
                        user_name: "99999".into(),
                        nick_name: "Private".into(),
                    },
                ],
                error: Some("internal gRPC error at 10.0.0.5".into()),
            },
            &scope,
        );
        assert_eq!(accounts.clouds.len(), 1);
        assert_eq!(accounts.clouds[0].server_path, "/media/115(10001)");
        assert!(
            accounts
                .error
                .as_deref()
                .is_some_and(|err| !err.contains("10.0.0.5"))
        );

        let redacted_unconfigured = redact_info_for_non_admin(
            CloudDriveInfoDto {
                plugin_version: "1.0".into(),
                server_kind: "Emby".into(),
                cloud_drive_url: "http://10.0.0.5:19798".into(),
                connected: false,
                authenticated: false,
                cloud_drive_version: "2 mount(s)".into(),
                account_name: "secret-admin".into(),
                error: Some("CloudDrive2 is not configured".into()),
            },
            false,
        );
        assert!(redacted_unconfigured.cloud_drive_url.is_empty());
        assert!(redacted_unconfigured.account_name.is_empty());
        assert!(redacted_unconfigured.cloud_drive_version.is_empty());
        assert_eq!(
            redacted_unconfigured.error.as_deref(),
            Some("CloudDrive2 is not configured")
        );

        let redacted_configured_err = redact_info_for_non_admin(
            CloudDriveInfoDto {
                plugin_version: "1.0".into(),
                server_kind: "Emby".into(),
                cloud_drive_url: "http://10.0.0.5:19798".into(),
                connected: false,
                authenticated: false,
                cloud_drive_version: "2 mount(s)".into(),
                account_name: "secret-admin".into(),
                error: Some("connect failed: 10.0.0.5:19798".into()),
            },
            true,
        );
        assert!(
            redacted_configured_err
                .error
                .as_deref()
                .is_some_and(|err| !err.contains("10.0.0.5"))
        );

        let cooldowns = Mutex::new(HashMap::new());
        let t0 = Instant::now();
        assert!(
            check_and_record_notify_cooldown(&cooldowns, user_id, "/media/115(10001)/TV", t0)
                .is_ok()
        );
        assert!(matches!(
            check_and_record_notify_cooldown(
                &cooldowns,
                user_id,
                "/media/115(10001)/TV",
                t0 + Duration::from_secs(5),
            ),
            Err(secs) if secs >= 25
        ));
        assert!(
            check_and_record_notify_cooldown(
                &cooldowns,
                user_id,
                "/media/115(10001)/TV",
                t0 + NON_ADMIN_NOTIFY_COOLDOWN,
            )
            .is_ok()
        );
    }

    #[test]
    fn notify_cooldown_enforces_per_user_and_global_caps_without_clearing_active_entries() {
        let cooldowns = Mutex::new(HashMap::new());
        let user_a = Uuid::new_v4();
        let user_b = Uuid::new_v4();
        let t0 = Instant::now();

        // Fill user_a up to per-user limit (2), then reject 3rd distinct path while
        // preserving active cooldowns on the first two paths.
        assert!(
            check_and_record_notify_cooldown_with_limits(&cooldowns, user_a, "/lib/a1", t0, 2, 3)
                .is_ok()
        );
        assert!(
            check_and_record_notify_cooldown_with_limits(&cooldowns, user_a, "/lib/a2", t0, 2, 3)
                .is_ok()
        );
        assert!(
            check_and_record_notify_cooldown_with_limits(
                &cooldowns,
                user_a,
                "/lib/a3",
                t0 + Duration::from_secs(1),
                2,
                3,
            )
            .is_err()
        );
        // Active cooldown on /lib/a1 MUST still be enforced (not wiped).
        assert!(
            check_and_record_notify_cooldown_with_limits(
                &cooldowns,
                user_a,
                "/lib/a1",
                t0 + Duration::from_secs(2),
                2,
                3,
            )
            .is_err()
        );

        // user_b takes the last global slot (3/3); next distinct path for user_b hits
        // the global cap and returns Err instead of clearing active entries.
        assert!(
            check_and_record_notify_cooldown_with_limits(&cooldowns, user_b, "/lib/b1", t0, 2, 3)
                .is_ok()
        );
        assert!(
            check_and_record_notify_cooldown_with_limits(
                &cooldowns,
                user_b,
                "/lib/b2",
                t0 + Duration::from_secs(2),
                2,
                3,
            )
            .is_err()
        );
        assert_eq!(lock_unpoisoned(&cooldowns).len(), 3);

        // Once the cooldown window elapses, expired entries are swept cleanly.
        assert!(
            check_and_record_notify_cooldown_with_limits(
                &cooldowns,
                user_b,
                "/lib/b2",
                t0 + NON_ADMIN_NOTIFY_COOLDOWN,
                2,
                3,
            )
            .is_ok()
        );
    }

    #[test]
    fn scope_path_mappings_drops_malformed_cloud_paths_instead_of_fabricating_root() {
        let scope = CloudDriveAccessScope::Scoped {
            user_id: Uuid::new_v4(),
            authorized_roots: vec!["/media/Movies".into()],
        };
        let mappings = scope_path_mappings(
            PathMappingsDto {
                mappings: vec![
                    PathMapping {
                        server_prefix: "/media".into(),
                        cloud_path: "/cloud/../bad".into(),
                        is_mounted: true,
                        local_mount: false,
                        read_only: false,
                    },
                    PathMapping {
                        server_prefix: "/media".into(),
                        cloud_path: "".into(),
                        is_mounted: true,
                        local_mount: false,
                        read_only: false,
                    },
                ],
                error: None,
            },
            &scope,
        );
        assert!(mappings.mappings.is_empty());
    }

    #[test]
    fn merge_and_test_draft_block_cloud_metadata_endpoints_while_allowing_lan_and_loopback() {
        for blocked in [
            "http://169.254.169.254",
            "http://169.254.169.254:19798",
            "http://169.254.170.2/v2/credentials",
            "http://100.100.100.200:19798",
            "http://[fd00:ec2::254]:19798",
            "http://[::ffff:169.254.169.254]:19798",
            "http://metadata.google.internal",
            "http://metadata.aliyuncs.com:80",
        ] {
            let patch = UpdateCloudDriveConfigPayload {
                cloud_drive_url: Some(blocked.into()),
                ..Default::default()
            };
            assert!(
                matches!(
                    merge_config_update(&CloudDriveConfig::default(), patch),
                    Err(AppError::ValidationError(_))
                ),
                "expected merge_config_update to block metadata URL: {blocked}"
            );
            let bad_baseline = CloudDriveConfig {
                cloud_drive_url: blocked.into(),
                ..Default::default()
            };
            assert!(
                matches!(
                    test_config_draft(bad_baseline, b""),
                    Err(AppError::ValidationError(_))
                ),
                "expected empty-body test_config_draft to block metadata URL: {blocked}"
            );
        }

        for allowed in [
            "http://127.0.0.1:19798",
            "http://[::1]:19798",
            "http://localhost:19798",
            "http://192.168.1.50:19798",
            "http://10.0.0.10:19798",
            "http://100.64.0.12:19798",
            "https://cd2.example.com:19798",
        ] {
            let patch = UpdateCloudDriveConfigPayload {
                cloud_drive_url: Some(allowed.into()),
                ..Default::default()
            };
            let merged = merge_config_update(&CloudDriveConfig::default(), patch)
                .expect("valid LAN/loopback/public CD2 endpoint must be allowed");
            assert_eq!(merged.cloud_drive_url, allowed);
            assert_eq!(
                test_config_draft(merged.clone(), b"")
                    .unwrap()
                    .cloud_drive_url,
                allowed
            );
        }
    }
}
