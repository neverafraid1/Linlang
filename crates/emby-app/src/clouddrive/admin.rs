//! CloudDrive administration and protocol projections.
use crate::{AppError, AppResult};
use emby_clouddrive::{
    CLOUDDRIVE_SETTING_KEY, ChangeMonitorStatusDto, CloudAccountsDto, CloudDriveConfig,
    CloudDriveInfoDto, CloudDriveService, DirectPlaybackResultDto, NotifyFolderResultDto,
    PathMapping, PathMappingsDto, PrefetchStatusDto, ResolveResultDto, TestConnectionResult,
};
use emby_core::linlang_version;
use emby_dto::admin::clouddrive::CloudDrivePathMapping;
use emby_dto::admin::{CloudDriveConfigView, CloudDriveTestResult, UpdateCloudDriveConfigPayload};
#[derive(Clone)]
pub struct CloudDriveAdmin {
    jobs: crate::runtime::JobRuntime,
    pool: emby_db::PgPool,
    service: std::sync::Arc<emby_clouddrive::CloudDriveService>,
}
const EMBY_SERVER_KIND: &str = "Emby";

impl crate::runtime::ServiceFactory {
    pub fn cloud_admin(&self, service: std::sync::Arc<CloudDriveService>) -> CloudDriveAdmin {
        CloudDriveAdmin {
            jobs: self.jobs.clone(),
            pool: self.db.clone(),
            service,
        }
    }
}
impl CloudDriveAdmin {
    pub async fn info(&self) -> CloudDriveInfoDto {
        self.service
            .get_info(linlang_version(), EMBY_SERVER_KIND)
            .await
    }
    pub async fn mappings(&self) -> PathMappingsResponse {
        mappings_response(self.service.get_path_mappings().await)
    }
    pub async fn accounts(&self) -> CloudAccountsDto {
        self.service.get_cloud_accounts().await
    }
    pub async fn resolve(&self, path: &str) -> ResolveResultDto {
        self.service.resolve_path(path).await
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
    pub fn direct(&self, id: &str, path: &str, direct: bool) -> DirectPlaybackResultDto {
        self.service.mark_direct(id, path, direct)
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
) -> Result<CloudDriveConfig, String> {
    use emby_clouddrive::config::{MAX_PREFETCH_HEAD_MEGABYTES, MIN_PREFETCH_HEAD_MEGABYTES};

    // Normalize only submitted fields. Omitted values come from the validated row.
    let mut next = current.clone();
    let mut origin_changed = false;
    if let Some(url) = patch.cloud_drive_url {
        next.cloud_drive_url = url.trim().to_owned();
        if next.is_configured() {
            next.cloud_drive_url = next.normalized_url()?;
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
                    let next =
                        merge_config_update(&current, patch).map_err(AppError::ValidationError)?;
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
    if body.is_empty() {
        return Ok(current);
    }
    let patch: UpdateCloudDriveConfigPayload = serde_json::from_slice(body).map_err(|error| {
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
    merge_config_update(&current, patch).map_err(AppError::ValidationError)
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
        let saved = merge_config_update(&persisted_config(Some(raw))?, patch)
            .map_err(AppError::ValidationError)?;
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
    fn merge_config_update_clears_old_secrets_when_service_origin_changes() -> Result<(), String> {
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
    -> Result<(), String> {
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
        assert!(bad.is_err());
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
}
