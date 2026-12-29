//! Account administration shares authorization and observer state with background sync.
use super::{
    DevicePollResultDto, ScrobbleClientError, ScrobbleContext, ScrobbleProvider, ScrobbleState,
};
use crate::{AppError, AppResult, access::UserAccessContext, resource_ids::requested_libraries};
use emby_db::repo::scrobble::{BindingWriteError, ScrobbleAccountOptionsUpdate};
use emby_dto::admin::{
    ScrobbleAvailableLibrary, ScrobbleDevicePollStatus, ScrobbleOptionsPayload, ScrobbleProviderId,
    ScrobbleStatus,
};
use std::{collections::HashSet, sync::Arc};
use uuid::Uuid;
#[derive(Clone)]
pub struct ScrobbleAccounts {
    pub context: ScrobbleContext,
    pub scrobble: Arc<ScrobbleState>,
}
impl ScrobbleAccounts {
    pub async fn status(
        &self,
        user_id: Uuid,
        provider: ScrobbleProvider,
    ) -> AppResult<ScrobbleStatus> {
        let state = &self.context;
        let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
        let visible_set: HashSet<i64> = access.visible_library_ids.iter().copied().collect();
        let all_libraries = emby_db::repo::libraries::get_all(&state.db).await?;
        let mut available_libraries = Vec::new();
        for lib in all_libraries {
            if visible_set.contains(&lib.id) && !lib.is_virtual() {
                available_libraries.push(ScrobbleAvailableLibrary {
                    id: lib.id.to_string(),
                    name: lib.name,
                });
            }
        }

        let provider_id = match provider {
            ScrobbleProvider::Trakt => ScrobbleProviderId::Trakt,
            ScrobbleProvider::DuckLog => ScrobbleProviderId::DuckLog,
        };
        let configured = self.scrobble.client.is_configured(provider);
        let account = emby_db::repo::scrobble::get(&state.db, user_id, provider.as_str()).await?;
        let dto = match account {
            Some(acc) => {
                let excluded_ids: Vec<String> = acc
                    .excluded_library_ids
                    .iter()
                    .filter(|id| visible_set.contains(id))
                    .map(ToString::to_string)
                    .collect();
                ScrobbleStatus {
                    provider: provider_id,
                    display_name: provider.display_name().into(),
                    configured,
                    connected: true,
                    enabled: acc.enabled,
                    remote_username: acc.remote_username,
                    supports_collection: provider.supports_collection(),
                    scrobble_enabled: acc.scrobble_enabled,
                    sync_manual_playstate: acc.sync_manual_playstate,
                    sync_favorites: acc.sync_favorites,
                    sync_collection: provider.supports_collection() && acc.sync_collection,
                    import_watched_enabled: acc.import_watched_enabled,
                    import_playback_progress: acc.import_playback_progress,
                    skip_unwatched_import: acc.skip_unwatched_import,
                    excluded_library_ids: excluded_ids,
                    available_libraries,
                    last_sync_at: acc.last_sync_at,
                    last_error: acc.last_error,
                }
            }
            None => ScrobbleStatus {
                provider: provider_id,
                display_name: provider.display_name().into(),
                configured,
                connected: false,
                enabled: false,
                remote_username: None,
                supports_collection: provider.supports_collection(),
                scrobble_enabled: true,
                sync_manual_playstate: true,
                sync_favorites: false,
                sync_collection: false,
                import_watched_enabled: true,
                import_playback_progress: true,
                skip_unwatched_import: true,
                excluded_library_ids: Vec::new(),
                available_libraries,
                last_sync_at: None,
                last_error: None,
            },
        };
        Ok(dto)
    }
    // Both manual directions may exchange a single-use refresh token. Losing
    // the HTTP connection cannot abandon the exchange or the cursor write.
    pub async fn import(
        self,
        user_id: Uuid,
        provider: ScrobbleProvider,
        force_full: bool,
    ) -> Result<super::ImportSyncReport, ScrobbleClientError> {
        let jobs = self.context.jobs.clone();
        let mut shutdown = jobs.subscribe_job_shutdown();
        jobs.run_owned(async move {
            super::import_user(
                &self.context,
                &self.scrobble,
                user_id,
                provider,
                force_full,
                Some(&mut shutdown),
            )
            .await
        })
        .await
    }

    pub async fn export(
        self,
        user_id: Uuid,
        provider: ScrobbleProvider,
    ) -> Result<super::ExportSyncReport, ScrobbleClientError> {
        let jobs = self.context.jobs.clone();
        let mut shutdown = jobs.subscribe_job_shutdown();
        jobs.run_owned(async move {
            super::export_user(
                &self.context,
                &self.scrobble,
                user_id,
                provider,
                Some(&mut shutdown),
            )
            .await
        })
        .await
    }

    pub async fn poll_device_code(
        &self,
        user_id: Uuid,
        provider: ScrobbleProvider,
    ) -> Result<DevicePollResultDto, ScrobbleClientError> {
        // Device codes are single use. Keep ownership through the token write
        // and observer publication even if the polling client disconnects.
        let service = self.clone();
        self.context
            .jobs
            .run_owned(async move {
                let result = service
                    .scrobble
                    .client
                    .poll_device_flow(&service.context, user_id, provider)
                    .await?;
                if result.status == ScrobbleDevicePollStatus::Authorized {
                    service
                        .scrobble
                        .reload_user(&service.context, user_id)
                        .await?;
                    let detail = match result.remote_username.as_deref() {
                        Some(name) => format!("已连接账号 {name}"),
                        None => "账号授权成功".into(),
                    };
                    service
                        .scrobble
                        .push_log(user_id, provider, "oauth.connect", true, detail);
                }
                Ok(result)
            })
            .await
    }

    pub async fn disconnect(&self, user_id: Uuid, provider: ScrobbleProvider) -> AppResult<()> {
        let service = self.clone();
        self.context
            .jobs
            .run_owned(async move {
                let state = &service.context;
                let client = &service.scrobble.client;
                let lock = client.account_locks.lock_for((user_id, provider));
                let guard = lock.lock().await;
                let token = emby_db::repo::scrobble::delete_returning_token(
                    &state.db,
                    user_id,
                    provider.as_str(),
                )
                .await?;
                client.clear_pending_flow(user_id, provider);
                service
                    .scrobble
                    .remove_account(state, user_id, provider)
                    .await;
                service.scrobble.push_log(
                    user_id,
                    provider,
                    "oauth.disconnect",
                    true,
                    "已断开连接",
                );
                drop(guard);
                if let Some(token) = token {
                    client
                        .revoke_token_best_effort(state, provider, &token)
                        .await;
                }
                Ok(())
            })
            .await
    }
    pub async fn update_options(
        &self,
        user_id: Uuid,
        provider: ScrobbleProvider,
        body: ScrobbleOptionsPayload,
    ) -> AppResult<()> {
        let state = &self.context;
        let existing = emby_db::repo::scrobble::get(&state.db, user_id, provider.as_str())
            .await?
            .ok_or_else(|| AppError::NotFound("Scrobble account is not connected".into()))?;

        let access = UserAccessContext::load(state.catalog_access(), user_id).await?;
        let visible_set: HashSet<i64> = access.visible_library_ids.iter().copied().collect();
        if body
            .excluded_library_ids
            .iter()
            .any(|id| id.trim().is_empty())
        {
            return Err(AppError::ValidationError(
                "Empty ID in ExcludedLibraryIds".into(),
            ));
        }
        // Status omits inaccessible libraries. Editing another option must
        // preserve those exclusions when library access is later restored.
        let mut resolved_excluded: Vec<i64> = existing
            .excluded_library_ids
            .iter()
            .copied()
            .filter(|id| !visible_set.contains(id))
            .collect();
        for (id, kind) in requested_libraries(&state.db, &body.excluded_library_ids).await? {
            if kind != "physical" {
                return Err(AppError::ValidationError(format!(
                    "Virtual library '{id}' cannot be used as a scrobble exclusion"
                )));
            }
            if !visible_set.contains(&id) {
                return Err(AppError::Forbidden(format!(
                    "User does not have access to library '{id}'"
                )));
            }
            resolved_excluded.push(id);
        }
        let update = ScrobbleAccountOptionsUpdate {
            enabled: body.enabled,
            scrobble_enabled: body.scrobble_enabled,
            sync_manual_playstate: body.sync_manual_playstate,
            sync_favorites: body.sync_favorites,
            sync_collection: body.sync_collection,
            import_watched_enabled: body.import_watched_enabled,
            import_playback_progress: body.import_playback_progress,
            skip_unwatched_import: body.skip_unwatched_import,
            excluded_library_ids: resolved_excluded,
        };

        let service = self.clone();
        self.context
            .jobs
            .run_owned(async move {
                // Let an in-flight single-use refresh finish before changing the version.
                let lock = service
                    .scrobble
                    .client
                    .account_locks
                    .lock_for((user_id, provider));
                let guard = lock.lock().await;
                emby_db::repo::scrobble::update_options(
                    &service.context.db,
                    user_id,
                    provider.as_str(),
                    existing.binding_version,
                    &update,
                )
                .await
                .map_err(|error| match error {
                    BindingWriteError::StaleBinding => AppError::StaleScrobbleBinding,
                    BindingWriteError::Database(error) => error.into(),
                })?;
                drop(guard);
                service
                    .scrobble
                    .reload_user(&service.context, user_id)
                    .await
            })
            .await
    }
}
