//! Account administration shares authorization and observer state with background sync.
use super::{ScrobbleContext, ScrobbleProvider, ScrobbleState};
use crate::{AppError, AppResult, access::UserAccessContext, resource_ids::parse_media_id};
use emby_core::state::MediaResourceKind;
use emby_db::repo::scrobble::{BindingWriteError, ScrobbleAccountOptionsUpdate};
use emby_dto::admin::{
    ScrobbleAvailableLibrary, ScrobbleOptionsPayload, ScrobbleProviderId, ScrobbleStatus,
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
    pub async fn disconnect(&self, user_id: Uuid, provider: ScrobbleProvider) -> AppResult<()> {
        let state = &self.context;
        let existing_token = {
            let lock = self
                .scrobble
                .client
                .account_locks
                .lock_for((user_id, provider));
            let _guard = lock.lock().await;
            let token = emby_db::repo::scrobble::delete_returning_token(
                &state.db,
                user_id,
                provider.as_str(),
            )
            .await?;
            self.scrobble.client.clear_pending_flow(user_id, provider);
            token
        };

        if let Err(err) = self.scrobble.reload(state).await {
            tracing::warn!(%err, "Failed to reload scrobble cache after disconnect");
        }
        if let Some(token) = existing_token {
            self.scrobble
                .client
                .revoke_token_best_effort(state, provider, &token)
                .await;
        }
        self.scrobble
            .push_log(user_id, provider, "oauth.disconnect", true, "已断开连接");
        Ok(())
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
        let mut resolved_excluded: Vec<i64> = Vec::new();
        for raw_id in &body.excluded_library_ids {
            let trimmed = raw_id.trim();
            if trimmed.is_empty() {
                continue;
            }
            let id = parse_media_id(trimmed).ok_or_else(|| {
                AppError::ValidationError(format!("Unknown library ID '{trimmed}'"))
            })?;
            let kind = crate::resource_ids::resource_kind(&state.db, &state.media_cache, id)
                .await?
                .ok_or_else(|| {
                    AppError::ValidationError(format!("Unknown library ID '{trimmed}'"))
                })?;
            if kind != MediaResourceKind::Library {
                return Err(AppError::ValidationError(format!(
                    "Resource '{trimmed}' is not a library"
                )));
            }
            if emby_db::repo::libraries::get_by_id(&state.db, id)
                .await?
                .is_some_and(|lib| lib.is_virtual())
            {
                return Err(AppError::ValidationError(format!(
                    "Virtual library '{trimmed}' cannot be used as a scrobble exclusion"
                )));
            }
            if !visible_set.contains(&id) {
                return Err(AppError::Forbidden(format!(
                    "User does not have access to library '{trimmed}'"
                )));
            }
            if !resolved_excluded.contains(&id) {
                resolved_excluded.push(id);
            }
        }
        resolved_excluded.sort();

        let mut old_excluded = existing.excluded_library_ids.clone();
        old_excluded.sort();
        let reset_cursors = old_excluded != resolved_excluded
            || (!existing.import_watched_enabled && body.import_watched_enabled)
            || (!existing.import_playback_progress && body.import_playback_progress)
            || (existing.skip_unwatched_import && !body.skip_unwatched_import);

        let update = ScrobbleAccountOptionsUpdate {
            enabled: body.enabled,
            scrobble_enabled: body.scrobble_enabled,
            sync_manual_playstate: body.sync_manual_playstate,
            sync_favorites: body.sync_favorites,
            sync_collection: provider.supports_collection() && body.sync_collection,
            import_watched_enabled: body.import_watched_enabled,
            import_playback_progress: body.import_playback_progress,
            skip_unwatched_import: body.skip_unwatched_import,
            excluded_library_ids: resolved_excluded,
        };

        // Let an in-flight single-use refresh finish before changing the version.
        let lock = self
            .scrobble
            .client
            .account_locks
            .lock_for((user_id, provider));
        let guard = lock.lock().await;
        emby_db::repo::scrobble::update_options(
            &state.db,
            user_id,
            provider.as_str(),
            existing.binding_version,
            &update,
            reset_cursors,
        )
        .await
        .map_err(|error| match error {
            BindingWriteError::StaleBinding => AppError::StaleScrobbleBinding,
            BindingWriteError::Database(error) => error.into(),
        })?;
        drop(guard);
        self.scrobble.reload(state).await?;

        Ok(())
    }
}
