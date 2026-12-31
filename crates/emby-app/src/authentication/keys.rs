//! API keys and eviction of all per-device sessions on revocation.
use super::Accounts;
use crate::{
    AppResult,
    sessions::{SessionUpdates, stable_numeric_id},
    types::EMBY_COMPAT_VERSION,
};
use emby_catalog::presentation::emby_date;
use emby_media::transcode::TranscodeManager;
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Clone)]
pub struct AuthKeys {
    accounts: Accounts,
    updates: Arc<SessionUpdates>,
    transcode_manager: Arc<TranscodeManager>,
}

impl crate::runtime::ServiceFactory {
    pub fn auth_keys(
        &self,
        updates: Arc<SessionUpdates>,
        transcode_manager: Arc<TranscodeManager>,
    ) -> AuthKeys {
        AuthKeys {
            accounts: self.accounts(),
            updates,
            transcode_manager,
        }
    }
}

pub async fn list(state: &Accounts, page: (usize, usize, bool)) -> AppResult<Value> {
    super::admin_page(
        &state.db,
        page,
        emby_db::repo::api_keys::list_page,
        emby_db::repo::api_keys::count_all,
        |row| api_key_to_json(state, row),
    )
    .await
}
pub async fn create(state: &Accounts, name: String, ip_address: String) -> AppResult<()> {
    let key = uuid::Uuid::new_v4().simple().to_string();
    let server_name = state
        .runtime_config
        .read()
        .await
        .server_name
        .clone()
        .unwrap_or_else(|| emby_core::config::DEFAULT_SERVER_NAME.to_string());
    emby_db::repo::api_keys::insert(
        &state.db,
        &key,
        &name,
        EMBY_COMPAT_VERSION,
        &state.server_id,
        stable_numeric_id(&state.server_id),
        &server_name,
        &ip_address,
    )
    .await?;

    Ok(())
}
pub async fn delete(state: &AuthKeys, key: &str) -> AppResult<()> {
    let state = state.clone();
    let reference = key.to_owned();
    state
        .accounts
        .jobs
        .clone()
        .run_owned(async move {
            if let Some(token) =
                emby_db::repo::api_keys::token_for_revocation(&state.accounts.db, &reference)
                    .await?
            {
                let tx = emby_db::begin_tx(&state.accounts.db).await?;
                let Some(deleted_session_ids) =
                    emby_db::repo::api_keys::delete_by_key_tx(&tx, &token).await?
                else {
                    tx.rollback().await?;
                    return Ok(());
                };
                finish_delete(&state, &token, &deleted_session_ids, tx.commit().await).await?;
            }
            Ok(())
        })
        .await
}

// A lost COMMIT acknowledgement can still mean the API key and its cascaded
// sessions are gone. Always revoke cached sessions, active streams, sockets,
// transcodes, and cached capabilities before surfacing the commit error.
async fn finish_delete(
    state: &AuthKeys,
    token: &str,
    deleted_session_ids: &[String],
    commit: emby_db::DbResult<()>,
) -> AppResult<()> {
    let mut revoked_ids = state
        .accounts
        .session_cache
        .remove_cached_session_returning_ids(token)
        .await;
    if !deleted_session_ids.is_empty() {
        state
            .accounts
            .session_cache
            .evict_cached_sessions_by_ids(deleted_session_ids)
            .await;
        for sid in deleted_session_ids {
            if !revoked_ids.iter().any(|existing| existing == sid) {
                revoked_ids.push(sid.clone());
            }
        }
    }
    for sid in &revoked_ids {
        state.transcode_manager.cancel_by_auth_session(sid);
    }
    state.updates.evict_sessions_capabilities(&revoked_ids);
    state.updates.invalidate();
    commit?;
    Ok(())
}

fn api_key_to_json(state: &Accounts, row: &emby_db::models::ApiKeyRow) -> Value {
    let mut value = json!({
        "Id": row.id,
        "AccessToken": row.key,
        "ReportedDeviceId": row.reported_device_id.clone().unwrap_or_else(|| state.server_id.clone()),
        "DeviceId": row.device_id.unwrap_or_else(|| stable_numeric_id(&state.server_id)),
        "AppName": row.name.clone(),
        "AppVersion": row.app_version.clone(),
        "IpAddress": row.ip_address.clone(),
        "DeviceName": row.device_name.clone().unwrap_or_else(|| emby_core::config::DEFAULT_SERVER_NAME.to_string()),
        "UserId": row.user_id.map(|id| json!(id.simple().to_string())).unwrap_or(json!(0)),
        "DateCreated": emby_date(row.created_at),
        "IsActive": true,
    });
    if let Some(last_used_at) = row.last_used_at {
        value["DateLastActivity"] = json!(emby_date(last_used_at));
    }
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{authentication::AuthenticatedUser, runtime::SessionCache};
    use tokio::sync::broadcast::error::TryRecvError;

    #[tokio::test]
    async fn delete_api_key_revokes_sessions_streams_ws_capabilities_and_invalidates_updates() {
        let state = crate::runtime::tests::test_state().auth_keys(
            Arc::default(),
            Arc::new(TranscodeManager::new("ffmpeg", std::env::temp_dir())),
        );
        let cache = &state.accounts.session_cache;
        let user_id = uuid::Uuid::new_v4();

        for (device_id, session_id) in [("dev-a", "sid-a"), ("dev-b", "sid-b")] {
            cache
                .cache_api_key_session(
                    "api-key-secret".into(),
                    device_id.into(),
                    SessionCache {
                        session_id: session_id.into(),
                        user_id,
                        user_name: None,
                        device_id: device_id.into(),
                        is_admin: true,
                        is_api_key: true,
                        client_name: None,
                        device_name: None,
                    },
                )
                .await;
            state
                .updates
                .cache_session_capabilities(session_id, Arc::new(json!({"SupportsSync": true})));
        }
        cache
            .cache_session(
                "other-token".into(),
                SessionCache {
                    session_id: "sid-other".into(),
                    user_id,
                    user_name: None,
                    device_id: "dev-other".into(),
                    is_admin: false,
                    is_api_key: false,
                    client_name: None,
                    device_name: None,
                },
            )
            .await;
        state
            .updates
            .cache_session_capabilities("sid-other", Arc::new(json!({"SupportsSync": true})));

        let auth_a = AuthenticatedUser {
            user_id,
            user_name: None,
            device_id: "dev-a".into(),
            token: "api-key-secret".into(),
            is_admin: true,
            is_api_key: true,
            client_name: None,
            session_id: "sid-a".into(),
        };
        let auth_b = AuthenticatedUser {
            device_id: "dev-b".into(),
            session_id: "sid-b".into(),
            ..auth_a.clone()
        };
        let auth_other = AuthenticatedUser {
            device_id: "dev-other".into(),
            token: "other-token".into(),
            is_admin: false,
            is_api_key: false,
            session_id: "sid-other".into(),
            ..auth_a.clone()
        };

        let mut ws_a = cache
            .register_ws_connection("sid-a".into(), &auth_a, "dev-a")
            .1;
        let mut ws_b = cache
            .register_ws_connection("sid-b".into(), &auth_b, "dev-b")
            .1;
        let mut ws_other = cache
            .register_ws_connection("sid-other".into(), &auth_other, "dev-other")
            .1;

        let mut stream_a = cache
            .streams
            .reserve(&auth_a, 0, 99, None)
            .unwrap()
            .unwrap();
        let mut stream_other = cache
            .streams
            .reserve(&auth_other, 0, 99, None)
            .unwrap()
            .unwrap();
        assert!(stream_a.deliver());
        assert!(stream_other.deliver());

        let failure = emby_db::DbError::IoError(std::io::ErrorKind::ConnectionReset.into());
        let result = finish_delete(
            &state,
            "api-key-secret",
            &["sid-a".to_string(), "sid-b".to_string()],
            Err(failure),
        )
        .await;
        assert!(matches!(
            result,
            Err(crate::AppError::IoError(e)) if e.kind() == std::io::ErrorKind::ConnectionReset
        ));

        assert!(
            cache
                .cached_api_key_session("api-key-secret", "dev-a")
                .await
                .is_none()
        );
        assert!(
            cache
                .cached_api_key_session("api-key-secret", "dev-b")
                .await
                .is_none()
        );
        assert_eq!(ws_a.try_recv(), Err(TryRecvError::Closed));
        assert_eq!(ws_b.try_recv(), Err(TryRecvError::Closed));
        assert!(!stream_a.deliver());
        assert!(state.updates.cached_session_capabilities("sid-a").is_none());
        assert!(state.updates.cached_session_capabilities("sid-b").is_none());
        assert_eq!(state.updates.generation(), 1);

        assert!(cache.cached_session("other-token").await.is_some());
        assert_eq!(ws_other.try_recv(), Err(TryRecvError::Empty));
        assert!(stream_other.deliver());
        assert!(
            state
                .updates
                .cached_session_capabilities("sid-other")
                .is_some()
        );
    }
}
