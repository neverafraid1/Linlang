//! Device registration reads and revocation.
use crate::{AppResult, runtime::SessionRegistry, sessions::SessionUpdates};
use emby_catalog::presentation::emby_date;
use emby_db::repo::devices;
use emby_media::transcode::TranscodeManager;
use serde_json::{Value, json};
use std::sync::Arc;
#[derive(Clone)]
pub struct Devices {
    db: emby_db::PgPool,
    jobs: crate::runtime::JobRuntime,
    session_cache: SessionRegistry,
    updates: Arc<SessionUpdates>,
    transcode_manager: Arc<TranscodeManager>,
}
impl crate::runtime::ServiceFactory {
    pub fn devices(
        &self,
        updates: Arc<SessionUpdates>,
        transcode_manager: Arc<TranscodeManager>,
    ) -> Devices {
        Devices {
            db: self.db.clone(),
            jobs: self.jobs.clone(),
            session_cache: self.session_cache.clone(),
            updates,
            transcode_manager,
        }
    }
}
fn device_icon_url(app_name: Option<&str>) -> Option<&'static str> {
    let app = app_name.unwrap_or("").to_ascii_lowercase();
    if app.contains("emby web") || app.contains("web") {
        Some("https://github.com/MediaBrowser/Emby.Resources/raw/master/images/devices/html5.png")
    } else {
        None
    }
}

fn device_ip_address(options: &Value) -> Option<String> {
    options
        .get("IpAddress")
        .and_then(|v| v.as_str())
        .filter(|v| !v.trim().is_empty())
        .map(str::to_string)
}

fn device_row_json(r: &emby_db::models::DeviceRow) -> Value {
    let mut item = json!({
        "Id": r.internal_id.to_string(),
        "ReportedDeviceId": r.id,
    });
    if let Some(obj) = item.as_object_mut() {
        if let Some(name) = r.custom_name.as_deref().or(r.name.as_deref()) {
            obj.insert("Name".into(), Value::String(name.into()));
        }
        if let Some(app_name) = r.app_name.as_deref() {
            obj.insert("AppName".into(), Value::String(app_name.into()));
        }
        if let Some(app_version) = r.app_version.as_deref() {
            obj.insert("AppVersion".into(), Value::String(app_version.into()));
        }
        if let Some(date) = r.date_last_activity {
            obj.insert("DateLastActivity".into(), Value::String(emby_date(date)));
        }
        if let Some(user_id) = r.last_user_id {
            obj.insert("LastUserId".into(), Value::String(user_id.to_string()));
        }
        if let Some(user_name) = r.last_user_name.as_deref() {
            obj.insert("LastUserName".into(), Value::String(user_name.into()));
        }
        if let Some(icon) = device_icon_url(r.app_name.as_deref()) {
            obj.insert("IconUrl".into(), Value::String(icon.into()));
        }
        if let Some(ip) = device_ip_address(&r.options) {
            obj.insert("IpAddress".into(), Value::String(ip));
        }
    }
    item
}

async fn session_device_info(state: &Devices, device_id: &str) -> AppResult<Option<Value>> {
    let row = emby_db::repo::sessions::get_latest_active_by_device(&state.db, device_id).await?;

    let Some(row) = row else {
        return Ok(None);
    };
    let mut item = json!({
        "Id": row.device_id,
        "ReportedDeviceId": row.device_id,
        "DateLastActivity": emby_date(row.last_activity_date),
    });
    if let Some(obj) = item.as_object_mut() {
        if let Some(name) = row.device_name.as_deref() {
            obj.insert("Name".into(), Value::String(name.into()));
        }
        if let Some(app_name) = row.client_name.as_deref() {
            obj.insert("AppName".into(), Value::String(app_name.into()));
        }
        if let Some(app_version) = row.app_version.or(row.client_version) {
            obj.insert("AppVersion".into(), Value::String(app_version));
        }
        if let Some(ip) = row.remote_end_point {
            obj.insert("IpAddress".into(), Value::String(ip));
        }
    }
    Ok(Some(item))
}

pub async fn list(state: &Devices, page: (usize, usize, bool)) -> AppResult<Value> {
    super::admin_page(
        &state.db,
        page,
        devices::list_page,
        devices::count_all,
        device_row_json,
    )
    .await
}

pub enum DeviceChange {
    Rename(Option<String>),
    Delete,
}

pub async fn change(state: Devices, id: String, action: DeviceChange) -> AppResult<bool> {
    state
        .jobs
        .clone()
        .run_owned(async move {
            let Some(device) = devices::find_by_identifier(&state.db, &id).await? else {
                return Ok(false);
            };
            match action {
                DeviceChange::Rename(name) => {
                    if device.custom_name == name {
                        return Ok(true);
                    }
                    let changed = devices::rename(&state.db, device.internal_id, name).await?;
                    if changed {
                        state.updates.invalidate();
                    }
                    Ok(changed)
                }
                DeviceChange::Delete => {
                    let tx = emby_db::begin_tx(&state.db).await?;
                    let Some(deleted_session_ids) =
                        devices::delete_returning_session_ids_tx(&tx, &device).await?
                    else {
                        tx.rollback().await?;
                        return Ok(false);
                    };
                    finish_delete(&state, &device.id, &deleted_session_ids, tx.commit().await).await
                }
            }
        })
        .await
}

// A lost COMMIT acknowledgement must not leave credentials, streams, transcodes,
// cached capabilities, or sockets live. This is reached only after deleting the
// exact registration and its sessions.
async fn finish_delete(
    state: &Devices,
    reported_id: &str,
    deleted_session_ids: &[String],
    commit: emby_db::DbResult<()>,
) -> AppResult<bool> {
    let mut revoked_ids = state
        .session_cache
        .remove_cached_device_sessions_returning_ids(reported_id);
    if !deleted_session_ids.is_empty() {
        state
            .session_cache
            .evict_cached_sessions_by_ids(deleted_session_ids)
            .await;
        for sid in deleted_session_ids {
            if !revoked_ids.iter().any(|existing| existing == sid) {
                revoked_ids.push(sid.clone());
            }
        }
    }
    state.transcode_manager.cancel_by_device(reported_id);
    for sid in &revoked_ids {
        state.transcode_manager.cancel_by_auth_session(sid);
    }
    state.updates.evict_sessions_capabilities(&revoked_ids);
    state
        .session_cache
        .remove_cached_device_disabled(reported_id)
        .await;
    state.updates.invalidate();
    commit?;
    Ok(true)
}

pub struct Options {
    pub custom_name: Option<String>,
}
pub async fn options(state: &Devices, id: &str) -> AppResult<Option<Options>> {
    Ok(devices::find_by_identifier(&state.db, id)
        .await?
        .map(|row| Options {
            custom_name: row.custom_name,
        }))
}
pub async fn info(state: &Devices, id: &str) -> AppResult<Option<Value>> {
    match devices::find_by_identifier(&state.db, id).await? {
        Some(row) => Ok(Some(device_row_json(&row))),
        None => session_device_info(state, id).await,
    }
}

#[cfg(test)]
#[tokio::test]
async fn lost_delete_ack_revokes_only_the_resolved_device_and_preserves_the_error() {
    use crate::{authentication::AuthenticatedUser, runtime::SessionCache};
    use tokio::sync::broadcast::error::TryRecvError;

    let state = crate::runtime::tests::test_state().devices(
        Arc::default(),
        Arc::new(TranscodeManager::new("ffmpeg", std::env::temp_dir())),
    );
    let cache = &state.session_cache;
    let user_id = uuid::Uuid::new_v4();
    for id in ["tv", "phone"] {
        cache.cache_device_disabled(id.into(), false).await;
        cache
            .cache_session(
                id.into(),
                SessionCache {
                    session_id: id.into(),
                    user_id,
                    user_name: None,
                    device_id: id.into(),
                    is_admin: false,
                    is_api_key: false,
                    client_name: None,
                    device_name: None,
                },
            )
            .await;
    }
    let make_auth = |id: &str| AuthenticatedUser {
        user_id,
        user_name: None,
        device_id: id.into(),
        token: id.into(),
        is_admin: false,
        is_api_key: false,
        client_name: None,
        session_id: id.into(),
    };
    let tv_auth = make_auth("tv");
    let phone_auth = make_auth("phone");
    let mut tv = cache.register_ws_connection("tv".into(), &tv_auth, "tv").1;
    let mut phone = cache
        .register_ws_connection("phone".into(), &phone_auth, "phone")
        .1;
    let mut tv_stream = cache
        .streams
        .reserve(&tv_auth, 0, 10, None)
        .unwrap()
        .unwrap();
    let mut phone_stream = cache
        .streams
        .reserve(&phone_auth, 0, 10, None)
        .unwrap()
        .unwrap();
    assert!(tv_stream.deliver());
    assert!(phone_stream.deliver());
    state
        .updates
        .cache_session_capabilities("tv", Arc::new(json!({"SupportsMediaControl": true})));
    state
        .updates
        .cache_session_capabilities("phone", Arc::new(json!({"SupportsMediaControl": true})));

    let failure = emby_db::DbError::IoError(std::io::ErrorKind::ConnectionReset.into());
    let result = finish_delete(&state, "tv", &["tv".to_string()], Err(failure)).await;
    assert!(matches!(
        result,
        Err(crate::AppError::IoError(e)) if e.kind() == std::io::ErrorKind::ConnectionReset
    ));
    assert!(cache.cached_session("tv").await.is_none());
    assert_eq!(cache.cached_device_disabled("tv").await, None);
    assert_eq!(tv.try_recv(), Err(TryRecvError::Closed));
    assert!(!tv_stream.deliver());
    assert!(state.updates.cached_session_capabilities("tv").is_none());
    assert!(cache.cached_session("phone").await.is_some());
    assert_eq!(cache.cached_device_disabled("phone").await, Some(false));
    assert_eq!(phone.try_recv(), Err(TryRecvError::Empty));
    assert!(phone_stream.deliver());
    assert!(state.updates.cached_session_capabilities("phone").is_some());
    assert_eq!(state.updates.generation(), 1);
}
