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

pub async fn list(
    state: &Devices,
    (start, page_limit, reports_total): (usize, usize, bool),
) -> AppResult<Value> {
    let total_count = if reports_total {
        devices::count_all(&state.db).await?.max(0) as usize
    } else {
        0
    };
    let rows = devices::list_page(&state.db, start as i64, page_limit as i64).await?;

    let items: Vec<Value> = rows.iter().map(device_row_json).collect();
    let total_record_count = if reports_total && start < total_count {
        total_count
    } else {
        0
    };
    Ok(json!({ "Items": items, "TotalRecordCount": total_record_count }))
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
                    let changed = devices::rename(&state.db, device.internal_id, name).await?;
                    if changed {
                        state.updates.invalidate();
                    }
                    Ok(changed)
                }
                DeviceChange::Delete => {
                    let tx = emby_db::begin_tx(&state.db).await?;
                    if !devices::delete_tx(&tx, &device).await? {
                        tx.rollback().await?;
                        return Ok(false);
                    }
                    finish_delete(&state, &device.id, tx.commit().await).await
                }
            }
        })
        .await
}

// A lost COMMIT acknowledgement must not leave credentials or sockets live.
// This is reached only after deleting the exact registration and its sessions.
async fn finish_delete(
    state: &Devices,
    reported_id: &str,
    commit: emby_db::DbResult<()>,
) -> AppResult<bool> {
    state
        .session_cache
        .remove_cached_device_sessions(reported_id);
    state.transcode_manager.cancel_by_device(reported_id);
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
    let socket = |id: &str| {
        let auth = AuthenticatedUser {
            user_id,
            user_name: None,
            device_id: id.into(),
            token: id.into(),
            is_admin: false,
            is_api_key: false,
            client_name: None,
            session_id: id.into(),
        };
        cache.register_ws_connection(id.into(), &auth, id).1
    };
    let mut tv = socket("tv");
    let mut phone = socket("phone");
    let failure = emby_db::DbError::IoError(std::io::ErrorKind::ConnectionReset.into());
    let result = finish_delete(&state, "tv", Err(failure)).await;
    assert!(matches!(
        result,
        Err(crate::AppError::IoError(e)) if e.kind() == std::io::ErrorKind::ConnectionReset
    ));
    assert!(cache.cached_session("tv").await.is_none());
    assert_eq!(cache.cached_device_disabled("tv").await, None);
    assert_eq!(tv.try_recv(), Err(TryRecvError::Closed));
    assert!(cache.cached_session("phone").await.is_some());
    assert_eq!(cache.cached_device_disabled("phone").await, Some(false));
    assert_eq!(phone.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(state.updates.generation(), 1);
}
