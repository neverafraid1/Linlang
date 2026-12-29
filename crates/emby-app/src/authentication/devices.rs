//! Device registration reads and revocation.
use crate::{AppResult, runtime::SessionRegistry, sessions::SessionUpdates};
use emby_catalog::presentation::emby_date;
pub use emby_db::repo::devices::DeviceChange;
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
        emby_db::repo::devices::count_all(&state.db).await?.max(0) as usize
    } else {
        0
    };
    let rows =
        emby_db::repo::devices::list_page(&state.db, start as i64, page_limit as i64).await?;

    let items: Vec<Value> = rows.iter().map(device_row_json).collect();
    let total_record_count = if reports_total && start < total_count {
        total_count
    } else {
        0
    };
    Ok(json!({ "Items": items, "TotalRecordCount": total_record_count }))
}
pub async fn change(state: Devices, id: String, action: DeviceChange) -> AppResult<bool> {
    state
        .jobs
        .clone()
        .run_owned(async move {
            let deleting = matches!(action, DeviceChange::Delete);
            let Some(reported_id) = emby_db::repo::devices::change(&state.db, &id, action).await?
            else {
                return Ok(false);
            };
            if deleting {
                state
                    .session_cache
                    .remove_cached_device_sessions(&reported_id)
                    .await;
                state.transcode_manager.cancel_by_device(&reported_id);
                state
                    .session_cache
                    .remove_cached_device_disabled(&reported_id)
                    .await;
            }
            state.updates.invalidate();
            Ok(true)
        })
        .await
}

pub struct Options {
    pub custom_name: Option<String>,
}
pub async fn options(state: &Devices, id: &str) -> AppResult<Option<Options>> {
    Ok(emby_db::repo::devices::find_by_identifier(&state.db, id)
        .await?
        .map(|row| Options {
            custom_name: row.custom_name,
        }))
}
pub async fn info(state: &Devices, id: &str) -> AppResult<Option<Value>> {
    match emby_db::repo::devices::find_by_identifier(&state.db, id).await? {
        Some(row) => Ok(Some(device_row_json(&row))),
        None => session_device_info(state, id).await,
    }
}
