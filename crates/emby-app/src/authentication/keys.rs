//! API keys and eviction of all per-device sessions on revocation.
use super::Accounts;
use crate::{AppResult, sessions::stable_numeric_id, types::EMBY_COMPAT_VERSION};
use emby_catalog::presentation::emby_date;
use serde_json::{Value, json};

pub async fn list(
    state: &Accounts,
    (start, page_limit, reports_total): (usize, usize, bool),
) -> AppResult<Value> {
    let total = if reports_total {
        emby_db::repo::api_keys::count_all(&state.db).await?.max(0) as usize
    } else {
        0
    };
    let rows =
        emby_db::repo::api_keys::list_page(&state.db, start as i64, page_limit as i64).await?;
    let items: Vec<Value> = rows.iter().map(|row| api_key_to_json(state, row)).collect();
    let total = if reports_total && start < total {
        total
    } else {
        0
    };
    Ok(json!({ "Items": items, "TotalRecordCount": total }))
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
pub async fn delete(state: &Accounts, key: &str) -> AppResult<()> {
    let deleted = emby_db::repo::api_keys::delete_by_key(&state.db, key).await?;
    if deleted == 0 {
        delete_api_key_by_numeric_id(state, key).await?;
    } else {
        state.session_cache.remove_cached_session(key).await;
    }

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
        "UserId": 0,
        "DateCreated": emby_date(row.created_at),
        "IsActive": true,
    });
    if let Some(last_used_at) = row.last_used_at {
        value["DateLastActivity"] = json!(emby_date(last_used_at));
    }
    value
}

async fn delete_api_key_by_numeric_id(state: &Accounts, id: &str) -> AppResult<()> {
    let Ok(id) = id.parse::<i64>() else {
        return Ok(());
    };
    let deleted_keys = emby_db::repo::api_keys::delete_by_id(&state.db, id).await?;
    for key in deleted_keys {
        state.session_cache.remove_cached_session(&key).await;
    }
    Ok(())
}
