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
    let db = state.db.clone();
    let cache = state.session_cache.clone();
    let reference = key.to_owned();
    state
        .jobs
        .run_owned(async move {
            if let Some(token) =
                emby_db::repo::api_keys::token_for_revocation(&db, &reference).await?
            {
                let result = emby_db::repo::api_keys::delete_by_key(&db, &token).await;
                // A lost commit acknowledgement can still mean the key is gone.
                if !matches!(result, Ok(0)) {
                    cache.remove_cached_session(&token).await;
                }
                result?;
            }
            Ok(())
        })
        .await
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
