//! Notification configuration and the shared save/test validation path.
use super::*;
use crate::{AppError, AppResult, resource_ids::requested_libraries};
use emby_db::{
    models::UserNotificationRow,
    repo::notifications::{self, SaveUserNotification},
};
use serde_json::Value;
use std::{collections::HashMap, sync::Arc};
use uuid::Uuid;
impl WebhookService {
    pub async fn configured(&self, user: Option<Uuid>) -> AppResult<Vec<UserNotificationInfo>> {
        let rows = match user {
            Some(id) => notifications::list_by_user(&self.db, id).await?,
            None => notifications::list_all(&self.db).await?,
        };
        rows.iter().map(row_to_notification_info).collect()
    }
    pub async fn save(
        self: &Arc<Self>,
        actor: Uuid,
        body: &UserNotificationInfo,
    ) -> AppResult<UserNotificationInfo> {
        let service = Arc::clone(self);
        let body = body.clone();
        self.jobs
            .run_owned(async move {
                let _owner = service.begin_publication().await?;
                let (entry, current) = build_save_entry(&service, actor, &body).await?;
                if let Some(row) = current.filter(|row| unchanged(&entry, row)) {
                    service.ensure_published(&row).await?;
                    return row_to_notification_info(&row);
                }
                let saved = service
                    .persist_destination(entry.id, notifications::save(&service.db, &entry))
                    .await?;
                service.publish_change(entry.id, Some(&saved)).await?;
                row_to_notification_info(&saved)
            })
            .await
    }
    pub async fn delete(self: &Arc<Self>, id: Uuid) -> AppResult<()> {
        let service = Arc::clone(self);
        self.jobs
            .run_owned(async move {
                let _owner = service.begin_publication().await?;
                service
                    .persist_destination(id, notifications::delete(&service.db, id))
                    .await?;
                service.publish_change(id, None).await
            })
            .await
    }
    pub async fn test(
        &self,
        actor: Uuid,
        body: &UserNotificationInfo,
    ) -> AppResult<WebhookTestResult> {
        let Ok(_slot) = self.test_slots.try_acquire() else {
            return Ok(dispatcher::webhook_test_failure(
                "Webhook test capacity exhausted".into(),
            ));
        };
        let config = build_test_config(self, actor, body).await?;
        Ok(self.send_test(&config).await)
    }
}
fn row_to_notification_info(row: &UserNotificationRow) -> AppResult<UserNotificationInfo> {
    let config = WebhookConfig::from_row(row)?;
    let options = HashMap::from([
        ("Url".to_string(), config.url),
        (
            "EnableMultipartFormData".to_string(),
            config.enable_multipart_form_data.to_string(),
        ),
    ]);
    let mut custom_header_names: Vec<String> = config.custom_headers.into_keys().collect();
    custom_header_names.sort();
    let has_custom_headers = (!custom_header_names.is_empty()).then_some(true);

    let library_ids = row.library_ids.iter().map(ToString::to_string).collect();

    Ok(UserNotificationInfo {
        notifier_key: row.notifier_key.clone(),
        setup_module_url: Some(SETUP_MODULE_URL.to_string()),
        service_name: Some(SERVICE_NAME.to_string()),
        plugin_id: Some(WEBHOOK_PLUGIN_ID.to_string()),
        friendly_name: row.friendly_name.clone(),
        id: Some(row.id.to_string()),
        enabled: row.enabled,
        user_ids: row
            .user_ids
            .iter()
            .map(|id| id.simple().to_string())
            .collect(),
        device_ids: row.device_ids.clone(),
        library_ids,
        event_ids: row.event_ids.clone(),
        user_id: row.user_id.map(|id| id.simple().to_string()),
        is_self_notification: row.is_self_notification,
        group_items: row.group_items,
        options,
        bot_token: None,
        has_bot_token: None,
        custom_headers: None,
        clear_custom_headers: None,
        has_custom_headers,
        custom_header_names,
    })
}

fn unchanged(entry: &SaveUserNotification, row: &UserNotificationRow) -> bool {
    entry.notifier_key == row.notifier_key
        && entry.friendly_name == row.friendly_name
        && entry.enabled == row.enabled
        && entry.user_id == row.user_id
        && entry.user_ids == row.user_ids
        && entry.device_ids == row.device_ids
        && entry.library_ids == row.library_ids
        && entry.event_ids == row.event_ids
        && entry.is_self_notification == row.is_self_notification
        && entry.group_items == row.group_items
        && entry.options == row.options
        && entry.custom_headers == row.custom_headers
}

async fn build_save_entry(
    state: &WebhookService,
    actor: Uuid,
    body: &UserNotificationInfo,
) -> AppResult<(SaveUserNotification, Option<UserNotificationRow>)> {
    let id = body
        .id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(Uuid::parse_str)
        .transpose()
        .map_err(|_| AppError::ValidationError("Invalid notification Id".into()))?;
    let current = match id {
        Some(id) => {
            let row = notifications::get_by_id(&state.db, id)
                .await?
                .ok_or_else(|| AppError::NotFound(format!("Webhook {id}")))?;
            Some(row)
        }
        None => None,
    };
    let existing = current.as_ref().map(WebhookConfig::from_row).transpose()?;
    let notifier_key = if body.notifier_key.trim().is_empty() {
        NOTIFIER_KEY.to_string()
    } else {
        body.notifier_key.trim().to_ascii_lowercase()
    };
    if notifier_key != NOTIFIER_KEY {
        return Err(AppError::ValidationError(format!(
            "Unsupported NotifierKey '{notifier_key}'"
        )));
    }

    let url = body
        .options
        .get("Url")
        .or_else(|| body.options.get("url"))
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| AppError::ValidationError("Options.Url is required".into()))?;
    validate_webhook_url(url).map_err(AppError::ValidationError)?;

    let enable_multipart = match body
        .options
        .get("EnableMultipartFormData")
        .or_else(|| body.options.get("enableMultipartFormData"))
        .map(|v| v.trim())
    {
        None => true,
        Some(v) if v.eq_ignore_ascii_case("true") => true,
        Some(v) if v.eq_ignore_ascii_case("false") => false,
        Some(_) => {
            return Err(AppError::ValidationError(
                "Invalid EnableMultipartFormData".into(),
            ));
        }
    };

    let mut clean_options = serde_json::Map::new();
    clean_options.insert("Url".into(), Value::String(url.to_string()));
    clean_options.insert(
        "EnableMultipartFormData".into(),
        Value::String(if enable_multipart { "true" } else { "false" }.to_string()),
    );

    let custom_headers_map = resolve_custom_headers(body, existing.as_ref(), url)?;
    let custom_headers_json = serde_json::to_value(&custom_headers_map)
        .map_err(|e| AppError::InternalError(e.to_string()))?;

    // An empty filter means all subscribers. Never widen a malformed scope to all.
    for (field, values) in [
        ("UserIds", &body.user_ids),
        ("LibraryIds", &body.library_ids),
        ("DeviceIds", &body.device_ids),
        ("EventIds", &body.event_ids),
    ] {
        if values.iter().any(|id| id.trim().is_empty()) {
            return Err(AppError::ValidationError(format!("Empty ID in {field}")));
        }
    }
    let user_ids = parse_uuid_list(&body.user_ids, "UserIds")?;
    let library_ids = requested_libraries(&state.db, &body.library_ids)
        .await?
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    let device_ids: Vec<String> = body
        .device_ids
        .iter()
        .map(|v| v.trim().to_string())
        .collect();
    let event_ids: Vec<String> = body
        .event_ids
        .iter()
        .map(|v| v.trim().to_ascii_lowercase())
        .collect();

    let owner_user_id = match body
        .user_id
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        Some(raw) => Some(
            Uuid::parse_str(raw).map_err(|_| AppError::ValidationError("Invalid UserId".into()))?,
        ),
        None => existing
            .as_ref()
            .and_then(|row| row.user_id)
            .or_else(|| (!actor.is_nil()).then_some(actor)),
    };
    if body.is_self_notification && owner_user_id.is_none() {
        return Err(AppError::ValidationError(
            "IsSelfNotification requires a valid UserId".into(),
        ));
    }

    let id = id.unwrap_or_else(Uuid::new_v4);

    let friendly_name = if body.friendly_name.trim().is_empty() {
        "Webhook".to_string()
    } else {
        body.friendly_name.trim().to_string()
    };

    let entry = SaveUserNotification {
        id,
        expected_updated_at: existing.as_ref().map(|config| config.updated_at),
        notifier_key,
        friendly_name,
        enabled: body.enabled,
        user_id: owner_user_id,
        user_ids,
        device_ids,
        library_ids,
        event_ids,
        is_self_notification: body.is_self_notification,
        group_items: body.group_items,
        options: Value::Object(clean_options),
        custom_headers: custom_headers_json,
    };
    Ok((entry, current))
}

async fn build_test_config(
    state: &WebhookService,
    actor: Uuid,
    body: &UserNotificationInfo,
) -> AppResult<WebhookConfig> {
    let (entry, _) = build_save_entry(state, actor, body).await?;
    let synthetic_row = UserNotificationRow {
        id: entry.id,
        notifier_key: entry.notifier_key,
        friendly_name: entry.friendly_name,
        enabled: true,
        user_id: entry.user_id,
        user_ids: entry.user_ids,
        device_ids: entry.device_ids,
        library_ids: entry.library_ids,
        event_ids: entry.event_ids,
        is_self_notification: entry.is_self_notification,
        group_items: entry.group_items,
        options: entry.options,
        custom_headers: entry.custom_headers,
        created_at: chrono::Utc::now(),
        updated_at: chrono::Utc::now(),
    };
    WebhookConfig::from_row(&synthetic_row)
}

fn resolve_custom_headers(
    body: &UserNotificationInfo,
    existing: Option<&WebhookConfig>,
    url: &str,
) -> AppResult<HashMap<String, String>> {
    if body.clear_custom_headers == Some(true) {
        return Ok(HashMap::new());
    }
    if let Some(incoming) = body.custom_headers.as_ref() {
        return validate_custom_headers(incoming).map_err(AppError::ValidationError);
    }
    let Some(config) = existing else {
        return Ok(HashMap::new());
    };
    if config.url != url && !config.custom_headers.is_empty() {
        return Err(AppError::ValidationError(
            "Clear or replace custom headers when changing the webhook URL".into(),
        ));
    }
    Ok(config.custom_headers.clone())
}

fn parse_uuid_list(values: &[String], field: &str) -> AppResult<Vec<Uuid>> {
    let mut parsed = Vec::with_capacity(values.len());
    for raw in values {
        let trimmed = raw.trim();
        let id = Uuid::parse_str(trimmed)
            .map_err(|_| AppError::ValidationError(format!("Invalid UUID in {field}")))?;
        if !parsed.contains(&id) {
            parsed.push(id);
        }
    }
    Ok(parsed)
}
