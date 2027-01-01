//! Notification configuration and the shared save/test validation path.
use super::telegram::config::{
    TelegramTarget, normalize_telegram_api_base_url, parse_telegram_options_from_request,
    validate_bot_token,
};
use super::*;
use crate::{AppError, AppResult, resource_ids::requested_libraries};
use emby_core::outbound::OutboundPolicy;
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
        rows.iter()
            .map(|row| row_to_notification_info(row, self.telegram_policy()))
            .collect()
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
                    return row_to_notification_info(&row, service.telegram_policy());
                }
                let saved = service
                    .persist_destination(entry.id, notifications::save(&service.db, &entry))
                    .await?;
                service.publish_change(entry.id, Some(&saved)).await?;
                row_to_notification_info(&saved, service.telegram_policy())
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

fn row_to_notification_info(
    row: &UserNotificationRow,
    telegram_policy: OutboundPolicy,
) -> AppResult<UserNotificationInfo> {
    let endpoint = NotificationEndpoint::from_row_with_policy(row, telegram_policy)?;
    let channel = match endpoint.target {
        EndpointTarget::Webhook(target) => {
            let mut custom_header_names: Vec<_> = target.custom_headers.into_keys().collect();
            custom_header_names.sort();
            UserNotificationInfo {
                options: HashMap::from([
                    ("Url".into(), target.url),
                    (
                        "EnableMultipartFormData".into(),
                        target.enable_multipart_form_data.to_string(),
                    ),
                ]),
                has_custom_headers: (!custom_header_names.is_empty()).then_some(true),
                custom_header_names,
                ..default_notification_info()
            }
        }
        EndpointTarget::Telegram(target) => UserNotificationInfo {
            options: target.to_stored_options().to_wire_options(),
            has_bot_token: Some(true),
            ..default_telegram_notification_info()
        },
    };
    Ok(UserNotificationInfo {
        friendly_name: row.friendly_name.clone(),
        id: Some(row.id.to_string()),
        enabled: row.enabled,
        user_ids: row
            .user_ids
            .iter()
            .map(|id| id.simple().to_string())
            .collect(),
        device_ids: row.device_ids.clone(),
        library_ids: row.library_ids.iter().map(ToString::to_string).collect(),
        event_ids: row.event_ids.clone(),
        user_id: row.user_id.map(|id| id.simple().to_string()),
        is_self_notification: row.is_self_notification,
        group_items: row.group_items,
        ..channel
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
    let existing = current
        .as_ref()
        .map(|row| NotificationEndpoint::from_row_with_policy(row, state.telegram_policy()))
        .transpose()?;
    let channel = resolve_channel_save_payload(body, existing.as_ref(), state.telegram_policy())?;
    validate_filters(body)?;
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

    let owner_user_id = resolve_owner(body, existing.as_ref(), actor)?;
    let id = id.unwrap_or_else(Uuid::new_v4);

    let friendly_name = match body.friendly_name.trim() {
        "" if channel.notifier_key == TELEGRAM_NOTIFIER_KEY => TELEGRAM_SERVICE_NAME,
        "" => "Webhook",
        name => name,
    }
    .to_owned();

    let entry = SaveUserNotification {
        id,
        expected_updated_at: existing.as_ref().map(|config| config.updated_at),
        notifier_key: channel.notifier_key.into(),
        friendly_name,
        enabled: body.enabled,
        user_id: owner_user_id,
        user_ids,
        device_ids,
        library_ids,
        event_ids,
        is_self_notification: body.is_self_notification,
        group_items: body.group_items,
        options: channel.options,
        custom_headers: channel.custom_headers,
    };
    Ok((entry, current))
}

fn resolve_owner(
    body: &UserNotificationInfo,
    existing: Option<&NotificationEndpoint>,
    actor: Uuid,
) -> AppResult<Option<Uuid>> {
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
            .and_then(|endpoint| endpoint.user_id)
            .or_else(|| (!actor.is_nil()).then_some(actor)),
    };
    if body.is_self_notification && owner_user_id.is_none() {
        return Err(AppError::ValidationError(
            "IsSelfNotification requires a valid UserId".into(),
        ));
    }
    Ok(owner_user_id)
}

fn validate_filters(body: &UserNotificationInfo) -> AppResult<()> {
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
    Ok(())
}

struct ChannelSavePayload {
    notifier_key: &'static str,
    options: Value,
    custom_headers: Value,
}

fn resolve_channel_save_payload(
    body: &UserNotificationInfo,
    existing: Option<&NotificationEndpoint>,
    telegram_policy: OutboundPolicy,
) -> AppResult<ChannelSavePayload> {
    let key = body.notifier_key.trim().to_ascii_lowercase();
    let notifier_key = match key.as_str() {
        "" | NOTIFIER_KEY => NOTIFIER_KEY,
        TELEGRAM_NOTIFIER_KEY => TELEGRAM_NOTIFIER_KEY,
        _ => return Err(AppError::ValidationError("Unsupported NotifierKey".into())),
    };
    if existing.is_some_and(|endpoint| endpoint.notifier_key() != notifier_key) {
        return Err(AppError::ValidationError(
            "Cannot change NotifierKey of an existing notification".into(),
        ));
    }
    if notifier_key == TELEGRAM_NOTIFIER_KEY {
        let saved = existing.and_then(|endpoint| endpoint.target.as_telegram());
        telegram_save_payload(body, saved, telegram_policy)
    } else {
        let saved = existing.and_then(|endpoint| endpoint.target.as_webhook());
        webhook_save_payload(body, saved)
    }
}

fn webhook_save_payload(
    body: &UserNotificationInfo,
    existing: Option<&WebhookTarget>,
) -> AppResult<ChannelSavePayload> {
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

    let headers = resolve_custom_headers(body, existing, url)?;
    Ok(ChannelSavePayload {
        notifier_key: NOTIFIER_KEY,
        options: serde_json::json!({
            "Url": url,
            "EnableMultipartFormData": enable_multipart.to_string(),
        }),
        custom_headers: serde_json::to_value(headers)
            .map_err(|error| AppError::InternalError(error.to_string()))?,
    })
}

fn telegram_save_payload(
    body: &UserNotificationInfo,
    existing: Option<&TelegramTarget>,
    policy: OutboundPolicy,
) -> AppResult<ChannelSavePayload> {
    if body.custom_headers.as_ref().is_some_and(|h| !h.is_empty()) {
        return Err(AppError::ValidationError(
            "Telegram notifications do not support CustomHeaders".into(),
        ));
    }
    if body.options.keys().any(|key| {
        ["BotToken", "bot_token", "bot-token"]
            .iter()
            .any(|name| key.eq_ignore_ascii_case(name))
    }) {
        return Err(AppError::ValidationError(
            "BotToken must not be passed in Options".into(),
        ));
    }
    let base = normalize_telegram_api_base_url(
        body.options.get("ApiBaseUrl").map(String::as_str),
        policy,
    )?;
    let token = match body
        .bot_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => validate_bot_token(raw)?,
        None => saved_telegram_token(existing, &base)?,
    };
    let target = parse_telegram_options_from_request(&body.options, token, policy)?;
    Ok(ChannelSavePayload {
        notifier_key: TELEGRAM_NOTIFIER_KEY,
        options: serde_json::to_value(target.to_stored_options()).map_err(|_| {
            AppError::InternalError("Cannot encode Telegram notification options".into())
        })?,
        custom_headers: serde_json::json!({}),
    })
}

fn saved_telegram_token(existing: Option<&TelegramTarget>, base: &str) -> AppResult<String> {
    let Some(saved) = existing else {
        return Err(AppError::ValidationError(
            "BotToken is required for Telegram notifications".into(),
        ));
    };
    if saved.api_base_url != base {
        return Err(AppError::ValidationError(
            "BotToken is required when changing Telegram ApiBaseUrl".into(),
        ));
    }
    Ok(saved.bot_token.clone())
}

async fn build_test_config(
    state: &WebhookService,
    actor: Uuid,
    body: &UserNotificationInfo,
) -> AppResult<NotificationEndpoint> {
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
    NotificationEndpoint::from_row_with_policy(&synthetic_row, state.telegram_policy())
}

fn resolve_custom_headers(
    body: &UserNotificationInfo,
    existing: Option<&WebhookTarget>,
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

#[cfg(test)]
mod tests {
    use super::*;

    const PUBLIC: OutboundPolicy = OutboundPolicy::PublicOnly;
    const TOKEN: &str = "123456789:AAH_fixture_token_string_123456";

    fn saved_telegram_row() -> AppResult<UserNotificationRow> {
        let mut body = default_telegram_notification_info();
        body.options.insert("ChatId".into(), "123".into());
        body.bot_token = Some(TOKEN.into());
        let channel = resolve_channel_save_payload(&body, None, PUBLIC)?;
        let now = chrono::Utc::now();
        Ok(UserNotificationRow {
            id: Uuid::new_v4(),
            notifier_key: channel.notifier_key.into(),
            friendly_name: "Telegram".into(),
            enabled: false,
            user_id: None,
            user_ids: vec![],
            device_ids: vec![],
            library_ids: vec![],
            event_ids: body.event_ids,
            is_self_notification: false,
            group_items: true,
            options: channel.options,
            custom_headers: channel.custom_headers,
            created_at: now,
            updated_at: now,
        })
    }

    #[test]
    fn telegram_edit_rejects_token_reuse_when_api_base_url_changes() -> AppResult<()> {
        let row = saved_telegram_row()?;
        let saved = NotificationEndpoint::from_row_with_policy(&row, PUBLIC)?;
        let mut body = row_to_notification_info(&row, PUBLIC)?;
        assert!(!body.enabled);
        assert!(body.bot_token.is_none());
        assert_eq!(body.has_bot_token, Some(true));
        assert!(!body.options.contains_key("BotToken"));
        for url in ["https://tg.example.com", "https://api.telegram.org/proxy"] {
            body.options.insert("ApiBaseUrl".into(), url.into());
            assert!(matches!(
                resolve_channel_save_payload(&body, Some(&saved), PUBLIC),
                Err(AppError::ValidationError(reason))
                    if reason == "BotToken is required when changing Telegram ApiBaseUrl"
            ));
        }
        body.options
            .insert("ApiBaseUrl".into(), "https://api.telegram.org/".into());
        let edit = resolve_channel_save_payload(&body, Some(&saved), PUBLIC)?;
        assert!(edit.options["BotToken"] == TOKEN);
        assert_eq!(edit.options["ApiBaseUrl"], "https://api.telegram.org");
        Ok(())
    }

    #[test]
    fn telegram_edit_rejects_notifier_key_switch() -> AppResult<()> {
        let telegram = NotificationEndpoint::from_row_with_policy(&saved_telegram_row()?, PUBLIC)?;
        let webhook = dispatcher::sample_config();
        for (existing, key) in [(webhook, TELEGRAM_NOTIFIER_KEY), (telegram, NOTIFIER_KEY)] {
            let mut body = default_notification_info();
            body.notifier_key = key.into();
            assert!(matches!(
                resolve_channel_save_payload(&body, Some(&existing), PUBLIC),
                Err(AppError::ValidationError(reason))
                    if reason == "Cannot change NotifierKey of an existing notification"
            ));
        }
        Ok(())
    }

    #[test]
    fn telegram_rejects_nested_credentials_and_custom_headers() {
        for key in ["BotToken", "BOT_TOKEN", "bot-token"] {
            let mut body = default_telegram_notification_info();
            body.options.insert(key.into(), TOKEN.into());
            assert!(matches!(
                resolve_channel_save_payload(&body, None, PUBLIC),
                Err(AppError::ValidationError(reason))
                    if reason == "BotToken must not be passed in Options"
            ));
        }
        let mut body = default_telegram_notification_info();
        body.custom_headers = Some(HashMap::from([("X-Test".into(), "value".into())]));
        assert!(matches!(
            resolve_channel_save_payload(&body, None, PUBLIC),
            Err(AppError::ValidationError(reason)) if reason.contains("CustomHeaders")
        ));
    }
}
