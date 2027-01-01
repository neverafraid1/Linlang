//! Emby 4.10 notification catalog, plugin identifiers, and configuration DTOs.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use super::telegram::config::{
    DEFAULT_BULK_DIGEST_THRESHOLD, DEFAULT_DEBOUNCE_SECONDS, DEFAULT_EDIT_WINDOW_MINUTES,
    DEFAULT_MAX_BATCH_SECONDS, DEFAULT_TELEGRAM_API_BASE_URL, TelegramImageMode,
};
use crate::{AppError, AppResult};

pub const NOTIFIER_KEY: &str = "webhooks";
pub const WEBHOOK_PLUGIN_ID: &str = "85a7b1d4-fbda-4e85-a0a2-ac303c9946a4";
pub const SERVICE_NAME: &str = "Webhooks";
pub const SETUP_MODULE_URL: &str = "web/configurationpage?name=webhookeditorjs";
pub const TELEGRAM_NOTIFIER_KEY: &str = "telegram";
pub const TELEGRAM_PLUGIN_ID: &str = "f4b9e6a2-7c31-4d8e-9a52-1b6e4c8d3f01";
pub const TELEGRAM_SERVICE_NAME: &str = "Telegram";
pub const TELEGRAM_SETUP_MODULE_URL: &str = "web/configurationpage?name=telegrameditorjs";
pub const DEFAULT_SERVER_NAME: &str = "Linlang";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase")]
pub struct NotificationTypeInfo {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    pub category_id: String,
    pub category_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase")]
pub struct NotificationCategoryInfo {
    pub id: String,
    pub name: String,
    pub events: Vec<NotificationTypeInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase")]
pub struct NotificationServiceInfo {
    pub name: String,
    pub id: String,
    pub plugin_id: String,
    pub setup_module_url: String,
}

pub use emby_dto::admin::UserNotificationInfo;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct NotificationSamplePart {
    pub content_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub body: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct NotificationSampleInfo {
    pub content_type: String,
    pub parts: Vec<NotificationSamplePart>,
}

fn category(id: &str, name: &str, events: &[(&str, &str)]) -> NotificationCategoryInfo {
    NotificationCategoryInfo {
        id: id.to_string(),
        name: name.to_string(),
        events: events
            .iter()
            .map(|(event_id, event_name)| NotificationTypeInfo {
                id: (*event_id).to_string(),
                name: (*event_name).to_string(),
                enabled: true,
                category_id: id.to_string(),
                category_name: name.to_string(),
            })
            .collect(),
    }
}

pub fn notification_categories() -> Vec<NotificationCategoryInfo> {
    vec![
        category(
            "library",
            "Library",
            &[
                ("library.new", "New media added"),
                ("library.deleted", "Media deleted"),
            ],
        ),
        category(
            "archive",
            "Archive",
            &[
                ("archive.washed", "Media version upgraded"),
                (
                    "archive.needs_confirmation",
                    "Archive files need confirmation",
                ),
            ],
        ),
        category(
            "playback",
            "Playback",
            &[
                ("playback.start", "Playback start"),
                ("playback.pause", "Playback pause"),
                ("playback.unpause", "Playback resume"),
                ("playback.stop", "Playback stop"),
            ],
        ),
        category(
            "userdata",
            "User Data",
            &[
                ("item.markplayed", "Mark played"),
                ("item.markunplayed", "Mark unplayed"),
                ("item.rate", "Favorite changed"),
            ],
        ),
        category(
            "user",
            "Users",
            &[
                ("user.authenticated", "User authenticated"),
                ("user.authenticationfailed", "User authentication failed"),
                ("user.created", "User created"),
                ("user.deleted", "User deleted"),
                ("user.passwordchanged", "User password changed"),
                ("user.policyupdated", "User policy updated"),
            ],
        ),
        category(
            "scheduledtasks",
            "Scheduled Tasks",
            &[
                ("scheduledtasks.completed", "Scheduled task completed"),
                ("scheduledtasks.failed", "Scheduled task failed"),
                ("scheduledtasks.cancelled", "Scheduled task cancelled"),
            ],
        ),
        category(
            "system",
            "System",
            &[
                ("system.serverstartup", "Server startup"),
                ("system.webhooktest", "Webhook test"),
                ("notifications.admin", "Admin notification"),
            ],
        ),
    ]
}

pub fn notification_services() -> Vec<NotificationServiceInfo> {
    vec![
        NotificationServiceInfo {
            name: SERVICE_NAME.to_string(),
            id: NOTIFIER_KEY.to_string(),
            plugin_id: WEBHOOK_PLUGIN_ID.to_string(),
            setup_module_url: SETUP_MODULE_URL.to_string(),
        },
        NotificationServiceInfo {
            name: TELEGRAM_SERVICE_NAME.to_string(),
            id: TELEGRAM_NOTIFIER_KEY.to_string(),
            plugin_id: TELEGRAM_PLUGIN_ID.to_string(),
            setup_module_url: TELEGRAM_SETUP_MODULE_URL.to_string(),
        },
    ]
}

pub fn default_notification_info() -> UserNotificationInfo {
    let mut options = HashMap::new();
    options.insert("EnableMultipartFormData".to_string(), "true".to_string());
    UserNotificationInfo {
        notifier_key: NOTIFIER_KEY.to_string(),
        setup_module_url: Some(SETUP_MODULE_URL.to_string()),
        service_name: Some(SERVICE_NAME.to_string()),
        plugin_id: Some(WEBHOOK_PLUGIN_ID.to_string()),
        friendly_name: String::new(),
        id: None,
        enabled: true,
        user_ids: Vec::new(),
        device_ids: Vec::new(),
        library_ids: Vec::new(),
        event_ids: Vec::new(),
        user_id: None,
        is_self_notification: false,
        group_items: true,
        options,
        bot_token: None,
        has_bot_token: None,
        custom_headers: None,
        clear_custom_headers: None,
        has_custom_headers: None,
        custom_header_names: Vec::new(),
    }
}

pub fn default_telegram_notification_info() -> UserNotificationInfo {
    let options = HashMap::from([
        ("ApiBaseUrl".into(), DEFAULT_TELEGRAM_API_BASE_URL.into()),
        (
            "ImageMode".into(),
            TelegramImageMode::default().as_str().into(),
        ),
        ("DisableNotification".into(), "false".into()),
        (
            "DebounceSeconds".into(),
            DEFAULT_DEBOUNCE_SECONDS.to_string(),
        ),
        (
            "MaxBatchSeconds".into(),
            DEFAULT_MAX_BATCH_SECONDS.to_string(),
        ),
        (
            "EditWindowMinutes".into(),
            DEFAULT_EDIT_WINDOW_MINUTES.to_string(),
        ),
        (
            "BulkDigestThreshold".into(),
            DEFAULT_BULK_DIGEST_THRESHOLD.to_string(),
        ),
    ]);
    UserNotificationInfo {
        notifier_key: TELEGRAM_NOTIFIER_KEY.into(),
        setup_module_url: Some(TELEGRAM_SETUP_MODULE_URL.into()),
        service_name: Some(TELEGRAM_SERVICE_NAME.into()),
        plugin_id: Some(TELEGRAM_PLUGIN_ID.into()),
        friendly_name: String::new(),
        id: None,
        enabled: true,
        user_ids: Vec::new(),
        device_ids: Vec::new(),
        library_ids: Vec::new(),
        event_ids: vec![
            "library.new".into(),
            "scheduledtasks.failed".into(),
            "user.authenticationfailed".into(),
        ],
        user_id: None,
        is_self_notification: false,
        group_items: true,
        options,
        bot_token: None,
        has_bot_token: Some(false),
        custom_headers: None,
        clear_custom_headers: None,
        has_custom_headers: None,
        custom_header_names: Vec::new(),
    }
}

pub fn default_notification_info_for(
    notifier_key: Option<&str>,
) -> AppResult<UserNotificationInfo> {
    let key = notifier_key.unwrap_or_default().trim();
    if key.is_empty() || key.eq_ignore_ascii_case(NOTIFIER_KEY) {
        Ok(default_notification_info())
    } else if key.eq_ignore_ascii_case(TELEGRAM_NOTIFIER_KEY) {
        Ok(default_telegram_notification_info())
    } else {
        Err(AppError::ValidationError(format!(
            "Unsupported NotifierKey '{key}'"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notification_services_keep_webhooks_first_and_register_telegram() {
        let services = notification_services();
        assert_eq!(services.len(), 2);
        assert_eq!(services[0].id, "webhooks");
        assert_eq!(services[0].plugin_id, WEBHOOK_PLUGIN_ID);
        assert_eq!(services[1].id, "telegram");
        assert_eq!(services[1].name, "Telegram");
        assert_eq!(services[1].plugin_id, TELEGRAM_PLUGIN_ID);
        assert_eq!(services[1].setup_module_url, TELEGRAM_SETUP_MODULE_URL);
    }

    #[test]
    fn default_notification_info_selects_only_supported_services() -> AppResult<()> {
        for key in [
            None,
            Some(""),
            Some("  "),
            Some("webhooks"),
            Some("Webhooks"),
        ] {
            let defaults = default_notification_info_for(key)?;
            assert_eq!(defaults.notifier_key, NOTIFIER_KEY);
            assert_eq!(defaults.has_bot_token, None);
            assert_eq!(defaults.options["EnableMultipartFormData"], "true");
        }
        for key in ["telegram", "TeleGram", " telegram "] {
            let defaults = default_notification_info_for(Some(key))?;
            assert_eq!(defaults.notifier_key, TELEGRAM_NOTIFIER_KEY);
            assert_eq!(defaults.plugin_id.as_deref(), Some(TELEGRAM_PLUGIN_ID));
            assert_eq!(defaults.has_bot_token, Some(false));
            assert_eq!(defaults.bot_token, None);
            assert!(defaults.group_items && defaults.enabled);
            assert_eq!(
                defaults.event_ids,
                [
                    "library.new",
                    "scheduledtasks.failed",
                    "user.authenticationfailed"
                ]
            );
            assert!(!defaults.options.contains_key("BotToken"));
            assert_eq!(defaults.options["ApiBaseUrl"], "https://api.telegram.org");
            assert_eq!(defaults.options["ImageMode"], "backdrop_first");
            assert_eq!(defaults.options["DisableNotification"], "false");
            assert_eq!(defaults.options["DebounceSeconds"], "30");
            assert_eq!(defaults.options["MaxBatchSeconds"], "180");
            assert_eq!(defaults.options["EditWindowMinutes"], "15");
            assert_eq!(defaults.options["BulkDigestThreshold"], "5");
        }
        assert!(matches!(
            default_notification_info_for(Some("unknown")),
            Err(AppError::ValidationError(_))
        ));
        Ok(())
    }

    #[test]
    fn catalog_contains_emby_standard_events_and_plugin_id() {
        let categories = notification_categories();
        let ids: Vec<&str> = categories
            .iter()
            .flat_map(|cat| cat.events.iter().map(|ev| ev.id.as_str()))
            .collect();
        for expected in [
            "library.new",
            "library.deleted",
            "archive.washed",
            "archive.needs_confirmation",
            "playback.start",
            "playback.pause",
            "playback.unpause",
            "playback.stop",
            "item.markplayed",
            "item.markunplayed",
            "item.rate",
            "user.authenticated",
            "user.authenticationfailed",
            "user.created",
            "user.deleted",
            "user.passwordchanged",
            "user.policyupdated",
            "scheduledtasks.completed",
            "scheduledtasks.failed",
            "scheduledtasks.cancelled",
            "system.serverstartup",
            "system.webhooktest",
            "notifications.admin",
        ] {
            assert!(ids.contains(&expected), "missing event {expected}");
        }
        let defaults = default_notification_info();
        assert_eq!(defaults.notifier_key, NOTIFIER_KEY);
        assert_eq!(defaults.plugin_id.as_deref(), Some(WEBHOOK_PLUGIN_ID));
        assert_eq!(
            defaults
                .options
                .get("EnableMultipartFormData")
                .map(String::as_str),
            Some("true")
        );
        assert!(defaults.group_items);
    }
}
