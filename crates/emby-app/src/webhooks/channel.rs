//! Notification destinations and subscription filters shared across channels.

use std::{
    collections::{HashMap, HashSet},
    fmt,
};

use chrono::{DateTime, Utc};
use emby_core::outbound::OutboundPolicy;
use emby_db::models::UserNotificationRow;
use reqwest::header::HeaderMap;
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use super::dispatcher::build_header_map;
use super::telegram::config::{StoredTelegramOptions, TelegramTarget, telegram_outbound_policy};
use super::{
    NOTIFIER_KEY, TELEGRAM_NOTIFIER_KEY, redact_webhook_url, validate_custom_headers,
    validate_webhook_url,
};
use crate::{AppError, AppResult};

#[derive(Clone, PartialEq, Eq)]
pub struct WebhookTarget {
    pub url: String,
    pub enable_multipart_form_data: bool,
    pub custom_headers: HashMap<String, String>,
    pub(super) header_map: HeaderMap,
}

impl fmt::Debug for WebhookTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebhookTarget")
            .field("url", &redact_webhook_url(&self.url))
            .field(
                "enable_multipart_form_data",
                &self.enable_multipart_form_data,
            )
            .field("custom_header_names", &self.custom_headers.keys())
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndpointTarget {
    Webhook(WebhookTarget),
    Telegram(TelegramTarget),
}

impl EndpointTarget {
    pub fn notifier_key(&self) -> &'static str {
        match self {
            Self::Webhook(_) => NOTIFIER_KEY,
            Self::Telegram(_) => TELEGRAM_NOTIFIER_KEY,
        }
    }

    pub fn target_host(&self) -> String {
        match self {
            Self::Webhook(target) => super::target_host(&target.url),
            Self::Telegram(target) => target.target_host(),
        }
    }

    pub fn as_webhook(&self) -> Option<&WebhookTarget> {
        match self {
            Self::Webhook(target) => Some(target),
            Self::Telegram(_) => None,
        }
    }

    pub fn as_telegram(&self) -> Option<&TelegramTarget> {
        match self {
            Self::Telegram(target) => Some(target),
            Self::Webhook(_) => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotificationEndpoint {
    pub id: Uuid,
    pub updated_at: DateTime<Utc>,
    pub friendly_name: String,
    pub enabled: bool,
    pub user_id: Option<Uuid>,
    pub user_ids: HashSet<Uuid>,
    pub device_ids: HashSet<String>,
    pub library_ids: HashSet<i64>,
    pub event_ids: HashSet<String>,
    pub is_self_notification: bool,
    pub group_items: bool,
    pub target: EndpointTarget,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct StoredWebhookOptions {
    #[serde(alias = "url")]
    url: String,
    #[serde(alias = "enableMultipartFormData", default = "default_multipart")]
    enable_multipart_form_data: Value,
}

fn default_multipart() -> Value {
    Value::Bool(true)
}

fn has_blank_filter_ids(row: &UserNotificationRow) -> bool {
    row.device_ids
        .iter()
        .chain(&row.event_ids)
        .any(|id| id.trim().is_empty())
}

impl NotificationEndpoint {
    pub fn from_row(row: &UserNotificationRow) -> AppResult<Self> {
        Self::from_row_with_policy(row, telegram_outbound_policy())
    }

    pub fn from_row_with_policy(
        row: &UserNotificationRow,
        telegram_policy: OutboundPolicy,
    ) -> AppResult<Self> {
        match row.notifier_key.as_str() {
            NOTIFIER_KEY => Self::from_webhook_row(row),
            TELEGRAM_NOTIFIER_KEY => Self::from_telegram_row(row, telegram_policy),
            _ => Err(AppError::InternalError(format!(
                "Unsupported stored notification channel for {}",
                row.id
            ))),
        }
    }

    fn with_target(row: &UserNotificationRow, target: EndpointTarget) -> Self {
        let normalize = |id: &String| id.trim().to_ascii_lowercase();
        Self {
            id: row.id,
            updated_at: row.updated_at,
            friendly_name: row.friendly_name.clone(),
            enabled: row.enabled,
            user_id: row.user_id,
            user_ids: row.user_ids.iter().copied().collect(),
            device_ids: row.device_ids.iter().map(normalize).collect(),
            library_ids: row.library_ids.iter().copied().collect(),
            event_ids: row.event_ids.iter().map(normalize).collect(),
            is_self_notification: row.is_self_notification,
            group_items: row.group_items,
            target,
        }
    }

    /// Validate one complete persisted webhook endpoint before displaying it,
    /// copying secrets on an edit, or publishing it to the delivery workers.
    fn from_webhook_row(row: &UserNotificationRow) -> AppResult<Self> {
        let invalid = || AppError::InternalError(format!("Invalid stored webhook {}", row.id));
        if !row.options.is_object() || has_blank_filter_ids(row) {
            return Err(invalid());
        }
        let options = StoredWebhookOptions::deserialize(&row.options).map_err(|_| invalid())?;
        let url = options.url;
        if row.notifier_key != NOTIFIER_KEY
            || url.trim() != url
            || validate_webhook_url(&url).is_err()
        {
            return Err(invalid());
        }
        let enable_multipart_form_data = match options.enable_multipart_form_data {
            Value::Bool(value) => value,
            Value::String(value) if value.eq_ignore_ascii_case("false") => false,
            Value::String(value) if value.eq_ignore_ascii_case("true") => true,
            _ => return Err(invalid()),
        };
        let custom_headers =
            HashMap::<String, String>::deserialize(&row.custom_headers).map_err(|_| invalid())?;
        if validate_custom_headers(&custom_headers).map_err(|_| invalid())? != custom_headers {
            return Err(invalid());
        }
        let header_map = build_header_map(&custom_headers).map_err(|_| invalid())?;
        Ok(Self::with_target(
            row,
            EndpointTarget::Webhook(WebhookTarget {
                url,
                enable_multipart_form_data,
                custom_headers,
                header_map,
            }),
        ))
    }

    fn from_telegram_row(row: &UserNotificationRow, policy: OutboundPolicy) -> AppResult<Self> {
        let invalid =
            || AppError::InternalError(format!("Invalid stored Telegram endpoint {}", row.id));
        let Some(headers) = row.custom_headers.as_object() else {
            return Err(invalid());
        };
        if !row.options.is_object() || !headers.is_empty() || has_blank_filter_ids(row) {
            return Err(invalid());
        }
        // Serde errors may include the value that failed to decode.
        let stored = StoredTelegramOptions::deserialize(&row.options).map_err(|_| invalid())?;
        let target = stored.into_target(policy).map_err(|_| invalid())?;
        Ok(Self::with_target(row, EndpointTarget::Telegram(target)))
    }

    pub fn matches_library(&self, library_id: i64) -> bool {
        self.library_ids.is_empty() || self.library_ids.contains(&library_id)
    }

    pub fn matches_user(&self, user_id: Option<Uuid>) -> bool {
        if self.is_self_notification {
            return user_id.is_some() && self.user_id == user_id;
        }
        self.user_ids.is_empty() || user_id.is_some_and(|id| self.user_ids.contains(&id))
    }

    pub fn matches_device(&self, device_id: Option<&str>) -> bool {
        self.device_ids.is_empty()
            || device_id.is_some_and(|id| self.device_ids.contains(&id.trim().to_ascii_lowercase()))
    }

    /// Only require missing user/device context for events scoped to that dimension.
    pub fn matches_scope(
        &self,
        event_id: &str,
        user_id: Option<Uuid>,
        library_id: Option<i64>,
        device_id: Option<&str>,
    ) -> bool {
        let (category, _) = event_id.split_once('.').unwrap_or_default();
        if category.eq_ignore_ascii_case("archive") && library_id.is_none() {
            return false;
        }
        let media =
            category.eq_ignore_ascii_case("playback") || category.eq_ignore_ascii_case("item");
        let user_scoped = media || category.eq_ignore_ascii_case("user");
        let device_scoped = media
            || event_id.eq_ignore_ascii_case("user.authenticated")
            || event_id.eq_ignore_ascii_case("user.authenticationfailed");
        let device_id = device_id.filter(|id| !id.trim().is_empty());
        if (user_scoped || user_id.is_some()) && !self.matches_user(user_id) {
            return false;
        }
        if (device_scoped || device_id.is_some()) && !self.matches_device(device_id) {
            return false;
        }
        library_id.is_none_or(|id| self.matches_library(id))
    }

    pub fn matches_event(
        &self,
        event_id: &str,
        user_id: Option<Uuid>,
        library_id: Option<i64>,
        device_id: Option<&str>,
    ) -> bool {
        self.enabled
            && self.event_ids.contains(&event_id.to_ascii_lowercase())
            && self.matches_scope(event_id, user_id, library_id, device_id)
    }

    pub fn notifier_key(&self) -> &'static str {
        self.target.notifier_key()
    }

    pub fn target_host(&self) -> String {
        self.target.target_host()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const PUBLIC: OutboundPolicy = OutboundPolicy::PublicOnly;

    fn webhook_row() -> UserNotificationRow {
        let now = Utc::now();
        UserNotificationRow {
            id: Uuid::new_v4(),
            notifier_key: NOTIFIER_KEY.into(),
            friendly_name: "Library".into(),
            enabled: true,
            user_id: Some(Uuid::new_v4()),
            user_ids: vec![Uuid::new_v4()],
            device_ids: vec!["Living-Room".into()],
            library_ids: vec![42],
            event_ids: vec![
                "Playback.Start".into(),
                "library.new".into(),
                "user.authenticationfailed".into(),
            ],
            is_self_notification: false,
            group_items: true,
            options: json!({
                "url": "http://192.168.1.10:1234/private-path?key=private-query",
                "enableMultipartFormData": "false"
            }),
            custom_headers: json!({"X-Test": "private-header"}),
            created_at: now,
            updated_at: now,
        }
    }

    fn telegram_row() -> UserNotificationRow {
        UserNotificationRow {
            notifier_key: TELEGRAM_NOTIFIER_KEY.into(),
            options: json!({
                "BotToken": "123456789:AAH_valid_token_string_123456",
                "ChatId": "-1001234567890",
                "MessageThreadId": 42,
                "ApiBaseUrl": "https://tg.example.com/proxy",
                "ImageMode": "backdrop_first",
                "DisableNotification": false,
                "DebounceSeconds": 30,
                "MaxBatchSeconds": 180,
                "EditWindowMinutes": 15,
                "BulkDigestThreshold": 5
            }),
            custom_headers: json!({}),
            ..webhook_row()
        }
    }

    #[test]
    fn webhook_rows_keep_lan_http_and_hide_paths_and_header_values() -> AppResult<()> {
        let row = webhook_row();
        let endpoint = NotificationEndpoint::from_row_with_policy(&row, PUBLIC)?;
        assert_eq!(endpoint.id, row.id);
        assert_eq!(endpoint.updated_at, row.updated_at);
        assert_eq!(endpoint.notifier_key(), NOTIFIER_KEY);
        assert_eq!(endpoint.target_host(), "192.168.1.10");
        assert!(endpoint.target.as_telegram().is_none());
        assert!(endpoint.target.as_webhook().is_some_and(|target| {
            !target.enable_multipart_form_data
                && target.custom_headers["X-Test"] == "private-header"
                && target.header_map["x-test"].is_sensitive()
        }));
        let debug = format!("{endpoint:?}");
        assert!(debug.contains("http://192.168.1.10:1234/***"));
        assert!(debug.contains("X-Test"));
        assert!(!debug.contains("private-"));
        Ok(())
    }

    #[test]
    fn telegram_rows_use_the_selected_policy_and_only_report_the_host() -> AppResult<()> {
        let mut row = telegram_row();
        let endpoint = NotificationEndpoint::from_row_with_policy(&row, PUBLIC)?;
        assert_eq!(endpoint.notifier_key(), TELEGRAM_NOTIFIER_KEY);
        assert_eq!(endpoint.target_host(), "tg.example.com");
        assert!(endpoint.target.as_webhook().is_none());
        assert!(endpoint.target.as_telegram().is_some_and(|target| {
            target.chat_id == "-1001234567890" && target.message_thread_id == Some(42)
        }));
        assert!(!format!("{endpoint:?}").contains("AAH_valid_token"));
        row.options["ApiBaseUrl"] = json!("http://127.0.0.1:18999");
        assert!(NotificationEndpoint::from_row_with_policy(&row, PUBLIC).is_err());
        let local = OutboundPolicy::AllowLoopbackForTests;
        let endpoint = NotificationEndpoint::from_row_with_policy(&row, local)?;
        assert_eq!(endpoint.target_host(), "127.0.0.1");
        Ok(())
    }

    #[test]
    fn rejects_unknown_channels_nonempty_telegram_headers_and_corrupt_rows() {
        for headers in [json!({"X-Test": "secret"}), json!([]), json!(null)] {
            let mut row = telegram_row();
            row.custom_headers = headers;
            assert!(NotificationEndpoint::from_row_with_policy(&row, PUBLIC).is_err());
        }
        let mut row = telegram_row();
        row.notifier_key = "other".into();
        assert!(NotificationEndpoint::from_row_with_policy(&row, PUBLIC).is_err());
        let mut row = telegram_row();
        row.options["DebounceSeconds"] = row.options["BotToken"].clone();
        let failure = NotificationEndpoint::from_row(&row);
        assert!(matches!(
            failure,
            Err(AppError::InternalError(message)) if !message.contains("AAH_valid_token")
        ));
        for row in [webhook_row(), telegram_row()] {
            for options in [json!([]), json!({}), json!("invalid")] {
                let mut corrupt = row.clone();
                corrupt.options = options;
                assert!(NotificationEndpoint::from_row(&corrupt).is_err());
            }
            let mut corrupt = row.clone();
            corrupt.options["Unexpected"] = json!(true);
            assert!(NotificationEndpoint::from_row(&corrupt).is_err());
            let mut corrupt = row.clone();
            corrupt.event_ids.push(String::new());
            assert!(NotificationEndpoint::from_row(&corrupt).is_err());
            let mut corrupt = row;
            corrupt.device_ids.push(" ".into());
            assert!(NotificationEndpoint::from_row(&corrupt).is_err());
        }
        for bad_webhook in [
            {
                let mut r = webhook_row();
                r.options["url"] = json!(" http://192.168.1.10:1234/hook ");
                r
            },
            {
                let mut r = webhook_row();
                r.options["enableMultipartFormData"] = json!("maybe");
                r
            },
            {
                let mut r = webhook_row();
                r.custom_headers = json!({" X-Untrimmed ": "v"});
                r
            },
            {
                let mut r = webhook_row();
                r.custom_headers = json!({"Host": "evil.example"});
                r
            },
        ] {
            assert!(NotificationEndpoint::from_row(&bad_webhook).is_err());
        }
    }

    #[test]
    fn archive_subscriptions_require_the_matching_library() -> AppResult<()> {
        for row in [webhook_row(), telegram_row()] {
            let mut endpoint = NotificationEndpoint::from_row(&row)?;
            for id in ["archive.washed", "archive.needs_confirmation"] {
                assert!(!endpoint.matches_event(id, None, Some(42), None));
                endpoint.event_ids.insert(id.into());
                assert!(endpoint.matches_event(id, None, Some(42), None));
                assert!(!endpoint.matches_event(id, None, Some(41), None));
                assert!(!endpoint.matches_event(id, None, None, None));
            }
        }
        Ok(())
    }

    #[test]
    fn channels_apply_the_same_event_and_scope_filters() -> AppResult<()> {
        for row in [webhook_row(), telegram_row()] {
            let mut endpoint = NotificationEndpoint::from_row(&row)?;
            let user = Some(row.user_ids[0]);
            let device = Some(" LIVING-room ");
            assert!(endpoint.matches_library(42));
            assert!(!endpoint.matches_library(99));
            assert!(endpoint.matches_user(user));
            assert!(!endpoint.matches_user(None));
            assert!(endpoint.matches_device(device));
            assert!(!endpoint.matches_device(Some("other")));
            assert!(endpoint.matches_event("playback.START", user, Some(42), device));
            assert!(!endpoint.matches_event("playback.start", user, Some(99), device));
            assert!(!endpoint.matches_event("playback.start", user, None, Some(" ")));
            assert!(!endpoint.matches_event("user.authenticationfailed", None, None, device));
            assert!(!endpoint.matches_event("user.authenticationfailed", user, None, None));
            assert!(endpoint.matches_event("library.new", None, Some(42), None));
            assert!(endpoint.matches_scope("item.rate", user, None, device));
            assert!(!endpoint.matches_scope("item.rate", user, None, None));
            assert!(!endpoint.matches_event("item.rate", user, None, device));
            endpoint.is_self_notification = true;
            assert!(endpoint.matches_user(row.user_id));
            assert!(!endpoint.matches_user(user));
            assert!(!endpoint.matches_user(None));
            endpoint.enabled = false;
            assert!(!endpoint.matches_event("library.new", None, Some(42), None));
        }
        Ok(())
    }
}
