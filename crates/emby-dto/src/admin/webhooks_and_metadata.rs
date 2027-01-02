//! Webhook test, delivery history and metadata provider settings.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{default_true, deserialize_media_id_vec};

fn default_notifier_key() -> String {
    "webhooks".into()
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase")]
pub struct UserNotificationInfo {
    #[serde(default = "default_notifier_key")]
    pub notifier_key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub setup_module_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub service_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub plugin_id: Option<String>,
    #[serde(default)]
    pub friendly_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub id: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub user_ids: Vec<String>,
    #[serde(default)]
    pub device_ids: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_media_id_vec")]
    pub library_ids: Vec<String>,
    #[serde(default)]
    pub event_ids: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub user_id: Option<String>,
    #[serde(default)]
    pub is_self_notification: bool,
    #[serde(default = "default_true")]
    pub group_items: bool,
    #[serde(default)]
    #[cfg_attr(feature = "ts-bindings", ts(type = "Record<string, string>"))]
    pub options: HashMap<String, String>,
    // Request-only. Never echo the Telegram bot token to the client.
    #[serde(default, skip_serializing)]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub bot_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub has_bot_token: Option<bool>,
    // Request-only. Never echo header values to the client.
    #[serde(default, skip_serializing)]
    #[cfg_attr(feature = "ts-bindings", ts(optional, type = "Record<string, string>"))]
    pub custom_headers: Option<HashMap<String, String>>,
    #[serde(default, skip_serializing)]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub clear_custom_headers: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub has_custom_headers: Option<bool>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub custom_header_names: Vec<String>,
}

impl std::fmt::Debug for UserNotificationInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UserNotificationInfo")
            .field("notifier_key", &self.notifier_key)
            .field("id", &self.id)
            .field("enabled", &self.enabled)
            .field("bot_token", &"[REDACTED]")
            .field("has_bot_token", &self.has_bot_token)
            .field("has_custom_headers", &self.has_custom_headers)
            .finish_non_exhaustive()
    }
}

#[serde_with::skip_serializing_none]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase")]
pub struct WebhookTestResult {
    pub ok: bool,
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub status_code: Option<u16>,
    #[cfg_attr(feature = "ts-bindings", ts(type = "number"))]
    pub latency_ms: u64,
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub error: Option<String>,
}

#[serde_with::skip_serializing_none]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase")]
pub struct WebhookDeliveryRecord {
    pub timestamp: DateTime<Utc>,
    pub endpoint_id: String,
    pub endpoint_name: String,
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub notifier_key: Option<String>,
    pub target_host: String,
    pub event: String,
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub status_code: Option<u16>,
    pub success: bool,
    #[cfg_attr(feature = "ts-bindings", ts(type = "number"))]
    pub latency_ms: u64,
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub error: Option<String>,
}

fn redact_opt(value: &Option<String>) -> Option<&'static str> {
    value.as_ref().map(|_| "[REDACTED]")
}

fn redact_proxy_url(url: &str) -> &str {
    if url.contains('@') { "[REDACTED]" } else { url }
}

/// GET /Linlang/MetadataProviders always includes every key. Unset secrets are null.
#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase")]
pub struct MetadataProviderSettings {
    pub tmdb_api_key: Option<String>,
    pub tmdb_api_key_configured: bool,
    pub tvdb_api_key: Option<String>,
    pub tvdb_api_key_configured: bool,
    pub fanart_api_key: Option<String>,
    pub fanart_api_key_configured: bool,
    pub bangumi_access_token: Option<String>,
    pub bangumi_access_token_configured: bool,
    pub open_subtitles_api_key: Option<String>,
    pub open_subtitles_api_key_configured: bool,
    pub open_subtitles_username: String,
    pub open_subtitles_username_configured: bool,
    pub open_subtitles_password: Option<String>,
    pub open_subtitles_password_configured: bool,
    pub http_proxy: String,
}

impl std::fmt::Debug for MetadataProviderSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetadataProviderSettings")
            .field("tmdb_api_key", &redact_opt(&self.tmdb_api_key))
            .field("tmdb_api_key_configured", &self.tmdb_api_key_configured)
            .field("tvdb_api_key", &redact_opt(&self.tvdb_api_key))
            .field("tvdb_api_key_configured", &self.tvdb_api_key_configured)
            .field("fanart_api_key", &redact_opt(&self.fanart_api_key))
            .field("fanart_api_key_configured", &self.fanart_api_key_configured)
            .field(
                "bangumi_access_token",
                &redact_opt(&self.bangumi_access_token),
            )
            .field(
                "bangumi_access_token_configured",
                &self.bangumi_access_token_configured,
            )
            .field(
                "open_subtitles_api_key",
                &redact_opt(&self.open_subtitles_api_key),
            )
            .field(
                "open_subtitles_api_key_configured",
                &self.open_subtitles_api_key_configured,
            )
            .field("open_subtitles_username", &self.open_subtitles_username)
            .field(
                "open_subtitles_username_configured",
                &self.open_subtitles_username_configured,
            )
            .field(
                "open_subtitles_password",
                &redact_opt(&self.open_subtitles_password),
            )
            .field(
                "open_subtitles_password_configured",
                &self.open_subtitles_password_configured,
            )
            .field("http_proxy", &redact_proxy_url(&self.http_proxy))
            .finish()
    }
}

/// Writable provider fields currently posted as part of /System/Configuration.
#[serde_with::skip_serializing_none]
#[derive(Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "ts-bindings", derive(ts_rs::TS))]
#[serde(rename_all = "PascalCase", default)]
pub struct UpdateMetadataProviderSettingsPayload {
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub tmdb_api_key: Option<String>,
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub tvdb_api_key: Option<String>,
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub fanart_api_key: Option<String>,
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub bangumi_access_token: Option<String>,
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub open_subtitles_api_key: Option<String>,
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub open_subtitles_username: Option<String>,
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub open_subtitles_password: Option<String>,
    #[cfg_attr(feature = "ts-bindings", ts(optional))]
    pub http_proxy: Option<String>,
}

impl std::fmt::Debug for UpdateMetadataProviderSettingsPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpdateMetadataProviderSettingsPayload")
            .field("tmdb_api_key", &redact_opt(&self.tmdb_api_key))
            .field("tvdb_api_key", &redact_opt(&self.tvdb_api_key))
            .field("fanart_api_key", &redact_opt(&self.fanart_api_key))
            .field(
                "bangumi_access_token",
                &redact_opt(&self.bangumi_access_token),
            )
            .field(
                "open_subtitles_api_key",
                &redact_opt(&self.open_subtitles_api_key),
            )
            .field("open_subtitles_username", &self.open_subtitles_username)
            .field(
                "open_subtitles_password",
                &redact_opt(&self.open_subtitles_password),
            )
            .field(
                "http_proxy",
                &self.http_proxy.as_deref().map(redact_proxy_url),
            )
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::assert_wire;
    use serde_json::{from_value, json, to_value};

    #[test]
    fn test_payload_accepts_headers_but_never_serializes_their_values() -> serde_json::Result<()> {
        let notification: UserNotificationInfo = from_value(json!({
            "FriendlyName": "Library", "LibraryIds": 12,
            "Options": {"url": "https://example.org/hooks", "enableMultipartFormData": "true"},
            "CustomHeaders": {"X-Example": "private"}, "ClearCustomHeaders": false
        }))?;
        assert!(notification.custom_headers.is_some());
        assert_eq!(notification.clear_custom_headers, Some(false));
        assert_eq!(
            to_value(notification)?,
            json!({
                "NotifierKey": "webhooks", "FriendlyName": "Library", "Enabled": true,
                "UserIds": [], "DeviceIds": [], "LibraryIds": ["12"], "EventIds": [],
                "IsSelfNotification": false, "GroupItems": true,
                "Options": {"url": "https://example.org/hooks", "enableMultipartFormData": "true"}
            })
        );
        assert_wire::<UserNotificationInfo>(json!({
            "NotifierKey": "webhooks", "SetupModuleUrl": "/setup", "ServiceName": "Webhooks",
            "PluginId": "plugin", "FriendlyName": "Library", "Id": "endpoint", "Enabled": true,
            "UserIds": [], "DeviceIds": [], "LibraryIds": ["12"], "EventIds": ["library.new"],
            "UserId": "owner", "IsSelfNotification": false, "GroupItems": false,
            "Options": {"Url": "https://example.org/hooks", "EnableMultipartFormData": "false"},
            "HasCustomHeaders": true, "CustomHeaderNames": ["X-Example"]
        }))
    }

    #[test]
    fn telegram_bot_token_is_write_only_and_never_serialized() -> serde_json::Result<()> {
        let token = "123456:AAH_test_token_value_123456";
        let notification: UserNotificationInfo = from_value(json!({
            "NotifierKey": "telegram", "BotToken": token, "HasBotToken": true
        }))?;
        assert_eq!(notification.bot_token.as_deref(), Some(token));
        assert!(!format!("{notification:?}").contains(token));
        let wire = to_value(&notification)?;
        assert!(wire.get("BotToken").is_none());
        assert_eq!(wire["HasBotToken"], true);

        let mut record = json!({
            "Timestamp": "2026-12-23T10:00:00Z", "EndpointId": "endpoint", "EndpointName": "Test",
            "TargetHost": "api.telegram.org", "Event": "library.new", "Success": true,
            "LatencyMs": 5
        });
        assert_wire::<WebhookDeliveryRecord>(record.clone())?;
        record["NotifierKey"] = json!("telegram");
        assert_wire::<WebhookDeliveryRecord>(record)
    }

    #[test]
    fn webhook_test_and_delivery_omit_unavailable_status_or_error() -> serde_json::Result<()> {
        assert_wire::<WebhookTestResult>(json!({"Ok": true, "StatusCode": 204, "LatencyMs": 9}))?;
        assert_wire::<WebhookTestResult>(json!({"Ok": false, "LatencyMs": 5, "Error": "Offline"}))?;
        assert_wire::<Vec<WebhookDeliveryRecord>>(json!([{
            "Timestamp": "2026-12-23T10:00:00Z", "EndpointId": "endpoint", "EndpointName": "Test",
            "TargetHost": "example.org", "Event": "library.new", "Success": false,
            "LatencyMs": 5, "Error": "Offline"
        }]))
    }

    #[test]
    fn metadata_has_nullable_secrets_and_an_empty_username() -> serde_json::Result<()> {
        assert_wire::<MetadataProviderSettings>(json!({
            "TmdbApiKey": "********", "TmdbApiKeyConfigured": true,
            "TvdbApiKey": null, "TvdbApiKeyConfigured": false,
            "FanartApiKey": null, "FanartApiKeyConfigured": false,
            "BangumiAccessToken": null, "BangumiAccessTokenConfigured": false,
            "OpenSubtitlesApiKey": null, "OpenSubtitlesApiKeyConfigured": false,
            "OpenSubtitlesUsername": "", "OpenSubtitlesUsernameConfigured": false,
            "OpenSubtitlesPassword": null, "OpenSubtitlesPasswordConfigured": false,
            "HttpProxy": ""
        }))?;
        assert_wire::<UpdateMetadataProviderSettingsPayload>(json!({
            "TmdbApiKey": "",
            "BangumiAccessToken": "bgm-token",
            "OpenSubtitlesUsername": "ada",
            "HttpProxy": "http://localhost:8080"
        }))
    }

    #[test]
    fn metadata_provider_settings_debug_redacts_credentials() {
        let settings = MetadataProviderSettings {
            tmdb_api_key: Some("tmdb-secret".into()),
            tmdb_api_key_configured: true,
            tvdb_api_key: Some("tvdb-secret".into()),
            tvdb_api_key_configured: true,
            fanart_api_key: Some("fanart-secret".into()),
            fanart_api_key_configured: true,
            bangumi_access_token: Some("bgm-secret".into()),
            bangumi_access_token_configured: true,
            open_subtitles_api_key: Some("os-key-secret".into()),
            open_subtitles_api_key_configured: true,
            open_subtitles_username: "ada".into(),
            open_subtitles_username_configured: true,
            open_subtitles_password: Some("os-pass-secret".into()),
            open_subtitles_password_configured: true,
            http_proxy: "http://proxy-user:proxy-secret@127.0.0.1:8080".into(),
        };
        let payload = UpdateMetadataProviderSettingsPayload {
            tmdb_api_key: Some("tmdb-secret".into()),
            tvdb_api_key: Some("tvdb-secret".into()),
            fanart_api_key: Some("fanart-secret".into()),
            bangumi_access_token: Some("bgm-secret".into()),
            open_subtitles_api_key: Some("os-key-secret".into()),
            open_subtitles_username: Some("ada".into()),
            open_subtitles_password: Some("os-pass-secret".into()),
            http_proxy: Some("http://proxy-user:proxy-secret@127.0.0.1:8080".into()),
        };
        for rendered in [
            format!("{settings:?}"),
            format!("{settings:#?}"),
            format!("{payload:?}"),
            format!("{payload:#?}"),
        ] {
            assert!(rendered.contains("ada"), "{rendered}");
            assert!(rendered.contains("[REDACTED]"), "{rendered}");
            for secret in [
                "tmdb-secret",
                "tvdb-secret",
                "fanart-secret",
                "bgm-secret",
                "os-key-secret",
                "os-pass-secret",
                "proxy-secret",
            ] {
                assert!(!rendered.contains(secret), "{secret} leaked in {rendered}");
            }
        }
    }
}
