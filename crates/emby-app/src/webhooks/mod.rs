//! Emby-compatible notifications with Webhook and Telegram delivery.

pub mod catalog;
pub mod channel;
pub mod dispatcher;
pub mod payload;
mod queue;
mod settings;
pub mod telegram;

pub use catalog::{
    NOTIFIER_KEY, NotificationCategoryInfo, NotificationSampleInfo, NotificationSamplePart,
    NotificationServiceInfo, NotificationTypeInfo, SERVICE_NAME, SETUP_MODULE_URL,
    TELEGRAM_NOTIFIER_KEY, TELEGRAM_PLUGIN_ID, TELEGRAM_SERVICE_NAME, TELEGRAM_SETUP_MODULE_URL,
    UserNotificationInfo, WEBHOOK_PLUGIN_ID, default_notification_info,
    default_notification_info_for, default_telegram_notification_info, notification_categories,
    notification_services,
};
pub use channel::{EndpointTarget, NotificationEndpoint, WebhookTarget};
pub use dispatcher::{
    WebhookConfig, WebhookDeliveryRecord, WebhookService, WebhookTestResult, redact_webhook_url,
    validate_custom_headers, validate_webhook_url,
};
pub use payload::{WebhookPayload, build_sample_payload, sanitize_item_for_webhook};

fn target_host(url: &str) -> String {
    reqwest::Url::parse(url)
        .ok()
        .and_then(|parsed| parsed.host_str().map(str::to_owned))
        .unwrap_or_else(|| "<invalid-url>".to_string())
}
