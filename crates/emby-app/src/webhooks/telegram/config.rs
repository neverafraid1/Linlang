//! Telegram request normalization and strict decoding of saved destinations.

use std::{collections::HashMap, fmt, net::IpAddr, str::FromStr};

use emby_core::outbound::{OutboundPolicy, validate_outbound_http_url};
use serde::{Deserialize, Deserializer, Serialize};

use crate::{AppError, AppResult};

pub const DEFAULT_TELEGRAM_API_BASE_URL: &str = "https://api.telegram.org";
pub const DEFAULT_DEBOUNCE_SECONDS: u16 = 30;
pub const DEFAULT_MAX_BATCH_SECONDS: u16 = 180;
pub const DEFAULT_EDIT_WINDOW_MINUTES: u16 = 15;
pub const DEFAULT_BULK_DIGEST_THRESHOLD: u16 = 5;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TelegramImageMode {
    #[default]
    BackdropFirst,
    PosterFirst,
    TextOnly,
}

impl TelegramImageMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BackdropFirst => "backdrop_first",
            Self::PosterFirst => "poster_first",
            Self::TextOnly => "text_only",
        }
    }

    pub fn parse_strict(raw: &str) -> AppResult<Self> {
        match raw {
            "backdrop_first" => Ok(Self::BackdropFirst),
            "poster_first" => Ok(Self::PosterFirst),
            "text_only" => Ok(Self::TextOnly),
            _ => Err(AppError::ValidationError(
                "Invalid Telegram ImageMode".into(),
            )),
        }
    }
}

impl FromStr for TelegramImageMode {
    type Err = AppError;

    fn from_str(raw: &str) -> AppResult<Self> {
        Self::parse_strict(raw)
    }
}

/// Database JSON only. Client responses must use the explicit wire projection.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct StoredTelegramOptions {
    pub bot_token: String,
    pub chat_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(deserialize_with = "deserialize_thread_id")]
    pub message_thread_id: Option<i64>,
    pub api_base_url: String,
    #[serde(deserialize_with = "deserialize_image_mode")]
    pub image_mode: TelegramImageMode,
    pub disable_notification: bool,
    pub debounce_seconds: u16,
    pub max_batch_seconds: u16,
    pub edit_window_minutes: u16,
    pub bulk_digest_threshold: u16,
}

// A missing topic is valid, but an explicit null would be lost on the next save.
fn deserialize_thread_id<'de, D: Deserializer<'de>>(de: D) -> Result<Option<i64>, D::Error> {
    i64::deserialize(de).map(Some)
}

// Only the canonical string is valid, even for formats that accept tagged unit variants.
fn deserialize_image_mode<'de, D: Deserializer<'de>>(de: D) -> Result<TelegramImageMode, D::Error> {
    TelegramImageMode::parse_strict(&String::deserialize(de)?).map_err(serde::de::Error::custom)
}

impl fmt::Debug for StoredTelegramOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoredTelegramOptions")
            .field("bot_token", &"[REDACTED]")
            .field("chat_id", &self.chat_id)
            .field("message_thread_id", &self.message_thread_id)
            .field("api_base_url", &self.api_base_url)
            .finish_non_exhaustive()
    }
}

impl StoredTelegramOptions {
    pub fn to_wire_options(&self) -> HashMap<String, String> {
        let mut options = HashMap::from([
            ("ChatId".into(), self.chat_id.clone()),
            ("ApiBaseUrl".into(), self.api_base_url.clone()),
            ("ImageMode".into(), self.image_mode.as_str().to_string()),
            (
                "DisableNotification".into(),
                self.disable_notification.to_string(),
            ),
            ("DebounceSeconds".into(), self.debounce_seconds.to_string()),
            ("MaxBatchSeconds".into(), self.max_batch_seconds.to_string()),
            (
                "EditWindowMinutes".into(),
                self.edit_window_minutes.to_string(),
            ),
            (
                "BulkDigestThreshold".into(),
                self.bulk_digest_threshold.to_string(),
            ),
        ]);
        if let Some(thread_id) = self.message_thread_id {
            options.insert("MessageThreadId".into(), thread_id.to_string());
        }
        options
    }

    pub fn into_target(self, policy: OutboundPolicy) -> AppResult<TelegramTarget> {
        // Unlike a request, a saved destination must already be canonical.
        if validate_bot_token(&self.bot_token)? != self.bot_token
            || validate_chat_id(&self.chat_id)? != self.chat_id
            || normalize_telegram_api_base_url(Some(&self.api_base_url), policy)?
                != self.api_base_url
        {
            return Err(AppError::ValidationError(
                "Non-canonical stored Telegram options".into(),
            ));
        }
        TelegramTarget {
            bot_token: self.bot_token,
            chat_id: self.chat_id,
            message_thread_id: self.message_thread_id,
            api_base_url: self.api_base_url,
            image_mode: self.image_mode,
            disable_notification: self.disable_notification,
            debounce_seconds: self.debounce_seconds,
            max_batch_seconds: self.max_batch_seconds,
            edit_window_minutes: self.edit_window_minutes,
            bulk_digest_threshold: self.bulk_digest_threshold,
        }
        .check_bounds()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct TelegramTarget {
    pub bot_token: String,
    pub chat_id: String,
    pub message_thread_id: Option<i64>,
    pub api_base_url: String,
    pub image_mode: TelegramImageMode,
    pub disable_notification: bool,
    pub debounce_seconds: u16,
    pub max_batch_seconds: u16,
    pub edit_window_minutes: u16,
    pub bulk_digest_threshold: u16,
}

impl fmt::Debug for TelegramTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TelegramTarget")
            .field("bot_token", &"[REDACTED]")
            .field("chat_id", &self.chat_id)
            .field("message_thread_id", &self.message_thread_id)
            .field("api_base_url", &self.api_base_url)
            .field("image_mode", &self.image_mode)
            .field("disable_notification", &self.disable_notification)
            .field("debounce_seconds", &self.debounce_seconds)
            .field("max_batch_seconds", &self.max_batch_seconds)
            .field("edit_window_minutes", &self.edit_window_minutes)
            .field("bulk_digest_threshold", &self.bulk_digest_threshold)
            .finish()
    }
}

impl TelegramTarget {
    fn check_bounds(self) -> AppResult<Self> {
        if self.message_thread_id.is_some_and(|id| id <= 0) {
            return Err(AppError::ValidationError(
                "MessageThreadId must be positive".into(),
            ));
        }
        if !(5..=300).contains(&self.debounce_seconds) {
            return Err(AppError::ValidationError(
                "DebounceSeconds must be between 5 and 300".into(),
            ));
        }
        if !(15..=900).contains(&self.max_batch_seconds)
            || self.max_batch_seconds < self.debounce_seconds
        {
            return Err(AppError::ValidationError(
                "MaxBatchSeconds must be between 15 and 900 and at least DebounceSeconds".into(),
            ));
        }
        if self.edit_window_minutes > 60 {
            return Err(AppError::ValidationError(
                "EditWindowMinutes must be between 0 and 60".into(),
            ));
        }
        if !matches!(self.bulk_digest_threshold, 0 | 2..=50) {
            return Err(AppError::ValidationError(
                "BulkDigestThreshold must be 0 or between 2 and 50".into(),
            ));
        }
        Ok(self)
    }

    pub fn canonical_chat_key(&self) -> (String, String) {
        (self.api_base_url.clone(), self.chat_id.to_ascii_lowercase())
    }

    pub fn target_host(&self) -> String {
        crate::webhooks::target_host(&self.api_base_url)
    }

    pub fn is_group_or_channel(&self) -> bool {
        self.chat_id.starts_with('-') || self.chat_id.starts_with('@')
    }

    pub fn to_stored_options(&self) -> StoredTelegramOptions {
        StoredTelegramOptions {
            bot_token: self.bot_token.clone(),
            chat_id: self.chat_id.clone(),
            message_thread_id: self.message_thread_id,
            api_base_url: self.api_base_url.clone(),
            image_mode: self.image_mode,
            disable_notification: self.disable_notification,
            debounce_seconds: self.debounce_seconds,
            max_batch_seconds: self.max_batch_seconds,
            edit_window_minutes: self.edit_window_minutes,
            bulk_digest_threshold: self.bulk_digest_threshold,
        }
    }
}

pub fn telegram_outbound_policy() -> OutboundPolicy {
    OutboundPolicy::PublicOnly
}

pub fn validate_bot_token(raw: &str) -> AppResult<String> {
    let trimmed = raw.trim();
    let invalid = || AppError::ValidationError("Invalid Telegram BotToken".into());
    if !(20..=256).contains(&trimmed.len())
        || trimmed.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(invalid());
    }
    let Some((id, secret)) = trimmed.split_once(':') else {
        return Err(invalid());
    };
    if !(5..=20).contains(&id.len())
        || !id.bytes().all(|b| b.is_ascii_digit())
        || secret.len() < 20
        || !secret
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(invalid());
    }
    Ok(trimmed.to_string())
}

pub fn validate_chat_id(raw: &str) -> AppResult<String> {
    let trimmed = raw.trim();
    let invalid = || AppError::ValidationError("Invalid Telegram ChatId".into());
    if trimmed.is_empty() || trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(invalid());
    }
    if let Some(name) = trimmed.strip_prefix('@') {
        let mut bytes = name.bytes();
        if !(5..=65).contains(&trimmed.len())
            || bytes.next().is_none_or(|b| !b.is_ascii_alphabetic())
            || !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(invalid());
        }
        return Ok(trimmed.to_string());
    }
    let digits = trimmed.strip_prefix('-').unwrap_or(trimmed);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let id = trimmed.parse::<i64>().map_err(|_| invalid())?;
    if id == 0 {
        return Err(invalid());
    }
    Ok(id.to_string())
}

fn is_parent_segment(segment: &str) -> bool {
    segment == ".."
        || segment.eq_ignore_ascii_case("%2e%2e")
        || segment.eq_ignore_ascii_case(".%2e")
        || segment.eq_ignore_ascii_case("%2e.")
}

fn validate_raw_base_url(raw: &str) -> AppResult<()> {
    let invalid = || AppError::ValidationError("Invalid Telegram ApiBaseUrl".into());
    if raw.chars().any(char::is_control) || raw.contains(['\\', '?', '#']) {
        return Err(invalid());
    }
    // The URL parser removes parent segments and empty userinfo during parsing.
    let (scheme, rest) = raw.split_once("://").ok_or_else(invalid)?;
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    if !(scheme.eq_ignore_ascii_case("https") || scheme.eq_ignore_ascii_case("http"))
        || authority.is_empty()
        || authority.contains('@')
        || path.split('/').any(is_parent_segment)
    {
        return Err(invalid());
    }
    Ok(())
}

fn is_loopback_host(host: &str) -> bool {
    let host = host.trim_end_matches('.');
    host == "localhost"
        || host.ends_with(".localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.to_canonical().is_loopback())
}

pub fn normalize_telegram_api_base_url(
    raw: Option<&str>,
    policy: OutboundPolicy,
) -> AppResult<String> {
    let trimmed = raw.unwrap_or_default().trim();
    if trimmed.is_empty() {
        return Ok(DEFAULT_TELEGRAM_API_BASE_URL.to_string());
    }
    validate_raw_base_url(trimmed)?;
    let parsed = validate_outbound_http_url(trimmed, policy)
        .map_err(|reason| AppError::ValidationError(format!("Telegram ApiBaseUrl {reason}")))?;
    let test_http = parsed.scheme() == "http"
        && policy == OutboundPolicy::AllowLoopbackForTests
        && parsed.host_str().is_some_and(is_loopback_host);
    if parsed.scheme() != "https" && !test_http {
        return Err(AppError::ValidationError(
            "Telegram ApiBaseUrl must use HTTPS".into(),
        ));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(AppError::ValidationError(
            "Telegram ApiBaseUrl must not contain a query or fragment".into(),
        ));
    }
    Ok(parsed.as_str().trim_end_matches('/').to_string())
}

fn validate_option_keys(options: &HashMap<String, String>) -> AppResult<()> {
    for key in options.keys() {
        if ["bottoken", "bot_token", "bot-token"]
            .iter()
            .any(|name| key.eq_ignore_ascii_case(name))
        {
            return Err(AppError::ValidationError(
                "BotToken must not be passed in Options".into(),
            ));
        }
        if !matches!(
            key.as_str(),
            "ChatId"
                | "MessageThreadId"
                | "ApiBaseUrl"
                | "ImageMode"
                | "DisableNotification"
                | "DebounceSeconds"
                | "MaxBatchSeconds"
                | "EditWindowMinutes"
                | "BulkDigestThreshold"
        ) {
            return Err(AppError::ValidationError(format!(
                "Unknown Telegram option '{key}'"
            )));
        }
    }
    Ok(())
}

fn optional_decimal<T: FromStr>(
    options: &HashMap<String, String>,
    key: &str,
) -> AppResult<Option<T>> {
    let Some(value) = options.get(key).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let invalid = || AppError::ValidationError(format!("Invalid Telegram {key}"));
    if !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    value.parse().map(Some).map_err(|_| invalid())
}

pub fn parse_telegram_options_from_request(
    options: &HashMap<String, String>,
    bot_token: String,
    policy: OutboundPolicy,
) -> AppResult<TelegramTarget> {
    let bot_token = validate_bot_token(&bot_token)?;
    validate_option_keys(options)?;
    let option = |key: &str| {
        options
            .get(key)
            .map(String::as_str)
            .filter(|v| !v.is_empty())
    };
    let chat_id = option("ChatId")
        .ok_or_else(|| AppError::ValidationError("Telegram ChatId is required".into()))?;
    TelegramTarget {
        bot_token,
        chat_id: validate_chat_id(chat_id)?,
        message_thread_id: optional_decimal(options, "MessageThreadId")?,
        api_base_url: normalize_telegram_api_base_url(option("ApiBaseUrl"), policy)?,
        image_mode: option("ImageMode")
            .map(TelegramImageMode::parse_strict)
            .transpose()?
            .unwrap_or_default(),
        disable_notification: option("DisableNotification")
            .unwrap_or("false")
            .parse()
            .map_err(|_| {
                AppError::ValidationError("Invalid Telegram DisableNotification".into())
            })?,
        debounce_seconds: optional_decimal(options, "DebounceSeconds")?
            .unwrap_or(DEFAULT_DEBOUNCE_SECONDS),
        max_batch_seconds: optional_decimal(options, "MaxBatchSeconds")?
            .unwrap_or(DEFAULT_MAX_BATCH_SECONDS),
        edit_window_minutes: optional_decimal(options, "EditWindowMinutes")?
            .unwrap_or(DEFAULT_EDIT_WINDOW_MINUTES),
        bulk_digest_threshold: optional_decimal(options, "BulkDigestThreshold")?
            .unwrap_or(DEFAULT_BULK_DIGEST_THRESHOLD),
    }
    .check_bounds()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const TOKEN: &str = "123456789:AAH_valid_token_string_123456";
    const PUBLIC: OutboundPolicy = OutboundPolicy::PublicOnly;

    #[test]
    fn telegram_outbound_policy_is_always_public_only() {
        assert_eq!(telegram_outbound_policy(), OutboundPolicy::PublicOnly);
    }

    fn parse(overrides: &[(&str, &str)]) -> AppResult<TelegramTarget> {
        let mut options = HashMap::from([("ChatId".into(), "-1001234567890".into())]);
        for &(key, value) in overrides {
            options.insert(key.to_string(), value.to_string());
        }
        parse_telegram_options_from_request(&options, TOKEN.into(), PUBLIC)
    }

    #[test]
    fn validates_bot_token_chat_id_thread_and_timing_bounds() -> AppResult<()> {
        assert_eq!(validate_bot_token(&format!(" {TOKEN} "))?, TOKEN);
        assert_eq!(validate_chat_id(" 00042 ")?, "42");
        assert_eq!(validate_chat_id("-00123")?, "-123");
        assert_eq!(validate_chat_id("@my_Channel")?, "@my_Channel");
        let target = parse(&[("MessageThreadId", "42")])?;
        assert_eq!(target.message_thread_id, Some(42));
        assert_eq!(target.debounce_seconds, 30);
        assert_eq!(target.max_batch_seconds, 180);
        assert_eq!(target.edit_window_minutes, 15);
        assert_eq!(target.bulk_digest_threshold, 5);
        assert_eq!(target.image_mode, TelegramImageMode::BackdropFirst);
        assert!(!target.disable_notification);
        assert!(target.is_group_or_channel());
        assert_eq!(target.target_host(), "api.telegram.org");

        let channel = parse(&[
            ("ChatId", "@My_Channel"),
            ("MessageThreadId", "9223372036854775807"),
            ("ImageMode", "poster_first"),
            ("DisableNotification", "true"),
            ("DebounceSeconds", "300"),
            ("MaxBatchSeconds", "300"),
            ("EditWindowMinutes", "0"),
            ("BulkDigestThreshold", "0"),
        ])?;
        assert_eq!(channel.message_thread_id, Some(i64::MAX));
        assert_eq!(channel.image_mode, TelegramImageMode::PosterFirst);
        assert!(channel.disable_notification);
        assert!(channel.is_group_or_channel());
        assert_eq!(
            channel.canonical_chat_key(),
            (
                DEFAULT_TELEGRAM_API_BASE_URL.to_string(),
                "@my_channel".to_string()
            )
        );
        assert!(!parse(&[("ChatId", "123")])?.is_group_or_channel());
        assert_eq!(
            "text_only".parse::<TelegramImageMode>()?,
            TelegramImageMode::TextOnly
        );
        Ok(())
    }

    #[test]
    fn empty_optional_fields_use_defaults_and_extremes_are_inclusive() -> AppResult<()> {
        let empty = parse(&[
            ("ApiBaseUrl", ""),
            ("MessageThreadId", ""),
            ("ImageMode", ""),
            ("DisableNotification", ""),
            ("DebounceSeconds", ""),
            ("MaxBatchSeconds", ""),
            ("EditWindowMinutes", ""),
            ("BulkDigestThreshold", ""),
        ])?;
        assert_eq!(empty, parse(&[])?);
        let limits = parse(&[
            ("DebounceSeconds", "5"),
            ("MaxBatchSeconds", "15"),
            ("EditWindowMinutes", "60"),
            ("BulkDigestThreshold", "50"),
        ])?;
        assert_eq!(limits.debounce_seconds, 5);
        assert_eq!(limits.max_batch_seconds, 15);
        assert_eq!(limits.edit_window_minutes, 60);
        assert_eq!(limits.bulk_digest_threshold, 50);
        assert_eq!(parse(&[("MaxBatchSeconds", "900")])?.max_batch_seconds, 900);
        Ok(())
    }

    #[test]
    fn rejects_malformed_tokens_and_chat_ids() {
        for token in [
            "",
            "123456789:short",
            "1234:AAH_valid_token_string_123456",
            "123456789012345678901:AAH_valid_token_string_123456",
            "1234x:AAH_valid_token_string_123456",
            "123456789:AAH_valid_token:string_123456",
            "123456789:AAH_valid_token string_123456",
            "123456789:AAH_valid_token\0string_123456",
            "123456789:AAH_valid_token_string_12345/",
        ] {
            assert!(validate_bot_token(token).is_err());
        }
        assert!(validate_bot_token(&format!("12345:{}", "a".repeat(250))).is_ok());
        assert!(validate_bot_token(&format!("12345:{}", "a".repeat(251))).is_err());
        for chat_id in [
            "",
            "0",
            "-0",
            "-",
            "+1",
            "1 2",
            "１２３",
            "9223372036854775808",
            "@abc",
            "@1abc",
            "@bad-name",
        ] {
            assert!(validate_chat_id(chat_id).is_err(), "{chat_id}");
        }
        assert!(validate_chat_id(&format!("@{}", "a".repeat(64))).is_ok());
        assert!(validate_chat_id(&format!("@{}", "a".repeat(65))).is_err());
    }

    #[test]
    fn rejects_unknown_options_and_invalid_nonempty_values() {
        let missing_chat =
            parse_telegram_options_from_request(&HashMap::new(), TOKEN.into(), PUBLIC);
        assert!(missing_chat.is_err());
        for key in ["BotToken", "BOT_TOKEN", "bot-token"] {
            assert!(matches!(
                parse(&[(key, TOKEN)]),
                Err(AppError::ValidationError(message))
                    if message == "BotToken must not be passed in Options"
            ));
        }
        for (key, value) in [
            ("chatId", "123"),
            ("Unknown", ""),
            ("ChatId", "0"),
            ("MessageThreadId", "0"),
            ("MessageThreadId", "-1"),
            ("MessageThreadId", "+1"),
            ("MessageThreadId", "9223372036854775808"),
            ("ImageMode", "TextOnly"),
            ("DisableNotification", "True"),
            ("DisableNotification", "0"),
            ("DebounceSeconds", "4"),
            ("DebounceSeconds", "301"),
            ("DebounceSeconds", " 30"),
            ("MaxBatchSeconds", "14"),
            ("MaxBatchSeconds", "29"),
            ("MaxBatchSeconds", "901"),
            ("EditWindowMinutes", "61"),
            ("EditWindowMinutes", "65536"),
            ("BulkDigestThreshold", "1"),
            ("BulkDigestThreshold", "51"),
        ] {
            assert!(
                matches!(parse(&[(key, value)]), Err(AppError::ValidationError(_))),
                "{key}"
            );
        }
    }

    #[test]
    fn api_base_url_enforces_public_https_policy_and_normalizes() -> AppResult<()> {
        for url in [
            "http://api.telegram.org",
            "https://127.0.0.1",
            "https://[::1]",
            "https://192.168.1.10",
            "https://169.254.169.254",
            "https://user:pass@tg.example.com",
            "https://tg.example.com?a=1",
            "https://tg.example.com?",
            "https://tg.example.com#",
            "https://tg.example.com/path#part",
            "https://tg.example.com/a/../b",
            "https://tg.example.com/a/%2e%2E/b",
            "https://tg.example.com/.%2e",
            "https://tg.example.com/%2E./",
            "https://tg.example.com/a\\b",
            "https://tg.example.com/a\nb",
        ] {
            assert!(
                normalize_telegram_api_base_url(Some(url), PUBLIC).is_err(),
                "{url}"
            );
        }
        for raw in [None, Some("  "), Some("https://api.telegram.org/")] {
            assert_eq!(
                normalize_telegram_api_base_url(raw, PUBLIC)?,
                DEFAULT_TELEGRAM_API_BASE_URL
            );
        }
        assert_eq!(
            normalize_telegram_api_base_url(Some(" HTTPS://TG.Example.com/proxy/// "), PUBLIC)?,
            "https://tg.example.com/proxy"
        );
        let local = OutboundPolicy::AllowLoopbackForTests;
        for url in [
            "http://127.0.0.1:18999",
            "http://127.42.0.1",
            "http://[::1]",
            "http://[::ffff:127.0.0.1]",
            "http://localhost",
            "http://tg.localhost",
        ] {
            assert!(
                normalize_telegram_api_base_url(Some(url), local).is_ok(),
                "{url}"
            );
            assert!(
                normalize_telegram_api_base_url(Some(url), PUBLIC).is_err(),
                "{url}"
            );
        }
        for url in [
            "http://api.telegram.org",
            "http://192.168.1.10",
            "http://8.8.8.8",
        ] {
            assert!(normalize_telegram_api_base_url(Some(url), local).is_err());
        }
        Ok(())
    }

    #[test]
    fn telegram_target_debug_never_exposes_bot_token() -> AppResult<()> {
        let target = parse(&[])?;
        let stored = target.to_stored_options();
        for debug in [format!("{target:?}"), format!("{stored:?}")] {
            assert!(debug.contains(r#"bot_token: "[REDACTED]""#));
            assert!(!debug.contains("AAH_valid_token"));
        }
        Ok(())
    }

    #[test]
    fn stored_telegram_options_rejects_unknown_fields() -> AppResult<()> {
        let stored = json!(parse(&[])?.to_stored_options());
        for (key, value) in [
            ("Unknown", json!(true)),
            ("MessageThreadId", json!(null)),
            ("ImageMode", json!({"backdrop_first": null})),
            ("DisableNotification", json!("false")),
        ] {
            let mut invalid = stored.clone();
            invalid[key] = value;
            assert!(serde_json::from_value::<StoredTelegramOptions>(invalid).is_err());
        }
        Ok(())
    }

    #[test]
    fn stored_options_require_canonical_values() -> Result<(), Box<dyn std::error::Error>> {
        let stored = json!(parse(&[])?.to_stored_options());
        for (key, value) in [
            ("BotToken", json!(format!(" {TOKEN}"))),
            ("ChatId", json!("00123")),
            ("MessageThreadId", json!(0)),
            ("ApiBaseUrl", json!("")),
            ("ApiBaseUrl", json!("https://api.telegram.org/")),
            ("ApiBaseUrl", json!("https://localhost")),
            ("DebounceSeconds", json!(4)),
            ("MaxBatchSeconds", json!(29)),
            ("EditWindowMinutes", json!(61)),
            ("BulkDigestThreshold", json!(1)),
        ] {
            let mut invalid = stored.clone();
            invalid[key] = value;
            let options: StoredTelegramOptions = serde_json::from_value(invalid)?;
            assert!(options.into_target(PUBLIC).is_err(), "{key}");
        }
        Ok(())
    }

    #[test]
    fn stored_telegram_options_wire_conversion_omits_bot_token() -> AppResult<()> {
        let target = parse(&[("MessageThreadId", "")])?;
        let stored = target.to_stored_options();
        let wire = stored.to_wire_options();
        assert_eq!(wire.len(), 8);
        assert!(!wire.contains_key("BotToken"));
        assert!(!wire.contains_key("MessageThreadId"));
        assert_eq!(wire["ChatId"], "-1001234567890");
        assert_eq!(wire["ImageMode"], "backdrop_first");
        assert_eq!(wire["DisableNotification"], "false");
        assert_eq!(stored.into_target(PUBLIC)?, target);
        let threaded = parse(&[("MessageThreadId", "9223372036854775807")])?;
        let wire = threaded.to_stored_options().to_wire_options();
        assert_eq!(wire["MessageThreadId"], "9223372036854775807");
        assert_eq!(
            parse_telegram_options_from_request(&wire, TOKEN.into(), PUBLIC)?,
            threaded
        );
        Ok(())
    }
}
