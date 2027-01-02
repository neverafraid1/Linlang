//! Telegram Bot API requests, response classification and one-shot fallbacks.
//! The dispatcher owns retries and per-chat cooldowns.

use std::time::{Duration, Instant};

use bytes::Bytes;
use emby_core::redaction::redact_telegram_token;
use reqwest::Body;
use reqwest::multipart::{Form, Part};
use serde::Deserialize;
use serde_json::{Value, json};
use tracing::warn;

use super::config::TelegramTarget;
use super::format::InlineButton;
use crate::error::{transient_http_status, transient_http_transport};

pub const TELEGRAM_SEND_PHOTO_TIMEOUT: Duration = Duration::from_secs(25);
pub const TELEGRAM_JSON_API_TIMEOUT: Duration = Duration::from_secs(15);
pub const MAX_TELEGRAM_RETRY_AFTER_SECS: u64 = 120;
pub const MAX_RESPONSE_BODY_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TelegramApiAction {
    SendPhoto {
        caption_html: String,
        fallback_text_html: String,
        jpeg_bytes: Bytes,
        inline_buttons: Vec<InlineButton>,
        effect_id: Option<&'static str>,
    },
    SendMessage {
        text_html: String,
        inline_buttons: Vec<InlineButton>,
        effect_id: Option<&'static str>,
    },
    EditMessageCaption {
        message_id: i64,
        caption_html: String,
        inline_buttons: Vec<InlineButton>,
        fallback_fresh_photo: Option<Bytes>,
        fallback_fresh_text_html: String,
    },
    EditMessageText {
        message_id: i64,
        text_html: String,
        inline_buttons: Vec<InlineButton>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TelegramResponseDecision {
    Success {
        message_id: Option<i64>,
    },
    FallbackToSendMessage {
        status: u16,
        reason: String,
    },
    FallbackToFreshSend {
        status: u16,
        reason: String,
    },
    RateLimited {
        retry_after: Duration,
        retryable: bool,
        description: String,
    },
    RetryableTransient {
        status: u16,
        description: String,
    },
    PermanentFailure {
        status: Option<u16>,
        description: String,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TelegramSendOutcome {
    pub delivered: bool,
    pub aborted: bool,
    pub calls_sent: usize,
    pub photo_permanently_rejected: bool,
    pub message_id: Option<i64>,
    pub sent_with_photo: bool,
    pub evicted_edit_key: bool,
    pub retryable: bool,
    pub retry_after: Option<Duration>,
    pub status_code: Option<u16>,
    pub error_message: Option<String>,
    pub duration_ms: u64,
}

#[derive(Deserialize)]
struct ApiResponse {
    ok: bool,
    result: Option<Value>,
    // Validate the wire type, but only the actual HTTP status controls retries.
    #[serde(rename = "error_code")]
    _error_code: Option<u16>,
    description: Option<String>,
    parameters: Option<ResponseParameters>,
}

#[derive(Deserialize)]
struct ResponseParameters {
    retry_after: Option<u64>,
}

fn decode_response(value: Value) -> Option<ApiResponse> {
    // Derived structs also accept positional arrays. Only objects are valid
    // Telegram envelopes and a positional parameter must never trigger a retry.
    let fields = value.as_object()?;
    if fields.get("parameters").is_some_and(Value::is_array) {
        return None;
    }
    serde_json::from_value(value).ok()
}

fn description_or_status(description: Option<String>, status: u16) -> String {
    description
        .filter(|text| !text.trim().is_empty())
        .unwrap_or_else(|| format!("Telegram API HTTP {status}"))
}

/// Descriptions are untrusted until scrubbed with the destination's token.
pub fn classify_telegram_response(
    status: u16,
    body: &str,
    is_photo: bool,
    is_edit: bool,
) -> TelegramResponseDecision {
    let value = serde_json::from_str::<Value>(body).ok();
    // A gateway can return HTML or a JSON error without Telegram's envelope.
    if status != 429 && reqwest::StatusCode::from_u16(status).is_ok_and(transient_http_status) {
        let description = value.and_then(|v| v.get("description")?.as_str().map(str::to_owned));
        return TelegramResponseDecision::RetryableTransient {
            status,
            description: description_or_status(description, status),
        };
    }

    let Some(response) = value.and_then(decode_response) else {
        return TelegramResponseDecision::PermanentFailure {
            status: Some(status),
            description: format!("Invalid Telegram API JSON response (HTTP {status})"),
        };
    };
    if status == 200 && response.ok {
        let message_id = response
            .result
            .as_ref()
            .and_then(|v| v.get("message_id"))
            .and_then(Value::as_i64)
            .filter(|&id| id > 0);
        return TelegramResponseDecision::Success { message_id };
    }

    let description = description_or_status(response.description, status);
    match (status, response.ok) {
        (429, false) => classify_rate_limit(response.parameters, description),
        (400, false) => classify_bad_request(description, is_photo, is_edit),
        _ => TelegramResponseDecision::PermanentFailure {
            status: Some(status),
            description,
        },
    }
}

fn classify_rate_limit(
    parameters: Option<ResponseParameters>,
    description: String,
) -> TelegramResponseDecision {
    match parameters.and_then(|p| p.retry_after) {
        Some(secs) if secs > 0 => TelegramResponseDecision::RateLimited {
            retry_after: Duration::from_secs(secs),
            retryable: secs <= MAX_TELEGRAM_RETRY_AFTER_SECS,
            description,
        },
        _ => TelegramResponseDecision::PermanentFailure {
            status: Some(429),
            description,
        },
    }
}

const STALE_EDIT_ERRORS: &[&str] = &[
    "message to edit not found",
    "message_id_invalid",
    "message can't be edited",
];
const PHOTO_ERRORS: &[&str] = &[
    "image_process_failed",
    "photo_invalid_dimensions",
    "photo_save_file_invalid",
    "caption_too_long",
    "message caption is too long",
    "wrong file identifier",
];

fn classify_bad_request(
    description: String,
    is_photo: bool,
    is_edit: bool,
) -> TelegramResponseDecision {
    let lower = description.to_ascii_lowercase();
    let matches_any = |errors: &[&str]| errors.iter().any(|&error| lower.contains(error));
    if is_edit && lower.contains("message is not modified") {
        TelegramResponseDecision::Success { message_id: None }
    } else if is_edit && matches_any(STALE_EDIT_ERRORS) {
        TelegramResponseDecision::FallbackToFreshSend {
            status: 400,
            reason: description,
        }
    } else if is_photo && !is_edit && matches_any(PHOTO_ERRORS) {
        TelegramResponseDecision::FallbackToSendMessage {
            status: 400,
            reason: description,
        }
    } else {
        TelegramResponseDecision::PermanentFailure {
            status: Some(400),
            description,
        }
    }
}

pub fn is_retryable_transport_error(is_edit: bool, is_connect: bool) -> bool {
    is_edit || is_connect
}

// Borrow the content for one HTTP call. A fallback changes both the wire
// format and whether it is safe to retry an interrupted write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call<'a> {
    SendPhoto {
        caption: &'a str,
        jpeg: &'a Bytes,
        buttons: &'a [InlineButton],
        effect_id: Option<&'static str>,
    },
    SendMessage {
        text: &'a str,
        buttons: &'a [InlineButton],
        effect_id: Option<&'static str>,
    },
    EditCaption {
        id: i64,
        caption: &'a str,
        buttons: &'a [InlineButton],
    },
    EditText {
        id: i64,
        text: &'a str,
        buttons: &'a [InlineButton],
    },
}

impl TelegramApiAction {
    fn initial_call(&self) -> Call<'_> {
        match self {
            Self::EditMessageCaption {
                message_id,
                caption_html,
                inline_buttons,
                ..
            } => Call::EditCaption {
                id: *message_id,
                caption: caption_html,
                buttons: inline_buttons,
            },
            Self::EditMessageText {
                message_id,
                text_html,
                inline_buttons,
            } => Call::EditText {
                id: *message_id,
                text: text_html,
                buttons: inline_buttons,
            },
            _ => self.fresh_send(),
        }
    }

    fn effect_id(&self) -> Option<&'static str> {
        match self {
            Self::SendPhoto { effect_id, .. } | Self::SendMessage { effect_id, .. } => *effect_id,
            Self::EditMessageCaption { .. } | Self::EditMessageText { .. } => None,
        }
    }

    fn fresh_send(&self) -> Call<'_> {
        match self {
            Self::SendPhoto {
                caption_html,
                jpeg_bytes,
                inline_buttons,
                ..
            }
            | Self::EditMessageCaption {
                caption_html,
                fallback_fresh_photo: Some(jpeg_bytes),
                inline_buttons,
                ..
            } => Call::SendPhoto {
                caption: caption_html,
                jpeg: jpeg_bytes,
                buttons: inline_buttons,
                effect_id: self.effect_id(),
            },
            _ => self.send_message(false),
        }
    }

    fn send_message(&self, effect_stripped: bool) -> Call<'_> {
        let (text, buttons) = match self {
            Self::SendMessage {
                text_html,
                inline_buttons,
                ..
            }
            | Self::EditMessageText {
                text_html,
                inline_buttons,
                ..
            }
            | Self::SendPhoto {
                fallback_text_html: text_html,
                inline_buttons,
                ..
            }
            | Self::EditMessageCaption {
                fallback_fresh_text_html: text_html,
                inline_buttons,
                ..
            } => (text_html, inline_buttons),
        };
        Call::SendMessage {
            text,
            buttons,
            effect_id: self.effect_id().filter(|_| !effect_stripped),
        }
    }
}

fn reply_markup_json(buttons: &[InlineButton]) -> Option<Value> {
    (!buttons.is_empty()).then(|| json!({ "inline_keyboard": [buttons] }))
}

fn attach_buttons(payload: &mut Value, buttons: &[InlineButton]) {
    if let Some(markup) = reply_markup_json(buttons) {
        payload["reply_markup"] = markup;
    }
}

fn effective_effect_id(
    target: &TelegramTarget,
    effect_id: Option<&'static str>,
) -> Option<&'static str> {
    effect_id.filter(|_| !target.is_group_or_channel() && !target.disable_notification)
}

fn api_url(target: &TelegramTarget, method: &str) -> String {
    format!(
        "{}/bot{}/{method}",
        target.api_base_url.trim_end_matches('/'),
        target.bot_token
    )
}

fn photo_form(
    target: &TelegramTarget,
    caption: &str,
    jpeg_bytes: &Bytes,
    buttons: &[InlineButton],
    effect_id: Option<&'static str>,
) -> Result<Form, reqwest::Error> {
    let photo = Part::stream_with_length(Body::from(jpeg_bytes.clone()), jpeg_bytes.len() as u64)
        .file_name("cover.jpg")
        .mime_str("image/jpeg")?;
    let mut form = Form::new()
        .text("chat_id", target.chat_id.clone())
        .text("parse_mode", "HTML")
        .text("caption", caption.to_owned());
    if let Some(thread_id) = target.message_thread_id {
        form = form.text("message_thread_id", thread_id.to_string());
    }
    if target.disable_notification {
        form = form.text("disable_notification", "true");
    }
    if let Some(markup) = reply_markup_json(buttons) {
        form = form.text("reply_markup", markup.to_string());
    }
    if let Some(id) = effective_effect_id(target, effect_id) {
        form = form.text("message_effect_id", id);
    }
    Ok(form.part("photo", photo))
}

fn message_payload(
    target: &TelegramTarget,
    text: &str,
    buttons: &[InlineButton],
    effect_id: Option<&'static str>,
) -> Value {
    let mut payload = json!({
        "chat_id": target.chat_id,
        "text": text,
        "parse_mode": "HTML",
        "link_preview_options": { "is_disabled": true },
    });
    if let Some(thread_id) = target.message_thread_id {
        payload["message_thread_id"] = json!(thread_id);
    }
    if target.disable_notification {
        payload["disable_notification"] = json!(true);
    }
    attach_buttons(&mut payload, buttons);
    if let Some(id) = effective_effect_id(target, effect_id) {
        payload["message_effect_id"] = json!(id);
    }
    payload
}

fn edit_caption_payload(
    target: &TelegramTarget,
    message_id: i64,
    caption: &str,
    buttons: &[InlineButton],
) -> Value {
    let mut payload = json!({
        "chat_id": target.chat_id,
        "message_id": message_id,
        "caption": caption,
        "parse_mode": "HTML",
    });
    attach_buttons(&mut payload, buttons);
    payload
}

fn edit_text_payload(
    target: &TelegramTarget,
    message_id: i64,
    text: &str,
    buttons: &[InlineButton],
) -> Value {
    let mut payload = json!({
        "chat_id": target.chat_id,
        "message_id": message_id,
        "text": text,
        "parse_mode": "HTML",
        "link_preview_options": { "is_disabled": true },
    });
    attach_buttons(&mut payload, buttons);
    payload
}

impl Call<'_> {
    fn edit_id(self) -> Option<i64> {
        match self {
            Self::EditCaption { id, .. } | Self::EditText { id, .. } => Some(id),
            _ => None,
        }
    }

    fn with_photo(self) -> bool {
        matches!(self, Self::SendPhoto { .. } | Self::EditCaption { .. })
    }

    fn effect_id(self) -> Option<&'static str> {
        match self {
            Self::SendPhoto { effect_id, .. } | Self::SendMessage { effect_id, .. } => effect_id,
            Self::EditCaption { .. } | Self::EditText { .. } => None,
        }
    }

    fn without_effect(mut self) -> Self {
        match &mut self {
            Self::SendPhoto { effect_id, .. } | Self::SendMessage { effect_id, .. } => {
                *effect_id = None;
            }
            Self::EditCaption { .. } | Self::EditText { .. } => {}
        }
        self
    }

    fn request(
        self,
        client: &reqwest::Client,
        target: &TelegramTarget,
    ) -> Result<reqwest::RequestBuilder, reqwest::Error> {
        let post = |method: &str| client.post(api_url(target, method));
        let request = match self {
            Self::SendPhoto {
                caption,
                jpeg,
                buttons,
                effect_id,
            } => {
                return Ok(post("sendPhoto")
                    .multipart(photo_form(target, caption, jpeg, buttons, effect_id)?)
                    .timeout(TELEGRAM_SEND_PHOTO_TIMEOUT));
            }
            Self::SendMessage {
                text,
                buttons,
                effect_id,
            } => post("sendMessage").json(&message_payload(target, text, buttons, effect_id)),
            Self::EditCaption {
                id,
                caption,
                buttons,
            } => {
                post("editMessageCaption").json(&edit_caption_payload(target, id, caption, buttons))
            }
            Self::EditText { id, text, buttons } => {
                post("editMessageText").json(&edit_text_payload(target, id, text, buttons))
            }
        };
        Ok(request.timeout(TELEGRAM_JSON_API_TIMEOUT))
    }
}

impl TelegramSendOutcome {
    pub fn aborted() -> Self {
        Self {
            aborted: true,
            ..Self::default()
        }
    }

    fn success(call: Call<'_>, status: u16, returned_id: Option<i64>) -> Self {
        let message_id = returned_id.or_else(|| call.edit_id().filter(|&id| id > 0));
        Self {
            delivered: true,
            message_id,
            sent_with_photo: call.with_photo(),
            status_code: Some(status),
            ..Self::default()
        }
    }

    fn failure(
        target: &TelegramTarget,
        status_code: Option<u16>,
        description: &str,
        retryable: bool,
        retry_after: Option<Duration>,
    ) -> Self {
        Self {
            retryable,
            retry_after,
            status_code,
            error_message: Some(redact_telegram_token(description, &target.bot_token)),
            ..Self::default()
        }
    }
}

enum Step {
    RetryWithoutEffect(TelegramSendOutcome),
    FreshSend,
    SendMessage,
    Finished(TelegramSendOutcome),
}

fn response_step(target: &TelegramTarget, call: Call<'_>, status: u16, body: &str) -> Step {
    use TelegramResponseDecision::*;

    let sent_effect = effective_effect_id(target, call.effect_id()).is_some();
    let decision =
        classify_telegram_response(status, body, call.with_photo(), call.edit_id().is_some());
    let outcome = match decision {
        Success { message_id } => TelegramSendOutcome::success(call, status, message_id),
        // Keep proxy-supplied descriptions (which may echo URLs) out of logs.
        FallbackToFreshSend { .. } => {
            warn!(
                status,
                "Telegram message cannot be edited, sending a new message"
            );
            return Step::FreshSend;
        }
        FallbackToSendMessage { .. } => {
            warn!(
                status,
                "Telegram rejected the photo or caption, sending text"
            );
            return Step::SendMessage;
        }
        RateLimited {
            retry_after,
            retryable,
            description,
        } => TelegramSendOutcome::failure(
            target,
            Some(status),
            &description,
            retryable,
            Some(retry_after),
        ),
        RetryableTransient { description, .. } => {
            TelegramSendOutcome::failure(target, Some(status), &description, true, None)
        }
        PermanentFailure {
            status: Some(400),
            description,
        } if sent_effect && description.to_ascii_lowercase().contains("effect") => {
            warn!(status, "Telegram rejected the effect, retrying without it");
            return Step::RetryWithoutEffect(TelegramSendOutcome::failure(
                target,
                Some(400),
                &description,
                false,
                None,
            ));
        }
        PermanentFailure {
            status,
            description,
        } => TelegramSendOutcome::failure(target, status, &description, false, None),
    };
    Step::Finished(outcome)
}

fn oversized_response(target: &TelegramTarget, status: u16) -> TelegramSendOutcome {
    TelegramSendOutcome::failure(
        target,
        Some(status),
        &format!("Telegram API response exceeds {MAX_RESPONSE_BODY_BYTES} bytes"),
        false,
        None,
    )
}

fn append_chunk(body: &mut Vec<u8>, chunk: &[u8]) -> bool {
    if body
        .len()
        .checked_add(chunk.len())
        .is_none_or(|len| len > MAX_RESPONSE_BODY_BYTES)
    {
        return false;
    }
    body.extend_from_slice(chunk);
    true
}

async fn read_body(
    mut response: reqwest::Response,
    target: &TelegramTarget,
    is_edit: bool,
) -> Result<Vec<u8>, TelegramSendOutcome> {
    let status = response.status().as_u16();
    if response
        .content_length()
        .is_some_and(|len| len > MAX_RESPONSE_BODY_BYTES as u64)
    {
        return Err(oversized_response(target, status));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|err| {
        let retryable =
            transient_http_transport(&err) && is_retryable_transport_error(is_edit, false);
        TelegramSendOutcome::failure(
            target,
            Some(status),
            &format!("Telegram response read failed: {}", err.without_url()),
            retryable,
            None,
        )
    })? {
        if !append_chunk(&mut body, &chunk) {
            return Err(oversized_response(target, status));
        }
    }
    Ok(body)
}

async fn send_once(client: &reqwest::Client, target: &TelegramTarget, call: Call<'_>) -> Step {
    let is_edit = call.edit_id().is_some();
    let Ok(request) = call.request(client, target) else {
        return Step::Finished(TelegramSendOutcome::failure(
            target,
            None,
            "Cannot encode Telegram photo",
            false,
            None,
        ));
    };
    let response = match request.send().await {
        Ok(response) => response,
        Err(err) => {
            let retryable = transient_http_transport(&err)
                && is_retryable_transport_error(is_edit, err.is_connect());
            return Step::Finished(TelegramSendOutcome::failure(
                target,
                None,
                &format!("Telegram request failed: {}", err.without_url()),
                retryable,
                None,
            ));
        }
    };
    let status = response.status().as_u16();
    match read_body(response, target, is_edit).await {
        Ok(body) => response_step(target, call, status, &String::from_utf8_lossy(&body)),
        Err(outcome) => Step::Finished(outcome),
    }
}

/// The caller supplies the policy-checked client with redirects and retries disabled.
pub async fn execute_telegram_action(
    client: &reqwest::Client,
    target: &TelegramTarget,
    action: &TelegramApiAction,
) -> TelegramSendOutcome {
    execute_telegram_action_with_guard(client, target, action, || std::future::ready(false)).await
}

pub async fn execute_telegram_action_with_guard<F, Fut>(
    client: &reqwest::Client,
    target: &TelegramTarget,
    action: &TelegramApiAction,
    should_abort: F,
) -> TelegramSendOutcome
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let started = Instant::now();
    let mut outcome =
        execute_calls(action, should_abort, |call| send_once(client, target, call)).await;
    outcome.duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    outcome
}

async fn execute_calls<'a, F: Future<Output = Step>, Fut: Future<Output = bool>>(
    action: &'a TelegramApiAction,
    mut should_abort: impl FnMut() -> Fut,
    mut send: impl FnMut(Call<'a>) -> F,
) -> TelegramSendOutcome {
    let mut call = action.initial_call();
    let mut effect_stripped = false;
    let mut evicted_edit_key = false;
    let mut photo_permanently_rejected = false;
    let mut calls_sent = 0;
    // An edit can become a fresh send, then a photo can become text.
    // A rejected effect stays off for the rest of this sequence.
    let mut outcome = loop {
        if should_abort().await {
            break TelegramSendOutcome::aborted();
        }
        calls_sent += 1;
        match send(call).await {
            Step::RetryWithoutEffect(fallback_outcome) => {
                if effect_stripped || call.effect_id().is_none() {
                    break fallback_outcome;
                }
                effect_stripped = true;
                call = call.without_effect();
            }
            Step::FreshSend => {
                evicted_edit_key = true;
                call = action.fresh_send();
            }
            Step::SendMessage => {
                photo_permanently_rejected = true;
                call = action.send_message(effect_stripped);
            }
            Step::Finished(outcome) => break outcome,
        }
    };
    outcome.evicted_edit_key = evicted_edit_key;
    outcome.photo_permanently_rejected = photo_permanently_rejected;
    outcome.calls_sent = calls_sent;
    outcome
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::future::ready;

    use emby_core::outbound::OutboundPolicy;

    use super::super::config::parse_telegram_options_from_request;
    use super::*;
    use TelegramResponseDecision as Decision;

    const TOKEN: &str = "123456:AAH_secret_token_123456";
    const EFFECT: &str = "5046509860389126442";
    const BAD_EFFECT: &str = r#"{"ok":false,"description":"Bad Request: EFFECT_ID_INVALID"}"#;
    const SENT: &str = r#"{"ok":true,"result":{"message_id":81}}"#;

    fn buttons() -> Vec<InlineButton> {
        vec![
            InlineButton {
                text: "🎬 TMDB ↗".into(),
                url: "https://www.themoviedb.org/movie/31587".into(),
            },
            InlineButton {
                text: "⭐️ IMDb ↗".into(),
                url: "https://www.imdb.com/title/tt0070643/".into(),
            },
        ]
    }

    fn private_target() -> crate::AppResult<TelegramTarget> {
        let mut target = target()?;
        target.chat_id = "123456789".into();
        Ok(target)
    }

    fn target() -> crate::AppResult<TelegramTarget> {
        parse_telegram_options_from_request(
            &HashMap::from([("ChatId".into(), "-100123".into())]),
            TOKEN.into(),
            OutboundPolicy::PublicOnly,
        )
    }

    #[test]
    fn parses_ok_response_and_handles_zero_or_missing_message_id() {
        for (body, message_id) in [
            (r#"{"ok":true,"result":{"message_id":42}}"#, Some(42)),
            (r#"{"ok":true,"result":{"message_id":0}}"#, None),
            (r#"{"ok":true,"result":{"message_id":-1}}"#, None),
            (r#"{"ok":true,"result":{"message_id":"42"}}"#, None),
            (r#"{"ok":true,"result":{}}"#, None),
            (r#"{"ok":true,"result":true}"#, None),
            (r#"{"ok":true}"#, None),
        ] {
            assert_eq!(
                classify_telegram_response(200, body, false, false),
                Decision::Success { message_id }
            );
        }
    }

    #[test]
    fn classifies_429_retry_after_without_premature_clamping() {
        for (secs, retryable) in [
            (1, true),
            (12, true),
            (120, true),
            (121, false),
            (240, false),
            (u64::MAX, false),
        ] {
            let body = json!({
                "ok": false,
                "error_code": 429,
                "description": "Too Many Requests",
                "parameters": { "retry_after": secs },
            });
            assert_eq!(
                classify_telegram_response(429, &body.to_string(), false, false),
                Decision::RateLimited {
                    retry_after: Duration::from_secs(secs),
                    retryable,
                    description: "Too Many Requests".into(),
                }
            );
        }
    }

    #[test]
    fn rejects_missing_zero_or_malformed_cooldowns() {
        for body in [
            r#"{"ok":false}"#,
            r#"{"ok":false,"parameters":{}}"#,
            r#"{"ok":false,"parameters":{"retry_after":0}}"#,
            r#"{"ok":false,"parameters":{"retry_after":-1}}"#,
            r#"{"ok":false,"parameters":{"retry_after":"12"}}"#,
            r#"{"ok":false,"parameters":{"retry_after":1.5}}"#,
            r#"{"ok":false,"parameters":[12]}"#,
        ] {
            assert!(matches!(
                classify_telegram_response(429, body, false, true),
                Decision::PermanentFailure {
                    status: Some(429),
                    ..
                }
            ));
        }
    }

    fn bad_request(description: &str, is_photo: bool, is_edit: bool) -> Decision {
        let body = json!({ "ok": false, "description": description });
        classify_telegram_response(400, &body.to_string(), is_photo, is_edit)
    }

    #[test]
    fn classifies_targeted_400_fallbacks_and_permanent_errors() {
        for reason in [
            "Bad Request: IMAGE_PROCESS_FAILED",
            "PHOTO_INVALID_DIMENSIONS",
            "PHOTO_SAVE_FILE_INVALID",
            "CAPTION_TOO_LONG",
            "Message caption is too long",
            "wrong file identifier specified",
        ] {
            assert_eq!(
                bad_request(reason, true, false),
                Decision::FallbackToSendMessage {
                    status: 400,
                    reason: reason.into(),
                }
            );
            assert!(matches!(
                bad_request(reason, true, true),
                Decision::PermanentFailure { .. }
            ));
        }
        for reason in [
            "Bad Request: Message to edit not found",
            "MESSAGE_ID_INVALID",
            "message can't be edited",
        ] {
            assert_eq!(
                bad_request(reason, true, true),
                Decision::FallbackToFreshSend {
                    status: 400,
                    reason: reason.into(),
                }
            );
            assert!(matches!(
                bad_request(reason, true, false),
                Decision::PermanentFailure { .. }
            ));
        }
        assert_eq!(
            bad_request("Bad Request: MESSAGE IS NOT MODIFIED", true, true),
            Decision::Success { message_id: None }
        );
        for reason in [
            "chat not found",
            "message is not modified",
            "CAPTION_TOO_LONG",
        ] {
            assert!(matches!(
                bad_request(reason, false, false),
                Decision::PermanentFailure { .. }
            ));
        }
    }

    #[test]
    fn only_allowlisted_transient_statuses_override_invalid_json() {
        for status in 400..600 {
            let expected = match status {
                408 | 500 | 502 | 503 | 504 => Decision::RetryableTransient {
                    status,
                    description: format!("Telegram API HTTP {status}"),
                },
                _ => Decision::PermanentFailure {
                    status: Some(status),
                    description: format!("Invalid Telegram API JSON response (HTTP {status})"),
                },
            };
            assert_eq!(
                classify_telegram_response(status, "<html>gateway</html>", true, false),
                expected
            );
        }
        for (body, description) in [
            (r#"{"ok":false,"description":"Unavailable"}"#, "Unavailable"),
            (r#"{"description":"Proxy busy"}"#, "Proxy busy"),
            (r#"{"ok":false,"description":" "}"#, "Telegram API HTTP 503"),
        ] {
            assert_eq!(
                classify_telegram_response(503, body, false, false),
                Decision::RetryableTransient {
                    status: 503,
                    description: description.into(),
                }
            );
        }
    }

    #[test]
    fn http_status_and_ok_must_agree_for_success() {
        for status in [200, 400, 401, 403, 404, 501, 505] {
            let body = r#"{"ok":false,"error_code":503,"description":"chat not found"}"#;
            assert_eq!(
                classify_telegram_response(status, body, true, false),
                Decision::PermanentFailure {
                    status: Some(status),
                    description: "chat not found".into(),
                }
            );
        }
        for (status, body) in [
            (200, "not JSON"),
            (200, "{}"),
            (200, "[true,null,null,null,null]"),
            (200, r#"{"ok":"true"}"#),
            (200, r#"{"ok":true,"error_code":-1}"#),
            (201, r#"{"ok":true}"#),
            (
                400,
                r#"{"ok":true,"description":"message is not modified"}"#,
            ),
        ] {
            assert!(matches!(
                classify_telegram_response(status, body, true, true),
                Decision::PermanentFailure { status: Some(code), .. } if code == status
            ));
        }
    }

    #[test]
    fn uncertain_write_policy_only_retries_connect_or_edits() {
        assert!(!is_retryable_transport_error(false, false));
        assert!(is_retryable_transport_error(false, true));
        assert!(is_retryable_transport_error(true, false));
        assert!(is_retryable_transport_error(true, true));
    }

    #[test]
    fn error_messages_scrub_bot_token() -> anyhow::Result<()> {
        let target = target()?;
        let description = format!(
            "Rejected /bot{TOKEN}/sendPhoto /bot{}/sendMessage {TOKEN} BotToken: \"{TOKEN}\"",
            TOKEN.replace(':', "%3A")
        );
        let body = json!({
            "ok": false,
            "description": description,
            "parameters": { "retry_after": 30 },
        })
        .to_string();
        for status in [401, 429, 503] {
            let Step::Finished(outcome) =
                response_step(&target, photo_action().initial_call(), status, &body)
            else {
                anyhow::bail!("unexpected fallback");
            };
            let message = outcome.error_message.as_deref().unwrap_or_default();
            assert!(message.contains("[REDACTED]"));
            assert!(!message.contains("AAH_secret_token"));
            assert!(!format!("{outcome:?}").contains("AAH_secret_token"));
        }
        Ok(())
    }

    #[test]
    fn send_message_serializes_only_configured_options() -> crate::AppResult<()> {
        let mut target = target()?;
        let mut expected = json!({
            "chat_id": "-100123",
            "text": "<b>Title</b>",
            "parse_mode": "HTML",
            "link_preview_options": { "is_disabled": true },
        });
        assert_eq!(
            message_payload(&target, "<b>Title</b>", &[], None),
            expected
        );
        target.message_thread_id = Some(27);
        expected["message_thread_id"] = json!(27);
        assert_eq!(
            message_payload(&target, "<b>Title</b>", &[], None),
            expected
        );
        target.disable_notification = true;
        expected["disable_notification"] = json!(true);
        assert_eq!(
            message_payload(&target, "<b>Title</b>", &[], None),
            expected
        );
        Ok(())
    }

    #[test]
    fn edit_payloads_omit_send_options_and_limit_previews_on_text() -> crate::AppResult<()> {
        let mut target = target()?;
        target.message_thread_id = Some(27);
        target.disable_notification = true;
        assert_eq!(
            edit_caption_payload(&target, 42, "<i>Caption</i>", &[]),
            json!({
                "chat_id": "-100123",
                "message_id": 42,
                "caption": "<i>Caption</i>",
                "parse_mode": "HTML",
            })
        );
        assert_eq!(
            edit_text_payload(&target, 43, "<i>Updated</i>", &[]),
            json!({
                "chat_id": "-100123",
                "message_id": 43,
                "text": "<i>Updated</i>",
                "parse_mode": "HTML",
                "link_preview_options": { "is_disabled": true },
            })
        );
        Ok(())
    }

    #[test]
    fn sends_and_edits_use_one_keyboard_row_and_only_sends_have_effects() -> crate::AppResult<()> {
        let target = private_target()?;
        let buttons = buttons();
        let markup = json!({"inline_keyboard": [[
            {"text": "🎬 TMDB ↗", "url": "https://www.themoviedb.org/movie/31587"},
            {"text": "⭐️ IMDb ↗", "url": "https://www.imdb.com/title/tt0070643/"}
        ]]});
        assert_eq!(reply_markup_json(&[]), None);
        assert_eq!(reply_markup_json(&buttons).as_ref(), Some(&markup));
        let send = message_payload(&target, "title", &buttons, Some(EFFECT));
        assert_eq!(send["reply_markup"], markup);
        assert_eq!(send["message_effect_id"], EFFECT);
        for edit in [
            edit_caption_payload(&target, 42, "caption", &buttons),
            edit_text_payload(&target, 42, "text", &buttons),
        ] {
            assert_eq!(edit["reply_markup"], markup);
            assert!(edit.get("message_effect_id").is_none());
        }
        Ok(())
    }

    #[test]
    fn groups_channels_and_silent_sends_omit_effects_and_do_not_retry() -> crate::AppResult<()> {
        let mut target = target()?;
        let action = photo_action();
        for (chat_id, silent) in [("-100123", false), ("@channel", false), ("123456789", true)] {
            target.chat_id = chat_id.into();
            target.disable_notification = silent;
            let payload = message_payload(&target, "hello", &[], Some(EFFECT));
            assert!(payload.get("message_effect_id").is_none());
            assert!(matches!(
                response_step(&target, action.initial_call(), 400, BAD_EFFECT),
                Step::Finished(TelegramSendOutcome {
                    status_code: Some(400),
                    retryable: false,
                    ..
                })
            ));
        }
        Ok(())
    }

    #[test]
    fn api_url_preserves_proxy_prefix_and_trims_trailing_slashes() -> crate::AppResult<()> {
        let mut target = target()?;
        assert_eq!(
            api_url(&target, "sendPhoto"),
            format!("https://api.telegram.org/bot{TOKEN}/sendPhoto")
        );
        target.api_base_url = "https://tg.example.com/proxy///".into();
        assert_eq!(
            api_url(&target, "editMessageText"),
            format!("https://tg.example.com/proxy/bot{TOKEN}/editMessageText")
        );
        Ok(())
    }

    #[test]
    fn response_limit_rejects_an_extra_chunk_before_copying() -> crate::AppResult<()> {
        let mut body = vec![0; MAX_RESPONSE_BODY_BYTES - 1];
        assert!(append_chunk(&mut body, &[1]));
        assert!(!append_chunk(&mut body, &[2]));
        assert_eq!(body.len(), MAX_RESPONSE_BODY_BYTES);
        let outcome = oversized_response(&target()?, 503);
        assert!(!outcome.delivered);
        assert!(!outcome.retryable);
        assert_eq!(outcome.status_code, Some(503));
        Ok(())
    }

    #[test]
    fn edits_prefer_returned_ids_and_keep_only_positive_originals() -> anyhow::Result<()> {
        let target = target()?;
        let unchanged = r#"{"ok":false,"description":"message is not modified"}"#;
        let updated = r#"{"ok":true,"result":{"message_id":81}}"#;
        let caption = |id| Call::EditCaption {
            id,
            caption: "a",
            buttons: &[],
        };
        let text = |id| Call::EditText {
            id,
            text: "b",
            buttons: &[],
        };
        for (call, status, body, id, photo) in [
            (caption(42), 400, unchanged, Some(42), true),
            (text(43), 400, unchanged, Some(43), false),
            (caption(0), 400, unchanged, None, true),
            (text(-1), 400, unchanged, None, false),
            (caption(42), 200, updated, Some(81), true),
            (text(43), 200, updated, Some(81), false),
        ] {
            let Step::Finished(outcome) = response_step(&target, call, status, body) else {
                anyhow::bail!("unexpected fallback");
            };
            assert!(outcome.delivered);
            assert_eq!(outcome.message_id, id);
            assert_eq!(outcome.sent_with_photo, photo);
            assert_eq!(outcome.status_code, Some(status));
            assert!(!outcome.evicted_edit_key);
        }
        Ok(())
    }

    fn photo_action() -> TelegramApiAction {
        TelegramApiAction::SendPhoto {
            caption_html: "caption".into(),
            fallback_text_html: "text".into(),
            jpeg_bytes: Bytes::from_static(&[1, 2]),
            inline_buttons: buttons(),
            effect_id: Some(EFFECT),
        }
    }

    async fn scripted_calls<'a>(
        target: &TelegramTarget,
        action: &'a TelegramApiAction,
        responses: &[(u16, &str)],
    ) -> (Vec<Call<'a>>, TelegramSendOutcome) {
        let mut calls = Vec::new();
        let outcome = execute_calls(
            action,
            || ready(false),
            |call| {
                let (status, body) = responses[calls.len()];
                calls.push(call);
                ready(response_step(target, call, status, body))
            },
        )
        .await;
        assert_eq!(outcome.calls_sent, responses.len());
        (calls, outcome)
    }

    #[tokio::test]
    async fn rejected_effect_retries_the_same_send_once_without_effect() -> crate::AppResult<()> {
        let target = private_target()?;
        for action in [
            photo_action(),
            TelegramApiAction::SendMessage {
                text_html: "hello".into(),
                inline_buttons: buttons(),
                effect_id: Some(EFFECT),
            },
        ] {
            let first = action.initial_call();
            assert_eq!(first.effect_id(), Some(EFFECT));
            let (calls, outcome) =
                scripted_calls(&target, &action, &[(400, BAD_EFFECT), (200, SENT)]).await;
            assert_eq!(calls, [first, first.without_effect()]);
            assert_eq!(calls[1].effect_id(), None);
            assert!(outcome.delivered);
            assert_eq!(outcome.message_id, Some(81));
            assert_eq!(outcome.sent_with_photo, first.with_photo());
            assert!(!outcome.photo_permanently_rejected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn repeated_effect_rejection_is_terminal_and_redacts_the_token() -> crate::AppResult<()> {
        let target = private_target()?;
        let action = photo_action();
        let error = json!({
            "ok": false,
            "description": format!("Bad Request: EFFECT_ID_INVALID {TOKEN}"),
        })
        .to_string();
        let (calls, outcome) =
            scripted_calls(&target, &action, &[(400, BAD_EFFECT), (400, &error)]).await;
        assert_eq!(calls[1].effect_id(), None);
        assert!(!outcome.delivered && !outcome.retryable);
        assert_eq!(outcome.status_code, Some(400));
        let message = outcome.error_message.as_deref().unwrap_or_default();
        assert!(message.contains("EFFECT_ID_INVALID"));
        assert!(message.contains("[REDACTED]"));
        assert!(!message.contains(TOKEN));
        Ok(())
    }

    #[test]
    fn effect_retry_requires_both_a_bad_request_and_an_effect_error() -> crate::AppResult<()> {
        let target = private_target()?;
        let action = photo_action();
        for (status, body) in [
            (403, BAD_EFFECT),
            (400, r#"{"ok":false,"description":"chat not found"}"#),
        ] {
            assert!(matches!(
                response_step(&target, action.initial_call(), status, body),
                Step::Finished(TelegramSendOutcome {
                    delivered: false,
                    retryable: false,
                    ..
                })
            ));
        }
        Ok(())
    }

    #[tokio::test]
    async fn effect_retry_step_is_bounded_even_if_repeated() -> crate::AppResult<()> {
        let target = private_target()?;
        let action = photo_action();
        let mut count = 0;
        let outcome = execute_calls(
            &action,
            || ready(false),
            |_| {
                count += 1;
                assert!(count <= 2);
                let failure =
                    TelegramSendOutcome::failure(&target, Some(400), "effect", false, None);
                ready(Step::RetryWithoutEffect(failure))
            },
        )
        .await;
        assert_eq!(outcome.calls_sent, 2);
        assert_eq!(outcome.status_code, Some(400));
        assert!(!outcome.delivered && !outcome.retryable);
        Ok(())
    }

    #[tokio::test]
    async fn guard_aborts_before_retry_without_effect() -> crate::AppResult<()> {
        let target = private_target()?;
        let sent = std::cell::Cell::new(false);
        let outcome = execute_calls(
            &photo_action(),
            || ready(sent.get()),
            |call| {
                assert!(!sent.replace(true), "unexpected effect retry");
                ready(response_step(&target, call, 400, BAD_EFFECT))
            },
        )
        .await;
        assert!(outcome.aborted);
        assert_eq!(outcome.calls_sent, 1);
        assert!(!outcome.photo_permanently_rejected);
        Ok(())
    }

    #[tokio::test]
    async fn text_fallback_keeps_buttons_and_drops_rejected_effects() -> crate::AppResult<()> {
        let target = private_target()?;
        let action = photo_action();
        let bad_photo = r#"{"ok":false,"description":"IMAGE_PROCESS_FAILED"}"#;
        let responses = [(400, BAD_EFFECT), (400, bad_photo), (200, SENT)];
        let (calls, outcome) = scripted_calls(&target, &action, &responses).await;
        assert_eq!(calls[0].effect_id(), Some(EFFECT));
        assert_eq!(calls[1], calls[0].without_effect());
        assert_eq!(
            calls[2],
            Call::SendMessage {
                text: "text",
                buttons: &buttons(),
                effect_id: None,
            }
        );
        assert!(outcome.delivered && outcome.photo_permanently_rejected);
        assert!(!outcome.sent_with_photo);

        let (calls, _) = scripted_calls(&target, &action, &[(400, bad_photo), (200, SENT)]).await;
        assert_eq!(calls[1].effect_id(), Some(EFFECT));
        Ok(())
    }

    #[tokio::test]
    async fn guard_aborts_before_initial_call() {
        let outcome = execute_calls(
            &photo_action(),
            || ready(true),
            |_| -> std::future::Ready<Step> { panic!("unexpected initial call") },
        )
        .await;
        assert!(outcome.aborted);
        assert_eq!(outcome.calls_sent, 0);
        assert!(!outcome.retryable);
        assert!(outcome.error_message.is_none());
    }

    #[tokio::test]
    async fn guard_aborts_before_photo_and_stale_edit_fallbacks() -> crate::AppResult<()> {
        let target = target()?;
        let edit = TelegramApiAction::EditMessageCaption {
            message_id: 42,
            caption_html: "caption".into(),
            inline_buttons: buttons(),
            fallback_fresh_photo: None,
            fallback_fresh_text_html: "text".into(),
        };
        for (action, reason, stale) in [
            (photo_action(), "IMAGE_PROCESS_FAILED", false),
            (edit, "MESSAGE_ID_INVALID", true),
        ] {
            let body = json!({"ok": false, "description": reason}).to_string();
            let sent = std::cell::Cell::new(false);
            let outcome = execute_calls(
                &action,
                || ready(sent.get()),
                |call| {
                    assert!(!sent.replace(true), "unexpected fallback");
                    ready(response_step(&target, call, 400, &body))
                },
            )
            .await;
            assert!(outcome.aborted);
            assert_eq!(outcome.calls_sent, 1);
            assert_eq!(outcome.evicted_edit_key, stale);
            assert_eq!(outcome.photo_permanently_rejected, !stale);
            assert!(!outcome.delivered && !outcome.retryable);
            assert!(outcome.error_message.is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn rejected_photo_stays_rejected_after_text_rate_limit() -> crate::AppResult<()> {
        let target = target()?;
        let outcome = execute_calls(
            &photo_action(),
            || ready(false),
            |call| {
                let (status, body) = match call {
                    Call::SendPhoto { .. } => {
                        (400, r#"{"ok":false,"description":"IMAGE_PROCESS_FAILED"}"#)
                    }
                    Call::SendMessage { text: "text", .. } => {
                        (429, r#"{"ok":false,"parameters":{"retry_after":5}}"#)
                    }
                    _ => panic!("unexpected Telegram call"),
                };
                ready(response_step(&target, call, status, body))
            },
        )
        .await;
        assert_eq!(outcome.calls_sent, 2);
        assert!(outcome.photo_permanently_rejected);
        assert!(outcome.retryable);
        assert_eq!(outcome.retry_after, Some(Duration::from_secs(5)));
        assert!(!outcome.delivered);
        Ok(())
    }

    #[tokio::test]
    async fn stale_caption_can_fall_back_to_photo_then_text_once() -> crate::AppResult<()> {
        let target = target()?;
        let action = TelegramApiAction::EditMessageCaption {
            message_id: 42,
            caption_html: "caption".into(),
            inline_buttons: buttons(),
            fallback_fresh_photo: Some(Bytes::from_static(&[1, 2])),
            fallback_fresh_text_html: "full text".into(),
        };
        let responses = [
            (400, r#"{"ok":false,"description":"MESSAGE_ID_INVALID"}"#),
            (400, r#"{"ok":false,"description":"CAPTION_TOO_LONG"}"#),
            (200, SENT),
        ];
        let (calls, outcome) = scripted_calls(&target, &action, &responses).await;
        assert_eq!(
            calls,
            [
                Call::EditCaption {
                    id: 42,
                    caption: "caption",
                    buttons: &buttons(),
                },
                Call::SendPhoto {
                    caption: "caption",
                    jpeg: &Bytes::from_static(&[1, 2]),
                    buttons: &buttons(),
                    effect_id: None,
                },
                Call::SendMessage {
                    text: "full text",
                    buttons: &buttons(),
                    effect_id: None,
                },
            ]
        );
        assert!(outcome.delivered);
        assert_eq!(outcome.calls_sent, 3);
        assert!(outcome.photo_permanently_rejected);
        assert!(outcome.evicted_edit_key);
        assert!(!outcome.sent_with_photo);
        assert_eq!(outcome.message_id, Some(81));
        Ok(())
    }

    #[tokio::test]
    async fn stale_edits_stay_evicted_when_fresh_text_is_rate_limited() -> crate::AppResult<()> {
        let target = target()?;
        for action in [
            TelegramApiAction::EditMessageCaption {
                message_id: 42,
                caption_html: "caption".into(),
                inline_buttons: buttons(),
                fallback_fresh_photo: None,
                fallback_fresh_text_html: "full text".into(),
            },
            TelegramApiAction::EditMessageText {
                message_id: 42,
                text_html: "full text".into(),
                inline_buttons: buttons(),
            },
        ] {
            let responses = [
                (
                    400,
                    r#"{"ok":false,"description":"message to edit not found"}"#,
                ),
                (429, r#"{"ok":false,"parameters":{"retry_after":240}}"#),
            ];
            let (calls, outcome) = scripted_calls(&target, &action, &responses).await;
            assert_eq!(
                calls,
                [
                    action.initial_call(),
                    Call::SendMessage {
                        text: "full text",
                        buttons: &buttons(),
                        effect_id: None,
                    },
                ]
            );
            assert!(outcome.evicted_edit_key);
            assert!(!outcome.delivered);
            assert!(!outcome.retryable);
            assert_eq!(outcome.retry_after, Some(Duration::from_secs(240)));
            assert_eq!(outcome.status_code, Some(429));
            assert_eq!(outcome.message_id, None);
        }
        Ok(())
    }
}
