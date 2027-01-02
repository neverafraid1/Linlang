//! Emby 4.10 `InternalNotificationRequest` payload builder and sanitization.

use chrono::Utc;
use emby_catalog::item_dto::row_to_dto_with_server_id;
use emby_core::webhook::{
    ArchiveWashNotification, DeletedItemSummary, ItemUserDataWebhookKind, PlaybackWebhookKind,
    TaskWebhookKind, UserWebhookKind,
};
use emby_db::models::MediaItemRow;
use emby_dto::{
    base_item::BaseItemDto,
    enums::MediaProtocol,
    media_source::{MediaSourceInfo, MediaStream},
};
use serde::Serialize;
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::types::{EMBY_COMPAT_VERSION, emby_date};
use crate::webhooks::catalog::{
    DEFAULT_SERVER_NAME, NotificationSampleInfo, NotificationSamplePart,
};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct NotificationServerInfo {
    pub name: String,
    pub id: String,
    pub version: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct NotificationUserDto {
    pub name: String,
    pub id: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct NotificationSessionInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote_end_point: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub application_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct NotificationPlaybackInfo {
    pub played_to_completion: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub position_ticks: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub playlist_index: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub playlist_length: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub playlist_item_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_media_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub play_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media_source: Option<MediaSourceInfo>,
}

/// Emby 4.10 `InternalNotificationRequest` wire payload.
/// All optional fields are omitted when `None` (never serialized as `null`) so
/// consumers like MoviePilot can safely chain `.get(...)` without crashing on
/// explicit `None` values.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct WebhookPayload {
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub date: String,
    pub event: String,
    pub severity: String,
    pub server: NotificationServerInfo,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user: Option<NotificationUserDto>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub item: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<NotificationSessionInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub playback_info: Option<NotificationPlaybackInfo>,
}

impl WebhookPayload {
    pub(super) fn new(
        event: &str,
        title: impl Into<String>,
        server_name: &str,
        server_id: &str,
    ) -> Self {
        Self {
            title: title.into(),
            description: None,
            url: None,
            date: emby_date(Utc::now()),
            event: event.to_owned(),
            severity: "Info".into(),
            server: server_info(server_name, server_id),
            user: None,
            item: None,
            session: None,
            playback_info: None,
        }
    }
}

pub fn server_info(server_name: &str, server_id: &str) -> NotificationServerInfo {
    NotificationServerInfo {
        name: server_name.to_string(),
        id: server_id.to_string(),
        version: EMBY_COMPAT_VERSION.to_string(),
    }
}

pub fn is_remote_url_path(path: &str) -> bool {
    let trimmed = path.trim();
    trimmed.contains("://")
}

fn looks_like_unix_path_token(word: &str) -> bool {
    let token = word.trim_matches([
        '\'', '"', '`', '(', ')', '[', ']', '{', '}', '<', '>', ',', ';', ':', '“', '”', '‘', '’',
        '（', '）', '【', '】', '《', '》', '，', '；', '：',
    ]);
    token.starts_with("~/")
        || token
            .strip_prefix('/')
            .is_some_and(|rest| rest.contains('/'))
}

fn has_windows_drive_path(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.windows(3).enumerate().any(|(i, window)| {
        window[0].is_ascii_alphabetic()
            && window[1] == b':'
            && window[2] == b'/'
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric())
    })
}

fn is_path_prefix_boundary(prev: Option<char>) -> bool {
    prev.is_none_or(|ch| {
        ch.is_whitespace()
            || matches!(
                ch,
                '\'' | '"'
                    | '`'
                    | '('
                    | '['
                    | '{'
                    | '<'
                    | ','
                    | ';'
                    | '='
                    | ':'
                    | '：'
                    | '＝'
                    | '“'
                    | '‘'
                    | '（'
                    | '【'
                    | '《'
            )
    })
}

// A slash introducing a path segment can follow a field assignment or an
// opening delimiter. Infix slashes and spaced separators are display text.
fn has_unix_path(text: &str) -> bool {
    let mut prev = None;
    for (idx, ch) in text.char_indices() {
        if ch == '~' && text[idx..].starts_with("~/") && is_path_prefix_boundary(prev) {
            return true;
        }
        if ch == '/' && is_path_prefix_boundary(prev) {
            let rest = &text[idx + 1..];
            if rest.chars().next().is_some_and(|next| {
                !next.is_whitespace() && !matches!(next, '/' | '\'' | '"' | ')' | ']' | '}')
            }) {
                return true;
            }
        }
        prev = Some(ch);
    }
    false
}

// Omit the whole field if a title or task error contains a private path or credential.
pub(super) fn display_text(raw: &str) -> Option<&str> {
    let text = raw.trim();
    if text.is_empty()
        || text.contains('\\')
        || is_remote_url_path(text)
        || has_windows_drive_path(text)
        || has_unix_path(text)
        || text.split_whitespace().any(looks_like_unix_path_token)
        || emby_core::redaction::redact_log_text(text) != text
    {
        return None;
    }
    Some(text)
}

/// Archive labels may originate from filenames or diagnostic text. Omit
/// unsafe fields entirely on both transports, before any HTML encoding.
pub(super) fn archive_display_text(raw: &str) -> Option<&str> {
    let text = display_text(raw)?;
    if text.starts_with('/') || text.contains("./") || text.contains("//") {
        return None;
    }
    Some(text)
}

fn sanitize_streams(streams: &mut [MediaStream]) {
    for stream in streams {
        if stream.path.as_deref().is_some_and(is_remote_url_path) {
            stream.path = None;
        }
        stream.delivery_url = None;
    }
}

/// Sanitize a `MediaSourceInfo` before outbound webhook delivery so STRM
/// resolved direct cloud links, signed URLs, and sensitive HTTP headers never
/// leak to third-party endpoints.
fn sanitize_media_source_for_webhook(source: &mut MediaSourceInfo, local_item_path: Option<&str>) {
    let safe_local_path = local_item_path
        .map(str::trim)
        .filter(|path| !path.is_empty() && !is_remote_url_path(path))
        .map(str::to_string);

    if source.path.as_deref().is_some_and(is_remote_url_path) {
        source.path = safe_local_path.clone();
        if source.path.is_some() {
            source.protocol = Some(MediaProtocol::File);
            source.is_remote = false;
        }
    }
    if source
        .encoder_path
        .as_deref()
        .is_some_and(is_remote_url_path)
    {
        source.encoder_path = None;
    }
    if source.probe_path.as_deref().is_some_and(is_remote_url_path) {
        source.probe_path = None;
    }
    sanitize_streams(&mut source.media_streams);
    source.required_http_headers.clear();
    source.direct_stream_url = None;
    source.transcoding_url = None;
    source.live_stream_id = None;
    source.open_token = None;
}

/// Prepare a `BaseItemDto` for outbound webhook serialization:
/// - preserves `Item.Path` (local file or `.strm` path required by MoviePilot)
/// - strips remote STRM target URLs and temporary playback credentials from
///   `MediaSources`
/// - drops empty/null-prone optional maps cleanly
pub fn sanitize_item_for_webhook(dto: &mut BaseItemDto, raw_item_path: Option<&str>) {
    if dto.path.as_deref().is_some_and(is_remote_url_path) {
        dto.path = raw_item_path
            .map(str::trim)
            .filter(|path| !path.is_empty() && !is_remote_url_path(path))
            .map(str::to_string);
    }
    // FileName is derived separately from the original path. A URL basename
    // may include its entire signature even when Path has been removed.
    if raw_item_path.is_some_and(is_remote_url_path) || dto.path.is_none() {
        dto.file_name = None;
    } else if let Some(path) = dto.path.as_deref() {
        dto.file_name = std::path::Path::new(path)
            .file_name()
            .and_then(|name| name.to_str())
            .map(str::to_owned);
    }
    let local_path = dto.path.as_deref().or(raw_item_path);
    for source in &mut dto.media_sources {
        sanitize_media_source_for_webhook(source, local_path);
    }
    sanitize_streams(&mut dto.media_streams);
}

/// Convert a sanitized `BaseItemDto` into a JSON object with explicit `null`
/// properties removed recursively so receivers never encounter `null` maps.
pub fn item_dto_to_webhook_value(dto: &BaseItemDto) -> Value {
    let mut value = serde_json::to_value(dto).unwrap_or_else(|_| json!({}));
    strip_null_fields(&mut value);
    value
}

fn strip_null_fields(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.retain(|_, v| !v.is_null());
            for child in map.values_mut() {
                strip_null_fields(child);
            }
        }
        Value::Array(items) => {
            for item in items.iter_mut() {
                strip_null_fields(item);
            }
        }
        _ => {}
    }
}

pub fn build_deleted_item_value(summary: &DeletedItemSummary, server_id: &str) -> Value {
    let mut map = Map::new();
    map.insert("Name".into(), Value::String(summary.name.clone()));
    map.insert("ServerId".into(), Value::String(server_id.to_string()));
    map.insert("Id".into(), Value::String(summary.id.to_string()));
    map.insert("Type".into(), Value::String(summary.item_type.clone()));
    if matches!(
        summary.item_type.as_str(),
        "Movie" | "Episode" | "Video" | "Trailer" | "MusicVideo"
    ) {
        map.insert("MediaType".into(), Value::String("Video".into()));
    }
    if let Some(path) = summary
        .path
        .as_deref()
        .filter(|p| !p.trim().is_empty() && !is_remote_url_path(p))
    {
        map.insert("Path".into(), Value::String(path.to_string()));
    }
    if let Some(series_id) = summary.series_id {
        map.insert("SeriesId".into(), Value::String(series_id.to_string()));
    }
    if let Some(season_id) = summary.season_id {
        map.insert("SeasonId".into(), Value::String(season_id.to_string()));
    }
    if let Some(series_name) = summary.series_name.as_deref().filter(|s| !s.is_empty()) {
        map.insert("SeriesName".into(), Value::String(series_name.to_string()));
    }
    if let Some(season_num) = summary.parent_index_number {
        map.insert("ParentIndexNumber".into(), json!(season_num));
    }
    if let Some(ep_num) = summary.index_number {
        map.insert("IndexNumber".into(), json!(ep_num));
    }
    if let Some(year) = summary.production_year {
        map.insert("ProductionYear".into(), json!(year));
    }
    if let Some(runtime) = summary.run_time_ticks {
        map.insert("RunTimeTicks".into(), json!(runtime));
    }
    if let Some(obj) = summary.provider_ids.as_object()
        && !obj.is_empty()
    {
        map.insert("ProviderIds".into(), Value::Object(obj.clone()));
    }
    Value::Object(map)
}

pub fn build_test_payload(server_name: &str, server_id: &str) -> WebhookPayload {
    WebhookPayload {
        description: Some("Test Notification Description".to_string()),
        ..WebhookPayload::new(
            "system.webhooktest",
            "Test Notification",
            server_name,
            server_id,
        )
    }
}

pub fn build_sample_payload(
    enable_multipart: bool,
    server_name: &str,
    server_id: &str,
) -> NotificationSampleInfo {
    let payload = WebhookPayload {
        description: Some("A computer hacker learns about the true nature of reality.".to_string()),
        user: Some(NotificationUserDto {
            name: "admin".to_string(),
            id: "00000000000000000000000000000001".to_string(),
        }),
        item: Some(json!({
            "Name": "The Matrix",
            "ServerId": server_id,
            "Id": "1024",
            "Type": "Movie",
            "MediaType": "Video",
            "Path": "/media/movies/The Matrix (1999)/The Matrix.mkv",
            "ProductionYear": 1999,
            "RunTimeTicks": 81_234_560_000_i64,
            "ProviderIds": {
                "Tmdb": "603",
                "Imdb": "tt0133093"
            }
        })),
        session: Some(NotificationSessionInfo {
            remote_end_point: Some("192.168.1.50".to_string()),
            client: Some("Emby Web".to_string()),
            device_name: Some("Chrome".to_string()),
            device_id: Some("sample-device-id".to_string()),
            application_version: Some(EMBY_COMPAT_VERSION.to_string()),
            id: Some("sample-session-id".to_string()),
        }),
        playback_info: Some(NotificationPlaybackInfo {
            played_to_completion: false,
            position_ticks: Some(0),
            playlist_index: Some(0),
            playlist_length: Some(1),
            playlist_item_id: Some("playlistItem0".to_string()),
            next_media_type: None,
            play_session_id: Some("sample-play-session".to_string()),
            media_source: None,
        }),
        ..WebhookPayload::new(
            "playback.start",
            "admin started playing The Matrix on Emby Web",
            server_name,
            server_id,
        )
    };

    let body = serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "{}".to_string());
    if enable_multipart {
        NotificationSampleInfo {
            content_type: "multipart/form-data".to_string(),
            parts: vec![NotificationSamplePart {
                content_type: "application/json; charset=utf-8".to_string(),
                name: Some("data".to_string()),
                body,
            }],
        }
    } else {
        NotificationSampleInfo {
            content_type: "application/json; charset=utf-8".to_string(),
            parts: vec![NotificationSamplePart {
                content_type: "application/json; charset=utf-8".to_string(),
                name: None,
                body,
            }],
        }
    }
}

fn sanitized_media(row: MediaItemRow, server_id: &str) -> BaseItemDto {
    let mut dto = row_to_dto_with_server_id(row, Some(server_id));
    let raw_path = dto.path.clone();
    sanitize_item_for_webhook(&mut dto, raw_path.as_deref());
    dto
}

pub(super) fn build_group_payload(
    row: MediaItemRow,
    count: usize,
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let title = format!(
        "{} added {} new episodes on {}",
        row.name, count, server_name
    );
    let dto = sanitized_media(row, server_id);
    WebhookPayload {
        description: dto.overview.clone(),
        item: Some(item_dto_to_webhook_value(&dto)),
        ..WebhookPayload::new("library.new", title, server_name, server_id)
    }
}

fn format_item_display_title(row: &MediaItemRow) -> String {
    if row.r#type == "Episode" {
        let series_name = row.series_name.as_deref();
        if let (Some(series), Some(season), Some(ep)) =
            (series_name, row.parent_index_number, row.index_number)
        {
            return format!("{series} S{season:02}E{ep:02} - {}", row.name);
        }
        if let Some(series) = series_name {
            return format!("{series} - {}", row.name);
        }
    }
    row.name.clone()
}

pub(super) fn build_library_new_item_payload(
    row: MediaItemRow,
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let display = format_item_display_title(&row);
    let dto = sanitized_media(row, server_id);
    WebhookPayload {
        description: dto.overview.clone(),
        item: Some(item_dto_to_webhook_value(&dto)),
        ..WebhookPayload::new(
            "library.new",
            format!("New media added: {display} on {server_name}"),
            server_name,
            server_id,
        )
    }
}

pub(super) fn build_wash_payload(
    library_id: i64,
    item_id: i64,
    series_id: Option<i64>,
    summary: &ArchiveWashNotification,
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let title = archive_display_text(&summary.title).unwrap_or("未命名");
    let mut item = json!({
        "Id": item_id.to_string(),
        "CommittedContentRevision": summary.committed_content_revision,
        "LibraryId": library_id.to_string(),
        "SeriesId": series_id.map(|id| id.to_string()),
        "Name": title,
        "Type": archive_display_text(&summary.media_type),
        "ProductionYear": summary.year,
        "OldQuality": archive_display_text(&summary.old_quality_label),
        "NewQuality": archive_display_text(&summary.new_quality_label),
        "OldScore": summary.old_score,
        "NewScore": summary.new_score,
        "OldSizeBytes": summary.old_size_bytes,
        "NewSizeBytes": summary.new_size_bytes,
        "ReleaseGroup": summary.release_group.as_deref().and_then(archive_display_text),
    });
    strip_null_fields(&mut item);
    WebhookPayload {
        item: Some(item),
        ..WebhookPayload::new(
            "archive.washed",
            format!("{title} · 洗版升级"),
            archive_display_text(server_name).unwrap_or(DEFAULT_SERVER_NAME),
            server_id,
        )
    }
}

pub(super) fn build_confirmation_payload(
    library_id: i64,
    task_id: Uuid,
    task_name: &str,
    pending_count: usize,
    reason_counts: &[(String, usize)],
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let reasons: Vec<_> = reason_counts
        .iter()
        .filter_map(|(reason, n)| {
            Some(json!({"Reason": archive_display_text(reason)?, "Count": n}))
        })
        .collect();
    let mut item = json!({
        "LibraryId": library_id.to_string(),
        "TaskId": task_id.to_string(),
        "TaskName": archive_display_text(task_name),
        "PendingCount": pending_count,
        "ReasonCounts": reasons,
    });
    strip_null_fields(&mut item);
    WebhookPayload {
        severity: "Warning".into(),
        item: Some(item),
        ..WebhookPayload::new(
            "archive.needs_confirmation",
            format!("有 {pending_count} 个待整理文件需要人工确认"),
            archive_display_text(server_name).unwrap_or(DEFAULT_SERVER_NAME),
            server_id,
        )
    }
}

pub(super) fn build_library_deleted_payload(
    summary: &DeletedItemSummary,
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let display = if let (Some(series), Some(s), Some(e)) = (
        summary.series_name.as_deref(),
        summary.parent_index_number,
        summary.index_number,
    ) {
        format!("{series} S{s:02}E{e:02} - {}", summary.name)
    } else {
        summary.name.clone()
    };
    WebhookPayload {
        item: Some(build_deleted_item_value(summary, server_id)),
        ..WebhookPayload::new(
            "library.deleted",
            format!("Media deleted: {display} on {server_name}"),
            server_name,
            server_id,
        )
    }
}

pub(super) struct PlaybackDetails {
    pub position_ticks: Option<i64>,
    pub played_to_completion: bool,
    pub play_session_id: Option<String>,
    pub media_source_id: Option<String>,
}

pub(super) fn build_playback_payload(
    kind: PlaybackWebhookKind,
    row: MediaItemRow,
    user: Option<NotificationUserDto>,
    session: Option<NotificationSessionInfo>,
    details: PlaybackDetails,
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let item_title = format_item_display_title(&row);
    let dto = sanitized_media(row, server_id);

    // Both Item and PlaybackInfo use the same sanitized sources.
    let PlaybackDetails {
        position_ticks,
        played_to_completion,
        play_session_id,
        media_source_id,
    } = details;
    let media_source = media_source_id
        .as_deref()
        .filter(|id| !id.trim().is_empty())
        .and_then(|id| {
            dto.media_sources
                .iter()
                .find(|source| source.id.as_deref() == Some(id))
        })
        .or_else(|| dto.media_sources.first())
        .cloned();

    let user_name = user
        .as_ref()
        .map(|u| u.name.as_str())
        .unwrap_or("Unknown user");
    let device = session
        .as_ref()
        .and_then(|s| s.device_name.as_deref().or(s.client.as_deref()))
        .unwrap_or("unknown device");
    let action = match kind {
        PlaybackWebhookKind::Start => "started playing",
        PlaybackWebhookKind::Pause => "paused",
        PlaybackWebhookKind::Unpause => "resumed",
        PlaybackWebhookKind::Stop => "stopped playing",
    };

    let title = format!("{user_name} {action} {item_title} on {device}");
    WebhookPayload {
        description: dto.overview.clone(),
        user,
        item: Some(item_dto_to_webhook_value(&dto)),
        session,
        playback_info: Some(NotificationPlaybackInfo {
            played_to_completion,
            position_ticks,
            playlist_index: Some(0),
            playlist_length: Some(1),
            playlist_item_id: None,
            next_media_type: None,
            play_session_id: play_session_id.filter(|v| !v.trim().is_empty()),
            media_source,
        }),
        ..WebhookPayload::new(kind.event_id(), title, server_name, server_id)
    }
}

pub(super) fn build_user_data_payload(
    kind: ItemUserDataWebhookKind,
    row: MediaItemRow,
    user: Option<NotificationUserDto>,
    is_favorite: Option<bool>,
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let item_title = format_item_display_title(&row);
    let dto = sanitized_media(row, server_id);
    let user_name = user
        .as_ref()
        .map(|u| u.name.as_str())
        .unwrap_or("Unknown user");
    let title = match kind {
        ItemUserDataWebhookKind::MarkPlayed => {
            format!("{user_name} marked {item_title} played on {server_name}")
        }
        ItemUserDataWebhookKind::MarkUnplayed => {
            format!("{user_name} marked {item_title} unplayed on {server_name}")
        }
        ItemUserDataWebhookKind::Rate => {
            if is_favorite == Some(false) {
                format!("{user_name} removed {item_title} from favorites on {server_name}")
            } else {
                format!("{user_name} added {item_title} to favorites on {server_name}")
            }
        }
    };

    WebhookPayload {
        description: dto.overview.clone(),
        user,
        item: Some(item_dto_to_webhook_value(&dto)),
        ..WebhookPayload::new(kind.event_id(), title, server_name, server_id)
    }
}

pub(super) fn build_user_event_payload(
    kind: UserWebhookKind,
    user_id: Option<Uuid>,
    user_name: &str,
    session: NotificationSessionInfo,
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let (title, severity) = match kind {
        UserWebhookKind::Authenticated => (
            format!("{user_name} authenticated on {server_name}"),
            "Info",
        ),
        UserWebhookKind::AuthenticationFailed => (
            format!("Authentication failed for {user_name} on {server_name}"),
            "Warning",
        ),
        UserWebhookKind::Created => (format!("User {user_name} created on {server_name}"), "Info"),
        UserWebhookKind::Deleted => (format!("User {user_name} deleted on {server_name}"), "Info"),
        UserWebhookKind::PasswordChanged => (
            format!("Password changed for {user_name} on {server_name}"),
            "Info",
        ),
        UserWebhookKind::PolicyUpdated => (
            format!("Policy updated for {user_name} on {server_name}"),
            "Info",
        ),
    };

    let session = (session.device_name.is_some()
        || session.client.is_some()
        || session.device_id.is_some()
        || session.remote_end_point.is_some())
    .then_some(session);

    WebhookPayload {
        severity: severity.to_string(),
        user: user_id.map(|id| NotificationUserDto {
            name: user_name.to_string(),
            id: id.simple().to_string(),
        }),
        session,
        ..WebhookPayload::new(kind.event_id(), title, server_name, server_id)
    }
}

pub(super) fn build_task_payload(
    kind: TaskWebhookKind,
    task_name: String,
    task_key: String,
    error_message: Option<String>,
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let (title, severity) = match kind {
        TaskWebhookKind::Completed => (format!("{task_name} completed"), "Info"),
        TaskWebhookKind::Failed => (format!("{task_name} failed"), "Error"),
        TaskWebhookKind::Cancelled => (format!("{task_name} cancelled"), "Warning"),
    };
    let description = error_message
        .as_deref()
        .and_then(archive_display_text)
        .map(str::to_owned)
        .or_else(|| Some(format!("Task key: {task_key}")));
    WebhookPayload {
        description,
        severity: severity.to_string(),
        ..WebhookPayload::new(kind.event_id(), title, server_name, server_id)
    }
}

pub(super) fn build_admin_payload(
    name: String,
    description: String,
    url: Option<String>,
    level: String,
    server_name: &str,
    server_id: &str,
) -> WebhookPayload {
    let severity = match level.trim().to_ascii_lowercase().as_str() {
        "error" => "Error",
        "warning" | "warn" => "Warning",
        _ => "Info",
    };
    WebhookPayload {
        description: (!description.trim().is_empty()).then_some(description),
        url: url.filter(|u| !u.trim().is_empty()),
        severity: severity.to_string(),
        ..WebhookPayload::new("notifications.admin", name, server_name, server_id)
    }
}

pub(super) fn build_startup_payload(server_name: &str, server_id: &str) -> WebhookPayload {
    WebhookPayload {
        description: Some(format!("{server_name} is now running.")),
        ..WebhookPayload::new(
            "system.serverstartup",
            format!("{server_name} started"),
            server_name,
            server_id,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn archive_http_redacts_embedded_paths_without_losing_slash_labels() -> serde_json::Result<()> {
        for path in [
            "source_path=/mnt/private/movie.mkv",
            r"path=C:\private\movie.mkv",
            "path=C:/private/movie.mkv",
            "path:/private",
            "error(/private)",
            "error[/private]",
            "source='/private'",
            "source=\"/private\"",
            "source=~/private/movie.mkv",
        ] {
            let summary = ArchiveWashNotification {
                title: path.into(),
                old_quality_label: "DV/HDR10".into(),
                new_quality_label: "4K Remux DV/HDR10".into(),
                release_group: Some(path.into()),
                ..Default::default()
            };
            let wash = serde_json::to_value(build_wash_payload(1, 2, None, &summary, path, "id"))?;
            assert_eq!(wash["Item"]["OldQuality"], "DV/HDR10");
            assert_eq!(wash["Item"]["NewQuality"], "4K Remux DV/HDR10");
            assert!(!wash.to_string().contains("private"), "{path}");
            let review = serde_json::to_value(build_confirmation_payload(
                1,
                Uuid::nil(),
                path,
                2,
                &[(path.into(), 1), ("8.4 / 10".into(), 1)],
                path,
                "id",
            ))?;
            assert_eq!(
                review["Item"]["ReasonCounts"],
                json!([{"Reason":"8.4 / 10","Count":1}])
            );
            assert!(!review.to_string().contains("private"), "{path}");
        }
        Ok(())
    }

    #[test]
    fn archive_webhooks_expose_only_scoped_display_data() -> serde_json::Result<()> {
        let summary = ArchiveWashNotification {
            title: "Movie".into(),
            old_quality_label: "https://server/private".into(),
            new_quality_label: "DV/HDR10".into(),
            release_group: Some("/private/group".into()),
            ..Default::default()
        };
        let washed = serde_json::to_value(build_wash_payload(8, 7, None, &summary, "srv", "id"))?;
        assert_eq!(washed["Item"]["LibraryId"], "8");
        assert_eq!(washed["Item"]["NewQuality"], "DV/HDR10");
        assert!(washed["Item"].get("OldQuality").is_none());
        assert!(washed["Item"].get("SeriesId").is_none());
        assert!(!washed.to_string().contains("private"));
        let reasons = vec![("低置信度".into(), 1), ("token=private".into(), 1)];
        let review = serde_json::to_value(build_confirmation_payload(
            9,
            Uuid::nil(),
            "token=private",
            2,
            &reasons,
            "srv",
            "id",
        ))?;
        assert_eq!(review["Event"], "archive.needs_confirmation");
        assert_eq!(review["Item"]["LibraryId"], "9");
        assert_eq!(review["Item"]["PendingCount"], 2);
        assert_eq!(
            review["Item"]["ReasonCounts"],
            json!([{"Reason":"低置信度","Count":1}])
        );
        assert!(!review.to_string().contains("private"));
        Ok(())
    }

    #[test]
    fn media_conversion_strips_signed_urls_before_any_event_uses_the_dto() {
        let mut row = MediaItemRow {
            id: 100,
            entity_id: 200,
            content_id: 400,
            presentation_id: 300,
            content_revision: 0,
            guid: None,
            etag: None,
            name: "Inception".into(),
            original_title: None,
            sort_name: None,
            r#type: "Movie".into(),
            parent_id: None,
            series_entity_id: None,
            series_id: None,
            season_id: None,
            series_name: None,
            season_name: None,
            index_number: None,
            index_number_end: None,
            parent_index_number: None,
            production_year: Some(2010),
            community_rating: Some(8.8),
            official_rating: None,
            date_created: Utc::now(),
            date_modified: None,
            premiere_date: None,
            end_date: None,
            run_time_ticks: None,
            is_folder: false,
            path: Some("https://cdn.example/movie?signature=private".into()),
            library_id: 10,
            overview: None,
            tagline: None,
            video_codec: None,
            audio_codec: None,
            width: None,
            height: None,
            average_frame_rate: None,
            container: None,
            size: None,
            media_sources: json!([]),
            media_streams: json!([]),
            provider_ids: json!({ "Tmdb": "27205", "Imdb": "tt1375666" }),
            image_tags: json!({ "Primary": "abc123" }),
            backdrop_image_tags: json!([]),
            people: json!([]),
            genres: json!(["Sci-Fi"]),
            studios: json!([]),
            tags: json!([]),
            chapters: json!([]),
            external_urls: json!([{"Name": "TheMovieDb", "Url": "https://www.themoviedb.org/movie/27205"}]),
            remote_trailers: json!([]),
            locked_fields: json!([]),
            extra_data: json!({}),
            is_locked: false,
            tmdb_collection_id: None,
            tmdb_collection_name: None,
            strm_target: None,
            intro_start_ticks: None,
            intro_end_ticks: None,
            credits_start_ticks: None,
        };
        let dto = sanitized_media(row.clone(), "srv");
        assert!(dto.path.is_none() && dto.file_name.is_none());
        assert!(
            !item_dto_to_webhook_value(&dto)
                .to_string()
                .contains("signature=private")
        );
        row.path = Some("/movies/Demo.strm".into());
        row.strm_target = Some("https://cdn.example/movie?signature=private".into());
        let dto = sanitized_media(row, "srv");
        assert_eq!(dto.path.as_deref(), Some("/movies/Demo.strm"));
        assert!(
            !item_dto_to_webhook_value(&dto)
                .to_string()
                .contains("signature=private")
        );
    }

    #[test]
    fn test_payload_omits_optional_nulls_and_uses_pascal_case()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let payload = build_test_payload("Linlang", "srv-1");
        let value = serde_json::to_value(&payload)?;
        let Some(obj) = value.as_object() else {
            panic!("object payload required")
        };
        assert_eq!(obj["Event"], "system.webhooktest");
        assert_eq!(obj["Title"], "Test Notification");
        assert_eq!(obj["Severity"], "Info");
        assert_eq!(obj["Server"]["Name"], "Linlang");
        assert_eq!(obj["Server"]["Id"], "srv-1");
        assert!(!obj.contains_key("User"));
        assert!(!obj.contains_key("Item"));
        assert!(!obj.contains_key("Session"));
        assert!(!obj.contains_key("PlaybackInfo"));
        assert!(!obj.contains_key("Url"));
        Ok(())
    }

    #[test]
    fn sanitize_item_strips_remote_strm_links_and_headers_but_keeps_local_path() {
        let mut headers = HashMap::new();
        headers.insert("Authorization".into(), "Bearer secret".into());
        let streams = vec![
            MediaStream {
                path: Some("https://cdn.example.com/sub?token=secret".into()),
                delivery_url: Some("/Videos/42/Subtitles/1?api_key=secret".into()),
                ..Default::default()
            },
            MediaStream {
                path: Some("/media/movies/Demo.zh.srt".into()),
                ..Default::default()
            },
        ];
        let mut dto = BaseItemDto {
            path: Some("/media/movies/Demo.strm".into()),
            media_streams: streams.clone(),
            media_sources: vec![MediaSourceInfo {
                id: Some("mediasource_42".into()),
                path: Some("https://cdn.example.com/signed?token=secret".into()),
                encoder_path: Some("https://cdn.example.com/enc?token=secret".into()),
                probe_path: Some("https://cdn.example.com/probe?token=secret".into()),
                media_streams: streams,
                required_http_headers: headers,
                direct_stream_url: Some("/Videos/42/stream?api_key=secret".into()),
                transcoding_url: Some("/Videos/42/master.m3u8?api_key=secret".into()),
                open_token: Some("open-secret".into()),
                live_stream_id: Some("live-secret".into()),
                is_remote: true,
                ..Default::default()
            }],
            ..Default::default()
        };

        sanitize_item_for_webhook(&mut dto, Some("/media/movies/Demo.strm"));
        assert_eq!(dto.path.as_deref(), Some("/media/movies/Demo.strm"));
        let source = &dto.media_sources[0];
        assert_eq!(source.path.as_deref(), Some("/media/movies/Demo.strm"));
        assert!(!source.is_remote);
        assert!(source.required_http_headers.is_empty());
        assert!(source.encoder_path.is_none());
        assert!(source.probe_path.is_none());
        assert!(source.direct_stream_url.is_none());
        assert!(source.transcoding_url.is_none());
        assert!(source.open_token.is_none());
        assert!(source.live_stream_id.is_none());
        for streams in [&dto.media_streams, &source.media_streams] {
            assert!(streams[0].path.is_none());
            assert!(streams[0].delivery_url.is_none());
            assert_eq!(
                streams[1].path.as_deref(),
                Some("/media/movies/Demo.zh.srt")
            );
        }
        assert!(
            !item_dto_to_webhook_value(&dto)
                .to_string()
                .contains("secret")
        );
    }

    #[test]
    fn direct_remote_filename_never_leaks_to_an_item_payload() -> serde_json::Result<()> {
        let url = "https://host/movie.mp4?signature=private";
        for event in ["playback.start", "library.new", "item.rate"] {
            let mut dto = BaseItemDto {
                path: Some(url.into()),
                file_name: Some("movie.mp4?signature=private".into()),
                ..Default::default()
            };
            sanitize_item_for_webhook(&mut dto, Some(url));
            let mut payload = WebhookPayload::new(event, "Movie", "server", "id");
            payload.item = Some(item_dto_to_webhook_value(&dto));
            assert!(!serde_json::to_string(&payload)?.contains("private"));
        }
        let mut dto = BaseItemDto {
            path: Some("/media/a@b?#.strm".into()),
            ..Default::default()
        };
        sanitize_item_for_webhook(&mut dto, None);
        assert_eq!(dto.file_name.as_deref(), Some("a@b?#.strm"));
        Ok(())
    }

    #[test]
    fn sample_payload_matches_multipart_and_json_modes() {
        let mp = build_sample_payload(true, "Linlang", "srv-1");
        assert_eq!(mp.content_type, "multipart/form-data");
        assert_eq!(mp.parts.len(), 1);
        assert_eq!(mp.parts[0].name.as_deref(), Some("data"));
        assert!(mp.parts[0].body.contains("\"Event\": \"playback.start\""));

        let raw = build_sample_payload(false, "Linlang", "srv-1");
        assert_eq!(raw.content_type, "application/json; charset=utf-8");
        assert_eq!(raw.parts.len(), 1);
        assert!(raw.parts[0].name.is_none());
    }

    #[test]
    fn display_text_and_task_payload_hide_private_paths_urls_and_credentials() {
        for unsafe_text in [
            "无法打开 /nas/private/film.mkv",
            r"Failed to read C:\private\film.mkv",
            "Failed to read ./private/config.json",
            "Upstream https://user:pass@internal.lan/api failed",
            "Upstream rejected Authorization: Bearer super-secret",
            "Upstream error: api_key=super-secret",
            "token=super-secret",
            "password=super-secret",
        ] {
            if !unsafe_text.contains("./") {
                assert!(
                    display_text(unsafe_text).is_none(),
                    "display_text must reject {unsafe_text}"
                );
            }
            let payload = build_task_payload(
                TaskWebhookKind::Failed,
                "Metadata Refresh".into(),
                "RefreshMetadata".into(),
                Some(unsafe_text.into()),
                "Linlang",
                "srv-1",
            );
            assert_eq!(
                payload.description.as_deref(),
                Some("Task key: RefreshMetadata"),
                "unsafe task error must fall back to safe task key summary: {unsafe_text}"
            );
            assert!(
                !payload
                    .description
                    .as_deref()
                    .unwrap_or_default()
                    .contains("secret")
                    && !payload
                        .description
                        .as_deref()
                        .unwrap_or_default()
                        .contains("private"),
                "{unsafe_text}"
            );
        }

        let safe = build_task_payload(
            TaskWebhookKind::Failed,
            "Metadata Refresh".into(),
            "RefreshMetadata".into(),
            Some("  TMDB service unavailable (HTTP 503)  ".into()),
            "Linlang",
            "srv-1",
        );
        assert_eq!(
            safe.description.as_deref(),
            Some("TMDB service unavailable (HTTP 503)")
        );

        let completed = build_task_payload(
            TaskWebhookKind::Completed,
            "Library Scan".into(),
            "RefreshLibrary".into(),
            None,
            "Linlang",
            "srv-1",
        );
        assert_eq!(
            completed.description.as_deref(),
            Some("Task key: RefreshLibrary")
        );
    }
}
