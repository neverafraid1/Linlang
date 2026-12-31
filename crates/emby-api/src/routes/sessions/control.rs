use super::*;

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct SessionsQuery {
    /// 过滤：只返回可被该用户控制的 session
    pub(super) controllable_by_user_id: Option<String>,
    pub(super) device_id: Option<String>,
    /// 过滤指定 session id
    pub(super) id: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct CapabilitiesQuery {
    pub(super) id: Option<String>,
    pub(super) playable_media_types: Option<String>,
    pub(super) supported_commands: Option<String>,
    pub(super) supports_media_control: Option<bool>,
    pub(super) supports_sync: Option<bool>,
}

#[cfg(test)]
mod capabilities_query_tests {
    use super::CapabilitiesQuery;

    #[test]
    fn parses_emby_capabilities_query_parameters() {
        let query: CapabilitiesQuery = serde_urlencoded::from_str(
            "Id=abcdef&PlayableMediaTypes=Video&SupportedCommands=DisplayMessage%2CDisplayContent&SupportsMediaControl=true&SupportsSync=false",
        )
        .unwrap();

        assert_eq!(query.id.as_deref(), Some("abcdef"));
        assert_eq!(query.playable_media_types.as_deref(), Some("Video"));
        assert_eq!(
            query.supported_commands.as_deref(),
            Some("DisplayMessage,DisplayContent")
        );
        assert_eq!(query.supports_media_control, Some(true));
        assert_eq!(query.supports_sync, Some(false));
    }
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct PlayQueueQuery {
    pub(super) id: Option<String>,
    pub(super) device_id: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct PlayInstructionQuery {
    pub(super) item_ids: Option<String>,
    pub(super) start_position_ticks: Option<i64>,
    pub(super) play_command: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct ViewingQuery {
    pub(super) item_type: Option<String>,
    pub(super) item_id: Option<String>,
    pub(super) item_name: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct PlaybackReportQuery {
    pub(super) user_id: Option<String>,
    pub(super) item_id: Option<String>,
    pub(super) media_source_id: Option<String>,
    pub(super) position_ticks: Option<i64>,
    pub(super) played_to_completion: Option<bool>,
    pub(super) can_seek: Option<bool>,
    pub(super) is_paused: Option<bool>,
    pub(super) is_muted: Option<bool>,
    pub(super) audio_stream_index: Option<i32>,
    pub(super) subtitle_stream_index: Option<i32>,
    pub(super) volume_level: Option<i32>,
    pub(super) play_method: Option<String>,
    pub(super) play_session_id: Option<String>,
    pub(super) repeat_mode: Option<String>,
    pub(super) subtitle_offset: Option<i32>,
    pub(super) playback_rate: Option<f64>,
    pub(super) event_name: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct PlaybackPingQuery {
    pub(super) play_session_id: Option<String>,
}

pub(super) fn required_play_session_id(query: &PlaybackPingQuery) -> ApiResult<&str> {
    query
        .play_session_id
        .as_deref()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ApiError::PlainText {
            status: StatusCode::BAD_REQUEST,
            message: "Value cannot be null. (Parameter 'key')".into(),
        })
}

pub(super) fn merge_playback_report(
    mut body: PlaybackProgressInfo,
    query: &PlaybackReportQuery,
) -> PlaybackProgressInfo {
    if body.item_id.is_none() {
        body.item_id = query.item_id.clone();
    }
    if body.media_source_id.is_none() {
        body.media_source_id = query.media_source_id.clone();
    }
    if body.position_ticks.is_none() {
        body.position_ticks = query.position_ticks;
    }
    if body.played_to_completion.is_none() {
        body.played_to_completion = query.played_to_completion;
    }
    let play_session_id = [
        body.play_session_id.as_deref(),
        query.play_session_id.as_deref(),
    ]
    .into_iter()
    .flatten()
    .map(str::trim)
    .find(|id| !id.is_empty())
    .map(str::to_owned);
    body.play_session_id = play_session_id;
    if let Some(paused) = query.is_paused {
        body.is_paused = Some(paused);
    }
    if let Some(can_seek) = query.can_seek {
        body.can_seek = Some(can_seek);
    }
    if let Some(is_muted) = query.is_muted {
        body.is_muted = Some(is_muted);
    }
    if let Some(audio_stream_index) = query.audio_stream_index {
        body.audio_stream_index = Some(audio_stream_index);
    }
    if let Some(subtitle_stream_index) = query.subtitle_stream_index {
        body.subtitle_stream_index = Some(subtitle_stream_index);
    }
    if let Some(volume_level) = query.volume_level {
        body.volume_level = Some(volume_level);
    }
    if body.play_method.is_none() {
        body.play_method = query.play_method.as_deref().and_then(parse_play_method);
    }
    if body.repeat_mode.is_none() {
        body.repeat_mode = query.repeat_mode.as_deref().and_then(parse_repeat_mode);
    }
    if let Some(subtitle_offset) = query.subtitle_offset {
        body.subtitle_offset = Some(subtitle_offset);
    }
    if let Some(playback_rate) = query.playback_rate {
        body.playback_rate = Some(playback_rate);
    }
    if body.event_name.is_none() {
        body.event_name = query.event_name.as_deref().and_then(parse_progress_event);
    }
    body
}

pub(super) fn legacy_user_playback_report(
    body: PlaybackProgressInfo,
    query: &PlaybackReportQuery,
    public_item_id: i64,
) -> PlaybackProgressInfo {
    let mut report = merge_playback_report(body, query);
    report.item_id = Some(public_item_id.to_string());
    // Emby reports this legacy endpoint as direct play when the client has
    // supplied a concrete media source but omitted an explicit PlayMethod.
    if report.play_method.is_none() && report.media_source_id.is_some() {
        report.play_method = Some(emby_dto::enums::PlayMethod::DirectPlay);
    }
    report
}

pub(super) fn parse_progress_event(value: &str) -> Option<emby_dto::enums::ProgressEvent> {
    match normalize_enum_value(value).as_str() {
        "timeupdate" => Some(emby_dto::enums::ProgressEvent::TimeUpdate),
        "pause" => Some(emby_dto::enums::ProgressEvent::Pause),
        "unpause" => Some(emby_dto::enums::ProgressEvent::Unpause),
        "volumechange" => Some(emby_dto::enums::ProgressEvent::VolumeChange),
        "repeatmodechange" => Some(emby_dto::enums::ProgressEvent::RepeatModeChange),
        "audiotrackchange" => Some(emby_dto::enums::ProgressEvent::AudioTrackChange),
        "subtitletrackchange" => Some(emby_dto::enums::ProgressEvent::SubtitleTrackChange),
        "playlistitemmove" => Some(emby_dto::enums::ProgressEvent::PlaylistItemMove),
        "playlistitemremove" => Some(emby_dto::enums::ProgressEvent::PlaylistItemRemove),
        "playlistitemadd" => Some(emby_dto::enums::ProgressEvent::PlaylistItemAdd),
        "qualitychange" => Some(emby_dto::enums::ProgressEvent::QualityChange),
        "statechange" => Some(emby_dto::enums::ProgressEvent::StateChange),
        "subtitleoffsetchange" => Some(emby_dto::enums::ProgressEvent::SubtitleOffsetChange),
        "playbackratechange" => Some(emby_dto::enums::ProgressEvent::PlaybackRateChange),
        "shufflechange" => Some(emby_dto::enums::ProgressEvent::ShuffleChange),
        "sleeptimerchange" => Some(emby_dto::enums::ProgressEvent::SleepTimerChange),
        _ => None,
    }
}

pub(super) fn parse_play_method(value: &str) -> Option<emby_dto::enums::PlayMethod> {
    match normalize_enum_value(value).as_str() {
        "directplay" => Some(emby_dto::enums::PlayMethod::DirectPlay),
        "directstream" => Some(emby_dto::enums::PlayMethod::DirectStream),
        "transcode" => Some(emby_dto::enums::PlayMethod::Transcode),
        _ => None,
    }
}

pub(super) fn parse_repeat_mode(value: &str) -> Option<emby_dto::enums::RepeatMode> {
    match normalize_enum_value(value).as_str() {
        "repeatnone" | "none" => Some(emby_dto::enums::RepeatMode::RepeatNone),
        "repeatall" | "all" => Some(emby_dto::enums::RepeatMode::RepeatAll),
        "repeatone" | "one" => Some(emby_dto::enums::RepeatMode::RepeatOne),
        _ => None,
    }
}

pub(super) fn normalize_enum_value(value: &str) -> String {
    value
        .chars()
        .filter(|ch| !matches!(ch, '-' | '_' | ' '))
        .flat_map(char::to_lowercase)
        .collect()
}

pub(super) fn json_i64(value: Option<&Value>) -> Option<i64> {
    match value? {
        Value::Number(value) => value
            .as_i64()
            .or_else(|| value.as_u64().and_then(|value| i64::try_from(value).ok()))
            .or_else(|| value.as_f64().map(|value| value as i64)),
        Value::String(value) => value.trim().parse().ok(),
        _ => None,
    }
}

pub(super) fn json_i32(value: Option<&Value>) -> Option<i32> {
    json_i64(value).and_then(|value| i32::try_from(value).ok())
}

pub(super) fn json_f64(value: Option<&Value>) -> Option<f64> {
    value.and_then(Value::as_f64).or_else(|| {
        value
            .and_then(Value::as_str)
            .and_then(|value| value.parse::<f64>().ok())
    })
}

pub(super) fn json_bool(value: Option<&Value>) -> Option<bool> {
    match value? {
        Value::Bool(value) => Some(*value),
        Value::Number(value) => value.as_i64().map(|value| value != 0),
        Value::String(value) => match normalize_enum_value(value).as_str() {
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

pub(super) fn parse_queue_items(value: Option<&Value>) -> Vec<QueueItem> {
    let Some(Value::Array(items)) = value else {
        return Vec::new();
    };
    items
        .iter()
        .take(emby_app::sessions::MAX_PLAY_QUEUE_ITEMS)
        // Keep one slot per input entry until positional IDs have been matched.
        .map(|item| QueueItem {
            id: if item.is_object() {
                json_field(item, "Id")
                    .or_else(|| json_field(item, "ItemId"))
                    .cloned()
                    .unwrap_or(Value::Null)
            } else {
                item.clone()
            },
            playlist_item_id: json_string(json_field(item, "PlaylistItemId")),
        })
        .collect()
}

fn raw_playlist_id_count(value: Option<&Value>) -> usize {
    match value {
        Some(Value::Array(ids)) => ids.len(),
        Some(Value::String(ids)) => ids.split(',').count(),
        _ => 0,
    }
}

pub(super) fn playback_report_from_value(value: Value) -> PlaybackProgressInfo {
    if !value.is_object() {
        return PlaybackProgressInfo::default();
    }
    let raw_queue = json_field(&value, "NowPlayingQueue");
    let raw_queue_len = raw_queue.and_then(Value::as_array).map_or(0, Vec::len);
    let raw_playlist_ids = json_field(&value, "PlaylistItemIds");
    let playlist_item_ids =
        if raw_queue_len > 0 && raw_playlist_id_count(raw_playlist_ids) != raw_queue_len {
            Vec::new()
        } else {
            playlist_id_slots(raw_playlist_ids)
        };
    PlaybackProgressInfo {
        can_seek: json_bool(json_field(&value, "CanSeek")),
        now_playing_queue: parse_queue_items(raw_queue),
        playlist_item_id: json_string(json_field(&value, "PlaylistItemId")),
        item_id: json_string(json_field(&value, "ItemId")),
        session_id: json_string(json_field(&value, "SessionId")),
        media_source_id: json_string(json_field(&value, "MediaSourceId")),
        position_ticks: json_i64(json_field(&value, "PositionTicks")),
        played_to_completion: json_bool(json_field(&value, "PlayedToCompletion")),
        audio_stream_index: json_i32(json_field(&value, "AudioStreamIndex")),
        subtitle_stream_index: json_i32(json_field(&value, "SubtitleStreamIndex")),
        volume_level: json_i32(json_field(&value, "VolumeLevel")),
        is_muted: json_bool(json_field(&value, "IsMuted")),
        is_paused: json_bool(json_field(&value, "IsPaused")),
        play_method: json_string(json_field(&value, "PlayMethod"))
            .as_deref()
            .and_then(parse_play_method),
        live_stream_id: json_string(json_field(&value, "LiveStreamId")),
        play_session_id: json_string(json_field(&value, "PlaySessionId")),
        repeat_mode: json_string(json_field(&value, "RepeatMode"))
            .as_deref()
            .and_then(parse_repeat_mode),
        sleep_timer_mode: json_string(json_field(&value, "SleepTimerMode")),
        shuffle: json_bool(json_field(&value, "Shuffle")),
        subtitle_offset: json_i32(json_field(&value, "SubtitleOffset")),
        playback_rate: json_f64(json_field(&value, "PlaybackRate")),
        playlist_item_ids,
        playlist_index: json_i32(json_field(&value, "PlaylistIndex")),
        playlist_length: json_i32(json_field(&value, "PlaylistLength")),
        event_name: json_string(json_field(&value, "EventName"))
            .as_deref()
            .and_then(parse_progress_event),
    }
}

/// Empty bodies are legitimate query-only requests. A malformed or non-object
/// body acknowledges the client without performing any lifecycle transition.
pub(super) fn parse_playback_body(bytes: Bytes) -> Option<PlaybackProgressInfo> {
    if bytes.is_empty() {
        return Some(PlaybackProgressInfo::default());
    }
    let value = serde_json::from_slice::<Value>(&bytes).ok()?;
    value.is_object().then(|| playback_report_from_value(value))
}

pub(super) async fn get_sessions(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<SessionsQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(
        state
            .sessions
            .list(
                actor(&auth),
                q.id.as_deref(),
                q.device_id.as_deref(),
                q.controllable_by_user_id.as_deref(),
            )
            .await?,
    ))
}

async fn apply_session_action(
    state: &SessionRoutes,
    auth: &AuthenticatedUser,
    id: &str,
    action: SessionAction,
) -> ApiResult<StatusCode> {
    state.sessions.apply(actor(auth), id, action).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn update_capabilities(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<CapabilitiesQuery>,
) -> ApiResult<impl IntoResponse> {
    let session_id = canonical_session_id(q.id.as_deref().unwrap_or(&auth.session_id));

    let mut root = serde_json::Map::new();
    if let Some(values) = comma_list(q.playable_media_types.as_deref()) {
        root.insert("PlayableMediaTypes".into(), json!(values));
    }
    if let Some(values) = comma_list(q.supported_commands.as_deref()) {
        root.insert("SupportedCommands".into(), json!(values));
    }
    if let Some(value) = q.supports_media_control {
        root.insert("SupportsMediaControl".into(), json!(value));
    }
    if let Some(value) = q.supports_sync {
        root.insert("SupportsSync".into(), json!(value));
    }

    apply_session_action(&state, &auth, &session_id, SessionAction::Patch(root)).await
}

pub(super) async fn update_full_capabilities(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<CapabilitiesQuery>,
    body: Bytes,
) -> ApiResult<impl IntoResponse> {
    let session_id = canonical_session_id(q.id.as_deref().unwrap_or(&auth.session_id));

    let body = Value::Object(parse_optional_json_object(body)?);
    apply_session_action(&state, &auth, &session_id, SessionAction::Replace(body)).await
}

pub(super) async fn get_play_queue(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<PlayQueueQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(
        state
            .sessions
            .queue(actor(&auth), q.id.as_deref(), q.device_id.as_deref())
            .await?,
    ))
}

fn remote_control_response(
    target: &AuthorizedControlTarget,
    message_type: &str,
    delivered: usize,
) -> impl IntoResponse {
    if delivered == 0 {
        tracing::warn!(
            session_id = target.session_id(),
            message_type,
            "Remote-control command had no live WebSocket recipient"
        );
    }
    command_acknowledgement(delivered)
}

fn command_acknowledgement(delivered: usize) -> impl IntoResponse {
    use axum::http::header::{HeaderName, HeaderValue};

    (
        [(
            HeaderName::from_static("x-linlang-command-delivered"),
            HeaderValue::from_static(if delivered > 0 { "true" } else { "false" }),
        )],
        StatusCode::NO_CONTENT,
    )
}

#[test]
fn delivery_header_preserves_no_content_for_online_and_offline_targets() {
    for (delivered, expected) in [(0, "false"), (1, "true"), (8, "true")] {
        let response = command_acknowledgement(delivered).into_response();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(response.headers()["x-linlang-command-delivered"], expected);
    }
}

pub(super) async fn send_command(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    body: Bytes,
) -> ApiResult<impl IntoResponse> {
    let target = authorize_session_control(&state, &auth, &id).await?;
    let command = parse_optional_json_object(body)?;
    let name = command
        .get("Name")
        .and_then(Value::as_str)
        .unwrap_or("GeneralCommand");
    let arguments = command
        .get("Arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let delivered = target.broadcast_general_command(&state, name, arguments);
    Ok(remote_control_response(&target, "GeneralCommand", delivered).into_response())
}

pub(super) async fn send_named_command(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, command)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    let target = authorize_session_control(&state, &auth, &id).await?;
    let delivered = target.send_control_general_command(&state, &command);
    Ok(remote_control_response(&target, "GeneralCommand", delivered).into_response())
}

pub(super) async fn instruct_play(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<PlayInstructionQuery>,
    body: Bytes,
) -> ApiResult<impl IntoResponse> {
    let target = authorize_session_control(&state, &auth, &id).await?;
    let mut root = parse_optional_json_object(body)?;
    if let Some(item_ids) = comma_list(q.item_ids.as_deref()) {
        root.insert("ItemIds".into(), json!(item_ids));
    }
    if let Some(position) = q.start_position_ticks {
        root.insert("StartPositionTicks".into(), json!(position));
    }
    if let Some(play_command) = q.play_command.as_deref() {
        root.insert("PlayCommand".into(), json!(play_command));
    }
    if let Some(ids) = root.get_mut("ItemIds") {
        let ids = ids
            .as_array_mut()
            .ok_or_else(|| ApiError::ValidationError("ItemIds must be an array".into()))?;
        for value in ids {
            let id = match &*value {
                Value::String(text) => text.trim().parse::<i64>().ok(),
                number => number.as_i64(),
            }
            .ok_or_else(|| ApiError::ValidationError("Invalid playback item ID".into()))?;
            *value = Value::from(id);
        }
    }
    let delivered = target.send_play_command(&state, root);
    Ok(remote_control_response(&target, "Play", delivered).into_response())
}

fn parse_optional_json_object(body: Bytes) -> ApiResult<Map<String, Value>> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(Map::new());
    }
    match serde_json::from_slice(&body) {
        Ok(Value::Object(fields)) => Ok(fields),
        Ok(_) => Err(ApiError::ValidationError(
            "Expected a command object".into(),
        )),
        Err(err) => Err(ApiError::ValidationError(format!(
            "Invalid JSON body: {err}"
        ))),
    }
}

pub(super) async fn playstate_command(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, command)): Path<(String, String)>,
    body: Bytes,
) -> ApiResult<impl IntoResponse> {
    let target = authorize_session_control(&state, &auth, &id).await?;
    let body = parse_optional_json_object(body)?;
    let delivered = target.send_playstate_command(&state, &command, body);
    Ok(remote_control_response(&target, "Playstate", delivered).into_response())
}

pub(super) async fn send_message(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(query): Query<MessageQuery>,
    body: Bytes,
) -> ApiResult<impl IntoResponse> {
    let target = authorize_session_control(&state, &auth, &id).await?;
    let body = parse_optional_json_object(body)?;
    let header = query
        .header
        .as_deref()
        .or_else(|| body.get("Header").and_then(Value::as_str))
        .unwrap_or("");
    let text = query
        .text
        .as_deref()
        .or_else(|| body.get("Text").and_then(Value::as_str))
        .unwrap_or("");
    let timeout_ms = query
        .timeout_ms
        .or_else(|| body.get("TimeoutMs").and_then(Value::as_i64))
        .unwrap_or(5000);
    let command = json!({
        "Header": header,
        "Text": text,
        "TimeoutMs": timeout_ms.to_string(),
    });
    let delivered = target.send_direct_general_command(&state, "DisplayMessage", command);
    Ok(remote_control_response(&target, "GeneralCommand", delivered).into_response())
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct MessageQuery {
    pub(super) header: Option<String>,
    pub(super) text: Option<String>,
    pub(super) timeout_ms: Option<i64>,
}

pub(super) async fn instruct_viewing(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<ViewingQuery>,
    body: Bytes,
) -> ApiResult<impl IntoResponse> {
    let target = authorize_session_control(&state, &auth, &id).await?;
    let mut root = parse_optional_json_object(body)?;
    if let Some(item_type) = q.item_type.as_deref() {
        root.insert("ItemType".into(), json!(item_type));
    }
    if let Some(item_id) = q.item_id.as_deref() {
        root.insert("ItemId".into(), json!(item_id));
    }
    if let Some(item_name) = q.item_name.as_deref() {
        root.insert("ItemName".into(), json!(item_name));
    }
    let delivered =
        target.send_direct_general_command(&state, "DisplayContent", Value::Object(root));
    Ok(remote_control_response(&target, "GeneralCommand", delivered).into_response())
}

pub(super) async fn add_session_user(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, user_id)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    let id = canonical_session_id(&id);
    let user_id =
        Uuid::parse_str(&user_id).map_err(|_| ApiError::NotFound("User not found".into()))?;

    apply_session_action(&state, &auth, &id, SessionAction::AddUser(user_id)).await
}

pub(super) async fn remove_session_user(
    State(state): State<SessionRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, user_id)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    let id = canonical_session_id(&id);
    let user_id =
        Uuid::parse_str(&user_id).map_err(|_| ApiError::NotFound("User not found".into()))?;

    apply_session_action(&state, &auth, &id, SessionAction::RemoveUser(user_id)).await
}
#[cfg(test)]
mod session_id_canonicalization_tests {
    use super::canonical_session_id;

    #[test]
    fn canonical_session_id_normalizes_hyphenated_uuids_and_preserves_custom_ids() {
        assert_eq!(
            canonical_session_id("550e8400-e29b-41d4-a716-446655440000"),
            "550e8400e29b41d4a716446655440000"
        );
        assert_eq!(
            canonical_session_id("550E8400-E29B-41D4-A716-446655440000"),
            "550e8400e29b41d4a716446655440000"
        );
        assert_eq!(
            canonical_session_id("0123456789abcdef0123456789abcdef:apple-tv"),
            "0123456789abcdef0123456789abcdef:apple-tv"
        );
    }
}
