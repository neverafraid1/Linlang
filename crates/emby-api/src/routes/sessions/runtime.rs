use super::*;

pub(super) fn session_state_object_mut(capabilities: &mut Value) -> &mut Map<String, Value> {
    let root = ensure_json_object(capabilities);
    let state = root
        .entry(SESSION_STATE_KEY.to_string())
        .or_insert_with(|| json!({}));
    ensure_json_object(state)
}

pub(super) fn effective_is_paused(report: &PlaybackProgressInfo) -> Option<bool> {
    if let Some(paused) = report.is_paused {
        return Some(paused);
    }
    match report.event_name.as_ref() {
        Some(emby_dto::enums::ProgressEvent::Pause) => Some(true),
        Some(emby_dto::enums::ProgressEvent::Unpause) => Some(false),
        _ => None,
    }
}

pub(super) fn write_player_state_runtime(
    session_state: &mut Map<String, Value>,
    report: &PlaybackProgressInfo,
) {
    let player_state = session_state
        .entry(PLAYER_STATE_KEY.to_string())
        .or_insert_with(|| json!({}));
    let player_state = ensure_json_object(player_state);
    if let Some(value) = report.can_seek {
        player_state.insert("CanSeek".into(), json!(value));
    }
    if let Some(value) = effective_is_paused(report) {
        player_state.insert("IsPaused".into(), json!(value));
    }
    if let Some(value) = report.is_muted {
        player_state.insert("IsMuted".into(), json!(value));
    }
    if let Some(value) = report.volume_level {
        player_state.insert("VolumeLevel".into(), json!(value));
    }
    if let Some(value) = report.audio_stream_index {
        player_state.insert("AudioStreamIndex".into(), json!(value));
    }
    if let Some(value) = report.subtitle_stream_index {
        player_state.insert("SubtitleStreamIndex".into(), json!(value));
    }
    if let Some(value) = report.media_source_id.as_deref() {
        player_state.insert("MediaSourceId".into(), json!(value));
    }
    if let Some(value) = report.play_method.as_ref() {
        player_state.insert("PlayMethod".into(), json!(value));
    }
    if let Some(value) = report.repeat_mode.as_ref() {
        player_state.insert("RepeatMode".into(), json!(value));
    }
    if let Some(value) = report.sleep_timer_mode.as_deref() {
        player_state.insert("SleepTimerMode".into(), json!(value));
    }
    if let Some(value) = report.shuffle {
        player_state.insert("Shuffle".into(), json!(value));
    }
    if let Some(value) = report.subtitle_offset {
        player_state.insert("SubtitleOffset".into(), json!(value));
    }
    if let Some(value) = report.playback_rate {
        player_state.insert("PlaybackRate".into(), json!(value));
    }
}

pub(super) async fn update_playback_runtime_state(
    state: &ApiState,
    session_id: &str,
    report: &PlaybackProgressInfo,
    include_current_item_in_queue: bool,
) -> ApiResult<bool> {
    // Queue IDs are kept as received (clients already send public IDs and
    // `GET /Sessions/PlayQueue` resolves both public IDs and legacy UUIDs at
    // read time), keeping steady-state progress heartbeats completely DB-free.
    let queue = play_queue_from_report(report, include_current_item_in_queue);
    let playlist_item_id = report
        .playlist_item_id
        .as_deref()
        .filter(|value| !value.is_empty());
    if queue.is_none() && playlist_item_id.is_none() && !has_player_state_update(report) {
        // PositionTicks is persisted by the dedicated batched progress writer.
        // Do not read and rewrite the complete capabilities JSON for a normal
        // time-update heartbeat that carries no other session state.
        return Ok(false);
    }
    let queue_update = queue.is_some() || playlist_item_id.is_some();
    let changed = update_session_runtime_state(state, session_id, |session_state| {
        if let Some(queue) = queue {
            write_play_queue_runtime(session_state, queue);
        }
        if let Some(playlist_item_id) = playlist_item_id {
            session_state.insert(
                CURRENT_PLAYLIST_ITEM_ID_KEY.to_string(),
                json!(playlist_item_id),
            );
        }
        write_player_state_runtime(session_state, report);
    })
    .await?;
    Ok(changed.unwrap_or(queue_update))
}

pub(super) fn normalize_control_command_ids(command: &mut Value) {
    let Some(root) = command.as_object_mut() else {
        return;
    };
    if let Some(Value::Array(values)) = root.remove("ItemIds") {
        let normalized = values
            .into_iter()
            .map(|value| match value {
                Value::String(text) => text
                    .parse::<i64>()
                    .map(serde_json::Number::from)
                    .map(Value::Number)
                    .unwrap_or(Value::String(text)),
                other => other,
            })
            .collect();
        root.insert("ItemIds".to_string(), Value::Array(normalized));
    }
}

pub(super) fn comma_list(value: Option<&str>) -> Option<Vec<String>> {
    value.map(|raw| {
        raw.split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty())
            .map(str::to_string)
            .collect()
    })
}

pub(super) fn additional_users_contains(capabilities: &Value, user_id: Uuid) -> bool {
    additional_users_from_capabilities(capabilities)
        .iter()
        .any(|user| {
            user.get("UserId")
                .and_then(Value::as_str)
                .and_then(|value| Uuid::parse_str(value).ok())
                == Some(user_id)
        })
}

pub(super) fn can_access_session(
    auth: &AuthenticatedUser,
    row: &emby_db::models::SessionRow,
) -> bool {
    auth.is_admin
        || auth.session_id == row.id
        || row.user_id == Some(auth.user_id)
        || additional_users_contains(&row.capabilities, auth.user_id)
}

pub(super) async fn require_session_control(
    state: &ApiState,
    auth: &AuthenticatedUser,
    session_id: &str,
) -> ApiResult<emby_db::models::SessionRow> {
    let row = emby_db::repo::sessions::get_by_id(&state.db, session_id)
        .await?
        .ok_or_else(|| ApiError::NotFound("Session not found".into()))?;
    if can_access_session(auth, &row) {
        return Ok(row);
    }
    let policy = emby_db::repo::users::get_by_id(&state.db, auth.user_id)
        .await?
        .map(|user| user.policy)
        .unwrap_or_else(|| json!({}));
    if policy
        .get("EnableRemoteControlOfOtherUsers")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Ok(row);
    }
    Err(ApiError::Forbidden(
        "Remote control of this session is not permitted".into(),
    ))
}

pub(super) fn queue_item_id_to_string(value: &Value) -> Option<String> {
    value
        .as_str()
        .filter(|id| !id.trim().is_empty())
        .map(str::to_string)
        .or_else(|| value.as_i64().map(|id| id.to_string()))
        .or_else(|| value.as_u64().map(|id| id.to_string()))
}

#[derive(Debug)]
pub(super) struct PlayQueueUpdate {
    pub(super) item_ids: Vec<String>,
    pub(super) playlist_item_ids: Vec<String>,
    pub(super) playlist_index: Option<i32>,
    pub(super) playlist_length: Option<i32>,
}

pub(super) fn play_queue_from_report(
    report: &PlaybackProgressInfo,
    include_current_item: bool,
) -> Option<PlayQueueUpdate> {
    let mut item_ids = Vec::new();
    let mut playlist_item_ids = Vec::new();
    // A compressed list cannot reliably fill gaps, even if its length
    // happens to match the number of valid entries.
    let positional = (report.playlist_item_ids.len() == report.now_playing_queue.len())
        .then_some(&report.playlist_item_ids);
    for (index, entry) in report.now_playing_queue.iter().enumerate() {
        let Some(item_id) = queue_item_id_to_string(&entry.id) else {
            continue;
        };
        item_ids.push(item_id);
        let playlist_id = entry
            .playlist_item_id
            .as_ref()
            .filter(|id| !id.trim().is_empty())
            .or_else(|| positional.and_then(|ids| ids.get(index)));
        playlist_item_ids.push(playlist_id.cloned().unwrap_or_default());
    }
    if report.now_playing_queue.is_empty() {
        playlist_item_ids = report.playlist_item_ids.clone();
    }
    if item_ids.is_empty()
        && include_current_item
        && report.playlist_index.is_none()
        && report.playlist_length.is_none()
        && let Some(item_id) = report.item_id.as_deref().filter(|value| !value.is_empty())
    {
        item_ids.push(item_id.to_owned());
    }
    if item_ids.is_empty()
        && playlist_item_ids.is_empty()
        && report.playlist_index.is_none()
        && report.playlist_length.is_none()
    {
        return None;
    }
    Some(PlayQueueUpdate {
        item_ids,
        playlist_item_ids,
        playlist_index: report.playlist_index,
        playlist_length: report.playlist_length,
    })
}

pub(super) fn has_player_state_update(report: &PlaybackProgressInfo) -> bool {
    report.can_seek.is_some()
        || effective_is_paused(report).is_some()
        || report.is_muted.is_some()
        || report.volume_level.is_some()
        || report.audio_stream_index.is_some()
        || report.subtitle_stream_index.is_some()
        || report.media_source_id.is_some()
        || report.play_method.is_some()
        || report.repeat_mode.is_some()
        || report.sleep_timer_mode.is_some()
        || report.shuffle.is_some()
        || report.subtitle_offset.is_some()
        || report.playback_rate.is_some()
}

pub(super) fn write_play_queue_runtime(
    session_state: &mut Map<String, Value>,
    update: PlayQueueUpdate,
) {
    let queue = session_state
        .entry(PLAY_QUEUE_STATE_KEY.to_string())
        .or_insert_with(|| json!({}));
    let queue = ensure_json_object(queue);
    let replace = !update.item_ids.is_empty();
    if replace {
        queue.insert("ItemIds".into(), json!(update.item_ids));
    }
    if replace || !update.playlist_item_ids.is_empty() {
        queue.insert("PlaylistItemIds".into(), json!(update.playlist_item_ids));
    }
    if let Some(index) = update.playlist_index.or(replace.then_some(0)) {
        queue.insert("PlaylistIndex".into(), json!(index.max(0)));
    }
    let count = queue
        .get("ItemIds")
        .and_then(Value::as_array)
        .map_or(0, Vec::len) as i32;
    if let Some(length) = update.playlist_length.or(replace.then_some(count)) {
        queue.insert("PlaylistLength".into(), json!(length.max(count)));
    }
}

pub(super) async fn update_session_runtime_state<F>(
    state: &ApiState,
    session_id: &str,
    update: F,
) -> ApiResult<Option<bool>>
where
    F: FnOnce(&mut Map<String, Value>),
{
    let runtime_lock = state.session_runtime_lock(session_id);
    let _runtime_guard = runtime_lock.lock().await;
    let (previous, loaded) = match state.cached_session_capabilities(session_id) {
        Some(capabilities) => (capabilities, false),
        None => {
            let Some(row) = emby_db::repo::sessions::get_by_id(&state.db, session_id).await? else {
                return Ok(None);
            };
            let capabilities = std::sync::Arc::new(row.capabilities);
            state.cache_session_capabilities(session_id, capabilities.clone());
            (capabilities, true)
        }
    };
    let mut capabilities = (*previous).clone();
    update(session_state_object_mut(&mut capabilities));
    if capabilities == *previous {
        return Ok(Some(loaded));
    }
    emby_db::repo::sessions::update_capabilities(&state.db, session_id, &capabilities).await?;
    state.cache_session_capabilities(session_id, capabilities.into());
    Ok(Some(true))
}

pub(super) async fn update_session_capabilities_value(
    state: &ApiState,
    session_id: &str,
    mut capabilities: Value,
) -> ApiResult<()> {
    let runtime_lock = state.session_runtime_lock(session_id);
    let _runtime_guard = runtime_lock.lock().await;
    let current_capabilities = match state.cached_session_capabilities(session_id) {
        Some(capabilities) => capabilities,
        None => {
            let Some(row) = emby_db::repo::sessions::get_by_id(&state.db, session_id).await? else {
                return Ok(());
            };
            std::sync::Arc::new(row.capabilities)
        }
    };
    if let Some(runtime_state) = current_capabilities.get(SESSION_STATE_KEY).cloned() {
        ensure_json_object(&mut capabilities).insert(SESSION_STATE_KEY.into(), runtime_state);
    }
    if capabilities == *current_capabilities {
        return Ok(());
    }
    emby_db::repo::sessions::update_capabilities(&state.db, session_id, &capabilities).await?;
    state.cache_session_capabilities(session_id, capabilities.into());
    state.invalidate_active_sessions_snapshot();
    Ok(())
}

pub(super) fn send_session_ws_message(
    state: &ApiState,
    session_id: &str,
    message_type: &str,
    data: Value,
) {
    let message = WsMessage {
        message_type: message_type.into(),
        data,
        message_id: Uuid::new_v4().simple().to_string(),
    };
    let Ok(message) = serde_json::to_string(&message) else {
        return;
    };
    if let Some(connection) = state.session_cache.ws_connections.get(session_id) {
        let _ = connection.tx.send(message);
    }
}

pub(super) fn broadcast_general_command(
    state: &ApiState,
    session_id: &str,
    controlling_user_id: Uuid,
    name: &str,
    arguments: Value,
) {
    send_session_ws_message(
        state,
        session_id,
        "GeneralCommand",
        json!({
            "Id": session_id,
            "ControllingUserId": controlling_user_id.simple().to_string(),
            "Name": name,
            "Arguments": arguments,
        }),
    );
}

pub(super) fn send_direct_general_command(
    state: &ApiState,
    session_id: &str,
    name: &str,
    arguments: Value,
) {
    send_session_ws_message(
        state,
        session_id,
        "GeneralCommand",
        json!({
            "Name": name,
            "Arguments": arguments,
        }),
    );
}

pub(super) fn send_control_general_command(
    state: &ApiState,
    session_id: &str,
    controlling_user_id: Uuid,
    name: &str,
) {
    send_session_ws_message(
        state,
        session_id,
        "GeneralCommand",
        json!({
            "Name": name,
            "Arguments": {},
            "ControllingUserId": controlling_user_id.simple().to_string(),
        }),
    );
}

pub(super) fn send_playstate_command(
    state: &ApiState,
    session_id: &str,
    controlling_user_id: Uuid,
    command: &str,
    mut data: Value,
) {
    let root = ensure_json_object(&mut data);
    root.insert("Id".into(), json!(session_id));
    root.insert("Command".into(), json!(command));
    root.insert(
        "ControllingUserId".into(),
        json!(controlling_user_id.simple().to_string()),
    );
    send_session_ws_message(state, session_id, "Playstate", data);
}

pub(super) fn send_play_command(
    state: &ApiState,
    session_id: &str,
    controlling_user_id: Uuid,
    mut data: Value,
) {
    let root = ensure_json_object(&mut data);
    root.insert("Id".into(), json!(session_id));
    root.insert(
        "ControllingUserId".into(),
        json!(controlling_user_id.simple().to_string()),
    );
    send_session_ws_message(state, session_id, "Play", data);
}
