//! Emby session state, queue projection and WebSocket snapshot delivery.
use crate::{ApiError, ApiResult, state::ApiState};
use emby_app::runtime::WsMessage;
use emby_app::sessions::SessionDetails;
use emby_catalog::{
    item_dto::row_to_dto_with_server_id,
    presentation::{emby_date, ensure_json_object},
};
use serde_json::{Map, Value, json};
use uuid::Uuid;
pub(crate) const SESSION_STATE_KEY: &str = "LinlangSessionState";
pub(crate) const PLAY_QUEUE_STATE_KEY: &str = "PlayQueue";
pub(crate) const ADDITIONAL_USERS_STATE_KEY: &str = "AdditionalUsers";
pub(crate) const PLAYER_STATE_KEY: &str = "PlayerState";
pub(crate) const CURRENT_PLAYLIST_ITEM_ID_KEY: &str = "CurrentPlaylistItemId";

pub(crate) fn stable_numeric_id(value: &str) -> i64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    value.hash(&mut h);
    (h.finish() & 0x7fff_ffff) as i64
}

pub(crate) fn json_field<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    value
        .as_object()?
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value)
}

pub(crate) fn json_string(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(value) => (!value.is_empty()).then(|| value.clone()),
        Value::Number(value) => Some(value.to_string()),
        Value::Bool(value) => Some(value.to_string()),
        _ => None,
    }
}

pub(crate) fn json_string_vec(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::Array(values)) => values
            .iter()
            .filter_map(|value| json_string(Some(value)))
            .collect(),
        Some(Value::String(value)) => value
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .collect(),
        _ => Vec::new(),
    }
}

/// Unlike capability lists, playlist IDs are positional. Empty slots must
/// survive parsing, JSON storage and reading the queue back.
pub(crate) fn playlist_id_slots(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::Array(ids)) => ids
            .iter()
            .map(|id| json_string(Some(id)).unwrap_or_default())
            .collect(),
        Some(Value::String(ids)) => ids.split(',').map(|id| id.trim().to_owned()).collect(),
        _ => Vec::new(),
    }
}

pub(crate) fn session_state_object(capabilities: &Value) -> Option<&Map<String, Value>> {
    capabilities
        .get(SESSION_STATE_KEY)
        .and_then(Value::as_object)
}

pub(crate) fn session_player_state(row: &emby_db::models::SessionRow) -> Value {
    let mut player_state = json!({
        "CanSeek": false,
        "IsPaused": false,
        "IsMuted": false,
        "RepeatMode": "RepeatNone",
        "SleepTimerMode": "None",
        "SubtitleOffset": 0,
        "Shuffle": false,
        "PlaybackRate": 1,
    });
    if let Some(stored) = session_state_object(&row.capabilities)
        .and_then(|state| state.get(PLAYER_STATE_KEY))
        .and_then(Value::as_object)
    {
        ensure_json_object(&mut player_state).extend(stored.clone());
    }
    if let Some(position_ticks) = row.now_playing_position_ticks {
        ensure_json_object(&mut player_state).insert("PositionTicks".into(), json!(position_ticks));
    }
    player_state
}

pub(crate) fn value_to_i32(value: Option<&Value>) -> Option<i32> {
    value
        .and_then(Value::as_i64)
        .and_then(|value| i32::try_from(value).ok())
}

pub(crate) fn value_to_string_vec(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    item.as_str()
                        .map(str::to_string)
                        .or_else(|| item.as_i64().map(|value| value.to_string()))
                        .or_else(|| item.as_u64().map(|value| value.to_string()))
                })
                .collect()
        })
        .unwrap_or_default()
}

pub(crate) fn additional_users_from_capabilities(capabilities: &Value) -> Vec<Value> {
    session_state_object(capabilities)
        .and_then(|state| state.get(ADDITIONAL_USERS_STATE_KEY))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

pub(crate) fn session_capability_strings(capabilities: &Value, name: &str) -> Vec<String> {
    json_string_vec(json_field(capabilities, name))
}

pub(crate) fn session_capability_icon_url(capabilities: &Value) -> Option<String> {
    json_string(json_field(capabilities, "IconUrl"))
}

#[derive(Debug, Clone, Default)]
pub(crate) struct PlayQueueRuntime {
    pub(crate) item_ids: Vec<String>,
    pub(crate) playlist_item_ids: Vec<String>,
    pub(crate) playlist_index: i32,
    pub(crate) playlist_length: i32,
}

pub(crate) fn play_queue_runtime(row: &emby_db::models::SessionRow) -> PlayQueueRuntime {
    let stored = session_state_object(&row.capabilities)
        .and_then(|state| state.get(PLAY_QUEUE_STATE_KEY).and_then(Value::as_object));
    let mut item_ids = value_to_string_vec(stored.and_then(|queue| queue.get("ItemIds")));
    if item_ids.is_empty()
        && let Some(item_id) = row.now_playing_item_id
    {
        // `now_playing_item_id` is an internal foreign key. It is only a
        // fallback for legacy sessions; normal reports already keep the
        // public ID in runtime state and are emitted unchanged.
        item_ids.push(item_id.to_string());
    }
    let playlist_item_ids =
        playlist_id_slots(stored.and_then(|queue| queue.get("PlaylistItemIds")));
    let playlist_index = value_to_i32(stored.and_then(|queue| queue.get("PlaylistIndex")))
        .unwrap_or(0)
        .max(0);
    let playlist_length = value_to_i32(stored.and_then(|queue| queue.get("PlaylistLength")))
        .unwrap_or(item_ids.len() as i32)
        .max(item_ids.len() as i32)
        .max(0);

    PlayQueueRuntime {
        item_ids,
        playlist_item_ids,
        playlist_index,
        playlist_length,
    }
}

pub(crate) fn subscribe_sessions(state: &ApiState) -> tokio::sync::broadcast::Receiver<String> {
    let (receiver, worker) = state.session_updates.subscribe();
    if let Some(changes) = worker {
        tokio::spawn(publish_sessions(state.clone(), changes));
    }
    receiver
}

async fn publish_sessions(state: ApiState, mut changes: tokio::sync::watch::Receiver<u64>) {
    use tokio::time::{Duration, MissedTickBehavior, interval};

    let updates = &state.session_updates;
    let mut refresh = interval(Duration::from_secs(30));
    let mut limit = interval(Duration::from_millis(500));
    refresh.set_missed_tick_behavior(MissedTickBehavior::Skip);
    limit.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = updates.messages.closed() => {
                if updates.retire_if_idle() {
                    return;
                }
                continue;
            }
            _ = changes.changed() => {}
            _ = refresh.tick() => {}
        }
        // Coalesce a burst into one tick. Writes during assembly stay pending.
        limit.tick().await;
        changes.borrow_and_update();
        if state.ws_admin_broadcast_tx.receiver_count() == 0
            || updates.messages.receiver_count() == 0
        {
            continue;
        }
        if let Err(error) = send_sessions_snapshot(&state).await {
            tracing::warn!(%error, "Cannot load or assemble WebSocket sessions");
        }
    }
}

async fn send_sessions_snapshot(state: &ApiState) -> ApiResult<()> {
    let messages = &state.session_updates.messages;
    let rows = state.active_sessions_snapshot().await?;
    if messages.receiver_count() == 0 {
        return Ok(());
    }
    let sessions = session_rows_to_emby_json(state, &rows).await?;
    if messages.receiver_count() == 0 {
        return Ok(());
    }
    let message = WsMessage {
        message_type: "Sessions".into(),
        data: Value::Array(sessions),
        message_id: Uuid::new_v4().simple().to_string(),
    };
    let json = serde_json::to_string(&message)
        .map_err(|error| ApiError::InternalError(format!("Cannot serialize sessions: {error}")))?;
    let _ = messages.send(json);
    Ok(())
}

fn session_row_to_emby_json(
    server_id: &str,
    row: &emby_db::models::SessionRow,
    details: &SessionDetails,
) -> Value {
    let SessionDetails {
        user_names,
        now_playing_items,
        device_internal_ids,
    } = details;
    let user_name = row
        .user_id
        .and_then(|user_id| user_names.get(&user_id))
        .cloned()
        .unwrap_or_default();
    let now_playing_item = row.now_playing_item_id.and_then(|item_id| {
        now_playing_items.get(&item_id).and_then(|item| {
            serde_json::to_value(row_to_dto_with_server_id(item.clone(), Some(server_id)))
                .inspect_err(|error| {
                    tracing::warn!(%item_id, %error, "Cannot serialize now-playing item");
                })
                .ok()
        })
    });
    let queue = play_queue_runtime(row);
    let additional_users = additional_users_from_capabilities(&row.capabilities);
    let playable_media_types = session_capability_strings(&row.capabilities, "PlayableMediaTypes");
    let supported_commands = session_capability_strings(&row.capabilities, "SupportedCommands");
    let internal_device_id = device_internal_ids
        .get(&row.device_id)
        .copied()
        .unwrap_or_else(|| stable_numeric_id(&row.device_id));
    let play_state = session_player_state(row);
    let supports_remote_control = row
        .capabilities
        .get("SupportsMediaControl")
        .or_else(|| row.capabilities.get("supportsMediaControl"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut session = json!({
        "PlayState": play_state,
        "AdditionalUsers": additional_users,
        "RemoteEndPoint": row.remote_end_point.clone().unwrap_or_default(),
        "Protocol": "HTTP/1.1",
        "PlayableMediaTypes": playable_media_types,
        "PlaylistIndex": queue.playlist_index,
        "PlaylistLength": queue.playlist_length,
        "Id": row.id,
        "ServerId": server_id,
        "Client": row.client_name.clone().unwrap_or_default(),
        "LastActivityDate": emby_date(row.last_activity_date),
        "DeviceName": row.device_name.clone().unwrap_or_default(),
        "InternalDeviceId": internal_device_id,
        "DeviceId": row.device_id,
        "ApplicationVersion": row.app_version.clone().or_else(|| row.client_version.clone()).unwrap_or_default(),
        "SupportedCommands": supported_commands,
        "SupportsRemoteControl": supports_remote_control,
    });
    if let Some(icon_url) = session_capability_icon_url(&row.capabilities) {
        session["AppIconUrl"] = json!(icon_url);
    }
    if let Some(user_id) = row.user_id {
        session["UserId"] = json!(user_id.simple().to_string());
        session["UserName"] = json!(user_name);
    }
    if let Some(playlist_item_id) = session_state_object(&row.capabilities)
        .and_then(|state| state.get(CURRENT_PLAYLIST_ITEM_ID_KEY))
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
    {
        session["PlaylistItemId"] = json!(playlist_item_id);
    }
    if let Some(item) = now_playing_item {
        session["NowPlayingItem"] = item;
    }
    session
}

pub(crate) async fn session_rows_to_emby_json(
    state: &ApiState,
    rows: &[emby_db::models::SessionRow],
) -> ApiResult<Vec<Value>> {
    let details = SessionDetails::load(&state.db, rows).await?;
    Ok(rows
        .iter()
        .map(|row| session_row_to_emby_json(&state.config.server_id, row, &details))
        .collect())
}
