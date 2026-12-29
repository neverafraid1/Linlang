//! Session and play queue projection for HTTP, WebSocket and remote control.
use super::{
    CURRENT_PLAYLIST_ITEM_ID_KEY, PLAY_QUEUE_STATE_KEY, SessionAction, SessionActor,
    SessionDetails, SessionUpdates, additional_users_contains, additional_users_from_capabilities,
    session_player_state, session_state_object, stable_numeric_id,
};
use crate::{
    AppError, AppResult,
    runtime::{JobRuntime, SessionRegistry, WsMessage},
};
use emby_catalog::resource_ids::parse_media_id;
use std::sync::Arc;

#[derive(Clone)]
pub struct Sessions {
    db: emby_db::PgPool,
    authorization: emby_catalog::AuthorizationCache,
    server_id: String,
    jobs: JobRuntime,
    pub session_cache: SessionRegistry,
    session_updates: Arc<SessionUpdates>,
    ws_admin_broadcast_tx: Arc<tokio::sync::broadcast::Sender<String>>,
}

impl crate::runtime::ServiceFactory {
    pub fn sessions(&self, session_updates: Arc<SessionUpdates>) -> Sessions {
        Sessions {
            db: self.db.clone(),
            authorization: self.authorization.clone(),
            server_id: self.config.server_id.clone(),
            jobs: self.jobs.clone(),
            session_cache: self.session_cache.clone(),
            session_updates,
            ws_admin_broadcast_tx: self.ws_admin_broadcast_tx.clone(),
        }
    }
}

pub fn canonical_session_id(value: &str) -> String {
    Uuid::parse_str(value)
        .map(|id| id.simple().to_string())
        .unwrap_or_else(|_| value.to_string())
}

enum Scope<'a> {
    Active,
    Queue(&'a str),
}

impl Sessions {
    pub async fn require_control(&self, actor: SessionActor<'_>, id: &str) -> AppResult<()> {
        actor.require_control(&self.db, id).await
    }
    pub async fn apply(
        &self,
        actor: SessionActor<'_>,
        id: &str,
        action: SessionAction,
    ) -> AppResult<()> {
        self.session_updates
            .apply(&self.db, &self.jobs, actor, id, action)
            .await
    }

    async fn visible(
        &self,
        actor: SessionActor<'_>,
        id: Option<&str>,
        device: Option<&str>,
        scope: Scope<'_>,
    ) -> AppResult<Vec<emby_db::models::SessionRow>> {
        use emby_db::repo::sessions;
        let id = id.map(canonical_session_id);
        let mut rows = match (id.as_deref(), device, scope) {
            (Some(id), _, _) => sessions::get_active_by_id(&self.db, id)
                .await?
                .into_iter()
                .collect(),
            (_, Some(device), _) => sessions::get_active_by_device(&self.db, device).await?,
            (_, _, Scope::Queue(own)) => {
                match sessions::get_by_id(&self.db, &canonical_session_id(own)).await? {
                    Some(row) => vec![row],
                    None => sessions::get_active(&self.db).await?,
                }
            }
            (_, _, Scope::Active) => sessions::get_active(&self.db).await?,
        };
        // Use the most selective index first. A second filter still narrows the result.
        rows.retain(|row| {
            actor.can_access(row)
                && device.is_none_or(|d| row.device_id == d)
                && id
                    .as_ref()
                    .is_none_or(|i| canonical_session_id(&row.id) == *i)
        });
        Ok(rows)
    }
    pub async fn list(
        &self,
        actor: SessionActor<'_>,
        id: Option<&str>,
        device: Option<&str>,
        controllable_by: Option<&str>,
    ) -> AppResult<Vec<Value>> {
        let viewer = actor.user_id;
        let mut rows = self.visible(actor, id, device, Scope::Active).await?;

        if let Some(uid) = controllable_by {
            let requested_user_id = Uuid::parse_str(uid).ok();
            rows.retain(|row| {
                row.user_id
                    .map(|user_id| user_id.simple().to_string())
                    .as_deref()
                    == Some(uid)
                    || requested_user_id.is_some_and(|user_id| {
                        additional_users_contains(&row.capabilities, user_id)
                    })
            });
        }

        session_rows_to_emby_json(self, rows, Some(viewer)).await
    }
    pub async fn queue(
        &self,
        actor: SessionActor<'_>,
        id: Option<&str>,
        device: Option<&str>,
    ) -> AppResult<Value> {
        let user_id = actor.user_id;
        let scope = Scope::Queue(actor.session_id);
        let rows = self.visible(actor, id, device, scope).await?;

        let queues: Vec<_> = rows.iter().map(play_queue_runtime).collect();
        let mut item_ids: Vec<i64> = queues
            .iter()
            .flat_map(|queue| queue.item_ids.iter())
            .filter_map(|item_id| parse_media_id(item_id))
            .collect();
        item_ids.sort_unstable();
        item_ids.dedup();

        let access = emby_catalog::access::AccessService {
            db: &self.db,
            authorization: &self.authorization,
        };
        let queue_items = emby_catalog::access::visible_items(access, user_id, &item_ids).await?;

        let mut items = Vec::new();
        for queue in queues {
            for (index, item_id) in queue.item_ids.iter().enumerate() {
                let Some(item) = parse_media_id(item_id).and_then(|id| queue_items.get(&id)) else {
                    continue;
                };
                let mut item_json = serde_json::to_value(row_to_dto_with_server_id(
                    item.clone(),
                    Some(&self.server_id),
                ))
                .map_err(|e| AppError::InternalError(e.to_string()))?;
                if let Some(playlist_item_id) = queue
                    .playlist_item_ids
                    .get(index)
                    .filter(|value| !value.is_empty())
                {
                    item_json["PlaylistItemId"] = json!(playlist_item_id);
                }
                items.push(item_json);
            }
        }

        let total_record_count = items.len();
        Ok(json!({
            "Items": items,
            "TotalRecordCount": total_record_count,
        }))
    }
}
use emby_catalog::{item_dto::row_to_dto_with_server_id, presentation::emby_date};
use serde_json::{Value, json};
use uuid::Uuid;
pub fn json_field<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    value
        .as_object()?
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value)
}

pub fn json_string(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(value) => (!value.is_empty()).then(|| value.clone()),
        Value::Number(value) => Some(value.to_string()),
        Value::Bool(value) => Some(value.to_string()),
        _ => None,
    }
}

fn json_string_vec(value: Option<&Value>) -> Vec<String> {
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
pub fn playlist_id_slots(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::Array(ids)) => ids
            .iter()
            .map(|id| json_string(Some(id)).unwrap_or_default())
            .collect(),
        Some(Value::String(ids)) => ids.split(',').map(|id| id.trim().to_owned()).collect(),
        _ => Vec::new(),
    }
}

fn value_to_i32(value: Option<&Value>) -> Option<i32> {
    value
        .and_then(Value::as_i64)
        .and_then(|value| i32::try_from(value).ok())
}

fn value_to_string_vec(value: Option<&Value>) -> Vec<String> {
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

fn session_capability_strings(capabilities: &Value, name: &str) -> Vec<String> {
    json_string_vec(json_field(capabilities, name))
}

fn session_capability_icon_url(capabilities: &Value) -> Option<String> {
    json_string(json_field(capabilities, "IconUrl"))
}

#[derive(Debug, Clone, Default)]
struct PlayQueueRuntime {
    item_ids: Vec<String>,
    playlist_item_ids: Vec<String>,
    playlist_index: i32,
    playlist_length: i32,
}

fn play_queue_runtime(row: &emby_db::models::SessionRow) -> PlayQueueRuntime {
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

pub fn subscribe_sessions(state: &Sessions) -> tokio::sync::broadcast::Receiver<String> {
    let (receiver, worker) = state.session_updates.subscribe();
    if let Some(changes) = worker {
        tokio::spawn(publish_sessions(state.clone(), changes));
    }
    receiver
}

async fn publish_sessions(state: Sessions, mut changes: tokio::sync::watch::Receiver<u64>) {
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

async fn send_sessions_snapshot(state: &Sessions) -> AppResult<()> {
    let messages = &state.session_updates.messages;
    let rows = state.session_updates.snapshot(&state.db).await?;
    if messages.receiver_count() == 0 {
        return Ok(());
    }
    let sessions = session_rows_to_emby_json(state, rows, None).await?;
    if messages.receiver_count() == 0 {
        return Ok(());
    }
    let message = WsMessage {
        message_type: "Sessions".into(),
        data: Value::Array(sessions),
        message_id: Uuid::new_v4().simple().to_string(),
    };
    let json = serde_json::to_string(&message)
        .map_err(|error| AppError::InternalError(format!("Cannot serialize sessions: {error}")))?;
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

async fn session_rows_to_emby_json(
    state: &Sessions,
    mut rows: Vec<emby_db::models::SessionRow>,
    viewer: Option<Uuid>,
) -> AppResult<Vec<Value>> {
    let details = SessionDetails::load(
        &state.db,
        &rows,
        viewer.map(|id| (&state.authorization, id)),
    )
    .await?;
    // Session access can outlive library access. Never expose source or queue
    // identifiers from the stored playback state of a hidden item.
    for row in &mut rows {
        if viewer.is_some()
            && row
                .now_playing_item_id
                .is_some_and(|id| !details.now_playing_items.contains_key(&id))
        {
            row.now_playing_item_id = None;
            row.now_playing_position_ticks = None;
            if let Some(capabilities) = row.capabilities.as_object_mut() {
                capabilities.remove(super::SESSION_STATE_KEY);
            }
        }
    }
    Ok(rows
        .iter()
        .map(|row| session_row_to_emby_json(&state.server_id, row, &details))
        .collect())
}
