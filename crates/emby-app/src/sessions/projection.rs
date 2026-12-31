//! Session and play queue projection for HTTP, WebSocket and remote control.
use super::{
    CURRENT_PLAYLIST_ITEM_ID_KEY, MAX_PLAY_QUEUE_ID_LEN, MAX_PLAY_QUEUE_ITEMS,
    PLAY_QUEUE_STATE_KEY, SESSION_STATE_KEY, SessionAction, SessionActor, SessionDetails,
    SessionUpdates, additional_user_ids, additional_users_contains, session_player_state,
    session_state_object, stable_numeric_id,
};
use crate::{
    AppError, AppResult,
    runtime::{JobRuntime, SessionRegistry, WsMessage},
};
use emby_catalog::resource_ids::parse_media_id;
use emby_dto::{base_item::BaseItemDto, query::QueryResult};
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
    ) -> AppResult<Vec<emby_db::models::SessionRow>> {
        use emby_db::repo::sessions;
        let id = id.map(canonical_session_id);
        let mut rows = match (id.as_deref(), device) {
            (Some(id), _) => sessions::get_active_by_id(&self.db, id)
                .await?
                .into_iter()
                .collect(),
            (_, Some(device)) => sessions::get_active_by_device(&self.db, device).await?,
            _ => sessions::get_active(&self.db).await?,
        };
        rows.retain(|row| actor.can_access(row) && device.is_none_or(|d| row.device_id == d));
        Ok(rows)
    }
    pub async fn list(
        &self,
        actor: SessionActor<'_>,
        id: Option<&str>,
        device: Option<&str>,
        controllable_by: Option<&str>,
    ) -> AppResult<Vec<Value>> {
        let Ok(controllable_by) = controllable_by.map(Uuid::parse_str).transpose() else {
            return Ok(Vec::new());
        };
        let mut rows = self.visible(actor, id, device).await?;
        if let Some(target) = controllable_by {
            rows.retain(|row| {
                row.user_id == Some(target) || additional_users_contains(&row.capabilities, target)
            });
        }

        session_rows_to_emby_json(self, rows, Some(actor), controllable_by).await
    }
    pub async fn queue(
        &self,
        actor: SessionActor<'_>,
        id: Option<&str>,
        device: Option<&str>,
    ) -> AppResult<QueryResult<BaseItemDto>> {
        let user_id = actor.user_id;
        // A device-less API key may have no session. Its queue is then empty.
        let id = id.or_else(|| device.is_none().then_some(actor.session_id));
        let rows = self.visible(actor, id, device).await?;

        let entries: Vec<_> = rows
            .iter()
            .flat_map(|row| {
                let queue = &row.capabilities[SESSION_STATE_KEY][PLAY_QUEUE_STATE_KEY];
                queue_entries(queue, row.now_playing_item_id)
            })
            .take(MAX_PLAY_QUEUE_ITEMS)
            .collect();
        let mut item_ids: Vec<_> = entries.iter().map(|(id, _)| *id).collect();
        item_ids.sort_unstable();
        item_ids.dedup();

        let access = emby_catalog::access::AccessService {
            db: &self.db,
            authorization: &self.authorization,
        };
        let queue_items =
            emby_catalog::access::visible_item_dtos(access, user_id, &item_ids, &self.server_id)
                .await?;

        let items: Vec<_> = entries
            .into_iter()
            .filter_map(|(id, playlist_id)| {
                let mut item = queue_items.get(&id)?.clone();
                item.playlist_item_id = playlist_id;
                Some(item)
            })
            .collect();
        Ok(QueryResult {
            total_record_count: items.len() as i32,
            items,
            ..Default::default()
        })
    }
}
use emby_catalog::presentation::emby_date;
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

fn truncate_play_queue_id(value: String) -> String {
    if value.len() <= MAX_PLAY_QUEUE_ID_LEN {
        return value;
    }
    let mut end = MAX_PLAY_QUEUE_ID_LEN;
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].to_owned()
}

/// Unlike capability lists, playlist IDs are positional. Empty slots must
/// survive parsing, JSON storage and reading the queue back.
pub fn playlist_id_slots(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::Array(ids)) => ids
            .iter()
            .take(MAX_PLAY_QUEUE_ITEMS)
            .map(|id| truncate_play_queue_id(json_string(Some(id)).unwrap_or_default()))
            .collect(),
        Some(Value::String(ids)) => ids
            .split(',')
            .take(MAX_PLAY_QUEUE_ITEMS)
            .map(|id| truncate_play_queue_id(id.trim().to_owned()))
            .collect(),
        _ => Vec::new(),
    }
}

fn value_to_i32(value: Option<&Value>) -> Option<i32> {
    value
        .and_then(Value::as_i64)
        .and_then(|value| i32::try_from(value).ok())
}

fn session_capability_strings(capabilities: &Value, name: &str) -> Vec<String> {
    json_string_vec(json_field(capabilities, name))
}

fn session_capability_icon_url(capabilities: &Value) -> Option<String> {
    json_string(json_field(capabilities, "IconUrl"))
}

// Older queues mix string and integer IDs. Both occupy a playlist slot,
// even if an ID no longer resolves to an accessible media item.
fn queue_slots(queue: &Value) -> impl Iterator<Item = &Value> {
    queue["ItemIds"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|id| id.is_string() || id.is_i64() || id.is_u64())
        .take(MAX_PLAY_QUEUE_ITEMS)
}

fn queue_summary(queue: &Value, current: Option<i64>) -> (i32, i32) {
    let count = queue_slots(queue).count() as i32;
    let index = value_to_i32(queue.get("PlaylistIndex")).unwrap_or(0).max(0);
    let length = value_to_i32(queue.get("PlaylistLength"))
        .unwrap_or(0)
        .max(count)
        .max(i32::from(current.is_some()));
    (index, length)
}

fn queue_entries(
    queue: &Value,
    current: Option<i64>,
) -> impl Iterator<Item = (i64, Option<String>)> + '_ {
    let mut ids = queue_slots(queue).peekable();
    // Legacy sessions may only have the current item. A stored but unresolved
    // slot must not cause the current item to appear in its place.
    let legacy = current.filter(|_| ids.peek().is_none());
    let mut slots = playlist_id_slots(queue.get("PlaylistItemIds")).into_iter();
    ids.map(|id| match id.as_str() {
        Some(text) => parse_media_id(text),
        None => parse_media_id(&id.to_string()),
    })
    .chain(legacy.map(|id| parse_media_id(&id.to_string())))
    .filter_map(move |id| {
        let slot = slots.next().filter(|slot| !slot.is_empty());
        Some((id?, slot))
    })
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
    let sessions = session_rows_to_emby_json(state, rows, None, None).await?;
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

/// The login response and session list both describe the persisted session.
/// Callers supply only the item visible to the viewer.
pub(crate) fn session_row_to_emby_json(
    server_id: &str,
    mut row: emby_db::models::SessionRow,
    user_name: &str,
    member_names: &std::collections::HashMap<Uuid, String>,
    internal_device_id: Option<i64>,
    now_playing_item: Option<&BaseItemDto>,
) -> Value {
    // Only the UUID is authoritative. Older documents also contain names,
    // which can outlive a rename or deletion.
    let additional_users = additional_user_ids(&row.capabilities)
        .filter_map(|id| {
            let name = member_names.get(&id)?;
            let user_id = id.simple().to_string();
            Some(json!({"UserId": user_id, "UserName": name, "UserInternalId": stable_numeric_id(&user_id)}))
        })
        .collect::<Vec<_>>();
    // Session access can outlive library access. Never expose source or queue
    // identifiers from the stored playback state of a hidden item.
    if row.now_playing_item_id.is_some() && now_playing_item.is_none() {
        row.now_playing_item_id = None;
        row.now_playing_position_ticks = None;
        if let Some(capabilities) = row.capabilities.as_object_mut() {
            capabilities.remove(SESSION_STATE_KEY);
        }
    }
    let (playlist_index, playlist_length) = queue_summary(
        &row.capabilities[SESSION_STATE_KEY][PLAY_QUEUE_STATE_KEY],
        row.now_playing_item_id,
    );
    let playable_media_types = session_capability_strings(&row.capabilities, "PlayableMediaTypes");
    let supported_commands = session_capability_strings(&row.capabilities, "SupportedCommands");
    let internal_device_id =
        internal_device_id.unwrap_or_else(|| stable_numeric_id(&row.device_id));
    let play_state = session_player_state(&row);
    let supports_remote_control = row
        .capabilities
        .get("SupportsMediaControl")
        .or_else(|| row.capabilities.get("supportsMediaControl"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut session = json!({
        "PlayState": play_state,
        "AdditionalUsers": additional_users,
        "RemoteEndPoint": row.remote_end_point.as_deref().unwrap_or_default(),
        "Protocol": "HTTP/1.1",
        "PlayableMediaTypes": playable_media_types,
        "PlaylistIndex": playlist_index,
        "PlaylistLength": playlist_length,
        "Id": row.id,
        "ServerId": server_id,
        "Client": row.client_name.as_deref().unwrap_or_default(),
        "LastActivityDate": emby_date(row.last_activity_date),
        "DeviceName": row.device_name.as_deref().or(row.client_name.as_deref()).unwrap_or_default(),
        "InternalDeviceId": internal_device_id,
        "DeviceId": row.device_id,
        "ApplicationVersion": row.app_version.as_deref().or(row.client_version.as_deref()).unwrap_or_default(),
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
        match serde_json::to_value(item) {
            Ok(dto) => session["NowPlayingItem"] = dto,
            Err(error) => {
                tracing::warn!(item_id = ?item.id, %error, "Cannot serialize now-playing item");
            }
        }
    }
    session
}

pub(crate) fn redact_session_for_viewer(
    actor: &SessionActor<'_>,
    row: &mut emby_db::models::SessionRow,
) {
    if !actor.can_view_endpoint(row) {
        row.remote_end_point = None;
    }
}

async fn session_rows_to_emby_json(
    state: &Sessions,
    rows: Vec<emby_db::models::SessionRow>,
    viewer: Option<SessionActor<'_>>,
    controllable_by: Option<Uuid>,
) -> AppResult<Vec<Value>> {
    let details = SessionDetails::load(
        &state.db,
        &rows,
        viewer.map(|actor| (&state.authorization, actor.user_id)),
        &state.server_id,
    )
    .await?;
    if controllable_by.is_some_and(|id| !details.user_names.contains_key(&id)) {
        return Ok(Vec::new());
    }
    Ok(rows
        .into_iter()
        .map(|mut row| {
            if let Some(actor) = viewer {
                redact_session_for_viewer(&actor, &mut row);
            }
            let user_name = row
                .user_id
                .and_then(|id| details.user_names.get(&id))
                .map(String::as_str)
                .unwrap_or_default();
            let device_id = details.device_internal_ids.get(&row.device_id).copied();
            let item = row
                .now_playing_item_id
                .and_then(|id| details.now_playing_items.get(&id));
            session_row_to_emby_json(
                &state.server_id,
                row,
                user_name,
                &details.user_names,
                device_id,
                item,
            )
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_slots_preserve_duplicates_and_entry_ids_across_unresolved_items() {
        let queue = json!({
            "ItemIds": [42, null, false, "missing", "42", 1.5, "53"],
            "PlaylistItemIds": ["first", "missing", 7, null],
            "PlaylistIndex": -1,
            "PlaylistLength": 2,
        });
        assert_eq!(queue_summary(&queue, Some(99)), (0, 4));
        assert_eq!(
            queue_entries(&queue, Some(99)).collect::<Vec<_>>(),
            [
                (42, Some("first".into())),
                (42, Some("7".into())),
                (53, None)
            ]
        );
    }

    #[test]
    fn partial_queue_retains_reported_cursor_and_legacy_current_item() {
        let mut queue = json!({
            "PlaylistIndex": 3, "PlaylistLength": 9, "PlaylistItemIds": "entry"
        });
        assert_eq!(queue_summary(&queue, Some(42)), (3, 9));
        assert_eq!(
            queue_entries(&queue, Some(42)).next(),
            Some((42, Some("entry".into())))
        );
        assert_eq!(queue_summary(&Value::Null, Some(42)), (0, 1));
        assert_eq!(queue_summary(&Value::Null, None), (0, 0));
        queue["ItemIds"] = json!(["unknown"]);
        assert_eq!(queue_entries(&queue, Some(42)).next(), None);
    }

    #[test]
    fn oversized_stored_play_queue_is_capped_at_max_items() {
        let oversized_ids: Vec<i64> = vec![42; MAX_PLAY_QUEUE_ITEMS + 500];
        let oversized_playlist_ids: Vec<String> = (0..MAX_PLAY_QUEUE_ITEMS + 500)
            .map(|idx| format!("entry-{idx}"))
            .collect();
        let queue = json!({
            "ItemIds": oversized_ids,
            "PlaylistItemIds": oversized_playlist_ids,
        });
        assert_eq!(queue_slots(&queue).count(), MAX_PLAY_QUEUE_ITEMS);
        assert_eq!(queue_entries(&queue, None).count(), MAX_PLAY_QUEUE_ITEMS);
        assert_eq!(
            playlist_id_slots(queue.get("PlaylistItemIds")).len(),
            MAX_PLAY_QUEUE_ITEMS
        );
    }

    #[test]
    fn redact_session_for_viewer_hides_owner_endpoint_from_additional_users() {
        let owner = Uuid::new_v4();
        let guest = Uuid::new_v4();
        let admin = Uuid::new_v4();
        let base_row = emby_db::models::SessionRow {
            id: "owner-session".into(),
            user_id: Some(owner),
            device_id: "dev-1".into(),
            device_name: Some("TV".into()),
            client_name: Some("Emby".into()),
            client_version: Some("1.0".into()),
            app_version: Some("1.0".into()),
            remote_end_point: Some("10.0.0.42".into()),
            is_active: true,
            last_activity_date: chrono::Utc::now(),
            now_playing_item_id: None,
            now_playing_position_ticks: None,
            capabilities: json!({
                SESSION_STATE_KEY: {
                    super::super::ADDITIONAL_USERS_STATE_KEY: [
                        {"UserId": guest.simple().to_string()}
                    ]
                }
            }),
            created_at: chrono::Utc::now(),
        };

        let guest_actor = SessionActor {
            user_id: guest,
            session_id: "guest-session",
            is_admin: false,
        };
        let mut guest_row = base_row.clone();
        redact_session_for_viewer(&guest_actor, &mut guest_row);
        let guest_json = session_row_to_emby_json(
            "srv",
            guest_row,
            "owner",
            &std::collections::HashMap::new(),
            None,
            None,
        );
        assert_eq!(guest_json["RemoteEndPoint"], "");

        let owner_actor = SessionActor {
            user_id: owner,
            session_id: "owner-other-session",
            is_admin: false,
        };
        let mut owner_row = base_row.clone();
        redact_session_for_viewer(&owner_actor, &mut owner_row);
        assert_eq!(owner_row.remote_end_point.as_deref(), Some("10.0.0.42"));

        let admin_actor = SessionActor {
            user_id: admin,
            session_id: "admin-session",
            is_admin: true,
        };
        let mut admin_row = base_row;
        redact_session_for_viewer(&admin_actor, &mut admin_row);
        assert_eq!(admin_row.remote_end_point.as_deref(), Some("10.0.0.42"));
    }
}
