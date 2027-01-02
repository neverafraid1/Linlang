//! Session and play queue projection for HTTP, WebSocket and remote control.
use super::{
    CURRENT_PLAYLIST_ITEM_ID_KEY, MAX_PLAY_QUEUE_ID_LEN, MAX_PLAY_QUEUE_ITEMS,
    PLAY_QUEUE_STATE_KEY, SESSION_STATE_KEY, SessionAction, SessionActor, SessionDetails,
    SessionUpdates, additional_user_ids, additional_users_contains, default_session_player_state,
    session_player_state, session_state_object, stable_numeric_id,
};
use crate::{
    AppError, AppResult,
    runtime::{JobRuntime, SessionRegistry, WsMessage},
};
use chrono::{DateTime, Utc};
use emby_catalog::resource_ids::parse_media_id;
use emby_dto::{base_item::BaseItemDto, query::QueryResult};
use std::{sync::Arc, time::Instant};

pub const MAX_WS_SESSIONS_SNAPSHOT_BYTES: usize = 512 * 1024;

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
    pub fn notify_socket_change(&self) {
        self.session_updates.invalidate();
    }

    pub fn cached_capabilities_snapshot(&self, session_id: &str) -> Option<Arc<Value>> {
        self.session_updates.cached_session_capabilities(session_id)
    }

    pub fn clear_playback_activity_throttle(&self, session_id: &str) {
        self.session_updates
            .playback_activity_persisted
            .remove(session_id);
    }

    pub async fn clear_idle_playback_activity(&self, session_id: &str) -> AppResult<()> {
        if session_id.is_empty() {
            return Ok(());
        }
        let updates = self.session_updates.clone();
        let db = self.db.clone();
        let id = session_id.to_owned();
        self.jobs
            .run_owned(async move {
                let _guard = updates.session_runtime_lock(&id).lock_owned().await;
                if emby_db::repo::sessions::clear_idle_playback_activity(&db, &id).await? {
                    updates.evict_session_capabilities(&id);
                }
                Ok(())
            })
            .await
    }

    pub async fn record_playback_activity(
        &self,
        session_id: &str,
        occurred_at: DateTime<Utc>,
        force: bool,
    ) -> AppResult<()> {
        let updates = &self.session_updates;
        if session_id.is_empty() || !updates.playback_touch_due(session_id, force, Instant::now()) {
            return Ok(());
        }
        let guard = updates.session_runtime_lock(session_id).lock_owned().await;
        if !updates.playback_touch_due(session_id, force, Instant::now()) {
            return Ok(());
        }
        let db = self.db.clone();
        let updates = Arc::clone(updates);
        let id = session_id.to_owned();
        self.jobs
            .run_owned(async move {
                let _guard = guard;
                let updated =
                    emby_db::repo::sessions::touch_playback_activity(&db, &id, occurred_at).await?;
                updates.sync_playback_activity(&id, occurred_at.timestamp_millis(), updated);
                updates.mark_playback_touch(&id, Instant::now());
                Ok(())
            })
            .await
    }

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
        let policy = if !actor.is_admin
            && rows
                .iter()
                .any(|row| device.is_none_or(|d| row.device_id == d) && !actor.can_access(row))
        {
            emby_db::repo::users::get_policy(&self.db, actor.user_id).await?
        } else {
            None
        };
        filter_visible_rows(&mut rows, actor, policy.as_ref(), device);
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
        let target_policy = match controllable_by {
            Some(target) => {
                let Some(policy) = emby_db::repo::users::get_policy(&self.db, target).await? else {
                    return Ok(Vec::new());
                };
                Some((target, policy))
            }
            None => None,
        };
        let mut rows = self.visible(actor, id, device).await?;
        if let Some((target, policy)) = target_policy.as_ref() {
            retain_sessions_controllable_by(&mut rows, *target, policy);
        }

        session_rows_to_emby_json(self, &rows, Some(actor)).await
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
    use emby_core::concurrency::wait_for_shutdown;
    use tokio::time::{Duration, MissedTickBehavior, interval};

    let updates = &state.session_updates;
    let mut refresh = interval(Duration::from_secs(30));
    let mut limit = interval(Duration::from_millis(500));
    refresh.set_missed_tick_behavior(MissedTickBehavior::Skip);
    limit.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut job_shutdown = state.jobs.subscribe_job_shutdown();
    let mut maintenance_stop = state.jobs.maintenance.subscribe_transfer_shutdown();

    loop {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut job_shutdown) => {
                updates.retire_on_shutdown();
                return;
            }
            _ = wait_for_shutdown(&mut maintenance_stop) => {
                updates.retire_on_shutdown();
                return;
            }
            _ = updates.messages.closed() => {
                if updates.retire_if_idle() {
                    return;
                }
                continue;
            }
            _ = changes.changed() => {}
            _ = refresh.tick() => {}
        }
        // Coalesce a burst into one tick while immediately exiting on unsubscribe or shutdown.
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut job_shutdown) => {
                updates.retire_on_shutdown();
                return;
            }
            _ = wait_for_shutdown(&mut maintenance_stop) => {
                updates.retire_on_shutdown();
                return;
            }
            _ = updates.messages.closed() => {
                if updates.retire_if_idle() {
                    return;
                }
                continue;
            }
            _ = limit.tick() => {}
        }
        changes.borrow_and_update();
        if *job_shutdown.borrow()
            || *maintenance_stop.borrow()
            || state.ws_admin_broadcast_tx.receiver_count() == 0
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
    let sessions = session_rows_to_emby_json(state, &rows, None).await?;
    if messages.receiver_count() == 0 {
        return Ok(());
    }
    let json = build_sessions_snapshot_message(sessions, MAX_WS_SESSIONS_SNAPSHOT_BYTES)?;
    let _ = messages.send(json);
    Ok(())
}

fn snapshot_error(error: serde_json::Error) -> AppError {
    AppError::InternalError(format!("Cannot serialize sessions: {error}"))
}

fn snapshot_entry(mut session: Value, available: usize) -> AppResult<Option<String>> {
    let entry = serde_json::to_string(&session).map_err(snapshot_error)?;
    if entry.len() <= available {
        return Ok(Some(entry));
    }
    let Some(item) = session
        .get_mut("NowPlayingItem")
        .and_then(Value::as_object_mut)
    else {
        return Ok(None);
    };
    // Keep enough for the dashboard to identify the title and show progress.
    item.retain(|key, _| {
        matches!(
            key.as_str(),
            "Id" | "Name"
                | "Type"
                | "MediaType"
                | "RunTimeTicks"
                | "SeriesId"
                | "SeriesName"
                | "IndexNumber"
                | "ParentIndexNumber"
                | "ProductionYear"
                | "ImageTags"
        )
    });
    let compact = serde_json::to_string(&session).map_err(snapshot_error)?;
    Ok((compact.len() <= available).then_some(compact))
}

pub(crate) fn build_sessions_snapshot_message(
    sessions: Vec<Value>,
    max_bytes: usize,
) -> AppResult<String> {
    let message = WsMessage {
        message_type: "Sessions".into(),
        data: Value::Array(sessions),
        message_id: Uuid::new_v4().simple().to_string(),
    };
    let json = serde_json::to_string(&message).map_err(snapshot_error)?;
    if json.len() <= max_bytes {
        return Ok(json);
    }
    drop(json);

    let Value::Array(mut sessions) = message.data else {
        return Err(AppError::InternalError("Expected a session list".into()));
    };
    let total_sessions = sessions.len();
    // Stable partition preserves descending activity within each group.
    sessions.sort_by_key(|session| session.get("NowPlayingItem").is_none());
    let mut buf = String::with_capacity(max_bytes);
    buf.push_str(r#"{"MessageType":"Sessions","Data":["#);
    let suffix = format!(r#"],"MessageId":"{}"}}"#, message.message_id);
    if buf.len() + suffix.len() > max_bytes {
        return Err(AppError::InternalError(
            "Session frame budget cannot fit the envelope".into(),
        ));
    }
    let mut included_sessions = 0;
    for session in sessions {
        let comma = usize::from(included_sessions != 0);
        let remaining = max_bytes.saturating_sub(buf.len() + comma + suffix.len());
        if remaining == 0 {
            break;
        }
        if let Some(entry) = snapshot_entry(session, remaining)? {
            if comma != 0 {
                buf.push(',');
            }
            buf.push_str(&entry);
            included_sessions += 1;
        }
    }
    buf.push_str(&suffix);
    tracing::warn!(
        total_sessions,
        included_sessions,
        budget_bytes = max_bytes,
        payload_bytes = buf.len(),
        "Truncated oversized WebSocket Sessions snapshot to stay within frame budget"
    );
    Ok(buf)
}

/// The login response and session list both describe the persisted session.
/// Callers supply only the item visible to the viewer.
pub(crate) fn session_row_to_emby_json(
    server_id: &str,
    row: &emby_db::models::SessionRow,
    user_name: &str,
    member_names: &std::collections::HashMap<Uuid, String>,
    internal_device_id: Option<i64>,
    now_playing_item: Option<&BaseItemDto>,
    has_active_ws: bool,
) -> Value {
    session_row_to_emby_json_for_viewer(
        server_id,
        row,
        user_name,
        member_names,
        internal_device_id,
        now_playing_item,
        has_active_ws,
        true,
    )
}

#[allow(clippy::too_many_arguments)]
fn session_row_to_emby_json_for_viewer(
    server_id: &str,
    row: &emby_db::models::SessionRow,
    user_name: &str,
    member_names: &std::collections::HashMap<Uuid, String>,
    internal_device_id: Option<i64>,
    now_playing_item: Option<&BaseItemDto>,
    has_active_ws: bool,
    include_endpoint: bool,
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
    // identifiers from the stored playback state of a hidden item, while
    // keeping `row` borrowed without cloning `row.capabilities`.
    let hide_playback_state = row.now_playing_item_id.is_some() && now_playing_item.is_none();
    let (playlist_index, playlist_length) = if hide_playback_state {
        (0, 0)
    } else {
        queue_summary(
            &row.capabilities[SESSION_STATE_KEY][PLAY_QUEUE_STATE_KEY],
            row.now_playing_item_id,
        )
    };
    let playable_media_types = session_capability_strings(&row.capabilities, "PlayableMediaTypes");
    let supported_commands = session_capability_strings(&row.capabilities, "SupportedCommands");
    let internal_device_id =
        internal_device_id.unwrap_or_else(|| stable_numeric_id(&row.device_id));
    let play_state = if hide_playback_state {
        default_session_player_state()
    } else {
        session_player_state(row)
    };
    let supports_remote_control = row
        .capabilities
        .get("SupportsMediaControl")
        .or_else(|| row.capabilities.get("supportsMediaControl"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let remote_end_point = if include_endpoint {
        row.remote_end_point.as_deref().unwrap_or_default()
    } else {
        ""
    };
    let mut session = json!({
        "PlayState": play_state,
        "AdditionalUsers": additional_users,
        "RemoteEndPoint": remote_end_point,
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
        "HasActiveWebSocket": has_active_ws,
    });
    if let Some(icon_url) = session_capability_icon_url(&row.capabilities) {
        session["AppIconUrl"] = json!(icon_url);
    }
    if let Some(user_id) = row.user_id {
        session["UserId"] = json!(user_id.simple().to_string());
        session["UserName"] = json!(user_name);
    }
    if !hide_playback_state
        && let Some(playlist_item_id) = session_state_object(&row.capabilities)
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

fn filter_visible_rows(
    rows: &mut Vec<emby_db::models::SessionRow>,
    actor: SessionActor<'_>,
    policy: Option<&Value>,
    device: Option<&str>,
) {
    rows.retain(|row| {
        device.is_none_or(|d| row.device_id == d)
            && (actor.can_access(row) || actor.can_remote_control(row, policy))
    });
}

fn retain_sessions_controllable_by(
    rows: &mut Vec<emby_db::models::SessionRow>,
    target: Uuid,
    policy: &Value,
) {
    if super::control::policy_grants_global_remote_control(policy) {
        return;
    }
    rows.retain(|row| {
        row.user_id == Some(target) || additional_users_contains(&row.capabilities, target)
    });
}

#[cfg(test)]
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
    rows: &[emby_db::models::SessionRow],
    viewer: Option<SessionActor<'_>>,
) -> AppResult<Vec<Value>> {
    let details = SessionDetails::load(
        &state.db,
        rows,
        viewer.map(|actor| (&state.authorization, actor.user_id)),
        &state.server_id,
    )
    .await?;
    let live_ws_ids = state.session_cache.live_ws_session_ids();
    Ok(rows
        .iter()
        .map(|row| {
            let include_endpoint = viewer.is_none_or(|actor| actor.can_view_endpoint(row));
            let user_name = row
                .user_id
                .and_then(|id| details.user_names.get(&id))
                .map(String::as_str)
                .unwrap_or_default();
            let device_id = details.device_internal_ids.get(&row.device_id).copied();
            let item = row
                .now_playing_item_id
                .and_then(|id| details.now_playing_items.get(&id));
            let has_active_ws = live_ws_ids.contains(row.id.as_str());
            session_row_to_emby_json_for_viewer(
                &state.server_id,
                row,
                user_name,
                &details.user_names,
                device_id,
                item,
                has_active_ws,
                include_endpoint,
            )
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_snapshot_preserves_order_and_envelope() -> anyhow::Result<()> {
        let sessions = vec![
            json!({"Id":"idle"}),
            json!({"Id":"playing","NowPlayingItem":{"Name":"film"}}),
        ];
        let text =
            build_sessions_snapshot_message(sessions.clone(), MAX_WS_SESSIONS_SNAPSHOT_BYTES)?;
        let parsed: Value = serde_json::from_str(&text)?;
        assert_eq!(parsed["MessageType"], "Sessions");
        assert_eq!(parsed["Data"], Value::Array(sessions));
        assert!(
            parsed["MessageId"]
                .as_str()
                .is_some_and(|id| Uuid::parse_str(id).is_ok())
        );
        Ok(())
    }

    #[test]
    fn snapshot_over_256_kib_fits_without_truncation() -> anyhow::Result<()> {
        let sessions = (0..250)
            .map(|id| json!({"Id":id,"DeviceName":"x".repeat(1200)}))
            .collect::<Vec<_>>();
        let text =
            build_sessions_snapshot_message(sessions.clone(), MAX_WS_SESSIONS_SNAPSHOT_BYTES)?;
        assert!(text.len() > 256 * 1024 && text.len() <= MAX_WS_SESSIONS_SNAPSHOT_BYTES);
        let parsed: Value = serde_json::from_str(&text)?;
        assert_eq!(parsed["Data"], Value::Array(sessions));
        Ok(())
    }

    #[test]
    fn bounded_snapshot_prioritizes_playing_sessions_and_compacts_bulky_items() -> anyhow::Result<()>
    {
        let sessions = vec![
            json!({"Id":"idle","DeviceName":"x".repeat(150)}),
            json!({"Id":"active","NowPlayingItem":{"Id":"1","Name":"剧集","Overview":"大".repeat(500),"People":[1],"MediaSources":[2]}}),
            json!({"Id":"older","NowPlayingItem":{"Id":"2"}}),
            json!({"Id":"small"}),
        ];
        let text = build_sessions_snapshot_message(sessions, 256)?;
        assert!(text.len() <= 256);
        let parsed: Value = serde_json::from_str(&text)?;
        assert_eq!(parsed["MessageType"], "Sessions");
        assert_eq!(
            parsed["Data"],
            json!([
                {"Id":"active","NowPlayingItem":{"Id":"1","Name":"剧集"}},
                {"Id":"older","NowPlayingItem":{"Id":"2"}},
                {"Id":"small"}
            ])
        );
        assert!(
            parsed["MessageId"]
                .as_str()
                .is_some_and(|id| Uuid::parse_str(id).is_ok())
        );
        assert!(build_sessions_snapshot_message(Vec::new(), 1).is_err());
        Ok(())
    }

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
                "SupportsMediaControl": true,
                SESSION_STATE_KEY: {
                    "PlaybackActivityAtMs": 123,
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
            &guest_row,
            "owner",
            &std::collections::HashMap::new(),
            None,
            None,
            false,
        );
        assert_eq!(guest_json["SupportsRemoteControl"], true);
        assert_eq!(guest_json["HasActiveWebSocket"], false);
        assert!(!guest_json.to_string().contains("PlaybackActivityAtMs"));
        assert_eq!(guest_json["RemoteEndPoint"], "");
        assert_eq!(
            session_row_to_emby_json_for_viewer(
                "srv",
                &base_row,
                "owner",
                &std::collections::HashMap::new(),
                None,
                None,
                false,
                guest_actor.can_view_endpoint(&base_row),
            )["RemoteEndPoint"],
            ""
        );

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

    #[test]
    fn visibility_and_controllable_by_honor_remote_control_and_admin_policies() {
        let owner = Uuid::new_v4();
        let other = Uuid::new_v4();
        let delegate = Uuid::new_v4();
        let admin = Uuid::new_v4();
        let guest = Uuid::new_v4();
        let make_row = |id: &str, user_id: Uuid, device_id: &str, additional: Option<Uuid>| {
            let caps = match additional {
                Some(member) => json!({
                    "SupportsMediaControl": true,
                    SESSION_STATE_KEY: {
                        super::super::ADDITIONAL_USERS_STATE_KEY: [
                            {"UserId": member.simple().to_string()}
                        ]
                    }
                }),
                None => json!({"SupportsMediaControl": true}),
            };
            emby_db::models::SessionRow {
                id: id.into(),
                user_id: Some(user_id),
                device_id: device_id.into(),
                device_name: Some("TV".into()),
                client_name: Some("Emby".into()),
                client_version: Some("1.0".into()),
                app_version: Some("1.0".into()),
                remote_end_point: Some("10.0.0.99".into()),
                is_active: true,
                last_activity_date: chrono::Utc::now(),
                now_playing_item_id: None,
                now_playing_position_ticks: None,
                capabilities: caps,
                created_at: chrono::Utc::now(),
            }
        };

        let all_rows = vec![
            make_row("owner-sess", owner, "dev-owner", Some(guest)),
            make_row("other-sess", other, "dev-other", None),
        ];

        // Non-admin with EnableRemoteControlOfOtherUsers=true sees other users' sessions,
        // still honors DeviceId filter, and has RemoteEndPoint redacted for non-owned rows.
        let delegate_actor = SessionActor {
            user_id: delegate,
            session_id: "delegate-sess",
            is_admin: false,
        };
        let remote_policy = json!({"EnableRemoteControlOfOtherUsers": true});
        let mut visible = all_rows.clone();
        filter_visible_rows(&mut visible, delegate_actor, Some(&remote_policy), None);
        assert_eq!(visible.len(), 2);
        for row in &mut visible {
            redact_session_for_viewer(&delegate_actor, row);
            assert!(row.remote_end_point.is_none());
        }

        let mut filtered_device = all_rows.clone();
        filter_visible_rows(
            &mut filtered_device,
            delegate_actor,
            Some(&remote_policy),
            Some("dev-other"),
        );
        assert_eq!(filtered_device.len(), 1);
        assert_eq!(filtered_device[0].id, "other-sess");

        // Regular non-admin without EnableRemoteControlOfOtherUsers sees neither row.
        let mut hidden = all_rows.clone();
        filter_visible_rows(&mut hidden, delegate_actor, Some(&json!({})), None);
        assert!(hidden.is_empty());

        // ControllableByUserId for an admin or remote-control delegate who currently owns
        // NO active session retains all visible sessions.
        let mut admin_controlled = all_rows.clone();
        retain_sessions_controllable_by(
            &mut admin_controlled,
            admin,
            &json!({"IsAdministrator": true}),
        );
        assert_eq!(admin_controlled.len(), 2);

        let mut delegate_controlled = all_rows.clone();
        retain_sessions_controllable_by(&mut delegate_controlled, delegate, &remote_policy);
        assert_eq!(delegate_controlled.len(), 2);

        // Disabled admin / disabled delegate does NOT receive global remote control.
        let mut disabled_admin = all_rows.clone();
        retain_sessions_controllable_by(
            &mut disabled_admin,
            admin,
            &json!({"IsAdministrator": true, "IsDisabled": true}),
        );
        assert!(disabled_admin.is_empty());

        // Regular user target keeps only owned sessions and AdditionalUsers sessions.
        let mut guest_controlled = all_rows;
        retain_sessions_controllable_by(&mut guest_controlled, guest, &json!({}));
        assert_eq!(guest_controlled.len(), 1);
        assert_eq!(guest_controlled[0].id, "owner-sess");
    }

    #[tokio::test(start_paused = true)]
    async fn publish_sessions_exits_immediately_during_500ms_throttle_on_unsubscribe_or_maintenance()
     {
        // 1. Unsubscribe during the 500ms throttle sleep exits in 0ms virtual time.
        let app_a = crate::runtime::tests::test_state();
        app_a.db.close().await;
        let updates_a = Arc::new(SessionUpdates::default());
        let sessions_a = app_a.sessions(Arc::clone(&updates_a));
        let (rx, worker) = updates_a.subscribe();
        let changes = worker.expect("first subscriber starts publisher");
        let mut publisher_a = std::pin::pin!(publish_sessions(sessions_a, changes));

        // Initial poll consumes the immediate tick and arms the 500ms throttle window.
        assert!(futures_util::poll!(&mut publisher_a).is_pending());
        updates_a.invalidate();
        assert!(futures_util::poll!(&mut publisher_a).is_pending());

        let t0 = tokio::time::Instant::now();
        drop(rx);
        publisher_a.await;
        assert_eq!(tokio::time::Instant::now(), t0);

        // 2. Maintenance stop during the 500ms throttle sleep exits in 0ms even with an active receiver.
        let app_b = crate::runtime::tests::test_state();
        app_b.db.close().await;
        let updates_b = Arc::new(SessionUpdates::default());
        let sessions_b = app_b.sessions(Arc::clone(&updates_b));
        let (_rx_b, worker_b) = updates_b.subscribe();
        let changes_b = worker_b.expect("first subscriber starts publisher");
        let mut publisher_b = std::pin::pin!(publish_sessions(sessions_b, changes_b));

        assert!(futures_util::poll!(&mut publisher_b).is_pending());
        updates_b.invalidate();
        assert!(futures_util::poll!(&mut publisher_b).is_pending());

        let t1 = tokio::time::Instant::now();
        app_b.jobs.maintenance.stop_workers();
        publisher_b.await;
        assert_eq!(tokio::time::Instant::now(), t1);
    }
}
