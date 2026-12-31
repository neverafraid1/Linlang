//! Build the player/queue change without touching storage on ordinary heartbeats.
use super::*;
use crate::sessions::{
    CURRENT_PLAYLIST_ITEM_ID_KEY, MAX_PLAY_QUEUE_ID_LEN, MAX_PLAY_QUEUE_ITEMS,
    PLAY_QUEUE_STATE_KEY, PLAYER_STATE_KEY, session_state_object, session_state_object_mut,
};
use serde_json::{Map, Value, json};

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

// Project each supplied field once. Missing fields must leave the last
// observation alone, including a remote-control update between heartbeats.
fn player_fields(report: &PlaybackProgressInfo) -> Vec<(&'static str, Value)> {
    let mut fields = Vec::new();
    if let Some(value) = report.can_seek {
        fields.push(("CanSeek", json!(value)));
    }
    if let Some(value) = effective_is_paused(report) {
        fields.push(("IsPaused", json!(value)));
    }
    if let Some(value) = report.is_muted {
        fields.push(("IsMuted", json!(value)));
    }
    if let Some(value) = report.volume_level {
        fields.push(("VolumeLevel", json!(value)));
    }
    if let Some(value) = report.audio_stream_index {
        fields.push(("AudioStreamIndex", json!(value)));
    }
    if let Some(value) = report.subtitle_stream_index {
        fields.push(("SubtitleStreamIndex", json!(value)));
    }
    if let Some(value) = report.media_source_id.as_deref() {
        fields.push(("MediaSourceId", json!(value)));
    }
    if let Some(value) = report.play_method.as_ref() {
        fields.push(("PlayMethod", json!(value)));
    }
    if let Some(value) = report.repeat_mode.as_ref() {
        fields.push(("RepeatMode", json!(value)));
    }
    if let Some(value) = report.sleep_timer_mode.as_deref() {
        fields.push(("SleepTimerMode", json!(value)));
    }
    if let Some(value) = report.shuffle {
        fields.push(("Shuffle", json!(value)));
    }
    if let Some(value) = report.subtitle_offset {
        fields.push(("SubtitleOffset", json!(value)));
    }
    if let Some(value) = report.playback_rate {
        fields.push(("PlaybackRate", json!(value)));
    }
    fields
}

pub struct PlayerUpdate<'a> {
    item_id: Option<&'a str>,
    player: Vec<(&'static str, Value)>,
    pub queue: Option<PlayQueueUpdate>,
    playlist_item_id: Option<&'a str>,
    kind: PlaybackReportKind,
}

impl<'a> PlayerUpdate<'a> {
    pub fn from_report(report: &'a PlaybackProgressInfo, kind: PlaybackReportKind) -> Option<Self> {
        if kind == PlaybackReportKind::Stop {
            return Some(Self {
                item_id: None,
                player: Vec::new(),
                queue: None,
                playlist_item_id: None,
                kind,
            });
        }
        // Queue IDs are kept as received (clients already send public IDs and
        // `GET /Sessions/PlayQueue` resolves both public IDs and legacy UUIDs at
        // read time), keeping steady-state progress heartbeats completely DB-free.
        let queue = play_queue_from_report(report, kind == PlaybackReportKind::Start);
        let playlist_item_id = report
            .playlist_item_id
            .as_deref()
            .filter(|value| !value.is_empty())
            .map(|value| clamp_str(value, MAX_PLAY_QUEUE_ID_LEN));
        let player = player_fields(report);
        if kind != PlaybackReportKind::Start
            && queue.is_none()
            && playlist_item_id.is_none()
            && player.is_empty()
        {
            return None;
        }
        Some(Self {
            item_id: report.item_id.as_deref(),
            player,
            queue,
            playlist_item_id,
            kind,
        })
    }

    // A progress heartbeat normally repeats a few player fields. Check only
    // those fields before cloning the whole document, including the play queue.
    pub(super) fn repeats_state(&self, caps: &Value) -> bool {
        if self.kind != PlaybackReportKind::Progress || self.queue.is_some() {
            return false;
        }
        let Some(state) = session_state_object(caps) else {
            return false;
        };
        let Some(player) = state.get(PLAYER_STATE_KEY).and_then(Value::as_object) else {
            return false;
        };
        self.playlist_item_id.is_none_or(|id| {
            state
                .get(CURRENT_PLAYLIST_ITEM_ID_KEY)
                .and_then(Value::as_str)
                == Some(id)
        }) && self
            .player
            .iter()
            .all(|(key, value)| player.get(*key) == Some(value))
    }

    pub fn apply(self, caps: &mut Value) -> AppResult<()> {
        let session_state = session_state_object_mut(caps)?;
        if self.kind == PlaybackReportKind::Stop {
            session_state.remove(PLAY_QUEUE_STATE_KEY);
            session_state.remove(PLAYER_STATE_KEY);
            session_state.remove(CURRENT_PLAYLIST_ITEM_ID_KEY);
            return Ok(());
        }
        if self.kind == PlaybackReportKind::Start {
            session_state.remove(CURRENT_PLAYLIST_ITEM_ID_KEY);
            if let Some(player) = session_state
                .get_mut(PLAYER_STATE_KEY)
                .and_then(Value::as_object_mut)
            {
                player.retain(|key, _| {
                    matches!(
                        key.as_str(),
                        "IsMuted" | "VolumeLevel" | "RepeatMode" | "Shuffle" | "SleepTimerMode"
                    )
                });
            }
            // A cursor alone does not establish that the new item belongs
            // to the old playlist. Progress updates still merge in place.
            if let Some(stored) = session_state.get(PLAY_QUEUE_STATE_KEY)
                && !self.continues_queue(stored)
            {
                session_state.remove(PLAY_QUEUE_STATE_KEY);
            }
        }
        if let Some(queue) = self.queue {
            write_play_queue_runtime(session_state, queue)?;
        }
        if let Some(id) = self.playlist_item_id {
            session_state.insert(CURRENT_PLAYLIST_ITEM_ID_KEY.into(), json!(id));
        }
        let player = session_state
            .entry(PLAYER_STATE_KEY)
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .ok_or_else(|| AppError::InternalError("Invalid stored player state".into()))?;
        for (key, value) in self.player {
            player.insert(key.into(), value);
        }
        Ok(())
    }

    fn continues_queue(&self, stored: &Value) -> bool {
        let Some(update) = self.queue.as_ref().filter(|q| q.item_ids.is_empty()) else {
            return false;
        };
        let Some(items) = stored["ItemIds"].as_array() else {
            return false;
        };
        if update
            .playlist_length
            .is_some_and(|len| (len.max(0) as usize) < items.len())
        {
            return false;
        }
        let index = update
            .playlist_index
            .map(i64::from)
            .or_else(|| stored["PlaylistIndex"].as_i64())
            .unwrap_or(0)
            .max(0) as usize;
        let Some(current) = self.item_id.and_then(parse_media_id) else {
            return false;
        };
        items
            .get(index)
            .and_then(queue_item_id_to_string)
            .as_deref()
            .and_then(parse_media_id)
            == Some(current)
    }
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
pub struct PlayQueueUpdate {
    pub item_ids: Vec<String>,
    pub playlist_item_ids: Vec<String>,
    pub playlist_index: Option<i32>,
    pub playlist_length: Option<i32>,
}

fn clamp_str(value: &str, max_bytes: usize) -> &str {
    if value.len() <= max_bytes {
        return value;
    }
    let mut end = max_bytes;
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

fn clamp_queue_token(value: String) -> String {
    if value.len() <= MAX_PLAY_QUEUE_ID_LEN {
        return value;
    }
    clamp_str(&value, MAX_PLAY_QUEUE_ID_LEN).to_owned()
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
    for (index, entry) in report
        .now_playing_queue
        .iter()
        .enumerate()
        .take(MAX_PLAY_QUEUE_ITEMS)
    {
        let Some(item_id) = queue_item_id_to_string(&entry.id) else {
            continue;
        };
        item_ids.push(clamp_queue_token(item_id));
        let playlist_id = entry
            .playlist_item_id
            .as_ref()
            .filter(|id| !id.trim().is_empty())
            .or_else(|| positional.and_then(|ids| ids.get(index)));
        playlist_item_ids.push(clamp_queue_token(playlist_id.cloned().unwrap_or_default()));
    }
    if report.now_playing_queue.is_empty() {
        playlist_item_ids = report
            .playlist_item_ids
            .iter()
            .take(MAX_PLAY_QUEUE_ITEMS)
            .cloned()
            .map(clamp_queue_token)
            .collect();
    }
    if item_ids.is_empty()
        && include_current_item
        && report.playlist_index.is_none()
        && report.playlist_length.is_none()
        && let Some(item_id) = report.item_id.as_deref().filter(|value| !value.is_empty())
    {
        item_ids.push(clamp_str(item_id, MAX_PLAY_QUEUE_ID_LEN).to_owned());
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

pub(super) fn write_play_queue_runtime(
    session_state: &mut Map<String, Value>,
    update: PlayQueueUpdate,
) -> AppResult<()> {
    let queue = session_state
        .entry(PLAY_QUEUE_STATE_KEY.to_string())
        .or_insert_with(|| json!({}));
    let queue = queue
        .as_object_mut()
        .ok_or_else(|| AppError::InternalError("Invalid stored play queue".into()))?;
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
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use emby_dto::session::QueueItem;

    #[test]
    fn play_queue_from_report_caps_items_and_clamps_long_ids() {
        let oversized_id = "é".repeat(MAX_PLAY_QUEUE_ID_LEN);
        let report = PlaybackProgressInfo {
            now_playing_queue: (0..MAX_PLAY_QUEUE_ITEMS + 250)
                .map(|idx| QueueItem {
                    id: if idx == 0 {
                        json!(oversized_id.clone())
                    } else {
                        json!(42)
                    },
                    playlist_item_id: Some(format!("p-{idx}")),
                })
                .collect(),
            ..Default::default()
        };
        let queue = play_queue_from_report(&report, true).unwrap();
        assert_eq!(queue.item_ids.len(), MAX_PLAY_QUEUE_ITEMS);
        assert_eq!(queue.playlist_item_ids.len(), MAX_PLAY_QUEUE_ITEMS);
        assert!(queue.item_ids[0].len() <= MAX_PLAY_QUEUE_ID_LEN);
        assert!(queue.item_ids[0].is_char_boundary(queue.item_ids[0].len()));
    }
}
