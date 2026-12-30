//! Build the player/queue change without touching storage on ordinary heartbeats.
use super::*;
use crate::sessions::{
    CURRENT_PLAYLIST_ITEM_ID_KEY, PLAY_QUEUE_STATE_KEY, PLAYER_STATE_KEY, session_state_object_mut,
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

pub(super) fn write_player_state_runtime(
    session_state: &mut Map<String, Value>,
    report: &PlaybackProgressInfo,
) -> AppResult<()> {
    let player_state = session_state
        .entry(PLAYER_STATE_KEY.to_string())
        .or_insert_with(|| json!({}));
    let player_state = player_state
        .as_object_mut()
        .ok_or_else(|| AppError::InternalError("Invalid stored player state".into()))?;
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
    Ok(())
}

pub struct PlayerUpdate<'a> {
    report: &'a PlaybackProgressInfo,
    pub queue: Option<PlayQueueUpdate>,
    playlist_item_id: Option<&'a str>,
    kind: PlaybackReportKind,
}

impl<'a> PlayerUpdate<'a> {
    pub fn from_report(report: &'a PlaybackProgressInfo, kind: PlaybackReportKind) -> Option<Self> {
        if kind == PlaybackReportKind::Stop {
            return Some(Self {
                report,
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
            .filter(|value| !value.is_empty());
        if kind != PlaybackReportKind::Start
            && queue.is_none()
            && playlist_item_id.is_none()
            && !has_player_state_update(report)
        {
            return None;
        }
        Some(Self {
            report,
            queue,
            playlist_item_id,
            kind,
        })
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
        write_player_state_runtime(session_state, self.report)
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
        let Some(current) = self.report.item_id.as_deref().and_then(parse_media_id) else {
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
