//! Stage only changes reported by the client. No database access on an
//! unchanged heartbeat. Publish the observed indices with the committed report.
use super::*;
use emby_playback::track_selection::{
    EffectiveTrackPreferences, RememberedTracks, SelectedTracks, select_default_tracks,
};

pub(super) async fn prepare(
    state: &PlaybackService,
    runtime: &mut PlaybackRuntimeSnapshot,
    report: &PlaybackProgressInfo,
    resolved: Option<MediaItemRow>,
) -> AppResult<Option<TrackSelectionWrite>> {
    let Some(user_id) = runtime.playback_user() else {
        return Ok(None);
    };
    let mut selection = SelectedTracks {
        audio_index: report
            .audio_stream_index
            .filter(|&index| Some(index) != runtime.last_audio_stream_index),
        subtitle_index: report
            .subtitle_stream_index
            .filter(|&index| Some(index) != runtime.last_subtitle_stream_index),
    };
    if selection.audio_index.is_none() && selection.subtitle_index.is_none() {
        return Ok(None);
    }
    let first_audio = runtime.last_audio_stream_index.is_none();
    let first_subtitle = runtime.last_subtitle_stream_index.is_none();
    runtime.last_audio_stream_index = report
        .audio_stream_index
        .or(runtime.last_audio_stream_index);
    runtime.last_subtitle_stream_index = report
        .subtitle_stream_index
        .or(runtime.last_subtitle_stream_index);

    let global = state
        .runtime_config
        .read()
        .await
        .playback_track_preferences
        .clone()?;
    let prefs = EffectiveTrackPreferences::load(&state.db, user_id, &global).await?;
    if !prefs.remember_audio_selections {
        selection.audio_index = None;
    }
    if !prefs.remember_subtitle_selections {
        selection.subtitle_index = None;
    }
    if selection.audio_index.is_none() && selection.subtitle_index.is_none() {
        return Ok(None);
    }

    let version_id = runtime.resolved_item_id;
    // A cached instance may have reauthorized the logical item, while
    // the player still uses the streams of a different physical version.
    let item = match resolved.filter(|row| row.id == version_id) {
        Some(item) => item,
        None => {
            require_item_with_permissions(state.catalog_access(), user_id, version_id)
                .await?
                .0
        }
    };
    let sources = emby_catalog::item_dto::playback_media_sources_for_row(&item);
    let source = match runtime.media_source_id.as_deref() {
        Some(id) if parse_media_id(id) != Some(version_id) => sources
            .iter()
            .find(|source| source.id.as_deref() == Some(id)),
        _ => sources.first(),
    };
    let Some(source) = source else {
        return Ok(None);
    };
    let streams = &source.media_streams;
    let path = item
        .path
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .or(source.path.as_deref());
    // A player's first report usually echoes the defaults from PlaybackInfo.
    // Only a later explicit switch, or a different first choice, is a preference.
    if first_audio && selection.audio_index.is_some()
        || first_subtitle && selection.subtitle_index.is_some()
    {
        let mut by_version =
            RememberedTracks::load(&state.db, user_id, &[version_id], item.series_id, &prefs)
                .await?;
        let remembered = by_version.remove(&version_id).unwrap_or_default();
        let default = select_default_tracks(streams, path, &prefs, &remembered, None, None);
        if first_audio && selection.audio_index == default.audio_index {
            selection.audio_index = None;
        }
        if first_subtitle
            && selection.subtitle_index.filter(|&index| index >= 0) == default.subtitle_index
        {
            selection.subtitle_index = None;
        }
    }
    Ok(selection.to_write(user_id, version_id, item.series_id, streams, path))
}
