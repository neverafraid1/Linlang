use super::*;
struct ItemTrackContext {
    item_id: i64,
    series_id: Option<i64>,
    media_path: Option<String>,
    streams: Vec<emby_dto::media_source::MediaStream>,
}

async fn load_effective_track_preferences(
    state: &PlaybackService,
    user_id: Uuid,
) -> Option<emby_playback::track_selection::EffectiveTrackPreferences> {
    let user = match emby_db::repo::users::get_by_id(&state.db, user_id).await {
        Ok(Some(user)) => user,
        Ok(None) => return None,
        Err(error) => {
            tracing::warn!(%user_id, %error, "Failed to read user track memory preferences");
            return None;
        }
    };
    let global_prefs = match state
        .runtime_config
        .read()
        .await
        .playback_track_preferences
        .clone()
    {
        Ok(prefs) => prefs,
        Err(error) => {
            tracing::warn!(%error,"Skipping track memory update with invalid global preferences");
            return None;
        }
    };
    Some(
        emby_playback::track_selection::EffectiveTrackPreferences::resolve(
            &global_prefs,
            &user.configuration,
        ),
    )
}

fn item_media_streams(
    row: &emby_db::models::MediaItemRow,
) -> Vec<emby_dto::media_source::MediaStream> {
    let stored_streams: Vec<emby_dto::media_source::MediaStream> =
        emby_catalog::item_dto::decode_jsonb_or_default(
            row.id,
            "media_streams",
            &row.media_streams,
        );
    if !stored_streams.is_empty() {
        return emby_catalog::item_dto::normalize_media_streams(stored_streams);
    }
    let stored_sources: Vec<emby_dto::media_source::MediaSourceInfo> =
        emby_catalog::item_dto::decode_jsonb_or_default(
            row.id,
            "media_sources",
            &row.media_sources,
        );
    stored_sources
        .into_iter()
        .find(|source| !source.media_streams.is_empty())
        .map(|source| emby_catalog::item_dto::normalize_media_streams(source.media_streams))
        .unwrap_or_default()
}

async fn load_item_track_context(
    state: &PlaybackService,
    user_id: Uuid,
    runtime: &PlaybackRuntimeSnapshot,
) -> Option<ItemTrackContext> {
    let item = match emby_db::repo::items::get_by_id(&state.db, runtime.resolved_item_id).await {
        Ok(item) => item,
        Err(error) => {
            tracing::warn!(
                %user_id,
                item_id = runtime.resolved_item_id,
                %error,
                "Failed to load media item while remembering track selection"
            );
            return None;
        }
    };
    let series_id = item
        .as_ref()
        .and_then(|row| row.series_id)
        .or(runtime.series_id);
    let media_path = item
        .as_ref()
        .and_then(|row| row.play_path().map(str::to_owned));
    let streams = item.as_ref().map(item_media_streams).unwrap_or_default();
    Some(ItemTrackContext {
        item_id: runtime.item_id,
        series_id,
        media_path,
        streams,
    })
}

async fn compute_default_selected_tracks(
    state: &PlaybackService,
    user_id: Uuid,
    ctx: &ItemTrackContext,
    effective_prefs: &emby_playback::track_selection::EffectiveTrackPreferences,
) -> emby_db::DbResult<emby_playback::track_selection::SelectedTracks> {
    let remembered_rows = emby_db::repo::track_selections::get_for_playback(
        &state.db,
        user_id,
        ctx.item_id,
        ctx.series_id,
    )
    .await?;
    let remembered = emby_playback::track_selection::RememberedTracks::from_rows(&remembered_rows);
    Ok(emby_playback::track_selection::select_default_tracks(
        &ctx.streams,
        ctx.media_path.as_deref(),
        effective_prefs,
        &remembered,
        None,
        None,
    ))
}

async fn persist_reported_tracks(
    state: &PlaybackService,
    user_id: Uuid,
    ctx: &ItemTrackContext,
    audio_index: Option<i32>,
    subtitle_index: Option<i32>,
) {
    emby_playback::track_selection::persist_track_selections(
        &state.db,
        user_id,
        ctx.item_id,
        ctx.series_id,
        &ctx.streams,
        ctx.media_path.as_deref(),
        emby_playback::track_selection::SelectedTracks {
            audio_index,
            subtitle_index,
        },
    )
    .await;
}

pub(super) async fn maybe_remember_track_selections(
    state: &PlaybackService,
    user_id: Uuid,
    runtime: &mut PlaybackRuntimeSnapshot,
    report: &PlaybackProgressInfo,
) {
    let audio_changed = report.audio_stream_index.is_some()
        && report.audio_stream_index != runtime.last_audio_stream_index;
    let subtitle_changed = report.subtitle_stream_index.is_some()
        && report.subtitle_stream_index != runtime.last_subtitle_stream_index;
    if !audio_changed && !subtitle_changed {
        return;
    }
    let audio_initial = runtime.last_audio_stream_index.is_none();
    let subtitle_initial = runtime.last_subtitle_stream_index.is_none();
    if audio_changed {
        runtime.last_audio_stream_index = report.audio_stream_index;
    }
    if subtitle_changed {
        runtime.last_subtitle_stream_index = report.subtitle_stream_index;
    }
    let Some(effective_prefs) = load_effective_track_preferences(state, user_id).await else {
        return;
    };
    let mut audio_index = audio_changed
        .then_some(report.audio_stream_index)
        .flatten()
        .filter(|_| effective_prefs.remember_audio_selections);
    let mut subtitle_index = subtitle_changed
        .then_some(report.subtitle_stream_index)
        .flatten()
        .filter(|_| effective_prefs.remember_subtitle_selections);
    if audio_index.is_none() && subtitle_index.is_none() {
        return;
    }
    let Some(ctx) = load_item_track_context(state, user_id, runtime).await else {
        return;
    };
    let check_audio_initial = audio_index.is_some() && audio_initial;
    let check_subtitle_initial = subtitle_index.is_some() && subtitle_initial;
    if check_audio_initial || check_subtitle_initial {
        let default_selected = match compute_default_selected_tracks(
            state,
            user_id,
            &ctx,
            &effective_prefs,
        )
        .await
        {
            Ok(selected) => selected,
            Err(error) => {
                tracing::warn!(%user_id, %error, "Skipping track memory update after failed selection read");
                return;
            }
        };
        if check_audio_initial && audio_index == default_selected.audio_index {
            audio_index = None;
        }
        if check_subtitle_initial
            && subtitle_index.filter(|&index| index >= 0) == default_selected.subtitle_index
        {
            subtitle_index = None;
        }
    }
    persist_reported_tracks(state, user_id, &ctx, audio_index, subtitle_index).await;
}
