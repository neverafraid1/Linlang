use super::*;

async fn persist_reported_track_fingerprint(
    pool: &emby_db::PgPool,
    user_id: uuid::Uuid,
    item_id: i64,
    series_id: Option<i64>,
    track_type: &str,
    fingerprint: &TrackFingerprint,
) {
    let selection = match serde_json::to_value(fingerprint) {
        Ok(value) => value,
        Err(error) => {
            tracing::warn!(
                %user_id,
                item_id,
                track_type,
                %error,
                "Failed to serialize reported track fingerprint"
            );
            return;
        }
    };
    if let Err(error) = emby_db::repo::track_selections::upsert_for_item_and_series(
        pool, user_id, item_id, series_id, track_type, &selection,
    )
    .await
    {
        tracing::warn!(
            %user_id,
            item_id,
            ?series_id,
            track_type,
            %error,
            "Failed to persist reported track selection"
        );
    }
}

pub async fn persist_track_selections(
    pool: &emby_db::PgPool,
    user_id: uuid::Uuid,
    item_id: i64,
    series_id: Option<i64>,
    streams: &[MediaStream],
    media_path: Option<&str>,
    selections: SelectedTracks,
) {
    for (index, kind, label) in [
        (selections.audio_index, MediaStreamType::Audio, "audio"),
        (
            selections.subtitle_index,
            MediaStreamType::Subtitle,
            "subtitle",
        ),
    ] {
        let Some(index) = index else { continue };
        let fingerprint = if kind == MediaStreamType::Subtitle && index < 0 {
            TrackFingerprint::disabled()
        } else if let Some(stream) = streams
            .iter()
            .find(|s| s.index == index && s.stream_type.as_ref() == Some(&kind))
        {
            TrackFingerprint::from_stream(stream, media_path)
        } else {
            continue;
        };
        persist_reported_track_fingerprint(pool, user_id, item_id, series_id, label, &fingerprint)
            .await;
    }
}

pub async fn load_track_selection_context(
    pool: &emby_db::PgPool,
    user_id: uuid::Uuid,
    row: &emby_db::models::MediaItemRow,
    global_track_prefs: &PlaybackTrackPreferences,
) -> emby_db::DbResult<(EffectiveTrackPreferences, RememberedTracks)> {
    let user_config = emby_db::repo::users::get_by_id(pool, user_id)
        .await?
        .map(|user| user.configuration)
        .unwrap_or_else(|| serde_json::json!({}));
    let effective_prefs = EffectiveTrackPreferences::resolve(global_track_prefs, &user_config);
    let remembered = if effective_prefs.remember_audio_selections
        || effective_prefs.remember_subtitle_selections
    {
        let remembered_rows =
            emby_db::repo::track_selections::get_for_playback(pool, user_id, row.id, row.series_id)
                .await?;
        RememberedTracks::from_rows(&remembered_rows)
    } else {
        RememberedTracks::from_rows(&[])
    };
    Ok((effective_prefs, remembered))
}
