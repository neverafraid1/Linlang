use super::*;
use emby_app::streaming::ReusedPlaylist;
pub(super) fn infer_stream_container(
    stream_file_name: &str,
    query_container: Option<&str>,
) -> String {
    query_container
        .filter(|v| !v.trim().is_empty())
        .or_else(|| {
            std::path::Path::new(stream_file_name)
                .extension()
                .and_then(|v| v.to_str())
        })
        .unwrap_or("mp4")
        .trim_start_matches('.')
        .to_ascii_lowercase()
}

pub(super) fn normalize_requested_video_codec(raw: Option<&str>, default: &str) -> String {
    normalize_requested_codec(raw, default, &["copy", "h264", "hevc", "av1", "vp9", "vp8"])
}

pub(super) fn normalize_requested_audio_codec(raw: Option<&str>, default: &str) -> String {
    normalize_requested_codec(
        raw,
        default,
        &[
            "copy",
            "aac",
            "mp3",
            "libopus",
            "ac3",
            "eac3",
            "flac",
            "libvorbis",
        ],
    )
}

fn normalize_requested_codec(raw: Option<&str>, default: &str, supported: &[&str]) -> String {
    let Some(raw) = raw else {
        return default.to_string();
    };
    let mut first_valid: Option<String> = None;
    for candidate in raw.split(',') {
        let normalized = match candidate.trim().to_ascii_lowercase().as_str() {
            "" => continue,
            "avc" | "x264" => "h264".to_string(),
            "h265" | "x265" => "hevc".to_string(),
            "libmp3lame" => "mp3".to_string(),
            "opus" => "libopus".to_string(),
            "vorbis" => "libvorbis".to_string(),
            other => other.to_string(),
        };
        if supported.iter().any(|s| *s == normalized) {
            return normalized;
        }
        if first_valid.is_none() {
            first_valid = Some(normalized);
        }
    }
    first_valid.unwrap_or_else(|| default.to_string())
}

pub(super) async fn try_prepare_reusable_hls(
    state: &StreamState,
    auth: &AuthenticatedUser,
    q: &StreamQuery,
    parsed_id: i64,
    media_source_id: &Option<String>,
    user_id_str: &str,
    head: bool,
) -> Result<Option<ReusedPlaylist>, Box<Response>> {
    let candidate = hls_playback(q, auth, parsed_id);
    if !state.execution.has_hls_session(&candidate.session_id) {
        return Ok(None);
    }
    let request_meta = emby_core::hls::HlsRequestMetadata {
        requested_item_id: parsed_id.to_string(),
        media_source_id: media_source_id.clone(),
        access_epoch: state
            .catalog_access()
            .authorization
            .visible_library_ids_epoch(),
        catalog_epoch: state.media_cache.media_read_cache_epoch(),
    };
    let permissions = MediaPermissions::load(state.catalog_access(), auth.user_id)
        .await
        .map_err(|err| {
            Box::new(crate::ApiError::from(emby_app::AppError::from(err)).into_response())
        })?;
    if let Some(response) = media_playback_denial(state.catalog_access(), auth, &permissions).await
    {
        return Err(Box::new(response));
    }
    if let Some(response) = transcode_policy_denial(
        &permissions,
        state.catalog_access(),
        auth,
        &candidate.video_codec,
        &candidate.audio_codec,
    )
    .await
    {
        return Err(Box::new(response));
    }
    let reused = state
        .reuse_hls(
            q,
            candidate.video_codec,
            candidate.audio_codec,
            candidate.session_id,
            candidate.device_id,
            user_id_str,
            request_meta,
            head,
        )
        .await
        .map_err(|e| Box::new(ApiError::from(e).into_response()))?;
    if matches!(
        reused,
        Some(ReusedPlaylist::Body(
            emby_core::hls::PlaylistOutcome::Ready(_)
        ))
    ) && let Some(mut permit) = state
        .delivery
        .reserve_stream(auth, &permissions, parsed_id, q.play_session_id.as_deref())
        .map_err(|e| Box::new(ApiError::from(e).into_response()))?
        && !permit.deliver()
    {
        return Err(Box::new(StatusCode::GONE.into_response()));
    }
    Ok(reused)
}
