use super::*;
use emby_app::streaming::StreamExecution;
pub(super) use emby_app::streaming::StreamTarget;
use emby_media::transcode::HlsSessionHandle;
use std::sync::Arc;

pub(super) struct StreamState {
    access: emby_catalog::access::CatalogAccess,
    pub(super) media_cache: emby_catalog::MediaReadCache,
    pub(super) delivery: crate::delivery::DeliveryState,
    pub(super) strm_relay: emby_media::strm::StrmRelayHandler,
    pub(super) execution: StreamExecution,
    software_encoder_settings: Arc<crate::encoder::EncoderCache>,
}
impl axum::extract::FromRef<ApiState> for StreamState {
    fn from_ref(state: &ApiState) -> Self {
        Self {
            access: emby_catalog::access::CatalogAccess::new(
                state.db.clone(),
                state.authorization.clone(),
            ),
            media_cache: state.media_cache.clone(),
            delivery: state.into(),
            strm_relay: state.strm_relay.clone(),
            execution: StreamExecution::new(
                state.transcode_manager.clone(),
                state.runtime_config.clone(),
            ),
            software_encoder_settings: state.software_encoder_settings.clone(),
        }
    }
}

impl StreamState {
    pub(super) fn catalog_access(&self) -> emby_catalog::access::AccessService<'_> {
        self.access.service()
    }
}
#[allow(clippy::too_many_arguments)]
pub(super) async fn build_transcode_params_without_item(
    state: &StreamState,
    q: &StreamQuery,
    video_codec: String,
    audio_codec: String,
    container: String,
    hls_segment_duration: Option<u32>,
    play_session_id: Option<String>,
) -> crate::ApiResult<TranscodeParams> {
    let encoder_settings = state
        .software_encoder_settings
        .load(
            state.catalog_access().authorization.global_cache_epoch(),
            &video_codec,
        )
        .await?;
    let hw_accel = state
        .execution
        .configured_hardware_acceleration(&video_codec)
        .await;
    let (start_time_secs, hls_timestamp_map) = if hls_segment_duration.is_some() {
        let clock = q.timing.hls_clock();
        (clock.start_time_secs(), Some(clock.mpegts))
    } else {
        (q.timing.start_time_secs(), None)
    };
    let mut params = TranscodeParams {
        input: String::new(),
        video_codec: Some(video_codec),
        audio_codec: Some(audio_codec),
        max_width: q.max_width,
        max_height: q.max_height,
        video_bitrate: bitrate_kbps(q.video_bit_rate),
        audio_bitrate: bitrate_kbps(q.audio_bit_rate),
        audio_channels: q.audio_channels,
        audio_sample_rate: q.audio_sample_rate,
        container,
        start_time_secs,
        hls_timestamp_map,
        video_stream_index: q.video_stream_index,
        audio_stream_index: q.audio_stream_index,
        subtitle_stream_index: q.subtitle_stream_index,
        hls_segment_duration,
        play_session_id,
        source_video_codec: None,
        hw_accel,
        ..Default::default()
    };
    if let Some(settings) = encoder_settings {
        crate::encoder::apply_to(settings, &mut params);
    }
    Ok(params)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn build_transcode_params(
    state: &StreamState,
    row: &emby_db::models::MediaItemRow,
    input: String,
    q: &StreamQuery,
    video_codec: String,
    audio_codec: String,
    container: String,
    hls_segment_duration: Option<u32>,
    play_session_id: Option<String>,
) -> crate::ApiResult<TranscodeParams> {
    let mut params = build_transcode_params_without_item(
        state,
        q,
        video_codec,
        audio_codec,
        container,
        hls_segment_duration,
        play_session_id,
    )
    .await?;
    params.tracks = emby_media::playback::plan::TrackInventory::from_probe(
        &input,
        &row.media_sources,
        &row.media_streams,
        row.video_codec.as_deref(),
        row.audio_codec.as_deref(),
    );
    if params.tracks == emby_media::playback::plan::TrackInventory::AudioOnly {
        params.hw_accel = None;
    }
    params.input = input;
    params.source_video_codec = row.video_codec.clone();
    Ok(params)
}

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
) -> Result<Option<(HlsSessionHandle, bool)>, Box<Response>> {
    let candidate = hls_playback(q, auth, parsed_id);
    if !state.execution.has_hls_session(&candidate.session_id) {
        return Ok(None);
    }
    let request_meta = emby_media::transcode::HlsRequestMetadata {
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
        .map_err(|err| Box::new(crate::ApiError::from(err).into_response()))?;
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
    let candidate_params = build_transcode_params_without_item(
        state,
        q,
        candidate.video_codec,
        candidate.audio_codec,
        "hls".into(),
        Some(3),
        Some(candidate.session_id.clone()),
    )
    .await
    .map_err(|e| Box::new(e.into_response()))?;
    if request_meta.access_epoch
        != state
            .catalog_access()
            .authorization
            .visible_library_ids_epoch()
        || request_meta.catalog_epoch != state.media_cache.media_read_cache_epoch()
    {
        return Ok(None);
    }
    let Some(handle) = state.execution.try_reuse_hls_session(
        &candidate.session_id,
        &candidate.device_id,
        user_id_str,
        &request_meta,
        &candidate_params,
    ) else {
        return Ok(None);
    };
    Ok(Some((handle, candidate_params.hw_accel.is_some())))
}
