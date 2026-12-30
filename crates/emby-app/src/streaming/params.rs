use super::*;
use emby_core::timing::HlsClock;
use serde::Deserialize;
#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct StreamQuery {
    pub media_source_id: Option<String>,
    pub device_id: Option<String>,
    pub play_session_id: Option<String>,
    pub video_codec: Option<String>,
    pub audio_codec: Option<String>,
    #[serde(deserialize_with = "emby_dto::paging::empty_i32_as_none")]
    pub audio_stream_index: Option<i32>,
    #[serde(deserialize_with = "emby_dto::paging::empty_i32_as_none")]
    pub video_stream_index: Option<i32>,
    #[serde(deserialize_with = "emby_dto::paging::empty_i32_as_none")]
    pub subtitle_stream_index: Option<i32>,
    #[serde(deserialize_with = "emby_dto::paging::empty_i32_as_none")]
    pub current_subtitle_stream_index: Option<i32>,
    #[serde(deserialize_with = "emby_dto::paging::empty_i32_as_none")]
    pub subtitle_segment_length: Option<i32>,
    #[serde(deserialize_with = "emby_dto::paging::empty_u32_as_none")]
    pub max_width: Option<u32>,
    #[serde(deserialize_with = "emby_dto::paging::empty_u32_as_none")]
    pub max_height: Option<u32>,
    #[serde(deserialize_with = "emby_dto::paging::empty_u32_as_none")]
    pub video_bit_rate: Option<u32>,
    #[serde(deserialize_with = "emby_dto::paging::empty_u32_as_none")]
    pub audio_bit_rate: Option<u32>,
    #[serde(deserialize_with = "emby_dto::paging::empty_u32_as_none")]
    pub audio_channels: Option<u32>,
    #[serde(deserialize_with = "emby_dto::paging::empty_u32_as_none")]
    pub audio_sample_rate: Option<u32>,
    #[serde(flatten)]
    pub timing: StreamTiming,
    pub container: Option<String>,
    #[serde(rename = "Static")]
    pub static_param: Option<bool>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct StreamTiming {
    #[serde(deserialize_with = "emby_dto::paging::empty_i64_as_none")]
    pub start_time_ticks: Option<i64>,
    #[serde(
        alias = "vttTimestampMap",
        alias = "vtttimestampmap",
        deserialize_with = "emby_dto::paging::empty_i64_as_none"
    )]
    pub vtt_timestamp_map: Option<i64>,
}

impl StreamTiming {
    pub fn start_time_secs(&self) -> Option<f64> {
        self.start_time_ticks
            .filter(|ticks| *ticks > 0)
            .map(|ticks| ticks as f64 / 10_000_000.0)
    }

    pub fn hls_clock(&self) -> HlsClock {
        HlsClock::new(self.start_time_secs(), self.vtt_timestamp_map)
    }
}

pub fn bitrate_kbps(bits_per_second: Option<u32>) -> Option<u32> {
    bits_per_second.map(|value| value.div_ceil(1_000))
}

pub fn resolve_allowed_video_codec(raw: Option<&str>, default: &str) -> crate::AppResult<String> {
    emby_media::playback::plan::resolve_allowed_video_codec(raw, default)
        .map_err(crate::AppError::ValidationError)
}

pub fn resolve_allowed_audio_codec(raw: Option<&str>, default: &str) -> crate::AppResult<String> {
    emby_media::playback::plan::resolve_allowed_audio_codec(raw, default)
        .map_err(crate::AppError::ValidationError)
}

pub fn resolve_allowed_progressive_container(raw: &str) -> crate::AppResult<String> {
    emby_media::playback::plan::resolve_allowed_progressive_container(raw)
        .map_err(crate::AppError::ValidationError)
}

pub fn validate_transcode_source_path(
    row: &crate::delivery::DeliverySource,
    path: &str,
) -> crate::AppResult<()> {
    if row.remote() && !emby_media::strm::is_remote_media_url(path) {
        return Err(crate::AppError::ValidationError(
            "Unsupported remote media URL protocol for transcoding".into(),
        ));
    }
    Ok(())
}

fn normalize_optional_stream_index(index: &mut Option<i32>, field: &str) -> crate::AppResult<()> {
    match *index {
        Some(-1) => {
            *index = None;
            Ok(())
        }
        Some(idx) if idx < -1 => Err(crate::AppError::ValidationError(format!(
            "{field} must be >= -1"
        ))),
        _ => Ok(()),
    }
}

fn require_u32_range(value: Option<u32>, min: u32, max: u32, field: &str) -> crate::AppResult<()> {
    if let Some(v) = value
        && !(min..=max).contains(&v)
    {
        return Err(crate::AppError::ValidationError(format!(
            "{field} must be between {min} and {max}"
        )));
    }
    Ok(())
}

/// Normalize Emby `-1` auto-selection sentinels for video/audio stream indices
/// while preserving `SubtitleStreamIndex == -1` (explicitly disabled) and
/// rejecting invalid negative indices or non-positive/out-of-range encoding parameters.
pub fn validate_and_normalize_stream_query(q: &mut StreamQuery) -> crate::AppResult<()> {
    normalize_optional_stream_index(&mut q.video_stream_index, "VideoStreamIndex")?;
    normalize_optional_stream_index(&mut q.audio_stream_index, "AudioStreamIndex")?;
    if q.subtitle_stream_index.is_some_and(|idx| idx < -1) {
        return Err(crate::AppError::ValidationError(
            "SubtitleStreamIndex must be >= -1".into(),
        ));
    }
    require_u32_range(q.max_width, 2, 16_384, "MaxWidth")?;
    require_u32_range(q.max_height, 2, 16_384, "MaxHeight")?;
    require_u32_range(q.video_bit_rate, 1, u32::MAX, "VideoBitRate")?;
    require_u32_range(q.audio_bit_rate, 1, u32::MAX, "AudioBitRate")?;
    require_u32_range(q.audio_channels, 1, 32, "AudioChannels")?;
    require_u32_range(q.audio_sample_rate, 8_000, 384_000, "AudioSampleRate")?;
    Ok(())
}

pub fn source_bitrate_bps(row: &crate::delivery::DeliverySource) -> Option<u64> {
    if let Some(sources) = row.media_sources.as_array() {
        for source in sources {
            if let Some(br) = source
                .get("Bitrate")
                .and_then(|v| v.as_u64())
                .filter(|&b| b > 0)
            {
                return Some(br);
            }
        }
    }
    if let Some(streams) = row.media_streams.as_array() {
        let sum = streams
            .iter()
            .filter_map(|s| s.get("BitRate").and_then(|v| v.as_u64()).filter(|&b| b > 0))
            .fold(0u64, u64::saturating_add);
        if sum > 0 {
            return Some(sum);
        }
    }
    let size = u64::try_from(row.size?).ok().filter(|&s| s > 0)?;
    let duration_secs = row.run_time_ticks? as f64 / 10_000_000.0;
    if duration_secs > 0.0 && duration_secs.is_finite() {
        let estimated = ((size as f64 * 8.0) / duration_secs).round();
        if estimated.is_finite() && estimated > 0.0 && estimated <= u64::MAX as f64 {
            return Some(estimated as u64);
        }
    }
    None
}

pub fn clamp_query_bitrates(q: &mut StreamQuery, remote_cap_bps: Option<u64>) {
    let Some(cap) = remote_cap_bps.filter(|&limit| limit > 0) else {
        return;
    };
    let cap_u32 = u32::try_from(cap).unwrap_or(u32::MAX);
    q.video_bit_rate = Some(match q.video_bit_rate {
        Some(requested) => requested.min(cap_u32),
        None => cap_u32,
    });
    if let Some(requested_audio) = q.audio_bit_rate {
        q.audio_bit_rate = Some(requested_audio.min(cap_u32));
    } else if cap_u32 < 128_000 {
        q.audio_bit_rate = Some(cap_u32);
    }
}

pub fn exceeds_remote_copy_bitrate(
    row: &crate::delivery::DeliverySource,
    plan: &PlaybackPlan,
    remote_cap_bps: Option<u64>,
) -> bool {
    let Some(cap) = remote_cap_bps.filter(|&limit| limit > 0) else {
        return false;
    };
    plan.copies_primary_track() && source_bitrate_bps(row).is_some_and(|br| br > cap)
}

#[derive(Clone)]
pub struct StreamState {
    access: emby_catalog::access::CatalogAccess,
    pub media_cache: emby_catalog::MediaReadCache,
    pub delivery: crate::delivery::Delivery,

    pub execution: StreamExecution,
    encoders: Arc<crate::encoder::EncoderService>,
}
impl crate::runtime::ServiceFactory {
    pub fn streams(
        &self,
        delivery: crate::delivery::Delivery,
        encoders: Arc<crate::encoder::EncoderService>,
        tm: Arc<TranscodeManager>,
    ) -> StreamState {
        StreamState {
            access: emby_catalog::access::CatalogAccess::new(
                self.db.clone(),
                self.authorization.clone(),
            ),
            media_cache: self.media_cache.clone(),
            delivery,
            execution: StreamExecution::new(tm, self.runtime_config.clone()),
            encoders,
        }
    }
}
impl StreamState {
    pub fn catalog_access(&self) -> emby_catalog::access::AccessService<'_> {
        self.access.service()
    }
}
#[allow(clippy::too_many_arguments)]
pub async fn build_transcode_params_without_item(
    state: &StreamState,
    q: &StreamQuery,
    video_codec: String,
    audio_codec: String,
    container: String,
    hls_segment_duration: Option<u32>,
    play_session_id: Option<String>,
) -> crate::AppResult<TranscodeParams> {
    let encoder_settings = state
        .encoders
        .load(
            state.catalog_access().authorization.global_cache_epoch(),
            &video_codec,
        )
        .await?;
    let hw_selection = state
        .execution
        .configured_hardware_selection(&video_codec)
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
        hls_segment_duration,
        play_session_id,
        source_video_codec: None,
        hw_accel: hw_selection.map(|s| s.backend),
        hw_gpu_scale: hw_selection.map(|s| s.gpu_scale),
        ..Default::default()
    };
    if let Some(settings) = encoder_settings {
        crate::encoder::apply_to(settings, &mut params);
    }
    Ok(params)
}

#[allow(clippy::too_many_arguments)]
pub async fn build_transcode_params(
    state: &StreamState,
    row: &crate::delivery::DeliverySource,
    input: String,
    q: &StreamQuery,
    video_codec: String,
    audio_codec: String,
    container: String,
    hls_segment_duration: Option<u32>,
    play_session_id: Option<String>,
) -> crate::AppResult<TranscodeParams> {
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
        params.hw_gpu_scale = None;
    }
    params.input = input;
    params.content_revision = row.content_revision;
    params.source_video_codec = row.video_codec.clone();
    Ok(params)
}

pub struct ReusableHlsSession {
    handle: HlsSessionHandle,
    retry_hw: bool,
}

impl ReusableHlsSession {
    pub fn plan(&self) -> &PlaybackPlan {
        &self.handle.plan
    }

    pub fn head_path(self) -> std::path::PathBuf {
        self.handle.playlist_path
    }

    pub async fn resolve_body(self) -> (PlaylistOutcome, HlsFallbackTarget) {
        let fallback_target = self.handle.fallback_target();
        let outcome = self.handle.playlist(self.retry_hw).await;
        (outcome, fallback_target)
    }
}

pub enum ReusedPlaylist {
    Head(std::path::PathBuf),
    Body {
        outcome: PlaylistOutcome,
        fallback_target: HlsFallbackTarget,
    },
}

impl StreamState {
    #[allow(clippy::too_many_arguments)]
    pub async fn match_reusable_hls(
        &self,
        q: &StreamQuery,
        video_codec: String,
        audio_codec: String,
        session_id: String,
        device_id: String,
        user_id_str: &str,
        request_meta: HlsRequestMetadata,
    ) -> crate::AppResult<Option<ReusableHlsSession>> {
        let candidate_params = build_transcode_params_without_item(
            self,
            q,
            video_codec,
            audio_codec,
            "hls".into(),
            Some(3),
            Some(session_id.clone()),
        )
        .await?;
        if request_meta.access_epoch
            != self
                .catalog_access()
                .authorization
                .visible_library_ids_epoch()
            || request_meta.catalog_epoch != self.media_cache.media_read_cache_epoch()
        {
            return Ok(None);
        }
        let Some(handle) = self.execution.try_reuse_hls_session(
            &session_id,
            &device_id,
            user_id_str,
            &request_meta,
            &candidate_params,
        ) else {
            return Ok(None);
        };
        let retry_hw = self
            .execution
            .retry_hardware(candidate_params.hw_accel.is_some())
            .await;
        Ok(Some(ReusableHlsSession { handle, retry_hw }))
    }
}
