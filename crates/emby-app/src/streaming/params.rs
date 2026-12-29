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
    }
    params.input = input;
    params.content_revision = row.content_revision;
    params.source_video_codec = row.video_codec.clone();
    Ok(params)
}

pub enum ReusedPlaylist {
    Head(std::path::PathBuf),
    Body(PlaylistOutcome),
}
impl StreamState {
    #[allow(clippy::too_many_arguments)]
    pub async fn reuse_hls(
        &self,
        q: &StreamQuery,
        video_codec: String,
        audio_codec: String,
        session_id: String,
        device_id: String,
        user_id_str: &str,
        request_meta: HlsRequestMetadata,
        head: bool,
    ) -> crate::AppResult<Option<ReusedPlaylist>> {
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

        if head {
            return Ok(Some(ReusedPlaylist::Head(handle.playlist_path)));
        }
        let retry = self
            .execution
            .retry_hardware(candidate_params.hw_accel.is_some())
            .await;
        Ok(Some(ReusedPlaylist::Body(handle.playlist(retry).await)))
    }
}
