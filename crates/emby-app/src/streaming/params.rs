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
    if row.remote() {
        if !emby_media::strm::is_remote_media_url(path) {
            return Err(crate::AppError::ValidationError(
                "Unsupported remote media URL protocol for transcoding".into(),
            ));
        }
        if matches!(
            emby_media::strm::remote_media_protocol(path),
            Some(emby_media::strm::RemoteProtocol::Http)
        ) {
            emby_core::outbound::validate_http_url(path).map_err(|reason| {
                crate::AppError::ValidationError(format!(
                    "Invalid remote media URL for transcoding: {reason}"
                ))
            })?;
        }
    } else {
        emby_media::strm::validate_local_media(std::path::Path::new(path), &[])?;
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

fn has_stream_of_type_at_index(media_streams: &serde_json::Value, kind: &str, index: i32) -> bool {
    media_streams.as_array().is_some_and(|streams| {
        streams.iter().any(|s| {
            s.get("Type")
                .and_then(|v| v.as_str())
                .is_some_and(|t| t.eq_ignore_ascii_case(kind))
                && s.get("Index")
                    .and_then(|v| v.as_i64())
                    .is_some_and(|i| i == i64::from(index))
        })
    })
}

/// Validate explicit `VideoStreamIndex` / `AudioStreamIndex` against the probed
/// track inventory without mutating `None` indices (preserving `match_reusable_hls`
/// fast-path parameter equality).
pub fn validate_explicit_stream_indices(
    tracks: TrackInventory,
    media_streams: &serde_json::Value,
    video_stream_index: Option<i32>,
    audio_stream_index: Option<i32>,
) -> crate::AppResult<()> {
    if tracks == TrackInventory::Unknown {
        return Ok(());
    }
    if tracks != TrackInventory::AudioOnly
        && let Some(vi) = video_stream_index
        && !has_stream_of_type_at_index(media_streams, "Video", vi)
    {
        return Err(crate::AppError::ValidationError(format!(
            "Invalid VideoStreamIndex: {vi}"
        )));
    }
    if tracks != TrackInventory::VideoOnly
        && let Some(ai) = audio_stream_index
        && !has_stream_of_type_at_index(media_streams, "Audio", ai)
    {
        return Err(crate::AppError::ValidationError(format!(
            "Invalid AudioStreamIndex: {ai}"
        )));
    }
    Ok(())
}

pub fn validate_source_stream_indices(
    row: &crate::delivery::DeliverySource,
    q: &StreamQuery,
) -> crate::AppResult<()> {
    let logical_path = row.play_path().unwrap_or_default();
    let tracks = TrackInventory::from_probe(
        logical_path,
        &row.media_sources,
        &row.media_streams,
        row.video_codec.as_deref(),
        row.audio_codec.as_deref(),
    );
    validate_explicit_stream_indices(
        tracks,
        &row.media_streams,
        q.video_stream_index,
        q.audio_stream_index,
    )
}

impl StreamQuery {
    pub fn progressive_codecs(
        &self,
        row: &crate::delivery::DeliverySource,
        container: &str,
    ) -> crate::AppResult<(String, String)> {
        let tracks = TrackInventory::from_probe(
            row.play_path().unwrap_or_default(),
            &row.media_sources,
            &row.media_streams,
            row.video_codec.as_deref(),
            row.audio_codec.as_deref(),
        );
        // A stale STRM probe can describe a different file at this wrapper.
        // Treat its codecs as unknown even if a summary column is populated.
        let stale = row.media_sources.as_array().is_some_and(|sources| {
            matches!(sources.as_slice(), [source] if
                source["Path"].as_str().is_some_and(|path| Some(path) != row.play_path())
                || source.get("MediaStreams").is_some_and(|streams| streams != &row.media_streams))
        });
        let codec = |kind: &str, index: Option<i32>| {
            row.media_streams.as_array()?.iter().find(|stream| {
                stream["Type"]
                    .as_str()
                    .is_some_and(|t| t.eq_ignore_ascii_case(kind))
                    && index.is_none_or(|i| stream["Index"].as_i64() == Some(i64::from(i)))
            })?["Codec"]
                .as_str()
        };
        let video = codec("Video", self.video_stream_index).or_else(|| {
            self.video_stream_index
                .is_none()
                .then_some(row.video_codec.as_deref())
                .flatten()
        });
        let audio = codec("Audio", self.audio_stream_index).or_else(|| {
            self.audio_stream_index
                .is_none()
                .then_some(row.audio_codec.as_deref())
                .flatten()
        });
        emby_media::playback::plan::progressive_codecs(
            container,
            tracks,
            (self.video_codec.as_deref(), self.audio_codec.as_deref()),
            if stale { (None, None) } else { (video, audio) },
        )
        .map_err(crate::AppError::ValidationError)
    }
}

pub fn source_bitrate_bps(row: &crate::delivery::DeliverySource) -> Option<u64> {
    let explicit_bps = row.media_sources.as_array().and_then(|sources| {
        sources.iter().find_map(|source| {
            source
                .get("Bitrate")
                .and_then(|v| v.as_u64())
                .filter(|&b| b > 0)
        })
    });
    let stream_iter = row.media_streams.as_array().into_iter().flatten().map(|s| {
        let kind = s.get("Type").and_then(|v| v.as_str()).unwrap_or("");
        let br = s.get("BitRate").and_then(|v| v.as_u64()).filter(|&b| b > 0);
        (kind, br)
    });
    emby_core::media_info::resolve_total_bitrate_bps(
        explicit_bps,
        stream_iter,
        row.size,
        row.run_time_ticks,
    )
}

pub fn source_bitrate_facts(
    row: &crate::delivery::DeliverySource,
    video_stream_index: Option<i32>,
    audio_stream_index: Option<i32>,
) -> SourceBitrateFacts {
    let streams = row.media_streams.as_array();
    let find_track_bps = |kind: &str, requested_index: Option<i32>| -> Option<u64> {
        let streams = streams?;
        let matches_kind = |s: &&serde_json::Value| {
            s.get("Type")
                .and_then(|v| v.as_str())
                .is_some_and(|t| t.eq_ignore_ascii_case(kind))
        };
        let selected = requested_index
            .and_then(|idx| {
                streams.iter().find(|s| {
                    matches_kind(s)
                        && s.get("Index")
                            .and_then(|v| v.as_i64())
                            .is_some_and(|i| i == i64::from(idx))
                })
            })
            .or_else(|| streams.iter().find(matches_kind));
        selected?
            .get("BitRate")
            .and_then(|v| v.as_u64())
            .filter(|&b| b > 0)
    };
    SourceBitrateFacts {
        total_bps: source_bitrate_bps(row),
        video_bps: find_track_bps("Video", video_stream_index),
        audio_bps: find_track_bps("Audio", audio_stream_index),
    }
}

/// Apply the unified `BitrateBudget` planner directly to a `StreamQuery` for
/// manifest generation (`master.m3u8`) and implicit play session hashing.
pub fn plan_stream_query_bitrates(
    q: &mut StreamQuery,
    row: &crate::delivery::DeliverySource,
    video_codec: &str,
    audio_codec: &str,
    output: PlaybackOutput,
    remote_cap_bps: Option<u64>,
) -> Result<(PlaybackPlan, BitrateBudget), BitrateBudgetError> {
    let logical_path = row.play_path().unwrap_or_default();
    let tracks = TrackInventory::from_probe(
        logical_path,
        &row.media_sources,
        &row.media_streams,
        row.video_codec.as_deref(),
        row.audio_codec.as_deref(),
    );
    let probe_params = TranscodeParams {
        tracks,
        video_codec: Some(video_codec.to_owned()),
        audio_codec: Some(audio_codec.to_owned()),
        ..Default::default()
    };
    let plan = PlaybackPlan::new(&probe_params, output);
    let facts = source_bitrate_facts(row, q.video_stream_index, q.audio_stream_index);
    let budget = BitrateBudget::plan(
        &plan.video,
        &plan.audio,
        facts,
        q.video_bit_rate.map(u64::from),
        q.audio_bit_rate.map(u64::from),
        remote_cap_bps,
    )?;
    if budget.cap_enforced {
        if let Some(video_kbps) = budget.encoded_video_kbps() {
            q.video_bit_rate = Some(video_kbps.saturating_mul(1_000));
        }
        if let Some(audio_kbps) = budget.encoded_audio_kbps() {
            q.audio_bit_rate = Some(audio_kbps.saturating_mul(1_000));
        }
    }
    Ok((plan, budget))
}

/// Enforce the unified `BitrateBudget` planner on `TranscodeParams` before
/// launching FFmpeg, updating target bitrates and activating a strict VBV
/// video ceiling (and deterministic first-track `-map` alignment) whenever a
/// remote bitrate cap applies.
pub fn apply_remote_bitrate_budget(
    params: &mut TranscodeParams,
    row: &crate::delivery::DeliverySource,
    q: &StreamQuery,
    output: PlaybackOutput,
    remote_cap_bps: Option<u64>,
) -> Result<BitrateBudget, BitrateBudgetError> {
    let plan = PlaybackPlan::new(params, output);
    let facts = source_bitrate_facts(row, params.video_stream_index, params.audio_stream_index);
    let budget = BitrateBudget::plan(
        &plan.video,
        &plan.audio,
        facts,
        q.video_bit_rate.map(u64::from),
        q.audio_bit_rate.map(u64::from),
        remote_cap_bps,
    )?;
    if remote_cap_bps.is_some_and(|cap| cap > 0) {
        params.enforce_video_bitrate_ceiling = true;
    }
    if budget.cap_enforced {
        if let Some(video_kbps) = budget.encoded_video_kbps() {
            params.video_bitrate = Some(video_kbps);
            params.enforce_video_bitrate_ceiling = true;
        }
        if let Some(audio_kbps) = budget.encoded_audio_kbps() {
            params.audio_bitrate = Some(audio_kbps);
        }
    }
    Ok(budget)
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
    pub async fn validate_hls_subtitle(
        &self,
        row: &crate::delivery::DeliverySource,
        stream: &serde_json::Value,
    ) -> crate::AppResult<()> {
        let external = emby_core::media_info::subtitle_is_external(stream)
            .ok_or_else(|| crate::AppError::ValidationError("Invalid subtitle track".into()))?;
        let extraction = !external
            && !row.remote()
            && self
                .execution
                .runtime_config
                .read()
                .await
                .enable_subtitle_extraction;
        if stream["IsExternalUrl"].as_bool() == Some(true)
            || !emby_media::subtitle::supports_hls_subtitle(
                stream["Codec"].as_str(),
                stream["Path"].as_str(),
                external,
                extraction,
            )
        {
            return Err(crate::AppError::ValidationError(
                "Selected subtitle cannot be delivered as HLS WebVTT".into(),
            ));
        }
        if !external {
            let path = row
                .play_path()
                .ok_or_else(|| crate::AppError::NotFound("Missing media path".into()))?;
            self.delivery
                .check_subtitle_extraction(row.library_id, path)
                .await?;
        }
        Ok(())
    }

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
    logical_input: String,
    execution_input: String,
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
        &logical_input,
        &row.media_sources,
        &row.media_streams,
        row.video_codec.as_deref(),
        row.audio_codec.as_deref(),
    );
    validate_explicit_stream_indices(
        params.tracks,
        &row.media_streams,
        params.video_stream_index,
        params.audio_stream_index,
    )?;
    if params.tracks == emby_media::playback::plan::TrackInventory::AudioOnly {
        params.hw_accel = None;
        params.hw_gpu_scale = None;
    }
    params.logical_input = logical_input;
    params.input = execution_input;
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
