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

fn probe_is_stale(row: &crate::delivery::DeliverySource, logical_path: Option<&str>) -> bool {
    row.media_sources.as_array().is_some_and(|sources| {
        matches!(sources.as_slice(), [source] if
            source["Path"].as_str().is_some_and(|path| Some(path) != logical_path)
            || source.get("MediaStreams").is_some_and(|streams| streams != &row.media_streams))
    })
}

#[derive(Debug, Default, PartialEq, Eq)]
struct SourceVideoFacts {
    codec: Option<String>,
    bit_depth: Option<i32>,
    profile: Option<String>,
}

fn selected_source_video_facts(
    row: &crate::delivery::DeliverySource,
    logical_path: Option<&str>,
    video_stream_index: Option<i32>,
) -> SourceVideoFacts {
    if probe_is_stale(row, logical_path) {
        return SourceVideoFacts::default();
    }
    let selected_stream = row.media_streams.as_array().and_then(|streams| {
        streams.iter().find(|stream| {
            stream["Type"]
                .as_str()
                .is_some_and(|t| t.eq_ignore_ascii_case("Video"))
                && video_stream_index.is_none_or(|i| stream["Index"].as_i64() == Some(i64::from(i)))
        })
    });
    let codec = selected_stream
        .and_then(|stream| stream["Codec"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            video_stream_index
                .is_none()
                .then_some(row.video_codec.as_deref())
                .flatten()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        });
    let bit_depth = selected_stream
        .and_then(|stream| {
            stream["BitDepth"].as_i64().or_else(|| {
                stream["BitDepth"]
                    .as_str()
                    .and_then(|s| s.trim().parse().ok())
            })
        })
        .and_then(|depth| i32::try_from(depth).ok())
        .filter(|&depth| depth > 0);
    let profile = selected_stream
        .and_then(|stream| stream["Profile"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    SourceVideoFacts {
        codec,
        bit_depth,
        profile,
    }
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
        let stale = probe_is_stale(row, row.play_path());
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

fn capped_encoded_bitrates_kbps(budget: &BitrateBudget) -> Option<(Option<u32>, Option<u32>)> {
    budget
        .cap_enforced
        .then(|| (budget.encoded_video_kbps(), budget.encoded_audio_kbps()))
}

/// Write capped video/audio bitrates (in bps) from an enforced `BitrateBudget`
/// back onto `StreamQuery`, returning whether a cap was enforced.
pub fn write_capped_query_bitrates(budget: &BitrateBudget, q: &mut StreamQuery) -> bool {
    let Some((video_kbps, audio_kbps)) = capped_encoded_bitrates_kbps(budget) else {
        return false;
    };
    if let Some(video_kbps) = video_kbps {
        q.video_bit_rate = Some(video_kbps.saturating_mul(1_000));
    }
    if let Some(audio_kbps) = audio_kbps {
        q.audio_bit_rate = Some(audio_kbps.saturating_mul(1_000));
    }
    true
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
    write_capped_query_bitrates(&budget, q);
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
    if let Some((video_kbps, audio_kbps)) = capped_encoded_bitrates_kbps(&budget) {
        if let Some(video_kbps) = video_kbps {
            params.video_bitrate = Some(video_kbps);
            params.enforce_video_bitrate_ceiling = true;
        }
        if let Some(audio_kbps) = audio_kbps {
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
        self.archive.attach_transcode_manager(tm.clone());
        self.session_cache
            .streams
            .attach_transcode_manager(tm.clone());
        self.session_cache
            .streams
            .attach_direct_link(delivery.direct_link.clone());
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
    let logical_for_probe = (!logical_input.is_empty())
        .then_some(logical_input.as_str())
        .or_else(|| row.play_path());
    let source_video =
        selected_source_video_facts(row, logical_for_probe, params.video_stream_index);
    params.logical_input = logical_input;
    params.input = execution_input;
    params.content_revision = row.content_revision;
    params.source_video_codec = source_video.codec;
    params.source_video_bit_depth = source_video.bit_depth;
    params.source_video_profile = source_video.profile;
    Ok(params)
}

pub struct ReusableHlsSession {
    handle: HlsSessionHandle,
    retry_hw: bool,
    version_id: i64,
}

impl ReusableHlsSession {
    pub fn plan(&self) -> &PlaybackPlan {
        &self.handle.plan
    }

    pub fn version_id(&self) -> i64 {
        self.version_id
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

impl StreamExecution {
    pub fn owns_hls_session(&self, session_id: &str, user_id: uuid::Uuid, device_id: &str) -> bool {
        self.transcode_manager
            .hls_session_plan(session_id, &user_id.to_string(), device_id)
            .is_some()
    }

    pub async fn retire_hls_output(
        &self,
        session_id: &str,
        user_id: uuid::Uuid,
        device_id: &str,
    ) -> bool {
        self.transcode_manager
            .stop_for_caller(session_id, user_id, device_id)
            .await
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
        let epochs_match = || {
            request_meta.access_epoch
                == self
                    .catalog_access()
                    .authorization
                    .visible_library_ids_epoch()
                && request_meta.catalog_epoch == self.media_cache.media_read_cache_epoch()
        };
        if !epochs_match() || !self.execution.has_hls_session(&session_id) {
            return Ok(None);
        }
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
        if !epochs_match() {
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
        let version_id = handle
            .playlist_path
            .file_stem()
            .and_then(|s| s.to_str())
            .and_then(|storage_id| {
                self.execution
                    .transcode_manager
                    .hls_segment_owner_meta(user_id_str, &format!("{storage_id}_0"))
            })
            .and_then(|meta| emby_catalog::resource_ids::parse_media_id(&meta.item_id))
            .or_else(|| emby_catalog::resource_ids::parse_media_id(&request_meta.requested_item_id))
            .unwrap_or(0);
        let retry_hw = self
            .execution
            .retry_hardware(candidate_params.hw_accel.is_some())
            .await;
        Ok(Some(ReusableHlsSession {
            handle,
            retry_hw,
            version_id,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::delivery::DeliverySource;
    use emby_media::hardware::HardwareAcceleration;
    use serde_json::json;

    #[tokio::test]
    async fn build_transcode_params_extracts_bit_depth_profile_and_skips_hi10p_hw_decode() {
        let dir = tempfile::tempdir().unwrap();
        let config = emby_core::config::AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 1,
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: "/bin/true".into(),
            ffprobe_path: "/bin/true".into(),
            transcode_dir: dir.path().join("transcodes"),
            cache_dir: dir.path().join("cache"),
            config_dir: dir.path().join("config"),
            data_dir: dir.path().join("data"),
            server_id: "m4-9-test".into(),
            web_dir: None,
        };
        let app = crate::runtime::ServiceFactory::isolated(config).unwrap();
        app.db.close().await;
        let services = app.isolated_wiring().finish();
        services
            .encoders
            .seed_defaults("V-E-libx264", app.authorization.global_cache_epoch())
            .unwrap();

        let logical = "/media/anime/episode.mkv";
        let streams = json!([
            {"Index": 0, "Type": "Video", "Codec": "h264", "BitDepth": 8, "Profile": "High"},
            {"Index": 1, "Type": "Audio", "Codec": "aac"},
            {"Index": 2, "Type": "Video", "Codec": "h264", "BitDepth": 10, "Profile": "High 10"}
        ]);
        let row = DeliverySource {
            path: Some(logical.into()),
            video_codec: Some("h264".into()),
            audio_codec: Some("aac".into()),
            media_streams: streams.clone(),
            media_sources: json!([{"Path": logical, "Size": 4096, "MediaStreams": streams}]),
            ..Default::default()
        };

        // 1. Default video stream (index 0: 8-bit H.264 High) permits hardware decode.
        let mut p0 = build_transcode_params(
            &services.streams,
            &row,
            logical.into(),
            logical.into(),
            &StreamQuery::default(),
            "h264".into(),
            "aac".into(),
            "mp4".into(),
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(p0.source_video_codec.as_deref(), Some("h264"));
        assert_eq!(p0.source_video_bit_depth, Some(8));
        assert_eq!(p0.source_video_profile.as_deref(), Some("High"));
        p0.hw_accel = Some(HardwareAcceleration::Nvenc);
        let args0 = emby_media::command::build_stream_args(&p0);
        assert!(args0.iter().any(|arg| arg == "-hwaccel"));

        // 2. Explicitly selecting stream 2 (10-bit H.264 High 10 / Hi10P) propagates
        //    bit depth + profile so Wave 1 skips `-hwaccel`.
        let mut p2 = build_transcode_params(
            &services.streams,
            &row,
            logical.into(),
            logical.into(),
            &StreamQuery {
                video_stream_index: Some(2),
                ..Default::default()
            },
            "h264".into(),
            "aac".into(),
            "mp4".into(),
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(p2.source_video_codec.as_deref(), Some("h264"));
        assert_eq!(p2.source_video_bit_depth, Some(10));
        assert_eq!(p2.source_video_profile.as_deref(), Some("High 10"));
        p2.hw_accel = Some(HardwareAcceleration::Nvenc);
        let args2 = emby_media::command::build_stream_args(&p2);
        assert!(
            !args2.iter().any(|arg| arg == "-hwaccel"),
            "10-bit H.264 Hi10P must skip GPU hardware decode: {args2:?}"
        );

        // 3. Stale STRM probe (media_sources Path differs from current target) clears
        //    source video metadata even when summary `video_codec` is populated.
        let stale_row = DeliverySource {
            path: Some("/media/strm/ep.strm".into()),
            target: Some("https://cdn.example.com/new-hi10p.mkv".into()),
            video_codec: Some("h264".into()),
            audio_codec: Some("aac".into()),
            media_streams: streams.clone(),
            media_sources: json!([{
                "Path": "https://cdn.example.com/old-8bit.mkv",
                "Size": 4096,
                "MediaStreams": streams
            }]),
            ..Default::default()
        };
        let mut p_stale = build_transcode_params(
            &services.streams,
            &stale_row,
            "https://cdn.example.com/new-hi10p.mkv".into(),
            "https://cdn.example.com/new-hi10p.mkv".into(),
            &StreamQuery::default(),
            "h264".into(),
            "aac".into(),
            "mp4".into(),
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(p_stale.source_video_codec, None);
        assert_eq!(p_stale.source_video_bit_depth, None);
        assert_eq!(p_stale.source_video_profile, None);
        p_stale.hw_accel = Some(HardwareAcceleration::Nvenc);
        let args_stale = emby_media::command::build_stream_args(&p_stale);
        assert!(
            !args_stale.iter().any(|arg| arg == "-hwaccel"),
            "stale STRM probe must not force GPU hardware decode: {args_stale:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn validate_hls_subtitle_blocks_symlinked_library_pointing_to_302_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let cd2_dir = dir.path().join("cd2_mount");
        tokio::fs::create_dir_all(&cd2_dir).await.unwrap();
        let cd2_file = cd2_dir.join("movie.mkv");
        tokio::fs::write(&cd2_file, b"cloud-mkv").await.unwrap();
        let lib_link = dir.path().join("lib_link");
        std::os::unix::fs::symlink(&cd2_dir, &lib_link).unwrap();

        let config = emby_core::config::AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 1,
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: "/bin/true".into(),
            ffprobe_path: "/bin/true".into(),
            transcode_dir: dir.path().join("transcodes"),
            cache_dir: dir.path().join("cache"),
            config_dir: dir.path().join("config"),
            data_dir: dir.path().join("data"),
            server_id: "m4-2-hls-test".into(),
            web_dir: None,
        };
        let app = crate::runtime::ServiceFactory::isolated(config).unwrap();
        app.db.close().await;
        let wiring = app.isolated_wiring();
        let dl = wiring.direct_link.clone();
        let services = wiring.finish();
        services
            .runtime_config
            .write()
            .await
            .enable_subtitle_extraction = true;
        dl.apply_config(emby_playback::direct_link::DirectLinkConfig {
            enabled: true,
            resolver_url: "https://resolver.example.com/resolve".into(),
            library_ids: vec![1],
            path_prefixes: vec![cd2_dir.to_string_lossy().into_owned()],
            ..Default::default()
        });

        let row = DeliverySource {
            id: 10,
            library_id: 1,
            path: Some(lib_link.join("movie.mkv").to_string_lossy().into_owned()),
            ..Default::default()
        };
        let embedded_stream = json!({
            "Index": 2,
            "Type": "Subtitle",
            "Codec": "subrip",
            "IsExternal": false
        });
        assert!(matches!(
            services
                .streams
                .validate_hls_subtitle(&row, &embedded_stream)
                .await,
            Err(crate::AppError::NotFound(msg)) if msg.contains("CloudDrive2")
        ));
    }

    #[tokio::test]
    async fn match_reusable_hls_short_circuits_before_building_transcode_params() {
        let dir = tempfile::tempdir().unwrap();
        let config = emby_core::config::AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 1,
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: "/bin/true".into(),
            ffprobe_path: "/bin/true".into(),
            transcode_dir: dir.path().join("transcodes"),
            cache_dir: dir.path().join("cache"),
            config_dir: dir.path().join("config"),
            data_dir: dir.path().join("data"),
            server_id: "s4-4-short-circuit".into(),
            web_dir: None,
        };
        let app = crate::runtime::ServiceFactory::isolated(config).unwrap();
        app.db.close().await;
        // Leave encoder defaults unseeded with closed DB so reaching
        // `build_transcode_params_without_item` would fail on DB lookup.
        let services = app.isolated_wiring().finish();

        let valid_meta = HlsRequestMetadata {
            requested_item_id: "1".into(),
            media_source_id: None,
            access_epoch: services
                .streams
                .catalog_access()
                .authorization
                .visible_library_ids_epoch(),
            catalog_epoch: services.streams.media_cache.media_read_cache_epoch(),
        };

        // Missing HLS session short-circuits cleanly without constructing TranscodeParams.
        assert!(
            services
                .streams
                .match_reusable_hls(
                    &StreamQuery::default(),
                    "h264".into(),
                    "aac".into(),
                    "missing-session".into(),
                    "dev-1".into(),
                    "user-1",
                    valid_meta.clone(),
                )
                .await
                .unwrap()
                .is_none()
        );

        // Stale epoch also short-circuits before constructing TranscodeParams.
        let stale_meta = HlsRequestMetadata {
            access_epoch: valid_meta.access_epoch.wrapping_add(1),
            ..valid_meta
        };
        assert!(
            services
                .streams
                .match_reusable_hls(
                    &StreamQuery::default(),
                    "h264".into(),
                    "aac".into(),
                    "missing-session".into(),
                    "dev-1".into(),
                    "user-1",
                    stale_meta,
                )
                .await
                .unwrap()
                .is_none()
        );
    }
}
