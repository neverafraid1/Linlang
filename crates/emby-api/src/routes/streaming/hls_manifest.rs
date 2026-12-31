use super::*;

pub(super) fn build_hls_master_playlist(
    row: &emby_app::delivery::DeliverySource,
    auth: &AuthenticatedUser,
    q: &StreamQuery,
    plan: &PlaybackPlan,
    budget: &BitrateBudget,
    remote_cap_bps: Option<u64>,
) -> ApiResult<String> {
    let video = selected_stream(&row.media_streams, "Video", q.video_stream_index);
    let raw_bandwidth = budget
        .total_planned_bps(plan)
        .unwrap_or_else(|| hls_bandwidth(row, video));
    let bandwidth = remote_cap_bps
        .filter(|&cap| cap > 0)
        .map_or(raw_bandwidth, |cap| raw_bandwidth.min(cap));
    let average_bandwidth = (bandwidth as f64 * 0.85).round() as u64;
    let (width, height) = hls_resolution(row, video).unwrap_or((1920, 1080));
    let frame_rate = hls_frame_rate(row, video).unwrap_or(24.0);
    let audio = selected_stream(&row.media_streams, "Audio", q.audio_stream_index);
    let direct_stream_attributes = hls_direct_stream_attributes(plan, video, audio);

    let media_url = hls_media_playlist_url(q, auth, row.id)?;
    let (rendition, group) = match q.subtitle_stream_index.filter(|&i| i >= 0) {
        Some(index) => (
            subtitle_rendition(q, auth, row.id, index)?,
            ",SUBTITLES=\"subs\"",
        ),
        None => (String::new(), ""),
    };
    Ok(format!(
        "#EXTM3U\n\
         #EXT-X-VERSION:3\n\
         #EXT-X-INDEPENDENT-SEGMENTS\n\
         {rendition}#EXT-X-STREAM-INF:BANDWIDTH={bandwidth},AVERAGE-BANDWIDTH={average_bandwidth}{direct_stream_attributes}{group},RESOLUTION={width}x{height},FRAME-RATE={frame_rate:.3}\n\
         {media_url}\n"
    ))
}

fn subtitle_source_id(q: &StreamQuery, item_id: i64) -> String {
    normalized_media_source_id(q).unwrap_or_else(|| format!("mediasource_{item_id}"))
}

pub(super) async fn validate_master_subtitle(
    state: &StreamState,
    row: &emby_app::delivery::DeliverySource,
    q: &StreamQuery,
) -> ApiResult<()> {
    let Some(index) = q.subtitle_stream_index.filter(|&i| i >= 0) else {
        return Ok(());
    };
    let source_id = subtitle_source_id(q, row.id);
    validate_subtitle_identity(
        &source_id,
        q.play_session_id.as_deref().unwrap_or_default().trim(),
    )?;
    let source = subtitles::match_media_source(&row.media_sources, row.id, &source_id)
        .ok_or_else(|| ApiError::ValidationError("Invalid subtitle media source".into()))?;
    let streams = source
        .and_then(|s| s.get("MediaStreams"))
        .filter(|s| s.as_array().is_some_and(|tracks| !tracks.is_empty()))
        .unwrap_or(&row.media_streams);
    let stream = selected_stream(streams, "Subtitle", Some(index))
        .ok_or_else(|| ApiError::ValidationError("Invalid SubtitleStreamIndex".into()))?;
    state.validate_hls_subtitle(row, stream).await?;
    Ok(())
}

fn subtitle_rendition(
    q: &StreamQuery,
    auth: &AuthenticatedUser,
    item_id: i64,
    index: i32,
) -> ApiResult<String> {
    let source = subtitle_source_id(q, item_id);
    let session = hls_playback(q, auth, item_id)?.session_id;
    let clock = q.timing.hls_clock();
    let uri = format!(
        "subtitles.m3u8?MediaSourceId={}&CurrentSubtitleStreamIndex={index}&ManifestSubtitles=vtt&PlaySessionId={}&VttTimestampMap={}&StartTimeTicks={}&api_key={}",
        urlencoding::encode(&source),
        urlencoding::encode(&session),
        clock.mpegts,
        clock.local_ms.saturating_mul(10_000),
        query_token(auth)
    );
    Ok(format!(
        "#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID=\"subs\",NAME=\"Subtitle {index}\",DEFAULT=YES,AUTOSELECT=YES,URI=\"{uri}\"\n"
    ))
}

pub(super) fn hls_media_playlist_url(
    q: &StreamQuery,
    auth: &AuthenticatedUser,
    item_id: i64,
) -> ApiResult<String> {
    let playback = hls_playback(q, auth, item_id)?;
    let mut query_parts = vec![
        format!("api_key={}", query_token(auth)),
        "SegmentContainer=ts".to_string(),
        format!(
            "PlaySessionId={}",
            urlencoding::encode(&playback.session_id)
        ),
    ];
    if !auth.device_id.is_empty() && auth.device_id != "unknown" {
        query_parts.push(format!("DeviceId={}", urlencoding::encode(&auth.device_id)));
    }
    if let Some(value) = q.media_source_id.as_deref().filter(|v| !v.is_empty()) {
        query_parts.push(format!("MediaSourceId={}", urlencoding::encode(value)));
    }
    if q.video_codec
        .as_deref()
        .is_some_and(|v| !v.trim().is_empty())
    {
        query_parts.push(format!(
            "VideoCodec={}",
            urlencoding::encode(&playback.video_codec)
        ));
    }
    if q.audio_codec
        .as_deref()
        .is_some_and(|v| !v.trim().is_empty())
    {
        query_parts.push(format!(
            "AudioCodec={}",
            urlencoding::encode(&playback.audio_codec)
        ));
    }
    if let Some(v) = q.video_stream_index {
        query_parts.push(format!("VideoStreamIndex={v}"));
    }
    if let Some(v) = q.audio_stream_index {
        query_parts.push(format!("AudioStreamIndex={v}"));
    }
    if let Some(v) = q.max_width {
        query_parts.push(format!("MaxWidth={v}"));
    }
    if let Some(v) = q.max_height {
        query_parts.push(format!("MaxHeight={v}"));
    }
    if let Some(v) = q.video_bit_rate {
        query_parts.push(format!("VideoBitRate={v}"));
    }
    if let Some(v) = q.audio_bit_rate {
        query_parts.push(format!("AudioBitRate={v}"));
    }
    if let Some(v) = q.audio_channels {
        query_parts.push(format!("AudioChannels={v}"));
    }
    if let Some(v) = q.audio_sample_rate {
        query_parts.push(format!("AudioSampleRate={v}"));
    }
    if let Some(v) = q.timing.start_time_ticks {
        query_parts.push(format!("StartTimeTicks={v}"));
    }
    query_parts.push(format!("VttTimestampMap={}", q.timing.hls_clock().mpegts));

    Ok(format!("main.m3u8?{}", query_parts.join("&")))
}

// FFmpeg maps an explicit index by its absolute stream number, not its
// ordinal among tracks of the same type. Never advertise a different track.
fn selected_stream<'a>(streams: &'a Value, kind: &str, index: Option<i32>) -> Option<&'a Value> {
    streams.as_array()?.iter().find(|stream| {
        stream
            .get("Type")
            .and_then(Value::as_str)
            .is_some_and(|value| value.eq_ignore_ascii_case(kind))
            && index
                .is_none_or(|i| stream.get("Index").and_then(Value::as_i64) == Some(i64::from(i)))
    })
}

fn hls_direct_stream_attributes(
    plan: &PlaybackPlan,
    video: Option<&Value>,
    audio: Option<&Value>,
) -> String {
    let mut attributes = String::new();
    if plan.video.is_copy()
        && video
            .and_then(|stream| stream.get("ColorTransfer"))
            .and_then(Value::as_str)
            .is_some_and(|transfer| transfer.eq_ignore_ascii_case("smpte2084"))
    {
        attributes.push_str(",VIDEO-RANGE=PQ");
    }
    if plan.video.is_copy()
        && plan.audio.is_copy()
        && let (Some(video_codec), Some(audio_codec)) = (
            video.and_then(hls_video_codec),
            audio.and_then(hls_audio_codec),
        )
    {
        attributes.push_str(&format!(",CODECS=\"{video_codec},{audio_codec}\""));
    }
    attributes
}

fn hls_video_codec(stream: &Value) -> Option<String> {
    let codec = stream.get("Codec")?.as_str()?.to_ascii_lowercase();
    let profile = stream.get("Profile")?.as_str()?;
    match codec.as_str() {
        "h264" | "avc" => hls_h264_codec(profile, hls_stream_level(stream)),
        "hevc" | "h265" => hls_hevc_codec(profile),
        _ => None,
    }
}

pub(super) fn hls_stream_level(stream: &Value) -> Option<i64> {
    let level = stream.get("Level")?;
    level.as_i64().or_else(|| {
        level.as_f64().and_then(|value| {
            (value.is_finite() && value.fract() == 0.0 && value >= 0.0 && value <= i64::MAX as f64)
                .then_some(value as i64)
        })
    })
}

pub(super) fn hls_h264_codec(profile: &str, level: Option<i64>) -> Option<String> {
    let profile = match profile.to_ascii_lowercase().as_str() {
        "baseline" | "constrained baseline" => "42",
        "main" => "4d",
        "extended" => "58",
        "high" => "64",
        "high 10" => "6e",
        "high 4:2:2" => "7a",
        "high 4:4:4 predictive" => "f4",
        _ => return None,
    };
    let level = u8::try_from(level?).ok()?;
    Some(format!("avc1.{profile}00{level:02x}"))
}

pub(super) fn hls_hevc_codec(profile: &str) -> Option<String> {
    match profile.to_ascii_lowercase().as_str() {
        // These strings are the profile-level identifiers emitted by Emby for
        // HLS direct-stream planning, not a direct copy of FFprobe's level.
        "main" => Some("hvc1.1.4.L126.B0".into()),
        "main 10" => Some("hvc1.2.4.L150.B0".into()),
        _ => None,
    }
}

fn hls_audio_codec(stream: &Value) -> Option<&'static str> {
    let codec = stream.get("Codec")?.as_str()?;
    let profile = stream.get("Profile")?.as_str()?;
    (codec.eq_ignore_ascii_case("aac") && profile.eq_ignore_ascii_case("LC")).then_some("mp4a.40.2")
}

fn hls_bandwidth(row: &emby_app::delivery::DeliverySource, video: Option<&Value>) -> u64 {
    video
        .and_then(|stream| stream.get("BitRate")?.as_u64())
        .filter(|&rate| rate > 0)
        .or_else(|| {
            let size = row.size? as f64;
            let duration = row.run_time_ticks? as f64 / 10_000_000.0;
            (duration > 0.0).then(|| ((size * 8.0) / duration).round() as u64)
        })
        .unwrap_or(8_000_000)
        .max(64_000)
}

fn hls_resolution(
    row: &emby_app::delivery::DeliverySource,
    video: Option<&Value>,
) -> Option<(i32, i32)> {
    video
        .and_then(|stream| {
            let width = i32::try_from(stream.get("Width")?.as_i64()?).ok()?;
            let height = i32::try_from(stream.get("Height")?.as_i64()?).ok()?;
            (width > 0 && height > 0).then_some((width, height))
        })
        .or_else(|| row.width.zip(row.height).filter(|&(w, h)| w > 0 && h > 0))
}

fn hls_frame_rate(row: &emby_app::delivery::DeliverySource, video: Option<&Value>) -> Option<f32> {
    video
        .and_then(|stream| stream.get("AverageFrameRate")?.as_f64())
        .filter(|fps| *fps > 0.0)
        .map(|fps| fps as f32)
        .or_else(|| row.average_frame_rate.filter(|fps| *fps > 0.0))
}

pub(super) fn rewrite_hls_playlist_urls(
    content: &str,
    token: &str,
    media_source_id: Option<&str>,
) -> String {
    let media_source_query = media_source_id
        .filter(|value| !value.is_empty())
        .map(|value| format!("&MediaSourceId={}", urlencoding::encode(value)))
        .unwrap_or_default();
    content
        .lines()
        .map(|line| {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.contains("api_key=") {
                line.to_string()
            } else if is_hls_segment_reference(trimmed) && !trimmed.contains('/') {
                format!(
                    "{}{}",
                    append_hls_api_key(&format!("hls1/main/{trimmed}"), token),
                    media_source_query
                )
            } else if trimmed.contains('?') {
                format!("{line}&api_key={token}{media_source_query}")
            } else {
                format!("{line}?api_key={token}{media_source_query}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn is_hls_segment_reference(line: &str) -> bool {
    let path = line.split('?').next().unwrap_or(line).to_ascii_lowercase();
    path.ends_with(".ts") || path.ends_with(".aac") || path.ends_with(".m4s")
}

fn append_hls_api_key(url: &str, token: &str) -> String {
    if url.contains('?') {
        format!("{url}&api_key={token}")
    } else {
        format!("{url}?api_key={token}")
    }
}
