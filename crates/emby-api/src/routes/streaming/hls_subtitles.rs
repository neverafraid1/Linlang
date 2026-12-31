use super::*;

const MIN_SUBTITLE_SEGMENT_LENGTH_SECS: i32 = 2;
const MAX_HLS_SUBTITLE_SEGMENTS: u64 = 10_000;
const MAX_HLS_SUBTITLE_PLAYLIST_BYTES: usize = 2 * 1024 * 1024;
const MAX_SUBTITLE_PLAY_SESSION_ID_BYTES: usize = 256;
const MAX_SUBTITLE_MEDIA_SOURCE_ID_BYTES: usize = 256;

fn normalize_manifest_subtitles(raw: &str) -> ApiResult<&'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok("vtt");
    }
    match trimmed.to_ascii_lowercase().as_str() {
        "vtt" => Ok("vtt"),
        "webvtt" => Ok("webvtt"),
        "srt" => Ok("srt"),
        "subrip" => Ok("subrip"),
        "ass" => Ok("ass"),
        "ssa" => Ok("ssa"),
        _ => Err(ApiError::ValidationError(format!(
            "Unsupported ManifestSubtitles format: {trimmed}"
        ))),
    }
}

pub(super) async fn hls_subtitles_playlist(
    State(state): State<crate::state::SubtitleState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(timing): Query<StreamTiming>,
    RawQuery(raw_query): RawQuery,
) -> Response {
    let segment_length = match crate::query::parse_emby_optional_i32_query_parameter(
        raw_query.as_deref(),
        "SubtitleSegmentLength",
    ) {
        Ok(length) => length.unwrap_or_default(),
        Err(error) => return error.into_response(),
    };
    let current_subtitle_stream_index = match crate::query::parse_emby_optional_i32_query_parameter(
        raw_query.as_deref(),
        "CurrentSubtitleStreamIndex",
    ) {
        Ok(index) => index.unwrap_or_default(),
        Err(error) => return error.into_response(),
    };
    let Some(media_source_id) =
        crate::query::parse_emby_string_query_parameter(raw_query.as_deref(), "MediaSourceId")
            .filter(|value| !value.is_empty())
    else {
        return plain_streaming_error(OBJECT_REFERENCE_NOT_SET);
    };
    let (_, row, _) = match resolve_streaming_item(
        state.catalog_access(),
        &auth,
        &id,
        Some(media_source_id.as_str()),
        MediaSourceProjection::Tracks,
    )
    .await
    {
        Ok(item) => item,
        Err(response) => return response,
    };
    let Some(source) = subtitles::match_media_source(&row.media_sources, row.id, &media_source_id)
    else {
        return plain_streaming_error(OBJECT_REFERENCE_NOT_SET);
    };
    let manifest_subtitles =
        crate::query::parse_emby_string_query_parameter(raw_query.as_deref(), "ManifestSubtitles")
            .unwrap_or_default();
    let play_session_id =
        crate::query::parse_emby_string_query_parameter(raw_query.as_deref(), "PlaySessionId")
            .unwrap_or_default();
    let playlist = match build_hls_subtitle_playlist(SubtitlePlaylist {
        media_source_id: &media_source_id,
        current_subtitle_stream_index,
        subtitle_segment_length: segment_length,
        runtime_ticks: selected_media_source_runtime_ticks(source).or(row.run_time_ticks),
        manifest_subtitles: &manifest_subtitles,
        play_session_id: &play_session_id,
        encoded_token: &query_token(&auth),
        clock: timing.hls_clock(),
    }) {
        Ok(playlist) => playlist,
        Err(error) => return error.into_response(),
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/vnd.apple.mpegurl")
        .body(Body::from(playlist))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

#[derive(Default)]
pub(super) struct SubtitlePlaylist<'a> {
    pub(super) media_source_id: &'a str,
    pub(super) current_subtitle_stream_index: i32,
    pub(super) subtitle_segment_length: i32,
    pub(super) runtime_ticks: Option<i64>,
    pub(super) manifest_subtitles: &'a str,
    pub(super) play_session_id: &'a str,
    pub(super) encoded_token: &'a str,
    pub(super) clock: HlsClock,
}

#[cfg(test)]
pub(super) fn hls_subtitle_playlist(request: SubtitlePlaylist<'_>) -> String {
    build_hls_subtitle_playlist(request)
        .unwrap_or_else(|error| panic!("unexpected subtitle playlist validation failure: {error}"))
}

pub(super) fn validate_subtitle_identity(
    media_source_id: &str,
    play_session_id: &str,
) -> ApiResult<()> {
    if play_session_id.len() > MAX_SUBTITLE_PLAY_SESSION_ID_BYTES {
        return Err(ApiError::ValidationError(format!(
            "PlaySessionId exceeds {MAX_SUBTITLE_PLAY_SESSION_ID_BYTES} bytes"
        )));
    }
    if media_source_id.len() > MAX_SUBTITLE_MEDIA_SOURCE_ID_BYTES {
        return Err(ApiError::ValidationError(format!(
            "MediaSourceId exceeds {MAX_SUBTITLE_MEDIA_SOURCE_ID_BYTES} bytes"
        )));
    }
    Ok(())
}

pub(super) fn build_hls_subtitle_playlist(request: SubtitlePlaylist<'_>) -> ApiResult<String> {
    const TICKS_PER_SECOND: i64 = 10_000_000;
    let SubtitlePlaylist {
        media_source_id,
        current_subtitle_stream_index,
        subtitle_segment_length,
        runtime_ticks,
        manifest_subtitles,
        play_session_id,
        encoded_token,
        clock,
    } = request;
    validate_subtitle_identity(media_source_id, play_session_id)?;
    let manifest_format = normalize_manifest_subtitles(manifest_subtitles)?;
    let start_ticks = (clock.local_ms as i64).saturating_mul(10_000);
    let runtime_ticks = runtime_ticks
        .unwrap_or_default()
        .saturating_sub(start_ticks)
        .max(0);
    let mut timing_query = format!("VttTimestampMap={}", clock.mpegts);
    if start_ticks > 0 {
        timing_query.push_str(&format!("&StartTimeTicks={start_ticks}"));
    }

    if subtitle_segment_length <= 0 {
        let duration = runtime_ticks.saturating_add(TICKS_PER_SECOND - 1) / TICKS_PER_SECOND;
        let mut direct_query = format!("AddVttTimeMap=true&{timing_query}");
        if !encoded_token.is_empty() {
            direct_query.push_str("&api_key=");
            direct_query.push_str(encoded_token);
        }
        let encoded_source_id = urlencoding::encode(media_source_id);
        return Ok(format!(
            "#EXTM3U\n\
             #EXT-X-TARGETDURATION:{duration}\n\
             #EXT-X-VERSION:3\n\
             #EXT-X-MEDIA-SEQUENCE:0\n\
             #EXT-X-PLAYLIST-TYPE:VOD\n\
             #EXTINF:{duration},\n\
             {encoded_source_id}/Subtitles/{current_subtitle_stream_index}/Stream.{manifest_format}?{direct_query}\n\
             #EXT-X-ENDLIST\n"
        ));
    }

    if subtitle_segment_length < MIN_SUBTITLE_SEGMENT_LENGTH_SECS {
        return Err(ApiError::ValidationError(format!(
            "SubtitleSegmentLength must be at least {MIN_SUBTITLE_SEGMENT_LENGTH_SECS} seconds"
        )));
    }

    let segment_ticks = i64::from(subtitle_segment_length).saturating_mul(TICKS_PER_SECOND);
    let segment_count = if runtime_ticks == 0 {
        0u64
    } else {
        let ticks = runtime_ticks as u128;
        let seg = segment_ticks as u128;
        u64::try_from(ticks.saturating_add(seg - 1) / seg).unwrap_or(u64::MAX)
    };
    if segment_count > MAX_HLS_SUBTITLE_SEGMENTS {
        return Err(ApiError::ValidationError(format!(
            "Subtitle playlist exceeds maximum of {MAX_HLS_SUBTITLE_SEGMENTS} segments"
        )));
    }

    // Each segment URL must be independently usable, including on a
    // different connection from the original manifest request.
    let mut segment_query = format!(
        "PlaySessionId={}&{timing_query}&CurrentSubtitleStreamIndex={current_subtitle_stream_index}&SubtitleSegmentLength={subtitle_segment_length}&MediaSourceId={}",
        urlencoding::encode(play_session_id),
        urlencoding::encode(media_source_id),
    );
    if !encoded_token.is_empty() {
        segment_query.push_str("&api_key=");
        segment_query.push_str(encoded_token);
    }

    // Check total byte budget BEFORE allocating the playlist string so crafted
    // parameters cannot cause unbounded heap growth.
    let per_segment_upper_bound = 64usize
        .checked_add(segment_query.len())
        .ok_or_else(|| ApiError::ValidationError("Subtitle playlist size overflow".into()))?;
    let estimated_bytes = usize::try_from(segment_count)
        .ok()
        .and_then(|count| count.checked_mul(per_segment_upper_bound))
        .and_then(|entries| entries.checked_add(256))
        .ok_or_else(|| ApiError::ValidationError("Subtitle playlist exceeds size limit".into()))?;
    if estimated_bytes > MAX_HLS_SUBTITLE_PLAYLIST_BYTES {
        return Err(ApiError::ValidationError(format!(
            "Subtitle playlist exceeds {MAX_HLS_SUBTITLE_PLAYLIST_BYTES}-byte limit"
        )));
    }

    let mut playlist = String::with_capacity(estimated_bytes.min(MAX_HLS_SUBTITLE_PLAYLIST_BYTES));
    playlist.push_str(&format!(
        "#EXTM3U\n\
         #EXT-X-TARGETDURATION:{subtitle_segment_length}\n\
         #EXT-X-VERSION:3\n\
         #EXT-X-MEDIA-SEQUENCE:0\n\
         #EXT-X-PLAYLIST-TYPE:VOD\n"
    ));
    let mut remaining_ticks = runtime_ticks;
    let mut segment_index = 0_u64;
    while remaining_ticks > 0 {
        let duration_ticks = remaining_ticks.min(segment_ticks);
        playlist.push_str(&format!(
            "#EXTINF:{},\n\
             hls1/subs/{segment_index}.vtt?{segment_query}\n",
            hls_subtitle_duration_text(duration_ticks),
        ));
        remaining_ticks -= duration_ticks;
        segment_index += 1;
    }
    playlist.push_str("#EXT-X-ENDLIST\n");
    Ok(playlist)
}

pub(super) fn hls_subtitle_duration_text(ticks: i64) -> String {
    const TICKS_PER_SECOND: i64 = 10_000_000;
    let ticks = ticks.max(0);
    let whole_seconds = ticks / TICKS_PER_SECOND;
    let fractional_ticks = ticks % TICKS_PER_SECOND;
    if fractional_ticks == 0 {
        return whole_seconds.to_string();
    }
    let fractional = format!("{fractional_ticks:07}");
    format!("{whole_seconds}.{}", fractional.trim_end_matches('0'))
}

/// HLS subtitle manifests are bound to a concrete source. A library item's
/// cached duration can predate a probe, while the selected media source holds
/// the current duration used by Emby's HLS manifest generator.
pub(super) fn selected_media_source_runtime_ticks(source: Option<&Value>) -> Option<i64> {
    source
        .and_then(|s| s.get("RunTimeTicks")?.as_i64())
        .filter(|ticks| *ticks >= 0)
}

pub(super) fn subtitle_segment_window(
    segment_file: &str,
    length: i32,
    runtime_ticks: Option<i64>,
    clock: HlsClock,
) -> Option<SubtitleRequest> {
    let (index, extension) = split_hls_segment_file(segment_file)?;
    if !extension.eq_ignore_ascii_case("vtt") {
        return None;
    }
    SubtitleRequest::segment(index.parse().ok()?, length, runtime_ticks?, clock)
}

pub(super) async fn serve_hls_subtitle_segment(
    state: &crate::state::SubtitleState,
    auth: &AuthenticatedUser,
    id: &str,
    segment_file: &str,
    q: &StreamQuery,
    include_body: bool,
) -> Response {
    let Some(length) = q
        .subtitle_segment_length
        .filter(|length| *length >= MIN_SUBTITLE_SEGMENT_LENGTH_SECS)
    else {
        return ApiError::ValidationError(format!(
            "SubtitleSegmentLength must be at least {MIN_SUBTITLE_SEGMENT_LENGTH_SECS} seconds"
        ))
        .into_response();
    };
    let source = q.media_source_id.as_deref();
    let (_, row, _) = match resolve_streaming_item(
        state.catalog_access(),
        auth,
        id,
        source,
        MediaSourceProjection::Tracks,
    )
    .await
    {
        Ok(item) => item,
        Err(response) => return response,
    };
    let primary = format!("mediasource_{}", row.id);
    let source =
        subtitles::selected_media_source(&row.media_sources, &primary, source.unwrap_or(&primary));
    let runtime = selected_media_source_runtime_ticks(source).or(row.run_time_ticks);
    let Some(window) = subtitle_segment_window(segment_file, length, runtime, q.timing.hls_clock())
    else {
        return missing_hls_subtitle_segment_response(include_body);
    };
    let index = q
        .current_subtitle_stream_index
        .or(q.subtitle_stream_index)
        .unwrap_or_default();
    let response =
        subtitles::serve_resolved_subtitle(state, &row, source, index, window, include_body).await;
    if response.status() == StatusCode::NOT_FOUND {
        return missing_hls_subtitle_segment_response(include_body);
    }
    response
}

#[cfg(test)]
mod playlist_bounds_tests {
    use super::*;

    #[test]
    fn subtitle_playlist_enforces_play_session_segment_length_size_and_format_allowlist() {
        // 1. Oversized PlaySessionId rejected before allocation.
        let huge_session = "a".repeat(MAX_SUBTITLE_PLAY_SESSION_ID_BYTES + 1);
        assert!(matches!(
            build_hls_subtitle_playlist(SubtitlePlaylist {
                media_source_id: "mediasource_42",
                subtitle_segment_length: 6,
                runtime_ticks: Some(60_000_000_000),
                play_session_id: &huge_session,
                ..Default::default()
            }),
            Err(ApiError::ValidationError(_))
        ));

        // 2. SubtitleSegmentLength = 1 rejected (< 2s minimum).
        assert!(matches!(
            build_hls_subtitle_playlist(SubtitlePlaylist {
                media_source_id: "mediasource_42",
                subtitle_segment_length: 1,
                runtime_ticks: Some(60_000_000_000),
                ..Default::default()
            }),
            Err(ApiError::ValidationError(_))
        ));

        // 3. Excessive segment count rejected before allocation.
        let huge_runtime = (MAX_HLS_SUBTITLE_SEGMENTS as i64 + 5) * 2 * 10_000_000;
        assert!(matches!(
            build_hls_subtitle_playlist(SubtitlePlaylist {
                media_source_id: "mediasource_42",
                subtitle_segment_length: 2,
                runtime_ticks: Some(huge_runtime),
                ..Default::default()
            }),
            Err(ApiError::ValidationError(_))
        ));

        // 4. Total byte budget exceeded rejected before allocation even when
        //    segment_count <= MAX_HLS_SUBTITLE_SEGMENTS.
        let max_session = "s".repeat(MAX_SUBTITLE_PLAY_SESSION_ID_BYTES);
        let long_token = "t".repeat(256);
        assert!(matches!(
            build_hls_subtitle_playlist(SubtitlePlaylist {
                media_source_id: "mediasource_42",
                subtitle_segment_length: 2,
                runtime_ticks: Some(8_000 * 2 * 10_000_000),
                play_session_id: &max_session,
                encoded_token: &long_token,
                ..Default::default()
            }),
            Err(ApiError::ValidationError(_))
        ));

        // 5. ManifestSubtitles allowlist rejects M3U8/header injection and unknown formats.
        for bad in ["vtt\n#EXT-X-KEY:METHOD=AES-128", "../evil", "html", "js"] {
            assert!(
                matches!(
                    build_hls_subtitle_playlist(SubtitlePlaylist {
                        media_source_id: "mediasource_42",
                        subtitle_segment_length: 0,
                        runtime_ticks: Some(10_000_000),
                        manifest_subtitles: bad,
                        ..Default::default()
                    }),
                    Err(ApiError::ValidationError(_))
                ),
                "expected ManifestSubtitles={bad:?} to be rejected"
            );
        }

        // 6. Valid allowlisted formats (case-insensitive) succeed and normalize cleanly.
        for (raw, expected) in [
            ("", "vtt"),
            ("VTT", "vtt"),
            ("webvtt", "webvtt"),
            ("SRT", "srt"),
            ("subrip", "subrip"),
            ("ASS", "ass"),
            ("ssa", "ssa"),
        ] {
            let playlist = build_hls_subtitle_playlist(SubtitlePlaylist {
                media_source_id: "mediasource_42",
                current_subtitle_stream_index: 3,
                subtitle_segment_length: 0,
                runtime_ticks: Some(10_000_000),
                manifest_subtitles: raw,
                ..Default::default()
            })
            .unwrap();
            assert!(
                playlist.contains(&format!("mediasource_42/Subtitles/3/Stream.{expected}?")),
                "expected Stream.{expected} in {playlist}"
            );
        }
    }
}
