use super::*;
#[test]
fn legacy_playback_info_not_found_message_matches_emby() {
    let message = legacy_playback_info_not_found_message("189809");
    assert_eq!(message, "找不到文件 “/MediaInfo/PlaybackInfo/189809” 。");
    // `str::len` reports UTF-8 bytes. The fixed Chinese prefix and
    // punctuation make this reference response 56 bytes long.
    assert_eq!(message.len(), 56);
}

#[test]
fn playback_info_get_ignores_post_only_capability_query_values() {
    let query: PlaybackInfoGetQuery = serde_urlencoded::from_str(
        "MediaSourceId=source&EnableDirectPlay=wat&EnableDirectStream=wat&EnableTranscoding=wat",
    )
    .expect("GET query should ignore post-only capability values");

    assert_eq!(query.media_source_id.as_deref(), Some("source"));
}

#[test]
fn playback_info_post_parses_capability_query_values() {
    let query: PlaybackInfoPostQuery = serde_urlencoded::from_str(
        "MediaSourceId=source&EnableDirectPlay=true&EnableDirectStream=false&EnableTranscoding=true",
    )
    .expect("POST query should parse capability values");
    let query: PlaybackInfoQuery = query.into();

    assert_eq!(query.media_source_id.as_deref(), Some("source"));
    assert_eq!(query.enable_direct_play, Some(true));
    assert_eq!(query.enable_direct_stream, Some(false));
    assert_eq!(query.enable_transcoding, Some(true));
}

#[test]
fn playback_info_post_body_overrides_equivalent_query_values() {
    let mut query = PlaybackInfoQuery {
        user_id: Some("query-user".into()),
        media_source_id: Some("query-source".into()),
        audio_stream_index: Some(1),
        subtitle_stream_index: Some(2),
        ..Default::default()
    };
    merge_post_body(
        &mut query,
        PlaybackInfoRequestBody {
            user_id: Some("body-user".into()),
            media_source_id: Some("body-source".into()),
            audio_stream_index: Some(3),
            subtitle_stream_index: Some(4),
            ..Default::default()
        },
    );

    assert_eq!(query.user_id.as_deref(), Some("body-user"));
    assert_eq!(query.media_source_id.as_deref(), Some("body-source"));
    assert!(query.media_source_id_from_body);
    assert_eq!(query.audio_stream_index, Some(3));
    assert_eq!(query.subtitle_stream_index, Some(4));
}

#[test]
fn playback_info_post_accepts_json_numeric_stream_fields() {
    let request: PlaybackInfoRequestBody = serde_json::from_value(json!({
        "StartTimeTicks": 12_345_678_901i64,
        "AudioStreamIndex": 99,
        "SubtitleStreamIndex": "2",
        "MaxStreamingBitrate": "8000000",
        "IsPlayback": true,
    }))
    .expect("numeric PlaybackInfo body should deserialize");

    assert_eq!(request.start_time_ticks, Some(12_345_678_901));
    assert_eq!(request.audio_stream_index, Some(99));
    assert_eq!(request.subtitle_stream_index, Some(2));
    assert_eq!(request.max_streaming_bitrate, Some(8_000_000));
    assert_eq!(request.is_playback, Some(true));
}

#[test]
fn playback_info_post_ignores_non_json_or_malformed_bodies() {
    let headers = HeaderMap::new();
    let (request, body) = parse_playback_info_request(&headers, br#"{"MediaSourceId":"source"}"#);
    assert_eq!(request.media_source_id, None);
    assert_eq!(body, Value::Null);

    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
    let (request, body) = parse_playback_info_request(&headers, br#"{"MediaSourceId":"source"}"#);
    assert_eq!(request.media_source_id.as_deref(), Some("source"));
    assert_eq!(body["MediaSourceId"], "source");

    let (request, body) = parse_playback_info_request(&headers, b"{");
    assert_eq!(request.media_source_id, None);
    assert_eq!(body, Value::Null);
}

#[test]
fn playback_info_post_treats_empty_numeric_strings_as_missing() {
    let request: PlaybackInfoRequestBody = serde_json::from_value(json!({
        "AudioStreamIndex": "",
        "SubtitleStreamIndex": null,
    }))
    .expect("empty optional stream values should deserialize");

    assert_eq!(request.audio_stream_index, None);
    assert_eq!(request.subtitle_stream_index, None);
    assert_eq!(request.max_streaming_bitrate, None);
}

#[test]
fn live_stream_id_requires_a_non_empty_query_value() {
    for query in [None, Some("LiveStreamId="), Some("other=value")] {
        let error = require_live_stream_id(query).expect_err("missing ID must fail");
        match error {
            ApiError::PlainText { status, message } => {
                assert_eq!(status, StatusCode::BAD_REQUEST);
                assert_eq!(message, "Value cannot be null. (Parameter 'id')");
            }
            other => panic!("expected plain-text error, got {other:?}"),
        }
    }
    assert!(require_live_stream_id(Some("livestreamid=unknown")).is_ok());
}

#[test]
fn bitrate_test_size_matches_emby_query_parsing() {
    assert_eq!(parse_bitrate_test_size(None).unwrap(), 102_400);
    assert_eq!(parse_bitrate_test_size(Some("Size=")).unwrap(), 102_400);
    assert_eq!(parse_bitrate_test_size(Some("size=13")).unwrap(), 13);

    let negative = parse_bitrate_test_size(Some("Size=-1")).unwrap_err();
    match negative {
        ApiError::PlainText { status, message } => {
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
            assert_eq!(message, "Arithmetic operation resulted in an overflow.");
        }
        other => panic!("expected plain-text error, got {other:?}"),
    }

    let malformed = parse_bitrate_test_size(Some("Size=13&size=99")).unwrap_err();
    match malformed {
        ApiError::PlainText { status, message } => {
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
            assert_eq!(
                message,
                "The input string '13,99' was not in a correct format."
            );
        }
        other => panic!("expected plain-text error, got {other:?}"),
    }

    assert_eq!(
        parse_bitrate_test_size(Some("Size=100000000")).unwrap(),
        100_000_000
    );
    assert!(matches!(
        parse_bitrate_test_size(Some("Size=100000001")),
        Err(ApiError::ValidationError(_))
    ));
    assert!(matches!(
        parse_bitrate_test_size(Some("Size=9223372036854775807")),
        Err(ApiError::ValidationError(_))
    ));
}

#[test]
fn playback_info_post_forgiving_field_parsing_preserves_valid_fields_and_normalizes_empty_ids() {
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
    let payload = json!({
        "UserId": "   ",
        "MediaSourceId": "",
        "StartTimeTicks": 123456.0,
        "AudioStreamIndex": "2.0",
        "SubtitleStreamIndex": -1,
        "MaxStreamingBitrate": "not-a-number",
        "EnableDirectPlay": "false",
        "EnableDirectStream": "true",
        "EnableTranscoding": 123,
        "IsPlayback": "TRUE",
        "DeviceProfile": {
            "MaxStreamingBitrate": 8_000_000.0,
            "DirectPlayProfiles": [
                {
                    "Type": "Video",
                    "Container": "mp4, webm",
                    "VideoCodec": "h264,vp9",
                    "AudioCodec": "aac,opus"
                }
            ]
        }
    });
    let (request, _) = parse_playback_info_request(&headers, payload.to_string().as_bytes());
    assert_eq!(request.user_id, None);
    assert_eq!(request.media_source_id, None);
    assert_eq!(request.start_time_ticks, Some(123_456));
    assert_eq!(request.audio_stream_index, Some(2));
    assert_eq!(request.subtitle_stream_index, Some(-1));
    assert_eq!(request.max_streaming_bitrate, None);
    assert_eq!(request.enable_direct_play, Some(false));
    assert_eq!(request.enable_direct_stream, Some(true));
    assert_eq!(request.enable_transcoding, None);
    assert_eq!(request.is_playback, Some(true));

    let mut query = PlaybackInfoQuery::default();
    merge_post_body(&mut query, request);
    assert!(!query.media_source_id_from_body);
    assert_eq!(query.max_streaming_bitrate, Some(8_000_000));
    let profile = query
        .device_profile
        .expect("DeviceProfile must be preserved");
    assert_eq!(profile.direct_play_profiles.len(), 1);
    assert_eq!(
        profile.direct_play_profiles[0].containers,
        vec!["mp4", "webm"]
    );
    assert_eq!(
        profile.direct_play_profiles[0].video_codecs,
        vec!["h264", "vp9"]
    );
    assert_eq!(
        profile.direct_play_profiles[0].audio_codecs,
        vec!["aac", "opus"]
    );
}
