use super::*;
use crate::range::OUT_OF_RANGE_MESSAGE;

use serde_json::json;

#[tokio::test]
async fn file_and_bif_byte_ranges_match() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("index.bif");
    let bytes = b"abcdef";
    tokio::fs::write(&path, bytes).await?;
    let mime = "application/octet-stream";
    for (range, status, content_range, expected) in [
        (None, 200, None, "abcdef"),
        (Some("bytes=3-1"), 200, None, "abcdef"),
        (Some("bytes=0-5"), 206, Some("bytes 0-5/6"), "abcdef"),
        (Some("bytes=2-3"), 206, Some("bytes 2-3/6"), "cd"),
        (Some("bytes=4-"), 206, Some("bytes 4-5/6"), "ef"),
        (Some("bytes=6-"), 416, None, OUT_OF_RANGE_MESSAGE),
    ] {
        let mut headers = HeaderMap::new();
        if let Some(range) = range {
            headers.insert(header::RANGE, range.parse()?);
        }
        let file = serve_file_with_range(&path.to_string_lossy(), mime, headers.clone()).await;
        let bif = serve_bif_bytes(bytes.to_vec(), headers);
        assert_eq!(file.headers(), bif.headers());
        for response in [file, bif] {
            assert_eq!(response.status().as_u16(), status);
            let headers = response.headers();
            assert_eq!(
                headers
                    .get(header::CONTENT_RANGE)
                    .and_then(|v| v.to_str().ok()),
                content_range
            );
            if status == 416 {
                assert_eq!(headers[header::CONTENT_TYPE], "text/plain");
            } else {
                assert_eq!(headers[header::CONTENT_TYPE], mime);
                assert_eq!(headers[header::ACCEPT_RANGES], "bytes");
                assert_eq!(
                    headers[header::CONTENT_LENGTH].to_str()?.parse::<usize>()?,
                    expected.len()
                );
            }
            let body = axum::body::to_bytes(response.into_body(), 1024).await?;
            assert_eq!(&body[..], expected.as_bytes());
        }
    }
    Ok(())
}

fn hls_auth() -> AuthenticatedUser {
    AuthenticatedUser {
        user_id: uuid::Uuid::nil(),
        user_name: None,
        is_admin: false,
        is_api_key: false,
        device_id: "phone".into(),
        client_name: None,
        token: "token".into(),
        session_id: "client".into(),
    }
}

#[test]
fn master_routes_selected_subtitle_to_webvtt_only() -> ApiResult<()> {
    let auth = hls_auth();
    let row = emby_app::delivery::DeliverySource {
        id: 42,
        ..Default::default()
    };
    let mut q = StreamQuery {
        subtitle_stream_index: Some(3),
        play_session_id: Some("id&part".into()),
        ..Default::default()
    };
    let plan = PlaybackPlan::new(&TranscodeParams::default(), PlaybackOutput::Hls);
    let manifest =
        build_hls_master_playlist(&row, &auth, &q, &plan, &BitrateBudget::default(), None)?;
    assert!(manifest.contains("#EXT-X-MEDIA:TYPE=SUBTITLES"));
    assert!(manifest.contains("SUBTITLES=\"subs\""));
    assert!(
        manifest
            .contains("subtitles.m3u8?MediaSourceId=mediasource_42&CurrentSubtitleStreamIndex=3")
    );
    assert!(manifest.contains("PlaySessionId=id%26part"));
    assert!(
        manifest
            .lines()
            .any(|line| line.starts_with("main.m3u8?") && !line.contains("SubtitleStreamIndex"))
    );
    q.subtitle_stream_index = Some(-1);
    let disabled =
        build_hls_master_playlist(&row, &auth, &q, &plan, &BitrateBudget::default(), None)?;
    assert!(!disabled.contains("SUBTITLES"));
    Ok(())
}

#[test]
fn master_refreshes_and_direct_media_requests_share_the_same_session() {
    let auth = hls_auth();
    let master: StreamQuery = serde_urlencoded::from_str(
        "VideoCodec=AVC&AudioCodec=opus&MediaSourceId=version%202&DeviceId=%20phone%20\
             &VideoBitRate=999999&StartTimeTicks=300000000&VttTimestampMap=112500",
    )
    .unwrap();
    let direct: StreamQuery = serde_urlencoded::from_str(
        "MediaSourceId=version%202&AudioCodec=libopus&VideoBitRate=1000000\
             &StartTimeTicks=300000000&VttTimestampMap=112500",
    )
    .unwrap();
    let expected = hls_playback(&direct, &auth, 42).unwrap().session_id;
    assert!(expected.starts_with("implicit-"));
    for _ in 0..2 {
        let url = hls_media_playlist_url(&master, &auth, 42).unwrap();
        let query = url.strip_prefix("main.m3u8?").unwrap();
        let mut media: StreamQuery = serde_urlencoded::from_str(query).unwrap();
        assert_eq!(media.play_session_id.take().unwrap(), expected);
        assert_eq!(
            media.timing.hls_clock(),
            HlsClock::new(Some(30.0), Some(112_500))
        );
        assert_eq!(
            hls_playback(&media, &auth, 42).unwrap().session_id,
            expected
        );
        media.timing.vtt_timestamp_map = None;
        assert_ne!(
            hls_playback(&media, &auth, 42).unwrap().session_id,
            expected
        );
    }
}

#[test]
fn direct_hls_refreshes_share_only_the_same_normalized_playback() {
    let auth = hls_auth();
    let key = |item, device, query: &str| {
        let q: StreamQuery = serde_urlencoded::from_str(query).unwrap();
        hls_session_id(
            &q,
            &auth,
            item,
            device,
            &normalize_requested_video_codec(q.video_codec.as_deref(), "h264").unwrap(),
            &normalize_requested_audio_codec(q.audio_codec.as_deref(), "aac").unwrap(),
        )
    };
    let first = key(1, "phone", "MediaSourceId=a&VideoCodec=AVC");
    assert!(first.starts_with("implicit-"));
    assert_eq!(first, key(1, "phone", "VideoCodec=h264&MediaSourceId=a"));
    assert_eq!(first, key(1, "phone", "MediaSourceId=a&PlaySessionId="));
    assert_ne!(first, key(2, "phone", "MediaSourceId=a"));
    assert_ne!(first, key(1, "tv", "MediaSourceId=a"));
    assert_ne!(first, key(1, "phone", "MediaSourceId=b"));
    assert_ne!(
        first,
        key(1, "phone", "MediaSourceId=a&VideoBitRate=900000")
    );
    assert_ne!(first, key(1, "phone", "MediaSourceId=a&AudioStreamIndex=2"));
    for index in [-1, 3, 4] {
        assert_eq!(
            first,
            key(
                1,
                "phone",
                &format!("MediaSourceId=a&SubtitleStreamIndex={index}")
            )
        );
    }
    assert_eq!(key(1, "phone", "PlaySessionId=explicit"), "explicit");
}

#[test]
fn rewrite_hls_playlist_urls_prefixes_bare_segments() {
    let playlist = "#EXTM3U\n#EXTINF:3.0,\nabc_00000.ts\nnested/abc_00001.ts?x=1\n";
    let rewritten = rewrite_hls_playlist_urls(playlist, "tok", None);

    assert!(rewritten.contains("hls1/main/abc_00000.ts?api_key=tok"));
    assert!(rewritten.contains("nested/abc_00001.ts?x=1&api_key=tok"));
}

#[test]
fn segment_queries_preserve_the_selected_media_source() {
    for source in ["mediasource_42", "alternate + & version"] {
        let segment = rewrite_hls_playlist_urls("abc_00000.ts", "tok", Some(source));
        let (path, query) = segment.split_once('?').unwrap();
        assert_eq!(path, "hls1/main/abc_00000.ts");
        let parsed: StreamQuery = serde_urlencoded::from_str(query).unwrap();
        assert_eq!(parsed.media_source_id.as_deref(), Some(source));
    }
}

#[test]
fn rewrite_hls_playlist_urls_leaves_comments_and_existing_keys() {
    let playlist = "#EXTM3U\n#EXT-X-ENDLIST\nabc_00000.ts?api_key=old\n";
    let rewritten = rewrite_hls_playlist_urls(playlist, "tok", None);

    assert!(rewritten.contains("#EXT-X-ENDLIST"));
    assert!(rewritten.contains("abc_00000.ts?api_key=old"));
    assert!(!rewritten.contains("api_key=old&api_key=tok"));
}

#[test]
fn emby_bitrate_is_converted_from_bits_to_kilobits() {
    assert_eq!(bitrate_kbps(Some(500_000)), Some(500));
    assert_eq!(bitrate_kbps(Some(128_001)), Some(129));
    assert_eq!(bitrate_kbps(None), None);
}

#[test]
fn stream_extensions_select_http_mime_independently_of_muxer() {
    for (file, mime) in [
        ("stream.ts", "video/mp2t"),
        ("stream.mkv", "video/x-matroska"),
        ("stream.AAC", "audio/aac"),
        ("stream.M4A", "audio/mp4"),
    ] {
        let container = infer_stream_container(file, None);
        assert_eq!(container_to_mime(&container), mime);
    }
    assert_eq!(infer_stream_container("stream.bin", Some("ts")), "ts");
}

#[tokio::test]
async fn hls_subtitle_urls_serve_the_advertised_vtt_windows() {
    let runtime = Some(125_120_000);
    let manifest = hls_subtitle_playlist(SubtitlePlaylist {
        media_source_id: "source & 1",
        current_subtitle_stream_index: 3,
        subtitle_segment_length: 4,
        runtime_ticks: runtime,
        play_session_id: "session + 1",
        encoded_token: "token",
        ..Default::default()
    });
    let urls: Vec<_> = manifest
        .lines()
        .filter(|line| !line.starts_with('#'))
        .collect();
    assert_eq!(urls.len(), 4);
    let file = std::env::temp_dir().join(format!("linlang-{}.srt", uuid::Uuid::new_v4()));
    tokio::fs::write(
        &file,
        "1\n00:00:01,000 --> 00:00:04,000\nFirst\n\n\
             2\n00:00:03,500 --> 00:00:05,000\nAcross\n\n\
             3\n00:00:04,000 --> 00:00:08,000\nSecond\n\n\
             4\n00:00:12,001 --> 00:00:12,512\nLast\n\n\
             5\n00:00:12,512 --> 00:00:13,000\nOutside\n",
    )
    .await
    .unwrap();
    let expected = [
        vec!["First", "Across"],
        vec!["Across", "Second"],
        vec![],
        vec!["Last"],
    ];
    for (url, cues) in urls.into_iter().zip(expected) {
        let (file_name, query) = url
            .strip_prefix("hls1/subs/")
            .unwrap()
            .split_once('?')
            .unwrap();
        let parsed: StreamQuery = serde_urlencoded::from_str(query).unwrap();
        assert_eq!(parsed.current_subtitle_stream_index, Some(3));
        assert_eq!(parsed.media_source_id.as_deref(), Some("source & 1"));
        assert_eq!(parsed.play_session_id.as_deref(), Some("session + 1"));
        assert!(query.contains("api_key=token"));
        let window = subtitle_segment_window(
            file_name,
            parsed.subtitle_segment_length.unwrap(),
            runtime,
            parsed.timing.hls_clock(),
        )
        .unwrap();
        let response = subtitles::serve_subtitle_file(file.to_str().unwrap(), window, true).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/vtt; charset=utf-8"
        );
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        assert!(text.starts_with("WEBVTT\nX-TIMESTAMP-MAP=MPEGTS:0,LOCAL:00:00:00.000\n\n"));
        let actual: Vec<_> = text
            .split("\n\n")
            .filter(|block| block.contains("-->"))
            .filter_map(|block| block.lines().last())
            .collect();
        assert_eq!(actual, cues);
        if cues.contains(&"Across") {
            assert!(text.contains("00:00:03.500 --> 00:00:05.000"));
        }
    }
    for missing in ["4.vtt", "18446744073709551615.vtt"] {
        assert!(subtitle_segment_window(missing, 4, runtime, HlsClock::default()).is_none());
    }
    tokio::fs::remove_file(file).await.unwrap();
}

#[test]
fn hls_subtitle_seek_advertises_the_remaining_windows_and_their_clock() {
    let timing: StreamTiming = serde_urlencoded::from_str("StartTimeTicks=300000000").unwrap();
    let manifest = hls_subtitle_playlist(SubtitlePlaylist {
        media_source_id: "source",
        subtitle_segment_length: 3,
        runtime_ticks: Some(345_000_000),
        clock: timing.hls_clock(),
        ..Default::default()
    });
    assert_eq!(manifest.matches("#EXTINF:").count(), 2);
    assert!(manifest.contains("#EXTINF:1.5,"));
    assert_eq!(
        manifest
            .matches("VttTimestampMap=2700000&StartTimeTicks=300000000")
            .count(),
        2
    );
}

#[test]
fn hls_subtitle_manifest_includes_source_and_positive_segment_lengths() {
    assert_eq!(
        hls_subtitle_playlist(SubtitlePlaylist {
            media_source_id: "mediasource_42",
            current_subtitle_stream_index: 3,
            subtitle_segment_length: 6,
            runtime_ticks: Some(125_120_000),
            manifest_subtitles: "vtt",
            play_session_id: "play-session",
            ..Default::default()
        }),
        "#EXTM3U\n\
             #EXT-X-TARGETDURATION:6\n\
             #EXT-X-VERSION:3\n\
             #EXT-X-MEDIA-SEQUENCE:0\n\
             #EXT-X-PLAYLIST-TYPE:VOD\n\
             #EXTINF:6,\n\
             hls1/subs/0.vtt?PlaySessionId=play-session&VttTimestampMap=0&CurrentSubtitleStreamIndex=3&SubtitleSegmentLength=6&MediaSourceId=mediasource_42\n\
             #EXTINF:6,\n\
             hls1/subs/1.vtt?PlaySessionId=play-session&VttTimestampMap=0&CurrentSubtitleStreamIndex=3&SubtitleSegmentLength=6&MediaSourceId=mediasource_42\n\
             #EXTINF:0.512,\n\
             hls1/subs/2.vtt?PlaySessionId=play-session&VttTimestampMap=0&CurrentSubtitleStreamIndex=3&SubtitleSegmentLength=6&MediaSourceId=mediasource_42\n\
             #EXT-X-ENDLIST\n"
    );
}

#[test]
fn hls_subtitle_manifest_uses_direct_relative_stream_for_non_positive_lengths() {
    assert_eq!(
        hls_subtitle_playlist(SubtitlePlaylist {
            media_source_id: "mediasource_42",
            current_subtitle_stream_index: 3,
            subtitle_segment_length: -1,
            runtime_ticks: Some(15_725_120_000),
            manifest_subtitles: "vtt",
            clock: HlsClock::new(None, Some(112_500)),
            ..Default::default()
        }),
        "#EXTM3U\n\
             #EXT-X-TARGETDURATION:1573\n\
             #EXT-X-VERSION:3\n\
             #EXT-X-MEDIA-SEQUENCE:0\n\
             #EXT-X-PLAYLIST-TYPE:VOD\n\
             #EXTINF:1573,\n\
             mediasource_42/Subtitles/3/Stream.vtt?AddVttTimeMap=true&VttTimestampMap=112500\n\
             #EXT-X-ENDLIST\n"
    );
    assert_eq!(hls_subtitle_duration_text(12_500_000), "1.25");

    let with_token = hls_subtitle_playlist(SubtitlePlaylist {
        media_source_id: "mediasource_42",
        current_subtitle_stream_index: 3,
        subtitle_segment_length: 0,
        runtime_ticks: Some(15_725_120_000),
        manifest_subtitles: "vtt",
        encoded_token: "tok123",
        clock: HlsClock::new(None, Some(112_500)),
        ..Default::default()
    });
    assert!(with_token.contains(
        "mediasource_42/Subtitles/3/Stream.vtt?AddVttTimeMap=true&VttTimestampMap=112500&api_key=tok123"
    ));

    let head_missing = missing_hls_subtitle_segment_response(false);
    assert_eq!(head_missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        head_missing.headers()[header::CONTENT_LENGTH],
        MISSING_HLS_SUBTITLE_SEGMENT_ERROR.len().to_string()
    );
}

#[test]
fn hls_subtitle_manifest_prefers_the_selected_media_source_duration() {
    let sources = json!([
        {"Id":"legacy-primary","RunTimeTicks":15_725_120_000i64},
        {"Id":"alternate-source","RunTimeTicks":42i64}
    ]);
    assert_eq!(
        selected_media_source_runtime_ticks(subtitles::selected_media_source(
            &sources,
            "mediasource_14",
            "mediasource_14",
        )),
        Some(15_725_120_000)
    );
    assert_eq!(
        selected_media_source_runtime_ticks(subtitles::selected_media_source(
            &sources,
            "mediasource_14",
            "alternate-source",
        )),
        Some(42)
    );
}

#[test]
fn hls_direct_stream_codecs_match_emby_h264_and_hevc_samples() {
    assert_eq!(
        hls_h264_codec("High", Some(51)).as_deref(),
        Some("avc1.640033")
    );
    assert_eq!(
        hls_h264_codec("Main", Some(30)).as_deref(),
        Some("avc1.4d001e")
    );
    assert_eq!(hls_stream_level(&json!({"Level": 41.0})), Some(41));
    assert_eq!(hls_hevc_codec("Main").as_deref(), Some("hvc1.1.4.L126.B0"));
    assert_eq!(
        hls_hevc_codec("Main 10").as_deref(),
        Some("hvc1.2.4.L150.B0")
    );
}

#[test]
fn hls_direct_stream_attributes_only_emit_complete_supported_codec_sets() {
    let row = emby_app::delivery::DeliverySource {
        id: 42,
        width: Some(3840),
        height: Some(2160),
        average_frame_rate: Some(24.0),
        media_streams: json!([
            {"Index":0,"Type":"Video","Codec":"hevc","Profile":"Main 10","ColorTransfer":"smpte2084"},
            {"Index":1,"Type":"Audio","Codec":"aac","Profile":"LC"},
            {"Index":3,"Type":"aUdIo","Codec":"dts","Profile":"DTS-HD MA"},
            {"Index":5,"Type":"Video","Codec":"h264","Profile":"High","Level":41,
             "Width":1280,"Height":720,"AverageFrameRate":30,"BitRate":2500000}
        ]),
        ..Default::default()
    };
    let playlist = |video_stream_index, audio_stream_index| {
        let mut q = StreamQuery {
            video_codec: Some("copy".into()),
            audio_codec: Some("copy".into()),
            video_stream_index,
            audio_stream_index,
            ..Default::default()
        };
        let (plan, budget) =
            plan_stream_query_bitrates(&mut q, &row, "copy", "copy", PlaybackOutput::Hls, None)
                .unwrap();
        build_hls_master_playlist(&row, &hls_auth(), &q, &plan, &budget, None).unwrap()
    };
    let primary = playlist(None, None);
    assert!(primary.contains(r#",VIDEO-RANGE=PQ,CODECS="hvc1.2.4.L150.B0,mp4a.40.2""#));
    assert!(!playlist(None, Some(3)).contains("CODECS="));
    assert!(!playlist(None, Some(99)).contains("CODECS="));
    let selected = playlist(Some(5), Some(1));
    assert!(selected.contains(r#"CODECS="avc1.640029,mp4a.40.2""#));
    assert!(!selected.contains("VIDEO-RANGE=PQ"));
    assert!(selected.contains("RESOLUTION=1280x720,FRAME-RATE=30.000"));
    assert!(selected.contains("BANDWIDTH=2500000,"));
    assert!(selected.contains("VideoStreamIndex=5&AudioStreamIndex=1"));
}

#[test]
fn hls_master_playlist_uses_planned_track_bandwidth_and_copy_plan_for_pq_and_codecs() {
    let row = emby_app::delivery::DeliverySource {
        id: 42,
        width: Some(3840),
        height: Some(2160),
        average_frame_rate: Some(24.0),
        media_sources: json!([{"Bitrate": 5_000_000u64}]),
        media_streams: json!([
            {
                "Index": 0, "Type": "Video", "Codec": "hevc", "Profile": "Main 10",
                "ColorTransfer": "smpte2084", "BitRate": 3_500_000u64
            },
            {
                "Index": 1, "Type": "Audio", "Codec": "aac", "Profile": "LC",
                "BitRate": 192_000u64
            },
            {
                "Index": 2, "Type": "Audio", "Codec": "dts", "Profile": "DTS-HD MA",
                "BitRate": 1_500_000u64
            }
        ]),
        ..Default::default()
    };

    // 1. Copy video + encode audio (3.5M HEVC HDR10 + 128k AAC under 4M cap):
    //    preserves VIDEO-RANGE=PQ, omits source CODECS (audio is encoded), and
    //    sums copied video + encoded audio into BANDWIDTH=3628000.
    let mut copy_v_q = StreamQuery {
        video_codec: Some("copy".into()),
        audio_codec: Some("aac".into()),
        audio_stream_index: Some(2),
        ..Default::default()
    };
    let (copy_v_plan, copy_v_budget) = plan_stream_query_bitrates(
        &mut copy_v_q,
        &row,
        "copy",
        "aac",
        PlaybackOutput::Hls,
        Some(4_000_000),
    )
    .unwrap();
    let copy_v_manifest = build_hls_master_playlist(
        &row,
        &hls_auth(),
        &copy_v_q,
        &copy_v_plan,
        &copy_v_budget,
        Some(4_000_000),
    )
    .unwrap();
    assert!(
        copy_v_manifest.contains("BANDWIDTH=3628000,"),
        "{copy_v_manifest}"
    );
    assert!(
        copy_v_manifest.contains(",VIDEO-RANGE=PQ"),
        "{copy_v_manifest}"
    );
    assert!(!copy_v_manifest.contains("CODECS="), "{copy_v_manifest}");

    // 2. Encode video + copy audio (192k AAC copied under 4M cap -> 3.808M video):
    //    omits VIDEO-RANGE=PQ and CODECS (video is re-encoded), sums 3.808M + 192k = 4M.
    let mut encode_v_q = StreamQuery {
        video_codec: Some("h264".into()),
        audio_codec: Some("copy".into()),
        audio_stream_index: Some(1),
        ..Default::default()
    };
    let (encode_v_plan, encode_v_budget) = plan_stream_query_bitrates(
        &mut encode_v_q,
        &row,
        "h264",
        "copy",
        PlaybackOutput::Hls,
        Some(4_000_000),
    )
    .unwrap();
    let encode_v_manifest = build_hls_master_playlist(
        &row,
        &hls_auth(),
        &encode_v_q,
        &encode_v_plan,
        &encode_v_budget,
        Some(4_000_000),
    )
    .unwrap();
    assert!(
        encode_v_manifest.contains("BANDWIDTH=4000000,"),
        "{encode_v_manifest}"
    );
    assert!(
        !encode_v_manifest.contains("VIDEO-RANGE=PQ"),
        "{encode_v_manifest}"
    );
    assert!(
        !encode_v_manifest.contains("CODECS="),
        "{encode_v_manifest}"
    );
}

#[test]
fn explicit_stream_index_validation_checks_probed_inventory_and_preserves_none() {
    use emby_app::streaming::{TrackInventory, validate_explicit_stream_indices};

    let streams = json!([
        {"Index": 0, "Type": "Video", "Codec": "h264"},
        {"Index": 1, "Type": "Audio", "Codec": "aac"},
        {"Index": 2, "Type": "Subtitle", "Codec": "srt"}
    ]);
    let probed_row = emby_app::delivery::DeliverySource {
        path: Some("/media/movie.mkv".into()),
        video_codec: Some("h264".into()),
        audio_codec: Some("aac".into()),
        media_streams: streams.clone(),
        media_sources: json!([{
            "Path": "/media/movie.mkv",
            "Size": 1024,
            "MediaStreams": streams,
        }]),
        ..Default::default()
    };

    // Valid explicit indices and omitted (None) indices succeed.
    assert!(validate_source_stream_indices(&probed_row, &StreamQuery::default()).is_ok());
    assert!(
        validate_source_stream_indices(
            &probed_row,
            &StreamQuery {
                video_stream_index: Some(0),
                audio_stream_index: Some(1),
                ..Default::default()
            }
        )
        .is_ok()
    );

    // Mismatched type or out-of-range explicit index fails with ValidationError.
    for (vi, ai) in [
        (Some(1), None),
        (Some(99), None),
        (None, Some(0)),
        (None, Some(2)),
        (None, Some(99)),
    ] {
        assert!(
            matches!(
                validate_explicit_stream_indices(
                    TrackInventory::AudioVideo,
                    &probed_row.media_streams,
                    vi,
                    ai,
                ),
                Err(emby_app::AppError::ValidationError(_))
            ),
            "expected ValidationError for video={vi:?}, audio={ai:?}"
        );
    }

    // Absent track class and Unknown inventory stay permissive.
    assert!(
        validate_explicit_stream_indices(
            TrackInventory::AudioOnly,
            &probed_row.media_streams,
            Some(99),
            Some(1),
        )
        .is_ok()
    );
    assert!(
        validate_explicit_stream_indices(
            TrackInventory::VideoOnly,
            &probed_row.media_streams,
            Some(0),
            Some(99),
        )
        .is_ok()
    );
    assert!(
        validate_explicit_stream_indices(
            TrackInventory::Unknown,
            &probed_row.media_streams,
            Some(99),
            Some(99),
        )
        .is_ok()
    );
}

#[test]
fn progressive_copy_checks_the_selected_audio_codec() -> ApiResult<()> {
    let tracks = json!([
        {"Type": "Video", "Index": 0, "Codec": "vp9"},
        {"Type": "Audio", "Index": 1, "Codec": "aac"},
        {"Type": "Audio", "Index": 2, "Codec": "opus"}
    ]);
    let row = emby_app::delivery::DeliverySource {
        path: Some("/movie.mkv".into()),
        video_codec: Some("vp9".into()),
        audio_codec: Some("aac".into()),
        media_sources: json!([{"Path":"/movie.mkv","Size":1000,"MediaStreams":tracks}]),
        media_streams: tracks,
        ..Default::default()
    };
    let mut q = StreamQuery {
        video_codec: Some("copy".into()),
        audio_codec: Some("copy".into()),
        ..Default::default()
    };
    assert_eq!(
        q.progressive_codecs(&row, "webm")?,
        ("copy".into(), "libopus".into())
    );
    q.audio_stream_index = Some(2);
    assert_eq!(
        q.progressive_codecs(&row, "webm")?,
        ("copy".into(), "copy".into())
    );
    let changed = emby_app::delivery::DeliverySource {
        target: Some("/replacement.mkv".into()),
        ..row
    };
    assert_eq!(
        q.progressive_codecs(&changed, "webm")?,
        ("vp9".into(), "libopus".into())
    );
    Ok(())
}

#[test]
fn ffmpeg_container_and_codec_normalization_handles_extensions_lists_and_casing() {
    assert_eq!(
        normalize_requested_video_codec(Some("H264,HEVC"), "copy").unwrap(),
        "h264"
    );
    assert_eq!(
        normalize_requested_video_codec(Some("avc,hevc"), "copy").unwrap(),
        "h264"
    );
    assert_eq!(
        normalize_requested_audio_codec(Some("opus,aac"), "copy").unwrap(),
        "libopus"
    );
    assert_eq!(
        normalize_requested_audio_codec(Some("Vorbis"), "copy").unwrap(),
        "libvorbis"
    );
    assert_eq!(
        normalize_requested_audio_codec(Some("AAC,MP3"), "copy").unwrap(),
        "aac"
    );
    assert!(normalize_requested_video_codec(Some("h264_nvenc"), "h264").is_err());
    assert!(normalize_requested_audio_codec(Some("pcm_s16le"), "aac").is_err());
    assert_eq!(validate_progressive_container(".MP4").unwrap(), "mp4");
    assert!(validate_progressive_container("tee").is_err());
}

#[test]
fn effective_stream_device_id_ignores_untrusted_query_and_binds_deviceless_api_key_to_session() {
    let session_auth = hls_auth();
    assert_eq!(effective_stream_device_id(&session_auth), "phone");
    let spoofed_query: StreamQuery =
        serde_urlencoded::from_str("DeviceId=spoofed-device&VideoCodec=h264").unwrap();
    let url = hls_media_playlist_url(&spoofed_query, &session_auth, 42).unwrap();
    assert!(url.contains("DeviceId=phone"), "url: {url}");
    assert!(!url.contains("spoofed-device"), "url: {url}");

    let api_key_auth = AuthenticatedUser {
        is_api_key: true,
        device_id: "unknown".into(),
        session_id: "api-key-session-123".into(),
        ..session_auth
    };
    // Untrusted query ?DeviceId= must NEVER alter transcode ownership.
    assert_eq!(
        effective_stream_device_id(&api_key_auth),
        "api-key-session-123"
    );
    let api_query: StreamQuery =
        serde_urlencoded::from_str("DeviceId=web-player&VideoCodec=h264").unwrap();
    let api_url = hls_media_playlist_url(&api_query, &api_key_auth, 42).unwrap();
    assert!(
        !api_url.contains("DeviceId=web-player"),
        "spoofed query DeviceId must not be propagated into main.m3u8 URL: {api_url}"
    );
}

#[test]
fn stream_query_validation_normalizes_auto_indices_and_preserves_disabled_subtitle() {
    let mut valid = StreamQuery {
        video_stream_index: Some(-1),
        audio_stream_index: Some(-1),
        subtitle_stream_index: Some(-1),
        max_width: Some(1920),
        max_height: Some(1080),
        video_bit_rate: Some(4_000_000),
        audio_bit_rate: Some(128_000),
        audio_channels: Some(2),
        audio_sample_rate: Some(48_000),
        ..Default::default()
    };
    validate_and_normalize_stream_query(&mut valid).unwrap();
    assert_eq!(valid.video_stream_index, None);
    assert_eq!(valid.audio_stream_index, None);
    assert_eq!(
        valid.subtitle_stream_index,
        Some(-1),
        "SubtitleStreamIndex=-1 means disabled and must be preserved"
    );

    for bad in [
        StreamQuery {
            video_stream_index: Some(-2),
            ..Default::default()
        },
        StreamQuery {
            audio_stream_index: Some(-2),
            ..Default::default()
        },
        StreamQuery {
            subtitle_stream_index: Some(-2),
            ..Default::default()
        },
        StreamQuery {
            max_width: Some(1),
            ..Default::default()
        },
        StreamQuery {
            max_height: Some(0),
            ..Default::default()
        },
        StreamQuery {
            video_bit_rate: Some(0),
            ..Default::default()
        },
        StreamQuery {
            audio_bit_rate: Some(0),
            ..Default::default()
        },
        StreamQuery {
            audio_channels: Some(0),
            ..Default::default()
        },
        StreamQuery {
            audio_channels: Some(64),
            ..Default::default()
        },
        StreamQuery {
            audio_sample_rate: Some(1_000),
            ..Default::default()
        },
    ] {
        let mut q = bad;
        assert!(validate_and_normalize_stream_query(&mut q).is_err());
    }

    for blocked_url in [
        "ftp://evil.example/file.mkv",
        "http://169.254.169.254/latest/meta-data/",
        "http://metadata.google.internal/computeMetadata/v1/",
        "https://user:secret@cdn.example/video.mkv",
    ] {
        let bad_remote = emby_app::delivery::DeliverySource {
            target: Some(blocked_url.into()),
            ..Default::default()
        };
        assert!(
            validate_transcode_source_path(&bad_remote, blocked_url).is_err(),
            "blocked remote URL must be rejected before spawning FFmpeg: {blocked_url}"
        );
    }
    let ok_remote = emby_app::delivery::DeliverySource {
        target: Some("https://cdn.example/video.mkv".into()),
        ..Default::default()
    };
    assert!(validate_transcode_source_path(&ok_remote, "https://cdn.example/video.mkv").is_ok());
}

#[test]
fn streaming_remote_bitrate_budget_and_mkv_missing_video_bitrate_enforcement() {
    // I8(b): 4 Mbps cap with 12M video + 320k audio requested -> deducts 320k audio
    // so encoded video is capped at 3680k with strict VBV ceiling enabled.
    let q = StreamQuery {
        video_bit_rate: Some(12_000_000),
        audio_bit_rate: Some(320_000),
        ..Default::default()
    };
    let row = emby_app::delivery::DeliverySource {
        media_sources: json!([{"Bitrate": 20_000_000u64}]),
        ..Default::default()
    };
    assert_eq!(source_bitrate_bps(&row), Some(20_000_000));

    let mut encode_params = emby_app::streaming::TranscodeParams {
        video_codec: Some("h264".into()),
        audio_codec: Some("aac".into()),
        ..Default::default()
    };
    let budget = apply_remote_bitrate_budget(
        &mut encode_params,
        &row,
        &q,
        PlaybackOutput::Hls,
        Some(4_000_000),
    )
    .unwrap();
    assert_eq!(budget.encoded_video_bps, Some(3_680_000));
    assert_eq!(budget.encoded_audio_bps, Some(320_000));
    assert_eq!(encode_params.video_bitrate, Some(3_680));
    assert_eq!(encode_params.audio_bitrate, Some(320));
    assert!(encode_params.enforce_video_bitrate_ceiling);

    // Unbounded query under 4 Mbps cap deducts default 128k audio -> 3872k video.
    let mut unbounded_params = emby_app::streaming::TranscodeParams {
        video_codec: Some("h264".into()),
        audio_codec: Some("aac".into()),
        ..Default::default()
    };
    apply_remote_bitrate_budget(
        &mut unbounded_params,
        &row,
        &StreamQuery::default(),
        PlaybackOutput::Hls,
        Some(4_000_000),
    )
    .unwrap();
    assert_eq!(unbounded_params.video_bitrate, Some(3_872));
    assert_eq!(unbounded_params.audio_bitrate, Some(128));
    assert!(unbounded_params.enforce_video_bitrate_ceiling);

    // I8(a): 5 Mbps total / 3.5 Mbps video + 1.5 Mbps DTS under 4 Mbps cap:
    // video copy + encoded AAC MUST succeed (3.5M + 128k <= 4M).
    let five_mbps_row = emby_app::delivery::DeliverySource {
        media_sources: json!([{"Bitrate": 5_000_000u64}]),
        media_streams: json!([
            {"Type": "Video", "Index": 0, "Codec": "h264", "BitRate": 3_500_000u64},
            {"Type": "Audio", "Index": 1, "Codec": "dts", "BitRate": 1_500_000u64}
        ]),
        ..Default::default()
    };
    let mut copy_v_encode_a = emby_app::streaming::TranscodeParams {
        video_codec: Some("copy".into()),
        audio_codec: Some("aac".into()),
        ..Default::default()
    };
    assert!(
        apply_remote_bitrate_budget(
            &mut copy_v_encode_a,
            &five_mbps_row,
            &StreamQuery::default(),
            PlaybackOutput::Hls,
            Some(4_000_000),
        )
        .is_ok()
    );
    assert_eq!(copy_v_encode_a.audio_bitrate, Some(128));

    // Copying 20 Mbps video under 4 Mbps cap is rejected, allowed under 25 Mbps cap.
    let mut copy_over = emby_app::streaming::TranscodeParams {
        video_codec: Some("copy".into()),
        audio_codec: Some("aac".into()),
        ..Default::default()
    };
    assert!(
        apply_remote_bitrate_budget(
            &mut copy_over,
            &row,
            &StreamQuery::default(),
            PlaybackOutput::Hls,
            Some(4_000_000),
        )
        .is_err()
    );
    assert!(
        apply_remote_bitrate_budget(
            &mut copy_over,
            &row,
            &StreamQuery::default(),
            PlaybackOutput::Hls,
            Some(25_000_000),
        )
        .is_ok()
    );

    // I8(c): Video encode + copied 4.5 Mbps TrueHD under 4 Mbps cap is rejected.
    let truehd_row = emby_app::delivery::DeliverySource {
        media_sources: json!([{"Bitrate": 25_000_000u64}]),
        media_streams: json!([
            {"Type": "Video", "Index": 0, "Codec": "h264", "BitRate": 20_500_000u64},
            {"Type": "Audio", "Index": 1, "Codec": "truehd", "BitRate": 4_500_000u64}
        ]),
        ..Default::default()
    };
    let mut encode_v_copy_a = emby_app::streaming::TranscodeParams {
        video_codec: Some("h264".into()),
        audio_codec: Some("copy".into()),
        ..Default::default()
    };
    assert!(
        apply_remote_bitrate_budget(
            &mut encode_v_copy_a,
            &truehd_row,
            &StreamQuery::default(),
            PlaybackOutput::Hls,
            Some(4_000_000),
        )
        .is_err()
    );

    // C6.3a: 44 Mbps MKV omitting Video BitRate (audio-only 384 kbps tag) MUST
    // fall through to size/duration estimate instead of summing to 384 kbps.
    let mkv_missing_vbr = emby_app::delivery::DeliverySource {
        size: Some(5_500_000_000),
        run_time_ticks: Some(1_000 * 10_000_000),
        media_streams: json!([
            {"Type": "Video", "Index": 0, "Codec": "h264"},
            {"Type": "Audio", "Index": 1, "Codec": "ac3", "BitRate": 384_000u64}
        ]),
        ..Default::default()
    };
    assert_eq!(source_bitrate_bps(&mkv_missing_vbr), Some(44_000_000));
}

#[tokio::test]
async fn deviceless_api_key_transcode_start_stop_and_non_admin_cancel_share_ownership() {
    let root =
        std::env::temp_dir().join(format!("linlang-deviceless-key-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&root).await.unwrap();
    let config = emby_core::config::AppConfig {
        database_url: "postgres://localhost/unused".into(),
        database_max_connections: 1,
        server_host: "127.0.0.1".into(),
        server_port: 0,
        ffmpeg_path: "/bin/true".into(),
        ffprobe_path: "/bin/true".into(),
        transcode_dir: root.clone(),
        cache_dir: root.clone(),
        config_dir: root.clone(),
        data_dir: root.clone(),
        server_id: "deviceless-key-test".into(),
        web_dir: None,
    };
    let app_state = emby_app::runtime::ServiceFactory::isolated(config).unwrap();
    app_state.db.close().await;
    let wiring = app_state.isolated_wiring();
    let tm = wiring.transcode_manager.clone();
    let services = wiring.finish();

    let user_id = uuid::Uuid::new_v4();
    let key_auth = AuthenticatedUser {
        user_id,
        user_name: Some("alice".into()),
        is_admin: false,
        is_api_key: true,
        device_id: "unknown".into(),
        client_name: None,
        token: "k1".into(),
        session_id: "api-key-owner-1".into(),
    };
    let other_key_auth = AuthenticatedUser {
        session_id: "api-key-owner-2".into(),
        token: "k2".into(),
        ..key_auth.clone()
    };

    let owner_device = effective_stream_device_id(&key_auth).to_owned();
    assert_eq!(owner_device, "api-key-owner-1");

    let mut handle = tm
        .start_hls_for(
            emby_app::streaming::TranscodeParams::default(),
            emby_app::streaming::HlsStartTarget {
                session_id: "ps-key-1".into(),
                auth_session_id: key_auth.session_id.clone(),
                device_id: owner_device.clone(),
                item_id: "42".into(),
                user_id: user_id.to_string(),
            },
            emby_core::hls::HlsRequestMetadata::default(),
        )
        .await
        .unwrap();
    let _ = handle
        .outcome_rx
        .wait_for(|outcome| outcome.is_finished())
        .await;
    assert!(tm.has_hls_session("ps-key-1"));
    assert!(
        tm.active_play_method(
            Some("ps-key-1"),
            key_auth.stream_owner_device_id(),
            Some("42")
        )
        .is_some()
    );

    // Another device-less API key for the same user MUST NOT cancel key 1's session.
    assert!(
        services
            .streams
            .execution
            .cancel(&other_key_auth, Some("ps-key-1"), None)
            .await
            .is_err()
    );
    assert!(tm.has_hls_session("ps-key-1"));

    // Key 1 cancels its own session cleanly as non-admin.
    services
        .streams
        .execution
        .cancel(&key_auth, Some("ps-key-1"), None)
        .await
        .unwrap();
    assert!(!tm.has_hls_session("ps-key-1"));

    let _ = tokio::fs::remove_dir_all(&root).await;
}

#[tokio::test]
async fn build_transcode_params_keeps_logical_input_distinct_from_canonical_execution_path() {
    let root = std::env::temp_dir().join(format!("linlang-symlink-i10-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&root).await.unwrap();
    let config = emby_core::config::AppConfig {
        database_url: "postgres://localhost/unused".into(),
        database_max_connections: 1,
        server_host: "127.0.0.1".into(),
        server_port: 0,
        ffmpeg_path: "/bin/true".into(),
        ffprobe_path: "/bin/true".into(),
        transcode_dir: root.clone(),
        cache_dir: root.clone(),
        config_dir: root.clone(),
        data_dir: root.clone(),
        server_id: "i10-test".into(),
        web_dir: None,
    };
    let app_state = emby_app::runtime::ServiceFactory::isolated(config).unwrap();
    app_state.db.close().await;
    let wiring = app_state.isolated_wiring();
    let services = wiring.finish();
    services
        .encoders
        .seed_defaults("V-E-libx264", app_state.authorization.global_cache_epoch())
        .unwrap();

    let logical = "/media/library/symlink.mkv";
    let canonical = "/mnt/storage/real/movie.mkv";
    let streams = json!([{"Type": "Audio", "Index": 0, "Codec": "aac"}]);
    let row = emby_app::delivery::DeliverySource {
        path: Some(logical.into()),
        audio_codec: Some("aac".into()),
        media_streams: streams.clone(),
        media_sources: json!([{"Path": logical, "Size": 4096, "MediaStreams": streams}]),
        ..Default::default()
    };
    let params = build_transcode_params(
        &services.streams,
        &row,
        logical.into(),
        canonical.into(),
        &StreamQuery::default(),
        "h264".into(),
        "aac".into(),
        "hls".into(),
        Some(3),
        Some("ps-symlink".into()),
    )
    .await
    .unwrap();
    assert_eq!(params.input, canonical);
    assert_eq!(params.logical_input(), logical);
    assert_eq!(
        params.tracks,
        emby_app::streaming::TrackInventory::AudioOnly,
        "logical_input must match probe Path even when execution input is canonicalized"
    );

    let _ = tokio::fs::remove_dir_all(&root).await;
}

mod hls;
