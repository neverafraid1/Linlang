use super::*;

#[test]
fn playback_info_advertises_only_deliverable_subtitle_formats() {
    for (codec, path, expected) in [
        ("ttml", None, None),
        ("sami", None, None),
        ("hdmv_pgs_subtitle", None, None),
        ("mov_text", None, Some("srt")),
        ("webvtt", None, Some("vtt")),
        ("ass", None, Some("ass")),
        ("ttml", Some("original.ttml"), Some("ttml")),
        ("sami", Some("original.smi"), Some("smi")),
        ("srt", Some("original.unknown"), None),
    ] {
        let mut stream = MediaStream {
            codec: Some(codec.into()),
            path: path.map(str::to_owned),
            is_external: path.is_some(),
            supports_external_stream: true,
            ..Default::default()
        };
        configure_subtitle_delivery(&mut stream, "1", "source", "", true);
        assert_eq!(stream.supports_external_stream, expected.is_some());
        assert_eq!(
            stream.delivery_url,
            expected.map(|ext| format!("/Videos/1/source/Subtitles/0/0/Stream.{ext}"))
        );
    }
}

#[test]
fn playback_info_suppresses_embedded_delivery_url_when_extraction_disabled() {
    let mut embedded = MediaStream {
        codec: Some("subrip".into()),
        is_external: false,
        supports_external_stream: true,
        ..Default::default()
    };
    configure_subtitle_delivery(&mut embedded, "1", "source", "tok", false);
    assert!(!embedded.supports_external_stream);
    assert_eq!(embedded.delivery_url, None);
    assert_eq!(
        embedded.delivery_method,
        Some(emby_dto::enums::SubtitleDeliveryMethod::Embed)
    );

    let mut external = MediaStream {
        codec: Some("ass".into()),
        path: Some("/media/movie.zh.ass".into()),
        is_external: true,
        supports_external_stream: false,
        ..Default::default()
    };
    configure_subtitle_delivery(&mut external, "1", "source", "tok", false);
    assert!(external.supports_external_stream);
    assert_eq!(
        external.delivery_url.as_deref(),
        Some("/Videos/1/source/Subtitles/0/0/Stream.ass?api_key=tok")
    );
    assert_eq!(
        external.delivery_method,
        Some(emby_dto::enums::SubtitleDeliveryMethod::External)
    );
}

#[test]
fn embedded_extraction_guard_rejects_clouddrive_mounts_and_302_direct_link_rules() {
    let dl_cfg = emby_playback::direct_link::DirectLinkConfig {
        enabled: true,
        resolver_url: "http://127.0.0.1:8097/resolve".into(),
        library_ids: vec![7],
        path_prefixes: vec!["/CloudNAS".into()],
        ..Default::default()
    }
    .sanitized();
    assert!(dl_cfg.manages_subtitle_path(Some(7), "/CloudNAS/115/Movie.mkv"));
    assert!(!dl_cfg.manages_subtitle_path(Some(8), "/CloudNAS/115/Movie.mkv"));
    assert!(!dl_cfg.manages_subtitle_path(Some(7), "/local/Movie.mkv"));

    // Unscoped `WanOnly` 302 rules must NOT treat every local disk path as
    // 302-managed, whereas unscoped `All` or explicitly scoped `WanOnly` does.
    let unscoped_wan = emby_playback::direct_link::DirectLinkConfig {
        enabled: true,
        resolver_url: "http://127.0.0.1:8097/resolve".into(),
        network_policy: emby_dto::admin::DirectLinkNetworkPolicy::WanOnly,
        ..Default::default()
    }
    .sanitized();
    assert!(!unscoped_wan.manages_subtitle_path(Some(1), "/srv/local/Movie.mkv"));
    let unscoped_all = emby_playback::direct_link::DirectLinkConfig {
        network_policy: emby_dto::admin::DirectLinkNetworkPolicy::All,
        ..unscoped_wan
    };
    assert!(unscoped_all.manages_subtitle_path(Some(1), "/srv/local/Movie.mkv"));
}

#[test]
fn only_embedded_subtitles_need_the_mount_guard() {
    let mut source = MediaSourceInfo::default();
    assert!(!needs_embedded_subtitle_check(&source));
    source.media_streams.push(MediaStream {
        stream_type: Some(MediaStreamType::Audio),
        ..Default::default()
    });
    assert!(!needs_embedded_subtitle_check(&source));
    source.media_streams.push(MediaStream {
        stream_type: Some(MediaStreamType::Subtitle),
        codec: Some("srt".into()),
        is_external: true,
        ..Default::default()
    });
    assert!(!needs_embedded_subtitle_check(&source));
    source.media_streams[1].is_external = false;
    source.media_streams[1].path = Some("movie.srt".into());
    assert!(needs_embedded_subtitle_check(&source));
    let mut explicit_internal = source.media_streams[1].clone();
    configure_subtitle_delivery(&mut explicit_internal, "1", "source", "", false);
    assert!(explicit_internal.delivery_url.is_none());
    source.media_streams[1].path = Some("movie.mkv".into());
    assert!(needs_embedded_subtitle_check(&source));
    let mut embedded = source.media_streams[1].clone();
    configure_subtitle_delivery(&mut embedded, "1", "source", "", false);
    assert!(embedded.delivery_url.is_none());
    let mut allowed = source.media_streams[1].clone();
    configure_subtitle_delivery(&mut allowed, "1", "source", "", true);
    assert!(
        allowed
            .delivery_url
            .as_deref()
            .is_some_and(|url| url.ends_with("/Stream.srt"))
    );
    source.media_streams[1].path = None;
    source.media_streams[1].is_external_url = Some(true);
    source.media_streams[1].delivery_url = Some("https://example.invalid/movie.srt".into());
    assert!(!needs_embedded_subtitle_check(&source));
    source.media_streams[1].delivery_url = None;
    assert!(needs_embedded_subtitle_check(&source));
    source.media_streams[1].codec = Some("hdmv_pgs_subtitle".into());
    assert!(!needs_embedded_subtitle_check(&source));
}

#[tokio::test]
async fn clouddrive_subtitle_guard_fails_closed_on_cold_error() {
    let cd = emby_clouddrive::CloudDriveService::new(Default::default());
    // 1. Unconfigured CloudDrive2 -> allows local embedded subtitle extraction.
    assert_eq!(
        cd.is_managed_media_path("/srv/local/Movie.mkv").await,
        Ok(false)
    );

    // 2. Configured CloudDrive2 with unreachable gRPC on cold start (no prior mounts):
    //    must fail closed (`true`) rather than pulling multi-GB files over FUSE.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_port = listener.local_addr().unwrap().port();
    drop(listener);
    let cd_cfg = emby_clouddrive::CloudDriveConfig {
        cloud_drive_url: format!("http://127.0.0.1:{closed_port}"),
        api_token: "tok".into(),
        ..Default::default()
    };
    cd.reconfigure(cd_cfg);
    let (c1, c2) = tokio::join!(
        cd.is_managed_media_path("/CloudNAS/115/Movie.mkv"),
        cd.is_managed_media_path("/CloudNAS/115/Other.mkv"),
    );
    assert_eq!(
        (c1, c2),
        (Ok(true), Ok(true)),
        "cold-boot CD2 error must fail closed"
    );
}

#[test]
fn transcoding_url_maps_only_audio_tracks_of_the_selected_source() {
    let query = PlaybackInfoQuery {
        audio_stream_index: Some(0),
        ..Default::default()
    };
    let mut source = MediaSourceInfo {
        default_audio_stream_index: Some(4),
        media_streams: vec![
            MediaStream {
                stream_type: Some(MediaStreamType::Video),
                index: 0,
                ..Default::default()
            },
            MediaStream {
                stream_type: Some(MediaStreamType::Audio),
                index: 2,
                ..Default::default()
            },
            MediaStream {
                stream_type: Some(MediaStreamType::Audio),
                index: 4,
                is_default: true,
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let audio_index = |source: &MediaSourceInfo, requested| {
        use emby_playback::track_selection::{EffectiveTrackPreferences, select_default_tracks};
        select_default_tracks(
            &source.media_streams,
            source.path.as_deref(),
            &EffectiveTrackPreferences::resolve(&Default::default(), &json!({})),
            &Default::default(),
            requested,
            None,
        )
        .audio_index
    };
    let url_for = |source: &MediaSourceInfo| {
        build_transcoding_url(
            "1",
            "device",
            "source",
            "session",
            "",
            &query,
            source.run_time_ticks,
            audio_index(source, query.audio_stream_index),
            None,
            "h264",
            "aac",
            query.max_streaming_bitrate,
        )
    };
    let url = url_for(&source);
    assert!(url.contains("AudioStreamIndex=4"));
    assert!(!url.contains("AudioStreamIndex=0"));
    assert_eq!(audio_index(&source, Some(2)), Some(2));
    source.media_streams[2].is_default = false;
    assert!(url_for(&source).contains("AudioStreamIndex=2"));
    source.media_streams.clear();
    assert!(!url_for(&source).contains("AudioStreamIndex="));

    let disabled_sub_url = build_transcoding_url(
        "1",
        "device",
        "source",
        "session",
        "",
        &PlaybackInfoQuery {
            subtitle_stream_index: Some(-1),
            ..Default::default()
        },
        None,
        Some(2),
        Some(-1),
        "h264",
        "aac",
        None,
    );
    assert!(!disabled_sub_url.contains("SubtitleStreamIndex="));

    let clamped_start_url = build_transcoding_url(
        "1",
        "device",
        "source",
        "session",
        "",
        &PlaybackInfoQuery {
            start_time_ticks: Some(120_000_000),
            ..Default::default()
        },
        Some(100_000_000),
        None,
        None,
        "h264",
        "aac",
        None,
    );
    assert!(!clamped_start_url.contains("StartTimeTicks="));

    let valid_start_url = build_transcoding_url(
        "1",
        "device",
        "source",
        "session",
        "",
        &PlaybackInfoQuery {
            start_time_ticks: Some(50_000_000),
            ..Default::default()
        },
        Some(100_000_000),
        None,
        None,
        "h264",
        "aac",
        None,
    );
    assert!(valid_start_url.contains("StartTimeTicks=50000000"));
}

#[test]
fn playback_urls_are_derived_from_this_request() {
    let query = PlaybackInfoQuery::default();
    let ctx = PlaybackSourceConfigContext {
        fallback_item_id: "1",
        device_id: "device",
        play_session_id: "current",
        token: "new",
        query: &query,
        enable_subtitle_extraction: false,
        allow_direct_play: true,
        allow_direct_stream: true,
        allow_transcoding: true,
        video_transcoding_allowed: true,
        audio_transcoding_allowed: true,
        remuxing_allowed: true,
        effective_max_bitrate: None,
    };
    let mut source = MediaSourceInfo {
        direct_stream_url: Some("/obsolete".into()),
        transcoding_url: Some("/obsolete".into()),
        video_type: Some("VideoFile".into()),
        read_at_native_framerate: true,
        supports_direct_stream: true,
        supports_transcoding: true,
        ..Default::default()
    };
    configure_media_source_for_playback(
        &mut source,
        &ctx,
        false,
        emby_playback::track_selection::SelectedTracks {
            audio_index: Some(2),
            subtitle_index: None,
        },
    );
    let value = json!(source);
    for key in ["DirectStreamUrl", "TranscodingUrl"] {
        let url = value[key].as_str().unwrap();
        assert!(url.contains("PlaySessionId=current") && url.contains("api_key=new"));
    }
    assert_eq!(value["ItemId"], "1");
    assert_eq!(value["ReadAtNativeFramerate"], false);
    assert!(value.get("VideoType").is_none());
}

#[test]
fn device_profile_selects_direct_play_audio_only_transcode_or_full_transcode() {
    let browser_profile = PlaybackDeviceProfileInfo {
        max_streaming_bitrate: None,
        direct_play_profiles: vec![DirectPlayProfile {
            media_type: Some("Video".into()),
            containers: vec!["mp4".into(), "webm".into()],
            video_codecs: vec!["h264".into(), "vp9".into()],
            audio_codecs: vec!["aac".into(), "opus".into()],
        }],
    };
    let make_source =
        |container: &str, vcodec: &str, acodec: &str, total_br: i32, video_br: i32| {
            MediaSourceInfo {
                container: Some(container.into()),
                bitrate: Some(total_br),
                supports_direct_play: true,
                supports_direct_stream: true,
                supports_transcoding: true,
                media_streams: vec![
                    MediaStream {
                        stream_type: Some(MediaStreamType::Video),
                        index: 0,
                        codec: Some(vcodec.into()),
                        bit_rate: Some(video_br),
                        ..Default::default()
                    },
                    MediaStream {
                        stream_type: Some(MediaStreamType::Audio),
                        index: 1,
                        codec: Some(acodec.into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }
        };

    // 1. Browser playing H.264 + DTS MKV -> audio-only transcode (VideoCodec=copy&AudioCodec=aac).
    let query = PlaybackInfoQuery {
        device_profile: Some(browser_profile.clone()),
        ..Default::default()
    };
    let ctx = PlaybackSourceConfigContext {
        fallback_item_id: "10",
        play_session_id: "ps",
        device_id: "browser",
        token: "tok",
        query: &query,
        enable_subtitle_extraction: false,
        allow_direct_play: true,
        allow_direct_stream: true,
        allow_transcoding: true,
        video_transcoding_allowed: false,
        audio_transcoding_allowed: true,
        remuxing_allowed: true,
        effective_max_bitrate: None,
    };
    let mut h264_dts = make_source("mkv", "h264", "dts", 6_000_000, 4_500_000);
    configure_media_source_for_playback(
        &mut h264_dts,
        &ctx,
        false,
        emby_playback::track_selection::SelectedTracks {
            audio_index: Some(1),
            subtitle_index: None,
        },
    );
    assert!(!h264_dts.supports_direct_play);
    assert!(!h264_dts.supports_direct_stream);
    assert!(h264_dts.supports_transcoding);
    let url = h264_dts.transcoding_url.as_deref().unwrap();
    assert!(url.contains("VideoCodec=copy"), "{url}");
    assert!(url.contains("AudioCodec=aac"), "{url}");

    // 2. Empty DirectPlayProfiles list must NOT be treated as "supports nothing".
    let empty_profile_query = PlaybackInfoQuery {
        device_profile: Some(PlaybackDeviceProfileInfo::default()),
        ..Default::default()
    };
    let empty_ctx = PlaybackSourceConfigContext {
        query: &empty_profile_query,
        ..ctx
    };
    let mut direct_ok = make_source("mkv", "hevc", "dts", 6_000_000, 4_500_000);
    configure_media_source_for_playback(
        &mut direct_ok,
        &empty_ctx,
        false,
        emby_playback::track_selection::SelectedTracks {
            audio_index: Some(1),
            subtitle_index: None,
        },
    );
    assert!(direct_ok.supports_direct_play);
    assert!(direct_ok.supports_direct_stream);

    // 3. Exceeding max bitrate with EnableVideoPlaybackTranscoding=false MUST disallow
    //    the stream instead of advertising VideoCodec=copy.
    let limited_ctx = PlaybackSourceConfigContext {
        video_transcoding_allowed: false,
        effective_max_bitrate: Some(4_000_000),
        ..empty_ctx
    };
    let mut over_budget = make_source("mp4", "h264", "aac", 12_000_000, 11_000_000);
    let plan = configure_media_source_for_playback(
        &mut over_budget,
        &limited_ctx,
        false,
        emby_playback::track_selection::SelectedTracks {
            audio_index: Some(1),
            subtitle_index: None,
        },
    );
    assert!(!over_budget.supports_direct_play);
    assert!(!over_budget.supports_direct_stream);
    assert!(!over_budget.supports_transcoding);
    assert!(over_budget.transcoding_url.is_none());
    assert!(plan.blocked_by_rate_limit);

    // 4. Remote bitrate cap picks min positive across client, user, and server limits.
    assert_eq!(
        effective_max_bitrate(Some(10_000_000), false, 4_000_000, 2_000_000),
        Some(10_000_000)
    );
    assert_eq!(
        effective_max_bitrate(Some(10_000_000), true, 4_000_000, 6_000_000),
        Some(4_000_000)
    );
    assert_eq!(
        effective_max_bitrate(None, true, 0, 3_000_000),
        Some(3_000_000)
    );
    assert_eq!(
        effective_max_bitrate(Some(2_000_000), true, 4_000_000, 3_000_000),
        Some(2_000_000)
    );
}
