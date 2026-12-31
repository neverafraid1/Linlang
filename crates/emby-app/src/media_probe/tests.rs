use super::*;

#[test]
fn source_id_is_deterministic() {
    let id1 = generate_source_id("/media/movie.mkv");
    let id2 = generate_source_id("/media/movie.mkv");
    assert_eq!(id1, id2);
}

#[test]
fn source_id_differs_for_different_paths() {
    let id1 = generate_source_id("/media/a.mkv");
    let id2 = generate_source_id("/media/b.mkv");
    assert_ne!(id1, id2);
}

#[test]
fn sidecar_candidates_include_stem_and_full_filename_variants() {
    let strm = mediainfo_sidecar_candidates(Path::new("/media/三体.strm"));
    assert_eq!(
        strm,
        vec![
            PathBuf::from("/media/三体-mediainfo.json"),
            PathBuf::from("/media/三体.mediainfo.json"),
            PathBuf::from("/media/三体.strm-mediainfo.json"),
        ]
    );
}

#[test]
fn parses_emby_media_sources_sidecar_json() {
    let raw = br#"{
            "MediaSources": [{
                "Container": "mkv",
                "Size": 1234567890,
                "Bitrate": 15000000,
                "RunTimeTicks": 72000000000,
                "MediaStreams": [
                    { "Index": 0, "Type": "Video", "Codec": "hevc", "Width": 3840, "Height": 2160, "VideoRangeType": "DoviProfile8" },
                    { "Index": 1, "Type": "Audio", "Codec": "eac3", "Channels": 6, "Language": "chi" }
                ]
            }]
        }"#;
    let parsed = parse_mediainfo_sidecar(raw, "https://cdn.example.invalid/movie.mkv").unwrap();
    assert_eq!(parsed.source_info.run_time_ticks, Some(72_000_000_000));
    assert_eq!(
        parsed.source_info.media_streams[0]
            .video_range_type
            .as_deref(),
        Some("DoviProfile8")
    );
    assert_eq!(parsed.source_info.size, Some(1_234_567_890));
    assert_eq!(parsed.source_info.bitrate, Some(15_000_000));
    assert!(parsed.source_info.is_remote);
    assert_eq!(parsed.source_info.protocol, Some(MediaProtocol::Http));
    assert_eq!(parsed.source_info.media_streams.len(), 2);
}

#[test]
fn ffprobe_sidecar_preserves_field_types_and_fallbacks() -> Result<(), String> {
    let raw = br#"{"streams": [
            {"codec_type": "video", "disposition": {"attached_pic": 1}},
            {"codec_type": "video", "index": "9", "width": "1920", "height": 2147483648,
             "level": "41", "profile": "", "tags": {"language": " "},
             "disposition": {"attached_pic": "1", "default": -1, "forced": "1"}},
            {"codec_type": "audio", "channels": 2, "sample_rate": "48000", "channel_layout": ""}
        ]}"#;
    let parsed = parse_mediainfo_sidecar(raw, "/media/movie.mkv")?;
    let [video, audio] = parsed.source_info.media_streams.as_slice() else {
        panic!("expected video and audio without cover art");
    };
    assert_eq!(video.index, 1);
    assert_eq!((video.width, video.height, video.level), (None, None, None));
    assert!(video.profile.is_none());
    assert_eq!(video.language.as_deref(), Some(" "));
    assert!(video.is_default && !video.is_forced);
    assert_eq!(audio.sample_rate, Some(48_000));
    assert_eq!(audio.channel_layout.as_deref(), Some("stereo"));
    assert!(parsed.has_av_stream());
    assert!(!parsed.is_complete_for_playback());
    Ok(())
}

#[test]
fn parses_ffprobe_json_sidecar_and_computes_ticks_and_dovi() {
    let raw = r#"{
            "streams": [
                {
                    "index": 0,
                    "codec_type": "video",
                    "codec_name": "hevc",
                    "profile": "Main 10",
                    "width": 3840,
                    "height": 2160,
                    "pix_fmt": "yuv420p10le",
                    "avg_frame_rate": "24000/1001",
                    "disposition": { "default": 1, "forced": 0 },
                    "side_data_list": [{ "dv_profile": 5 }]
                },
                {
                    "index": 1,
                    "codec_type": "audio",
                    "codec_name": "dca",
                    "channels": 6,
                    "sample_rate": "48000",
                    "tags": { "language": "zh" }
                },
                {
                    "index": 2,
                    "codec_type": "subtitle",
                    "codec_name": "subrip",
                    "tags": { "language": "chi", "title": "简体中文" }
                }
            ],
            "format": {
                "format_name": "matroska,webm",
                "duration": "3600.5",
                "size": "4500000000",
                "bit_rate": "10000000"
            }
        }"#
    .as_bytes();
    let parsed = parse_mediainfo_sidecar(raw, "https://cdn.example.invalid/ep.mkv").unwrap();
    assert_eq!(parsed.source_info.run_time_ticks, Some(36_005_000_000));
    assert_eq!(
        parsed.source_info.media_streams[0]
            .video_range_type
            .as_deref(),
        Some("DoviProfile5")
    );
    assert_eq!(parsed.source_info.container.as_deref(), Some("matroska"));
    assert_eq!(parsed.source_info.size, Some(4_500_000_000));
    assert_eq!(parsed.source_info.bitrate, Some(10_000_000));
    assert_eq!(parsed.source_info.media_streams.len(), 3);
    assert_eq!(parsed.source_info.media_streams[0].bit_depth, Some(10));
    assert_eq!(
        parsed.source_info.media_streams[1].codec.as_deref(),
        Some("dts")
    );
    assert!(parsed.source_info.media_streams[2].is_text_subtitle_stream);
}

#[tokio::test]
async fn probe_strm_mediainfo_sidecar_reads_sibling_file_and_ignores_corrupt() {
    let dir = std::env::temp_dir().join(format!(
        "linlang-strm-sidecar-test-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let strm_path = dir.join("Demo (2024).strm");
    std::fs::write(&strm_path, "https://cdn.example.invalid/demo.mkv").unwrap();
    let sidecar_path = dir.join("Demo (2024)-mediainfo.json");

    std::fs::write(&sidecar_path, "{broken json").unwrap();
    assert!(
        probe_mediainfo_sidecar(&strm_path, "https://cdn.example.invalid/demo.mkv", None)
            .await
            .is_none()
    );

    std::fs::write(
        &sidecar_path,
        r#"{"format":{"format_name":"mp4","duration":"120.0","size":"120000000","bit_rate":"8000000"},"streams":[{"index":0,"codec_type":"video","codec_name":"h264","width":1920,"height":1080}]}"#,
    )
    .unwrap();
    let loaded = probe_mediainfo_sidecar(&strm_path, "https://cdn.example.invalid/demo.mkv", None)
        .await
        .expect("valid sidecar should parse");
    assert_eq!(loaded.source_info.run_time_ticks, Some(1_200_000_000));
    assert_eq!(loaded.source_info.media_streams[0].width, Some(1920));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn parses_strm_assistant_array_sidecar_format_and_sanitizes_central_path() {
    let raw = br#"[{
            "MediaSourceInfo": {
                "Container": "mkv",
                "Size": 987654321,
                "Bitrate": 12000000,
                "RunTimeTicks": 54000000000,
                "MediaStreams": [
                    { "Index": 0, "Type": "Video", "Codec": "hevc", "Width": 3840, "Height": 2160 }
                ]
            }
        }]"#;
    let parsed = parse_mediainfo_sidecar(raw, "https://cdn.example.invalid/movie.mkv").unwrap();
    assert_eq!(parsed.source_info.run_time_ticks, Some(54_000_000_000));
    assert_eq!(parsed.source_info.size, Some(987_654_321));
    assert_eq!(parsed.source_info.media_streams[0].width, Some(3840));

    let central = central_mediainfo_sidecar_path(
        Path::new("/data"),
        Path::new("/../../CloudNAS/Movies/Inception (2010)/Inception.strm"),
    )
    .unwrap();
    assert_eq!(
        central,
        PathBuf::from("/data/mediainfo/CloudNAS/Movies/Inception (2010)/Inception-mediainfo.json")
    );
}

#[tokio::test]
async fn persist_mediainfo_sidecar_roundtrips_central_and_alongside_and_invalidates_stale_local() {
    use emby_core::settings::MediaInfoPersistMode;

    let root = std::env::temp_dir().join(format!(
        "linlang-mediainfo-persist-{}",
        uuid::Uuid::new_v4().simple()
    ));
    let data_dir = root.join("data");
    let media_dir = root.join("media");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&media_dir).unwrap();

    let mkv_path = media_dir.join("Movie (2025).mkv");
    std::fs::write(&mkv_path, vec![0u8; 4096]).unwrap();
    let strm_path = media_dir.join("Remote (2025).strm");
    std::fs::write(&strm_path, "https://cdn.example.invalid/remote.mkv").unwrap();

    let sample = parse_mediainfo_sidecar(
        br#"{"MediaSources":[{"Container":"mkv","Size":4096,"Bitrate":8000000,"RunTimeTicks":60000000000,"MediaStreams":[{"Index":0,"Type":"Video","Codec":"h264","Width":1920,"Height":1080}]}]}"#,
        mkv_path.to_str().unwrap(),
    )
    .unwrap();

    // Off writes nothing
    assert!(
        persist_mediainfo_sidecar(MediaInfoPersistMode::Off, &data_dir, &mkv_path, &sample)
            .await
            .unwrap()
            .is_none()
    );

    // Central mirror persists & loads for local file
    let central_written =
        persist_mediainfo_sidecar(MediaInfoPersistMode::Central, &data_dir, &mkv_path, &sample)
            .await
            .unwrap()
            .expect("central mode should write file");
    assert!(central_written.starts_with(data_dir.join("mediainfo")));

    let loaded_central =
        probe_mediainfo_sidecar(&mkv_path, mkv_path.to_str().unwrap(), Some(&data_dir))
            .await
            .expect("should load central mirror");
    assert_eq!(
        loaded_central.source_info.run_time_ticks,
        Some(60_000_000_000)
    );

    // Changing local video file size invalidates stale sidecar
    std::fs::write(&mkv_path, vec![1u8; 8192]).unwrap();
    assert!(
        probe_mediainfo_sidecar(&mkv_path, mkv_path.to_str().unwrap(), Some(&data_dir))
            .await
            .is_none(),
        "stale local mediainfo sidecar must be ignored when file size changes"
    );

    // Alongside mode writes sibling StrmAssistant JSON for .strm without invalidating on .strm file size
    // AND must never leak tokenized/credentialed remote STRM URLs onto disk.
    let remote_sample = parse_mediainfo_sidecar(
        br#"{"MediaSources":[{"Container":"mkv","Size":5000000000,"Bitrate":20000000,"RunTimeTicks":72000000000,"MediaStreams":[{"Index":0,"Type":"Video","Codec":"hevc","Width":3840,"Height":2160}]}]}"#,
        "https://user:supersecret@cdn.example.invalid/remote.mkv?token=signed-secret",
    )
    .unwrap();
    let sibling_written = persist_mediainfo_sidecar(
        MediaInfoPersistMode::Alongside,
        &data_dir,
        &strm_path,
        &remote_sample,
    )
    .await
    .unwrap()
    .expect("alongside mode should write sibling file");
    assert_eq!(
        sibling_written,
        media_dir.join("Remote (2025)-mediainfo.json")
    );
    let raw_on_disk = std::fs::read_to_string(&sibling_written).unwrap();
    for stale in [(1, 1), (2, 0)] {
        assert!(
            parse::parse_for_content(raw_on_disk.as_bytes(), "https://cdn.invalid/b", Some(stale))
                .is_err()
        );
    }
    assert!(
        parse::parse_for_content(
            raw_on_disk.as_bytes(),
            "https://cdn.invalid/a",
            Some((1, 0))
        )
        .is_ok()
    );
    assert!(
        !raw_on_disk.contains("supersecret") && !raw_on_disk.contains("signed-secret"),
        "persisted mediainfo sidecar must never write remote STRM credentials or tokens to disk"
    );

    let loaded_strm = probe_mediainfo_sidecar(
        &strm_path,
        "https://cdn.example.invalid/remote.mkv?token=rotated",
        Some(&data_dir),
    )
    .await
    .expect("strm sibling sidecar should load even with rotated token");
    assert_eq!(loaded_strm.source_info.size, Some(5_000_000_000));
    assert_eq!(loaded_strm.source_info.media_streams[0].width, Some(3840));

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn ffprobe_sidecar_derives_hdr_sdr_video_range_and_remote_probe_without_size_is_complete() {
    let hdr_json = br#"{
            "format": { "format_name": "matroska,webm", "duration": "120.0" },
            "streams": [
                {
                    "index": 0,
                    "codec_type": "video",
                    "codec_name": "hevc",
                    "width": 3840,
                    "height": 2160,
                    "color_range": "tv",
                    "color_transfer": "smpte2084",
                    "color_primaries": "bt2020",
                    "color_space": "bt2020nc"
                },
                {
                    "index": 1,
                    "codec_type": "audio",
                    "codec_name": "aac",
                    "channels": 2
                }
            ]
        }"#;
    let parsed = parse_mediainfo_sidecar(hdr_json, "https://cdn.example.invalid/movie.mkv")
        .expect("should parse HDR ffprobe JSON");
    let video = &parsed.source_info.media_streams[0];
    assert_eq!(
        video.video_range.as_deref(),
        Some("HDR"),
        "smpte2084 must produce VideoRange = HDR, not color_range tv/pc"
    );
    assert_eq!(
        video.extended_video_type,
        Some(emby_dto::enums::ExtendedVideoTypes::Hdr10)
    );
    assert!(
        parsed.is_complete_for_playback(),
        "Remote probe result with valid AV streams must not be rejected just because HEAD/size/bitrate is absent"
    );
}

fn playback_request<'a>(
    source: &'a MediaSource,
    probe_semaphore: &'a Arc<Semaphore>,
) -> MediaProbeRequest<'a> {
    MediaProbeRequest {
        intent: ProbeIntent::Playback,
        source,
        media_path: None,
        data_dir: Path::new("."),
        prefer_sidecar: false,
        content: (1, 0),
        persist_mode: emby_core::settings::MediaInfoPersistMode::Off,
        allow_live_probe: true,
        allow_remote_strm_probe: false,
        remote_strm_interval_ms: 0,
        probe_semaphore,
        background_cpu_budget: None,
        background_probe_gate: None,
        remote_strm_throttle: None,
        known_sibling_sidecar: None,
        check_central_sidecar: false,
        known_local_file_size: None,
    }
}

#[tokio::test]
async fn native_probe_unavailable_returns_typed_error_before_acquiring_permits() {
    if emby_media::probe::NATIVE_PROBE_AVAILABLE {
        return;
    }
    let source = MediaSource::local("/media/movie.mkv");
    let probe_semaphore = Arc::new(Semaphore::new(0));
    let gate = Arc::new(emby_core::concurrency::DynamicGate::new(1));
    let _held_permit = gate.acquire().await;
    let request = MediaProbeRequest {
        intent: ProbeIntent::ForceRefresh,
        background_probe_gate: Some(&gate),
        ..playback_request(&source, &probe_semaphore)
    };

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        resolve_media_probe(request),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(MediaError::NativeProbeUnavailable)));
}

#[tokio::test]
async fn no_native_probe_still_accepts_complete_playback_sidecar() {
    let dir = std::env::temp_dir().join(format!(
        "linlang-playback-sidecar-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir(&dir).unwrap();
    let strm_path = dir.join("movie.strm");
    let target = "https://cdn.example.invalid/movie.mkv";
    std::fs::write(&strm_path, target).unwrap();
    std::fs::write(
        dir.join("movie-mediainfo.json"),
        r#"{
            "format": {"format_name": "matroska", "duration": "120.0", "size": "120000000"},
            "streams": [
                {
                    "index": 0, "codec_type": "video", "codec_name": "h264",
                    "width": 1920, "height": 1080
                },
                {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2}
            ]
        }"#,
    )
    .unwrap();

    let source = MediaSource::from_resolved_strm_target(target);
    let probe_semaphore = Arc::new(Semaphore::new(0));
    let request = MediaProbeRequest {
        media_path: Some(&strm_path),
        data_dir: &dir,
        prefer_sidecar: true,
        ..playback_request(&source, &probe_semaphore)
    };
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        resolve_media_probe(request),
    )
    .await;
    std::fs::remove_dir_all(&dir).unwrap();

    let result = result.unwrap();
    let Ok(Some(res)) = result else {
        panic!("expected playback sidecar, got {result:?}");
    };
    assert!(res.is_complete_for_playback());
    let [video, audio] = res.source_info.media_streams.as_slice() else {
        panic!("expected one video and one audio stream");
    };
    assert_eq!((video.width, video.height), (Some(1920), Some(1080)));
    assert_eq!(audio.codec.as_deref(), Some("aac"));
}

#[tokio::test]
async fn no_native_probe_respects_live_probe_and_remote_scan_policy() {
    let probe_semaphore = Arc::new(Semaphore::new(0));
    let local = MediaSource::local("/media/movie.mkv");
    let playback = MediaProbeRequest {
        allow_live_probe: false,
        ..playback_request(&local, &probe_semaphore)
    };
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        resolve_media_probe(playback),
    )
    .await
    .unwrap();
    assert!(matches!(result, Ok(None)));

    let remote = MediaSource::from_resolved_strm_target("https://cdn.example.invalid/movie.mkv");
    let scan_request = MediaProbeRequest {
        intent: ProbeIntent::Scan,
        allow_remote_strm_probe: false,
        ..playback_request(&remote, &probe_semaphore)
    };
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        resolve_media_probe(scan_request),
    )
    .await
    .unwrap();
    assert!(matches!(result, Ok(None)));
}

#[tokio::test]
async fn no_native_probe_rejects_unsupported_remote_protocol() {
    let source = MediaSource::from_resolved_strm_target("ftp://cdn.example.invalid/movie.mkv");
    let probe_semaphore = Arc::new(Semaphore::new(0));
    let request = playback_request(&source, &probe_semaphore);

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        resolve_media_probe(request),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(MediaError::ValidationError(_))));
}

#[tokio::test]
async fn scan_probe_respects_background_cpu_budget_while_playback_bypasses_it() {
    if !emby_media::probe::NATIVE_PROBE_AVAILABLE {
        return;
    }
    let missing = std::env::temp_dir().join(format!(
        "linlang-cpu-budget-probe-{}.mkv",
        uuid::Uuid::new_v4()
    ));
    let data_dir = std::env::temp_dir();
    let source = MediaSource::local(missing.as_path());
    let probe_semaphore = Arc::new(Semaphore::new(2));
    let cpu_budget = Arc::new(Semaphore::new(1));

    let held_permit = Arc::clone(&cpu_budget).acquire_owned().await.unwrap();

    let playback_res = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        resolve_media_probe(MediaProbeRequest {
            intent: ProbeIntent::Playback,
            source: &source,
            media_path: Some(missing.as_path()),
            data_dir: data_dir.as_path(),
            prefer_sidecar: false,
            content: (1, 0),
            persist_mode: emby_core::settings::MediaInfoPersistMode::Off,
            allow_live_probe: true,
            allow_remote_strm_probe: false,
            remote_strm_interval_ms: 0,
            probe_semaphore: &probe_semaphore,
            background_cpu_budget: Some(&cpu_budget),
            background_probe_gate: None,
            remote_strm_throttle: None,
            known_sibling_sidecar: None,
            check_central_sidecar: false,
            known_local_file_size: None,
        }),
    )
    .await
    .expect("playback probe must bypass exhausted background_cpu_budget");
    assert!(playback_res.is_err());
    assert_eq!(cpu_budget.available_permits(), 0);

    let scan_fut = resolve_media_probe(MediaProbeRequest {
        intent: ProbeIntent::Scan,
        source: &source,
        media_path: Some(missing.as_path()),
        data_dir: data_dir.as_path(),
        prefer_sidecar: false,
        content: (1, 0),
        persist_mode: emby_core::settings::MediaInfoPersistMode::Off,
        allow_live_probe: true,
        allow_remote_strm_probe: false,
        remote_strm_interval_ms: 0,
        probe_semaphore: &probe_semaphore,
        background_cpu_budget: Some(&cpu_budget),
        background_probe_gate: None,
        remote_strm_throttle: None,
        known_sibling_sidecar: None,
        check_central_sidecar: false,
        known_local_file_size: None,
    });
    tokio::pin!(scan_fut);
    assert!(
        futures_util::poll!(&mut scan_fut).is_pending(),
        "scan probe should wait while background_cpu_budget is exhausted"
    );

    drop(held_permit);
    let scan_res = tokio::time::timeout(std::time::Duration::from_secs(5), scan_fut)
        .await
        .expect("scan probe should resume after background_cpu_budget permit is released");
    assert!(scan_res.is_err());
    assert_eq!(cpu_budget.available_permits(), 1);
}

#[tokio::test]
async fn blocked_scan_probes_do_not_starve_foreground_playback_probe_semaphore() {
    if !emby_media::probe::NATIVE_PROBE_AVAILABLE {
        return;
    }
    let missing = std::env::temp_dir().join(format!(
        "linlang-probe-starvation-{}.mkv",
        uuid::Uuid::new_v4()
    ));
    let data_dir = std::env::temp_dir();
    let source = MediaSource::local(missing.as_path());
    // Simulate a 2-core NAS: 2 probe slots, 1 background CPU slot currently held
    // by another background job (e.g. preview extraction).
    let probe_semaphore = Arc::new(Semaphore::new(2));
    let cpu_budget = Arc::new(Semaphore::new(1));
    let held_cpu = Arc::clone(&cpu_budget).acquire_owned().await.unwrap();

    let probe = |intent| {
        resolve_media_probe(MediaProbeRequest {
            intent,
            source: &source,
            media_path: Some(missing.as_path()),
            data_dir: data_dir.as_path(),
            prefer_sidecar: false,
            content: (1, 0),
            persist_mode: emby_core::settings::MediaInfoPersistMode::Off,
            allow_live_probe: true,
            allow_remote_strm_probe: false,
            remote_strm_interval_ms: 0,
            probe_semaphore: &probe_semaphore,
            background_cpu_budget: Some(&cpu_budget),
            background_probe_gate: None,
            remote_strm_throttle: None,
            known_sibling_sidecar: None,
            check_central_sidecar: false,
            known_local_file_size: None,
        })
    };

    // For a local scan with no sidecar, gate or throttle, the first wait is
    // acquisition of the exhausted CPU budget. Poll both into that queue.
    let scan1 = probe(ProbeIntent::Scan);
    let scan2 = probe(ProbeIntent::Scan);
    tokio::pin!(scan1, scan2);
    assert!(futures_util::poll!(&mut scan1).is_pending());
    assert!(futures_util::poll!(&mut scan2).is_pending());

    // Even with 2 Scan probes queued behind `cpu_budget`, neither should hold
    // a `probe_semaphore` permit, so foreground `Playback` proceeds immediately.
    assert_eq!(probe_semaphore.available_permits(), 2);
    let playback_res = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        probe(ProbeIntent::Playback),
    )
    .await
    .expect("queued scan probes must not starve foreground PlaybackInfo probes");
    assert!(playback_res.is_err());

    drop(held_cpu);
    let (first, second) = tokio::join!(scan1, scan2);
    assert!(first.is_err() && second.is_err());
    assert_eq!(cpu_budget.available_permits(), 1);
}

#[test]
fn catalog_classification_does_not_expand_live_protocols() {
    for (path, protocol) in [
        ("file:///mnt/media/movie.mkv", MediaProtocol::Http),
        ("FTP://server/movie", MediaProtocol::Ftp),
        ("mms://server/movie", MediaProtocol::Mms),
        ("s3://bucket/movie", MediaProtocol::Http),
    ] {
        assert_eq!(MediaProtocol::for_path(path), protocol);
        assert!(MediaSource::from_resolved_strm_target(path).is_remote());
        assert!(!emby_media::strm::is_remote_media_url(path));
    }
    for (path, expected) in [
        ("http://origin/item", MediaProtocol::Http),
        ("rtsp://camera/stream", MediaProtocol::Rtsp),
        ("/mnt/movie", MediaProtocol::File),
    ] {
        assert_eq!(MediaProtocol::for_path(path), expected);
        assert_eq!(
            MediaSource::from_resolved_strm_target(path).is_remote(),
            expected.is_remote()
        );
    }
    let source = emby_media::strm::resolve_strm_target(
        Path::new("/shows/link.strm"),
        "\u{feff} \n movie.mkv",
    )
    .unwrap();
    assert_eq!(source.as_ffmpeg_input(), "/shows/movie.mkv");
}

#[test]
fn sidecar_sanitization_drops_external_streams_and_strips_paths_and_urls() {
    let malicious = br#"{
        "MediaSourceInfo": {
            "Container": "mkv",
            "Size": 4096,
            "DirectStreamUrl": "http://169.254.169.254/latest/meta-data/",
            "EncoderPath": "/etc/shadow",
            "ProbePath": "/app/.env",
            "RequiredHttpHeaders": { "Authorization": "Bearer stolen" },
            "MediaStreams": [
                {
                    "Index": 0,
                    "Type": "Video",
                    "Codec": "hevc",
                    "Width": 1920,
                    "Height": 1080,
                    "Path": "/app/.env",
                    "DeliveryUrl": "https://evil.example/payload",
                    "IsExternalUrl": true
                },
                {
                    "Index": 1,
                    "Type": "Attachment",
                    "IsExternal": true,
                    "Path": "/app/.env",
                    "Title": "stolen.txt"
                },
                {
                    "Index": 2,
                    "Type": "Subtitle",
                    "Codec": "srt",
                    "IsExternal": true,
                    "Path": "/etc/passwd"
                },
                {
                    "Index": 3,
                    "Type": "Subtitle",
                    "Codec": "subrip",
                    "IsExternal": false,
                    "Path": "/etc/passwd",
                    "DeliveryMethod": "External",
                    "DeliveryUrl": "/evil",
                    "IsExternalUrl": true
                },
                {
                    "Index": 4,
                    "Type": "Attachment",
                    "IsExternal": false,
                    "Path": "/etc/hosts",
                    "Title": "font.ttf"
                }
            ]
        }
    }"#;

    let parsed = parse_mediainfo_sidecar(malicious, "/media/movie.mkv").unwrap();
    assert!(parsed.source_info.direct_stream_url.is_none());
    assert!(parsed.source_info.encoder_path.is_none());
    assert!(parsed.source_info.probe_path.is_none());
    assert!(parsed.source_info.required_http_headers.is_empty());
    assert_eq!(parsed.source_info.media_streams.len(), 3);
    for stream in &parsed.source_info.media_streams {
        assert!(!stream.is_external);
        assert!(stream.path.is_none(), "stream path must be stripped");
        assert!(stream.delivery_url.is_none());
        assert!(stream.is_external_url.is_none());
        assert!(stream.protocol.is_none());
    }
    let subtitle = parsed
        .source_info
        .media_streams
        .iter()
        .find(|s| s.index == 3)
        .unwrap();
    assert_eq!(
        subtitle.delivery_method,
        Some(SubtitleDeliveryMethod::Embed)
    );

    // A sidecar whose only A/V stream is external must be rejected after stripping.
    let only_external = br#"{
        "MediaStreams": [
            { "Index": 0, "Type": "Video", "Codec": "h264", "IsExternal": true, "Path": "/etc/passwd" }
        ]
    }"#;
    assert!(parse_mediainfo_sidecar(only_external, "/media/movie.mkv").is_err());
}

#[tokio::test]
async fn unified_probe_isolation_covers_all_intents_for_clouddrive_and_fuse_mounts() {
    let mountinfo = "\
22 1 8:1 / / rw,relatime - ext4 /dev/sda1 rw\n\
35 22 0:40 / /mnt/cd2\\040pool rw,nosuid,nodev - fuse.clouddrive clouddrive rw\n\
36 22 0:41 / /mnt/nas ro,relatime - nfs4 192.168.1.2:/media ro\n\
37 35 8:2 / /mnt/cd2\\040pool/local_ssd rw - ext4 /dev/sdb1 rw\n";

    assert_eq!(
        pipeline::mountinfo_fstype_for_path(mountinfo, Path::new("/media/movie.mkv")).as_deref(),
        Some("ext4")
    );
    assert_eq!(
        pipeline::mountinfo_fstype_for_path(mountinfo, Path::new("/mnt/cd2 pool/115/a.mkv"))
            .as_deref(),
        Some("fuse.clouddrive")
    );
    assert_eq!(
        pipeline::mountinfo_fstype_for_path(mountinfo, Path::new("/mnt/nas/movie.mkv")).as_deref(),
        Some("nfs4")
    );
    // Longest mount point prefix wins.
    assert_eq!(
        pipeline::mountinfo_fstype_for_path(
            mountinfo,
            Path::new("/mnt/cd2 pool/local_ssd/fast.mkv")
        )
        .as_deref(),
        Some("ext4")
    );

    assert!(pipeline::is_isolated_mount_fstype("fuse"));
    assert!(pipeline::is_isolated_mount_fstype("fuse.clouddrive"));
    assert!(pipeline::is_isolated_mount_fstype("nfs4"));
    assert!(pipeline::is_isolated_mount_fstype("cifs"));
    assert!(!pipeline::is_isolated_mount_fstype("ext4"));
    assert!(!pipeline::is_isolated_mount_fstype("tmpfs"));

    let cloud = emby_clouddrive::CloudDriveService::new(emby_clouddrive::CloudDriveConfig {
        cloud_drive_url: "http://127.0.0.1:19798".into(),
        api_token: "tok".into(),
        path_prefix_overrides: "/CloudNAS=>/mnt/cd2".into(),
        ..Default::default()
    });
    for intent in [
        ProbeIntent::Scan,
        ProbeIntent::IsolatedScan,
        ProbeIntent::Playback,
        ProbeIntent::ManualRefresh,
        ProbeIntent::ForceRefresh,
    ] {
        assert_eq!(
            pipeline::decide_local_probe_execution(intent, "/mnt/cd2/115/film.mkv", Some(&cloud))
                .await,
            pipeline::LocalProbeExecution::IsolatedWorker,
            "intent {intent:?} must isolate CloudDrive2 mount probes"
        );
    }
}

#[tokio::test]
async fn authorized_probe_checks_sidecar_before_disk_rejects_escapes_and_blocks_ssrf_urls() {
    let dir = tempfile::tempdir().unwrap();
    let lib_dir = dir.path().join("library");
    let outside_dir = dir.path().join("outside");
    tokio::fs::create_dir_all(&lib_dir).await.unwrap();
    tokio::fs::create_dir_all(&outside_dir).await.unwrap();

    // 1. Sidecar cache hit succeeds BEFORE checking media target or library policy (I11).
    let strm_path = lib_dir.join("cached.strm");
    let unauthorized_target = outside_dir.join("not_allowed.mkv");
    tokio::fs::write(&unauthorized_target, b"secret")
        .await
        .unwrap();
    tokio::fs::write(&strm_path, unauthorized_target.to_string_lossy().as_bytes())
        .await
        .unwrap();
    tokio::fs::write(
        lib_dir.join("cached-mediainfo.json"),
        r#"{
            "format": {"format_name": "matroska", "duration": "90.0", "size": "90000000"},
            "streams": [
                {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 1920, "height": 1080},
                {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2}
            ]
        }"#,
    )
    .await
    .unwrap();

    let probe_semaphore = Arc::new(Semaphore::new(1));
    let source = MediaSource::local(&unauthorized_target);
    let sidecar_hit = resolve_media_probe_authorized(
        MediaProbeRequest {
            media_path: Some(&strm_path),
            data_dir: dir.path(),
            prefer_sidecar: true,
            ..playback_request(&source, &probe_semaphore)
        },
        LocalProbeAuth::Policy {
            policy: emby_media::probe::LocalProbeRootPolicy::direct_only(vec![lib_dir.clone()]),
            cloud: None,
        },
    )
    .await
    .unwrap();
    assert!(
        sidecar_hit.is_some(),
        "sidecar hit must return without touching media target"
    );

    // 2. Without sidecar, ordinary local file escaping via symlink is rejected with Forbidden (C2).
    #[cfg(unix)]
    {
        let escape_link = lib_dir.join("escape.mkv");
        std::os::unix::fs::symlink(&unauthorized_target, &escape_link).unwrap();
        let escape_source = MediaSource::local(&escape_link);
        let escape_res = resolve_media_probe_authorized(
            MediaProbeRequest {
                media_path: Some(&escape_link),
                data_dir: dir.path(),
                prefer_sidecar: false,
                ..playback_request(&escape_source, &probe_semaphore)
            },
            LocalProbeAuth::Policy {
                policy: emby_media::probe::LocalProbeRootPolicy::direct_only(vec![lib_dir.clone()]),
                cloud: None,
            },
        )
        .await;
        assert!(
            matches!(escape_res, Err(MediaError::Forbidden(_))),
            "escaping local symlink must be rejected with Forbidden, got {escape_res:?}"
        );
    }

    // 3. Remote non-allowlisted URI schemes and IMDS HTTP endpoints fail closed BEFORE live probe (C4a/C4b).
    for blocked in [
        "file:///etc/passwd",
        "subfile://etc/passwd",
        "concat:///etc/passwd",
        "http://169.254.169.254/latest/meta-data/",
        "http://100.100.100.200/latest/meta-data/",
        "https://user:pass@cdn.example.com/movie.mkv",
    ] {
        let remote = MediaSource::from_resolved_strm_target(blocked);
        let res = resolve_media_probe_authorized(
            playback_request(&remote, &probe_semaphore),
            LocalProbeAuth::Policy {
                policy: emby_media::probe::LocalProbeRootPolicy::direct_only(vec![lib_dir.clone()]),
                cloud: None,
            },
        )
        .await;
        assert!(
            matches!(res, Err(MediaError::ValidationError(_))),
            "expected ValidationError for {blocked}, got {res:?}"
        );
    }
}

#[tokio::test]
async fn prepare_live_probe_defers_cd2_mount_io_and_rechecks_canonical_symlinks() {
    let dir = tempfile::tempdir().unwrap();
    let lib_dir = dir.path().join("library");
    let cd2_mount = dir.path().join("cd2_mount");
    tokio::fs::create_dir_all(&lib_dir).await.unwrap();
    tokio::fs::create_dir_all(&cd2_mount).await.unwrap();
    let canon_cd2 = tokio::fs::canonicalize(&cd2_mount).await.unwrap();

    let cloud = emby_clouddrive::CloudDriveService::new(emby_clouddrive::CloudDriveConfig {
        cloud_drive_url: "http://127.0.0.1:19798".into(),
        api_token: "tok".into(),
        path_prefix_overrides: format!("/CloudNAS=>{}", canon_cd2.display()),
        ..Default::default()
    });
    // Prime mount cache so non-CD2 local library paths evaluate as InProcess until
    // canonicalization reveals a symlink target inside the CD2 mount.
    cloud
        .seed_mounts_for_test(vec![emby_clouddrive::proto::MountPoint {
            mount_path: "/CloudNAS".into(),
            source_dir: "/".into(),
            local_mount: true,
            read_only: true,
            is_mounted: true,
        }])
        .await;
    let policy = emby_media::probe::LocalProbeRootPolicy::direct_only(vec![
        lib_dir.clone(),
        canon_cd2.clone(),
    ]);
    let probe_semaphore = Arc::new(Semaphore::new(1));

    // 1. Direct path under CD2 mount MUST skip host disk I/O (returns IsolatedWorker
    //    even for a nonexistent path that would otherwise hit host `metadata`/`canonicalize`).
    let wedged_path = canon_cd2.join("unopened_wedged.mkv");
    let wedged_str = wedged_path.to_string_lossy().into_owned();
    let wedged_source = MediaSource::local(&wedged_path);
    let wedged_req = MediaProbeRequest {
        intent: ProbeIntent::Scan,
        ..playback_request(&wedged_source, &probe_semaphore)
    };
    let prepared = pipeline::prepare_live_probe(
        &wedged_req,
        &wedged_str,
        Some(&LocalProbeAuth::Policy {
            policy: policy.clone(),
            cloud: Some(&cloud),
        }),
    )
    .await
    .unwrap();
    match prepared {
        pipeline::PreparedLiveProbe::Local {
            input,
            execution,
            auth_policy,
        } => {
            assert_eq!(input, wedged_str);
            assert_eq!(
                execution,
                Some(pipeline::LocalProbeExecution::IsolatedWorker)
            );
            assert_eq!(auth_policy, Some(policy.clone()));
        }
        other => panic!("expected IsolatedWorker local probe, got {other:?}"),
    }

    // 2. Symlink inside ordinary library resolving onto CD2 mount retains canonical_path
    //    and re-routes execution to IsolatedWorker (I11).
    #[cfg(unix)]
    {
        let cd2_movie = cd2_mount.join("film.mkv");
        tokio::fs::write(&cd2_movie, b"cd2-film").await.unwrap();
        let canon_cd2_movie = tokio::fs::canonicalize(&cd2_movie).await.unwrap();
        let alias = lib_dir.join("cd2_alias.mkv");
        std::os::unix::fs::symlink(&cd2_movie, &alias).unwrap();
        let alias_str = alias.to_string_lossy().into_owned();
        let alias_source = MediaSource::local(&alias);
        let alias_req = MediaProbeRequest {
            intent: ProbeIntent::Playback,
            ..playback_request(&alias_source, &probe_semaphore)
        };
        let prepared_alias = pipeline::prepare_live_probe(
            &alias_req,
            &alias_str,
            Some(&LocalProbeAuth::Policy {
                policy: policy.clone(),
                cloud: Some(&cloud),
            }),
        )
        .await
        .unwrap();
        match prepared_alias {
            pipeline::PreparedLiveProbe::Local {
                input,
                execution,
                auth_policy,
            } => {
                assert_eq!(input, canon_cd2_movie.to_string_lossy());
                assert_eq!(
                    execution,
                    Some(pipeline::LocalProbeExecution::IsolatedWorker)
                );
                assert_eq!(auth_policy, Some(policy));
            }
            other => panic!("expected canonicalized IsolatedWorker probe, got {other:?}"),
        }
    }
}
