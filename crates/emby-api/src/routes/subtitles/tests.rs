use super::*;

use emby_app::subtitles::{
    attachment_cache_name, external_subtitle_path, has_attachment_data, is_text_subtitle_stream,
    read_subtitle_payload, subtitle_output_format, write_managed_subtitle,
};
use emby_app::temp_file::TempFileGuard;

#[test]
fn subtitle_aliases_are_visible_to_the_path_normalizer() {
    use crate::middleware::path_normalizer::canonicalize_emby_path;

    for prefix in ["/Videos", "/Items"] {
        for suffix in [
            "/42/src/Subtitles/1/Stream.vtt",
            "/42/src/Subtitles/1/100/Stream.vtt",
            "/42/Subtitles",
            "/42/MediaSources/src/Subtitles/1",
            "/42/Subtitles/1",
            "/42/Subtitles/1/Delete",
        ] {
            let path = format!("{prefix}{suffix}");
            assert_eq!(canonicalize_emby_path(&path.to_ascii_lowercase()), path);
        }
    }
}

#[tokio::test]
async fn concurrent_subtitle_saves_isolate_same_title_and_failed_save_cleanup() {
    let dir = std::env::temp_dir().join(format!("linlang-subtitles-{}", Uuid::new_v4()));
    let first = ManagedSubtitle {
        data: bytes::Bytes::from_static(b"first"),
        display_title: "download.srt".into(),
        format: "srt".into(),
        language: "und".into(),
        is_forced: false,
        is_hearing_impaired: false,
    };
    let second = ManagedSubtitle {
        data: bytes::Bytes::from_static(b"second"),
        ..first.clone()
    };
    let (one, two) = tokio::try_join!(
        write_managed_subtitle(&dir, &first),
        write_managed_subtitle(&dir, &second),
    )
    .unwrap();
    let (first_path, cleanup) = one;
    let (second_path, mut published) = two;
    published.disarm();
    assert_ne!(first_path, second_path);
    assert_eq!(tokio::fs::read(&first_path).await.unwrap(), b"first");
    cleanup.remove_now().await;
    assert!(!tokio::fs::try_exists(first_path).await.unwrap());
    assert_eq!(tokio::fs::read(second_path).await.unwrap(), b"second");
    tokio::fs::remove_dir_all(dir).await.unwrap();
}

#[test]
fn opensubtitles_errors_map_to_local_http_statuses() {
    use emby_app::opensubtitles::classify_opensubtitles_http_status;

    let bad_proxy = OpenSubtitlesClient::new(OpenSubtitlesConfig {
        api_key: String::new(),
        username: None,
        password: None,
        http_proxy: Some("://not-a-valid-proxy".into()),
    })
    .err()
    .expect("invalid proxy must fail");
    assert_eq!(
        ApiError::from(bad_proxy).into_response().status(),
        StatusCode::BAD_REQUEST
    );

    for (upstream, expected) in [
        (StatusCode::UNAUTHORIZED, StatusCode::BAD_REQUEST),
        (StatusCode::FORBIDDEN, StatusCode::BAD_REQUEST),
        (
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (StatusCode::INTERNAL_SERVER_ERROR, StatusCode::BAD_GATEWAY),
    ] {
        let error = classify_opensubtitles_http_status("search", upstream);
        assert_eq!(ApiError::from(error).into_response().status(), expected);
    }
}

#[tokio::test]
async fn attachment_cache_separates_indices_without_changing_download_names() {
    let root = std::env::temp_dir().join(format!("linlang-attachment-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&root).await.unwrap();
    for name in ["font.ttf", "attachment.bin"] {
        for index in [2, 3] {
            let path = root.join(attachment_cache_name(index, name));
            tokio::fs::write(&path, [index as u8]).await.unwrap();
        }
        for index in [2, 3] {
            let path = root.join(attachment_cache_name(index, name));
            let response = serve_attachment_file(path.to_str().unwrap(), name).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()[header::CONTENT_DISPOSITION]
                    .to_str()
                    .unwrap(),
                format!("attachment; filename=\"{name}\"")
            );
            assert_eq!(
                response.headers()[header::X_CONTENT_TYPE_OPTIONS],
                "nosniff"
            );
            let data = axum::body::to_bytes(response.into_body(), 16)
                .await
                .unwrap();
            assert_eq!(data.as_ref(), &[index as u8]);
        }
    }

    // Non-ASCII CJK font filenames must emit a valid RFC 6266 HTTP 200 header
    // instead of failing HeaderValue construction into HTTP 500.
    let cjk_name = sanitize_attachment_filename("思源黑体.otf");
    let cjk_path = root.join(attachment_cache_name(4, &cjk_name));
    tokio::fs::write(&cjk_path, b"OTTO").await.unwrap();
    let cjk_resp = serve_attachment_file(cjk_path.to_str().unwrap(), &cjk_name).await;
    assert_eq!(cjk_resp.status(), StatusCode::OK);
    let cjk_disp = cjk_resp.headers()[header::CONTENT_DISPOSITION]
        .to_str()
        .unwrap();
    assert!(cjk_disp.starts_with(r#"attachment; filename="attachment.otf"; filename*=UTF-8''"#));
    assert!(cjk_disp.contains("%E6%80%9D%E6%BA%90%E9%BB%91%E4%BD%93.otf"));
    assert_eq!(
        cjk_resp.headers()[header::X_CONTENT_TYPE_OPTIONS],
        "nosniff"
    );
    let cjk_bytes = axum::body::to_bytes(cjk_resp.into_body(), 16)
        .await
        .unwrap();
    assert_eq!(cjk_bytes.as_ref(), b"OTTO");
    tokio::fs::remove_dir_all(root).await.unwrap();
}

#[tokio::test]
async fn attachment_dump_requires_nonempty_data_and_cleans_up_on_early_exit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("font.ttf");
    assert!(!has_attachment_data(&path).await.unwrap());
    {
        let guard = TempFileGuard::new(path.clone());
        tokio::fs::write(&path, []).await.unwrap();
        assert!(!has_attachment_data(&path).await.unwrap());
        tokio::fs::write(&path, b"font").await.unwrap();
        assert!(has_attachment_data(&path).await.unwrap());
        guard.remove_now().await;
    }
    assert!(!tokio::fs::try_exists(&path).await.unwrap());
}

#[test]
fn sanitize_attachment_filename_removes_path_characters() {
    assert_eq!(
        sanitize_attachment_filename("../Fonts:Main.ttf"),
        "_Fonts_Main.ttf"
    );
    assert_eq!(sanitize_attachment_filename("..."), "attachment.bin");
}

#[test]
fn embedded_subtitle_extraction_only_accepts_text_streams() {
    assert!(is_text_subtitle_stream(&json!({
        "Codec": "subrip",
        "IsTextSubtitleStream": true
    })));
    assert!(!is_text_subtitle_stream(&json!({
        "Codec": "hdmv_pgs_subtitle",
        "IsTextSubtitleStream": false
    })));
    assert!(subtitle_output_format("vtt").is_ok());
    assert!(subtitle_output_format("pgs").is_err());
}

#[tokio::test]
async fn subtitle_query_emits_vtt_time_map_and_parsed_cue_lru_cache_slices_in_memory() {
    let q: SubtitleStreamQuery = serde_urlencoded::from_str(
        "AddVttTimeMap=true&VttTimestampMap=2700000&StartTimeTicks=300000000",
    )
    .unwrap();
    let win = q.window(None);
    assert_eq!(win.start_ticks, Some(300_000_000));
    assert_eq!(win.vtt_time_map_mpegts, Some(2_700_000));

    let dir = tempfile::tempdir().unwrap();
    let srt_path = dir.path().join("episode.srt");
    tokio::fs::write(
        &srt_path,
        "1\n00:00:05,000 --> 00:00:08,000\nEarly\n\n\
             2\n00:00:29,500 --> 00:00:32,000\nSpanning\n\n\
             3\n00:00:31,000 --> 00:00:34,000\nSeeked\n",
    )
    .await
    .unwrap();

    // 1. Direct stream with AddVttTimeMap=true emits X-TIMESTAMP-MAP header and rebases to StartTimeTicks.
    let (direct_bytes, direct_mime) = read_subtitle_payload(
        srt_path.to_str().unwrap(),
        SubtitleRequest::Direct {
            format: "vtt".into(),
            window: win,
        },
    )
    .await
    .unwrap();
    assert_eq!(direct_mime, "text/vtt");
    let direct_vtt = String::from_utf8(direct_bytes).unwrap();
    assert!(
        direct_vtt.starts_with("WEBVTT\nX-TIMESTAMP-MAP=MPEGTS:2700000,LOCAL:00:00:00.000\n\n")
    );
    assert!(!direct_vtt.contains("Early"));
    assert!(direct_vtt.contains("00:00:01.000 --> 00:00:04.000\nSeeked"));

    // 2. HLS segment request populates PARSED_SUBTITLE_CACHE and slices cues via binary search.
    let clock = HlsClock::new(Some(30.0), Some(2_700_000));
    let segment = || SubtitleRequest::segment(0, 3, 600_000_000, clock).unwrap();
    let (hls_bytes_1, _) = read_subtitle_payload(srt_path.to_str().unwrap(), segment())
        .await
        .unwrap();
    let (hls_bytes_2, _) = read_subtitle_payload(srt_path.to_str().unwrap(), segment())
        .await
        .unwrap();
    assert_eq!(hls_bytes_1, hls_bytes_2);
    let hls_vtt = String::from_utf8(hls_bytes_1).unwrap();
    assert!(hls_vtt.starts_with("WEBVTT\nX-TIMESTAMP-MAP=MPEGTS:2700000,LOCAL:00:00:30.000\n\n"));
    assert!(!hls_vtt.contains("Early"));
    assert!(hls_vtt.contains("Spanning"));
    assert!(hls_vtt.contains("Seeked"));

    // 3. CopyTimestamps=true with StartTimeTicks > 0 anchors LOCAL: to the window start.
    let copy_q: SubtitleStreamQuery = serde_urlencoded::from_str(
        "AddVttTimeMap=true&VttTimestampMap=0&StartTimeTicks=300000000&CopyTimestamps=true",
    )
    .unwrap();
    let (copy_bytes, _) = read_subtitle_payload(
        srt_path.to_str().unwrap(),
        SubtitleRequest::Direct {
            format: "vtt".into(),
            window: copy_q.window(None),
        },
    )
    .await
    .unwrap();
    let copy_vtt = String::from_utf8(copy_bytes).unwrap();
    assert!(copy_vtt.starts_with("WEBVTT\nX-TIMESTAMP-MAP=MPEGTS:0,LOCAL:00:00:30.000\n\n"));
    assert!(copy_vtt.contains("00:00:31.000 --> 00:00:34.000\nSeeked"));

    // 4. Multi-paragraph ASS `\N\N` cues parse directly into PARSED_SUBTITLE_CACHE without splitting.
    let ass_path = dir.path().join("multi.ass");
    tokio::fs::write(
        &ass_path,
        "[Events]\nDialogue: 0,0:00:30.50,0:00:32.50,Default,,0,0,0,,Para one\\N\\NPara two\n",
    )
    .await
    .unwrap();
    let (ass_hls_bytes, _) = read_subtitle_payload(ass_path.to_str().unwrap(), segment())
        .await
        .unwrap();
    let ass_hls_vtt = String::from_utf8(ass_hls_bytes).unwrap();
    assert!(ass_hls_vtt.contains("00:00:30.500 --> 00:00:32.500\nPara one\nPara two\n\n"));
}

#[test]
fn only_external_subtitle_files_are_deletable() {
    let streams = json!([
        {"Index": 2, "Type": "Subtitle", "Codec": "subrip"},
        {
            "Index": 3,
            "Type": "Subtitle",
            "Codec": "subrip",
            "Path": "/tmp/external.srt"
        },
        {"Index": 4, "Type": "Subtitle", "IsExternal": false, "Path": "/tmp/internal.srt"},
        {"Index": 5, "Type": "Subtitle", "IsExternal": true, "Path": "/tmp/movie.mkv"},
        {"Index": 6, "Type": "Subtitle", "IsExternal": "true", "Path": "/tmp/bad.srt"},
        {"Index": 7, "Type": "Subtitle", "IsExternal": true, "Path": "/tmp/managed.ttml"},
        {"Index": 8, "Type": "Subtitle", "IsExternal": true, "Path": "/tmp/movie.SUP"},
    ]);

    let streams = streams.as_array().unwrap();
    assert!(external_subtitle_path(streams, 2).is_none());
    assert_eq!(
        external_subtitle_path(streams, 3)
            .map(|(_, path)| path)
            .as_deref(),
        Some(std::path::Path::new("/tmp/external.srt"))
    );
    for index in [4, 5, 6, 99] {
        assert!(external_subtitle_path(streams, index).is_none());
    }
    for index in [7, 8] {
        assert!(external_subtitle_path(streams, index).is_some());
    }
}

#[test]
fn remote_subtitle_ids_must_use_numeric_provider_file_ids() {
    for subtitle_id in [
        "123",
        "opensubtitles:456",
        "opensubtitles-xmlrpc:srt:101",
        "opensubtitles-xmlrpc:ass:102",
        "opensubtitles-xmlrpc:vtt:103",
        "opensubtitles-xmlrpc:ssa:104",
        "opensubtitles-xmlrpc:ttml:105",
    ] {
        assert!(valid_remote_subtitle_id(subtitle_id), "{subtitle_id}");
    }
    for subtitle_id in [
        "",
        "not-valid",
        "opensubtitles:abc",
        "opensubtitles-xmlrpc:789",
        "opensubtitles-xmlrpc:abc",
        "opensubtitles-xmlrpc:exe:101",
        "opensubtitles-xmlrpc:ass:abc",
        "opensubtitles-xmlrpc:ass:1:2",
        "opensubtitles-xmlrpc:",
        "other:123",
    ] {
        assert!(!valid_remote_subtitle_id(subtitle_id), "{subtitle_id}");
    }
}

#[test]
fn unavailable_remote_subtitle_error_matches_reference_emby() {
    match unavailable_remote_subtitle_error() {
        ApiError::PlainText { status, message } => {
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
            assert_eq!(message, "Index was outside the bounds of the array.");
        }
        error => panic!("unexpected remote subtitle error: {error:?}"),
    }
}

#[tokio::test]
async fn read_subtitle_payload_converts_ass_to_webvtt() {
    let ass_path = std::env::temp_dir().join(format!(
        "linlang-sub-test-{}.ass",
        uuid::Uuid::new_v4().simple()
    ));
    let ass_content = "[Script Info]\nTitle: Test\n\n[Events]\nFormat: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\nDialogue: 0,0:00:01.00,0:00:03.50,Default,,0,0,0,,{\\b1}Hello\\NWorld\n";
    tokio::fs::write(&ass_path, ass_content).await.unwrap();
    let request = SubtitleRequest::Direct {
        format: "vtt".into(),
        window: SubtitleWindow::default(),
    };
    let (bytes, mime) = read_subtitle_payload(ass_path.to_str().unwrap(), request)
        .await
        .unwrap();
    let _ = tokio::fs::remove_file(&ass_path).await;
    let text = String::from_utf8(bytes).unwrap();
    assert_eq!(mime, "text/vtt");
    assert!(
        text.starts_with("WEBVTT"),
        "ASS requested as .vtt must be converted to WebVTT, got: {text}"
    );
    assert!(text.contains("00:00:01.000 --> 00:00:03.500"));
    assert!(text.contains("Hello\nWorld"));
}

#[test]
fn remote_subtitle_download_requires_both_downloading_and_management_policies() {
    // EnableSubtitleManagement=true + EnableSubtitleDownloading=false MUST be 403 Forbidden.
    assert!(matches!(
        evaluate_remote_subtitle_download_policy(false, Some("alice"), None),
        Err(ApiError::Forbidden(msg)) if msg.contains("SubtitleDownloading")
    ));
    // EnableSubtitleDownloading=true + EnableSubtitleManagement=false MUST be 403 Forbidden for non-admins.
    assert!(matches!(
        evaluate_remote_subtitle_download_policy(false, None, Some("alice")),
        Err(ApiError::Forbidden(msg)) if msg.contains("SubtitleManagement")
    ));
    // Non-admin with BOTH policies enabled is allowed.
    assert!(evaluate_remote_subtitle_download_policy(false, None, None).is_ok());
    // Admin bypasses management check when downloading is allowed,
    // but an explicitly denied downloading flag still denies.
    assert!(evaluate_remote_subtitle_download_policy(true, None, Some("admin")).is_ok());
    assert!(matches!(
        evaluate_remote_subtitle_download_policy(true, Some("admin"), None),
        Err(ApiError::Forbidden(msg)) if msg.contains("SubtitleDownloading")
    ));
}
