use super::*;

#[tokio::test]
async fn hls_playlist_refresh_and_segment_fetch_with_media_source_id_avoid_db_queries() {
    use axum::body::to_bytes;
    use tower::ServiceExt;

    let root = std::env::temp_dir().join(format!("linlang-hls-zero-db-{}", uuid::Uuid::new_v4()));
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
        server_id: "hls-zero-db".into(),
        web_dir: None,
    };
    let app_state = emby_app::runtime::ServiceFactory::isolated(config).unwrap();
    app_state.db.close().await;
    let wiring = app_state.isolated_wiring();
    let tm = wiring.transcode_manager.clone();
    let services = wiring.finish();
    let routes_state = StreamingRoutes {
        streams: services.streams,
        segments: services.segments,
        previews: services.previews,
        subtitles: services.subtitles,
    };
    let state = app_state;

    let user_id = uuid::Uuid::new_v4();
    let auth = AuthenticatedUser {
        user_id,
        user_name: Some("alice".into()),
        is_admin: false,
        is_api_key: false,
        device_id: "phone".into(),
        client_name: Some("Emby".into()),
        token: "tok".into(),
        session_id: "sess".into(),
    };
    // Pre-populate cached user policy, runtime config & software encoder settings (steady-state after first request).
    {
        let mut rt = state.runtime_config.write().await;
        rt.remote_client_bitrate_limit = Some(Ok(0));
        rt.client_network = Some(Default::default());
    }
    state
        .authorization
        .cache_user_policy(
            user_id,
            json!({
                "EnableMediaPlayback": true,
                "EnableVideoPlaybackTranscoding": true,
                "EnableAudioPlaybackTranscoding": true,
            }),
        )
        .await;
    let seg_name = state
        .seed_hls(
            &tm,
            &services.encoders,
            user_id,
            "ps-hot",
            99,
            Some("mediasource_99".into()),
        )
        .await
        .unwrap();
    let storage_id = seg_name.strip_suffix("_00000.ts").unwrap();
    let routes = router().with_state(routes_state).layer(Extension(auth));

    // 1) Repeated `main.m3u8` refresh reuses the session with 0 DB queries.
    let playlist = "/Videos/42/main.m3u8?PlaySessionId=ps-hot&MediaSourceId=mediasource_99&VideoCodec=h264&AudioCodec=aac";
    for suffix in [
        "",
        "&VideoStreamIndex=-1&AudioStreamIndex=-1",
        "&SubtitleStreamIndex=3",
        "&SubtitleStreamIndex=4",
        "&SubtitleStreamIndex=-1",
    ] {
        let req = axum::http::Request::get(format!("{playlist}{suffix}"))
            .body(Body::empty())
            .unwrap();
        let resp = routes.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body =
            String::from_utf8(to_bytes(resp.into_body(), 4096).await.unwrap().to_vec()).unwrap();
        assert!(body.contains(&format!("hls1/main/{seg_name}")));
    }
    // Unsupported codecs, containers, and invalid negative stream indices fail
    // fast with 400 Bad Request before touching the database or spawning FFmpeg.
    for invalid_url in [
        "/Videos/42/main.m3u8?PlaySessionId=ps-hot&VideoCodec=h264_nvenc&AudioCodec=aac",
        "/Videos/42/main.m3u8?PlaySessionId=ps-hot&VideoCodec=h264&AudioCodec=pcm_s16le",
        "/Videos/42/main.m3u8?PlaySessionId=ps-hot&VideoStreamIndex=-2",
        "/Videos/42/main.m3u8?PlaySessionId=ps-hot&SubtitleStreamIndex=-2",
        "/Videos/42/main.m3u8?PlaySessionId=ps-hot&MaxWidth=1",
        "/Videos/42/stream.tee?VideoCodec=h264&AudioCodec=aac",
    ] {
        let req = axum::http::Request::get(invalid_url)
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            routes.clone().oneshot(req).await.unwrap().status(),
            StatusCode::BAD_REQUEST,
            "expected 400 for {invalid_url}"
        );
    }
    // An audio change must miss reuse and try the closed database.
    let audio = axum::http::Request::get(format!("{playlist}&AudioStreamIndex=2"))
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        routes.clone().oneshot(audio).await.unwrap().status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );

    // A fast-path miss for a different URL binding must stop before the closed
    // pool is queried. The real session must still serve its next segment.
    for url in [
        format!("/Videos/43/hls1/main/{seg_name}"),
        format!("/Videos/0/hls1/main/{seg_name}"),
        format!("/Videos/invalid/hls1/main/{seg_name}"),
        format!("/Videos/9223372036854775808/hls1/main/{seg_name}"),
        format!("/Videos/43/hls1/main/{seg_name}?MediaSourceId=mediasource_99"),
        format!("/Videos/42/hls1/main/{seg_name}?MediaSourceId=mediasource_43"),
        format!("/Videos/invalid/hls1/main/{seg_name}?MediaSourceId=mediasource_43"),
        format!("/Videos/43/{storage_id}_00000/stream.ts"),
    ] {
        let req = axum::http::Request::get(url).body(Body::empty()).unwrap();
        let response = routes.clone().oneshot(req).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
        assert_eq!(&bytes[..], b"Segment not found");
        assert!(tm.has_hls_session("ps-hot"));
    }

    // 2) `.ts` segment fetch with `MediaSourceId` resolves in memory with 0 DB queries.
    let seg_req = axum::http::Request::get(format!(
        "/Videos/42/hls1/main/{seg_name}?MediaSourceId=mediasource_99"
    ))
    .body(Body::empty())
    .unwrap();
    let seg_resp = routes.clone().oneshot(seg_req).await.unwrap();
    assert_eq!(seg_resp.status(), StatusCode::OK);
    assert_eq!(seg_resp.headers()[header::CONTENT_LENGTH], "8");
    let seg_bytes = to_bytes(seg_resp.into_body(), 4096).await.unwrap();
    assert_eq!(&seg_bytes[..], b"ts-bytes");

    // The physical version may have changed without any ACL change. The
    // closed pool proves the next segment cannot use the memory-only path.
    state.media_cache.invalidate_media_read_cache().await;
    let req = axum::http::Request::get(format!("/Videos/99/hls1/main/{seg_name}"))
        .body(Body::empty())
        .unwrap();
    let response = routes.clone().oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(tm.has_hls_session("ps-hot"));

    // A failed DB lookup during revalidation is not an authorization denial.
    state
        .accounts()
        .invalidate_user_authorization_cache(user_id)
        .await;
    let req = axum::http::Request::get(format!("/Videos/99/hls1/main/{seg_name}"))
        .body(Body::empty())
        .unwrap();
    let response = routes.oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(tm.has_hls_session("ps-hot"));

    let _ = tokio::fs::remove_dir_all(&root).await;
}

#[tokio::test]
async fn opt_in_hw_transcode_software_fallback_recovers_direct_stream_and_hls() {
    use axum::body::to_bytes;
    use std::os::unix::fs::PermissionsExt;

    let root = std::env::temp_dir().join(format!("linlang-hw-fb-api-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&root).await.unwrap();
    let fake_ffmpeg = root.join("fake-ffmpeg.sh");
    let script = r#"#!/bin/sh
for arg in "$@"; do
  case "$arg" in
    *vaapi*|*qsv*|*cuda*|*nvenc*)
      echo "Device creation failed: -19" >&2
      echo "Failed to initialise VAAPI connection" >&2
      exit 1
      ;;
  esac
done
# Last argument is either pipe:1 (direct stream) or <dir>/<storage>.m3u8 (HLS).
for last in "$@"; do :; done
case "$last" in
  *.m3u8)
    printf '#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:3.0,\nseg_00000.ts\n#EXT-X-ENDLIST\n' > "$last"
    exit 0
    ;;
  *)
    printf 'software-stream-ok'
    exit 0
    ;;
esac
"#;
    tokio::fs::write(&fake_ffmpeg, script).await.unwrap();
    let mut perms = tokio::fs::metadata(&fake_ffmpeg)
        .await
        .unwrap()
        .permissions();
    perms.set_mode(0o755);
    tokio::fs::set_permissions(&fake_ffmpeg, perms)
        .await
        .unwrap();

    let fixture = emby_app::test_support::HardwareStreams::new(&fake_ffmpeg, &root);
    let auth = hls_auth();
    let err_disabled =
        fixture.progressive(false).await.err().expect(
            "disabled fallback must fail startup instead of committing an empty 200 OK stream",
        );
    assert!(
        matches!(err_disabled, emby_app::AppError::TranscodeError(_)),
        "expected TranscodeError, got {err_disabled:?}"
    );
    let body_enabled = fixture.progressive(true).await.unwrap();
    assert_eq!(
        &to_bytes(Body::from_stream(body_enabled), 4096)
            .await
            .unwrap()[..],
        b"software-stream-ok"
    );

    // 2. HLS: disabled -> 500 permanent failure (not retryable 503); enabled -> retries once with software and returns 200 #EXTM3U.
    let resp_disabled = playlist_response(fixture.playlist(auth.user_id, false).await, &auth, None);
    assert_eq!(resp_disabled.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let resp_not_ready =
        playlist_response(Ok(emby_core::hls::PlaylistOutcome::NotReady), &auth, None);
    assert_eq!(resp_not_ready.status(), StatusCode::SERVICE_UNAVAILABLE);
    let resp_enabled = playlist_response(fixture.playlist(auth.user_id, true).await, &auth, None);
    assert_eq!(resp_enabled.status(), StatusCode::OK);
    let playlist = String::from_utf8(
        to_bytes(resp_enabled.into_body(), 4096)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(playlist.contains("#EXTM3U"));

    let _ = tokio::fs::remove_dir_all(&root).await;
}

#[tokio::test]
async fn copy_copy_remux_enforces_enable_playback_remuxing_and_head_hls_never_spawns_ffmpeg() {
    use axum::body::to_bytes;
    use tower::ServiceExt;

    let root =
        std::env::temp_dir().join(format!("linlang-remux-head-hls-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&root).await.unwrap();
    let spawn_log = root.join("ffmpeg-spawn.log");
    let sentinel_ffmpeg = root.join("sentinel-ffmpeg.sh");
    tokio::fs::write(
        &sentinel_ffmpeg,
        format!(
            "#!/bin/sh\nprintf 'x' >> '{}'\nexit 0\n",
            spawn_log.display()
        ),
    )
    .await
    .unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = tokio::fs::metadata(&sentinel_ffmpeg)
            .await
            .unwrap()
            .permissions();
        perms.set_mode(0o755);
        tokio::fs::set_permissions(&sentinel_ffmpeg, perms)
            .await
            .unwrap();
    }

    let config = emby_core::config::AppConfig {
        database_url: "postgres://localhost/unused".into(),
        database_max_connections: 1,
        server_host: "127.0.0.1".into(),
        server_port: 0,
        ffmpeg_path: sentinel_ffmpeg.clone(),
        ffprobe_path: "/bin/true".into(),
        transcode_dir: root.clone(),
        cache_dir: root.clone(),
        config_dir: root.clone(),
        data_dir: root.clone(),
        server_id: "remux-head-hls".into(),
        web_dir: None,
    };
    let app_state = emby_app::runtime::ServiceFactory::isolated(config).unwrap();
    app_state.db.close().await;
    let wiring = app_state.isolated_wiring();
    let tm = wiring.transcode_manager.clone();
    let services = wiring.finish();
    let routes_state = StreamingRoutes {
        streams: services.streams,
        segments: services.segments,
        previews: services.previews,
        subtitles: services.subtitles,
    };
    let state = app_state;

    let user_id = uuid::Uuid::new_v4();
    let auth = AuthenticatedUser {
        user_id,
        user_name: Some("alice".into()),
        is_admin: false,
        is_api_key: false,
        device_id: "phone".into(),
        client_name: Some("Emby".into()),
        token: "tok".into(),
        session_id: "sess".into(),
    };

    // 1. `copy/copy` remux must be denied with 403 when `EnablePlaybackRemuxing == false`.
    {
        let mut rt = state.runtime_config.write().await;
        rt.remote_client_bitrate_limit = Some(Ok(0));
        rt.client_network = Some(Default::default());
    }
    state
        .authorization
        .cache_user_policy(
            user_id,
            json!({
                "EnableMediaPlayback": true,
                "EnableVideoPlaybackTranscoding": true,
                "EnableAudioPlaybackTranscoding": true,
                "EnablePlaybackRemuxing": false,
            }),
        )
        .await;
    let permissions = MediaPermissions::load(state.catalog_access(), auth.user_id)
        .await
        .unwrap();
    let copy_copy_plan = PlaybackPlan::new(
        &emby_app::streaming::TranscodeParams {
            tracks: emby_app::streaming::TrackInventory::AudioVideo,
            video_codec: Some("copy".into()),
            audio_codec: Some("copy".into()),
            ..Default::default()
        },
        PlaybackOutput::Hls,
    );
    let denied =
        transcode_plan_policy_denial(&permissions, state.catalog_access(), &auth, &copy_copy_plan)
            .await
            .expect("copy/copy remux must be denied when EnablePlaybackRemuxing is false");
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    let msg =
        String::from_utf8(to_bytes(denied.into_body(), 1024).await.unwrap().to_vec()).unwrap();
    assert!(
        msg.contains("PlaybackRemuxing"),
        "unexpected message: {msg}"
    );

    // Video transcoding (`h264/copy`) remains allowed when `EnableVideoPlaybackTranscoding` is true.
    let video_encode_plan = PlaybackPlan::new(
        &emby_app::streaming::TranscodeParams {
            tracks: emby_app::streaming::TrackInventory::AudioVideo,
            video_codec: Some("h264".into()),
            audio_codec: Some("copy".into()),
            ..Default::default()
        },
        PlaybackOutput::Hls,
    );
    assert!(
        transcode_plan_policy_denial(
            &permissions,
            state.catalog_access(),
            &auth,
            &video_encode_plan,
        )
        .await
        .is_none()
    );

    // Audio-only items must be authorized from the effective `PlaybackPlan`
    // (where video is `Absent`), so `VideoCodec=h264&AudioCodec=aac` succeeds
    // even when `EnableVideoPlaybackTranscoding == false`.
    state
        .authorization
        .cache_user_policy(
            user_id,
            json!({
                "EnableMediaPlayback": true,
                "EnableVideoPlaybackTranscoding": false,
                "EnableAudioPlaybackTranscoding": true,
                "EnablePlaybackRemuxing": false,
            }),
        )
        .await;
    let audio_only_perms = MediaPermissions::load(state.catalog_access(), auth.user_id)
        .await
        .unwrap();
    let audio_only_encode = PlaybackPlan::new(
        &emby_app::streaming::TranscodeParams {
            tracks: emby_app::streaming::TrackInventory::AudioOnly,
            video_codec: Some("h264".into()),
            audio_codec: Some("aac".into()),
            ..Default::default()
        },
        PlaybackOutput::Hls,
    );
    assert!(
        transcode_plan_policy_denial(
            &audio_only_perms,
            state.catalog_access(),
            &auth,
            &audio_only_encode,
        )
        .await
        .is_none(),
        "audio-only plan must not require EnableVideoPlaybackTranscoding"
    );
    let audio_only_copy = PlaybackPlan::new(
        &emby_app::streaming::TranscodeParams {
            tracks: emby_app::streaming::TrackInventory::AudioOnly,
            video_codec: Some("h264".into()),
            audio_codec: Some("copy".into()),
            ..Default::default()
        },
        PlaybackOutput::Hls,
    );
    assert_eq!(
        transcode_plan_policy_denial(
            &audio_only_perms,
            state.catalog_access(),
            &auth,
            &audio_only_copy,
        )
        .await
        .expect("audio-only copy must require EnablePlaybackRemuxing")
        .status(),
        StatusCode::FORBIDDEN
    );

    // 2. Seed an active HLS session and verify `HEAD /Videos/{id}/main.m3u8` and
    //    `HEAD /Videos/{id}/live.m3u8` never spawn FFmpeg and return `200 OK` with
    //    `application/vnd.apple.mpegurl`, `Cache-Control: no-cache`, and `Content-Length`,
    //    and that HLS segment fallback after `access_epoch` change without `MediaSourceId`
    //    enforces `EnableMediaPlayback == false` with `403 Forbidden` and cleans up the session!
    state
        .authorization
        .cache_user_policy(
            user_id,
            json!({
                "EnableMediaPlayback": true,
                "EnableVideoPlaybackTranscoding": true,
                "EnableAudioPlaybackTranscoding": true,
                "EnablePlaybackRemuxing": true,
            }),
        )
        .await;
    let seg_name = state
        .seed_hls(&tm, &services.encoders, user_id, "ps-head", 42, None)
        .await
        .unwrap();
    assert_eq!(tokio::fs::read(&spawn_log).await.unwrap().len(), 1);
    let routes = router()
        .with_state(routes_state)
        .layer(Extension(auth.clone()));

    for endpoint in ["main.m3u8", "live.m3u8"] {
        let head_req = axum::http::Request::head(format!(
            "/Videos/42/{endpoint}?PlaySessionId=ps-head&VideoCodec=h264&AudioCodec=aac"
        ))
        .body(Body::empty())
        .unwrap();
        let head_resp = routes.clone().oneshot(head_req).await.unwrap();
        assert_eq!(head_resp.status(), StatusCode::OK);
        assert_eq!(
            head_resp.headers()[header::CONTENT_TYPE],
            "application/vnd.apple.mpegurl"
        );
        assert_eq!(head_resp.headers()[header::CACHE_CONTROL], "no-cache");
        assert!(head_resp.headers().contains_key(header::CONTENT_LENGTH));
        assert!(
            to_bytes(head_resp.into_body(), 4096)
                .await
                .unwrap()
                .is_empty()
        );
    }
    assert_eq!(
        tokio::fs::read(&spawn_log).await.unwrap().len(),
        1,
        "HEAD on main.m3u8/live.m3u8 must never spawn FFmpeg"
    );

    // 3. Advance `visible_library_ids_epoch` by revoking `EnableMediaPlayback` and fetch segment
    //    WITHOUT `MediaSourceId`: fallback must deny with 403 and clean up the HLS session!
    state
        .accounts()
        .invalidate_user_authorization_cache(user_id)
        .await;
    state
        .authorization
        .cache_user_policy(
            user_id,
            json!({
                "EnableMediaPlayback": false,
            }),
        )
        .await;
    let mismatch = axum::http::Request::get(format!("/Videos/43/hls1/main/{seg_name}"))
        .body(Body::empty())
        .unwrap();
    let response = routes.clone().oneshot(mismatch).await.unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert!(tm.has_hls_session("ps-head"));

    let seg_req = axum::http::Request::get(format!("/Videos/42/hls1/main/{seg_name}"))
        .body(Body::empty())
        .unwrap();
    let seg_resp = routes.clone().oneshot(seg_req).await.unwrap();
    assert_eq!(seg_resp.status(), StatusCode::FORBIDDEN);
    assert!(
        !tm.has_hls_session("ps-head"),
        "revoked HLS session must be cleaned up on segment access denial"
    );

    let seg = state
        .seed_hls(&tm, &services.encoders, user_id, "ps-video", 42, None)
        .await
        .unwrap();
    state
        .accounts()
        .invalidate_user_authorization_cache(user_id)
        .await;
    state
        .authorization
        .cache_user_policy(
            user_id,
            json!({
                "EnableMediaPlayback":true, "EnableVideoPlaybackTranscoding":false,
            }),
        )
        .await;
    let req = axum::http::Request::get(format!("/Videos/42/hls1/main/{seg}"))
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        routes.clone().oneshot(req).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert!(!tm.has_hls_session("ps-video"));

    // 4. Deterministic 403 on `main.m3u8` slow-path refresh for a caller-owned active HLS
    //    session must also immediately retire the zombie FFmpeg session.
    let _ = state
        .seed_hls(
            &tm,
            &services.encoders,
            user_id,
            "ps-playlist-revoked",
            42,
            None,
        )
        .await
        .unwrap();
    assert!(tm.has_hls_session("ps-playlist-revoked"));
    state
        .accounts()
        .invalidate_user_authorization_cache(user_id)
        .await;
    state
        .authorization
        .cache_user_policy(
            user_id,
            json!({
                "EnableMediaPlayback": false,
            }),
        )
        .await;
    let playlist_req = axum::http::Request::get(
        "/Videos/42/main.m3u8?PlaySessionId=ps-playlist-revoked&VideoCodec=h264&AudioCodec=aac",
    )
    .body(Body::empty())
    .unwrap();
    assert_eq!(
        routes.oneshot(playlist_req).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert!(
        !tm.has_hls_session("ps-playlist-revoked"),
        "revoked HLS session must be retired immediately on main.m3u8 403 denial"
    );

    let _ = tokio::fs::remove_dir_all(&root).await;
}
