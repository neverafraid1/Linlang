use super::*;
fn test_api_state_for_subtitles(
    cache_dir: std::path::PathBuf,
    cloud_config: Result<emby_clouddrive::CloudDriveConfig, &'static str>,
) -> (
    SubtitleState,
    std::sync::Arc<emby_clouddrive::CloudDriveService>,
) {
    let config = emby_core::config::AppConfig {
        database_url: "postgres://localhost/unused".into(),
        database_max_connections: 1,
        redis_url: None,
        redis_key_prefix: "test".into(),
        server_host: "127.0.0.1".into(),
        server_port: 0,
        ffmpeg_path: std::path::PathBuf::from("/nonexistent/ffmpeg"),
        ffprobe_path: std::path::PathBuf::from("/nonexistent/ffprobe"),
        transcode_dir: cache_dir.join("transcodes"),
        cache_dir,
        config_dir: std::env::temp_dir(),
        data_dir: std::env::temp_dir(),
        server_id: "subtitle-gate-test".into(),
        web_dir: None,
    };
    let pool = emby_db::PgPool::connect_lazy(&config.database_url).unwrap();
    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    let (app, _, _) = crate::runtime::ServiceFactory::new(pool, config, tx, None);
    let cloud = emby_clouddrive::CloudDriveService::from_initial_config(cloud_config);
    let delivery = app.delivery(Default::default(), cloud.clone());
    (app.subtitles(delivery), cloud)
}

fn test_media_row(path: &str, strm_target: Option<&str>) -> crate::delivery::DeliverySource {
    crate::delivery::DeliverySource {
        id: 42,
        library_id: 1,
        path: Some(path.to_owned()),
        target: strm_target.map(str::to_owned),
        ..Default::default()
    }
}

#[tokio::test]
async fn attachments_respect_stream_kind_and_external_paths_before_opening_files() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _) = test_api_state_for_subtitles(dir.path().to_path_buf(), Ok(Default::default()));
    let mut row = test_media_row("/media/local.mkv", None);
    row.media_streams = serde_json::json!([
        {"Type":"Video","Index":0,"Path":row.path},
        {"Type":"Attachment","Index":1,"Path":"/media/font.ttf","IsExternal":true},
        {"Type":"Attachment","Index":2,"Path":"/media/legacy.otf"},
        {"Type":"Attachment","Index":3,"Path":row.path},
        {"Type":"Attachment","Index":4,"Path":row.path,"IsExternal":true},
        {"Type":"Attachment","Index":5,"Path":"/media/font.ttf","IsExternal":"false"}
    ]);
    for (index, name) in [(1, "font.ttf"), (2, "legacy.otf")] {
        let (path, filename) = resolve_attachment(&state, &row, index).await.unwrap();
        assert_eq!(path, PathBuf::from("/media").join(name));
        assert_eq!(filename, name);
    }
    for index in [-1, 0, 3, 4, 6] {
        assert!(matches!(
            resolve_attachment(&state, &row, index).await,
            Err(AppError::NotFound(_))
        ));
    }
    assert!(matches!(
        resolve_attachment(&state, &row, 5).await,
        Err(AppError::ValidationError(_))
    ));
}

#[tokio::test]
async fn embedded_subtitle_and_attachment_extraction_default_off_and_block_remote_strm() {
    let dir = tempfile::tempdir().unwrap();
    let (state, cloud) =
        test_api_state_for_subtitles(dir.path().to_path_buf(), Ok(Default::default()));
    let mut local_row = test_media_row("/media/local.mkv", None);
    let mut remote_row =
        test_media_row("/media/remote.strm", Some("https://cdn.example/movie.mkv"));
    for row in [&mut local_row, &mut remote_row] {
        row.media_streams = serde_json::json!([
            {"Type":"Attachment","Index":3,"Title":"font.ttf","Path":row.play_path()}
        ]);
    }

    // 1. Default off blocks even local embedded extraction without touching cache/ffmpeg.
    assert!(matches!(
        extract_embedded_subtitle_to_cache(&state, &local_row, 2, "srt").await,
        Err(crate::AppError::NotFound(msg)) if msg.contains("disabled")
    ));
    assert!(matches!(
        resolve_attachment(&state, &local_row, 3).await,
        Err(crate::AppError::NotFound(msg)) if msg.contains("disabled")
    ));
    assert!(!dir.path().join("subtitles").exists());
    assert!(!dir.path().join("attachments").exists());

    // 2. Even when globally enabled for local disks, remote STRM URLs remain isolated.
    {
        let mut rt = state.runtime_config.write().await;
        rt.enable_subtitle_extraction = true;
        rt.enable_on_the_fly_attachment_extraction = true;
    }
    assert!(matches!(
        extract_embedded_subtitle_to_cache(&state, &remote_row, 2, "srt").await,
        Err(crate::AppError::NotFound(msg)) if msg.contains("remote")
    ));
    assert!(matches!(
        resolve_attachment(&state, &remote_row, 3).await,
        Err(crate::AppError::NotFound(msg)) if msg.contains("remote")
    ));
    assert!(!dir.path().join("subtitles").exists());
    assert!(!dir.path().join("attachments").exists());

    // 3. CloudDrive2 mounts and scoped 302 direct-link paths are blocked on cache miss,
    //    while pre-existing cached subtitles remain readable.
    cloud.reconfigure(emby_clouddrive::CloudDriveConfig {
        cloud_drive_url: "http://127.0.0.1:19798".into(),
        api_token: "tok".into(),
        path_prefix_overrides: "/CloudNAS=>/mnt/cd2".into(),
        ..Default::default()
    });
    let cd_row = test_media_row("/mnt/cd2/115/Movie.mkv", None);
    assert!(matches!(
        extract_embedded_subtitle_to_cache(&state, &cd_row, 2, "vtt").await,
        Err(crate::AppError::NotFound(msg)) if msg.contains("CloudDrive2")
    ));
    assert!(!dir.path().join("subtitles").exists());

    let pre_cached = dir.path().join("subtitles/42/0-embedded-2.vtt");
    tokio::fs::create_dir_all(pre_cached.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&pre_cached, b"WEBVTT\n\n").await.unwrap();
    assert_eq!(
        extract_embedded_subtitle_to_cache(&state, &cd_row, 2, "vtt")
            .await
            .unwrap(),
        pre_cached
    );
    let mut replacement = cd_row;
    replacement.content_revision += 1;
    assert!(matches!(
        extract_embedded_subtitle_to_cache(&state, &replacement, 2, "vtt").await,
        Err(crate::AppError::NotFound(msg)) if msg.contains("CloudDrive2")
    ));
}

#[tokio::test]
async fn unavailable_mount_policy_blocks_only_uncached_embedded_subtitle_extraction() {
    let dir = tempfile::tempdir().unwrap();
    let (state, cloud) = test_api_state_for_subtitles(dir.path().to_path_buf(), Err("unreadable"));
    state
        .runtime_config
        .write()
        .await
        .enable_subtitle_extraction = true;
    let input = dir.path().join("movie.mkv");
    tokio::fs::write(&input, b"media").await.unwrap();
    let mut row = test_media_row(input.to_str().unwrap(), None);
    let external = input.with_extension("srt");
    tokio::fs::write(&external, b"external").await.unwrap();
    row.media_streams = serde_json::json!([
        {"Type":"Subtitle","Index":2,"Codec":"srt","Path":input,"IsExternal":false},
        {"Type":"Subtitle","Index":3,"Codec":"srt","Path":external,"IsExternal":true},
        {"Type":"Subtitle","Index":4,"Codec":"srt","Path":external},
        {"Type":"Subtitle","Index":5,"Codec":"srt","Path":input,"IsExternal":"false"},
        {"Type":"Subtitle","Index":6,"Codec":"srt","Path":input},
        {"Type":"Subtitle","Index":7,"Codec":"srt","Path":external,"IsExternal":false},
        {"Type":"Subtitle","Index":8,"Codec":"srt","Path":input,"IsExternal":true}
    ]);
    let extract = async || {
        cached_extraction(
            &state,
            &row,
            "subtitles",
            "embedded-2.srt".into(),
            |_, _| async {
                panic!("configuration failures must not open a mounted subtitle source")
            },
        )
        .await
    };
    assert!(matches!(
        extract().await,
        Err(AppError::ServiceUnavailable(_))
    ));
    cloud.reconfigure(Default::default());
    assert!(
        state
            .delivery
            .direct_link
            .apply_persisted(Some("{"))
            .is_err()
    );
    assert!(matches!(
        extract().await,
        Err(AppError::Playback(
            emby_playback::PlaybackError::DirectLinkUnavailable
        ))
    ));
    assert_eq!(
        resolve_subtitle_path(&state, &row, None, 3, "srt")
            .await
            .unwrap(),
        external.to_string_lossy()
    );
    let cached = dir.path().join("subtitles/42/0-embedded-2.srt");
    tokio::fs::create_dir_all(cached.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&cached, b"cached").await.unwrap();
    assert_eq!(extract().await.unwrap(), cached);
    assert_eq!(
        resolve_subtitle_path(&state, &row, None, 2, "srt")
            .await
            .unwrap(),
        cached.to_string_lossy()
    );
    assert_eq!(
        resolve_subtitle_path(&state, &row, None, 4, "srt")
            .await
            .unwrap(),
        external.to_string_lossy()
    );
    for index in [5, 8] {
        assert!(matches!(
            resolve_subtitle_path(&state, &row, None, index, "srt").await,
            Err(AppError::ValidationError(_))
        ));
    }
    for index in [6, 7] {
        let extracted = cached.with_file_name(format!("0-embedded-{index}.srt"));
        tokio::fs::write(&extracted, b"cached").await.unwrap();
        assert_eq!(
            resolve_subtitle_path(&state, &row, None, index, "srt")
                .await
                .unwrap(),
            extracted.to_string_lossy()
        );
    }

    // A successful live reload with no policies enables ordinary local files.
    state.delivery.direct_link.apply_persisted(None).unwrap();
    let output = cached_extraction(
        &state,
        &row,
        "subtitles",
        "embedded-2.vtt".into(),
        |_, temp| async move {
            tokio::fs::write(temp, b"WEBVTT").await?;
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(tokio::fs::read(output).await.unwrap(), b"WEBVTT");
}

#[tokio::test]
async fn cancelled_extraction_keeps_cache_lock_until_publish() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _cloud) =
        test_api_state_for_subtitles(dir.path().to_path_buf(), Ok(Default::default()));
    let row = test_media_row("/media/local.mkv", None);
    let path = dir
        .path()
        .join("attachments")
        .join(row.id.to_string())
        .join("0-font.ttf");
    let lock = state.media_extraction_lock(path.to_string_lossy().into_owned());
    let (started, ready) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    let caller = tokio::spawn(async move {
        cached_extraction(
            &state,
            &row,
            "attachments",
            "font.ttf".into(),
            move |_, temp| async move {
                tokio::fs::write(&temp, b"font").await?;
                started.send(()).unwrap();
                resume.await.unwrap();
                Ok(())
            },
        )
        .await
    });
    ready.await.unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    assert!(lock.try_lock().is_err());
    assert!(!tokio::fs::try_exists(&path).await.unwrap());
    release.send(()).unwrap();
    let _done = lock.lock().await;
    assert_eq!(tokio::fs::read(path).await.unwrap(), b"font");
}
