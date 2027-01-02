use super::*;

fn test_api_state_for_subtitles_with_roots(
    cache_dir: std::path::PathBuf,
    cloud_config: Result<emby_clouddrive::CloudDriveConfig, &'static str>,
    library_roots: Vec<PathBuf>,
) -> (
    SubtitleState,
    std::sync::Arc<emby_clouddrive::CloudDriveService>,
) {
    let config = emby_core::config::AppConfig {
        database_url: "postgres://localhost/unused".into(),
        database_max_connections: 1,
        server_host: "127.0.0.1".into(),
        server_port: 0,
        ffmpeg_path: std::path::PathBuf::from("/nonexistent/ffmpeg"),
        ffprobe_path: std::path::PathBuf::from("/nonexistent/ffprobe"),
        transcode_dir: cache_dir.join("transcodes"),
        cache_dir: cache_dir.clone(),
        config_dir: cache_dir.join("config"),
        data_dir: cache_dir.join("data"),
        server_id: "subtitle-gate-test".into(),
        web_dir: None,
    };
    let pool = emby_db::PgPool::connect_lazy(&config.database_url).unwrap();
    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    let (app, _, _) = crate::runtime::ServiceFactory::new(pool, config, tx);
    let cloud = emby_clouddrive::CloudDriveService::from_initial_config(cloud_config);
    let delivery = app
        .delivery(Default::default(), cloud.clone())
        .with_test_library_roots(library_roots);
    (app.subtitles(delivery), cloud)
}

fn test_api_state_for_subtitles(
    cache_dir: std::path::PathBuf,
    cloud_config: Result<emby_clouddrive::CloudDriveConfig, &'static str>,
) -> (
    SubtitleState,
    std::sync::Arc<emby_clouddrive::CloudDriveService>,
) {
    test_api_state_for_subtitles_with_roots(cache_dir.clone(), cloud_config, vec![cache_dir])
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
async fn attachments_respect_stream_kind_and_external_paths_and_reject_outside_roots() {
    let dir = tempfile::tempdir().unwrap();
    let lib_dir = dir.path().join("media");
    let outside_dir = dir.path().join("outside");
    tokio::fs::create_dir_all(&lib_dir).await.unwrap();
    tokio::fs::create_dir_all(&outside_dir).await.unwrap();
    let movie = lib_dir.join("local.mkv");
    let font = lib_dir.join("font.ttf");
    let legacy = lib_dir.join("legacy.otf");
    let secret = outside_dir.join("secret.env");
    tokio::fs::write(&movie, b"mkv").await.unwrap();
    tokio::fs::write(&font, b"ttf").await.unwrap();
    tokio::fs::write(&legacy, b"otf").await.unwrap();
    tokio::fs::write(&secret, b"SECRET=1").await.unwrap();

    let (state, _) = test_api_state_for_subtitles_with_roots(
        dir.path().to_path_buf(),
        Ok(Default::default()),
        vec![lib_dir.clone()],
    );
    let mut row = test_media_row(movie.to_str().unwrap(), None);
    row.media_streams = serde_json::json!([
        {"Type":"Video","Index":0,"Path":row.path},
        {"Type":"Attachment","Index":1,"Path":font,"IsExternal":true},
        {"Type":"Attachment","Index":2,"Path":legacy},
        {"Type":"Attachment","Index":3,"Path":row.path},
        {"Type":"Attachment","Index":4,"Path":row.path,"IsExternal":true},
        {"Type":"Attachment","Index":5,"Path":font,"IsExternal":"false"},
        {"Type":"Attachment","Index":7,"Path":secret,"IsExternal":true}
    ]);
    let canon_lib = tokio::fs::canonicalize(&lib_dir).await.unwrap();
    for (index, name) in [(1, "font.ttf"), (2, "legacy.otf")] {
        let (path, filename) = resolve_attachment(&state, &row, index).await.unwrap();
        assert_eq!(path, canon_lib.join(name));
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
    // External attachment outside library root (e.g. injected via legacy DB row) is Forbidden.
    assert!(matches!(
        resolve_attachment(&state, &row, 7).await,
        Err(AppError::Forbidden(_))
    ));
}

#[tokio::test]
async fn embedded_subtitle_and_attachment_extraction_default_off_and_block_remote_and_cd2() {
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

    // 3. CloudDrive2 mounts and scoped 302 direct-link paths are blocked on cache miss
    //    for BOTH embedded subtitles AND embedded attachments, while pre-existing cached
    //    artifacts remain readable.
    cloud.reconfigure(emby_clouddrive::CloudDriveConfig {
        cloud_drive_url: "http://127.0.0.1:19798".into(),
        api_token: "tok".into(),
        path_prefix_overrides: "/CloudNAS=>/mnt/cd2".into(),
        ..Default::default()
    });
    let mut cd_row = test_media_row("/mnt/cd2/115/Movie.mkv", None);
    cd_row.media_streams = serde_json::json!([
        {"Type":"Attachment","Index":3,"Title":"font.ttf","Path":cd_row.play_path()}
    ]);
    assert!(matches!(
        extract_embedded_subtitle_to_cache(&state, &cd_row, 2, "vtt").await,
        Err(crate::AppError::NotFound(msg)) if msg.contains("CloudDrive2")
    ));
    assert!(matches!(
        resolve_attachment(&state, &cd_row, 3).await,
        Err(crate::AppError::NotFound(msg)) if msg.contains("CloudDrive2")
    ));
    assert!(!dir.path().join("subtitles").exists());
    assert!(!dir.path().join("attachments").exists());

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
    let pre_cached_att = dir.path().join("attachments/42/0-3_font.ttf");
    tokio::fs::create_dir_all(pre_cached_att.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&pre_cached_att, b"TTF-FONT")
        .await
        .unwrap();
    let (att_path, att_name) = resolve_attachment(&state, &cd_row, 3).await.unwrap();
    assert_eq!(
        att_path,
        tokio::fs::canonicalize(&pre_cached_att).await.unwrap()
    );
    assert_eq!(att_name, "font.ttf");

    let mut replacement = cd_row;
    replacement.content_revision += 1;
    assert!(matches!(
        extract_embedded_subtitle_to_cache(&state, &replacement, 2, "vtt").await,
        Err(crate::AppError::NotFound(msg)) if msg.contains("CloudDrive2")
    ));
    assert!(matches!(
        resolve_attachment(&state, &replacement, 3).await,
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
    let canon_external = tokio::fs::canonicalize(&external).await.unwrap();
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
        canon_external.to_string_lossy()
    );
    let cached = dir.path().join("subtitles/42/0-embedded-2.srt");
    tokio::fs::create_dir_all(cached.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&cached, b"cached").await.unwrap();
    let canon_cached = tokio::fs::canonicalize(&cached).await.unwrap();
    assert_eq!(extract().await.unwrap(), cached);
    assert_eq!(
        resolve_subtitle_path(&state, &row, None, 2, "srt")
            .await
            .unwrap(),
        canon_cached.to_string_lossy()
    );
    assert_eq!(
        resolve_subtitle_path(&state, &row, None, 4, "srt")
            .await
            .unwrap(),
        canon_external.to_string_lossy()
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
        let canon_extracted = tokio::fs::canonicalize(&extracted).await.unwrap();
        assert_eq!(
            resolve_subtitle_path(&state, &row, None, index, "srt")
                .await
                .unwrap(),
            canon_extracted.to_string_lossy()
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
    let movie = dir.path().join("local.mkv");
    tokio::fs::write(&movie, b"mkv").await.unwrap();
    let (state, _cloud) =
        test_api_state_for_subtitles(dir.path().to_path_buf(), Ok(Default::default()));
    let row = test_media_row(movie.to_str().unwrap(), None);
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

#[test]
fn managed_subtitle_validation_rejects_binary_html_nul_and_oversized_payloads() {
    assert!(
        validate_managed_subtitle_content("srt", b"1\n00:00:00,000 --> 00:00:01,000\nhi\n").is_ok()
    );
    assert!(
        validate_managed_subtitle_content("vtt", b"WEBVTT\n\n00:00:01.000 --> 00:00:02.000\nhi\n")
            .is_ok()
    );
    // UTF-16 BOM text subtitles contain NUL bytes legitimately.
    assert!(validate_managed_subtitle_content("srt", b"\xff\xfe1\x00\n\x00").is_ok());

    for (fmt, payload) in [
        ("zip", b"hello".as_slice()),
        ("srt", b"".as_slice()),
        ("srt", b"   \r\n\t  ".as_slice()),
        ("srt", b"\x7fELF\x02\x01\x01\x00".as_slice()),
        ("srt", b"PK\x03\x04zipdata".as_slice()),
        (
            "srt",
            b"<!DOCTYPE html><html><body>blocked</body></html>".as_slice(),
        ),
        ("vtt", b"\xef\xbb\xbf<html>error</html>".as_slice()),
        ("ass", b"hello\x00world".as_slice()),
    ] {
        assert!(
            validate_managed_subtitle_content(fmt, payload).is_err(),
            "expected validation error for format={fmt}"
        );
    }
}

#[tokio::test]
async fn external_subtitle_read_rejects_symlink_escape_outside_library_root() {
    let dir = tempfile::tempdir().unwrap();
    let lib_dir = dir.path().join("library");
    let outside_dir = dir.path().join("outside");
    tokio::fs::create_dir_all(&lib_dir).await.unwrap();
    tokio::fs::create_dir_all(&outside_dir).await.unwrap();
    let secret = outside_dir.join("secret.srt");
    tokio::fs::write(&secret, b"1\n00:00:00,000 --> 00:00:01,000\nsecret\n")
        .await
        .unwrap();
    let movie = lib_dir.join("movie.mkv");
    tokio::fs::write(&movie, b"mkv").await.unwrap();

    #[cfg(unix)]
    {
        let link = lib_dir.join("escape.srt");
        std::os::unix::fs::symlink(&secret, &link).unwrap();
        let (state, _) = test_api_state_for_subtitles_with_roots(
            dir.path().to_path_buf(),
            Ok(Default::default()),
            vec![lib_dir],
        );
        let mut row = test_media_row(movie.to_str().unwrap(), None);
        row.media_streams = serde_json::json!([
            {"Type":"Subtitle","Index":1,"Codec":"srt","IsExternal":true,"Path":link}
        ]);
        assert!(matches!(
            open_resolved_subtitle(&state, &row, None, 1, "srt").await,
            Err(AppError::Forbidden(_))
        ));
    }
}

#[test]
fn restore_deleted_subtitle_stream_reconciles_by_path_and_allocates_fresh_index() {
    let delete_path = std::path::Path::new("/data/subtitles/42/old.srt");
    let removed = serde_json::json!({
        "Index": 3,
        "Type": "Subtitle",
        "IsExternal": true,
        "Path": "/data/subtitles/42/old.srt",
    });

    // 1. Original index still free -> restores with original index 3.
    let mut free_streams = vec![
        serde_json::json!({"Index": 0, "Type": "Video"}),
        serde_json::json!({"Index": 1, "Type": "Audio"}),
    ];
    assert!(
        management::restore_deleted_subtitle_stream(
            &mut free_streams,
            removed.clone(),
            delete_path,
        )
        .unwrap()
    );
    assert_eq!(free_streams.len(), 3);
    assert_eq!(free_streams[2]["Index"], 3);
    assert_eq!(free_streams[2]["Path"], "/data/subtitles/42/old.srt");

    // 2. Duplicate path already restored -> idempotent no-op.
    assert!(
        !management::restore_deleted_subtitle_stream(
            &mut free_streams,
            removed.clone(),
            delete_path,
        )
        .unwrap()
    );
    assert_eq!(free_streams.len(), 3);

    // 3. Another stream took index 3 -> still restores by allocating free index 4!
    let mut reused_streams = vec![
        serde_json::json!({"Index": 0, "Type": "Video"}),
        serde_json::json!({
            "Index": 3,
            "Type": "Subtitle",
            "IsExternal": true,
            "Path": "/data/subtitles/42/new.srt",
        }),
    ];
    assert!(
        management::restore_deleted_subtitle_stream(&mut reused_streams, removed, delete_path)
            .unwrap()
    );
    assert_eq!(reused_streams.len(), 3);
    assert_eq!(reused_streams[2]["Index"], 4);
    assert_eq!(reused_streams[2]["Path"], "/data/subtitles/42/old.srt");
}

#[cfg(unix)]
#[tokio::test]
async fn cached_extraction_rejects_symlink_library_pointing_to_cd2_or_302_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let cd2_mount = dir.path().join("mnt_cd2");
    let dl_real = dir.path().join("dl_real");
    let local_dir = dir.path().join("local_lib");
    for d in [&cd2_mount, &dl_real, &local_dir] {
        tokio::fs::create_dir_all(d).await.unwrap();
    }
    let cd2_movie = cd2_mount.join("movie.mkv");
    let dl_movie = dl_real.join("series.mkv");
    let local_movie = local_dir.join("local.mkv");
    tokio::fs::write(&cd2_movie, b"cd2-mkv").await.unwrap();
    tokio::fs::write(&dl_movie, b"302-mkv").await.unwrap();
    tokio::fs::write(&local_movie, b"local-mkv").await.unwrap();

    let cd2_lib_link = dir.path().join("lib_cd2_symlink");
    let dl_lib_link = dir.path().join("lib_302_symlink");
    let dl_prefix_link = dir.path().join("dl_prefix_symlink");
    std::os::unix::fs::symlink(&cd2_mount, &cd2_lib_link).unwrap();
    std::os::unix::fs::symlink(&dl_real, &dl_lib_link).unwrap();
    std::os::unix::fs::symlink(&dl_real, &dl_prefix_link).unwrap();

    let (state, cloud) = test_api_state_for_subtitles_with_roots(
        dir.path().to_path_buf(),
        Ok(Default::default()),
        vec![cd2_lib_link.clone(), dl_lib_link.clone(), local_dir.clone()],
    );
    state.delivery.accounts.db.close().await;
    {
        let mut rt = state.runtime_config.write().await;
        rt.enable_subtitle_extraction = true;
        rt.enable_on_the_fly_attachment_extraction = true;
    }

    // 1. Symlinked media library pointing into an active CloudDrive2 mount must be rejected,
    //    while a genuine local file outside CD2 still succeeds under the same seeded CD2 state.
    cloud.reconfigure(emby_clouddrive::CloudDriveConfig {
        cloud_drive_url: "http://127.0.0.1:19798".into(),
        api_token: "tok".into(),
        path_prefix_overrides: format!("/CloudNAS=>{}", cd2_mount.to_string_lossy()),
        ..Default::default()
    });
    cloud
        .seed_mounts_for_test(vec![emby_clouddrive::proto::MountPoint {
            mount_path: "/CloudNAS".into(),
            source_dir: "/".into(),
            is_mounted: true,
            ..Default::default()
        }])
        .await;
    let cd2_via_symlink = cd2_lib_link.join("movie.mkv");
    let cd2_row = test_media_row(cd2_via_symlink.to_str().unwrap(), None);
    let cd2_err = cached_extraction(
        &state,
        &cd2_row,
        "subtitles",
        "embedded-2.srt".into(),
        |_, _| async { panic!("symlink into CloudDrive2 mount must never run extraction") },
    )
    .await;
    assert!(matches!(
        cd2_err,
        Err(AppError::NotFound(msg)) if msg.contains("CloudDrive2")
    ));
    let local_row = test_media_row(local_movie.to_str().unwrap(), None);
    let extracted_under_cd2 = cached_extraction(
        &state,
        &local_row,
        "subtitles",
        "embedded-1.vtt".into(),
        |_, temp| async move {
            tokio::fs::write(temp, b"WEBVTT\n\n").await?;
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(
        tokio::fs::read(extracted_under_cd2).await.unwrap(),
        b"WEBVTT\n\n"
    );

    // 2. Symlinked media library pointing into a 302 DirectLink prefix (including when
    //    the configured 302 prefix itself is a symlink) must also be rejected.
    cloud.reconfigure(Default::default());
    state
        .delivery
        .direct_link
        .apply_config(emby_playback::direct_link::DirectLinkConfig {
            enabled: true,
            resolver_url: "https://resolver.example.com/resolve".into(),
            library_ids: vec![1],
            path_prefixes: vec![dl_prefix_link.to_string_lossy().into_owned()],
            ..Default::default()
        });
    let dl_via_symlink = dl_lib_link.join("series.mkv");
    let dl_row = test_media_row(dl_via_symlink.to_str().unwrap(), None);
    let dl_err = cached_extraction(
        &state,
        &dl_row,
        "attachments",
        "3_font.ttf".into(),
        |_, _| async { panic!("symlink into 302 prefix must never run extraction") },
    )
    .await;
    assert!(matches!(
        dl_err,
        Err(AppError::NotFound(msg)) if msg.contains("CloudDrive2")
    ));

    // 3. Genuine local file outside CD2/302 prefixes still extracts cleanly.
    let local_row = test_media_row(local_movie.to_str().unwrap(), None);
    let extracted = cached_extraction(
        &state,
        &local_row,
        "subtitles",
        "embedded-2.vtt".into(),
        |_, temp| async move {
            tokio::fs::write(temp, b"WEBVTT\n\n").await?;
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(tokio::fs::read(extracted).await.unwrap(), b"WEBVTT\n\n");
}

#[tokio::test]
async fn cached_embedded_subtitle_and_attachment_bypass_db_and_library_roots() {
    let dir = tempfile::tempdir().unwrap();
    let config = emby_core::config::AppConfig {
        database_url: "postgres://localhost/unused".into(),
        database_max_connections: 1,
        server_host: "127.0.0.1".into(),
        server_port: 0,
        ffmpeg_path: PathBuf::from("/nonexistent/ffmpeg"),
        ffprobe_path: PathBuf::from("/nonexistent/ffprobe"),
        transcode_dir: dir.path().join("transcodes"),
        cache_dir: dir.path().join("cache"),
        config_dir: dir.path().join("config"),
        data_dir: dir.path().join("data"),
        server_id: "s4-3-cache-fastpath".into(),
        web_dir: None,
    };
    let app = crate::runtime::ServiceFactory::isolated(config).unwrap();
    app.db.close().await;
    // Deliberately leave `test_library_roots = None` with closed DB so any library
    // policy DB lookup fails immediately.
    let services = app.isolated_wiring().finish();
    {
        let mut rt = services.subtitles.runtime_config.write().await;
        rt.enable_subtitle_extraction = true;
        rt.enable_on_the_fly_attachment_extraction = true;
    }

    let cached_sub = dir.path().join("cache/subtitles/42/0-embedded-2.vtt");
    let cached_att = dir.path().join("cache/attachments/42/0-3_font.ttf");
    tokio::fs::create_dir_all(cached_sub.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::create_dir_all(cached_att.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(
        &cached_sub,
        b"WEBVTT\n\n00:00:00.000 --> 00:00:01.000\nok\n",
    )
    .await
    .unwrap();
    tokio::fs::write(&cached_att, b"TTF-DATA").await.unwrap();

    let mut row = test_media_row("/mnt/wedged_fuse/movie.mkv", None);
    row.media_streams = serde_json::json!([
        {"Type": "Subtitle", "Index": 2, "Codec": "subrip", "IsExternal": false},
        {"Type": "Attachment", "Index": 3, "Title": "font.ttf", "IsExternal": false}
    ]);

    let opened_sub = open_resolved_subtitle(&services.subtitles, &row, None, 2, "vtt")
        .await
        .unwrap();
    assert_eq!(
        opened_sub.canonical_path,
        tokio::fs::canonicalize(&cached_sub).await.unwrap()
    );
    let (opened_att, filename) = open_attachment(&services.subtitles, &row, 3).await.unwrap();
    assert_eq!(filename, "font.ttf");
    assert_eq!(
        opened_att.canonical_path,
        tokio::fs::canonicalize(&cached_att).await.unwrap()
    );
}
