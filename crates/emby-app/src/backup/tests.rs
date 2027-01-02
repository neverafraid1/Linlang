use super::*;

// Set up and inspect fixtures synchronously outside the async runtime.
fn test_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn test_config(root: &Path) -> AppConfig {
    AppConfig {
        database_url: String::new(),
        database_max_connections: 2,
        server_host: "localhost".into(),
        server_port: 0,
        ffmpeg_path: "ffmpeg".into(),
        ffprobe_path: "ffprobe".into(),
        transcode_dir: root.join("transcodes"),
        config_dir: root.join("config"),
        cache_dir: root.join("cache"),
        data_dir: root.join("data"),
        server_id: "test".into(),
        web_dir: None,
    }
}

#[test]
fn staging_and_live_trees_must_be_disjoint_before_backup_or_restore() {
    let root = tempfile::tempdir().unwrap();
    test_runtime().block_on(async {
        let mut config = test_config(root.path());
        let backups = config.data_dir.join(BACKUP_DIR_NAME);
        tokio::fs::create_dir_all(&backups).await.unwrap();
        // Separate children of DATA_DIR are valid even on a fresh installation.
        config.cache_dir = config.data_dir.join("cache");
        check_backup_roots(&config, &backups).await.unwrap();
        assert!(!tokio::fs::try_exists(&config.cache_dir).await.unwrap());
        for invalid in [
            config.data_dir.clone(),
            config.cache_dir.clone(),
            config.cache_dir.join("nested"),
            backups.join("nested"),
            config.data_dir.join("fonts"),
        ] {
            config.config_dir = invalid;
            assert!(matches!(
                check_backup_roots(&config, &backups).await,
                Err(AppError::ValidationError(_))
            ));
        }
    });
}

#[test]
fn backup_and_restore_share_a_slot_that_is_released_on_drop_or_finish() {
    let status = Arc::new(StdMutex::new(BackupStatus::default()));
    let (snapshot, guard) =
        BackupOperationGuard::begin(&status, "backup", None, "Preparing full backup").unwrap();
    assert!(snapshot.running);
    assert!(snapshot.started_at.is_some());
    assert!(matches!(
        BackupOperationGuard::begin(&status, "restore", None, "Validating"),
        Err(AppError::ValidationError(message))
            if message == "A backup or restore operation is already running"
    ));
    drop(guard);
    {
        let interrupted = lock_status(&status);
        assert!(!interrupted.running);
        assert!(interrupted.completed_at.is_some());
        assert_eq!(
            interrupted.message.as_deref(),
            Some("Backup operation terminated unexpectedly")
        );
    }

    let name = new_upload_name();
    let (snapshot, guard) =
        BackupOperationGuard::begin(&status, "restore", Some(name.clone()), "Validating").unwrap();
    guard.finish(&Ok(()), "Restore completed");
    assert!(snapshot.running);
    assert!(snapshot.completed_at.is_none());
    let finished = lock_status(&status);
    assert!(!finished.running);
    assert!(finished.completed_at.is_some());
    assert_eq!(finished.backup_name, Some(name));
    assert_eq!(finished.message.as_deref(), Some("Restore completed"));
}

#[test]
fn shutdown_drains_the_restore_window_and_blocks_late_restore_admission() {
    let root = tempfile::tempdir().unwrap();
    test_runtime().block_on(async {
        let mut state = crate::runtime::tests::test_state().backups(Default::default(), None);
        state.config = Arc::new(test_config(root.path()));
        let dir = ensure_backup_directory(&state).await.unwrap();
        let point = RestorePoint::create(&dir).await.unwrap();
        let window = point.begin_restore(&state).await.unwrap();
        state
            .jobs
            .cancel_all_jobs(emby_core::jobs::CancelReason::ServerShutdown);
        let shutdown = state.clone();
        let drain = shutdown.wait_for_restore();
        tokio::pin!(drain);
        assert!(futures_util::poll!(&mut drain).is_pending());
        assert!(check_interrupted_restore(&state.config).await.is_err());
        // Preflight must stop before touching a binary, while installation
        // already admitted by the marker must finish even after shutdown.
        assert!(matches!(
            run_child(
                &mut Command::new("nonexistent-pg-tool"),
                PgOperation::Dump,
                Some(&state)
            )
            .await,
            Err(AppError::ServiceUnavailable(_))
        ));
        #[cfg(unix)]
        assert!(
            run_protected_restore(&state, &mut Command::new("cat"))
                .await
                .is_ok()
        );
        window.finish(&point).await.unwrap();
        assert!(futures_util::poll!(&mut drain).is_ready());
        assert!(matches!(
            point.begin_restore(&state).await,
            Err(AppError::ServiceUnavailable(_))
        ));
        check_interrupted_restore(&state.config).await.unwrap();
    });
}

#[test]
fn an_interrupted_restore_preserves_the_recovery_point_and_blocks_startup() {
    let root = tempfile::tempdir().unwrap();
    test_runtime().block_on(async {
        let mut state = crate::runtime::tests::test_state().backups(Default::default(), None);
        state.config = Arc::new(test_config(root.path()));
        check_interrupted_restore(&state.config).await.unwrap();
        let dir = ensure_backup_directory(&state).await.unwrap();
        let unavailable = RestorePoint::create(&dir).await.unwrap();
        tokio::fs::remove_dir(&unavailable.root).await.unwrap();
        assert!(unavailable.begin_restore(&state).await.is_err());
        check_interrupted_restore(&state.config).await.unwrap();

        let point = RestorePoint::create(&dir).await.unwrap();
        drop(point.begin_restore(&state).await.unwrap());
        let archive = tokio::fs::File::create(dir.join("unread")).await.unwrap();
        let mut restart = true;
        assert!(matches!(
            restore_backup(&state, archive, &mut restart).await,
            Err(AppError::ServiceUnavailable(_))
        ));
        assert!(!restart);
        assert!(point.begin_restore(&state).await.is_err());
        assert!(check_interrupted_restore(&state.config).await.is_err());
        assert_eq!(
            tokio::fs::read(dir.join(".restore-in-progress"))
                .await
                .unwrap(),
            point.root.as_os_str().as_encoded_bytes()
        );
    });
}

#[test]
fn archive_padding_and_uncompressed_size_limits_are_inclusive() {
    use std::io::Read;

    let padding = 1024 * 1024;
    assert!(ensure_no_trailing_archive_data(std::io::repeat(0).take(padding)).is_ok());
    assert!(ensure_no_trailing_archive_data(std::io::repeat(0).take(padding + 1)).is_err());
    let mut limits = ArchiveLimits::default();
    limits.record_entry(MAX_UNCOMPRESSED_BACKUP_BYTES).unwrap();
    assert!(limits.record_entry(1).is_err());
    assert!(limits.record_entry(u64::MAX).is_err());
    limits.entries = MAX_ARCHIVE_ENTRIES - 1;
    limits.record_entry(0).unwrap();
    assert!(limits.record_entry(0).is_err());
}

#[test]
fn recovery_copy_preserves_the_full_file() -> AppResult<()> {
    let root = tempfile::tempdir()?;
    let source = root.path().join("source");
    let copy = root.path().join("copy");
    write_fixture(&source.join("file"), b"original");
    test_runtime().block_on(copy_directory(
        &source,
        &copy,
        &mut RestoreDurability::default(),
    ))?;
    assert_eq!(std::fs::read(copy.join("file"))?, b"original");
    Ok(())
}

#[test]
fn backup_copies_only_referenced_originals_and_chapters_and_checks_blob_integrity() {
    let root = tempfile::tempdir().unwrap();
    let config = test_config(root.path());
    let tag = emby_metadata::images::image_content_tag(b"poster");
    let blob = format!("images/blobs/{}/{tag}.jpg", &tag[..2]);
    let originals = [&blob[..], "images/v1.jpg", "emby-import-images/avatar.jpg"];
    let chapter = "chapters/42/chapter_0001.jpg";
    let unowned = [
        "images/unreferenced.jpg",
        "images/rendered/variant.jpg",
        "bif/42/320/index.bif",
        "subtitles/42/a.srt",
        "attachments/42/font.ttf",
    ];
    let path = |name: &str| config.cache_dir.join(name).display().to_string();
    for name in originals.into_iter().chain(unowned).chain([chapter]) {
        write_fixture(&config.cache_dir.join(name), b"poster");
    }
    let paths = || BackupImagePaths {
        originals: originals
            .into_iter()
            .map(path)
            .chain([path(&blob), "/media/outside.jpg".into()])
            .collect(),
        chapters: vec![(42, path(chapter))],
        managed_subtitles: vec![],
    };
    let runtime = test_runtime();
    let data = runtime.block_on(round_trip_archive(root.path(), &config, paths()));
    for name in originals.into_iter().chain([chapter]) {
        assert_eq!(
            std::fs::read(data.join("cache").join(name)).unwrap(),
            b"poster"
        );
    }
    for name in unowned {
        assert!(!data.join("cache").join(name).exists());
    }
    runtime
        .block_on(artwork::verify(&config, &data, paths()))
        .unwrap();
    let staged = data.join("cache").join(&blob);
    std::fs::write(&staged, b"broken").unwrap();
    assert!(
        runtime
            .block_on(artwork::verify(&config, &data, paths()))
            .is_err()
    );
    std::fs::write(&staged, b"poster").unwrap();
    std::fs::remove_file(data.join("cache").join(chapter)).unwrap();
    assert!(
        runtime
            .block_on(artwork::verify(&config, &data, paths()))
            .is_err()
    );
}

#[test]
fn originals_only_restore_rejects_different_cache_root_before_maintenance() {
    let dir = tempfile::tempdir().unwrap();
    let source = test_config(&dir.path().join("source"));
    let mut target = test_config(&dir.path().join("target"));
    target.database_url = "postgres://localhost/linlang_backup_test".into();
    let tag = emby_metadata::images::image_content_tag(b"poster");
    let blob = source
        .cache_dir
        .join(format!("images/blobs/{}/{tag}.jpg", &tag[..2]));
    write_fixture(&blob, b"poster");
    let paths = || BackupImagePaths {
        originals: vec![blob.display().to_string()],
        chapters: vec![],
        managed_subtitles: vec![],
    };
    test_runtime().block_on(async {
        let data = round_trip_archive(dir.path(), &source, paths()).await;
        let mut state = crate::runtime::tests::test_state().backups(Default::default(), None);
        state.config = Arc::new(target);
        tokio::fs::create_dir_all(backups_dir(&state))
            .await
            .unwrap();
        let file = open_archive_file(&dir.path().join("backup.tar.gz"))
            .await
            .unwrap();
        let mut restart = false;
        let err = restore_backup(&state, file, &mut restart)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("managed image root"), "{err}");
        assert!(!state.db.is_closed());
        assert!(!restart);
        // Earlier v1 archives lack root metadata. Check the restored references
        // in the rollback window, without rejecting ordinary media-side files.
        assert!(
            artwork::verify(&state.config, &data, paths())
                .await
                .is_err()
        );
        let external = BackupImagePaths {
            originals: vec!["/media/films/images/poster.jpg".into()],
            chapters: vec![],
            managed_subtitles: vec![],
        };
        artwork::verify(&state.config, &data, external)
            .await
            .unwrap();
    });
}

#[test]
fn missing_unsafe_and_replaced_managed_images_abort_the_snapshot() {
    let root = tempfile::tempdir().unwrap();
    let config = test_config(root.path());
    let path = |name: &str| config.cache_dir.join(name).display().to_string();
    write_fixture(
        &root.path().join("private.jpg"),
        b"outside the artwork tree",
    );
    write_fixture(
        &config.cache_dir.join("chapters/1/frame.jpg"),
        b"other version",
    );
    let runtime = test_runtime();
    let reject = |originals, chapters| {
        let Ok(data) = tempfile::tempdir() else {
            panic!("temporary backup directory")
        };
        write_fixture(&data.path().join("database.dump"), b"dump");
        let result = runtime.block_on(create_archive(
            &config,
            data.path(),
            &data.path().join("archive.tar.gz"),
            BackupImagePaths {
                originals,
                chapters,
                managed_subtitles: vec![],
            },
        ));
        assert!(result.is_err());
    };
    reject(vec![path("images/missing.jpg")], vec![]);
    reject(vec![path("../private.jpg")], vec![]);
    reject(vec![], vec![(42, path("chapters/1/frame.jpg"))]);
    let tag = emby_metadata::images::image_content_tag(b"original");
    let blob = format!("images/blobs/{}/{tag}.jpg", &tag[..2]);
    write_fixture(&config.cache_dir.join(&blob), b"replaced");
    reject(vec![path(&blob)], vec![]);
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(root.path(), config.cache_dir.join("images/linked")).unwrap();
        reject(vec![path("images/linked/private.jpg")], vec![]);
        std::os::unix::fs::symlink(
            root.path().join("private.jpg"),
            config.cache_dir.join("images/alias.jpg"),
        )
        .unwrap();
        reject(vec![path("images/alias.jpg")], vec![]);
    }
}

#[test]
fn archive_names_are_restricted_to_safe_base_names() {
    assert!(is_backup_name("linlang-20260809.tar.gz"));
    assert!(!is_backup_name("../database.tar.gz"));
    assert!(!is_backup_name("backup.zip"));
    assert!(validate_backup_name(&new_upload_name()).is_ok());
    assert!(validate_backup_name(&format!("{}.tar.gz", "x".repeat(193))).is_ok());
    assert!(validate_backup_name(&format!("{}.tar.gz", "x".repeat(194))).is_err());
}

#[test]
fn archive_paths_reject_traversal_and_unexpected_roots() {
    let mut contents = ArchiveContents::default();
    contents
        .validate_path("data/cache/image.jpg", true, 1)
        .unwrap();
    for path in [
        "../database.dump",
        "data/subtitles/../other",
        "media/movie.mkv",
        "data/transcodes/segment.ts",
        "data/subtitles-other/1/sub.srt",
    ] {
        assert!(contents.validate_path(path, true, 1).is_err(), "{path}");
    }
}

#[test]
fn v1_requires_manifest_and_dump_but_allows_omitted_persistent_trees() {
    let mut contents = ArchiveContents::default();
    assert!(contents.finish().is_err());
    contents.validate_path("manifest.json", true, 1).unwrap();
    assert!(contents.finish().is_err());
    contents.validate_path("database.dump", true, 1).unwrap();
    contents.finish().unwrap();
    contents
        .validate_path("data/config/server-id", true, 1)
        .unwrap();
    contents.finish().unwrap();
}

fn write_archive_with_file(archive_path: &Path, entry: &str) {
    write_manifest_fixture(
        archive_path,
        &[entry],
        br#"{"format":"linlang-backup","version":1,"created_at":"2025-01-01T00:00:00Z"}"#,
    );
}

fn write_manifest_fixture(archive_path: &Path, entries: &[&str], manifest: &[u8]) {
    let file = std::fs::File::create(archive_path).unwrap();
    let encoder = flate2::write::GzEncoder::new(file, flate2::Compression::default());
    let mut archive = tar::Builder::new(encoder);
    for (path, bytes) in [
        ("manifest.json", manifest),
        ("database.dump", b"dump".as_slice()),
    ]
    .into_iter()
    .chain(entries.iter().map(|&path| (path, b"image".as_slice())))
    {
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o600);
        header.set_cksum();
        archive.append_data(&mut header, path, bytes).unwrap();
    }
    let encoder = archive.into_inner().unwrap();
    encoder.finish().unwrap();
}

#[test]
fn archive_validation_handles_spaces_without_relaxing_entry_types() {
    let directory = tempfile::tempdir().unwrap();
    let archive_path = directory.path().join("backup.tar.gz");
    write_archive_with_file(&archive_path, "data/cache/poster with space.jpg");
    let runtime = test_runtime();
    let result = runtime.block_on(inspect_archive(&archive_path));
    assert!(result.is_ok(), "{result:?}");
    for path in [
        "data",
        "data/config",
        "data/images",
        "data/cache",
        "data/subtitles",
        "data/fonts",
        "manifest.json",
        "database.dump",
    ] {
        write_archive_with_file(&archive_path, path);
        assert!(
            runtime.block_on(inspect_archive(&archive_path)).is_err(),
            "{path}"
        );
    }
}

#[test]
fn inspection_rejects_unrestorable_file_collisions() {
    let directory = tempfile::tempdir().unwrap();
    let archive = directory.path().join("collision.tar.gz");
    let runtime = test_runtime();
    for entries in [
        ["data/config/a", "data/config/a"],
        ["data/config/a/b", "data/config/a"],
        ["data/config/a", "data/config/a/b"],
    ] {
        write_manifest_fixture(
            &archive,
            &entries,
            br#"{"format":"linlang-backup","version":1,"created_at":"2025-01-01T00:00:00Z"}"#,
        );
        assert!(matches!(
            runtime.block_on(inspect_archive(&archive)),
            Err(AppError::ValidationError(_))
        ));
    }
}

#[test]
fn inspection_and_extraction_reject_invalid_manifests() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("bad.tar.gz");
    let rt = test_runtime();
    for manifest in [
        "{}",
        r#"{"format":"foreign","version":1,"created_at":"2025-01-01T00:00:00Z"}"#,
        r#"{"format":"linlang-backup","version":2,"created_at":"2025-01-01T00:00:00Z"}"#,
        r#"{"format":"linlang-backup","version":1,"created_at":"2025-01-01T00:00:00Z","unrecognized":true}"#,
    ] {
        write_manifest_fixture(&path, &["data/cache/image.jpg"], manifest.as_bytes());
        rt.block_on(async {
            assert!(matches!(
                inspect_archive(&path).await,
                Err(AppError::ValidationError(_))
            ));
            let file = open_archive_file(&path).await.unwrap();
            assert!(matches!(
                extract_archive(file, directory.path()).await,
                Err(AppError::ValidationError(_))
            ));
        });
    }
}

#[cfg(unix)]
#[test]
fn download_and_restore_reject_unlisted_symlinks_and_directories() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let backups = root.join("data/backups");
    let foreign = root.join("foreign");
    std::fs::write(&foreign, b"private").unwrap();
    std::fs::create_dir_all(backups.join("dir.tar.gz")).unwrap();
    std::os::unix::fs::symlink(&foreign, backups.join("link.tar.gz")).unwrap();
    let archive = backups.join("file.tar.gz");
    write_archive_with_file(&archive, "data/images/file.png");
    test_runtime().block_on(async {
        let mut context = crate::runtime::tests::test_state().backups(Default::default(), None);
        context.config = Arc::new(test_config(root));
        let listed = list_backups(&context).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].name, "file.tar.gz");
        for name in ["dir.tar.gz", "link.tar.gz", "missing.tar.gz"] {
            assert!(matches!(
                open_backup(&context, name).await,
                Err(AppError::NotFound(_))
            ));
            assert!(matches!(
                spawn_restore_job(context.clone(), name.to_owned()).await,
                Err(AppError::NotFound(_))
            ));
        }
        assert!(!context.status_snapshot().running);
        let file = open_backup(&context, "file.tar.gz").await.unwrap();
        tokio::fs::rename(&foreign, &archive).await.unwrap();
        let staging = root.join("extracted");
        extract_archive(file, &staging).await.unwrap();
        assert_eq!(
            tokio::fs::read(staging.join("data/images/file.png"))
                .await
                .unwrap(),
            b"image"
        );
    });
}

#[cfg(unix)]
#[tokio::test]
async fn backup_storage_is_private_from_creation_and_reports_existing_sharing()
-> Result<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::PermissionsExt;
    use tokio::io::AsyncWriteExt;

    let root = tempfile::tempdir()?;
    let mut state = crate::runtime::tests::test_state().backups(Default::default(), None);
    state.config = Arc::new(test_config(root.path()));
    let lock = own_backup_directory(&state.config).await?;
    let dir = ensure_backup_directory(&state).await?;
    assert_eq!(lock.metadata().await?.permissions().mode() & 0o777, 0o700);
    let staging = StagingDirectory::create(&dir, "backup").await?;
    tokio::fs::write(staging.path.join("database.dump"), b"dump").await?;
    let partial = dir.join(".created.tar.gz.part");
    create_archive(
        &state.config,
        &staging.path,
        &partial,
        BackupImagePaths::default(),
    )
    .await?;
    let archive = dir.join("created.tar.gz");
    tokio::fs::rename(&partial, &archive).await?;
    let bytes = tokio::fs::read(&archive).await?;
    let uploaded = upload(state.clone(), move |mut file| async move {
        assert_eq!(file.metadata().await?.permissions().mode() & 0o777, 0o600);
        file.write_all(&bytes).await?;
        file.flush().await?;
        Ok(bytes.len() as u64)
    })
    .await?;
    for path in [&archive, &dir.join(uploaded.name)] {
        let meta = tokio::fs::metadata(path).await?;
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        assert!(!report_backup_permissions(path, &meta));
    }
    for (path, mode) in [(&dir, 0o750), (&archive, 0o604), (&archive, 0o620)] {
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).await?;
        assert!(report_backup_permissions(
            path,
            &tokio::fs::metadata(path).await?
        ));
        assert_eq!(list_backups(&state).await?.len(), 2);
        assert_eq!(
            tokio::fs::metadata(path).await?.permissions().mode() & 0o777,
            mode
        );
    }
    staging.cleanup(&state).await?;
    Ok(())
}

#[test]
fn disconnected_upload_remains_owned_until_publication_or_cleanup() {
    use tokio::io::AsyncWriteExt;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("upload.tar.gz");
    write_archive_with_file(&path, "data/cache/img");
    let bytes = std::fs::read(&path).unwrap();
    test_runtime().block_on(async {
        let mut state = crate::runtime::tests::test_state().backups(Default::default(), None);
        state.config = Arc::new(test_config(dir.path()));
        let output = backups_dir(&state);
        assert!(list_backups(&state).await.unwrap().is_empty());
        assert!(!tokio::fs::try_exists(&output).await.unwrap());
        let (ready, started) = tokio::sync::oneshot::channel();
        let (resume, gate) = tokio::sync::oneshot::channel();
        let mut response = Box::pin(upload(state.clone(), move |mut file| async move {
            ready.send(()).unwrap();
            gate.await.unwrap();
            file.write_all(&bytes).await?;
            file.flush().await?;
            Ok(bytes.len() as u64)
        }));
        assert!(futures_util::poll!(&mut response).is_pending());
        started.await.unwrap();
        drop(response);
        assert!(state.status_snapshot().running);
        assert!(matches!(
            spawn_backup_job(state.clone()),
            Err(AppError::ValidationError(_))
        ));
        assert!(list_backups(&state).await.unwrap().is_empty());
        resume.send(()).unwrap();
        assert!(
            state
                .jobs
                .wait_for_active_jobs(Duration::from_secs(5))
                .await
        );
        let published = list_backups(&state).await.unwrap();
        assert_eq!(published.len(), 1);
        assert_eq!(
            state.status_snapshot().backup_name.as_deref(),
            Some(published[0].name.as_str())
        );
        let invalid = upload(state.clone(), |mut file| async move {
            file.write_all(b"corrupt").await?;
            file.flush().await?;
            Ok(7)
        })
        .await;
        assert!(matches!(invalid, Err(AppError::ValidationError(_))));
        assert!(!state.status_snapshot().running);
        let mut files = tokio::fs::read_dir(&output).await.unwrap();
        assert_eq!(
            files
                .next_entry()
                .await
                .unwrap()
                .unwrap()
                .file_name()
                .to_string_lossy(),
            published[0].name
        );
        assert!(files.next_entry().await.unwrap().is_none());
    });
}

#[test]
fn temp_file_guard_removes_part_file_on_drop_unless_disarmed() {
    let dir = tempfile::tempdir().unwrap();
    let leaked = dir.path().join(".upload.part");
    std::fs::write(&leaked, b"partial").unwrap();
    {
        let _guard = TempFileGuard::new(leaked.clone());
    }
    assert!(!leaked.exists(), "TempFileGuard must delete file on drop");

    let kept = dir.path().join(".kept.part");
    std::fs::write(&kept, b"complete").unwrap();
    {
        let mut guard = TempFileGuard::new(kept.clone());
        guard.disarm();
    }
    assert!(kept.exists(), "Disarmed TempFileGuard must keep file");
}

#[test]
fn dropped_staging_is_cleaned_without_removing_recovery_files() {
    let dir = tempfile::tempdir().unwrap();
    test_runtime().block_on(async {
        let staging = StagingDirectory::create(dir.path(), "restore")
            .await
            .unwrap();
        let point = RestorePoint::create(dir.path()).await.unwrap();
        let path = staging.path.clone();
        tokio::fs::write(point.database(), b"keep").await.unwrap();
        drop(staging);
        tokio::time::timeout(Duration::from_secs(2), async {
            while tokio::fs::try_exists(&path).await.unwrap() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(tokio::fs::read(point.database()).await.unwrap(), b"keep");
    });
}

#[test]
fn managed_subtitles_and_fonts_round_trip_and_restore_previous_contents_on_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let source = test_config(&dir.path().join("source"));
    let target = test_config(&dir.path().join("target"));
    write_fixture(&source.config_dir.join("server-id"), b"new server");
    write_fixture(&source.cache_dir.join("poster.jpg"), b"poster");
    write_fixture(&source.data_dir.join("images/avatar.jpg"), b"avatar");
    write_fixture(&source.data_dir.join("subtitles/42/sub.srt"), b"archived");
    let live = target.data_dir.join("subtitles/42/sub.srt");
    write_fixture(&live, b"previous");
    write_fixture(&target.data_dir.join("subtitles/42/old.srt"), b"old");
    write_fixture(&source.data_dir.join("fonts/new.ttf"), b"archived font");
    let fonts = target.data_dir.join("fonts");
    write_fixture(&fonts.join("old.ttf"), b"previous font");

    let runtime = test_runtime();
    let data = runtime.block_on(round_trip_archive(
        dir.path(),
        &source,
        BackupImagePaths {
            originals: vec![source.cache_dir.join("poster.jpg").display().to_string()],
            chapters: vec![],
            managed_subtitles: vec![],
        },
    ));
    assert_eq!(
        std::fs::read(data.join("subtitles/42/sub.srt")).unwrap(),
        b"archived"
    );
    let mut point = runtime.block_on(RestorePoint::create(dir.path())).unwrap();
    runtime
        .block_on(point.replace_directories(&target, &data))
        .unwrap();
    assert_eq!(std::fs::read(&live).unwrap(), b"archived");

    // Managed subtitles recorded in the DB must verify against the archive and
    // reject mismatched subtitle roots or missing subtitle files.
    let sub_root = tempfile::tempdir().unwrap();
    let sub_path = source.data_dir.join("subtitles/42/sub.srt");
    let sub_paths = || BackupImagePaths {
        originals: vec![],
        chapters: vec![],
        managed_subtitles: vec![emby_db::repo::images::BackupSubtitleStream {
            version_id: 42,
            managed: true,
            path: Some(sub_path.display().to_string()),
        }],
    };
    let sub_data = runtime.block_on(round_trip_archive(sub_root.path(), &source, sub_paths()));
    runtime
        .block_on(artwork::verify(&source, &sub_data, sub_paths()))
        .unwrap();
    // Different target data_dir rejects mismatched managed subtitle root.
    assert!(
        runtime
            .block_on(artwork::verify(&target, &sub_data, sub_paths()))
            .is_err()
    );
    // Legacy untagged external subtitle under `<data_dir>/subtitles/<id>/...` is
    // inventoried and fails closed on mismatched roots, while ordinary sibling
    // sidecars are ignored and do not require `managed_subtitle_root`.
    let legacy_untagged = || BackupImagePaths {
        originals: vec![],
        chapters: vec![],
        managed_subtitles: vec![
            emby_db::repo::images::BackupSubtitleStream {
                version_id: 42,
                managed: false,
                path: Some(sub_path.display().to_string()),
            },
            emby_db::repo::images::BackupSubtitleStream {
                version_id: 42,
                managed: false,
                path: Some("/media/movies/Film.en.srt".into()),
            },
        ],
    };
    assert!(legacy_untagged().has_managed_subtitles(&source.data_dir.join("subtitles")));
    assert!(
        !BackupImagePaths {
            originals: vec![],
            chapters: vec![],
            managed_subtitles: vec![emby_db::repo::images::BackupSubtitleStream {
                version_id: 42,
                managed: false,
                path: Some("/media/movies/Film.en.srt".into()),
            }],
        }
        .has_managed_subtitles(&source.data_dir.join("subtitles"))
    );
    runtime
        .block_on(artwork::verify(&source, &sub_data, legacy_untagged()))
        .unwrap();
    assert!(
        runtime
            .block_on(artwork::verify(&target, &sub_data, legacy_untagged()))
            .is_err()
    );
    // Explicitly managed stream with missing/null/non-string Path fails closed.
    let corrupt_managed = BackupImagePaths {
        originals: vec![],
        chapters: vec![],
        managed_subtitles: vec![emby_db::repo::images::BackupSubtitleStream {
            version_id: 42,
            managed: true,
            path: None,
        }],
    };
    assert!(
        runtime
            .block_on(artwork::verify(&source, &sub_data, corrupt_managed))
            .is_err()
    );
    // Deleting the staged subtitle file aborts verification.
    std::fs::remove_file(sub_data.join("subtitles/42/sub.srt")).unwrap();
    assert!(
        runtime
            .block_on(artwork::verify(&source, &sub_data, sub_paths()))
            .is_err()
    );
    assert!(!target.data_dir.join("subtitles/42/old.srt").exists());
    assert!(target.config_dir.join("server-id").exists());
    assert!(target.cache_dir.join("poster.jpg").exists());
    assert!(target.data_dir.join("images/avatar.jpg").exists());

    assert_eq!(
        std::fs::read(fonts.join("new.ttf")).unwrap(),
        b"archived font"
    );
    assert!(!fonts.join("old.ttf").exists());

    // Simulate a failure after the last directory was installed.
    runtime.block_on(point.rollback_directories()).unwrap();
    assert_eq!(std::fs::read(&live).unwrap(), b"previous");
    assert!(target.data_dir.join("subtitles/42/old.srt").exists());
    assert!(point.root.join("subtitles/42/sub.srt").exists());
    assert_eq!(
        std::fs::read(fonts.join("old.ttf")).unwrap(),
        b"previous font"
    );
    assert!(!fonts.join("new.ttf").exists());
    assert!(!target.config_dir.exists());
    assert!(!target.cache_dir.exists());
    assert!(!target.data_dir.join("images").exists());
}

fn write_fixture(path: &Path, bytes: &[u8]) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

// Synthetic archives exercise file validation independently of a live database.
async fn create_archive(
    config: &AppConfig,
    staging: &Path,
    archive: &Path,
    paths: BackupImagePaths,
) -> AppResult<()> {
    write_archive(
        config,
        staging,
        paths,
        create_private_file(archive).await?,
        None,
    )
    .await?;
    assert!(!tokio::fs::try_exists(staging.join("data")).await?);
    inspect_archive(archive).await
}

async fn round_trip_archive(root: &Path, config: &AppConfig, paths: BackupImagePaths) -> PathBuf {
    let staging = root.join("staging");
    let archive = root.join("backup.tar.gz");
    let extracted = root.join("extracted");
    tokio::fs::create_dir(&staging).await.unwrap();
    tokio::fs::write(staging.join("database.dump"), b"dump")
        .await
        .unwrap();
    create_archive(config, &staging, &archive, paths)
        .await
        .unwrap();
    inspect_archive(&archive).await.unwrap();
    extract_archive(open_archive_file(&archive).await.unwrap(), &extracted)
        .await
        .unwrap()
        .check_image_roots(config)
        .unwrap();
    validate_and_sync_staging(&extracted).await.unwrap();
    extracted.join("data")
}

#[test]
fn fresh_install_restores_subtitles_and_rollback_removes_new_directory() {
    let dir = tempfile::tempdir().unwrap();
    let source = test_config(&dir.path().join("source"));
    let target = test_config(&dir.path().join("target"));
    write_fixture(&source.data_dir.join("subtitles/42/sub.srt"), b"archived");

    let runtime = test_runtime();
    let data = runtime.block_on(round_trip_archive(
        dir.path(),
        &source,
        BackupImagePaths::default(),
    ));
    let mut point = runtime.block_on(RestorePoint::create(dir.path())).unwrap();
    runtime
        .block_on(point.replace_directories(&target, &data))
        .unwrap();
    let live = target.data_dir.join("subtitles");
    assert_eq!(std::fs::read(live.join("42/sub.srt")).unwrap(), b"archived");
    runtime.block_on(point.rollback_directories()).unwrap();
    assert!(!live.exists());
}

#[test]
fn legacy_v1_omitted_trees_restore_and_roll_back() {
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("legacy.tar.gz");
    // No directory headers, just the original manifest, dump and one file.
    write_archive_with_file(&archive, "data/config/server-id");
    let staging = dir.path().join("extracted");
    let target = test_config(&dir.path().join("live"));
    let stale = target.data_dir.join("images/stale.jpg");
    let subtitle = target.data_dir.join("subtitles/42/sub.srt");
    write_fixture(&stale, b"old");
    write_fixture(&subtitle, b"keep");
    let font = target.data_dir.join("fonts/original.ttf");
    write_fixture(&font, b"keep font");

    let runtime = test_runtime();
    runtime.block_on(inspect_archive(&archive)).unwrap();
    let file = runtime.block_on(open_archive_file(&archive)).unwrap();
    runtime.block_on(extract_archive(file, &staging)).unwrap();
    runtime
        .block_on(validate_and_sync_staging(&staging))
        .unwrap();
    let data = staging.join("data");
    for name in ["images", "cache", "subtitles", "fonts"] {
        assert!(!data.join(name).exists());
    }
    let mut point = runtime.block_on(RestorePoint::create(dir.path())).unwrap();
    runtime
        .block_on(point.replace_directories(&target, &data))
        .unwrap();
    assert_eq!(
        std::fs::read(target.config_dir.join("server-id")).unwrap(),
        b"image"
    );
    assert!(target.cache_dir.is_dir());
    assert!(target.data_dir.join("images").is_dir());
    assert!(!stale.exists());
    assert_eq!(std::fs::read(&font).unwrap(), b"keep font");
    assert_eq!(std::fs::read(&subtitle).unwrap(), b"keep");
    runtime.block_on(point.rollback_directories()).unwrap();
    assert_eq!(std::fs::read(&stale).unwrap(), b"old");
    assert_eq!(std::fs::read(&subtitle).unwrap(), b"keep");
    assert!(!target.config_dir.exists());
    assert!(!target.cache_dir.exists());
}

#[test]
fn omitted_subtitles_preserve_live_subtitles_and_explicit_empty_dirs_clear_files() {
    let dir = tempfile::tempdir().unwrap();
    let source = test_config(&dir.path().join("source"));
    let target = test_config(&dir.path().join("target"));
    write_fixture(&source.config_dir.join("server-id"), b"legacy");
    let live = target.data_dir.join("subtitles/42/sub.srt");
    write_fixture(&live, b"keep");
    let old = target.cache_dir.join("old");
    write_fixture(&old, b"old");

    let runtime = test_runtime();
    let data = runtime.block_on(round_trip_archive(
        dir.path(),
        &source,
        BackupImagePaths::default(),
    ));
    assert!(!data.join("subtitles").exists());
    assert!(data.join("cache").is_dir());
    assert!(data.join("images").is_dir());
    let mut point = runtime.block_on(RestorePoint::create(dir.path())).unwrap();
    runtime
        .block_on(point.replace_directories(&target, &data))
        .unwrap();
    assert_eq!(
        std::fs::read(target.config_dir.join("server-id")).unwrap(),
        b"legacy"
    );
    assert!(!old.exists());
    assert!(target.cache_dir.is_dir());
    assert!(!point.root.join("subtitles").exists());
    assert_eq!(std::fs::read(&live).unwrap(), b"keep");
    runtime.block_on(point.rollback_directories()).unwrap();
    assert!(old.exists());
    assert_eq!(std::fs::read(&live).unwrap(), b"keep");
}

#[test]
fn explicit_empty_subtitles_directory_clears_live_files_and_can_be_rolled_back() {
    let dir = tempfile::tempdir().unwrap();
    let source = test_config(&dir.path().join("source"));
    let target = test_config(&dir.path().join("target"));
    std::fs::create_dir_all(source.data_dir.join("subtitles")).unwrap();
    let live = target.data_dir.join("subtitles/42/sub.srt");
    write_fixture(&live, b"old");

    let runtime = test_runtime();
    let data = runtime.block_on(round_trip_archive(
        dir.path(),
        &source,
        BackupImagePaths::default(),
    ));
    assert!(data.join("subtitles").is_dir());
    let mut point = runtime.block_on(RestorePoint::create(dir.path())).unwrap();
    runtime
        .block_on(point.replace_directories(&target, &data))
        .unwrap();
    assert!(target.data_dir.join("subtitles").is_dir());
    assert!(!live.exists());
    runtime.block_on(point.rollback_directories()).unwrap();
    assert_eq!(std::fs::read(&live).unwrap(), b"old");
}

#[test]
fn failed_database_rollback_survives_staging_cleanup_with_previous_files() {
    let dir = tempfile::tempdir().unwrap();
    let staging = dir.path().join(".restore-test");
    let config = dir.path().join("config");
    std::fs::create_dir_all(staging.join("data/config")).unwrap();
    std::fs::create_dir(&config).unwrap();
    std::fs::write(config.join("old"), b"old").unwrap();
    let runtime = test_runtime();
    let mut point = runtime.block_on(RestorePoint::create(dir.path())).unwrap();
    std::fs::write(point.database(), b"rollback dump").unwrap();
    runtime
        .block_on(point.replace_directories(&test_config(dir.path()), &staging.join("data")))
        .unwrap();
    let files = runtime.block_on(point.rollback_directories());
    let error = point
        .check_rollback(
            &AppError::InternalError("install failed".into()),
            files,
            Err(AppError::InternalError("pg_restore failed".into())),
        )
        .unwrap_err();
    std::fs::remove_dir_all(&staging).unwrap();

    assert!(error.to_string().contains("pg_restore failed"));
    assert!(
        error
            .to_string()
            .contains(&point.root.display().to_string())
    );
    assert_eq!(std::fs::read(point.database()).unwrap(), b"rollback dump");
    assert!(point.root.join("config/old").exists());
    assert!(config.join("old").exists());
}

#[test]
fn rollback_reports_every_failure_and_continues_in_reverse_order() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = test_runtime();
    let mut point = runtime.block_on(RestorePoint::create(dir.path())).unwrap();
    let new_dir = dir.path().join("new");
    runtime
        .block_on(point.snapshot_directory(&new_dir, "images"))
        .unwrap();
    std::fs::create_dir(&new_dir).unwrap();
    for name in ["config", "cache"] {
        let live = dir.path().join(name);
        std::fs::create_dir(&live).unwrap();
        runtime
            .block_on(point.snapshot_directory(&live, name))
            .unwrap();
        std::fs::write(live, b"blocked").unwrap();
    }
    let error = runtime
        .block_on(point.rollback_directories())
        .unwrap_err()
        .to_string();
    assert!(error.contains("config") && error.contains("cache"));
    assert!(!new_dir.exists());
    assert!(point.root.join("config").is_dir());
    assert!(point.root.join("cache").is_dir());
}

#[cfg(target_os = "linux")]
#[test]
fn cross_device_snapshot_is_registered_before_live_contents_are_cleared() {
    use std::os::unix::fs::MetadataExt;

    let dir = tempfile::tempdir().unwrap();
    let Ok(mount) = tempfile::tempdir_in("/dev/shm") else {
        return;
    };
    if dir.path().metadata().unwrap().dev() == mount.path().metadata().unwrap().dev() {
        return;
    }
    let live = mount.path().join("cache");
    std::fs::create_dir(&live).unwrap();
    std::fs::write(live.join("first"), b"original").unwrap();
    std::fs::write(live.join("second"), b"keep").unwrap();
    let runtime = test_runtime();
    let mut point = runtime.block_on(RestorePoint::create(dir.path())).unwrap();
    runtime
        .block_on(point.snapshot_directory(&live, "cache"))
        .unwrap();
    // Simulate failure halfway through clearing a mounted directory.
    std::fs::remove_file(live.join("first")).unwrap();
    runtime.block_on(point.rollback_directories()).unwrap();
    assert_eq!(std::fs::read(live.join("first")).unwrap(), b"original");
    assert_eq!(std::fs::read(live.join("second")).unwrap(), b"keep");
    assert!(point.root.join("cache/first").exists());
}

#[test]
fn replace_persistent_directories_rolls_back_earlier_dirs_on_mid_loop_failure() {
    let dir = tempfile::tempdir().unwrap();
    let live_config = dir.path().join("live_config");
    std::fs::create_dir_all(&live_config).unwrap();
    std::fs::write(live_config.join("state.txt"), b"original-config").unwrap();

    // Point second live path under a regular file so moving/creating fails mid-loop
    let blocker_file = dir.path().join("blocker");
    std::fs::write(&blocker_file, b"not-a-dir").unwrap();
    let impossible_live_cache = blocker_file.join("cache");

    let restored_root = dir.path().join("restored");
    std::fs::create_dir_all(restored_root.join("config")).unwrap();
    std::fs::write(
        restored_root.join("config").join("state.txt"),
        b"restored-config",
    )
    .unwrap();
    std::fs::create_dir_all(restored_root.join("cache")).unwrap();

    let runtime = test_runtime();
    let mut point = runtime.block_on(RestorePoint::create(dir.path())).unwrap();
    let mut config = test_config(dir.path());
    config.config_dir = live_config.clone();
    config.cache_dir = impossible_live_cache;
    let result = runtime.block_on(point.replace_directories(&config, &restored_root));
    assert!(
        result.is_err(),
        "Expected mid-loop failure on invalid target"
    );
    runtime.block_on(point.rollback_directories()).unwrap();
    assert_eq!(
        std::fs::read_to_string(live_config.join("state.txt")).unwrap(),
        "original-config",
        "Earlier replaced directory must be rolled back when a later directory fails"
    );
}

#[test]
fn multi_member_gzip_archive_cannot_smuggle_invalid_entries_past_inspection() {
    let dir = tempfile::tempdir().unwrap();
    let member1 = dir.path().join("m1.tar.gz");
    let member2 = dir.path().join("m2.tar.gz");
    let combined = dir.path().join("combined.tar.gz");

    // Member 1: valid backup archive
    write_archive_with_file(&member1, "data/cache/ok.jpg");

    // Member 2: a second concatenated gzip stream containing an unsafe entry
    {
        let file = std::fs::File::create(&member2).unwrap();
        let encoder = flate2::write::GzEncoder::new(file, flate2::Compression::default());
        let mut archive = tar::Builder::new(encoder);
        let bytes = b"smuggled";
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o600);
        header.set_cksum();
        archive
            .append_data(&mut header, "data/smuggled.txt", bytes.as_slice())
            .unwrap();
        archive.into_inner().unwrap().finish().unwrap();
    }

    let mut bytes = std::fs::read(&member1).unwrap();
    bytes.extend_from_slice(&std::fs::read(&member2).unwrap());
    std::fs::write(&combined, bytes).unwrap();

    let runtime = test_runtime();
    assert!(
        runtime.block_on(inspect_archive(&combined)).is_err(),
        "Multi-member gzip archive with smuggled second member must be rejected by inspect_archive"
    );
    let extract_dir = dir.path().join("out");
    std::fs::create_dir_all(&extract_dir).unwrap();
    assert!(
        runtime
            .block_on(extract_archive(
                runtime.block_on(open_archive_file(&combined)).unwrap(),
                &extract_dir
            ))
            .is_err(),
        "In-process extraction must also reject multi-member smuggled entries"
    );
    assert!(
        !extract_dir.join("data/smuggled.txt").exists(),
        "Smuggled file must never be written to staging"
    );
}

#[tokio::test]
async fn pg_restore_uses_explicit_database_transaction_and_environment_credentials() {
    let params = PgConnectionParams::parse(
        "postgres://lin%20lang:s3cr%40t@db.internal:5433/linlang%20prod?sslmode=require",
    )
    .unwrap();
    let command = build_pg_restore_command(&params, Path::new("incoming.dump"));
    assert_pg_command(
        command,
        "pg_restore",
        &[
            "--dbname",
            "linlang prod",
            "--schema=public",
            "--no-owner",
            "--no-privileges",
            "--exit-on-error",
            "--single-transaction",
            "incoming.dump",
        ],
        &[
            ("PGHOST", "db.internal"),
            ("PGPORT", "5433"),
            ("PGUSER", "lin lang"),
            ("PGPASSWORD", "s3cr@t"),
            ("PGDATABASE", "linlang prod"),
            ("PGSSLMODE", "require"),
            ("PGGSSENCMODE", "disable"),
            ("PGSSLCERTMODE", "disable"),
        ],
    );
}

#[tokio::test]
async fn pg_dump_and_restore_honor_query_overrides_including_socket_and_database() {
    let params = PgConnectionParams::parse(concat!(
        "postgresql://original:old@host:5432/old?",
        "host=%2Fvar%2Frun%2Fpostgresql&port=5434&user=backup&",
        "password=s%23cret&dbname=first&dbname=second&sslmode=disable"
    ))
    .unwrap();
    let environment = [
        ("PGHOST", "/var/run/postgresql"),
        ("PGPORT", "5434"),
        ("PGUSER", "backup"),
        ("PGPASSWORD", "s#cret"),
        ("PGDATABASE", "second"),
        ("PGSSLMODE", "disable"),
        ("PGGSSENCMODE", "disable"),
        ("PGSSLCERTMODE", "disable"),
    ];
    let dump = Path::new("database.dump");
    assert_pg_command(
        build_pg_dump_command(&params, dump),
        "pg_dump",
        &[
            "--dbname",
            "second",
            "--schema=public",
            "--format=custom",
            "--no-owner",
            "--no-privileges",
            "--file",
            "database.dump",
        ],
        &environment,
    );
    assert_pg_command(
        build_pg_restore_command(&params, dump),
        "pg_restore",
        &[
            "--dbname",
            "second",
            "--schema=public",
            "--no-owner",
            "--no-privileges",
            "--exit-on-error",
            "--single-transaction",
            "database.dump",
        ],
        &environment,
    );
}

#[tokio::test]
async fn pg_tools_follow_sqlx_hostaddr_precedence_and_public_schema_scope()
-> Result<(), Box<dyn std::error::Error>> {
    use std::collections::BTreeMap;

    let path = Path::new("database.dump");
    for (query, host, address) in [
        ("host=db&hostaddr=192.0.2.5", "db", Some("192.0.2.5")),
        (
            "hostaddr=2001%3Adb8%3A%3A1",
            "original",
            Some("2001:db8::1"),
        ),
        ("hostaddr=192.0.2.5&host=db", "db", Some("192.0.2.5")),
        ("host=/run/pg&hostaddr=192.0.2.5", "/run/pg", None),
        ("hostaddr=192.0.2.5&host=/run/pg&host=db", "/run/pg", None),
    ] {
        let url = format!("postgres://original/old?dbname=effective&{query}");
        let params = PgConnectionParams::parse(&url)?;
        let normalized = emby_db::PgPool::connect_lazy(&url)?;
        let resolved = normalized.connect_options();
        assert_eq!(
            resolved
                .get_socket()
                .and_then(|s| s.to_str())
                .unwrap_or(resolved.get_host()),
            host
        );
        for command in [
            build_pg_dump_command(&params, path),
            build_pg_restore_command(&params, path),
        ] {
            let command = command.as_std();
            let env: BTreeMap<_, _> = command
                .get_envs()
                .filter_map(|(k, v)| Some((k.to_str()?, v.and_then(|s| s.to_str()))))
                .collect();
            assert_eq!(env["PGHOST"], Some(host));
            assert_eq!(env["PGHOSTADDR"], address);
            let args: Vec<_> = command
                .get_args()
                .take(3)
                .filter_map(|s| s.to_str())
                .collect();
            assert_eq!(args, ["--dbname", "effective", "--schema=public"]);
        }
    }
    Ok(())
}

#[tokio::test]
async fn tool_environment_preserves_ipv6_tls_aliases_and_removes_redirects() -> AppResult<()> {
    for root in ["ssl-ca", "sslrootcert", "ssl-root-cert"] {
        let url = format!(
            "postgres://user:pw@[::1]:5433/db?{root}=%2Fca&ssl-cert=crt&ssl-key=key&ssl-mode=verify-full"
        );
        let params = PgConnectionParams::parse(&url)?;
        for tool in ["pg_dump", "pg_restore", "psql"] {
            let command = params.command(tool);
            let env: std::collections::BTreeMap<_, _> = command
                .as_std()
                .get_envs()
                .filter_map(|(k, v)| Some((k.to_str()?, v.and_then(|v| v.to_str()))))
                .collect();
            for key in ["PGSERVICE", "PGSERVICEFILE", "PGPASSFILE", "PGOPTIONS"] {
                assert_eq!(env[key], None);
            }
            assert_eq!(env["PGHOST"], Some("::1"));
            assert_eq!(env["PGSSLROOTCERT"], Some("/ca"));
            assert_eq!(env["PGSSLCERT"], Some("crt"));
            assert_eq!(env["PGSSLKEY"], Some("key"));
            assert_eq!(env["PGSSLMODE"], Some("verify-full"));
        }
        let path = Path::new("-data/backup.dump");
        for command in [
            build_pg_restore_list_command(path),
            build_pg_restore_command(&params, path),
        ] {
            assert_eq!(
                command
                    .as_std()
                    .get_args()
                    .collect::<Vec<_>>()
                    .last()
                    .copied(),
                Some(std::ffi::OsStr::new("./-data/backup.dump"))
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn tls_settings_must_match_the_live_sqlx_options() -> Result<(), Box<dyn std::error::Error>> {
    let url =
        "postgres://user@db/test?sslmode=verify-full&sslrootcert=/root&sslcert=/cert&sslkey=/key";
    let pool = emby_db::PgPool::connect_lazy(url)?;
    let params = PgConnectionParams::from_pool(url, &pool)?;
    let options = emby_db::pool::backup_transport(&pool)?;
    let command = params.command("pg_dump");
    for (name, expected) in options {
        assert!(
            command
                .as_std()
                .get_envs()
                .any(|(k, v)| k == name && v == Some(std::ffi::OsStr::new(&expected)))
        );
    }
    for change in ["verify-full", "/root", "/cert", "/key"] {
        let value = if change == "verify-full" {
            "verify-ca"
        } else {
            "/other"
        };
        assert!(PgConnectionParams::from_pool(&url.replace(change, value), &pool).is_err());
    }
    Ok(())
}

#[tokio::test]
async fn pg_tools_reject_ambiguous_endpoints_before_maintenance() {
    for url in [
        "postgres://a,b/db",
        "postgres://a%2Cb/db?host=override",
        "postgres://host/db?host=a%2Cb",
        "postgres://host/db?hostaddr=192.0.2.1,192.0.2.2",
        "postgres://host/db?hostaddr=not-an-ip",
        "postgres://host/db?port=5432,5433",
        "postgres://host/db?ssl-client-cert=unexpected",
        "postgres://host/db?ssl-client-key=unexpected",
        "postgres://host/db?service=redirect",
        "postgres://host/db?sslmode=allow",
        "postgres://host/db?sslmode=disable&ssl-ca=ca",
        "postgres://host/db?sslmode=require&ssl-ca=ca",
        "postgres://host/db?sslmode=verify-full&ssl-cert=crt",
        "postgres://host/db?sslmode=verify-full&ssl-key=key",
        "postgres://host/db?sslmode=verify-full&ssl-mode=disable",
        "postgres://host/db?sslmode=verify-ca",
        "postgres://host/db?sslmode=verify-full&sslrootcert=system",
        "postgres://host/db?host=/run/pg&sslmode=require",
        "postgres://host/db?sslnegotiation=direct",
        "postgres://host/db?sslmode=verify-full&sslrootcert=-----BEGIN%20CERTIFICATE-----",
    ] {
        assert!(PgConnectionParams::parse(url).is_err(), "{url}");
    }
}

#[tokio::test]
async fn pg_restore_list_is_offline_and_database_names_cannot_be_connection_strings() {
    assert_pg_command(
        build_pg_restore_list_command(Path::new("backup with spaces.dump")),
        "pg_restore",
        &["--list", "backup with spaces.dump"],
        &[],
    );
    for url in [
        "https://host/db",
        "postgres://host/db?dbname=password%3Dsecret",
        "postgres://host/postgres%3A%2F%2Fother%3Asecret%40host%2Fdb",
        "postgres://host/db?password=bad%00value",
    ] {
        assert!(PgConnectionParams::parse(url).is_err());
    }
}

fn assert_pg_command(
    command: Command,
    program: &str,
    expected_args: &[&str],
    expected_env: &[(&str, &str)],
) {
    use std::collections::BTreeMap;

    let command = command.as_std();
    let args: Vec<_> = command
        .get_args()
        .map(|arg| arg.to_str().unwrap())
        .collect();
    let env: BTreeMap<_, _> = command
        .get_envs()
        .filter_map(|(key, value)| Some((key.to_str()?, value?.to_str()?)))
        .collect();
    assert_eq!(command.get_program(), program);
    assert_eq!(args, expected_args);
    assert_eq!(env, expected_env.iter().copied().collect());
    if let Some(&password) = env.get("PGPASSWORD") {
        assert!(args.iter().all(|arg| !arg.contains(password)));
    }
}

#[test]
#[ignore = "Requires disposable PostgreSQL + matching pg_dump/pg_restore"]
fn postgres_dump_restore_and_automatic_rollback() {
    use emby_db::repo::{api_keys, items, libraries, playstate, sessions, settings, users};
    use serde_json::json;

    // A schema reset is destructive. Never fall back to the application's
    // DATABASE_URL or the integration suite's shared database.
    let url = std::env::var("LINLANG_BACKUP_TEST_DATABASE_URL")
        .expect("Set LINLANG_BACKUP_TEST_DATABASE_URL to a disposable linlang_backup_test DB");
    let runtime = test_runtime();
    let Ok(params) = runtime.block_on(async { PgConnectionParams::parse(&url) }) else {
        panic!("invalid disposable database settings")
    };
    assert_eq!(params.database, "linlang_backup_test");
    assert_eq!(
        reqwest::Url::parse(&url).unwrap().path(),
        "/linlang_backup_test"
    );
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.database_url = url.clone();
    runtime.block_on(async {
        let pool = emby_db::pool::create_pool(&url, 2).await.unwrap();
        emby_db::pool::run_migrations(&pool).await.unwrap();
        let key = "backup-test-marker";
        settings::set(&pool, key, "archived").await.unwrap();

        // The longer cut and the primary share one history. Its measured
        // runtime overrides the shorter estimate supplied by the catalog.
        let name = Uuid::new_v4().simple().to_string();
        let user = users::insert(&pool, &name, "", &json!({}), &json!({}))
            .await
            .unwrap();
        let library = libraries::insert(&pool, &name, "movies", &json!(["/media"]), &json!({}))
            .await
            .unwrap();
        let mut movie = items::MediaItemInsert {
            library_id: library,
            item_type: "Movie".into(),
            name: name.clone(),
            source_group: Some(name.clone()),
            date_created: Utc::now(),
            provider_ids: json!({"Tmdb": "157336"}),
            extra_data: json!({}),
            path: Some(format!("/media/{name}/movie.mkv")),
            run_time_ticks: Some(72_000_000_000),
            ..Default::default()
        };
        let primary = items::insert(&pool, &movie).await.unwrap();
        movie.path = Some(format!("/media/{name}/movie-extended.mkv"));
        let duration = 144_000_000_000_i64;
        movie.media_sources = json!([{"RunTimeTicks": duration}]);
        let alternate = items::insert(&pool, &movie).await.unwrap();
        assert_ne!(primary, alternate);
        let position = 68_400_000_000_i64;
        playstate::record_playback_progress(
            &pool,
            user,
            alternate,
            position,
            Some(duration),
            None,
            Utc::now(),
        )
        .await
        .unwrap();
        let token = Uuid::new_v4().simple().to_string();
        api_keys::insert(&pool, &token, "TV", "1", &name, 1, "TV", "")
            .await
            .unwrap();
        let api_key = api_keys::get_by_key(&pool, &token).await.unwrap().unwrap();
        let session = Uuid::new_v4().simple().to_string();
        sessions::upsert_api_key_session(
            &pool,
            &session,
            &api_key,
            sessions::SessionDevice {
                id: &name,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let avatar = config.cache_dir.join("images/avatar.jpg");
        let chapter = config.cache_dir.join(format!("chapters/{primary}/chapter_0000.jpg"));
        let avatar_path = avatar.display().to_string();
        let chapter_path = chapter.display().to_string();
        write_fixture(&avatar, b"picture");
        write_fixture(&chapter, b"chapter");
        emby_db::repo::images::upsert_user_image(
            &pool,user,"Primary",0,&avatar_path,"tag",None,None,7_i64,"jpg",
        ).await.unwrap();
        items::merge_chapter_images(&pool, primary, 0, &[json!({
            "MarkerType":"Chapter","StartPositionTicks":0,"ImageTag":"marker","ImagePath":chapter_path,
        })]).await.unwrap();
        let (app, _, _) = ServiceFactory::new(
            pool.clone(), config.clone(), tokio::sync::mpsc::channel(1).0);
        let state = app.backups(Arc::default(), None);
        let Ok(verified) = VerifiedEndpoint::verify(&state).await else { panic!("backup endpoint preflight") };
        let params = verified.params;
        create_backup(&state).await.unwrap();
        let name = state.status_snapshot().backup_name.unwrap();

        // Changes committed after export must be absent from both pg_dump and its file list.
        let snapshot = BackupSnapshot::export(&pool).await.unwrap();
        settings::set(&pool, key, "changed").await.unwrap();
        emby_db::repo::images::delete_user_images(&pool,user,"Primary",None).await.unwrap();
        items::merge_chapter_images(&pool, primary, 0, &[]).await.unwrap();
        let staging = dir.path().join("replaced-source");
        tokio::fs::create_dir(&staging).await.unwrap();
        let dump_path = staging.join("database.dump");
        let Ok(paths) = dump_with_images(&params,&dump_path,snapshot,None).await else { panic!("snapshot dump failed") };
        assert!(paths.originals.contains(&avatar_path));
        assert!(paths.chapters.contains(&(primary, chapter_path.clone())));
        // A replacement has its own file. Copy the snapshot's exact path,
        // even if the live row now points to a different frame of the same size.
        items::replace_media_content(&pool, primary, None).await.unwrap();
        let replacement = chapter.with_file_name("chapter_0000.new.jpg");
        write_fixture(&replacement, b"rotated");
        items::merge_chapter_images(&pool, primary, 1, &[json!({
            "MarkerType":"Chapter","StartPositionTicks":0,"ImageTag":"new","ImagePath":replacement,
        })]).await.unwrap();
        let output = staging.join("snapshot.tar.gz");
        assert!(create_archive(&config, &staging, &output, paths).await.is_ok());
        let extracted = staging.join("extracted");
        let Ok(archive) = open_archive_file(&output).await else { panic!("open snapshot") };
        assert!(extract_archive(archive, &extracted).await.is_ok());
        let staged = extracted.join(format!("data/cache/chapters/{primary}"));
        assert_eq!(tokio::fs::read(staged.join("chapter_0000.jpg")).await.unwrap(), b"chapter");
        assert!(!staged.join("chapter_0000.new.jpg").exists());
        assert_eq!(list_backups(&state).await.unwrap().len(), 1);
        playstate::mark_unplayed(&pool, user, primary)
            .await
            .unwrap();
        api_keys::delete_by_key(&pool, &token).await.unwrap();

        // Exercise the actual archive, restored image verification and live directory install.
        tokio::fs::remove_file(&avatar).await.unwrap();
        let archive = open_backup(&state, &name).await.unwrap();
        let mut restart = false;
        restore_backup(&state, archive, &mut restart).await.unwrap();
        assert!(restart);
        assert!(pool.is_closed());
        check_interrupted_restore(&state.config).await.unwrap();
        assert_eq!(tokio::fs::read(&avatar).await.unwrap(), b"picture");
        assert_eq!(tokio::fs::read(&chapter).await.unwrap(), b"chapter");
        let pool = emby_db::pool::create_pool(&url, 2).await.unwrap();
        assert_eq!(
            settings::get(&pool, key).await.unwrap().as_deref(),
            Some("archived")
        );
        let resumed = playstate::get_resume_item_page_with_policy(
            &pool,
            user,
            &[library],
            None,
            None,
            None,
            Default::default(),
            0,
            10,
            Default::default(),
        )
        .await
        .unwrap();
        assert_eq!(resumed.len(), 1);
        assert_eq!(resumed[0].id, alternate);
        assert_eq!(resumed[0].run_time_ticks, Some(duration));
        let history = playstate::get(&pool, user, primary).await.unwrap().unwrap();
        assert_eq!(history.playback_position_ticks, position);
        assert!(
            sessions::get_by_id(&pool, &session)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(api_keys::delete_by_key(&pool, &token).await.unwrap(), 1);
        assert!(
            sessions::get_by_id(&pool, &session)
                .await
                .unwrap()
                .is_none()
        );
        let restored = emby_db::repo::images::restored_image_paths(&pool).await.unwrap();
        assert!(restored.originals.contains(&avatar_path));
        assert!(restored.chapters.contains(&(primary, chapter_path)));
        emby_db::repo::images::delete_user_images(&pool,user,"Primary",None).await.unwrap();
        items::merge_chapter_images(&pool, primary, 0, &[]).await.unwrap();
        settings::set(&pool, key, "before failure").await.unwrap();
        let (app, _, _) = ServiceFactory::new(pool, config, tokio::sync::mpsc::channel(1).0);
        let state = app.backups(Arc::default(), None);
        assert_corrupt_dump_fails_before_maintenance(&state, dir.path()).await;
        assert_partial_dump_rejected(&state, &params, dir.path()).await.unwrap_or_else(|error| panic!("backup check failed: {error}"));
        assert_truncated_restore_rolls_back(&state, &params, dir.path()).await.unwrap_or_else(|error| panic!("backup check failed: {error}"));

        let pool = emby_db::pool::create_pool(&url, 2).await.unwrap();
        let (app, _, _) = ServiceFactory::new(
            pool,
            (*state.config).clone(),
            tokio::sync::mpsc::channel(1).0);
        let state = app.backups(Arc::default(), None);
        assert_invalid_schedule_rolls_back(&state, &params, dir.path()).await.unwrap_or_else(|error| panic!("backup check failed: {error}"));

        let pool = emby_db::pool::create_pool(&url, 2).await.unwrap();
        let (app, _, _) = ServiceFactory::new(
            pool, (*state.config).clone(),tokio::sync::mpsc::channel(1).0);
        let state = app.backups(Arc::default(), None);
        assert_missing_image_rolls_back(&state,dir.path(),&dump_path).await;
        check_interrupted_restore(&state.config).await.unwrap();
        assert_eq!(std::fs::read(avatar).unwrap(),b"picture");

        let pool = emby_db::pool::create_pool(&url, 2).await.unwrap();
        assert_eq!(
            settings::get(&pool, key).await.unwrap().as_deref(),
            Some("before failure")
        );
        let tasks = crate::tasks::list_scheduled_tasks(&pool, None)
            .await
            .unwrap();
        assert!(
            tasks
                .iter()
                .any(|task| task.id == crate::tasks::REFRESH_RECENT_EPISODES_TASK_ID)
        );
        pool.close().await;
    });
}

async fn assert_missing_image_rolls_back(state: &BackupContext, root: &Path, dump: &Path) {
    let staging = root.join("missing-image");
    tokio::fs::create_dir(&staging).await.unwrap();
    tokio::fs::copy(dump, staging.join("database.dump"))
        .await
        .unwrap();
    let name = "missing-image.tar.gz";
    // Model a v1 archive whose dump still references a file lost during backup.
    create_archive(
        &state.config,
        &staging,
        &backups_dir(state).join(name),
        BackupImagePaths::default(),
    )
    .await
    .unwrap();
    let mut restart = false;
    let file = open_backup(state, name).await.unwrap();
    let error = restore_backup(state, file, &mut restart).await.unwrap_err();
    assert!(error.to_string().contains("managed image"), "{error}");
    assert!(restart, "rollback failed: {error}");
    assert_eq!(
        std::fs::read(state.config.config_dir.join("server-id")).unwrap(),
        b"keep"
    );
}

async fn assert_invalid_schedule_rolls_back(
    state: &BackupContext,
    params: &PgConnectionParams,
    root: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    use emby_db::repo::tasks;
    // A complete, schema-compatible dump can still prevent scheduler startup.
    let staging = root.join("invalid-schedule");
    tokio::fs::create_dir(&staging).await?;
    crate::tasks::ensure_builtin_tasks(&state.db).await?;
    let id = crate::tasks::REFRESH_RECENT_EPISODES_TASK_ID;
    let original = tasks::get_by_id(&state.db, id)
        .await?
        .ok_or("missing builtin task")?;
    let broken = serde_json::json!([{"Type":"IntervalTrigger","IntervalTicks":-10}]);
    assert!(tasks::set_schedule(&state.db, id, broken, None).await?);
    create_database_dump(params, &staging.join("database.dump"), None).await?;
    assert!(tasks::set_schedule(&state.db, id, original.triggers, original.next_run_at).await?);
    let name = "invalid-schedule.tar.gz";
    create_archive(
        &state.config,
        &staging,
        &backups_dir(state).join(name),
        BackupImagePaths::default(),
    )
    .await?;
    let live = state.config.config_dir.join("server-id");
    write_fixture(&live, b"keep");
    let file = open_backup(state, name).await?;
    let mut restart = false;
    let error = restore_backup(state, file, &mut restart).await.unwrap_err();
    assert!(error.to_string().contains(id), "{error}");
    assert!(restart, "rollback failed: {error}");
    assert_eq!(std::fs::read(live)?, b"keep");
    Ok(())
}

async fn assert_corrupt_dump_fails_before_maintenance(state: &BackupContext, root: &Path) {
    async fn contents(dir: &Path) -> std::collections::BTreeSet<std::ffi::OsString> {
        let mut files = tokio::fs::read_dir(dir).await.unwrap();
        let mut names = std::collections::BTreeSet::new();
        while let Some(file) = files.next_entry().await.unwrap() {
            names.insert(file.file_name());
        }
        names
    }
    let staging = root.join("corrupt");
    let backups = backups_dir(state);
    tokio::fs::create_dir_all(&backups).await.unwrap();
    tokio::fs::create_dir(&staging).await.unwrap();
    tokio::fs::write(staging.join("database.dump"), b"invalid")
        .await
        .unwrap();
    let name = "corrupt.tar.gz";
    create_archive(
        &state.config,
        &staging,
        &backups.join(name),
        BackupImagePaths::default(),
    )
    .await
    .unwrap();
    let before = contents(&backups).await;
    let mut restart = false;
    let file = open_backup(state, name).await.unwrap();
    let error = restore_backup(state, file, &mut restart).await.unwrap_err();
    assert!(matches!(error, AppError::ValidationError(message) if message.contains("dump")));
    assert!(!restart);
    assert!(!state.db.is_closed());
    assert_eq!(contents(&backups).await, before);
}

async fn assert_partial_dump_rejected(
    state: &BackupContext,
    params: &PgConnectionParams,
    root: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    // A readable, partial pg_dump must not cause a maintenance window.
    let staging = root.join("data-only");
    tokio::fs::create_dir(&staging).await?;
    let mut command = build_pg_dump_command(params, &staging.join("database.dump"));
    command.args(["--data-only", "--table=public.server_settings"]);
    run_child(&mut command, PgOperation::Dump, None).await?;
    let name = "data-only.tar.gz";
    let archive = backups_dir(state).join(name);
    create_archive(
        &state.config,
        &staging,
        &archive,
        BackupImagePaths::default(),
    )
    .await?;
    let mut restart = false;
    let file = open_backup(state, name).await?;
    let error = restore_backup(state, file, &mut restart).await.unwrap_err();
    assert!(matches!(error, AppError::ValidationError(message) if message.contains("incomplete")));
    assert!(!state.db.is_closed());
    assert!(!restart);
    for (name, option) in [
        ("schema-only.dump", "--schema-only"),
        ("partial.dump", "--exclude-table=public.users"),
    ] {
        let file = staging.join(name);
        let mut command = build_pg_dump_command(params, &file);
        command.arg(option);
        run_child(&mut command, PgOperation::Dump, None).await?;
        assert!(matches!(
            verify_database_dump(&file, None).await,
            Err(AppError::ValidationError(_))
        ));
    }
    Ok(())
}

async fn assert_truncated_restore_rolls_back(
    state: &BackupContext,
    params: &PgConnectionParams,
    root: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    // The custom archive directory is intact, but a late data block is
    // truncated. Only a real restore can encounter the damaged block.
    let staging = root.join("truncated");
    tokio::fs::create_dir(&staging).await?;
    let path = staging.join("database.dump");
    create_database_dump(params, &path, None).await?;
    let file = tokio::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .await?;
    let size = file.metadata().await?.len();
    file.set_len(size - 32).await?;
    drop(file);
    verify_database_dump(&path, None).await?;
    let name = "truncated.tar.gz";
    let archive = backups_dir(state).join(name);
    create_archive(
        &state.config,
        &staging,
        &archive,
        BackupImagePaths::default(),
    )
    .await?;
    let mut restart = false;
    let file = open_backup(state, name).await?;
    let error = restore_backup(state, file, &mut restart).await.unwrap_err();
    assert!(error.to_string().contains("pg_restore exited"), "{error}");
    assert!(state.db.is_closed());
    assert!(restart, "rollback failed: {error}");
    Ok(())
}

#[tokio::test]
async fn maintenance_drains_prior_leases_without_stopping_the_restore()
-> Result<(), Box<dyn std::error::Error>> {
    let state = crate::runtime::tests::test_state().backups(Default::default(), None);
    let barrier = state.jobs.maintenance.clone();
    let prior_connection = barrier.admit()?;
    let (entered, started) = tokio::sync::oneshot::channel();
    let (release, blocked) = tokio::sync::oneshot::channel();
    let waiter = barrier.start_worker(|mut stop| {
        tokio::spawn(async move {
            emby_core::concurrency::wait_for_shutdown(&mut stop).await;
            tokio::task::spawn_blocking(move || {
                assert!(entered.send(()).is_ok());
                assert!(blocked.blocking_recv().is_ok());
            })
            .await
            .unwrap_or_else(|error| panic!("blocking owner failed: {error}"));
        })
    })?;
    drop(waiter);
    let quiesce = barrier.quiesce();
    tokio::pin!(quiesce);
    assert!(futures_util::poll!(&mut quiesce).is_pending());
    started.await?;
    assert!(barrier.admit().is_err());
    assert!(!state.shutting_down());
    drop(prior_connection);
    assert!(futures_util::poll!(&mut quiesce).is_pending());
    assert!(release.send(()).is_ok());
    quiesce.await?;
    assert!(!barrier.restart_safe());
    barrier.complete(true);
    assert!(barrier.restart_safe());
    assert!(barrier.admit().is_err());
    Ok(())
}

#[tokio::test]
async fn restore_waits_for_scheduled_jobs_without_waiting_for_itself()
-> Result<(), Box<dyn std::error::Error>> {
    let jobs = crate::runtime::JobRuntime::default();
    let scheduled = jobs.track_active_job();
    let (pending, observed) = tokio::sync::oneshot::channel();
    let coordinator = jobs.clone();
    let restore = jobs.spawn_restore_coordinator(async move {
        let drain = coordinator.maintenance.quiesce();
        tokio::pin!(drain);
        assert!(futures_util::poll!(&mut drain).is_pending());
        assert!(pending.send(()).is_ok());
        assert!(drain.await.is_ok());
    })?;
    observed.await?;
    assert!(!jobs.wait_for_active_jobs(Duration::ZERO).await);
    assert!(!*jobs.subscribe_job_shutdown().borrow());
    drop(scheduled);
    restore.await?;
    assert!(jobs.wait_for_active_jobs(Duration::ZERO).await);
    Ok(())
}

#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn dump_deadline_kills_and_reaps_a_blocked_child() -> Result<(), Box<dyn std::error::Error>> {
    let mut child = Command::new("cat")
        .stdin(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let _writer = child.stdin.take().ok_or("missing child stdin")?;
    {
        let work = supervise_child(&mut child, PgOperation::Dump, None, None);
        tokio::pin!(work);
        assert!(futures_util::poll!(&mut work).is_pending());
        tokio::time::advance(PG_DUMP_TIMEOUT).await;
        assert!(
            matches!(work.await, Err(AppError::ServiceUnavailable(message))
            if message.contains("pg_dump timed out"))
        );
    }
    assert!(child.id().is_none());
    assert!(!child.try_wait()?.ok_or("child not reaped")?.success());
    Ok(())
}

#[test]
fn only_pre_mutation_contention_skips_restore_rollback() {
    use emby_db::pool::SchemaResetError;
    let busy = emby_db::DbError::test_sqlstate("55P03");
    assert!(matches!(
        RestoreFailure::from(SchemaResetError::BeforeMutation(busy)),
        RestoreFailure::BeforeMutation(AppError::ServiceUnavailable(message)) if message.contains("55P03")
    ));
    for code in ["55P03", "08006", "40003"] {
        let error = SchemaResetError::MutationStarted(emby_db::DbError::test_sqlstate(code));
        assert!(matches!(
            RestoreFailure::from(error),
            RestoreFailure::MutationStarted(_)
        ));
    }
    let denied = SchemaResetError::BeforeMutation(emby_db::DbError::test_sqlstate("42501"));
    assert!(
        matches!(RestoreFailure::from(denied), RestoreFailure::BeforeMutation(error)
        if error.sqlstate_code().as_deref() == Some("42501"))
    );
}

#[cfg(unix)]
#[tokio::test]
async fn cancellation_reaps_children_and_restart_waits_for_cleanup()
-> Result<(), Box<dyn std::error::Error>> {
    for operation in [PgOperation::Dump, PgOperation::Catalog] {
        let state = crate::runtime::tests::test_state().backups(Default::default(), None);
        let owner = OperationOwner::new(&state)?.start();
        // A pipe with the write half retained holds cat at a deterministic read.
        let mut child = Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let _writer = child.stdin.take().ok_or("missing child stdin")?;
        let (stop, signal) = watch::channel(false);
        {
            let work = supervise_child(&mut child, operation, Some(&state), Some(signal));
            tokio::pin!(work);
            assert!(futures_util::poll!(&mut work).is_pending());
            assert!(stop.send(true).is_ok());
            assert!(matches!(work.await, Err(AppError::ServiceUnavailable(_))));
        }
        assert!(child.id().is_none());
        let drain = state.drain_operations();
        tokio::pin!(drain);
        assert!(futures_util::poll!(&mut drain).is_pending());
        owner.settle();
        assert!(drain.await);
    }
    let state = crate::runtime::tests::test_state().backups(Default::default(), None);
    drop(OperationOwner::new(&state)?.start());
    assert!(!state.drain_operations().await);
    Ok(())
}

#[tokio::test]
async fn rollback_copy_syncs_files_before_directories_and_parent()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let live = root.path().join("live");
    let previous = root.path().join("snapshot");
    tokio::fs::create_dir_all(live.join("nested")).await?;
    tokio::fs::write(live.join("nested/file"), b"original").await?;
    let (record, mut paths) = tokio::sync::mpsc::channel(4);
    let mut durability = RestoreDurability::with_sync_hook(move |path| {
        record
            .try_send(path.to_owned())
            .map_err(std::io::Error::other)
    });
    copy_directory(&live, &previous, &mut durability).await?;
    for expected in [
        previous.join("nested/file"),
        previous.join("nested"),
        previous,
        root.path().to_owned(),
    ] {
        assert_eq!(paths.try_recv()?, expected);
    }
    Ok(())
}

#[tokio::test]
async fn failed_install_sync_keeps_marker_even_after_successful_rollback()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let mut state = crate::runtime::tests::test_state().backups(Default::default(), None);
    state.config = Arc::new(test_config(root.path()));
    let dir = ensure_backup_directory(&state).await?;
    let mut point = RestorePoint::create(&dir).await?;
    let live = state.config.config_dir.clone();
    tokio::fs::create_dir(&live).await?;
    tokio::fs::write(live.join("old"), b"original").await?;
    let data = dir.join("incoming");
    tokio::fs::create_dir_all(data.join("config")).await?;
    let window = point.begin_restore(&state).await?;
    // Fail the source-parent sync after the incoming tree has moved.
    let incoming = data.clone();
    point.durability = RestoreDurability::with_sync_hook(move |path| {
        if path == incoming {
            return Err(std::io::Error::other("injected rename sync failure"));
        }
        Ok(())
    });
    let error = point
        .replace_directories(&state.config, &data)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("injected rename sync failure"));
    point.rollback_directories().await?;
    assert_eq!(tokio::fs::read(live.join("old")).await?, b"original");
    let failure = window.finish(&point).await.unwrap_err();
    assert!(failure.to_string().contains("injected rename sync failure"));
    assert!(check_interrupted_restore(&state.config).await.is_err());
    Ok(())
}

#[tokio::test]
async fn restore_directory_sync_failure_is_visible_and_keeps_recovery_material()
-> Result<(), Box<dyn std::error::Error>> {
    fn fail(_path: &Path) -> std::io::Result<()> {
        Err(std::io::Error::other(
            "injected directory synchronization failure",
        ))
    }
    let root = tempfile::tempdir()?;
    let mut state = crate::runtime::tests::test_state().backups(Default::default(), None);
    state.config = Arc::new(test_config(root.path()));
    let dir = ensure_backup_directory(&state).await?;
    let point = RestorePoint::create(&dir).await?;
    assert!(point.begin_with(&state, fail).await.is_err());
    assert!(check_interrupted_restore(&state.config).await.is_err());
    tokio::fs::remove_file(dir.join(".restore-in-progress")).await?;
    let window = point.begin_restore(&state).await?;
    assert!(window.finish_with(fail).await.is_err());
    assert!(check_interrupted_restore(&state.config).await.is_err());
    assert_eq!(
        tokio::fs::read(dir.join(".restore-in-progress")).await?,
        point.root.as_os_str().as_encoded_bytes()
    );
    assert!(directory_exists(&point.root).await?);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn startup_collection_is_exclusive_and_matches_only_generated_staging()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let config = test_config(root.path());
    let dir = config.data_dir.join(BACKUP_DIR_NAME);
    tokio::fs::create_dir_all(&dir).await?;
    let recovery = RestorePoint::create(&dir).await?;
    let staging = dir.join(format!(".restore-{}", Uuid::new_v4()));
    tokio::fs::create_dir(&staging).await?;
    let partial = dir.join(format!(".{}.part", new_upload_name()));
    let unrelated = dir.join(".operator.part");
    let marker = dir.join(".restore-in-progress");
    for path in [&partial, &unrelated, &marker] {
        tokio::fs::write(path, b"pending").await?;
    }
    assert!(own_backup_directory(&config).await.is_err());
    assert!(tokio::fs::try_exists(&partial).await?);
    tokio::fs::remove_file(marker).await?;
    let _lock = own_backup_directory(&config).await?;
    assert!(!tokio::fs::try_exists(&partial).await?);
    assert!(!tokio::fs::try_exists(&staging).await?);
    assert!(directory_exists(&recovery.root).await?);
    assert!(tokio::fs::try_exists(&unrelated).await?);
    tokio::fs::create_dir(&staging).await?;
    assert!(own_backup_directory(&config).await.is_err());
    assert!(directory_exists(&staging).await?);
    Ok(())
}

#[tokio::test]
async fn failed_worker_requests_a_pre_close_restart() -> Result<(), Box<dyn std::error::Error>> {
    let (tx, rx) = watch::channel(ServerControl::None);
    let state = crate::runtime::tests::test_state().backups(Default::default(), Some(tx));
    let worker = state
        .jobs
        .maintenance
        .start_worker(|_| tokio::spawn(async { panic!("injected worker failure") }))?;
    worker.await?;
    let mut restart = false;
    assert!(quiesce_for_restore(&state, &mut restart).await.is_err());
    assert!(state.jobs.maintenance.admit().is_err());
    assert!(!state.db.is_closed());
    request_restart(&state, restart);
    assert_eq!(*rx.borrow(), ServerControl::Restart);
    assert!(state.drain_operations().await);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn streaming_rejects_links_in_ordinary_trees() -> AppResult<()> {
    let root = tempfile::tempdir()?;
    let config = test_config(root.path());
    tokio::fs::create_dir_all(&config.config_dir).await?;
    tokio::fs::write(root.path().join("database.dump"), b"dump").await?;
    tokio::fs::symlink(root.path(), config.config_dir.join("escape")).await?;
    assert!(
        create_archive(
            &config,
            root.path(),
            &root.path().join("backup.tar.gz"),
            BackupImagePaths::default()
        )
        .await
        .is_err()
    );
    Ok(())
}

async fn count_pre_restore_dirs(backups: &Path) -> std::io::Result<usize> {
    let mut entries = tokio::fs::read_dir(backups).await?;
    let mut count = 0usize;
    while let Some(entry) = entries.next_entry().await? {
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(".pre-restore-"))
        {
            count += 1;
        }
    }
    Ok(count)
}

#[tokio::test]
async fn pre_mutation_restore_failures_clean_up_unused_restore_point()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let mut state = crate::runtime::tests::test_state().backups(Default::default(), None);
    state.config = Arc::new(test_config(root.path()));
    let dir = ensure_backup_directory(&state).await?;

    // 1. Failure in `quiesce_for_restore` cleans up the newly created `.pre-restore-*` dir.
    let worker = state
        .jobs
        .maintenance
        .start_worker(|_| tokio::spawn(async { panic!("injected worker failure") }))?;
    worker.await?;
    let mut restart = false;
    assert!(
        create_restore_point_and_quiesce(&state, &mut restart)
            .await
            .is_err()
    );
    assert!(restart);
    assert_eq!(count_pre_restore_dirs(&dir).await?, 0);

    // 2. Failure during rollback dump creation removes `point.root` and preserves the error.
    let dump_point = RestorePoint::create(&dir).await?;
    tokio::fs::write(dump_point.database(), b"partial dump").await?;
    let dump_err = run_rollback_dump_step(&dump_point, async {
        Err::<(), _>(AppError::InternalError("pg_dump failed".into()))
    })
    .await
    .unwrap_err();
    assert!(dump_err.to_string().contains("pg_dump failed"));
    assert!(!tokio::fs::try_exists(&dump_point.root).await?);

    // 3. Failure in `BeforeMutation` cleans up `point.root` after `window.finish` succeeds.
    let fresh_state = {
        let mut s = crate::runtime::tests::test_state().backups(Default::default(), None);
        s.config = Arc::new(test_config(root.path()));
        s
    };
    let before_point = RestorePoint::create(&dir).await?;
    let window = begin_restore_or_cleanup(&fresh_state, &before_point, &mut restart).await?;
    restart = false;
    let err = settle_restore_window(
        window,
        &before_point,
        &mut restart,
        true,
        Err(AppError::ServiceUnavailable("schema busy".into())),
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("schema busy"));
    assert!(restart);
    check_interrupted_restore(&fresh_state.config).await?;
    assert!(!tokio::fs::try_exists(&before_point.root).await?);

    // 4. `begin_restore` failure before marker publication cleans up `point.root`.
    fresh_state
        .jobs
        .cancel_all_jobs(emby_core::jobs::CancelReason::ServerShutdown);
    let unpublished_point = RestorePoint::create(&dir).await?;
    restart = false;
    assert!(
        begin_restore_or_cleanup(&fresh_state, &unpublished_point, &mut restart)
            .await
            .is_err()
    );
    assert!(restart);
    check_interrupted_restore(&fresh_state.config).await?;
    assert!(!tokio::fs::try_exists(&unpublished_point.root).await?);

    Ok(())
}

#[tokio::test]
async fn published_marker_or_post_mutation_restore_retains_recovery_point()
-> Result<(), Box<dyn std::error::Error>> {
    fn fail_sync(_path: &Path) -> std::io::Result<()> {
        Err(std::io::Error::other("injected sync failure"))
    }

    let root = tempfile::tempdir()?;
    let mut state = crate::runtime::tests::test_state().backups(Default::default(), None);
    state.config = Arc::new(test_config(root.path()));
    let dir = ensure_backup_directory(&state).await?;

    // 1. If `begin_restore` fails after publishing `.restore-in-progress`, keep `point.root`.
    let published_point = RestorePoint::create(&dir).await?;
    let mut restart = true;
    assert!(
        begin_restore_or_cleanup_with(
            &state,
            &published_point,
            &mut restart,
            published_point.begin_with(&state, fail_sync),
        )
        .await
        .is_err()
    );
    assert!(!restart);
    assert!(check_interrupted_restore(&state.config).await.is_err());
    assert!(directory_exists(&published_point.root).await?);
    tokio::fs::remove_file(dir.join(".restore-in-progress")).await?;

    // 2. If `window.finish` fails on `BeforeMutation`, marker stays and `point.root` is kept.
    let finish_fail_point = RestorePoint::create(&dir).await?;
    let window = begin_restore_or_cleanup(&state, &finish_fail_point, &mut restart).await?;
    restart = false;
    assert!(
        settle_restore_window_with(
            &finish_fail_point,
            &mut restart,
            true,
            Err(AppError::ServiceUnavailable("busy".into())),
            window.finish_with(fail_sync),
        )
        .await
        .is_err()
    );
    assert!(!restart);
    assert!(check_interrupted_restore(&state.config).await.is_err());
    assert!(directory_exists(&finish_fail_point.root).await?);
    tokio::fs::remove_file(dir.join(".restore-in-progress")).await?;

    // 3. Successful or post-mutation restore (`cleanup_unused = false`) retains `point.root`.
    let retained_point = RestorePoint::create(&dir).await?;
    let window = begin_restore_or_cleanup(&state, &retained_point, &mut restart).await?;
    settle_restore_window(window, &retained_point, &mut restart, false, Ok(())).await?;
    assert!(restart);
    check_interrupted_restore(&state.config).await?;
    assert!(directory_exists(&retained_point.root).await?);

    Ok(())
}
