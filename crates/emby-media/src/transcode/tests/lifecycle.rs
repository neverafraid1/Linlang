use super::*;

// The fixture must be closed for writing before exec. A parallel fork can
// inherit even a temporary writer and cause ETXTBSY on a generated script.
fn blocking_ffmpeg() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/transcode/tests/blocking-ffmpeg.sh")
}

#[tokio::test]
async fn direct_stream_retires_completed_hls_before_device_stop() {
    let root = std::env::temp_dir().join(format!("linlang-hls-direct-{}", Uuid::new_v4()));
    let mut manager = TranscodeManager::with_max_concurrent("/bin/true", &root, 1);
    let session = "shared-session";
    let device = "test-device";
    let (storage_id, completed) = completed_hls_output(&manager, session, device).await;
    manager.ffmpeg_path = blocking_ffmpeg();
    let _body = manager
        .start_stream(
            TranscodeParams::default(),
            session.into(),
            device.into(),
            "item".into(),
            Some(Uuid::nil()),
        )
        .await
        .unwrap();
    let direct = manager.active_tasks.get(session).unwrap().generation;
    assert_ne!(direct, completed.generation);
    assert!(!manager.hls_sessions.contains_key(session));
    assert!(!manager.hls_outputs.contains_key(&storage_id));
    assert!(manager.stop_for_caller(session, Uuid::nil(), device).await);
    assert!(!tokio::fs::try_exists(&completed.output_dir).await.unwrap());
    assert_eq!(
        manager.active_play_method(Some(session), device, None),
        None
    );
    tokio::fs::remove_dir_all(root).await.unwrap();
}

#[tokio::test]
async fn stopping_one_generation_preserves_replacement_output_and_playlist() {
    let task = test_task("shared-session");
    let generation = task.generation;
    assert_stop_preserves_replacement(task, generation).await;
}

#[tokio::test]
async fn stopping_direct_stream_retires_older_hls_and_preserves_newer_generation() {
    let direct = test_task("shared-session");
    assert_stop_preserves_replacement(direct, Uuid::new_v4()).await;
}

async fn assert_stop_preserves_replacement(task: TranscodeTaskInfo, hls_generation: Uuid) {
    let root = std::env::temp_dir().join(format!("linlang-hls-stop-{}", Uuid::new_v4()));
    let manager = TranscodeManager::new("/unused/ffmpeg", &root);
    let session_id = task.session_id.clone();
    let session = session_id.as_str();
    let generation = task.generation;
    let (cancel_tx, mut cancel_rx) = watch::channel(false);
    let (outcome_tx, outcome_rx) = watch::channel(ProcessOutcome::Running);
    manager.process_controls.insert(
        session.into(),
        ProcessControl {
            generation,
            cancel_tx,
            outcome_rx,
        },
    );
    manager.active_tasks.insert(session.into(), task);
    let output = |id: &str, generation| HlsOutputInfo {
        session_id: session.into(),
        generation,
        access: HlsAccessContext::new(
            "test-device".into(),
            "test-item".into(),
            "test-user".into(),
            HlsRequestMetadata::default(),
        ),
        plan: test_plan(false),
        output_dir: root.join(id),
        last_access_unix: Arc::new(AtomicI64::new(1)),
        completed_at_unix: Arc::new(AtomicI64::new(0)),
        completed_successfully: Arc::new(AtomicBool::new(false)),
    };
    tokio::fs::create_dir_all(root.join("old")).await.unwrap();
    tokio::fs::create_dir_all(root.join("new")).await.unwrap();
    let old = output("old", hls_generation);
    if hls_generation != generation {
        // Completed HLS gen 1 retained alongside direct stream gen 2.
        old.completed_successfully.store(true, Ordering::Release);
        old.completed_at_unix.store(1, Ordering::Release);
    }
    manager.hls_outputs.insert("old".into(), old);

    // Publish gen 3 after the snapshot, while Stop waits for gen 2.
    let replace = async {
        cancel_rx.changed().await.unwrap();
        let new_gen = Uuid::new_v4();
        manager
            .hls_outputs
            .insert("new".into(), output("new", new_gen));
        manager.hls_sessions.insert(
            session.into(),
            HlsSessionInfo {
                storage_id: "new".into(),
                generation: new_gen,
                access: HlsAccessContext::new(
                    "test-device".into(),
                    "test-item".into(),
                    "test-user".into(),
                    HlsRequestMetadata::default(),
                ),
                params: TranscodeParams::default(),
                fell_back_to_software: false,
                playlist_path: root.join("new/playlist.m3u8"),
                outcome_tx: watch::channel(ProcessOutcome::Running).0,
            },
        );
        outcome_tx.send(ProcessOutcome::Cancelled).unwrap();
    };
    let (stopped, ()) = tokio::join!(
        manager.stop_matching(crate::transcode::lifecycle::StopFilter {
            play_session_id: Some(session),
            device_id: Some("test-device"),
            ..Default::default()
        }),
        replace
    );
    assert!(stopped);
    assert!(!manager.hls_outputs.contains_key("old"));
    assert!(!tokio::fs::try_exists(root.join("old")).await.unwrap());
    assert!(manager.hls_outputs.contains_key("new"));
    assert!(tokio::fs::try_exists(root.join("new")).await.unwrap());
    assert_eq!(manager.hls_sessions.get(session).unwrap().storage_id, "new");
    tokio::fs::remove_dir_all(root).await.unwrap();
}

#[tokio::test]
async fn device_stop_preserves_a_replaced_registration_while_waiting_for_the_lock() {
    let root = std::env::temp_dir().join(format!("linlang-hls-lock-{}", Uuid::new_v4()));
    let manager = TranscodeManager::new("/bin/true", &root);
    let session = "shared-session";
    let (storage_id, completed) = completed_hls_output(&manager, session, "device").await;
    let lock = manager.session_locks.lock_for(session.into());
    let guard = lock.lock().await;
    let stop = manager.stop_all_for_device("device");
    tokio::pin!(stop);
    tokio::select! {
        biased;
        _ = &mut stop => panic!("Stop skipped the locked session"),
        _ = std::future::ready(()) => {}
    }
    // Even if the storage path itself is reused, the captured generation
    // has gone away and its replacement must remain available.
    let replacement = Uuid::new_v4();
    manager.hls_outputs.get_mut(&storage_id).unwrap().generation = replacement;
    drop(guard);
    stop.await;
    assert_eq!(
        manager.hls_outputs.get(&storage_id).unwrap().generation,
        replacement
    );
    assert_eq!(
        manager.hls_sessions.get(session).unwrap().storage_id,
        storage_id
    );
    assert!(tokio::fs::try_exists(&completed.output_dir).await.unwrap());
    manager.stop_all_for_device("device").await;
    assert!(manager.hls_outputs.is_empty());
    tokio::fs::remove_dir_all(root).await.unwrap();
}

#[test]
fn itemless_stop_is_scoped_to_login_and_optional_play_id() {
    let manager = TranscodeManager::new("/unused/ffmpeg", std::env::temp_dir());
    let owner = Uuid::new_v4();
    let register = |id: &str, login: &str| {
        let mut task = test_task(id);
        task.user_id = Some(owner);
        task.auth_session_id = login.into();
        task.device_id = "tv".into();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        manager.process_controls.insert(
            id.into(),
            ProcessControl {
                generation: task.generation,
                cancel_tx,
                outcome_rx: watch::channel(ProcessOutcome::Succeeded).1,
            },
        );
        manager.active_tasks.insert(id.into(), task);
        cancel_rx
    };
    let old = register("old", "login");
    let current = register("new", "login");
    let other = register("other", "second-login");
    manager.cancel_reported_playback("login", owner, "tv", Some("old"), None);
    assert!(*old.borrow() && !*current.borrow() && !*other.borrow());
    manager.cancel_reported_playback("login", owner, "tv", None, None);
    assert!(*current.borrow() && !*other.borrow());
}

#[tokio::test]
async fn caller_stop_requires_both_the_stream_owner_and_device() {
    let manager = TranscodeManager::new("/unused/ffmpeg", std::env::temp_dir());
    let mut task = test_task("owned-session");
    let owner = Uuid::new_v4();
    task.user_id = Some(owner);
    task.device_id = "device-a".into();
    let generation = task.generation;
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let (_outcome_tx, outcome_rx) = watch::channel(ProcessOutcome::Succeeded);
    manager.active_tasks.insert("owned-session".into(), task);
    manager.process_controls.insert(
        "owned-session".into(),
        ProcessControl {
            generation,
            cancel_tx,
            outcome_rx,
        },
    );

    for (user, device) in [
        (owner, "device-b"),
        (Uuid::new_v4(), "device-a"),
        (Uuid::nil(), "device-a"),
    ] {
        assert!(manager.session_owned_by_other_caller("owned-session", user, device));
        assert!(!manager.stop_for_caller("owned-session", user, device).await);
        manager.stop_all_for_caller_device(user, device).await;
        assert!(!*cancel_rx.borrow());
    }
    assert!(
        manager
            .stop_for_caller("owned-session", owner, "device-a")
            .await
    );
    assert!(*cancel_rx.borrow());
}

#[test]
fn dropping_direct_stream_signals_process_cancellation() {
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let stream = CancelOnDropStream {
        inner: futures_util::stream::empty::<()>(),
        cancel_tx,
    };

    drop(stream);

    assert!(*cancel_rx.borrow());
}

#[test]
fn transcode_capacity_rejects_excess_work_without_queueing() {
    let manager = TranscodeManager::with_max_concurrent("/unused/ffmpeg", "/tmp", 1);
    let permit = manager.acquire_transcode_slot().unwrap();
    assert!(manager.acquire_transcode_slot().is_err());
    drop(permit);
    assert!(manager.acquire_transcode_slot().is_ok());
}

#[tokio::test]
async fn transcode_capacity_hot_reloads_both_up_and_down() {
    let manager = TranscodeManager::with_max_concurrent("/unused/ffmpeg", "/tmp", 1);
    let p1 = manager.acquire_transcode_slot().unwrap();
    assert!(manager.acquire_transcode_slot().is_err());

    // Raising the limit takes effect immediately.
    manager.set_max_concurrent(3);
    assert_eq!(manager.max_concurrent(), 3);
    let p2 = manager.acquire_transcode_slot().unwrap();
    let p3 = manager.acquire_transcode_slot().unwrap();
    assert!(manager.acquire_transcode_slot().is_err());

    // Lowering below currently active count keeps running slots intact
    // while blocking new work until active drops below the new limit.
    manager.set_max_concurrent(1);
    assert_eq!(manager.max_concurrent(), 1);
    drop(p3);
    assert!(manager.acquire_transcode_slot().is_err());
    drop(p2);
    assert!(manager.acquire_transcode_slot().is_err());
    drop(p1);
    assert!(manager.acquire_transcode_slot().is_ok());
}

#[tokio::test]
async fn stop_all_for_device_and_ownership_checks_cover_completed_hls_outputs() {
    let root = std::env::temp_dir().join(format!("linlang-hls-devstop-{}", Uuid::new_v4()));
    let dir_a = root.join("aaaa");
    let dir_b = root.join("bbbb");
    tokio::fs::create_dir_all(&dir_a).await.unwrap();
    tokio::fs::create_dir_all(&dir_b).await.unwrap();

    let manager = TranscodeManager::new("/unused/ffmpeg", &root);
    manager.hls_outputs.insert(
        "aaaa".into(),
        HlsOutputInfo {
            session_id: "ps-a".into(),
            generation: Uuid::new_v4(),
            access: HlsAccessContext::new(
                "device-a".into(),
                "item-1".into(),
                "user-1".into(),
                HlsRequestMetadata::default(),
            ),
            output_dir: dir_a.clone(),
            last_access_unix: Arc::new(AtomicI64::new(0)),
            completed_at_unix: Arc::new(AtomicI64::new(1)),
            completed_successfully: Arc::new(AtomicBool::new(true)),
            plan: test_plan(false),
        },
    );
    manager.hls_outputs.insert(
        "bbbb".into(),
        HlsOutputInfo {
            session_id: "ps-b".into(),
            generation: Uuid::new_v4(),
            access: HlsAccessContext::new(
                "device-b".into(),
                "item-2".into(),
                "user-2".into(),
                HlsRequestMetadata::default(),
            ),
            output_dir: dir_b.clone(),
            last_access_unix: Arc::new(AtomicI64::new(0)),
            completed_at_unix: Arc::new(AtomicI64::new(1)),
            completed_successfully: Arc::new(AtomicBool::new(true)),
            plan: test_plan(false),
        },
    );

    assert!(manager.session_owned_by_other_caller("ps-a", Uuid::nil(), "device-b"));
    assert!(!manager.session_owned_by_other_caller("ps-a", Uuid::nil(), "device-a"));

    manager.stop_all_for_device("device-a").await;
    assert!(
        !tokio::fs::try_exists(&dir_a).await.unwrap(),
        "device-a HLS directory must be cleaned up"
    );
    assert!(
        tokio::fs::try_exists(&dir_b).await.unwrap(),
        "device-b HLS directory must stay intact"
    );

    // Also verify synchronous `cancel_by_device` waits for the cancelled
    // process to exit before removing its HLS temp directory.
    let generation_b = manager.hls_outputs.get("bbbb").unwrap().generation;
    let (cancel_tx, mut cancel_rx) = watch::channel(false);
    let (proc_outcome_tx, proc_outcome_rx) = watch::channel(ProcessOutcome::Running);
    manager.active_tasks.insert(
        "ps-b".into(),
        TranscodeTaskInfo {
            session_id: "ps-b".into(),
            auth_session_id: String::new(),
            user_id: None,
            device_id: "device-b".into(),
            item_id: "item-2".into(),
            plan: test_plan(false),
            generation: generation_b,
        },
    );
    manager.process_controls.insert(
        "ps-b".into(),
        ProcessControl {
            generation: generation_b,
            cancel_tx,
            outcome_rx: proc_outcome_rx,
        },
    );
    let (outcome_tx, _) = watch::channel(ProcessOutcome::Running);
    manager.hls_sessions.insert(
        "ps-b".into(),
        HlsSessionInfo {
            storage_id: "bbbb".into(),
            generation: generation_b,
            access: HlsAccessContext::new(
                "device-b".into(),
                "item-2".into(),
                "user-2".into(),
                HlsRequestMetadata::default(),
            ),
            params: TranscodeParams::default(),
            fell_back_to_software: false,
            playlist_path: dir_b.join("bbbb.m3u8"),
            outcome_tx,
        },
    );
    manager.cancel_by_device("device-b");
    assert!(*cancel_rx.borrow_and_update());
    assert!(!manager.hls_sessions.contains_key("ps-b"));
    assert!(!manager.hls_outputs.contains_key("bbbb"));
    // Directory remains present until the process signals exit, preventing
    // late segment flushes from recreating files after `remove_dir_all`.
    assert!(tokio::fs::try_exists(&dir_b).await.unwrap());
    tokio::fs::write(dir_b.join("late_flush.ts"), b"tail")
        .await
        .unwrap();
    use notify::Watcher;
    let removed = Arc::new(Notify::new());
    let signal = removed.clone();
    let mut watcher = notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
        if event.is_ok() {
            signal.notify_one();
        }
    })
    .unwrap();
    watcher
        .watch(&root, notify::RecursiveMode::NonRecursive)
        .unwrap();
    proc_outcome_tx.send(ProcessOutcome::Cancelled).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while tokio::fs::try_exists(&dir_b).await.unwrap() {
            removed.notified().await;
        }
    })
    .await
    .expect("cancel_by_device should remove device-b HLS directory after exit");

    let _ = tokio::fs::remove_dir_all(root).await;
}

#[tokio::test]
async fn software_fallback_hls_session_reuses_under_global_hw_accel_and_distinguishes_cancel() {
    let root = std::env::temp_dir().join(format!("linlang-hw-fb-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&root).await.unwrap();
    let manager = TranscodeManager::new("/bin/true", &root);
    let request_meta = HlsRequestMetadata {
        requested_item_id: "10".into(),
        media_source_id: None,
        access_epoch: 1,
        catalog_epoch: 1,
    };
    let hw_params = TranscodeParams {
        input: "/media/movie.mkv".into(),
        video_codec: Some("h264".into()),
        audio_codec: Some("aac".into()),
        container: "hls".into(),
        hls_segment_duration: Some(3),
        hw_accel: Some(crate::hardware::HardwareAcceleration::Vaapi),
        ..Default::default()
    };
    let mut handle = manager
        .start_hls_software_fallback(
            hw_params.clone(),
            "ps-fb".into(),
            "dev-1".into(),
            "10".into(),
            "user-1".into(),
            request_meta.clone(),
        )
        .await
        .unwrap();
    assert!(
        handle
            .outcome_rx
            .wait_for(ProcessOutcome::is_finished)
            .await
            .is_ok()
    );
    assert!(handle.outcome_rx.borrow().failed_reason().is_none());

    let retained = manager
        .hls_outputs
        .iter()
        .find(|entry| entry.session_id == "ps-fb")
        .unwrap()
        .plan
        .clone();
    assert_eq!(retained.hardware, None);
    assert_eq!(
        retained.video,
        crate::playback::plan::TrackPlan::Encode("libx264".into())
    );
    assert_eq!(retained.play_method(), "Transcode");

    // Subsequent playlist refresh still requests global HW accel, yet reuses
    // the active software fallback session instead of restarting failing HW.
    let reused = manager
        .try_reuse_hls_session("ps-fb", "dev-1", "user-1", &request_meta, &hw_params)
        .expect("software fallback session must reuse when global HW accel stays enabled");
    assert_eq!(reused.playlist_path, handle.playlist_path);
    assert_eq!(reused.plan.hardware, None);

    // A cancelled child must NOT set `exit_failed` (only unexpected non-zero exits do).
    let cancel_manager = TranscodeManager::new(blocking_ffmpeg(), &root);
    let mut stream = cancel_manager
        .start_stream(
            TranscodeParams::default(),
            "ps-cancel".into(),
            "dev-1".into(),
            "10".into(),
            None,
        )
        .await
        .unwrap();
    assert!(cancel_manager.cancel("ps-cancel"));
    assert!(
        !stream
            .wait_for_unexpected_failure(Duration::from_secs(2))
            .await,
        "explicitly cancelled FFmpeg process must not trigger software fallback"
    );

    let _ = tokio::fs::remove_dir_all(root).await;
}

#[tokio::test]
async fn play_session_id_is_bound_to_user_and_device_across_start_and_cancel() {
    let root = std::env::temp_dir().join(format!("linlang-ps-owner-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&root).await.unwrap();
    let manager = TranscodeManager::new(blocking_ffmpeg(), &root);
    let user_a = Uuid::new_v4();
    let user_b = Uuid::new_v4();

    // 1. User A starts a direct stream on `shared-device` with `ps-direct`.
    let _stream_a = manager
        .start_stream(
            TranscodeParams::default(),
            "ps-direct".into(),
            "shared-device".into(),
            "100".into(),
            Some(user_a),
        )
        .await
        .unwrap();
    let gen_a = manager.active_tasks.get("ps-direct").unwrap().generation;

    // User B sharing the exact same `DeviceId` cannot hijack `ps-direct` via direct stream or HLS.
    assert!(matches!(
        manager
            .start_stream(
                TranscodeParams::default(),
                "ps-direct".into(),
                "shared-device".into(),
                "100".into(),
                Some(user_b),
            )
            .await,
        Err(MediaError::Forbidden(_))
    ));
    assert!(matches!(
        manager
            .start_hls(
                TranscodeParams::default(),
                "ps-direct".into(),
                "shared-device".into(),
                "100".into(),
                user_b.to_string(),
                HlsRequestMetadata::default(),
            )
            .await,
        Err(MediaError::Forbidden(_))
    ));
    // User A from a DIFFERENT device also cannot hijack `ps-direct`.
    assert!(matches!(
        manager
            .start_stream(
                TranscodeParams::default(),
                "ps-direct".into(),
                "other-device".into(),
                "100".into(),
                Some(user_a),
            )
            .await,
        Err(MediaError::Forbidden(_))
    ));
    // User A's original FFmpeg process is still alive and untouched!
    assert_eq!(
        manager.active_tasks.get("ps-direct").unwrap().generation,
        gen_a
    );

    // 2. Non-admin cancellation scoped to `(user_id, device_id)` must not kill User A's task
    //    when User B shares `shared-device`.
    assert!(manager.session_owned_by_other_caller("ps-direct", user_b, "shared-device"));
    assert!(manager.session_owned_by_other_caller("ps-direct", user_a, "other-device"));
    assert!(!manager.session_owned_by_other_caller("ps-direct", user_a, "shared-device"));
    assert!(
        !manager
            .stop_for_caller("ps-direct", user_b, "shared-device")
            .await
    );
    manager
        .stop_all_for_caller_device(user_b, "shared-device")
        .await;
    assert!(
        manager.active_tasks.contains_key("ps-direct"),
        "User B device-wide cancel must not kill User A's transcode on a shared DeviceId"
    );

    // 3. HLS session ownership is likewise protected against cross-user/cross-device hijack.
    let _hls_a = manager
        .start_hls(
            TranscodeParams::default(),
            "ps-hls".into(),
            "shared-device".into(),
            "101".into(),
            user_a.to_string(),
            HlsRequestMetadata::default(),
        )
        .await
        .unwrap();
    assert!(matches!(
        manager
            .start_hls(
                TranscodeParams::default(),
                "ps-hls".into(),
                "shared-device".into(),
                "101".into(),
                user_b.to_string(),
                HlsRequestMetadata::default(),
            )
            .await,
        Err(MediaError::Forbidden(_))
    ));
    manager
        .stop_all_for_caller_device(user_b, "shared-device")
        .await;
    assert!(manager.hls_sessions.contains_key("ps-hls"));

    // User A's own device-wide cancel stops both of User A's sessions cleanly.
    manager
        .stop_all_for_caller_device(user_a, "shared-device")
        .await;
    assert!(!manager.active_tasks.contains_key("ps-direct"));
    assert!(!manager.hls_sessions.contains_key("ps-hls"));

    manager.shutdown_all().await;
    let _ = tokio::fs::remove_dir_all(root).await;
}

#[tokio::test]
async fn progressive_fails_before_headers_on_zero_bytes_and_aborts_stream_on_midstream_crash() {
    use futures_util::StreamExt;
    use std::os::unix::fs::PermissionsExt;

    async fn make_script(dir: &std::path::Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        tokio::fs::write(&path, body).await.unwrap();
        let mut perms = tokio::fs::metadata(&path).await.unwrap().permissions();
        perms.set_mode(0o755);
        tokio::fs::set_permissions(&path, perms).await.unwrap();
        path
    }

    let dir = tempfile::tempdir().unwrap();

    // 1. FFmpeg fails immediately with 0 bytes -> Err(TranscodeError), never empty 200 OK.
    let fail_empty = make_script(
        dir.path(),
        "fail-empty.sh",
        "#!/bin/sh\necho 'boom' >&2\nexit 1\n",
    )
    .await;
    let manager = TranscodeManager::new(&fail_empty, dir.path());
    let err = manager
        .start_progressive(
            TranscodeParams::default(),
            "ps-fail".into(),
            "dev".into(),
            "1".into(),
            None,
            false,
        )
        .await;
    assert!(matches!(err, Err(MediaError::TranscodeError(_))));

    // 2. FFmpeg exits 0 with 0 bytes -> Err(TranscodeError), never empty 200 OK.
    let ok_empty = make_script(dir.path(), "ok-empty.sh", "#!/bin/sh\nexit 0\n").await;
    let manager = TranscodeManager::new(&ok_empty, dir.path());
    let err = manager
        .start_progressive(
            TranscodeParams::default(),
            "ps-empty".into(),
            "dev".into(),
            "1".into(),
            None,
            false,
        )
        .await;
    assert!(matches!(err, Err(MediaError::TranscodeError(_))));

    // 3. FFmpeg outputs initial bytes then crashes non-zero -> first chunk
    //    succeeds, then EOF yields Err(io::Error) to abort chunked transfer.
    let mid_crash = make_script(
        dir.path(),
        "mid-crash.sh",
        "#!/bin/sh\nprintf 'partial-chunk'\necho 'midstream error' >&2\nexit 2\n",
    )
    .await;
    let manager = TranscodeManager::new(&mid_crash, dir.path());
    let mut stream = manager
        .start_progressive(
            TranscodeParams::default(),
            "ps-mid".into(),
            "dev".into(),
            "1".into(),
            None,
            false,
        )
        .await
        .expect("initial non-empty chunk commits stream");
    let mut chunks = Vec::new();
    let mut saw_error = false;
    while let Some(item) = stream.next().await {
        match item {
            Ok(bytes) => chunks.extend_from_slice(&bytes),
            Err(_) => {
                saw_error = true;
                break;
            }
        }
    }
    assert_eq!(chunks, b"partial-chunk");
    assert!(
        saw_error,
        "mid-stream non-zero FFmpeg exit must yield an io::Error on stdout EOF"
    );
}

#[tokio::test]
async fn shutdown_admission_gate_rejects_new_starts_and_drains_in_flight_launches() {
    let dir = tempfile::tempdir().unwrap();
    let manager = Arc::new(TranscodeManager::new(blocking_ffmpeg(), dir.path()));

    // Simulate a launch that passed admission just before shutdown_all() runs.
    let launch_guard = manager.try_begin_launch().unwrap();
    let shutdown_manager = Arc::clone(&manager);
    let mut shutdown_fut = Box::pin(shutdown_manager.shutdown_all());
    assert!(
        futures_util::poll!(&mut shutdown_fut).is_pending(),
        "shutdown_all must wait for in-flight launches to drain"
    );

    // Admission is already closed: new stream & HLS starts reject immediately with 503.
    assert!(matches!(
        manager
            .start_stream(
                TranscodeParams::default(),
                "ps-new".into(),
                "dev".into(),
                "1".into(),
                None,
            )
            .await,
        Err(MediaError::ServiceUnavailable(_))
    ));
    assert!(matches!(
        manager
            .start_hls(
                TranscodeParams::default(),
                "ps-hls-new".into(),
                "dev".into(),
                "1".into(),
                "user".into(),
                HlsRequestMetadata::default(),
            )
            .await,
        Err(MediaError::ServiceUnavailable(_))
    ));

    // Releasing the in-flight launch unblocks shutdown_all immediately.
    drop(launch_guard);
    assert!(shutdown_fut.await.is_clean());
    assert!(manager.is_shutting_down());
}

#[tokio::test]
async fn superseded_hw_fallback_does_not_overwrite_newer_hls_session() {
    let dir = tempfile::tempdir().unwrap();
    let manager = TranscodeManager::new("/bin/true", dir.path());
    let meta = HlsRequestMetadata {
        requested_item_id: "10".into(),
        ..Default::default()
    };

    // Start generation 1 (representing a failing HW session) and capture its fallback target.
    let mut first = manager
        .start_hls(
            TranscodeParams {
                video_codec: Some("h264".into()),
                container: "hls".into(),
                ..Default::default()
            },
            "ps-race".into(),
            "dev".into(),
            "10".into(),
            "user".into(),
            meta.clone(),
        )
        .await
        .unwrap();
    let stale_target = first.fallback_target();
    let _ = first.outcome_rx.wait_for(ProcessOutcome::is_finished).await;

    // A newer request/seek for the same session supersedes generation 1.
    let second = manager
        .start_hls(
            TranscodeParams {
                video_codec: Some("h264".into()),
                start_time_secs: Some(60.0),
                container: "hls".into(),
                ..Default::default()
            },
            "ps-race".into(),
            "dev".into(),
            "10".into(),
            "user".into(),
            meta.clone(),
        )
        .await
        .unwrap();
    let newer_storage = second.storage_id.clone();

    // Delayed software fallback for generation 1 MUST be rejected and MUST NOT clobber generation 2.
    let fallback = manager
        .start_hls_software_fallback_for(
            TranscodeParams {
                video_codec: Some("h264".into()),
                container: "hls".into(),
                ..Default::default()
            },
            "ps-race".into(),
            "dev".into(),
            "10".into(),
            "user".into(),
            meta,
            stale_target,
        )
        .await;
    assert!(matches!(fallback, Err(MediaError::TranscodeError(_))));
    assert_eq!(
        manager.hls_sessions.get("ps-race").unwrap().storage_id,
        newer_storage,
        "newer HLS generation must remain untouched"
    );
}

#[tokio::test]
async fn stop_between_progressive_hw_exit_and_sw_fallback_prevents_sw_spawn() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let count_file = dir.path().join("invocations.log");
    let script_path = dir.path().join("fake-hw-ffmpeg.sh");
    let script = format!(
        "#!/bin/sh\necho invoked >> \"{}\"\necho 'Device creation failed: -19' >&2\necho 'Failed to initialise VAAPI connection' >&2\nexit 1\n",
        count_file.display()
    );
    tokio::fs::write(&script_path, script).await.unwrap();
    let mut perms = tokio::fs::metadata(&script_path)
        .await
        .unwrap()
        .permissions();
    perms.set_mode(0o755);
    tokio::fs::set_permissions(&script_path, perms)
        .await
        .unwrap();

    let manager = Arc::new(TranscodeManager::new(&script_path, dir.path()));
    let user_id = Uuid::new_v4();
    let before_fallback = Arc::new(Notify::new());
    let resume_fallback = Arc::new(Notify::new());
    let params = TranscodeParams {
        input: "/media/movie.mkv".into(),
        video_codec: Some("h264".into()),
        audio_codec: Some("aac".into()),
        container: "mp4".into(),
        hw_accel: Some(crate::hardware::HardwareAcceleration::Vaapi),
        ..Default::default()
    };

    let entered = before_fallback.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();

    let task_manager = Arc::clone(&manager);
    let task_before = Arc::clone(&before_fallback);
    let task_resume = Arc::clone(&resume_fallback);
    let handle = tokio::spawn(async move {
        task_manager
            .start_progressive_with_fallback_hook(
                params,
                "ps-stop-race".into(),
                "dev-1".into(),
                "42".into(),
                Some(user_id),
                true,
                task_before,
                task_resume,
            )
            .await
    });

    // Wait until the HW process has exited and start_progressive is about to fall back to SW.
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("HW process should exit and enter fallback handoff");
    assert!(
        !manager.active_tasks.contains_key("ps-stop-race"),
        "HW task has already exited active_tasks before Stop arrives"
    );

    // Stop must still observe and cancel the pending progressive fallback reservation.
    assert!(
        manager
            .stop_for_caller("ps-stop-race", user_id, "dev-1")
            .await
    );
    resume_fallback.notify_one();

    let result = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("progressive start should finish promptly")
        .unwrap();
    assert!(matches!(result, Err(MediaError::TranscodeError(_))));

    let log = tokio::fs::read_to_string(&count_file).await.unwrap();
    assert_eq!(
        log.lines().count(),
        1,
        "software fallback FFmpeg must NOT spawn after Stop cancels the reservation"
    );
}

#[tokio::test]
async fn stop_during_sw_fallback_spawn_revokes_reservation_and_kills_racing_child() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let script_path = dir.path().join("fake-race-ffmpeg.sh");
    // Hardware pass fails with allowlisted VAAPI init error; software fallback
    // emits bytes and stays alive until killed so we verify cancellation reaps it.
    let script = r#"#!/bin/sh
for arg in "$@"; do
  case "$arg" in
    *vaapi*)
      echo 'Device creation failed: -19' >&2
      echo 'Failed to initialise VAAPI connection' >&2
      exit 1
      ;;
  esac
done
printf 'sw-stream'
exec tail -f /dev/null
"#;
    tokio::fs::write(&script_path, script).await.unwrap();
    let mut perms = tokio::fs::metadata(&script_path)
        .await
        .unwrap()
        .permissions();
    perms.set_mode(0o755);
    tokio::fs::set_permissions(&script_path, perms)
        .await
        .unwrap();

    let manager = Arc::new(TranscodeManager::new(&script_path, dir.path()));
    let user_id = Uuid::new_v4();
    let before_register = Arc::new(Notify::new());
    let resume_register = Arc::new(Notify::new());
    let params = TranscodeParams {
        input: "/media/movie.mkv".into(),
        video_codec: Some("h264".into()),
        audio_codec: Some("aac".into()),
        container: "mp4".into(),
        hw_accel: Some(crate::hardware::HardwareAcceleration::Vaapi),
        ..Default::default()
    };

    let entered = before_register.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();

    let task_manager = Arc::clone(&manager);
    let task_before = Arc::clone(&before_register);
    let task_resume = Arc::clone(&resume_register);
    let handle = tokio::spawn(async move {
        task_manager
            .start_progressive_with_register_hook(
                params,
                "ps-register-race".into(),
                "dev-1".into(),
                "42".into(),
                Some(user_id),
                true,
                task_before,
                task_resume,
            )
            .await
    });

    // Wait until SW fallback holds `session_lock` and has spawned its child,
    // right before acquiring `registry_lock` to publish it.
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("SW fallback should spawn and pause before registry publication");

    // Start Stop while SW fallback still holds `session_lock`: `stop_snapshot(..., true)`
    // must atomically revoke the reservation under `registry_lock` before awaiting `session_lock`.
    let mut stop_fut = Box::pin(manager.stop_for_caller("ps-register-race", user_id, "dev-1"));
    assert!(
        futures_util::poll!(&mut stop_fut).is_pending(),
        "Stop must block on session_lock while SW fallback holds it"
    );
    assert!(
        !manager
            .progressive_fallbacks
            .contains_key("ps-register-race"),
        "stop_snapshot must revoke matching progressive fallback reservation immediately under registry_lock"
    );

    // Release SW fallback: it must observe the revoked reservation under `registry_lock`,
    // kill the newly spawned child, and return TranscodeError without publishing an active task.
    resume_register.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("SW fallback should abort promptly")
        .unwrap();
    assert!(matches!(result, Err(MediaError::TranscodeError(_))));
    assert!(
        tokio::time::timeout(Duration::from_secs(5), stop_fut)
            .await
            .expect("Stop should finish once SW fallback releases session_lock")
    );
    assert!(manager.active_tasks.is_empty());
    assert!(manager.process_controls.is_empty());
    assert!(manager.progressive_fallbacks.is_empty());
}

#[tokio::test]
async fn permanent_input_error_does_not_trigger_hw_fallback_while_hw_init_error_does() {
    use std::os::unix::fs::PermissionsExt;

    assert!(!is_hardware_fallback_eligible_stderr(
        "/media/vaapi_demo.mkv: No such file or directory"
    ));
    assert!(!is_hardware_fallback_eligible_stderr(
        "/media/movie.mkv: Permission denied"
    ));
    assert!(!is_hardware_fallback_eligible_stderr(
        "Invalid data found when processing input"
    ));
    assert!(!is_hardware_fallback_eligible_stderr(
        "https://cdn.example/movie.mkv: Server returned 403 Forbidden"
    ));
    assert!(!is_hardware_fallback_eligible_stderr("Connection refused"));
    assert!(is_hardware_fallback_eligible_stderr(
        "[h264_nvenc @ 0x1] Cannot load libcuda.so.1"
    ));
    assert!(is_hardware_fallback_eligible_stderr(
        "[AVHWDeviceContext @ 0x1] Failed to open /dev/dri/renderD128: Permission denied\nDevice creation failed: -13"
    ));
    assert!(is_hardware_fallback_eligible_stderr(
        "Impossible to convert between the formats supported by the filter"
    ));

    let dir = tempfile::tempdir().unwrap();
    let count_file = dir.path().join("invocations.log");
    let script_path = dir.path().join("bad-input-ffmpeg.sh");
    let script = format!(
        "#!/bin/sh\necho invoked >> \"{}\"\necho 'Invalid data found when processing input' >&2\nexit 1\n",
        count_file.display()
    );
    tokio::fs::write(&script_path, script).await.unwrap();
    let mut perms = tokio::fs::metadata(&script_path)
        .await
        .unwrap()
        .permissions();
    perms.set_mode(0o755);
    tokio::fs::set_permissions(&script_path, perms)
        .await
        .unwrap();

    let manager = TranscodeManager::new(&script_path, dir.path());
    let result = manager
        .start_progressive(
            TranscodeParams {
                input: "/media/corrupt.mkv".into(),
                video_codec: Some("h264".into()),
                audio_codec: Some("aac".into()),
                container: "mp4".into(),
                hw_accel: Some(crate::hardware::HardwareAcceleration::Vaapi),
                ..Default::default()
            },
            "ps-corrupt".into(),
            "dev-1".into(),
            "1".into(),
            None,
            true,
        )
        .await;
    assert!(matches!(result, Err(MediaError::TranscodeError(_))));
    let log = tokio::fs::read_to_string(&count_file).await.unwrap();
    assert_eq!(
        log.lines().count(),
        1,
        "permanent input error must fail immediately without software fallback retry"
    );
}

#[tokio::test(start_paused = true)]
async fn begin_generation_and_shutdown_fail_closed_when_child_exit_times_out() {
    let dir = tempfile::tempdir().unwrap();
    let manager = TranscodeManager::new("/bin/true", dir.path());
    let stuck_dir = dir.path().join("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    tokio::fs::create_dir_all(&stuck_dir).await.unwrap();

    let task = test_task("ps-stuck");
    let generation = task.generation;
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let (_outcome_tx, outcome_rx) = watch::channel(ProcessOutcome::Running);
    manager.process_controls.insert(
        "ps-stuck".into(),
        ProcessControl {
            generation,
            cancel_tx,
            outcome_rx,
        },
    );
    manager.active_tasks.insert("ps-stuck".into(), task);
    manager.hls_outputs.insert(
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        HlsOutputInfo {
            session_id: "ps-stuck".into(),
            generation,
            access: HlsAccessContext::new(
                "test-device".into(),
                "test-item".into(),
                "test-user".into(),
                HlsRequestMetadata::default(),
            ),
            plan: test_plan(false),
            output_dir: stuck_dir.clone(),
            last_access_unix: Arc::new(AtomicI64::new(1)),
            completed_at_unix: Arc::new(AtomicI64::new(0)),
            completed_successfully: Arc::new(AtomicBool::new(false)),
        },
    );

    let replace_err = manager
        .begin_generation("ps-stuck", "test-device", None)
        .await;
    assert!(matches!(replace_err, Err(MediaError::TranscodeError(_))));
    assert!(*cancel_rx.borrow());
    assert!(
        tokio::fs::try_exists(&stuck_dir).await.unwrap(),
        "HLS dir must not be deleted while owning child has not confirmed exit"
    );
    assert!(
        manager.process_controls.contains_key("ps-stuck"),
        "live ProcessControl must remain tracked when replacement fails closed"
    );

    let report = manager.shutdown_all().await;
    assert!(!report.is_clean());
    assert_eq!(report.remaining_processes, 1);
    assert_eq!(report.remaining_launches, 0);
    assert!(
        tokio::fs::try_exists(&stuck_dir).await.unwrap(),
        "shutdown_all must not delete HLS dir for a still-live child"
    );
}

#[tokio::test]
async fn hls_epoch_refresh_matches_logical_input_separately_from_canonical_execution_input() {
    let dir = tempfile::tempdir().unwrap();
    let manager = TranscodeManager::new("/bin/true", dir.path());
    let meta = HlsRequestMetadata {
        requested_item_id: "10".into(),
        media_source_id: None,
        access_epoch: 1,
        catalog_epoch: 1,
    };
    let mut handle = manager
        .start_hls(
            TranscodeParams {
                input: "/mnt/storage/real/movie.mkv".into(),
                logical_input: "/media/library/symlink.mkv".into(),
                content_revision: 7,
                video_codec: Some("h264".into()),
                audio_codec: Some("aac".into()),
                container: "hls".into(),
                ..Default::default()
            },
            "ps-symlink".into(),
            "dev-1".into(),
            "10".into(),
            "user-1".into(),
            meta,
        )
        .await
        .unwrap();
    let _ = handle
        .outcome_rx
        .wait_for(ProcessOutcome::is_finished)
        .await;

    let seg_name = format!("{}_00000.ts", handle.storage_id);
    let owner_meta = manager
        .hls_segment_owner_meta("user-1", &seg_name)
        .expect("segment owner meta should exist");

    assert!(
        !manager.refresh_hls_output_epochs(
            &owner_meta,
            "user-1",
            "/mnt/storage/real/movie.mkv",
            7,
            2,
            2,
        ),
        "canonical execution path must not match logical_input"
    );
    assert!(
        manager.refresh_hls_output_epochs(
            &owner_meta,
            "user-1",
            "/media/library/symlink.mkv",
            7,
            2,
            2,
        ),
        "logical catalog play_path must match logical_input for epoch refresh"
    );
}

#[tokio::test]
async fn cancel_by_auth_session_and_user_except_session_scope_transcodes_precisely() {
    let dir = tempfile::tempdir().unwrap();
    let manager = TranscodeManager::with_max_concurrent(blocking_ffmpeg(), dir.path(), 8);
    let user_a = Uuid::new_v4();
    let user_b = Uuid::new_v4();

    // Two distinct auth sessions of user_a on the SAME device + one session of user_b.
    let mut s_a1 = manager
        .start_stream_for(
            TranscodeParams::default(),
            StreamStartTarget {
                session_id: "ps-a1".into(),
                auth_session_id: "auth-a1".into(),
                device_id: "shared-tv".into(),
                item_id: "10".into(),
                user_id: Some(user_a),
            },
        )
        .await
        .unwrap();
    let mut s_a2 = manager
        .start_stream_for(
            TranscodeParams::default(),
            StreamStartTarget {
                session_id: "ps-a2".into(),
                auth_session_id: "auth-a2".into(),
                device_id: "shared-tv".into(),
                item_id: "11".into(),
                user_id: Some(user_a),
            },
        )
        .await
        .unwrap();
    let mut hls_a1 = manager
        .start_hls_for(
            TranscodeParams::default(),
            HlsStartTarget {
                session_id: "hls-a1".into(),
                auth_session_id: "auth-a1".into(),
                device_id: "shared-tv".into(),
                item_id: "12".into(),
                user_id: user_a.to_string(),
            },
            HlsRequestMetadata::default(),
        )
        .await
        .unwrap();
    let mut s_b1 = manager
        .start_stream_for(
            TranscodeParams::default(),
            StreamStartTarget {
                session_id: "ps-b1".into(),
                auth_session_id: "auth-b1".into(),
                device_id: "phone".into(),
                item_id: "13".into(),
                user_id: Some(user_b),
            },
        )
        .await
        .unwrap();
    // Register a pending progressive fallback reservation for auth-a1 too.
    manager.progressive_fallbacks.insert(
        "fb-a1".into(),
        ProgressiveFallbackReservation {
            generation: Uuid::new_v4(),
            auth_session_id: "auth-a1".into(),
            user_id: Some(user_a),
            device_id: "shared-tv".into(),
            item_id: "10".into(),
        },
    );

    // Empty auth_session_id must be a safe no-op.
    manager.cancel_by_auth_session("");
    assert!(manager.active_tasks.contains_key("ps-a1"));

    // Cancelling auth-a1 must stop ps-a1, hls-a1, and fb-a1 while sparing auth-a2 & user_b.
    manager.cancel_by_auth_session("auth-a1");
    assert_eq!(
        s_a1.wait_for_outcome(Duration::from_secs(3)).await,
        ProcessOutcome::Cancelled
    );
    assert!(
        hls_a1
            .outcome_rx
            .wait_for(ProcessOutcome::is_finished)
            .await
            .is_ok()
    );
    assert_eq!(*hls_a1.outcome_rx.borrow(), ProcessOutcome::Cancelled);
    assert!(!manager.progressive_fallbacks.contains_key("fb-a1"));
    assert!(!manager.hls_sessions.contains_key("hls-a1"));
    assert!(manager.active_tasks.contains_key("ps-a2"));
    assert!(manager.active_tasks.contains_key("ps-b1"));

    // Start a third auth session for user_a, then cancel all user_a sessions EXCEPT auth-a2.
    let mut s_a3 = manager
        .start_stream_for(
            TranscodeParams::default(),
            StreamStartTarget {
                session_id: "ps-a3".into(),
                auth_session_id: "auth-a3".into(),
                device_id: "ipad".into(),
                item_id: "14".into(),
                user_id: Some(user_a),
            },
        )
        .await
        .unwrap();
    manager.cancel_by_user_except_session(user_a, Some("auth-a2"));
    assert_eq!(
        s_a3.wait_for_outcome(Duration::from_secs(3)).await,
        ProcessOutcome::Cancelled
    );
    assert!(manager.active_tasks.contains_key("ps-a2"));
    assert!(manager.active_tasks.contains_key("ps-b1"));

    // Cancelling user_a stops auth-a2 while still sparing user_b.
    manager.cancel_by_user(user_a);
    assert_eq!(
        s_a2.wait_for_outcome(Duration::from_secs(3)).await,
        ProcessOutcome::Cancelled
    );
    assert!(manager.active_tasks.contains_key("ps-b1"));

    // Clean up user_b.
    manager.cancel_by_user(user_b);
    assert_eq!(
        s_b1.wait_for_outcome(Duration::from_secs(3)).await,
        ProcessOutcome::Cancelled
    );
}
