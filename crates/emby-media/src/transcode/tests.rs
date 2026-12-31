use super::*;
use std::time::Duration;
use tokio::process::Command;

fn test_plan(copy_audio: bool) -> PlaybackPlan {
    let params = TranscodeParams {
        audio_codec: copy_audio.then(|| "copy".into()),
        ..Default::default()
    };
    PlaybackPlan::new(&params, crate::playback::plan::Output::Hls)
}

fn test_task(session_id: &str) -> TranscodeTaskInfo {
    TranscodeTaskInfo {
        session_id: session_id.to_string(),
        auth_session_id: String::new(),
        user_id: None,
        device_id: "test-device".to_string(),
        item_id: "test-item".to_string(),
        generation: Uuid::new_v4(),
        plan: test_plan(false),
    }
}

#[test]
fn active_play_method_prefers_tasks_and_respects_explicit_sessions() {
    let manager = TranscodeManager::new("/unused/ffmpeg", PathBuf::new());
    let task = test_task("session");
    let output = HlsOutputInfo {
        session_id: task.session_id.clone(),
        generation: Uuid::new_v4(),
        access: HlsAccessContext::new(
            task.device_id.clone(),
            task.item_id.clone(),
            "user".into(),
            HlsRequestMetadata::default(),
        ),
        plan: test_plan(true),
        output_dir: PathBuf::new(),
        last_access_unix: Arc::new(AtomicI64::new(0)),
        completed_at_unix: Arc::new(AtomicI64::new(0)),
        completed_successfully: Arc::new(AtomicBool::new(false)),
    };
    manager.hls_outputs.insert("output".into(), output.clone());
    manager.active_tasks.insert("session".into(), task);
    let lookup = |session, device, item| manager.active_play_method(session, device, item);
    assert_eq!(lookup(None, "test-device", None), Some("Transcode"));
    assert_eq!(lookup(Some("session"), "", None), Some("Transcode"));
    assert_eq!(lookup(Some("missing"), "test-device", None), None);
    assert_eq!(lookup(None, " ", Some("test-item")), None);
    assert_eq!(lookup(Some("session"), "other", None), None);
    assert_eq!(lookup(None, "test-device", Some("other")), None);

    manager.active_tasks.remove("session");
    assert_eq!(lookup(Some(" session "), "", None), Some("DirectStream"));
    output.completed_at_unix.store(1, Ordering::Relaxed);
    assert_eq!(lookup(None, "test-device", None), None);
    output.completed_successfully.store(true, Ordering::Relaxed);
    assert_eq!(
        lookup(Some(" "), " test-device ", None),
        Some("DirectStream")
    );
}

#[tokio::test]
async fn direct_stream_start_waits_for_the_same_session_lock_as_hls() {
    let manager = TranscodeManager::new("/unused/ffmpeg", std::env::temp_dir());
    let lock = manager.session_locks.lock_for("shared".into());
    let guard = lock.lock().await;
    let start = manager.start_stream(
        TranscodeParams::default(),
        "shared".into(),
        "device".into(),
        "item".into(),
        None,
    );
    tokio::pin!(start);
    tokio::select! {
        biased;
        _ = &mut start => panic!("started while the same session was locked"),
        _ = std::future::ready(()) => {}
    }
    drop(guard);
    // The deliberately missing executable is reached only after unlock.
    assert!(matches!(start.await, Err(MediaError::TranscodeError(_))));
}

#[tokio::test]
async fn cancel_terminates_the_tracked_child() {
    let manager = TranscodeManager::new("/unused/ffmpeg", std::env::temp_dir());
    let mut command = Command::new("/bin/sh");
    command
        .args(["-c", "kill -STOP $$"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    let child = command.spawn().unwrap();

    let (_, mut outcome) = manager.track_child(
        child,
        None,
        "test",
        test_task("cancel-test"),
        None,
        None,
        manager.acquire_transcode_slot().unwrap(),
    );
    assert!(manager.cancel("cancel-test"));
    assert!(outcome.wait_for(ProcessOutcome::is_finished).await.is_ok());
    assert_eq!(*outcome.borrow(), ProcessOutcome::Cancelled);
    assert!(!manager.active_tasks.contains_key("cancel-test"));
    assert!(!manager.cancel("cancel-test"));
}

#[tokio::test]
async fn immediately_exiting_child_does_not_leave_a_stale_task() {
    let manager = TranscodeManager::new("/unused/ffmpeg", std::env::temp_dir());
    let mut command = Command::new("/bin/sh");
    command
        .args(["-c", "exit 0"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    let child = command.spawn().unwrap();
    let (outcome_tx, mut outcome_rx) = watch::channel(ProcessOutcome::Running);

    manager.track_child(
        child,
        None,
        "test",
        test_task("short-test"),
        None,
        Some(outcome_tx),
        manager.acquire_transcode_slot().unwrap(),
    );
    assert!(
        outcome_rx
            .wait_for(ProcessOutcome::is_finished)
            .await
            .is_ok()
    );
    assert_eq!(*outcome_rx.borrow(), ProcessOutcome::Succeeded);
    assert!(!manager.active_tasks.contains_key("short-test"));
}

#[tokio::test]
async fn hls_segments_are_scoped_to_their_item_and_output_directory() {
    let root = std::env::temp_dir().join(format!("linlang-hls-test-{}", Uuid::new_v4()));
    let storage_id = Uuid::new_v4().simple().to_string();
    let output_dir = root.join(&storage_id);
    tokio::fs::create_dir_all(&output_dir).await.unwrap();
    let segment_name = format!("{storage_id}_00000.ts");
    let segment_path = output_dir.join(&segment_name);
    tokio::fs::write(&segment_path, b"segment").await.unwrap();

    let manager = TranscodeManager::new("/unused/ffmpeg", &root);
    manager.hls_outputs.insert(
        storage_id.clone(),
        HlsOutputInfo {
            session_id: "session-a".into(),
            generation: Uuid::new_v4(),
            access: HlsAccessContext::new(
                "device-a".into(),
                "item-a".into(),
                "user-a".into(),
                HlsRequestMetadata {
                    requested_item_id: "parent-a".into(),
                    media_source_id: Some("mediasource_item-a".into()),
                    access_epoch: 7,
                    catalog_epoch: 3,
                },
            ),
            output_dir: output_dir.clone(),
            last_access_unix: Arc::new(AtomicI64::new(0)),
            completed_at_unix: Arc::new(AtomicI64::new(0)),
            completed_successfully: Arc::new(AtomicBool::new(false)),
            plan: test_plan(false),
        },
    );

    assert_eq!(
        manager
            .resolve_hls_segment("item-a", "user-a", &segment_name)
            .await
            .unwrap(),
        Some(segment_path.clone())
    );
    assert_eq!(
        manager
            .resolve_hls_segment_for_request(
                "parent-a",
                Some("mediasource_item-a"),
                "user-a",
                7,
                3,
                &segment_name,
            )
            .await
            .unwrap(),
        Some(segment_path)
    );
    let owner = manager
        .hls_segment_owner_meta("user-a", &segment_name)
        .unwrap();
    assert!(!owner.matches_request(None, None));
    assert!(owner.matches_request(None, Some("mediasource_item-a")));
    assert!(!owner.matches_request(None, Some("mediasource_item-b")));
    for (id, source, allowed) in [
        ("parent-a", Some("mediasource_item-a"), true),
        ("item-a", None, true),
        ("item-b", None, false),
        ("invalid", None, false),
        ("item-a", Some("mediasource_item-b"), false),
    ] {
        assert_eq!(owner.matches_request(Some(id), source), allowed);
        assert_eq!(
            manager
                .resolve_hls_segment_for_request(id, source, "user-a", 7, 3, &segment_name)
                .await
                .unwrap()
                .is_some(),
            allowed
        );
    }
    // A catalog change alone must be enough to invalidate a cached segment.
    assert!(
        manager
            .resolve_hls_segment_for_request("parent-a", None, "user-a", 7, 4, &segment_name)
            .await
            .unwrap()
            .is_none()
    );
    // Mismatched media source or advanced access epoch must miss the memory fast path.
    assert!(
        manager
            .resolve_hls_segment_for_request(
                "parent-a",
                Some("mediasource_other"),
                "user-a",
                7,
                3,
                &segment_name,
            )
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        manager
            .resolve_hls_segment_for_request(
                "parent-a",
                Some("mediasource_item-a"),
                "user-a",
                8,
                3,
                &segment_name,
            )
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        manager
            .resolve_hls_segment("item-b", "user-a", &segment_name)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        manager
            .resolve_hls_segment("item-a", "user-b", &segment_name)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        manager
            .resolve_hls_segment("item-a", "user-a", &format!("{storage_id}_../secret.ts"),)
            .await
            .unwrap()
            .is_none()
    );

    // Simulate an ACL lookup racing a replacement, even with the same storage ID.
    manager.hls_outputs.get_mut(&storage_id).unwrap().generation = Uuid::new_v4();
    manager.retire_hls_output(&owner).await;
    assert!(output_dir.exists());
    let current = manager
        .hls_segment_owner_meta("user-a", &segment_name)
        .unwrap();
    manager.retire_hls_output(&current).await;
    assert!(!output_dir.exists());
    let _ = tokio::fs::remove_dir_all(root).await;
}

#[tokio::test]
async fn matching_hls_playlist_reuses_the_existing_process_output() {
    let root = std::env::temp_dir().join(format!("linlang-hls-reuse-{}", Uuid::new_v4()));
    let storage_id = Uuid::new_v4().simple().to_string();
    let output_dir = root.join(&storage_id);
    let playlist_path = output_dir.join(format!("{storage_id}.m3u8"));
    let params = TranscodeParams {
        input: "/media/movie.mkv".into(),
        video_codec: Some("h264".into()),
        container: "hls".into(),
        hls_segment_duration: Some(3),
        ..Default::default()
    };
    let manager = TranscodeManager::new("/definitely-not-started", &root);
    let request_meta = HlsRequestMetadata {
        requested_item_id: "item-a".into(),
        media_source_id: Some("mediasource_item-a".into()),
        access_epoch: 2,
        catalog_epoch: 5,
    };
    let access = HlsAccessContext::new(
        "device-a".into(),
        "item-a".into(),
        "user-a".into(),
        request_meta.clone(),
    );
    let generation = Uuid::new_v4();
    manager.hls_outputs.insert(
        storage_id.clone(),
        HlsOutputInfo {
            session_id: "session-a".into(),
            generation,
            access: Arc::clone(&access),
            output_dir: output_dir.clone(),
            last_access_unix: Arc::new(AtomicI64::new(0)),
            completed_at_unix: Arc::new(AtomicI64::new(0)),
            completed_successfully: Arc::new(AtomicBool::new(false)),
            plan: test_plan(false),
        },
    );
    let (outcome_tx, _) = watch::channel(ProcessOutcome::Running);
    manager.hls_sessions.insert(
        "session-a".into(),
        HlsSessionInfo {
            storage_id,
            generation,
            access,
            params: params.clone(),
            fell_back_to_software: false,
            playlist_path: playlist_path.clone(),
            outcome_tx,
        },
    );

    // Memory-only reuse matches even without DB-derived input/source_video_codec.
    let candidate = TranscodeParams {
        input: String::new(),
        video_codec: Some("h264".into()),
        container: "hls".into(),
        hls_segment_duration: Some(3),
        ..Default::default()
    };
    assert_eq!(
        manager
            .try_reuse_hls_session("session-a", "device-a", "user-a", &request_meta, &candidate)
            .unwrap()
            .playlist_path,
        playlist_path
    );
    // Any epoch change or bitrate change must miss memory reuse.
    let mut stale_meta = request_meta.clone();
    stale_meta.access_epoch += 1;
    stale_meta.catalog_epoch += 1;
    assert!(
        manager
            .try_reuse_hls_session("session-a", "device-a", "user-a", &stale_meta, &candidate)
            .is_none()
    );
    let storage_id = manager
        .hls_sessions
        .get("session-a")
        .unwrap()
        .storage_id
        .clone();
    let segment = format!("{storage_id}_00000.ts");
    let owner = manager.hls_segment_owner_meta("user-a", &segment).unwrap();
    let refresh = |user: &str, input: &str| {
        manager.refresh_hls_output_epochs(
            &owner,
            user,
            input,
            params.content_revision,
            stale_meta.access_epoch,
            stale_meta.catalog_epoch,
        )
    };
    assert!(!refresh("user-b", &params.input));
    assert!(!refresh("user-a", "/media/changed.mkv"));
    assert!(!manager.refresh_hls_output_epochs(
        &owner,
        "user-a",
        &params.input,
        params.content_revision + 1,
        stale_meta.access_epoch,
        stale_meta.catalog_epoch
    ));
    let mut replacement = params.clone();
    replacement.content_revision += 1;
    assert!(
        manager
            .peek_existing_hls_playlist(&replacement, "session-a", "device-a", "item-a", "user-a")
            .is_none()
    );
    assert!(
        manager
            .try_reuse_hls_session("session-a", "device-a", "user-a", &stale_meta, &candidate,)
            .is_none()
    );
    assert!(refresh("user-a", &params.input));
    tokio::fs::create_dir_all(&output_dir).await.unwrap();
    tokio::fs::write(output_dir.join(&segment), b"segment")
        .await
        .unwrap();
    assert_eq!(
        manager
            .resolve_hls_segment_for_request(
                "item-a",
                None,
                "user-a",
                stale_meta.access_epoch,
                stale_meta.catalog_epoch,
                &segment,
            )
            .await
            .unwrap(),
        Some(output_dir.join(&segment)),
    );
    assert!(
        manager
            .try_reuse_hls_session("session-a", "device-a", "user-a", &stale_meta, &candidate,)
            .is_some()
    );

    let mut changed_params = candidate.clone();
    changed_params.video_bitrate = Some(2000);
    assert!(
        manager
            .try_reuse_hls_session(
                "session-a",
                "device-a",
                "user-a",
                &stale_meta,
                &changed_params,
            )
            .is_none()
    );

    assert_eq!(
        manager
            .start_hls(
                params,
                "session-a".into(),
                "device-a".into(),
                "item-a".into(),
                "user-a".into(),
                stale_meta,
            )
            .await
            .unwrap()
            .playlist_path,
        playlist_path
    );
    assert_eq!(manager.session_locks.active_count(), 0);
    let _ = tokio::fs::remove_dir_all(root).await;
}

#[test]
fn ffmpeg_diagnostics_are_bounded_and_input_queries_are_redacted() {
    let mut tail = vec![b'a'; FFMPEG_STDERR_TAIL_LIMIT - 2];
    append_bounded_tail(&mut tail, b"bcdef");
    assert_eq!(tail.len(), FFMPEG_STDERR_TAIL_LIMIT);
    assert!(tail.ends_with(b"bcdef"));

    let args = vec![
        "-i".into(),
        "https://cdn.example.com/movie.mkv?token=secret".into(),
        "-f".into(),
        "hls".into(),
    ];
    let redacted = redacted_ffmpeg_args(&args);
    assert_eq!(redacted[1], "https://cdn.example.com/movie.mkv?***");
    assert!(!redacted.join(" ").contains("secret"));
}

#[tokio::test]
async fn one_reaper_removes_completed_failed_outputs() {
    let root = std::env::temp_dir().join(format!("linlang-hls-reaper-{}", Uuid::new_v4()));
    let output_dir = root.join("output");
    tokio::fs::create_dir_all(&output_dir).await.unwrap();
    let outputs = DashMap::new();
    outputs.insert(
        "failed".into(),
        HlsOutputInfo {
            session_id: "session-a".into(),
            generation: Uuid::new_v4(),
            access: HlsAccessContext::new(
                "device-a".into(),
                "item-a".into(),
                "user-a".into(),
                HlsRequestMetadata::default(),
            ),
            output_dir: output_dir.clone(),
            last_access_unix: Arc::new(AtomicI64::new(1)),
            completed_at_unix: Arc::new(AtomicI64::new(1)),
            completed_successfully: Arc::new(AtomicBool::new(false)),
            plan: test_plan(false),
        },
    );

    reap_hls_outputs(
        &outputs,
        &DashMap::new(),
        &DashMap::new(),
        FAILED_HLS_IDLE_RETENTION.as_secs() as i64 + 1,
    )
    .await;

    assert!(outputs.is_empty());
    assert!(!output_dir.exists());
    let _ = tokio::fs::remove_dir_all(root).await;
}

#[tokio::test]
async fn reaper_cancels_active_hls_after_segment_inactivity() {
    let root = std::env::temp_dir().join(format!("linlang-hls-idle-{}", Uuid::new_v4()));
    let storage_id = Uuid::new_v4().simple().to_string();
    let output_dir = root.join(&storage_id);
    tokio::fs::create_dir_all(&output_dir).await.unwrap();
    let outputs = DashMap::new();
    let generation = Uuid::new_v4();
    outputs.insert(
        storage_id.clone(),
        HlsOutputInfo {
            session_id: "idle-session".into(),
            generation,
            access: HlsAccessContext::new(
                "device-a".into(),
                "item-a".into(),
                "user-a".into(),
                HlsRequestMetadata::default(),
            ),
            output_dir,
            last_access_unix: Arc::new(AtomicI64::new(1)),
            completed_at_unix: Arc::new(AtomicI64::new(0)),
            completed_successfully: Arc::new(AtomicBool::new(false)),
            plan: test_plan(false),
        },
    );
    let sessions = DashMap::new();
    let (outcome_tx, _) = watch::channel(ProcessOutcome::Running);
    sessions.insert(
        "idle-session".into(),
        HlsSessionInfo {
            storage_id: storage_id.clone(),
            generation,
            access: HlsAccessContext::new(
                "device-a".into(),
                "item-a".into(),
                "user-a".into(),
                HlsRequestMetadata::default(),
            ),
            params: TranscodeParams::default(),
            fell_back_to_software: false,
            playlist_path: root.join("playlist.m3u8"),
            outcome_tx,
        },
    );
    let controls = DashMap::new();
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let (_outcome_tx, outcome_rx) = watch::channel(ProcessOutcome::Succeeded);
    controls.insert(
        "idle-session".into(),
        ProcessControl {
            generation,
            cancel_tx,
            outcome_rx,
        },
    );

    reap_hls_outputs(
        &outputs,
        &sessions,
        &controls,
        ACTIVE_HLS_IDLE_TIMEOUT.as_secs() as i64 + 1,
    )
    .await;

    assert!(*cancel_rx.borrow());
    assert!(!sessions.contains_key("idle-session"));
    assert!(
        outputs
            .get(&storage_id)
            .unwrap()
            .completed_at_unix
            .load(Ordering::Acquire)
            > 0
    );
    let _ = tokio::fs::remove_dir_all(root).await;
}

async fn completed_hls_output(
    manager: &TranscodeManager,
    session: &str,
    device: &str,
) -> (String, HlsOutputInfo) {
    // A successful short-lived child leaves the VOD registration available
    // for reuse. The manager creates the output directory itself.
    let mut hls = manager
        .start_hls(
            TranscodeParams::default(),
            session.into(),
            device.into(),
            "item".into(),
            "user".into(),
            HlsRequestMetadata::default(),
        )
        .await
        .unwrap();
    assert!(
        hls.outcome_rx
            .wait_for(ProcessOutcome::is_finished)
            .await
            .is_ok()
    );
    let dir = hls.playlist_path.parent().unwrap();
    assert!(tokio::fs::try_exists(dir).await.unwrap());
    let storage_id = manager
        .hls_sessions
        .get(session)
        .unwrap()
        .storage_id
        .clone();
    let completed = manager
        .hls_outputs
        .get(&storage_id)
        .unwrap()
        .value()
        .clone();
    assert!(completed.completed_successfully.load(Ordering::Acquire));
    (storage_id, completed)
}

mod lifecycle;
