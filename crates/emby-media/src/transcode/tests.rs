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

fn stream_target(
    session_id: &str,
    device_id: &str,
    item_id: &str,
    user_id: Option<Uuid>,
) -> StreamStartTarget {
    StreamStartTarget {
        session_id: session_id.to_string(),
        auth_session_id: String::new(),
        device_id: device_id.to_string(),
        item_id: item_id.to_string(),
        user_id,
    }
}

fn hls_target(session_id: &str, device_id: &str, item_id: &str, user_id: &str) -> HlsStartTarget {
    HlsStartTarget {
        session_id: session_id.to_string(),
        auth_session_id: String::new(),
        device_id: device_id.to_string(),
        item_id: item_id.to_string(),
        user_id: user_id.to_string(),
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
    let start = manager.start_progressive_for(
        TranscodeParams::default(),
        stream_target("shared", "device", "item", None),
        false,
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
            .start_hls_for(
                params,
                hls_target("session-a", "device-a", "item-a", "user-a"),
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
        .start_hls_for(
            TranscodeParams::default(),
            hls_target(session, device, "item", "user"),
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

#[tokio::test(start_paused = true)]
async fn hls_reaper_sleeps_until_exact_deadline_with_single_wakeup_for_idle_vod() {
    let dir = tempfile::tempdir().unwrap();
    let manager = TranscodeManager::new("/unused/ffmpeg", dir.path());
    manager.ensure_hls_reaper();

    // 1. Empty `hls_outputs`: 0 wakeups across an entire idle hour.
    tokio::time::advance(Duration::from_secs(3600)).await;
    assert_eq!(manager.reaper_wakeups.load(Ordering::Relaxed), 0);

    // 2. Insert a completed VOD output (30-minute = 1800s retention) and notify reaper once.
    let storage_id = Uuid::new_v4().simple().to_string();
    let output_dir = dir.path().join(&storage_id);
    tokio::fs::create_dir_all(&output_dir).await.unwrap();
    let now_secs = manager.now_secs();
    let access = HlsAccessContext::new(
        "device-a".into(),
        "101".into(),
        "user-a".into(),
        HlsRequestMetadata {
            requested_item_id: "100".into(),
            ..Default::default()
        },
    );
    let generation = Uuid::new_v4();
    manager.hls_outputs.insert(
        storage_id.clone(),
        HlsOutputInfo {
            session_id: "vod-session".into(),
            generation,
            access: Arc::clone(&access),
            plan: test_plan(false),
            output_dir: output_dir.clone(),
            last_access_unix: Arc::new(AtomicI64::new(now_secs)),
            completed_at_unix: Arc::new(AtomicI64::new(now_secs)),
            completed_successfully: Arc::new(AtomicBool::new(true)),
        },
    );
    let (outcome_tx, _) = watch::channel(ProcessOutcome::Succeeded);
    manager.hls_sessions.insert(
        "vod-session".into(),
        HlsSessionInfo {
            storage_id: storage_id.clone(),
            generation,
            access,
            params: TranscodeParams::default(),
            fell_back_to_software: false,
            playlist_path: output_dir.join("main.m3u8"),
            outcome_tx,
        },
    );
    manager.hls_reaper_notify.notify_one();
    // Let the initial notify wakeup schedule `sleep_until(now + 1800s)`.
    tokio::time::advance(Duration::from_secs(1)).await;
    let baseline_wakeups = manager.reaper_wakeups.load(Ordering::Relaxed);
    assert!(manager.is_version_transcoding(101));
    assert!(manager.is_version_transcoding(100));

    // After 121s (> ACTIVE_HLS_IDLE_TIMEOUT = 120s) without segment fetches,
    // the completed VOD cache no longer blocks archive wash (`is_version_transcoding == false`),
    // AND the reaper has STILL NOT woken up during the 30-minute window!
    tokio::time::advance(Duration::from_secs(120)).await;
    assert!(!manager.is_version_transcoding(101));
    assert_eq!(
        manager.reaper_wakeups.load(Ordering::Relaxed),
        baseline_wakeups
    );

    // Advance up to 1799s total elapsed: still 0 intermediate timer wakeups (down from 60!).
    tokio::time::advance(Duration::from_secs(1678)).await;
    assert!(manager.hls_outputs.contains_key(&storage_id));
    assert_eq!(
        manager.reaper_wakeups.load(Ordering::Relaxed),
        baseline_wakeups
    );

    // At 1800s, a single exact wakeup removes the expired VOD directory and suspends again.
    let ended = manager.subscribe_transcode_ended();
    let reaped = ended.notified();
    tokio::pin!(reaped);
    reaped.as_mut().enable();
    tokio::time::advance(Duration::from_secs(1)).await;
    reaped.await;

    assert!(!manager.hls_outputs.contains_key(&storage_id));
    assert!(!manager.hls_sessions.contains_key("vod-session"));
    assert!(!tokio::fs::try_exists(&output_dir).await.unwrap());
    assert_eq!(
        manager.reaper_wakeups.load(Ordering::Relaxed),
        baseline_wakeups + 1,
        "30-minute idle VOD retention must wake the reaper exactly once"
    );

    // 3. Subsequent idle hour incurs 0 wakeups.
    tokio::time::advance(Duration::from_secs(3600)).await;
    assert_eq!(
        manager.reaper_wakeups.load(Ordering::Relaxed),
        baseline_wakeups + 1
    );
}

#[tokio::test]
async fn hls_reaper_shortens_deadline_to_60s_when_active_ffmpeg_exits_with_failure() {
    let dir = tempfile::tempdir().unwrap();
    let manager = TranscodeManager::new("/bin/false", dir.path());

    let mut handle = manager
        .start_hls_for(
            TranscodeParams::default(),
            hls_target("failed-hls", "device-a", "202", "user-a"),
            HlsRequestMetadata::default(),
        )
        .await
        .unwrap();
    let output_dir = handle.playlist_path.parent().unwrap().to_path_buf();
    let ended = manager.subscribe_transcode_ended();
    assert!(
        handle
            .outcome_rx
            .wait_for(ProcessOutcome::is_finished)
            .await
            .is_ok()
    );
    assert!(!manager.is_version_transcoding(202));

    // Pause virtual time only AFTER the real OS child exit has been observed,
    // so Tokio does not auto-advance past the initial 120s timer while waiting
    // on kernel SIGCHLD delivery under heavy test concurrency.
    tokio::time::pause();

    // Still retained at 58s, then reaped promptly around 60s (well before 120s).
    tokio::time::advance(Duration::from_secs(58)).await;
    assert_eq!(manager.hls_outputs.len(), 1);

    let reaped = ended.notified();
    tokio::pin!(reaped);
    reaped.as_mut().enable();
    tokio::time::advance(Duration::from_secs(3)).await;
    reaped.await;
    assert!(manager.hls_outputs.is_empty());
    assert!(!tokio::fs::try_exists(&output_dir).await.unwrap());
}

#[tokio::test]
async fn version_transcoding_probe_cancel_by_items_and_lifecycle_notifications() {
    let dir = tempfile::tempdir().unwrap();
    let manager = TranscodeManager::new("/bin/sh", dir.path());
    let started = manager.subscribe_transcode_started();
    let ended = manager.subscribe_transcode_ended();

    let started_fut = started.notified();
    tokio::pin!(started_fut);
    started_fut.as_mut().enable();

    let mut keep_child = Command::new("/bin/sh");
    keep_child
        .args(["-c", "kill -STOP $$"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    let keep_proc = keep_child.spawn().unwrap();
    let mut keep_task = test_task("keep-ps");
    keep_task.item_id = "500".into();
    let (_, mut keep_outcome) = manager.track_child(
        keep_proc,
        None,
        "stream",
        keep_task,
        None,
        None,
        manager.acquire_transcode_slot().unwrap(),
    );
    started_fut.await;
    assert!(manager.is_version_transcoding(500));
    assert!(!manager.is_version_transcoding(404));

    let mut del_child = Command::new("/bin/sh");
    del_child
        .args(["-c", "kill -STOP $$"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    let del_proc = del_child.spawn().unwrap();
    let generation = Uuid::new_v4();
    let storage_id = Uuid::new_v4().simple().to_string();
    let hls_dir = dir.path().join(&storage_id);
    tokio::fs::create_dir_all(&hls_dir).await.unwrap();
    let access = HlsAccessContext::new(
        "dev-1".into(),
        "601".into(),
        "user-1".into(),
        HlsRequestMetadata {
            requested_item_id: "600".into(),
            ..Default::default()
        },
    );
    manager.hls_outputs.insert(
        storage_id.clone(),
        HlsOutputInfo {
            session_id: "del-hls".into(),
            generation,
            access: Arc::clone(&access),
            plan: test_plan(false),
            output_dir: hls_dir.clone(),
            last_access_unix: Arc::new(AtomicI64::new(manager.now_secs())),
            completed_at_unix: Arc::new(AtomicI64::new(0)),
            completed_successfully: Arc::new(AtomicBool::new(false)),
        },
    );
    let (hls_outcome_tx, mut hls_outcome_rx) = watch::channel(ProcessOutcome::Running);
    manager.hls_sessions.insert(
        "del-hls".into(),
        HlsSessionInfo {
            storage_id: storage_id.clone(),
            generation,
            access,
            params: TranscodeParams::default(),
            fell_back_to_software: false,
            playlist_path: hls_dir.join("main.m3u8"),
            outcome_tx: hls_outcome_tx.clone(),
        },
    );
    let mut hls_task = test_task("del-hls");
    hls_task.item_id = "601".into();
    hls_task.generation = generation;
    manager.track_child(
        del_proc,
        None,
        "HLS",
        hls_task,
        Some(storage_id.clone()),
        Some(hls_outcome_tx),
        manager.acquire_transcode_slot().unwrap(),
    );

    // Matches both physical version ID (601) and requested primary item ID (600).
    assert!(manager.is_version_transcoding(601));
    assert!(manager.is_version_transcoding(600));

    let ended_fut = ended.notified();
    tokio::pin!(ended_fut);
    ended_fut.as_mut().enable();

    // Deleting logical item 600 must terminate the running physical version 601 HLS session
    // while sparing version 500.
    let deleted = std::collections::HashSet::from([600_i64]);
    manager.cancel_by_items(&deleted);
    assert!(
        hls_outcome_rx
            .wait_for(ProcessOutcome::is_finished)
            .await
            .is_ok()
    );
    ended_fut.await;
    assert!(!manager.is_version_transcoding(601));
    assert!(!manager.is_version_transcoding(600));
    assert!(!manager.hls_sessions.contains_key("del-hls"));
    assert!(manager.is_version_transcoding(500));

    // Clean up version 500 via cancel_by_items as well.
    manager.cancel_by_items(&std::collections::HashSet::from([500_i64]));
    assert!(
        keep_outcome
            .wait_for(ProcessOutcome::is_finished)
            .await
            .is_ok()
    );
    assert!(!manager.is_version_transcoding(500));
}

mod lifecycle;
