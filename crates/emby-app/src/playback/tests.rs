use super::*;
use super::{
    publish::{compute_heartbeat_deltas, next_progress_heartbeat_deltas},
    user_data::sync_snapshot_played_state,
};
use crate::playback_reporting::PlaybackReportingQueue;

#[test]
fn repeated_player_fields_skip_the_queue_but_preserve_explicit_changes() {
    use serde_json::json;
    let mut caps = json!({"LinlangSessionState": {
        "PlayQueue": {"ItemIds": ["42", "43"]},
        "CurrentPlaylistItemId": "entry",
        "PlayerState": {"CanSeek": true, "IsPaused": false, "VolumeLevel": 20}
    }});
    let mut report = PlaybackProgressInfo {
        playlist_item_id: Some("entry".into()),
        can_seek: Some(true),
        is_paused: Some(false),
        position_ticks: Some(500),
        ..Default::default()
    };
    for kind in [
        PlaybackReportKind::Progress,
        PlaybackReportKind::Start,
        PlaybackReportKind::Stop,
    ] {
        let update = PlayerUpdate::from_report(&report, kind).unwrap();
        assert_eq!(
            update.repeats_state(&caps),
            kind == PlaybackReportKind::Progress
        );
    }

    report.playlist_item_id = Some("next".into());
    let update = PlayerUpdate::from_report(&report, PlaybackReportKind::Progress).unwrap();
    assert!(!update.repeats_state(&caps));
    update.apply(&mut caps).unwrap();
    report.playlist_item_id = None;
    report.volume_level = Some(0);
    let update = PlayerUpdate::from_report(&report, PlaybackReportKind::Progress).unwrap();
    assert!(!update.repeats_state(&caps));
    update.apply(&mut caps).unwrap();
    let state = &caps["LinlangSessionState"];
    assert_eq!(state["CurrentPlaylistItemId"], "next");
    assert_eq!(state["PlayerState"]["VolumeLevel"], 0);
    assert_eq!(state["PlayQueue"]["ItemIds"], json!(["42", "43"]));

    report.playlist_index = Some(1);
    let update = PlayerUpdate::from_report(&report, PlaybackReportKind::Progress).unwrap();
    assert!(!update.repeats_state(&caps));
    update.apply(&mut caps).unwrap();
    assert_eq!(caps["LinlangSessionState"]["PlayQueue"]["PlaylistIndex"], 1);
    report.playlist_index = None;
    caps["LinlangSessionState"]["PlayerState"] = json!(null);
    let update = PlayerUpdate::from_report(&report, PlaybackReportKind::Progress).unwrap();
    assert!(!update.repeats_state(&caps));
    assert!(update.apply(&mut caps).is_err());
}

#[test]
fn start_with_only_a_cursor_keeps_the_queue_only_for_a_matching_item() {
    use serde_json::json;
    for (item, index, length, preserve) in [
        ("102", 1, 2, true),
        ("103", 1, 2, false),
        ("102", 0, 2, false),
        ("101", 0, 1, false),
    ] {
        let mut caps = json!({"LinlangSessionState": {"PlayQueue": {
            "ItemIds": ["101", "102"], "PlaylistItemIds": ["first", "second"],
            "PlaylistIndex": 0, "PlaylistLength": 2
        }}});
        let report = PlaybackProgressInfo {
            item_id: Some(item.into()),
            playlist_index: Some(index),
            playlist_length: Some(length),
            ..Default::default()
        };
        PlayerUpdate::from_report(&report, PlaybackReportKind::Start)
            .unwrap()
            .apply(&mut caps)
            .unwrap();
        let queue = &caps["LinlangSessionState"]["PlayQueue"];
        assert_eq!(queue["PlaylistLength"], length);
        assert_eq!(queue["PlaylistIndex"], index);
        if preserve {
            assert_eq!(queue["ItemIds"], json!(["101", "102"]));
            assert_eq!(queue["PlaylistItemIds"][1], "second");
        } else {
            assert!(queue["ItemIds"].is_null());
            assert!(queue["PlaylistItemIds"].is_null());
        }
    }
}

#[tokio::test]
async fn canonical_playback_source_reuses_the_authorized_version() {
    let pool = emby_db::PgPool::connect_lazy("postgres://localhost/unused").unwrap();
    pool.close().await;
    let mut item = emby_db::sample_media_row(false, serde_json::json!([]), serde_json::json!({}));
    item.id = 42;
    for source in [None, Some("mediasource_42"), Some(" mediasource_42 ")] {
        let selected = resolve_report_source(&pool, item.clone(), source)
            .await
            .unwrap();
        assert_eq!(selected.id, 42);
    }

    // A decimal alias can refer to a sibling, even when it looks like our
    // own ItemId. All noncanonical sources must still consult the catalog.
    for source in ["42", "mediasource_43", "alternate"] {
        assert!(
            resolve_report_source(&pool, item.clone(), Some(source))
                .await
                .is_err()
        );
    }
}

#[test]
fn heartbeat_deltas_follow_the_resolved_instance_and_are_session_local() {
    let mut runtime = PlaybackRuntimeSnapshot::default();
    let now = DateTime::UNIX_EPOCH;
    assert_eq!(
        next_progress_heartbeat_deltas(&mut runtime, Some(true), None, now).0,
        Some(true)
    );
    assert_eq!(
        next_progress_heartbeat_deltas(&mut runtime, Some(true), None, now).0,
        None
    );
    runtime.play_session_id = Some("late".into());
    assert_eq!(
        next_progress_heartbeat_deltas(&mut runtime, Some(true), None, now).0,
        Some(true)
    );
    let mut independent = PlaybackRuntimeSnapshot::default();
    assert_eq!(
        next_progress_heartbeat_deltas(&mut independent, Some(true), None, now).0,
        Some(true)
    );
}

#[test]
fn time_update_omitting_instance_and_pause_does_not_swallow_resume() {
    let mut runtime = PlaybackRuntimeSnapshot {
        play_session_id: Some("active".into()),
        resolved_item_id: 42,
        ..Default::default()
    };
    runtime.clock.start(Some(0), false, DateTime::UNIX_EPOCH);
    for (paused, expected) in [
        (Some(true), Some(true)),
        (None, None),
        (Some(false), Some(false)),
        (Some(false), None),
    ] {
        let positions = runtime.clock.positions(None, 42, None);
        let _ = runtime
            .clock
            .progress(positions, paused, DateTime::UNIX_EPOCH);
        assert_eq!(
            next_progress_heartbeat_deltas(&mut runtime, paused, None, DateTime::UNIX_EPOCH).0,
            expected
        );
        let last = runtime.reported_heartbeat.as_ref().unwrap();
        assert_eq!(last.play_session_id.as_deref(), Some("active"));
        assert_eq!(last.paused, Some(runtime.clock.paused()));
    }
}

#[test]
fn heartbeat_deltas_republish_play_method_and_pause_after_120s_idle_gap() {
    let base = DateTime::UNIX_EPOCH;
    let mut runtime = PlaybackRuntimeSnapshot {
        play_session_id: Some("active".into()),
        resolved_item_id: 42,
        ..Default::default()
    };
    runtime.clock.start(Some(0), false, base);
    assert_eq!(
        next_progress_heartbeat_deltas(&mut runtime, Some(false), Some("Transcode".into()), base,),
        (Some(false), Some("Transcode".into()))
    );
    // Within the 120s window, unchanged values stay coalesced.
    assert_eq!(
        next_progress_heartbeat_deltas(
            &mut runtime,
            Some(false),
            Some("Transcode".into()),
            base + chrono::Duration::seconds(119),
        ),
        (None, None)
    );
    // Crossing the 120s reporting boundary republishes full paused & play_method
    // even when omitted or unchanged on the resuming heartbeat.
    assert_eq!(
        next_progress_heartbeat_deltas(
            &mut runtime,
            None,
            None,
            base + chrono::Duration::seconds(119 + 120),
        ),
        (Some(false), Some("Transcode".into()))
    );
}

#[test]
fn unchanged_heartbeats_emit_none_deltas_enabling_o1_queue_coalescing() {
    let mut last_paused = Some(false);
    let mut last_method = Some("DirectPlay".to_string());

    // Repeated unpaused DirectPlay heartbeats produce `(None, None)` -> plain heartbeats.
    assert_eq!(
        compute_heartbeat_deltas(
            &mut last_paused,
            &mut last_method,
            Some(false),
            Some("DirectPlay".into()),
        ),
        (None, None)
    );

    let queue = PlaybackReportingQueue::with_capacity(8);
    let uid = Uuid::new_v4();
    let base = Utc::now();
    for step in 0..5 {
        let (is_paused, play_method) = compute_heartbeat_deltas(
            &mut last_paused,
            &mut last_method,
            Some(false),
            Some("DirectPlay".into()),
        );
        let at = base + chrono::Duration::seconds(step * 10);
        assert!(queue.enqueue(PlaybackReportingEvent::Progress {
            session_id: "sess-1".into(),
            user_id: uid,
            logical_item_id: Some(42),
            item_id: Some(42),
            play_session_id: Some("ps-1".into()),
            play_method,
            is_paused,
            client_name: None,
            device_id: "dev-1".into(),
            device_name: None,
            remote_address: None,
            first_occurred_at: at,
            occurred_at: at,
        }));
    }
    let (batch, _) = queue.pop_batch(16);
    assert_eq!(
        batch.len(),
        1,
        "5 unchanged heartbeats must coalesce into 1"
    );

    // Pause transition and play-method switch emit explicit deltas.
    assert_eq!(
        compute_heartbeat_deltas(
            &mut last_paused,
            &mut last_method,
            Some(true),
            Some("Transcode".into()),
        ),
        (Some(true), Some("Transcode".into()))
    );
    assert_eq!(
        compute_heartbeat_deltas(
            &mut last_paused,
            &mut last_method,
            Some(true),
            Some("Transcode".into()),
        ),
        (None, None)
    );
}

#[test]
fn sync_snapshot_played_state_updates_matching_active_runtime() {
    use std::collections::HashSet;
    let uid = Uuid::new_v4();
    let contents = HashSet::from([88]);
    let mut snap = PlaybackRuntimeSnapshot {
        user_id: uid,
        item_id: 100,
        resolved_item_id: 101,
        content_id: Some(88),
        ..Default::default()
    };

    snap.clock.start(Some(500_000_000), false, Utc::now());
    assert!(!sync_snapshot_played_state(
        &mut snap,
        Uuid::new_v4(),
        &contents,
        true
    ));
    assert!(!sync_snapshot_played_state(
        &mut snap,
        uid,
        &HashSet::from([100, 101]),
        true
    ));
    assert!(!snap.clock.completed());

    assert!(sync_snapshot_played_state(&mut snap, uid, &contents, true));
    assert!(snap.clock.completed());
    assert!(
        snap.clock
            .stop_observation(None, false, Utc::now())
            .is_none()
    );

    assert!(sync_snapshot_played_state(&mut snap, uid, &contents, false));
    assert!(!snap.clock.completed());
    assert!(
        snap.clock
            .stop_observation(None, false, Utc::now())
            .is_none()
    );
}

#[test]
fn omitted_is_paused_preserves_the_instance_until_explicit_resume() {
    use emby_dto::enums::ProgressEvent;
    let mut clock = emby_playback::PlaybackClock::default();
    let now = DateTime::UNIX_EPOCH;
    clock.start(None, true, now);
    for event_name in [
        None,
        Some(ProgressEvent::AudioTrackChange),
        Some(ProgressEvent::TimeUpdate),
    ] {
        let report = PlaybackProgressInfo {
            event_name,
            ..Default::default()
        };
        let positions = clock.positions(None, 42, None);
        assert_eq!(
            clock.progress(positions, effective_is_paused(&report), now),
            None
        );
        assert!(clock.paused());
    }
    for report in [
        PlaybackProgressInfo {
            is_paused: Some(false),
            ..Default::default()
        },
        PlaybackProgressInfo {
            event_name: Some(ProgressEvent::Unpause),
            ..Default::default()
        },
    ] {
        clock.start(None, true, now);
        let positions = clock.positions(None, 42, None);
        assert_eq!(
            clock.progress(positions, effective_is_paused(&report), now),
            Some(PauseTransition::Unpaused)
        );
    }
}

#[tokio::test]
async fn itemless_stop_releases_transport_without_overwriting_new_history() -> AppResult<()> {
    let state = crate::runtime::tests::test_state();
    state.db.close().await;
    let manager = Arc::new(emby_media::transcode::TranscodeManager::new(
        &state.config.ffmpeg_path,
        &state.config.transcode_dir,
    ));
    let service = crate::assembly::ServiceWiring::new(&state, manager)
        .finish()
        .playback;
    let user_id = Uuid::new_v4();
    let auth = crate::authentication::AuthenticatedUser {
        user_id,
        user_name: None,
        is_admin: false,
        is_api_key: false,
        device_id: "tv".into(),
        client_name: None,
        token: "token".into(),
        session_id: "login".into(),
    };
    let stop = |id: Option<&str>| {
        service.clone().report(
            PlaybackCaller {
                user_id,
                session_id: auth.session_id.clone(),
                device_id: auth.device_id.clone(),
                client_name: None,
                is_api_key: false,
            },
            PlaybackReport {
                kind: PlaybackReportKind::Stop,
                item_id: None,
                report: PlaybackProgressInfo {
                    play_session_id: id.map(str::to_owned),
                    ..Default::default()
                },
                legacy: false,
                client: PlaybackClient::default(),
                received_at: tokio::time::Instant::now(),
                occurred_at: Utc::now(),
                playback_user: Some(user_id),
                inherit: false,
            },
        )
    };
    let Some(mut orphan) = service.streams.reserve(&auth, 1, 42, None)? else {
        panic!("missing quota permit");
    };
    assert!(orphan.deliver());
    stop(None).await?;
    assert!(!orphan.deliver());
    for id in ["old", "new"] {
        service.playback.activate(
            "login",
            PlaybackRuntimeSnapshot {
                user_id,
                item_id: 42,
                resolved_item_id: 42,
                play_session_id: Some(id.into()),
                ..Default::default()
            },
        );
    }
    let Some(mut current) = service.streams.reserve(&auth, 1, 42, Some("new"))? else {
        panic!("missing replacement quota permit");
    };
    assert!(current.deliver());
    stop(Some("old")).await?;
    assert!(current.deliver());
    assert!(
        service
            .playback
            .target("login", PlaybackReportKind::Progress, None, Some("new"))
            .is_some_and(|target| target.cached.is_some())
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn crossing_90_percent_keeps_stream_slot_alive_until_real_stop() {
    let state = crate::runtime::tests::test_state();
    state.db.close().await;
    let tm = Arc::new(emby_media::transcode::TranscodeManager::new(
        &state.config.ffmpeg_path,
        &state.config.transcode_dir,
    ));
    let services = crate::assembly::ServiceWiring::new(&state, tm).finish();
    let service = services.playback;
    let user_id = Uuid::new_v4();
    let auth = crate::authentication::AuthenticatedUser {
        user_id,
        user_name: Some("viewer".into()),
        is_admin: false,
        is_api_key: false,
        device_id: "tv".into(),
        client_name: Some("Emby".into()),
        token: "tok".into(),
        session_id: "sess-tv".into(),
    };
    let other_auth = crate::authentication::AuthenticatedUser {
        session_id: "sess-phone".into(),
        device_id: "phone".into(),
        ..auth.clone()
    };
    state
        .authorization
        .cache_user_policy(
            user_id,
            serde_json::json!({
                "SimultaneousStreamLimit": 1,
            }),
        )
        .await;
    let perms = emby_catalog::access::MediaPermissions::load(state.catalog_access(), user_id)
        .await
        .unwrap();
    let mut permit = services
        .delivery
        .reserve_stream(&auth, &perms, 100, Some("ps-1"))
        .unwrap()
        .unwrap();
    assert!(permit.deliver());

    let caller = PlaybackCaller {
        user_id,
        session_id: auth.session_id.clone(),
        device_id: auth.device_id.clone(),
        client_name: auth.client_name.clone(),
        is_api_key: false,
    };
    let base = Utc::now();
    let mut runtime = PlaybackRuntimeSnapshot {
        user_id,
        item_id: 100,
        resolved_item_id: 101,
        play_session_id: Some("ps-1".into()),
        run_time_ticks: Some(10_000_000_000),
        ..Default::default()
    };
    runtime.clock.start(Some(0), false, base);

    // 1. Progress crossing >90% triggers watch completion, yet MUST NOT drop the transport slot!
    let at_91 = base + chrono::Duration::seconds(10);
    let pos_91 = runtime.clock.positions(Some(9_100_000_000), 100, None);
    let complete_action = Action::Progress {
        positions: pos_91,
        active: true,
        fresh_start: false,
        starting: false,
        replace: false,
        store: true,
        completed: true,
    };
    service.publish(
        &caller,
        PlaybackReport {
            kind: PlaybackReportKind::Progress,
            item_id: Some(100),
            report: PlaybackProgressInfo {
                play_session_id: Some("ps-1".into()),
                position_ticks: Some(9_100_000_000),
                ..Default::default()
            },
            legacy: false,
            client: PlaybackClient::default(),
            received_at: tokio::time::Instant::now(),
            occurred_at: at_91,
            playback_user: Some(user_id),
            inherit: false,
        },
        runtime,
        complete_action,
        PublishFlags::default(),
    );
    assert!(
        permit.deliver(),
        "90% watch completion must not sever the live stream permit"
    );
    drop(permit);

    // 2. Post-90% heartbeats (when clock.completed() is already true) MUST keep renewing the slot.
    let cached = service
        .playback
        .target(
            &auth.session_id,
            PlaybackReportKind::Progress,
            Some(100),
            Some("ps-1"),
        )
        .unwrap()
        .cached
        .unwrap();
    assert!(cached.clock.completed());
    tokio::time::advance(emby_playback::PLAYBACK_ACTIVE_RUNTIME_TTL / 2).await;
    let at_95 = at_91 + chrono::Duration::seconds(90);
    service.publish(
        &caller,
        PlaybackReport {
            kind: PlaybackReportKind::Progress,
            item_id: Some(100),
            report: PlaybackProgressInfo {
                play_session_id: Some("ps-1".into()),
                position_ticks: Some(9_500_000_000),
                played_to_completion: Some(true),
                ..Default::default()
            },
            legacy: false,
            client: PlaybackClient::default(),
            received_at: tokio::time::Instant::now(),
            occurred_at: at_95,
            playback_user: Some(user_id),
            inherit: false,
        },
        cached,
        Action::Progress {
            positions: HeartbeatPositions {
                reported: Some(9_500_000_000),
                effective: Some(9_500_000_000),
            },
            active: false,
            fresh_start: false,
            starting: false,
            replace: false,
            store: false,
            completed: false,
        },
        PublishFlags::default(),
    );
    tokio::time::advance(emby_playback::PLAYBACK_ACTIVE_RUNTIME_TTL * 3 / 4).await;
    assert!(
        services
            .delivery
            .reserve_stream(&other_auth, &perms, 100, Some("ps-2"))
            .is_err(),
        "post-90% progress must renew the slot so a second device cannot hijack it"
    );

    // 3. Explicit Stop AFTER completion MUST release the slot (no leaked slot).
    let cached = service
        .playback
        .target(
            &auth.session_id,
            PlaybackReportKind::Stop,
            Some(100),
            Some("ps-1"),
        )
        .unwrap()
        .cached
        .unwrap();
    service.stop_transport(&caller, Some("ps-1"), Some(100), Some(&cached));
    service.publish(
        &caller,
        PlaybackReport {
            kind: PlaybackReportKind::Stop,
            item_id: Some(100),
            report: PlaybackProgressInfo {
                play_session_id: Some("ps-1".into()),
                position_ticks: Some(9_900_000_000),
                ..Default::default()
            },
            legacy: false,
            client: PlaybackClient::default(),
            received_at: tokio::time::Instant::now(),
            occurred_at: at_95 + chrono::Duration::seconds(30),
            playback_user: Some(user_id),
            inherit: false,
        },
        cached,
        Action::Stop {
            position: Some(9_900_000_000),
            reported_at: at_95 + chrono::Duration::seconds(30),
            completed: true,
            store: false,
        },
        PublishFlags::default(),
    );
    assert!(
        services
            .delivery
            .reserve_stream(&other_auth, &perms, 100, Some("ps-2"))
            .is_ok(),
        "real Stop after prior 90% completion must release the concurrency slot"
    );
}

#[test]
fn missing_duration_refresh_targets_stop_and_completion_eligible_progress_only() {
    let mut runtime = PlaybackRuntimeSnapshot {
        resolved_item_id: 202,
        ..Default::default()
    };
    let zero = PlaybackProgressInfo::default();
    let positive = PlaybackProgressInfo {
        position_ticks: Some(1_000),
        ..Default::default()
    };
    let explicit = PlaybackProgressInfo {
        played_to_completion: Some(true),
        ..Default::default()
    };
    assert!(should_refresh_missing_duration(
        &runtime,
        PlaybackReportKind::Stop,
        &zero
    ));
    assert!(!should_refresh_missing_duration(
        &runtime,
        PlaybackReportKind::Progress,
        &zero
    ));
    assert!(should_refresh_missing_duration(
        &runtime,
        PlaybackReportKind::Progress,
        &positive
    ));
    assert!(should_refresh_missing_duration(
        &runtime,
        PlaybackReportKind::Completion,
        &explicit
    ));
    assert!(!should_refresh_missing_duration(
        &runtime,
        PlaybackReportKind::Start,
        &positive
    ));

    runtime.run_time_ticks = Some(10_000_000);
    assert!(!should_refresh_missing_duration(
        &runtime,
        PlaybackReportKind::Stop,
        &zero
    ));
    runtime.run_time_ticks = None;
    runtime.clock.complete();
    assert!(!should_refresh_missing_duration(
        &runtime,
        PlaybackReportKind::Stop,
        &zero
    ));
}

#[tokio::test(start_paused = true)]
async fn db_cleared_binding_forces_synchronous_rebind_on_next_heartbeat() {
    let state = crate::runtime::tests::test_state();
    state.db.close().await;
    let tm = Arc::new(emby_media::transcode::TranscodeManager::new(
        &state.config.ffmpeg_path,
        &state.config.transcode_dir,
    ));
    let service = crate::assembly::ServiceWiring::new(&state, tm)
        .finish()
        .playback;
    let user_id = Uuid::new_v4();
    let caller = PlaybackCaller {
        user_id,
        session_id: "sess-i1".into(),
        device_id: "tv".into(),
        client_name: Some("Emby".into()),
        is_api_key: false,
    };
    let mut runtime = PlaybackRuntimeSnapshot {
        user_id,
        item_id: 100,
        resolved_item_id: 100,
        play_session_id: Some("ps-i1".into()),
        run_time_ticks: Some(10_000_000_000),
        ..Default::default()
    };
    runtime.clock.start(Some(600_000_000), true, Utc::now());
    service.playback.activate_report(
        &caller.session_id,
        runtime.clone(),
        tokio::time::Instant::now(),
        true,
    );

    // Background worker cleared `sessions.now_playing_item_id` after 2m inactivity.
    service
        .playback
        .mark_db_bindings_cleared(std::slice::from_ref(&caller.session_id));

    let target = service
        .playback
        .target(
            &caller.session_id,
            PlaybackReportKind::Progress,
            Some(100),
            Some("ps-i1"),
        )
        .unwrap();
    assert_eq!(target.binding, SessionBinding::Stale);

    // Even a stationary paused heartbeat plans `replace: true` so DB re-binds,
    // yet MUST NOT revoke an unpersisted queued seek (`replaces_progress() == false`).
    let report = PlaybackReport {
        kind: PlaybackReportKind::Progress,
        item_id: Some(100),
        report: PlaybackProgressInfo {
            play_session_id: Some("ps-i1".into()),
            position_ticks: Some(600_000_000),
            is_paused: Some(true),
            ..Default::default()
        },
        legacy: false,
        client: PlaybackClient::default(),
        received_at: tokio::time::Instant::now(),
        occurred_at: Utc::now(),
        playback_user: Some(user_id),
        inherit: false,
    };
    let action = service
        .plan(&caller, &report, &runtime, target.binding)
        .await
        .unwrap();
    assert!(matches!(
        action,
        Action::Progress {
            fresh_start: false,
            starting: true,
            replace: true,
            ..
        }
    ));
    assert!(action.writes());
    assert!(
        !action.replaces_progress(),
        "stationary paused Stale rebind must not supersede an unpersisted queued seek"
    );

    // A Stale rebind carrying a NEW seek position replaces progress (and queues the new position).
    let sought_report = PlaybackReport {
        report: PlaybackProgressInfo {
            position_ticks: Some(750_000_000),
            ..report.report.clone()
        },
        ..report
    };
    let sought_action = service
        .plan(&caller, &sought_report, &runtime, target.binding)
        .await
        .unwrap();
    assert!(sought_action.replaces_progress());

    // Even on an identical stationary paused heartbeat, a fresh Unbound session
    // still supersedes any stale progress token (`fresh_start: true`).
    let paused_report = PlaybackReport {
        report: PlaybackProgressInfo {
            position_ticks: Some(600_000_000),
            ..sought_report.report
        },
        ..sought_report
    };
    let unbound_action = service
        .plan(&caller, &paused_report, &runtime, SessionBinding::Unbound)
        .await
        .unwrap();
    assert!(matches!(
        unbound_action,
        Action::Progress {
            fresh_start: true,
            ..
        }
    ));
    assert!(unbound_action.replaces_progress());

    // Even after 90% completion, a cleared DB binding still plans `replace: true`
    // without re-writing watch history (`store: false`).
    runtime.clock.complete();
    let completed_action = service
        .plan(&caller, &paused_report, &runtime, target.binding)
        .await
        .unwrap();
    assert!(matches!(
        completed_action,
        Action::Progress {
            fresh_start: false,
            starting: true,
            replace: true,
            store: false,
            ..
        }
    ));
    assert!(!completed_action.replaces_progress());
}

#[tokio::test(start_paused = true)]
async fn monotonic_guard_rejects_duplicate_start_retry_cross_item_stale_progress_and_allows_ntp_rollback()
 {
    let state = crate::runtime::tests::test_state();
    state.db.close().await;
    let tm = Arc::new(emby_media::transcode::TranscodeManager::new(
        &state.config.ffmpeg_path,
        &state.config.transcode_dir,
    ));
    let service = crate::assembly::ServiceWiring::new(&state, tm)
        .finish()
        .playback;
    let caller = PlaybackCaller {
        user_id: Uuid::nil(),
        session_id: "sess-i2".into(),
        device_id: "tv".into(),
        client_name: Some("Emby".into()),
        is_api_key: false,
    };

    let t1 = tokio::time::Instant::now();
    tokio::time::advance(std::time::Duration::from_secs(10)).await;
    let t2 = tokio::time::Instant::now();
    tokio::time::advance(std::time::Duration::from_secs(10)).await;
    let t3 = tokio::time::Instant::now();

    let wall_now = Utc::now();
    let mut active = PlaybackRuntimeSnapshot {
        user_id: Uuid::nil(),
        item_id: 200,
        resolved_item_id: 200,
        started_version: Some(200),
        play_session_id: Some("ps-200".into()),
        run_time_ticks: Some(10_000_000_000),
        ..Default::default()
    };
    active.clock.start(Some(500_000_000), false, wall_now);
    service
        .playback
        .activate_report(&caller.session_id, active, t2, true);

    // 1. Earlier duplicate Start retry (received at t1 < t2) normalizes to Progress
    // and MUST be rejected without overwriting position 500M back to 100M.
    service
        .clone()
        .report(
            PlaybackCaller {
                user_id: caller.user_id,
                session_id: caller.session_id.clone(),
                device_id: caller.device_id.clone(),
                client_name: caller.client_name.clone(),
                is_api_key: false,
            },
            PlaybackReport {
                kind: PlaybackReportKind::Start,
                item_id: Some(200),
                report: PlaybackProgressInfo {
                    play_session_id: Some("ps-200".into()),
                    position_ticks: Some(100_000_000),
                    ..Default::default()
                },
                legacy: false,
                client: PlaybackClient::default(),
                received_at: t1,
                occurred_at: wall_now - chrono::Duration::seconds(10),
                playback_user: None,
                inherit: false,
            },
        )
        .await
        .unwrap();
    let after_dup = service
        .playback
        .target(
            &caller.session_id,
            PlaybackReportKind::Progress,
            Some(200),
            Some("ps-200"),
        )
        .unwrap()
        .cached
        .unwrap();
    assert_eq!(
        after_dup.clock.positions(None, 200, None).effective,
        Some(500_000_000),
        "earlier duplicate Start retry must not clobber newer Progress position"
    );

    // 2. Cross-item stale Progress for old item 100 (received at t1 < t2) hits
    // Unbound and MUST be rejected before touching DB or hijacking item 200.
    service
        .clone()
        .report(
            PlaybackCaller {
                user_id: caller.user_id,
                session_id: caller.session_id.clone(),
                device_id: caller.device_id.clone(),
                client_name: caller.client_name.clone(),
                is_api_key: false,
            },
            PlaybackReport {
                kind: PlaybackReportKind::Progress,
                item_id: Some(100),
                report: PlaybackProgressInfo {
                    play_session_id: Some("ps-100".into()),
                    position_ticks: Some(900_000_000),
                    ..Default::default()
                },
                legacy: false,
                client: PlaybackClient::default(),
                received_at: t1,
                occurred_at: wall_now - chrono::Duration::seconds(10),
                playback_user: None,
                inherit: false,
            },
        )
        .await
        .unwrap();
    let after_cross = service
        .playback
        .target(
            &caller.session_id,
            PlaybackReportKind::Progress,
            Some(200),
            Some("ps-200"),
        )
        .unwrap()
        .cached
        .unwrap();
    assert_eq!(after_cross.item_id, 200);
    assert_eq!(
        after_cross.clock.positions(None, 200, None).effective,
        Some(500_000_000),
        "stale cross-item Progress must not hijack active item 200"
    );

    // 3. Wall-clock NTP rollback (occurred_at steps backwards 5 minutes while
    // monotonic received_at advances to t3 > t2) MUST be accepted!
    service
        .clone()
        .report(
            caller,
            PlaybackReport {
                kind: PlaybackReportKind::Progress,
                item_id: Some(200),
                report: PlaybackProgressInfo {
                    play_session_id: Some("ps-200".into()),
                    position_ticks: Some(650_000_000),
                    ..Default::default()
                },
                legacy: false,
                client: PlaybackClient::default(),
                received_at: t3,
                occurred_at: wall_now - chrono::Duration::minutes(5),
                playback_user: None,
                inherit: false,
            },
        )
        .await
        .unwrap();
    let after_ntp = service
        .playback
        .target(
            "sess-i2",
            PlaybackReportKind::Progress,
            Some(200),
            Some("ps-200"),
        )
        .unwrap()
        .cached
        .unwrap();
    assert_eq!(
        after_ntp.clock.positions(None, 200, None).effective,
        Some(650_000_000),
        "NTP wall-clock rollback must not reject monotonically newer progress"
    );

    // 4. Out-of-order stale `Start` arriving after `Stop` (`binding == Unbound`,
    // `received_at < session_last_received_at`) MUST be discarded (`Ok(false)`)
    // without reviving the stopped session or querying the closed database.
    tokio::time::advance(std::time::Duration::from_secs(10)).await;
    let t4 = tokio::time::Instant::now();
    service
        .playback
        .finish_report("sess-i2", 200, Some("ps-200".into()), t4);
    let stale_start_accepted = service
        .clone()
        .report(
            PlaybackCaller {
                user_id: Uuid::nil(),
                session_id: "sess-i2".into(),
                device_id: "tv".into(),
                client_name: Some("Emby".into()),
                is_api_key: false,
            },
            PlaybackReport {
                kind: PlaybackReportKind::Start,
                item_id: Some(200),
                report: PlaybackProgressInfo {
                    play_session_id: Some("ps-200".into()),
                    position_ticks: Some(0),
                    ..Default::default()
                },
                legacy: false,
                client: PlaybackClient::default(),
                received_at: t3,
                occurred_at: wall_now,
                playback_user: None,
                inherit: false,
            },
        )
        .await
        .unwrap();
    assert!(
        !stale_start_accepted,
        "out-of-order Start older than Stop must be rejected"
    );
    assert!(
        service
            .playback
            .target(
                "sess-i2",
                PlaybackReportKind::Progress,
                Some(200),
                Some("ps-200")
            )
            .is_none(),
        "rejected stale Start must not resurrect stopped playback"
    );
}
