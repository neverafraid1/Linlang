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
    assert_eq!(
        next_progress_heartbeat_deltas(&mut runtime, Some(true), None).0,
        Some(true)
    );
    assert_eq!(
        next_progress_heartbeat_deltas(&mut runtime, Some(true), None).0,
        None
    );
    runtime.play_session_id = Some("late".into());
    assert_eq!(
        next_progress_heartbeat_deltas(&mut runtime, Some(true), None).0,
        Some(true)
    );
    let mut independent = PlaybackRuntimeSnapshot::default();
    assert_eq!(
        next_progress_heartbeat_deltas(&mut independent, Some(true), None).0,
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
            next_progress_heartbeat_deltas(&mut runtime, paused, None).0,
            expected
        );
        let last = runtime.reported_heartbeat.as_ref().unwrap();
        assert_eq!(last.play_session_id.as_deref(), Some("active"));
        assert_eq!(last.paused, Some(runtime.clock.paused()));
    }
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
