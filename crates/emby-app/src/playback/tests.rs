use super::*;
use super::{
    publish::{compute_heartbeat_deltas, next_progress_heartbeat_deltas},
    user_data::sync_snapshot_played_state,
};
use crate::playback_reporting::PlaybackReportingQueue;

#[test]
fn heartbeat_deltas_follow_the_wire_instance_and_are_session_local() {
    let mut runtime = PlaybackRuntimeSnapshot::default();
    let mut report = PlaybackProgressInfo {
        is_paused: Some(true),
        ..Default::default()
    };
    assert_eq!(
        next_progress_heartbeat_deltas(&mut runtime, &report, None).0,
        Some(true)
    );
    assert_eq!(
        next_progress_heartbeat_deltas(&mut runtime, &report, None).0,
        None
    );
    report.play_session_id = Some("late".into());
    assert_eq!(
        next_progress_heartbeat_deltas(&mut runtime, &report, None).0,
        Some(true)
    );
    let mut independent = PlaybackRuntimeSnapshot::default();
    assert_eq!(
        next_progress_heartbeat_deltas(&mut independent, &report, None).0,
        Some(true)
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
    let uid = Uuid::new_v4();
    let mut snap = PlaybackRuntimeSnapshot {
        user_id: uid,
        item_id: 100,
        resolved_item_id: 101,
        ..Default::default()
    };

    snap.clock.start(Some(500_000_000), false, Utc::now());
    assert!(!sync_snapshot_played_state(
        &mut snap,
        Uuid::new_v4(),
        &[100],
        true
    ));
    assert!(!sync_snapshot_played_state(&mut snap, uid, &[999], true));
    assert!(!snap.clock.completed());

    assert!(sync_snapshot_played_state(&mut snap, uid, &[101], true));
    assert!(snap.clock.completed());
    assert!(
        snap.clock
            .stop_observation(None, false, Utc::now())
            .is_none()
    );

    assert!(sync_snapshot_played_state(&mut snap, uid, &[100], false));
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
