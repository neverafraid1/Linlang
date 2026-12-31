use super::*;
use emby_app::playback::PlayerUpdate;

fn test_auth(user_id: Uuid, is_admin: bool) -> AuthenticatedUser {
    AuthenticatedUser {
        user_id,
        user_name: None,
        is_admin,
        is_api_key: false,
        device_id: "test-device".into(),
        client_name: Some("test-client".into()),
        token: "test-token".into(),
        session_id: "test-session".into(),
    }
}

#[test]
fn playback_user_scope_rejects_cross_user_updates() {
    let own = Uuid::new_v4();
    let other = Uuid::new_v4();
    let error = playback_user_id(&test_auth(own, false), Some(&other.to_string()))
        .expect_err("cross-user update must be rejected");
    assert!(matches!(
        error,
        ApiError::Forbidden(message) if message == "Cannot update another user's data"
    ));
}

#[test]
fn playback_user_scope_allows_admin_and_rejects_malformed_ids() {
    let admin = test_auth(Uuid::new_v4(), true);
    let target = Uuid::new_v4();
    assert_eq!(
        playback_user_id(&admin, Some(&target.to_string())).unwrap(),
        Some(target)
    );
    let padded = format!(" {target}");
    for value in ["not-a-user-id", padded.as_str()] {
        assert!(matches!(
            playback_user_id(&admin, Some(value)),
            Err(ApiError::ValidationError(message)) if message == "Invalid user ID"
        ));
    }
}

#[test]
fn legacy_user_report_merges_query_and_body_fields() {
    let query = PlaybackReportQuery {
        position_ticks: Some(42),
        media_source_id: Some("media-source".into()),
        play_session_id: Some("query-session".into()),
        ..Default::default()
    };
    let report = legacy_user_playback_report(PlaybackProgressInfo::default(), &query, 11);
    assert_eq!(report.item_id.as_deref(), Some("11"));
    assert_eq!(report.position_ticks, Some(42));
    assert_eq!(report.play_session_id.as_deref(), Some("query-session"));
    assert_eq!(
        report.play_method,
        Some(emby_dto::enums::PlayMethod::DirectPlay)
    );

    let report = legacy_user_playback_report(
        playback_report_from_value(json!({ "PositionTicks": 84, "PlaySessionId": "body-session" })),
        &query,
        11,
    );
    assert_eq!(report.position_ticks, Some(84),);
    assert_eq!(report.play_session_id.as_deref(), Some("body-session"));
}

#[test]
fn playback_body_parser_is_tolerant_of_client_extra_fields() {
    let body = serde_json::json!({
        "ItemId": 42,
        "PositionTicks": "12345",
        "IsPaused": "true",
        "EventName": "time_update",
        "PlayMethod": "ClientCustomMode",
        "RepeatMode": "RepeatNone",
        "NowPlayingQueue": [
            { "Id": 42, "PlaylistItemId": 7 },
            "43"
        ],
        "UnknownYambyField": { "Nested": true }
    });

    let report = parse_playback_body(Bytes::from(body.to_string())).unwrap();

    assert_eq!(report.item_id.as_deref(), Some("42"));
    assert_eq!(report.position_ticks, Some(12345));
    assert_eq!(report.is_paused, Some(true));
    assert_eq!(
        report.event_name,
        Some(emby_dto::enums::ProgressEvent::TimeUpdate)
    );
    assert_eq!(
        report.repeat_mode,
        Some(emby_dto::enums::RepeatMode::RepeatNone)
    );
    assert_eq!(report.play_method, None);
    assert_eq!(report.now_playing_queue.len(), 2);
    assert_eq!(
        report.now_playing_queue[0].playlist_item_id.as_deref(),
        Some("7")
    );
}

#[test]
fn invalid_playback_body_is_a_noop_report() {
    for invalid in ["{not json", "null", "[]", "true", " "] {
        assert!(parse_playback_body(Bytes::from_static(invalid.as_bytes())).is_none());
    }
    let query = PlaybackReportQuery {
        play_session_id: Some(" ps ".into()),
        position_ticks: Some(42),
        ..Default::default()
    };
    for valid in [Bytes::new(), Bytes::from_static(b"{}")] {
        let report = merge_playback_report(parse_playback_body(valid).unwrap(), &query);
        assert_eq!(report.play_session_id.as_deref(), Some("ps"));
        assert_eq!(report.position_ticks, Some(42));
    }
}

#[test]
fn position_only_progress_does_not_mutate_session_runtime_state() {
    let report = PlaybackProgressInfo {
        item_id: Some("42".into()),
        position_ticks: Some(123_000),
        ..Default::default()
    };

    assert!(PlayerUpdate::from_report(&report, PlaybackReportKind::Progress).is_none());
}

#[test]
fn playback_start_keeps_a_single_item_queue() {
    let report = PlaybackProgressInfo {
        item_id: Some("42".into()),
        ..Default::default()
    };

    let queue = PlayerUpdate::from_report(&report, PlaybackReportKind::Start)
        .unwrap()
        .queue
        .expect("start queue");
    assert_eq!(queue.item_ids, ["42"]);
}

#[test]
fn playback_ping_requires_a_nonempty_query_key() {
    let missing = PlaybackPingQuery::default();
    assert!(matches!(
        required_play_session_id(&missing),
        Err(ApiError::PlainText { .. })
    ));

    let empty = PlaybackPingQuery {
        play_session_id: Some(String::new()),
    };
    assert!(matches!(
        required_play_session_id(&empty),
        Err(ApiError::PlainText { .. })
    ));

    let valid = PlaybackPingQuery {
        play_session_id: Some("play-session".into()),
    };
    assert_eq!(required_play_session_id(&valid).unwrap(), "play-session");
}

#[test]
fn create_api_key_query_accepts_emby_lowercase_app_parameter() {
    let query: CreateApiKeyQuery =
        serde_json::from_value(serde_json::json!({ "app": "compat-audit" })).unwrap();

    assert_eq!(query.app.as_deref(), Some("compat-audit"));
}

#[test]
fn api_key_paging_uses_reference_integer_rules() {
    assert_eq!(parse_api_key_page_value(None).unwrap(), None);
    assert_eq!(parse_api_key_page_value(Some("1")).unwrap(), Some(1));
    assert_eq!(parse_api_key_page_value(Some("-1")).unwrap(), Some(-1));
    let error = parse_api_key_page_value(Some("bad")).expect_err("bad integer must fail");
    assert!(matches!(error, ApiError::PlainText { .. }));

    assert_eq!(admin_page_window(None, None), (0, 300, false));
    assert_eq!(admin_page_window(Some(0), None), (0, 300, false));
    assert_eq!(admin_page_window(Some(1), None), (1, 1, true));
    assert_eq!(admin_page_window(Some(-1), None), (0, 1, true));
    assert_eq!(admin_page_window(None, Some(0)), (0, 0, true));
}

#[test]
fn play_queue_from_report_preserves_client_public_ids_without_rewriting() {
    let body = serde_json::to_vec(&serde_json::json!({
        "ItemId": "100",
        "NowPlayingQueue": [
            { "Id": 100, "PlaylistItemId": "playlistItem0" },
            { "Id": "101", "PlaylistItemId": "playlistItem1" }
        ],
        "PlaylistIndex": 0,
        "PlaylistLength": 2
    }))
    .unwrap();
    let report = parse_playback_body(Bytes::from(body)).unwrap();
    let queue = PlayerUpdate::from_report(&report, PlaybackReportKind::Progress)
        .unwrap()
        .queue
        .expect("queue must be extracted");
    assert_eq!(queue.item_ids, vec!["100", "101"]);
    assert_eq!(
        queue.playlist_item_ids,
        vec!["playlistItem0", "playlistItem1"]
    );
    assert_eq!(queue.playlist_index, Some(0));
    assert_eq!(queue.playlist_length, Some(2));
}

#[test]
fn partial_queue_reports_preserve_items_and_missing_entry_ids() {
    let mut stored = json!({});
    for value in [
        json!({
            "NowPlayingQueue": [{"Id": 101}, {"Id": 102, "PlaylistItemId": 42}],
            "PlaylistItemIds": [42],
            "PlaylistIndex": 0,
            "PlaylistLength": 3
        }),
        json!({"PlaylistIndex": 1}),
        json!({"PlaylistLength": 5}),
    ] {
        let report = playback_report_from_value(value);
        PlayerUpdate::from_report(&report, PlaybackReportKind::Progress)
            .unwrap()
            .apply(&mut stored)
            .unwrap();
    }
    let queue = &session_state_object(&stored).unwrap()[PLAY_QUEUE_STATE_KEY];
    assert_eq!(queue["ItemIds"], json!(["101", "102"]));
    assert_eq!(playlist_id_slots(queue.get("PlaylistItemIds")), ["", "42"]);
    assert_eq!(queue["PlaylistIndex"], 1);
    assert_eq!(queue["PlaylistLength"], 5);

    let report = playback_report_from_value(json!({
        "NowPlayingQueue": [101, 101],
        "PlaylistItemIds": [null, 73]
    }));
    let update = PlayerUpdate::from_report(&report, PlaybackReportKind::Progress)
        .unwrap()
        .queue
        .unwrap();
    assert_eq!(update.playlist_item_ids, ["", "73"]);
}

#[test]
fn queue_ids_use_original_slots_and_prefer_inline_values() {
    let report = playback_report_from_value(json!({
        "NowPlayingQueue": [
            null, {"Id": 101}, {}, {"Id": 102, "PlaylistItemId": "inline"},
            false, {"Id": 101, "PlaylistItemId": null}, {"Id": null}
        ],
        "PlaylistItemIds": [10, 11, 12, 13, 14, 15, 16]
    }));
    let queue = PlayerUpdate::from_report(&report, PlaybackReportKind::Progress)
        .unwrap()
        .queue
        .unwrap();
    assert_eq!(queue.item_ids, ["101", "102", "101"]);
    assert_eq!(queue.playlist_item_ids, ["11", "inline", "15"]);
}

#[test]
fn compressed_playlist_ids_do_not_shift_past_invalid_entries() {
    for ids in [json!([41]), json!([41, 42])] {
        let report = playback_report_from_value(json!({
            "NowPlayingQueue": [101, null, {"Id": 102, "PlaylistItemId": 42}],
            "PlaylistItemIds": ids
        }));
        let queue = PlayerUpdate::from_report(&report, PlaybackReportKind::Progress)
            .unwrap()
            .queue
            .unwrap();
        assert_eq!(queue.item_ids, ["101", "102"]);
        assert_eq!(queue.playlist_item_ids, ["", "42"]);
    }
}

#[test]
fn user_data_patch_distinguishes_missing_invalid_and_zero() {
    use super::playstate::parse_user_data_change;
    use emby_app::playback::UserDataChange;
    assert!(matches!(
        parse_user_data_change(&json!({"PlayCount":0})),
        Ok(UserDataChange::Update {
            position: None,
            played: None,
            play_count: Some(0)
        })
    ));
    for invalid in [
        json!(false),
        json!({"Played":null}),
        json!({"Played":0}),
        json!({"PlayCount":2147483648_i64}),
        json!({"PlaybackPositionTicks":"100"}),
    ] {
        assert!(matches!(
            parse_user_data_change(&invalid),
            Err(ApiError::ValidationError(_))
        ));
    }
}

#[test]
fn oversized_now_playing_queue_is_capped_and_preserves_mismatch_guard() {
    let cap = emby_app::sessions::MAX_PLAY_QUEUE_ITEMS;
    let queue_items: Vec<Value> = (0..cap + 100).map(|_| json!(42)).collect();
    let matching_ids: Vec<String> = (0..cap + 100).map(|idx| format!("slot-{idx}")).collect();
    let mismatched_ids: Vec<String> = (0..cap + 105).map(|idx| format!("slot-{idx}")).collect();

    let matched = playback_report_from_value(json!({
        "NowPlayingQueue": queue_items,
        "PlaylistItemIds": matching_ids,
    }));
    assert_eq!(matched.now_playing_queue.len(), cap);
    assert_eq!(matched.playlist_item_ids.len(), cap);
    assert_eq!(matched.playlist_item_ids[0], "slot-0");

    let mismatched = playback_report_from_value(json!({
        "NowPlayingQueue": queue_items,
        "PlaylistItemIds": mismatched_ids,
    }));
    assert_eq!(mismatched.now_playing_queue.len(), cap);
    assert!(mismatched.playlist_item_ids.is_empty());
}

#[tokio::test]
async fn session_write_routes_enforce_64kib_body_limit() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let root = tempfile::tempdir().unwrap();
    let services = crate::test_state(root.path()).isolated_wiring().finish();
    let app = router().with_state(SessionRoutes {
        sessions: services.sessions,
        accounts: services.accounts,
        auth_keys: services.auth_keys,
        playback: services.playback,
        resources: services.resources,
    });
    let auth = test_auth(Uuid::new_v4(), false);
    let oversized = format!(
        "{{\"Pad\":\"{}\"}}",
        "x".repeat(SESSION_WRITE_BODY_LIMIT + 1024)
    );

    for path in ["/Sessions/Capabilities/Full", "/Sessions/Playing"] {
        let mut request = Request::builder()
            .method("POST")
            .uri(path)
            .header("content-type", "application/json")
            .body(Body::from(oversized.clone()))
            .unwrap();
        request.extensions_mut().insert(auth.clone());
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(
            response.status(),
            StatusCode::PAYLOAD_TOO_LARGE,
            "oversized body must be rejected for {path}"
        );
    }
}
