use super::{
    LOCAL_SESSION_CACHE_LIMIT, SessionCache, prune_local_session_cache, session_cache_key,
};
use uuid::Uuid;

#[test]
fn session_cache_key_does_not_expose_the_access_token() {
    let token = "sensitive-session-token";
    let key = session_cache_key(token);
    assert!(key.starts_with("session:"));
    assert!(!key.contains(token));
}

#[test]
fn local_session_cache_prunes_expired_entries_at_its_limit() {
    let sessions = dashmap::DashMap::new();
    let expiry = dashmap::DashMap::new();
    let expired_at = std::time::Instant::now() - std::time::Duration::from_secs(1);
    for index in 0..LOCAL_SESSION_CACHE_LIMIT {
        let token = format!("expired-{index}");
        sessions.insert(
            token.clone(),
            SessionCache {
                session_id: token.clone(),
                user_id: Uuid::nil(),
                user_name: None,
                device_id: "device".into(),
                is_admin: false,
                is_api_key: false,
                client_name: None,
                device_name: None,
            },
        );
        expiry.insert(token, expired_at);
    }
    prune_local_session_cache(&sessions, &expiry);
    sessions.insert(
        "fresh".into(),
        SessionCache {
            session_id: "fresh".into(),
            user_id: Uuid::nil(),
            user_name: None,
            device_id: "device".into(),
            is_admin: false,
            is_api_key: false,
            client_name: None,
            device_name: None,
        },
    );

    assert_eq!(sessions.len(), 1);
    assert!(sessions.contains_key("fresh"));
}

#[tokio::test]
async fn task_cancellation_guard_signals_and_cleans_up_channel() {
    let state = test_state();
    let (mut rx, guard) = state.jobs.register_task_cancellation("markers");
    assert!(!*rx.borrow());
    assert!(state.jobs.cancel_running_task("markers"));
    assert!(rx.wait_for(|cancelled| *cancelled).await.is_ok());
    drop(guard);
    assert!(!state.jobs.cancel_running_task("markers"));

    let (reason, supervisor) = state.jobs.register_job_cancellation("task:markers");
    let (mut rx, worker) = state.jobs.register_task_cancellation("markers");
    assert_eq!(
        state
            .jobs
            .cancel_all_jobs(super::CancelReason::ServerShutdown),
        1
    );
    assert!(rx.wait_for(|cancelled| *cancelled).await.is_ok());
    drop(worker);
    assert_eq!(*reason.borrow(), Some(super::CancelReason::ServerShutdown));
    assert!(state.jobs.cancel_running_task("markers"));
    drop(supervisor);
    assert!(!state.jobs.cancel_running_task("markers"));
}

#[test]
fn recently_deleted_path_is_library_scoped_and_expires_after_ttl() {
    let map = dashmap::DashMap::new();
    let now = std::time::Instant::now();
    let ttl = std::time::Duration::from_secs(60);
    let lib_a = 10_i64;
    let lib_b = 11_i64;

    super::record_recently_deleted_path_at(
        &map,
        lib_a,
        std::path::Path::new("/media/115//Movies/Foo.mkv"),
        now,
        ttl,
    );

    assert!(super::check_recently_deleted_path_at(
        &map,
        lib_a,
        std::path::Path::new("/media/115/Movies/Foo.mkv"),
        now + std::time::Duration::from_secs(5),
        ttl,
    ));
    // Another library sharing the same path MUST NOT be suppressed!
    assert!(!super::check_recently_deleted_path_at(
        &map,
        lib_b,
        std::path::Path::new("/media/115/Movies/Foo.mkv"),
        now + std::time::Duration::from_secs(5),
        ttl,
    ));
    assert!(!super::check_recently_deleted_path_at(
        &map,
        lib_a,
        std::path::Path::new("/media/115/Movies/Other.mkv"),
        now + std::time::Duration::from_secs(5),
        ttl,
    ));
    // Expired past TTL -> no longer suppressed
    assert!(!super::check_recently_deleted_path_at(
        &map,
        lib_a,
        std::path::Path::new("/media/115/Movies/Foo.mkv"),
        now + std::time::Duration::from_secs(61),
        ttl,
    ));
}

fn test_state() -> super::AppState {
    let pool =
        emby_db::PgPool::connect_lazy("postgres://postgres:postgres@127.0.0.1:1/unused").unwrap();
    let config = emby_core::config::AppConfig {
        database_url: "postgres://postgres:postgres@127.0.0.1:1/unused".into(),
        database_max_connections: 2,
        redis_url: None,
        redis_key_prefix: "test".into(),
        server_host: "127.0.0.1".into(),
        server_port: 8096,
        ffmpeg_path: std::path::PathBuf::from("ffmpeg"),
        ffprobe_path: std::path::PathBuf::from("ffprobe"),
        transcode_dir: std::env::temp_dir(),
        cache_dir: std::env::temp_dir(),
        config_dir: std::env::temp_dir(),
        data_dir: std::env::temp_dir(),
        server_id: "test-server".into(),
        web_dir: None,
    };
    let (fs_tx, _fs_rx) = tokio::sync::mpsc::channel(4);
    super::AppState::new(pool, config, fs_tx, None).0
}

#[tokio::test]
async fn visible_library_ids_reject_fills_started_before_invalidation() {
    let state = test_state();
    let reader = state.clone();
    let user_id = Uuid::nil();
    let epoch = reader.authorization.visible_library_ids_epoch();
    state.invalidate_all_visible_library_ids().await;
    reader
        .authorization
        .cache_visible_library_ids_if_current(user_id, vec![10], epoch)
        .await;
    assert_eq!(
        state
            .authorization
            .cached_visible_library_ids(user_id)
            .await,
        None
    );

    let current = reader.authorization.visible_library_ids_epoch();
    reader
        .authorization
        .cache_visible_library_ids_if_current(user_id, vec![20], current)
        .await;
    assert_eq!(
        state
            .authorization
            .cached_visible_library_ids(user_id)
            .await,
        Some(vec![20])
    );

    let before_user_policy_invalidation = reader.authorization.visible_library_ids_epoch();
    state.invalidate_user_authorization_cache(user_id).await;
    assert!(
        reader.authorization.visible_library_ids_epoch() > before_user_policy_invalidation,
        "per-user policy invalidation must advance visible_library_ids_epoch for active HLS checks"
    );
    reader
        .authorization
        .cache_visible_library_ids_if_current(user_id, vec![30], before_user_policy_invalidation)
        .await;
    assert_eq!(
        state
            .authorization
            .cached_visible_library_ids(user_id)
            .await,
        None
    );

    let before_global_invalidation = reader.authorization.global_cache_epoch();
    state.invalidate_all_caches().await.unwrap();
    assert!(reader.authorization.global_cache_epoch() > before_global_invalidation);
    reader
        .authorization
        .cache_visible_library_ids_if_current(user_id, vec![20], current)
        .await;
    assert_eq!(
        state
            .authorization
            .cached_visible_library_ids(user_id)
            .await,
        None
    );
}

#[test]
fn playback_track_preferences_defaults_and_sanitization() {
    let defaults = super::PlaybackTrackPreferences::default();
    assert_eq!(defaults.audio_language_order, vec!["original"]);
    assert_eq!(
        defaults.subtitle_language_order,
        vec![
            "zh-hans-bilingual",
            "zh-hans",
            "zh-hant-bilingual",
            "zh-hant",
            "zho"
        ]
    );
    assert_eq!(defaults.subtitle_mode, "Smart");
    assert!(defaults.prefer_external_subtitles);
    assert!(defaults.prefer_ass_subtitles);
    assert!(defaults.prefer_text_subtitles);

    let serialized = serde_json::to_value(&defaults).unwrap();
    assert_eq!(serialized["SubtitleMode"], "Smart");
    assert_eq!(
        serialized["AudioLanguageOrder"],
        serde_json::json!(["original"])
    );

    let dirty = super::PlaybackTrackPreferences {
        audio_language_order: vec![
            "  ZH-Mandarin ".into(),
            "zh-mandarin".into(),
            "bad-token!".into(),
            "EN".into(),
            "jpn".into(),
            "a".into(),
            "abcd".into(),
            "Original".into(),
        ],
        subtitle_language_order: (0_u8..25)
            .map(|i| {
                let c1 = (b'a' + (i / 26)) as char;
                let c2 = (b'a' + (i % 26)) as char;
                format!("{c1}{c2}")
            })
            .collect(),
        subtitle_mode: "onlyforced".into(),
        prefer_external_subtitles: false,
        prefer_ass_subtitles: true,
        prefer_text_subtitles: false,
    }
    .sanitized();

    assert_eq!(
        dirty.audio_language_order,
        vec!["zh-mandarin", "en", "jpn", "original"]
    );
    assert_eq!(dirty.subtitle_language_order.len(), 16);
    assert_eq!(dirty.subtitle_language_order[0], "aa");
    assert_eq!(dirty.subtitle_language_order[15], "ap");
    assert_eq!(dirty.subtitle_mode, "OnlyForced");

    assert_eq!(
        super::PlaybackTrackPreferences::parse_persisted(None).unwrap(),
        defaults
    );
    let raw = serde_json::to_string(&dirty).unwrap();
    assert_eq!(
        super::PlaybackTrackPreferences::parse_persisted(Some(&raw)).unwrap(),
        dirty
    );

    let from_val = super::PlaybackTrackPreferences::updated(
        None,
        &serde_json::json!({
            "SubtitleMode": "hearingimpaired",
            "AudioLanguageOrder": ["ZH_CANTONESE", "invalid_123", "zh-cantonese", "yue"],
            "PreferAssSubtitles": false
        }),
    )
    .unwrap();
    assert_eq!(from_val.subtitle_mode, "HearingImpaired");
    assert_eq!(from_val.audio_language_order, vec!["zh-cantonese", "yue"]);
    assert!(!from_val.prefer_ass_subtitles);
    assert!(from_val.prefer_external_subtitles);
    assert!(
        super::PlaybackTrackPreferences::updated(
            None,
            &serde_json::json!({
                "AudioLanguageOrder": false
            })
        )
        .is_err()
    );
}

#[test]
fn track_preference_patch_requires_a_valid_base_but_replacement_can_repair_it() {
    use super::PlaybackTrackPreferences;
    use crate::AppError;
    use serde_json::json;

    let patch = json!({"SubtitleMode": "only_forced"});
    let stored = PlaybackTrackPreferences {
        audio_language_order: vec!["jpn".into()],
        prefer_ass_subtitles: false,
        ..Default::default()
    };
    let raw = serde_json::to_string(&stored).unwrap();
    let updated = PlaybackTrackPreferences::updated(Some(&raw), &patch).unwrap();
    assert_eq!(updated.subtitle_mode, "OnlyForced");
    assert_eq!(updated.audio_language_order, stored.audio_language_order);
    assert!(!updated.prefer_ass_subtitles);

    let broken = Some("{}");
    assert!(matches!(
        PlaybackTrackPreferences::updated(broken, &patch),
        Err(AppError::Domain(_))
    ));
    assert!(matches!(
        PlaybackTrackPreferences::updated(broken, &json!({"PreferAssSubtitles": "yes"})),
        Err(AppError::ValidationError(_))
    ));
    let full = serde_json::to_value(&stored).unwrap();
    assert_eq!(
        PlaybackTrackPreferences::updated(broken, &full).unwrap(),
        stored
    );
}

#[tokio::test]
async fn api_key_multi_device_sessions_and_auth_epochs_reject_stale_fills() {
    let state = test_state();
    let user_a = Uuid::new_v4();
    let user_b = Uuid::new_v4();

    let mk_session = |sid: &str, uid: Uuid, dev: &str| super::CachedSession {
        session_id: sid.into(),
        user_id: uid,
        user_name: Some("Alice".into()),
        device_id: dev.into(),
        is_admin: true,
        is_api_key: true,
        client_name: Some("Infuse".into()),
        device_name: Some(dev.into()),
    };

    let init_epoch = state.session_cache.auth_cache_epoch();
    state
        .session_cache
        .cache_api_key_session_if_current(
            "shared-api-key",
            "apple-tv",
            mk_session("s1", user_a, "apple-tv"),
            init_epoch,
        )
        .await;
    state
        .session_cache
        .cache_api_key_session_if_current(
            "shared-api-key",
            "iphone",
            mk_session("s2", user_a, "iphone"),
            init_epoch,
        )
        .await;
    state
        .session_cache
        .cache_api_key_session_if_current(
            "other-api-key",
            "ipad",
            mk_session("s3", user_b, "ipad"),
            init_epoch,
        )
        .await;

    assert_eq!(
        state
            .session_cache
            .cached_api_key_session("shared-api-key", "apple-tv")
            .await
            .unwrap()
            .session_id,
        "s1"
    );
    assert_eq!(
        state
            .session_cache
            .cached_api_key_session("shared-api-key", "iphone")
            .await
            .unwrap()
            .session_id,
        "s2"
    );

    // Device eviction bumps auth_cache_epoch, removes only that device's API-key slot,
    // and rejects stale fills started before the eviction.
    let before_device_evict = state.session_cache.auth_cache_epoch();
    state
        .session_cache
        .remove_cached_device_sessions("apple-tv")
        .await;
    assert!(state.session_cache.auth_cache_epoch() > before_device_evict);
    state
        .session_cache
        .cache_api_key_session_if_current(
            "shared-api-key",
            "apple-tv",
            mk_session("s1-stale", user_a, "apple-tv"),
            before_device_evict,
        )
        .await;
    assert!(
        state
            .session_cache
            .cached_api_key_session("shared-api-key", "apple-tv")
            .await
            .is_none()
    );
    assert!(
        state
            .session_cache
            .cached_api_key_session("shared-api-key", "iphone")
            .await
            .is_some()
    );

    // Token eviction bumps auth_cache_epoch, removes remaining devices sharing that API key
    // without touching other keys, and rejects stale session fills.
    let before_token_evict = state.session_cache.auth_cache_epoch();
    state
        .session_cache
        .remove_cached_session("shared-api-key")
        .await;
    assert!(state.session_cache.auth_cache_epoch() > before_token_evict);
    state
        .session_cache
        .cache_session_if_current(
            "shared-api-key",
            mk_session("s2-stale", user_a, "iphone"),
            before_token_evict,
        )
        .await;
    assert!(
        state
            .session_cache
            .cached_session("shared-api-key")
            .await
            .is_none()
    );
    assert!(
        state
            .session_cache
            .cached_api_key_session("shared-api-key", "iphone")
            .await
            .is_none()
    );
    assert!(
        state
            .session_cache
            .cached_api_key_session("other-api-key", "ipad")
            .await
            .is_some()
    );

    // Session-ID eviction and user session eviction also bump auth_cache_epoch.
    let before_id_evict = state.session_cache.auth_cache_epoch();
    state
        .session_cache
        .evict_cached_sessions_by_ids(&["s3".into()])
        .await;
    assert!(state.session_cache.auth_cache_epoch() > before_id_evict);
    assert!(
        state
            .session_cache
            .cached_api_key_session("other-api-key", "ipad")
            .await
            .is_none()
    );

    let before_user_evict = state.session_cache.auth_cache_epoch();
    state
        .session_cache
        .remove_cached_user_sessions(user_a)
        .await;
    assert!(state.session_cache.auth_cache_epoch() > before_user_evict);

    // User authorization invalidation bumps auth_cache_epoch and rejects stale policy fills.
    let old_auth_epoch = state.session_cache.auth_cache_epoch();
    state.invalidate_user_authorization_cache(user_b).await;
    assert!(state.session_cache.auth_cache_epoch() > old_auth_epoch);
    state
        .authorization
        .cache_user_policy_if_current(
            user_b,
            serde_json::json!({"IsAdministrator": true}),
            old_auth_epoch,
        )
        .await;
    assert!(
        state
            .authorization
            .cached_user_policy(user_b)
            .await
            .is_none()
    );

    let cur_auth_epoch = state.session_cache.auth_cache_epoch();
    state
        .authorization
        .cache_user_policy_if_current(
            user_b,
            serde_json::json!({"IsAdministrator": false}),
            cur_auth_epoch,
        )
        .await;
    assert_eq!(
        state.authorization.cached_user_policy(user_b).await,
        Some(serde_json::json!({"IsAdministrator": false}))
    );

    // User-scoped local item-detail response fill rejects stale user_epoch
    // even when global media_read_cache_epoch has NOT changed.
    let ttl = std::time::Duration::from_secs(60);
    let stale_user_epoch = state.media_cache.user_media_read_cache_epoch(user_a);
    let user_key = format!("item-detail:local:user:{user_a}:88");
    state
        .media_cache
        .invalidate_user_media_read_cache(user_a)
        .await;
    assert_eq!(
        state.media_cache.media_read_cache_epoch(),
        stale_user_epoch.0
    );
    state
        .media_cache
        .cache_item_detail_response_locally_for_user_if_current(
            user_key.clone(),
            bytes::Bytes::from_static(b"{\"stale\":true}"),
            ttl,
            stale_user_epoch,
        );
    assert!(
        state
            .media_cache
            .cached_item_detail_response_locally(&user_key)
            .is_none(),
        "stale user_epoch fill must be rejected even when global media_read_cache_epoch is unchanged"
    );
    let fresh_user_epoch = state.media_cache.user_media_read_cache_epoch(user_a);
    state
        .media_cache
        .cache_item_detail_response_locally_for_user_if_current(
            user_key.clone(),
            bytes::Bytes::from_static(b"{\"fresh\":true}"),
            ttl,
            fresh_user_epoch,
        );
    assert_eq!(
        state
            .media_cache
            .cached_item_detail_response_locally(&user_key)
            .as_deref(),
        Some(&b"{\"fresh\":true}"[..])
    );
}
