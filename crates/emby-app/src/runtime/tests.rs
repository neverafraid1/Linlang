use super::{LOCAL_SESSION_CACHE_LIMIT, SessionCache, TimedSession, prune_local_session_cache};
use uuid::Uuid;

#[test]
fn local_session_cache_prunes_expired_entries_at_its_limit() {
    let sessions = dashmap::DashMap::new();
    let now = std::time::Instant::now();
    for index in 0..LOCAL_SESSION_CACHE_LIMIT {
        sessions.insert(
            index,
            TimedSession {
                session: SessionCache {
                    session_id: index.to_string(),
                    user_id: Uuid::nil(),
                    user_name: None,
                    device_id: "device".into(),
                    is_admin: false,
                    is_api_key: false,
                    client_name: None,
                    device_name: None,
                },
                expires_at: if index == 0 {
                    now + std::time::Duration::from_secs(600)
                } else {
                    now
                },
            },
        );
    }
    prune_local_session_cache(&sessions);
    assert_eq!(sessions.len(), 1);
    assert!(sessions.contains_key(&0));
}

pub(super) fn socket_auth(
    user_id: Uuid,
    session: &str,
    device: &str,
) -> crate::authentication::AuthenticatedUser {
    crate::authentication::AuthenticatedUser {
        user_id,
        user_name: None,
        device_id: device.into(),
        token: format!("token-{session}"),
        is_admin: false,
        is_api_key: false,
        client_name: None,
        session_id: session.into(),
    }
}

#[tokio::test]
async fn device_revocation_follows_both_socket_and_session_after_token_expiry() {
    use tokio::sync::broadcast::error::TryRecvError;
    let cache = test_state().session_cache;
    let user = Uuid::new_v4();
    let a = socket_auth(user, "a", "phone");
    let b = socket_auth(user, "b", "tv");
    let mut primary = cache.register_ws_connection("a".into(), &a, "tv").1;
    let mut alias = cache
        .register_ws_connection("b:phone".into(), &b, "phone")
        .1;
    let mut unrelated = cache.register_ws_connection("b".into(), &b, "tv").1;
    cache.remove_cached_device_sessions("phone");
    assert_eq!(primary.try_recv(), Err(TryRecvError::Closed));
    assert_eq!(alias.try_recv(), Err(TryRecvError::Closed));
    assert_eq!(unrelated.try_recv(), Err(TryRecvError::Empty));
    cache.remove_cached_user_sessions(user);
    assert_eq!(unrelated.try_recv(), Err(TryRecvError::Closed));
}

#[tokio::test]
async fn session_expiry_closes_every_owned_socket_without_matching_similar_ids() {
    use tokio::sync::broadcast::error::TryRecvError;

    let cache = test_state().session_cache;
    let user = Uuid::new_v4();
    let register = |id, key: &str| {
        cache
            .register_ws_connection(key.into(), &socket_auth(user, id, "device"), "device")
            .1
    };
    let mut expired = [
        register("s1", "s1"),
        register("s1", "s1:tv:room"),
        register("s1", "log-stream:s1:a"),
        register("s2", "log-stream:s2:b"),
    ];
    let mut live = ["s10", "s10:s1", "log-stream:s10:c"].map(|key| register("s10", key));
    cache
        .evict_cached_sessions_by_ids(&["s1".into(), "s2".into()])
        .await;
    for rx in &mut expired {
        assert_eq!(rx.try_recv(), Err(TryRecvError::Closed));
    }
    let mut other = register("s11", "log-stream:s11:d");
    cache.evict_user_sessions_except(user, Some("s10")).await;
    assert_eq!(other.try_recv(), Err(TryRecvError::Closed));
    for rx in &mut live {
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    }
}

#[tokio::test]
async fn device_revocation_rejects_stale_flags_and_evicts_api_key_aliases() {
    let cache = test_state().session_cache;
    let before = cache.auth_cache_epoch();
    cache.cache_device_disabled("tv".to_owned(), false).await;
    cache
        .cache_api_key_session(
            "key".to_owned(),
            "tv".to_owned(),
            SessionCache {
                session_id: "s".into(),
                user_id: Uuid::new_v4(),
                user_name: None,
                device_id: "tv-canonical".into(),
                is_admin: false,
                is_api_key: true,
                client_name: None,
                device_name: None,
            },
        )
        .await;
    assert!(cache.cached_api_key_session("key", "tv").await.is_some());
    cache.remove_cached_device_sessions("tv");
    cache.remove_cached_device_disabled("tv").await;
    cache.cache_device_disabled("tv".to_owned(), true).await;
    cache
        .cache_device_disabled_if_current("tv".to_owned(), false, before)
        .await;
    assert_eq!(cache.cached_device_disabled("tv").await, Some(true));
    assert!(cache.cached_api_key_session("key", "tv").await.is_none());
}

#[tokio::test]
async fn shutdown_rejects_background_work_and_releases_its_admission_flags() {
    let state = test_state();
    state
        .jobs
        .cancel_all_jobs(super::CancelReason::ServerShutdown);
    let enhancements = state.enhancements();
    for _ in 0..2 {
        assert!(matches!(
            crate::enhancements::trigger_search_index_rebuild(&enhancements),
            Err(crate::AppError::ServiceUnavailable(_))
        ));
        let backup = state.backups(Default::default(), None);
        assert!(matches!(
            crate::backup::spawn_backup_job(backup.clone()),
            Err(crate::AppError::ServiceUnavailable(_))
        ));
        assert!(!backup.status_snapshot().running);
    }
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

pub(crate) fn test_state() -> super::ServiceFactory {
    let pool =
        emby_db::PgPool::connect_lazy("postgres://postgres:postgres@127.0.0.1:1/unused").unwrap();
    let config = emby_core::config::AppConfig {
        database_url: "postgres://postgres:postgres@127.0.0.1:1/unused".into(),
        database_max_connections: 2,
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
    let state = super::ServiceFactory::new(pool, config, fs_tx).0;
    state
        .runtime_config
        .try_write()
        .unwrap()
        .load_network_services(&Default::default())
        .unwrap();
    state
}

#[tokio::test]
async fn visible_library_ids_reject_fills_started_before_invalidation() {
    use emby_catalog::UserAccessSnapshot;
    use std::sync::Arc;
    let state = test_state();
    let reader = state.clone();
    let user_id = Uuid::nil();
    let epochs = reader.authorization.snapshot_epochs();
    state
        .library_admin()
        .invalidate_all_visible_library_ids()
        .await;
    reader
        .authorization
        .cache_access_snapshot_if_current(
            user_id,
            Arc::new(UserAccessSnapshot {
                policy: None,
                visible_library_ids: Arc::from([10_i64]),
            }),
            epochs,
        )
        .await;
    assert_eq!(
        state
            .authorization
            .cached_visible_library_ids(user_id)
            .await,
        None
    );

    let current = reader.authorization.snapshot_epochs();
    reader
        .authorization
        .cache_access_snapshot_if_current(
            user_id,
            Arc::new(UserAccessSnapshot {
                policy: None,
                visible_library_ids: Arc::from([20_i64]),
            }),
            current,
        )
        .await;
    assert_eq!(
        state
            .authorization
            .cached_visible_library_ids(user_id)
            .await,
        Some(vec![20])
    );

    let before_user_policy_invalidation = reader.authorization.snapshot_epochs();
    state
        .accounts()
        .invalidate_user_authorization_cache(user_id)
        .await;
    assert!(
        reader.authorization.visible_library_ids_epoch() > before_user_policy_invalidation.1,
        "per-user policy invalidation must advance visible_library_ids_epoch for active HLS checks"
    );
    reader
        .authorization
        .cache_access_snapshot_if_current(
            user_id,
            Arc::new(UserAccessSnapshot {
                policy: None,
                visible_library_ids: Arc::from([30_i64]),
            }),
            before_user_policy_invalidation,
        )
        .await;
    assert_eq!(
        state
            .authorization
            .cached_visible_library_ids(user_id)
            .await,
        None
    );

    let before_global_invalidation = reader.authorization.global_cache_epoch();
    state.runtime_config.write().await.enable_remote_access = Some(Ok(true));
    state.caches().invalidate_all_caches().await;
    assert!(
        reader
            .runtime_config
            .read()
            .await
            .enable_remote_access
            .is_none()
    );
    assert!(reader.authorization.global_cache_epoch() > before_global_invalidation);
    reader
        .authorization
        .cache_access_snapshot_if_current(
            user_id,
            Arc::new(UserAccessSnapshot {
                policy: None,
                visible_library_ids: Arc::from([20_i64]),
            }),
            current,
        )
        .await;
    assert_eq!(
        state
            .authorization
            .cached_visible_library_ids(user_id)
            .await,
        None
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
        .remove_cached_device_sessions("apple-tv");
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
    state.session_cache.remove_cached_user_sessions(user_a);
    assert!(state.session_cache.auth_cache_epoch() > before_user_evict);

    // User authorization invalidation bumps auth_cache_epoch and rejects stale policy fills.
    let old_auth_epoch = state.session_cache.auth_cache_epoch();
    state
        .accounts()
        .invalidate_user_authorization_cache(user_b)
        .await;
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
            .cached_parsed_policy(user_b)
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
    assert!(
        state
            .authorization
            .cached_parsed_policy(user_b)
            .await
            .is_some_and(|policy| !policy.is_administrator)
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
        .cache_item_detail_response_locally_for_user_if_current_scoped(
            user_key.clone(),
            bytes::Bytes::from_static(b"{\"stale\":true}"),
            None,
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
        .cache_item_detail_response_locally_for_user_if_current_scoped(
            user_key.clone(),
            bytes::Bytes::from_static(b"{\"fresh\":true}"),
            None,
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

#[tokio::test]
async fn maintenance_closes_all_producers_and_waits_for_each_owner()
-> Result<(), Box<dyn std::error::Error>> {
    let jobs = super::JobRuntime::default();
    let render = jobs
        .try_acquire_maintenance_lease()
        .ok_or("render admission")?;
    let job = jobs.try_track_job().ok_or("job admission")?;
    let exchange = jobs
        .try_begin_critical_exchange()
        .ok_or("exchange admission")?;
    let drain = jobs.maintenance.quiesce();
    tokio::pin!(drain);
    assert!(futures_util::poll!(&mut drain).is_pending());
    assert!(jobs.try_begin_critical_exchange().is_none());
    assert!(jobs.try_track_job().is_none());
    assert!(jobs.try_acquire_maintenance_lease().is_none());
    drop(exchange);
    assert!(futures_util::poll!(&mut drain).is_pending());
    assert!(!jobs.wait_for_active_jobs(std::time::Duration::ZERO).await);
    drop(job);
    assert!(futures_util::poll!(&mut drain).is_pending());
    drop(render);
    drain.await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn shutdown_keeps_critical_exchanges_past_diagnostic_deadlines()
-> Result<(), Box<dyn std::error::Error>> {
    let jobs = super::JobRuntime::default();
    let exchange = jobs
        .try_begin_critical_exchange()
        .ok_or("exchange admission")?;
    let worker = jobs.maintenance.start_worker(|mut stop| {
        tokio::spawn(async move {
            emby_core::concurrency::wait_for_shutdown(&mut stop).await;
        })
    })?;
    jobs.close_critical_exchanges();
    assert!(jobs.try_begin_critical_exchange().is_none());
    jobs.cancel_all_jobs(super::CancelReason::ServerShutdown);
    worker.await?;
    assert!(jobs.try_track_job().is_none());
    let drain = jobs.drain_critical_exchanges();
    tokio::pin!(drain);
    assert!(futures_util::poll!(&mut drain).is_pending());
    tokio::time::advance(std::time::Duration::from_secs(61)).await;
    assert!(futures_util::poll!(&mut drain).is_pending());
    drop(exchange);
    drain.await;
    Ok(())
}

#[tokio::test]
async fn buffered_commands_do_not_authorize_a_replaced_registration()
-> Result<(), Box<dyn std::error::Error>> {
    let cache = test_state().session_cache;
    let user = Uuid::new_v4();
    let auth = socket_auth(user, "s", "device");
    let Ok(mut permit) = cache.try_admit_ws_connection(user, super::WsConnectionKind::Session)
    else {
        panic!("session admission rejected")
    };
    let mut old = permit
        .register("s".into(), &auth, "device")
        .ok_or("registration rejected")?;
    cache
        .ws_connections
        .get("s")
        .ok_or("session missing")?
        .tx
        .send("pending".into())?;
    assert!(permit.is_registered());
    let (_, mut new) = cache.register_ws_connection("s".into(), &auth, "device");
    assert_eq!(old.try_recv()?, "pending");
    assert!(!permit.is_registered());
    drop(permit);
    cache
        .ws_connections
        .get("s")
        .ok_or("replacement missing")?
        .tx
        .send("new".into())?;
    assert_eq!(new.try_recv()?, "new");
    Ok(())
}
