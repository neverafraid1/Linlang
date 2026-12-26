use chrono::{Duration, Utc};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn seaorm_entities_cover_all_42_public_tables() {
    let _app = crate::common::TestApp::spawn().await;
    let pool = crate::common::test_pool().await;
    let live_tables: Vec<String> = sqlx::query_scalar(
        "SELECT table_name::text
           FROM information_schema.tables
          WHERE table_schema = 'public'
            AND table_type = 'BASE TABLE'
            AND table_name <> '_sqlx_migrations'
          ORDER BY table_name ASC",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(live_tables.len(), 42);
    assert_eq!(live_tables, emby_db::covered_seaorm_table_names());
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn leaf_repositories_roundtrip_upserts_returning_and_filters() {
    use emby_db::repo::{
        VisibilityPolicy, api_keys, episode_catalog, items, libraries, notifications, posterizarr,
        settings, track_selections, users,
    };

    let _app = crate::common::TestApp::spawn().await;
    let pool = crate::common::test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    // 1. settings (set, set_in_tx + rollback/commit, apply_batch, get, get_all)
    let k1 = format!("seaorm_k1_{suffix}");
    let k2 = format!("seaorm_k2_{suffix}");
    settings::set(&pool, &k1, "v1").await.unwrap();
    let tx = emby_db::begin_tx(&pool).await.unwrap();
    settings::set_in_tx(&tx, &k2, "v2_tx").await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        settings::get(&pool, &k1).await.unwrap().as_deref(),
        Some("v1")
    );
    assert_eq!(
        settings::get(&pool, &k2).await.unwrap().as_deref(),
        Some("v2_tx")
    );
    settings::apply_batch(&pool, &[(&k1, Some("v1_updated")), (&k2, None)])
        .await
        .unwrap();
    let all = settings::get_all(&pool).await.unwrap();
    assert_eq!(all.get(&k1).map(String::as_str), Some("v1_updated"));
    assert!(!all.contains_key(&k2));
    settings::apply_batch(&pool, &[(&k1, None)]).await.unwrap();

    // 2. api_keys (insert, count_all, list_page, get_by_key, touch_last_used, delete_by_id, delete_by_key)
    let key_a = format!("key_a_{suffix}");
    let key_b = format!("key_b_{suffix}");
    let before_count = api_keys::count_all(&pool).await.unwrap();
    api_keys::insert(
        &pool,
        &key_a,
        "AppA",
        "1.0",
        "devA",
        101,
        "TV A",
        "127.0.0.1",
    )
    .await
    .unwrap();
    api_keys::insert(
        &pool,
        &key_b,
        "AppB",
        "2.0",
        "devB",
        102,
        "TV B",
        "127.0.0.2",
    )
    .await
    .unwrap();
    assert_eq!(api_keys::count_all(&pool).await.unwrap(), before_count + 2);
    api_keys::touch_last_used(&pool, &key_a).await.unwrap();
    let fetched_a = api_keys::get_by_key(&pool, &key_a).await.unwrap().unwrap();
    assert!(fetched_a.last_used_at.is_some());
    let page = api_keys::list_page(&pool, 0, 1000).await.unwrap();
    assert!(page.iter().any(|r| r.key == key_a));
    let removed_keys = api_keys::delete_by_id(&pool, fetched_a.id).await.unwrap();
    assert_eq!(removed_keys, vec![key_a.clone()]);
    assert_eq!(api_keys::delete_by_key(&pool, &key_b).await.unwrap(), 1);

    // 3. user_track_selections & user_notifications
    let uid = users::insert(
        &pool,
        &format!("leaf_u_{suffix}"),
        "hash",
        &json!({"IsAdministrator": false}),
        &json!({}),
    )
    .await
    .unwrap();

    track_selections::upsert_for_item_and_series(
        &pool,
        uid,
        5001,
        Some(9001),
        "subtitle",
        &json!({"lang": "chi"}),
    )
    .await
    .unwrap();
    track_selections::upsert_for_item_and_series(
        &pool,
        uid,
        5001,
        None,
        "subtitle",
        &json!({"lang": "eng"}),
    )
    .await
    .unwrap();
    let tracks = track_selections::get_for_playback(&pool, uid, 5001, Some(9001))
        .await
        .unwrap();
    assert_eq!(tracks.len(), 2);
    let item_track = tracks.iter().find(|t| t.scope_type == "item").unwrap();
    assert_eq!(item_track.selection, json!({"lang": "eng"}));
    assert_eq!(
        track_selections::delete_for_user(&pool, uid, Some("subtitle"))
            .await
            .unwrap(),
        2
    );

    let notif_id = Uuid::new_v4();
    let saved = notifications::upsert(
        &pool,
        &notifications::UpsertUserNotification {
            id: notif_id,
            notifier_key: "webhooks".into(),
            friendly_name: "Hook 1".into(),
            enabled: true,
            user_id: Some(uid),
            user_ids: vec![uid],
            device_ids: vec!["dev1".into()],
            library_ids: vec![11, 22],
            event_ids: vec!["library.new".into()],
            is_self_notification: false,
            group_items: true,
            options: json!({"url": "https://example.invalid/hook"}),
            custom_headers: json!({"X-Test": "1"}),
        },
    )
    .await
    .unwrap();
    assert_eq!(saved.library_ids, vec![11, 22]);
    assert!(
        notifications::list_enabled_webhooks(&pool)
            .await
            .unwrap()
            .iter()
            .any(|n| n.id == notif_id)
    );
    assert_eq!(
        notifications::list_by_user(&pool, uid).await.unwrap().len(),
        1
    );
    assert!(notifications::delete(&pool, notif_id).await.unwrap());
    assert!(!notifications::delete(&pool, notif_id).await.unwrap());

    // 4. episode_catalog & posterizarr
    let lib_id = libraries::insert(
        &pool,
        &format!("LeafLib_{suffix}"),
        "tvshows",
        &json!([format!("/tmp/leaflib_{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();
    let mut series_ins =
        crate::common::empty_media_insert(format!("LeafSeries_{suffix}"), "Series", lib_id);
    series_ins.is_folder = true;
    series_ins.path = Some(format!("/tmp/leaflib_{suffix}/ShowA"));
    series_ins.provider_ids = json!({"Tmdb": format!("9911_{suffix}")});
    let series_vid = items::insert(&pool, &series_ins).await.unwrap();

    let found_assets = posterizarr::find_assets(
        &pool,
        &posterizarr::AssetLookup {
            library_id: lib_id,
            item_type: "Series",
            tmdb: Some(&format!("9911_{suffix}")),
            tvdb: None,
            tagged: true,
            folder: "ShowA",
            title: &format!("LeafSeries_{suffix}"),
            season: None,
            episode: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(found_assets.len(), 1);
    assert_eq!(found_assets[0].0, series_vid);

    let past = Utc::now() - Duration::days(2);
    let future = Utc::now() + Duration::days(5);
    episode_catalog::replace_series_catalog(
        &pool,
        series_vid,
        "tmdb",
        &[
            episode_catalog::RemoteEpisodeCatalogEntry {
                season_number: 1,
                episode_number: 1,
                name: Some("Ep 1".into()),
                overview: Some("Past missing".into()),
                premiere_date: Some(past),
                production_year: Some(2026),
            },
            episode_catalog::RemoteEpisodeCatalogEntry {
                season_number: 1,
                episode_number: 2,
                name: Some("Ep 2".into()),
                overview: Some("Future upcoming".into()),
                premiere_date: Some(future),
                production_year: Some(2026),
            },
        ],
    )
    .await
    .unwrap();
    let cat_rows = episode_catalog::get_for_series_ids(&pool, &[series_vid])
        .await
        .unwrap();
    assert_eq!(cat_rows.len(), 2);
    let missing_page = episode_catalog::virtual_episode_page(
        &pool,
        &[lib_id],
        VisibilityPolicy::default(),
        Some(series_vid),
        episode_catalog::VirtualEpisodeKind::Missing,
        0,
        Some(10),
    )
    .await
    .unwrap();
    assert_eq!(missing_page.total_count, 1);
    assert_eq!(missing_page.items[0].episode.episode_number, 1);

    let _ = libraries::delete(&pool, lib_id).await;
    let _ = users::delete(&pool, uid).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn devices_upsert_session_device_preserves_identity_and_merges_options() {
    use emby_db::repo::{devices, sessions, users};

    let _app = crate::common::TestApp::spawn().await;
    let pool = crate::common::test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    let uid = users::insert(
        &pool,
        &format!("dev_u_{suffix}"),
        "hash",
        &json!({"IsAdministrator": false}),
        &json!({}),
    )
    .await
    .unwrap();

    let dev_id = format!("appletv_{suffix}");
    devices::upsert_session_device(
        &pool,
        &dev_id,
        Some("Apple TV"),
        Some("Infuse"),
        Some("8.1"),
        Some(uid),
        Some("DevUser"),
        &json!({"a": 1, "b": 2}),
        true,
        true,
    )
    .await
    .unwrap();

    // update_identity = false, update_options = true -> keep Apple TV / Infuse / 8.1, shallow-merge options
    devices::upsert_session_device(
        &pool,
        &dev_id,
        Some("Ignored Name"),
        Some("Ignored App"),
        Some("9.9"),
        None,
        None,
        &json!({"b": 99, "c": 3}),
        false,
        true,
    )
    .await
    .unwrap();

    let row = devices::find_by_identifier(&pool, &dev_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.name.as_deref(), Some("Apple TV"));
    assert_eq!(row.app_name.as_deref(), Some("Infuse"));
    assert_eq!(row.app_version.as_deref(), Some("8.1"));
    assert_eq!(row.last_user_id, Some(uid));
    assert_eq!(row.options, json!({"a": 1, "b": 99, "c": 3}));

    // Lookup by numeric internal_id string fallback
    let by_internal = devices::find_by_identifier(&pool, &row.internal_id.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(by_internal.id, dev_id);

    // update_identity = true, update_options = false -> update name, preserve merged options
    devices::upsert_session_device(
        &pool,
        &dev_id,
        Some("Apple TV Living Room"),
        None,
        None,
        None,
        None,
        &json!({"a": 0}),
        true,
        false,
    )
    .await
    .unwrap();

    let row2 = devices::find_by_identifier(&pool, &dev_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row2.name.as_deref(), Some("Apple TV Living Room"));
    assert_eq!(row2.app_name.as_deref(), Some("Infuse"));
    assert_eq!(row2.options, json!({"a": 1, "b": 99, "c": 3}));

    // Session + access token roundtrip, touch_batch, and delete_with_sessions
    let sess_id = format!("sess_{suffix}");
    let tok = format!("tok_{suffix}");
    sessions::upsert_with_access_token(
        &pool,
        &sess_id,
        Some(uid),
        &dev_id,
        Some("Apple TV"),
        Some("Infuse"),
        Some("8.1"),
        Some("8.1"),
        Some("127.0.0.1"),
        &json!({"PlayableMediaTypes": ["Video"]}),
        &tok,
    )
    .await
    .unwrap();
    assert_eq!(
        sessions::get_by_token(&pool, &tok)
            .await
            .unwrap()
            .unwrap()
            .id,
        sess_id
    );
    sessions::touch_batch(&pool, std::slice::from_ref(&sess_id))
        .await
        .unwrap();
    assert!(
        users::get_by_id(&pool, uid)
            .await
            .unwrap()
            .unwrap()
            .last_activity_at
            .is_some()
    );

    devices::delete_with_sessions(&pool, &dev_id).await.unwrap();
    assert!(
        devices::find_by_identifier(&pool, &dev_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        sessions::get_by_id(&pool, &sess_id)
            .await
            .unwrap()
            .is_none()
    );
    let _ = users::delete(&pool, uid).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn db_transaction_rolls_back_settings_and_tasks_when_library_patch_fails() {
    use emby_core::error::AppError;
    use emby_db::repo::{libraries, settings, tasks};

    let _app = crate::common::TestApp::spawn().await;
    let pool = crate::common::test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    tasks::ensure_builtin_tasks(&pool).await.unwrap();
    tasks::set_triggers(&pool, tasks::REFRESH_RECENT_EPISODES_TASK_ID, json!([]))
        .await
        .unwrap();

    let setting_key = format!("seaorm_tx_rollback_{suffix}");
    let vlib_id = libraries::insert(
        &pool,
        &format!("VirtualRollback_{suffix}"),
        "movies",
        &json!([]),
        &json!({ "LinlangVirtualLibrary": { "rule": {} } }),
    )
    .await
    .unwrap();

    let tx = emby_db::begin_tx(&pool).await.unwrap();
    settings::set_tx(&tx, &setting_key, "staged_value")
        .await
        .unwrap();
    tasks::sync_catch_up_default_trigger_tx(&tx, true)
        .await
        .unwrap();
    let patch_err = libraries::update_locked_with_tx(&tx, vlib_id, |row| {
        if row.is_virtual() {
            return Err(AppError::ValidationError("reject virtual".into()));
        }
        Ok(Some((None, Some(json!({})))))
    })
    .await;
    assert!(matches!(patch_err, Err(AppError::ValidationError(_))));
    tx.rollback().await.unwrap();

    assert_eq!(settings::get(&pool, &setting_key).await.unwrap(), None);
    let catchup = tasks::get_by_id(&pool, tasks::REFRESH_RECENT_EPISODES_TASK_ID)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(catchup.triggers, json!([]));

    let _ = libraries::delete(&pool, vlib_id).await;
}
