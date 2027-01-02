use chrono::{Duration, Utc};
use serde_json::json;
use uuid::Uuid;

async fn create_isolated_test_pool(tag: &str) -> (sqlx::PgPool, sqlx::PgPool, String) {
    let suffix = Uuid::new_v4().simple().to_string();
    let base_url = crate::common::test_database_url();
    let without_query = base_url.split('?').next().unwrap_or(&base_url);
    let slash = without_query.rfind('/').expect("valid postgres url");
    let prefix = &without_query[..slash];
    let admin_url = format!("{prefix}/postgres");
    let iso_db_name = format!("linlang_{tag}_{suffix}_test");
    let iso_url = format!("{prefix}/{iso_db_name}");

    let admin_pool = emby_db::pool::create_pool(&admin_url, 1).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE DATABASE {iso_db_name}"
    )))
    .execute(&admin_pool)
    .await
    .unwrap();
    let iso_pool = emby_db::pool::create_pool(&iso_url, 2).await.unwrap();
    emby_db::pool::run_migrations(&iso_pool).await.unwrap();
    (iso_pool, admin_pool, iso_db_name)
}

async fn drop_isolated_test_pool(
    iso_pool: sqlx::PgPool,
    admin_pool: sqlx::PgPool,
    iso_db_name: &str,
) {
    iso_pool.close().await;
    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS {iso_db_name} WITH (FORCE)"
    )))
    .execute(&admin_pool)
    .await;
    admin_pool.close().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn seaorm_entities_cover_all_public_tables() {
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
    assert_eq!(live_tables.len(), 49);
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
    settings::set_tx(&tx, &k2, "v2_tx").await.unwrap();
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

    // 2. api_keys (insert, count_all, list_page, get_by_key, touch_last_used, numeric revocation, delete_by_key)
    let key_a = format!("key_a_{suffix}");
    let key_b = format!("key_b_{suffix}");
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
    assert!(api_keys::count_all(&pool).await.unwrap() >= 2);
    assert!(api_keys::get_by_key(&pool, &key_a).await.unwrap().is_some());
    assert!(api_keys::get_by_key(&pool, &key_b).await.unwrap().is_some());
    let before = api_keys::get_by_key(&pool, &key_a).await.unwrap().unwrap();
    assert!(api_keys::touch_last_used(&pool, &before).await.unwrap());
    let fetched_a = api_keys::get_by_key(&pool, &key_a).await.unwrap().unwrap();
    assert!(fetched_a.last_used_at.is_some());
    let page = api_keys::list_page(&pool, 0, 1000).await.unwrap();
    assert!(page.iter().any(|r| r.key == key_a));
    let resolved = api_keys::token_for_revocation(&pool, &fetched_a.id.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resolved, key_a);
    assert_eq!(api_keys::delete_by_key(&pool, &resolved).await.unwrap(), 1);
    assert!(!api_keys::touch_last_used(&pool, &before).await.unwrap());
    assert_eq!(api_keys::delete_by_key(&pool, &key_b).await.unwrap(), 1);
    assert!(api_keys::get_by_key(&pool, &key_a).await.unwrap().is_none());
    assert!(api_keys::get_by_key(&pool, &key_b).await.unwrap().is_none());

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

    let track_library =
        crate::common::insert_test_library(&pool, &format!("tracks-{suffix}"), "tvshows").await;
    let (show, episodes) = crate::common::insert_test_series_and_episodes(
        &pool,
        track_library,
        "Track Show",
        crate::common::unique_tmdb_id(),
        5000,
        &[(1, 1, "Pilot")],
    )
    .await;
    let selection = |series_id, language: &str| track_selections::TrackSelectionWrite {
        user_id: uid,
        version_id: episodes[0],
        series_id,
        audio: None,
        subtitle: Some(json!({"lang":language})),
    };
    let row_versions = async || {
        sqlx::query_as::<_, (String, String)>(
            "SELECT f.xmin::text, s.xmin::text FROM user_track_selections f
             JOIN user_series_track_selections s USING (user_id, track_type)
             WHERE f.user_id = $1 AND f.version_id = $2 AND f.track_type = 'subtitle'",
        )
        .bind(uid)
        .bind(episodes[0])
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    selection(Some(show), "chi").save(&pool).await.unwrap();
    let original = row_versions().await;
    selection(Some(show), "chi").save(&pool).await.unwrap();
    assert_eq!(row_versions().await, original);
    selection(None, "eng").save(&pool).await.unwrap();
    let changed = row_versions().await;
    assert_ne!(changed.0, original.0);
    assert_eq!(changed.1, original.1);
    // The series catches up with this episode without rewriting the file row.
    selection(Some(show), "eng").save(&pool).await.unwrap();
    let synced = row_versions().await;
    assert_eq!(synced.0, changed.0);
    assert_ne!(synced.1, changed.1);
    let tracks = track_selections::get_for_playback(&pool, uid, &episodes[..1], Some(show))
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

    emby_db::repo::libraries::delete(&pool, track_library)
        .await
        .unwrap();
    let notif_id = Uuid::new_v4();
    let mut edit = notifications::SaveUserNotification {
        id: notif_id,
        expected_updated_at: None,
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
    };
    let saved = notifications::save(&pool, &edit).await.unwrap();
    assert_eq!(saved.library_ids, vec![11, 22]);
    assert!(saved.updated_at >= saved.created_at);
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
    // Stale read-modify-write must not restore a cleared secret or recreate a deleted subscription.
    edit.expected_updated_at = Some(saved.updated_at);
    let stale = edit.clone();
    edit.custom_headers = json!({});
    let cleared = notifications::save(&pool, &edit).await.unwrap();
    assert!(cleared.updated_at > saved.updated_at);
    assert!(matches!(
        notifications::save(&pool, &stale).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    assert_eq!(
        notifications::get_by_id(&pool, notif_id)
            .await
            .unwrap()
            .unwrap()
            .custom_headers,
        json!({})
    );
    assert!(notifications::delete(&pool, notif_id).await.unwrap());
    edit.expected_updated_at = Some(cleared.updated_at);
    assert!(matches!(
        notifications::save(&pool, &edit).await,
        Err(emby_db::DbError::Conflict(_))
    ));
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
    let (series_vid, series_eid) = items::insert_migrated_item(&pool, &series_ins)
        .await
        .unwrap();

    let mut ep_ins =
        crate::common::empty_media_insert(format!("LeafEp_{suffix}"), "Episode", lib_id);
    ep_ins.series_id = Some(series_vid);
    ep_ins.parent_id = Some(series_vid);
    ep_ins.parent_index_number = Some(1);
    ep_ins.index_number = Some(2);
    ep_ins.path = Some(format!("/tmp/leaflib_{suffix}/ShowA/S01E02.mkv"));
    let (ep_vid, _) = items::insert_migrated_item(&pool, &ep_ins).await.unwrap();

    let dispatch = posterizarr::dispatch_episodes(&pool, lib_id, vec![series_vid, ep_vid, ep_vid])
        .await
        .unwrap();
    assert_eq!(dispatch.len(), 1);
    assert_eq!(dispatch[0].series_entity_id, series_eid);
    assert_eq!(dispatch[0].version_id, ep_vid);
    assert_eq!((dispatch[0].season, dispatch[0].number), (1, 2));
    assert_eq!(dispatch[0].name, ep_ins.name);
    assert!(
        posterizarr::dispatch_episodes(&pool, -1, vec![ep_vid])
            .await
            .unwrap()
            .is_empty()
    );

    let second = libraries::insert(
        &pool,
        &format!("Second_{suffix}"),
        "tvshows",
        &json!([format!("/tmp/second_{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();
    series_ins.library_id = second;
    series_ins.path = Some(format!("/tmp/second_{suffix}/ShowA"));
    let (second_vid, second_eid) = items::insert_migrated_item(&pool, &series_ins)
        .await
        .unwrap();
    let candidates = async |library_ids: &[i64]| {
        posterizarr::find_assets(
            &pool,
            &posterizarr::AssetLookup {
                library_ids,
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
        .unwrap()
    };
    assert!(candidates(&[]).await.is_empty());
    assert_eq!(
        candidates(&[lib_id]).await,
        [(series_vid, series_eid, lib_id)]
    );
    assert_eq!(
        candidates(&[second, lib_id]).await,
        [
            (series_vid, series_eid, lib_id),
            (second_vid, second_eid, second)
        ]
    );

    let found_ep_untagged = posterizarr::find_assets(
        &pool,
        &posterizarr::AssetLookup {
            library_ids: &[lib_id],
            item_type: "Episode",
            tmdb: None,
            tvdb: None,
            tagged: false,
            folder: "ShowA",
            title: &format!("LeafSeries_{suffix}"),
            season: Some(1),
            episode: Some(2),
        },
    )
    .await
    .unwrap();
    assert_eq!(found_ep_untagged.len(), 1);
    assert_eq!(found_ep_untagged[0].0, ep_vid);

    // Locked indexed provider match must return empty instead of falling back to another unlocked item with the same title.
    let mut decoy_ins =
        crate::common::empty_media_insert(format!("LeafSeries_{suffix}"), "Series", lib_id);
    decoy_ins.is_folder = true;
    decoy_ins.path = Some(format!("/tmp/leaflib_{suffix}/ShowA_Decoy"));
    let _decoy_vid = items::insert(&pool, &decoy_ins).await.unwrap();
    sqlx::query("UPDATE media_entities SET is_locked = TRUE WHERE id = $1")
        .bind(series_eid)
        .execute(&pool)
        .await
        .unwrap();
    assert!(candidates(&[lib_id]).await.is_empty());
    assert_eq!(
        candidates(&[lib_id, second]).await,
        [(second_vid, second_eid, second)]
    );
    libraries::delete(&pool, second).await.unwrap();

    let external = format!("9911_{suffix}");
    let past = Utc::now() - Duration::days(2);
    let future = Utc::now() + Duration::days(5);
    sqlx::query("UPDATE media_entities SET is_locked = FALSE WHERE id = $1")
        .bind(series_eid)
        .execute(&pool)
        .await
        .unwrap();
    episode_catalog::publish_scraped_catalog(
        &pool,
        series_eid,
        "tmdb",
        "tmdb",
        &external,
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
    sqlx::query("UPDATE media_entities SET is_locked = TRUE WHERE id = $1")
        .bind(series_eid)
        .execute(&pool)
        .await
        .unwrap();
    // An empty successful lookup would clear the previous catalogue. A
    // changed identity or a user lock must reject it before the delete.
    let publish = async |id: &str| {
        episode_catalog::publish_scraped_catalog(&pool, series_eid, "TheMovieDb", "Tmdb", id, &[])
            .await
    };
    assert!(matches!(
        publish(&external).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    sqlx::query("UPDATE media_entities SET is_locked=FALSE WHERE id=$1")
        .bind(series_eid)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        publish("other").await,
        Err(emby_db::DbError::Conflict(_))
    ));
    let query_virtual_kind = async |kind| {
        episode_catalog::virtual_episode_page_scoped(
            &pool,
            &[lib_id],
            None,
            VisibilityPolicy::default(),
            episode_catalog::VirtualEpisodeQuery {
                series_id: Some(series_vid),
                kind,
                start_index: 0,
                limit: Some(10),
                include_total: true,
                primary_image: false,
                thumb_image: false,
            },
        )
        .await
        .unwrap()
    };
    let missing_page = query_virtual_kind(episode_catalog::VirtualEpisodeKind::Missing).await;
    let upcoming_page = query_virtual_kind(episode_catalog::VirtualEpisodeKind::Upcoming).await;
    assert_eq!(missing_page.total_count, 1);
    assert_eq!(missing_page.items[0].episode_number, 1);
    // S01E02 (`ep_vid`) is already present locally, so virtual upcoming excludes it.
    assert_eq!(upcoming_page.total_count, 0);
    publish(&external).await.unwrap();
    assert_eq!(
        query_virtual_kind(episode_catalog::VirtualEpisodeKind::Missing)
            .await
            .total_count,
        0
    );
    assert_eq!(
        query_virtual_kind(episode_catalog::VirtualEpisodeKind::Upcoming)
            .await
            .total_count,
        0
    );

    let _ = libraries::delete(&pool, lib_id).await;
    let _ = users::delete(&pool, uid).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn devices_upsert_session_device_preserves_identity_and_merges_options() {
    use emby_db::repo::{devices, sessions, users};

    let app = crate::common::TestApp::spawn().await;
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

    assert_device_identifiers_and_options(&app, &dev_id, row.internal_id).await;
    // Session + access token roundtrip, touch_batch, and device deletion.
    let (sess_id, tok) = {
        let tx = emby_db::begin_tx(&pool).await.unwrap();
        let user_row = users::lock_for_login(&tx, uid).await.unwrap().unwrap();
        let issued = sessions::login_tx(
            &tx,
            &user_row,
            sessions::SessionDevice {
                id: &dev_id,
                name: Some("Apple TV Living Room"),
                client: Some("Infuse"),
                version: Some("8.1"),
                remote: Some("127.0.0.1"),
            },
        )
        .await
        .unwrap()
        .unwrap();
        tx.commit().await.unwrap();
        (issued.row.id, issued.token)
    };
    let auth_pool = crate::common::test_pool_with_size(1).await;
    let owner = users::access_profile(&auth_pool, uid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.name, format!("dev_u_{suffix}"));
    assert!(!users::policy_is_disabled_flag(&owner.policy));
    assert_eq!(
        sessions::get_by_token(&auth_pool, &tok)
            .await
            .unwrap()
            .unwrap()
            .id,
        sess_id
    );
    let reads:Vec<String> = sqlx::query_scalar(
        r#"SELECT statement FROM pg_prepared_statements WHERE
            (statement LIKE 'SELECT % FROM "users" WHERE%' OR statement LIKE 'SELECT % FROM "sessions" INNER JOIN%')
            AND statement NOT LIKE '%pg_prepared_statements%'"#,
    ).fetch_all(&auth_pool).await.unwrap();
    assert_eq!(reads.len(), 2, "{reads:?}");
    for read in reads {
        for unused in [
            "password_hash",
            "configuration",
            "capabilities",
            "now_playing_item_id",
        ] {
            assert!(!read.contains(unused), "{read}");
        }
    }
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

    let tx = emby_db::begin_tx(&pool).await.unwrap();
    assert!(devices::delete_tx(&tx, &by_internal).await.unwrap());
    tx.commit().await.unwrap();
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
    // Re-pairing under the same reported ID creates a different registration.
    devices::upsert_session_device(
        &pool,
        &dev_id,
        Some("New TV"),
        None,
        None,
        Some(uid),
        None,
        &json!({}),
        true,
        false,
    )
    .await
    .unwrap();
    // Use the actual previously resolved row to exercise a re-pair between lookup and write.
    assert!(
        !devices::rename(&pool, row.internal_id, Some("Old name".into()))
            .await
            .unwrap()
    );
    let tx = emby_db::begin_tx(&pool).await.unwrap();
    assert!(!devices::delete_tx(&tx, &row).await.unwrap());
    tx.rollback().await.unwrap();
    let fresh = devices::find_by_identifier(&pool, &dev_id)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(fresh.internal_id, row.internal_id);
    assert_eq!(fresh.custom_name, None);
    let tx = emby_db::begin_tx(&pool).await.unwrap();
    assert!(devices::delete_tx(&tx, &fresh).await.unwrap());
    tx.commit().await.unwrap();
    let _ = users::delete(&pool, uid).await;
}

async fn assert_device_identifiers_and_options(
    app: &crate::common::TestApp,
    reported: &str,
    internal: i64,
) {
    use emby_db::repo::{devices, users};
    let pool = &app.state.db;
    let (uid, token, _) = app
        .create_and_login_user(pool, &format!("owner-{reported}"), true)
        .await;
    let numeric = internal.to_string();
    let options = format!("/Devices/Options?Id={numeric}");
    let rename = |name: &str| {
        app.post_auth(&options, &token)
            .json(&json!({"CustomName":name}))
            .send()
    };
    assert_eq!(rename("Den").await.unwrap().status(), 204);
    let device_xmin = async || {
        sqlx::query_scalar::<_, String>("SELECT xmin::text FROM devices WHERE id = $1")
            .bind(reported)
            .fetch_one(pool)
            .await
            .unwrap()
    };
    let named = device_xmin().await;
    assert_eq!(
        app.post_auth(&format!("/Devices/Options?Id={reported}"), &token)
            .json(&json!({"CustomName": "Den"}))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert_eq!(device_xmin().await, named);
    let view = async |path: &str| {
        app.get_auth(path, &token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<serde_json::Value>()
            .await
            .unwrap()
    };
    let count_only = view("/Devices?Limit=0").await;
    assert_eq!(count_only["Items"], json!([]));
    assert!(count_only["TotalRecordCount"].as_u64().unwrap() > 0);
    let first = view("/Devices?Limit=1").await;
    assert_eq!(first["Items"].as_array().unwrap().len(), 1);
    assert!(first["TotalRecordCount"].as_u64().unwrap() > 0);
    let tail = view("/Devices?StartIndex=1&Limit=2147483647").await;
    let size = tail["Items"].as_array().unwrap().len();
    assert!(size > 0);
    assert_eq!(tail["TotalRecordCount"], size + 1);
    assert_eq!(
        view("/Devices?StartIndex=2147483647&Limit=1").await,
        json!({"Items": [], "TotalRecordCount": 0})
    );
    assert_eq!(
        view(&format!("/Devices/Info?Id={reported}")).await["Name"],
        "Den"
    );
    assert_eq!(view(&options).await["CustomName"], "Den");
    devices::upsert_session_device(
        pool,
        &numeric,
        Some("Phone"),
        None,
        None,
        Some(uid),
        Some("Phone user"),
        &json!({}),
        true,
        false,
    )
    .await
    .unwrap();
    let phone = devices::internal_id_by_reported_id(pool, &numeric)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(phone, internal);
    devices::upsert_session_device(
        pool,
        reported,
        None,
        None,
        None,
        Some(uid),
        None,
        &json!({}),
        false,
        false,
    )
    .await
    .unwrap();
    let changed = devices::find_by_identifier(pool, reported)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(changed.last_user_id, Some(uid));
    assert!(changed.last_user_name.is_none());
    assert_eq!(rename("Wrong registration").await.unwrap().status(), 409);
    assert_eq!(
        app.delete_auth(&format!("/Devices?Id={numeric}"), &token)
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    assert_eq!(
        view(&format!("/Devices/Info?Id={reported}")).await["Name"],
        "Den"
    );
    assert_eq!(
        view(&format!("/Devices/Info?Id={phone}")).await["Name"],
        "Phone"
    );
    assert_eq!(
        app.post_auth(&format!("/Devices/Delete?Id={phone}"), &token)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert_eq!(
        app.post_auth(&options, &token)
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert_eq!(view(&options).await, json!({}));
    assert_eq!(
        view(&format!("/Devices/Info?Id={reported}")).await["Name"],
        "Apple TV Living Room"
    );
    users::delete(pool, uid).await.unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn db_transaction_rolls_back_settings_and_tasks_when_library_patch_fails() {
    use emby_db::error::DbError;
    use emby_db::repo::{libraries, playback_reporting, settings, tasks};

    // Isolate global `scheduled_tasks` triggers and `playback_reporting_ignored_users`
    // in a dedicated disposable `*_test` database so concurrent `library_test` /
    // `playback_reporting_test` runs never race.
    let (pool, admin_pool, iso_db_name) = create_isolated_test_pool("tx_rb").await;
    let suffix = Uuid::new_v4().simple().to_string();

    emby_app::tasks::ensure_builtin_tasks(&pool).await.unwrap();
    let task_id = emby_app::tasks::REFRESH_RECENT_EPISODES_TASK_ID;
    tasks::set_schedule(&pool, task_id, json!([]), None)
        .await
        .unwrap();

    let setting_key = format!("seaorm_tx_rollback_{suffix}");
    let vlib_id = libraries::insert(
        &pool,
        &format!("VirtualRollback_{suffix}"),
        "movies",
        &json!([]),
        &json!({ "LinlangVirtualLibrary": { "Mode": "rules" } }),
    )
    .await
    .unwrap();

    let tx = emby_db::begin_tx(&pool).await.unwrap();
    settings::set_tx(&tx, &setting_key, "staged_value")
        .await
        .unwrap();
    emby_app::tasks::sync_catch_up_default_trigger_tx(&tx, true)
        .await
        .unwrap();
    let patch_err = libraries::update_locked_with_tx(&tx, vlib_id, |row| {
        if row.is_virtual() {
            return Err(DbError::ValidationError("reject virtual".into()));
        }
        Ok(Some((None, Some(json!({})))))
    })
    .await;
    assert!(matches!(patch_err, Err(DbError::ValidationError(_))));
    tx.rollback().await.unwrap();

    assert_eq!(settings::get(&pool, &setting_key).await.unwrap(), None);
    let catchup = tasks::get_by_id(&pool, task_id).await.unwrap().unwrap();
    assert_eq!(catchup.triggers, json!([]));
    assert_eq!(catchup.next_run_at, None);

    // Verify `playback_reporting::replace_ignored_users_tx` normalization, deduplication, and rollback.
    let u1 = Uuid::new_v4();
    let u2 = Uuid::new_v4();
    let tx_ign = emby_db::begin_tx(&pool).await.unwrap();
    playback_reporting::replace_ignored_users_tx(
        &tx_ign,
        &[
            u1.to_string(),
            format!("  {}  ", u1.simple().to_string().to_uppercase()),
            "   ".to_string(),
            u2.to_string(),
        ],
    )
    .await
    .unwrap();
    tx_ign.commit().await.unwrap();

    let mut expected_ignored = vec![u1.simple().to_string(), u2.simple().to_string()];
    expected_ignored.sort();
    assert_eq!(
        playback_reporting::list_ignored_users(&pool).await.unwrap(),
        expected_ignored
    );

    let tx_ign_rb = emby_db::begin_tx(&pool).await.unwrap();
    playback_reporting::replace_ignored_users_tx(&tx_ign_rb, &[])
        .await
        .unwrap();
    tx_ign_rb.rollback().await.unwrap();
    assert_eq!(
        playback_reporting::list_ignored_users(&pool).await.unwrap(),
        expected_ignored
    );

    drop_isolated_test_pool(pool, admin_pool, &iso_db_name).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn system_boxsets_requires_a_json_boolean() {
    use crate::common::{empty_media_insert, insert_test_library, with_isolated_app};
    use emby_db::repo::{collections, items, libraries};

    // Exercise lazy creation on the same HTTP service whose grants were cached before it.
    with_isolated_app(|app, pool| async move {
        let movies = insert_test_library(&pool, "Movies", "movies").await;
        let (user, token, _) = app.create_and_login_user(&pool, "viewer", false).await;
        let views = async || {
            app.get_auth(&format!("/Users/{user}/Views"), &token)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json::<serde_json::Value>()
                .await
                .unwrap()
        };
        let original = views().await;
        assert_eq!(original["TotalRecordCount"], 1);
        assert_eq!(original["Items"][0]["Id"], movies.to_string());
        assert!(original["Items"][0]["ImageTags"]["Primary"].is_string());
        assert_eq!(libraries::list_ids(&pool).await.unwrap(), [movies]);

        let mut movie = empty_media_insert("Film".into(), "Movie", movies);
        movie.path = Some("/media/film.mkv".into());
        let item = items::insert(&pool, &movie).await.unwrap();
        let collection = collections::insert_with_items(&pool, "Films", None, &[item], false)
            .await
            .unwrap();
        let first = views().await;
        assert_eq!(first["TotalRecordCount"], 2);
        assert_eq!(first, views().await);
        let all = libraries::list_views(&pool, false).await.unwrap();
        assert_eq!(all.len(), 2);
        let system = all.iter().find(|lib| lib.is_system_boxsets).unwrap();
        let system_id = system.id.to_string();
        assert!(
            first["Items"]
                .as_array()
                .unwrap()
                .iter()
                .any(|lib| lib["Id"] == system_id && lib["CollectionType"] == "boxsets")
        );
        collections::delete(&pool, collection).await.unwrap();
        assert_eq!(views().await, original);
        assert_eq!(libraries::list_ids(&pool).await.unwrap().len(), 2);

        // Manual boxsets must not be hidden merely because there are no collections.
        for (name, options) in [
            ("string", json!({"LinlangSystemBoxsets": "true"})),
            ("number", json!({"LinlangSystemBoxsets": 1})),
            ("malformed", json!({"LinlangSystemBoxsets": "invalid"})),
            ("missing", json!({})),
        ] {
            libraries::insert(&pool, name, "boxsets", &json!([]), &options)
                .await
                .unwrap();
        }
        let typed = libraries::list_ids_and_types(&pool).await.unwrap();
        assert_eq!(typed.len(), 6);
        let projected = libraries::list_views(&pool, true).await.unwrap();
        assert_eq!(projected.len(), typed.len());
        for (lib, (id, is_system)) in projected.iter().zip(typed) {
            assert_eq!(id, lib.id);
            assert_eq!(is_system, id == system.id);
            assert_eq!(lib.is_system_boxsets, is_system);
        }
    })
    .await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn synthetic_series_preserves_secondary_folder_scrape_assets() -> anyhow::Result<()> {
    use crate::common::{empty_media_insert, insert_test_library, test_pool};
    use emby_db::models::ScrapeQueueItem;
    use emby_db::repo::{items, libraries, scrape_tracking};

    let pool = test_pool().await;
    let name = format!("Secondary TV {}", Uuid::new_v4());
    let library_id = insert_test_library(&pool, &name, "tvshows").await;
    let mut series = empty_media_insert(name.clone(), "Series", library_id);
    series.is_folder = true;
    series.is_synthetic = true;
    series.path = Some("/tv1/Show".into());
    let item_id = items::insert(&pool, &series).await?;
    let mut item = ScrapeQueueItem {
        item_id,
        library_id,
        item_type: "Series".into(),
        name,
        observed_version_path: series.path,
        ..Default::default()
    };
    // Check both initial insertion and replacement of a pending folder's assets.
    for folder in ["/tv2/Show", "/tv3/Show", "/tv2/Show"] {
        item.media_path = Some(folder.into());
        item.nfo_path = Some(format!("{folder}/tvshow.nfo"));
        item.image_paths = vec![format!("{folder}/poster.jpg")];
        let (count, _) =
            scrape_tracking::enqueue_scan_scrapes(&pool, std::slice::from_ref(&item)).await?;
        assert_eq!(count, 1);
        let stored: (String, String, serde_json::Value) = sqlx::query_as(
            "SELECT media_path, nfo_path, image_paths FROM metadata_scrape_queue WHERE version_id = $1",
        )
        .bind(item_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(stored.0, folder);
        assert_eq!(stored.1, format!("{folder}/tvshow.nfo"));
        assert_eq!(stored.2, json!([format!("{folder}/poster.jpg")]));
    }
    let snap_retry = scrape_tracking::queue_row_snapshot(&pool, item_id).await?;
    scrape_tracking::settle_scrape_attempt(
        &pool,
        item_id,
        scrape_tracking::ScrapeResult::RetryableFailure("retry"),
        None,
        &scrape_tracking::QueueSettlement::Queued(snap_retry),
    )
    .await?;
    let attempt: i32 = sqlx::query_scalar(
        "SELECT attempts FROM metadata_scrape_queue WHERE version_id = $1 AND last_error = 'retry'",
    )
    .bind(item_id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(attempt, 1);
    let snap_stop = scrape_tracking::queue_row_snapshot(&pool, item_id).await?;
    scrape_tracking::settle_scrape_attempt(
        &pool,
        item_id,
        scrape_tracking::ScrapeResult::PermanentFailure("stop"),
        None,
        &scrape_tracking::QueueSettlement::Queued(snap_stop),
    )
    .await?;
    let remaining: Option<i32> =
        sqlx::query_scalar("SELECT attempts FROM metadata_scrape_queue WHERE version_id = $1")
            .bind(item_id)
            .fetch_optional(&pool)
            .await?;
    assert_eq!(remaining, None);
    libraries::delete(&pool, library_id).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn synthetic_series_enqueue_after_rename_preserves_only_rewritten_assets()
-> anyhow::Result<()> {
    use crate::common::{empty_media_insert, insert_test_library, test_pool};
    use emby_db::models::ScrapeQueueItem;
    use emby_db::repo::{items, libraries, scrape_tracking};

    let pool = test_pool().await;
    let name = format!("Renamed TV {}", Uuid::new_v4());
    let library_id = insert_test_library(&pool, &name, "tvshows").await;
    sqlx::query("UPDATE libraries SET paths = $1 WHERE id = $2")
        .bind(json!(["/old", "/new", "/tv1", "/tv2", "/tv3"]))
        .bind(library_id)
        .execute(&pool)
        .await?;
    let mut series = empty_media_insert(name.clone(), "Series", library_id);
    series.is_folder = true;
    series.is_synthetic = true;
    series.path = Some("/old/Show".into());
    let item_id = items::insert(&pool, &series).await?;
    let snapshot = [ScrapeQueueItem {
        item_id,
        library_id,
        item_type: series.item_type,
        name,
        observed_version_path: series.path.clone(),
        media_path: series.path,
        nfo_path: Some("/old/Show/tvshow.nfo".into()),
        image_paths: vec!["/old/Show/poster.jpg".into()],
        ..Default::default()
    }];
    let enqueue = async || {
        scrape_tracking::enqueue_scan_scrapes(&pool, &snapshot)
            .await
            .map(|(count, _)| count)
    };
    let queued_paths = || {
        sqlx::query_as::<_, (String, Option<String>, serde_json::Value)>(
            "SELECT media_path, nfo_path, image_paths FROM metadata_scrape_queue WHERE version_id = $1",
        )
        .bind(item_id)
        .fetch_one(&pool)
    };
    assert_eq!(enqueue().await?, 1);
    let renamed =
        items::migrate_renamed_directory_paths_in_roots(&pool, library_id, "/old", "/new").await?;
    assert_eq!(renamed.affected_ids, [item_id]);

    // The rename has already rewritten the pending row when the scan finishes.
    assert_eq!(enqueue().await?, 1);
    assert_eq!(
        queued_paths().await?,
        (
            "/new/Show".into(),
            Some("/new/Show/tvshow.nfo".into()),
            json!(["/new/Show/poster.jpg"]),
        )
    );

    // Without a pending row, the stale snapshot has no valid companions to reuse.
    let snap_complete = scrape_tracking::queue_row_snapshot(&pool, item_id).await?;
    scrape_tracking::settle_scrape_attempt(
        &pool,
        item_id,
        scrape_tracking::ScrapeResult::Ok,
        None,
        &scrape_tracking::QueueSettlement::Queued(snap_complete),
    )
    .await?;
    assert_eq!(enqueue().await?, 1);
    assert_eq!(queued_paths().await?, ("/new/Show".into(), None, json!([])));

    // Distinct primary (/tv1 -> /tv3) vs secondary discovery (/tv2) folders for both
    // synthetic Series and Season must keep media_path coherent with preserved /tv2 assets.
    let mut split_series =
        empty_media_insert(format!("{}-split", series.name), "Series", library_id);
    split_series.is_folder = true;
    split_series.is_synthetic = true;
    split_series.path = Some("/tv1/Show".into());
    let split_series_id = items::insert(&pool, &split_series).await?;

    let mut split_season = empty_media_insert("Season 1".into(), "Season", library_id);
    split_season.parent_id = Some(split_series_id);
    split_season.series_id = Some(split_series_id);
    split_season.index_number = Some(1);
    split_season.is_folder = true;
    split_season.is_synthetic = true;
    split_season.path = Some("/tv1/Show/Season 1".into());
    let split_season_id = items::insert(&pool, &split_season).await?;

    let secondary_discovery = [
        ScrapeQueueItem {
            item_id: split_series_id,
            library_id,
            item_type: "Series".into(),
            name: split_series.name.clone(),
            observed_version_path: Some("/tv1/Show".into()),
            media_path: Some("/tv2/Show".into()),
            nfo_path: Some("/tv2/Show/tvshow.nfo".into()),
            image_paths: vec!["/tv2/Show/poster.jpg".into()],
            ..Default::default()
        },
        ScrapeQueueItem {
            item_id: split_season_id,
            library_id,
            item_type: "Season".into(),
            name: split_season.name.clone(),
            observed_version_path: Some("/tv1/Show/Season 1".into()),
            media_path: Some("/tv2/Show/Season 1".into()),
            nfo_path: Some("/tv2/Show/Season 1/season.nfo".into()),
            image_paths: vec!["/tv2/Show/Season 1/poster.jpg".into()],
            ..Default::default()
        },
    ];
    assert_eq!(
        scrape_tracking::enqueue_scan_scrapes(&pool, &secondary_discovery)
            .await?
            .0,
        2
    );

    let stale_primary_snapshot = [
        ScrapeQueueItem {
            item_id: split_series_id,
            library_id,
            item_type: "Series".into(),
            name: split_series.name,
            observed_version_path: Some("/tv1/Show".into()),
            media_path: Some("/tv1/Show".into()),
            nfo_path: Some("/tv1/Show/tvshow.nfo".into()),
            image_paths: vec!["/tv1/Show/poster.jpg".into()],
            ..Default::default()
        },
        ScrapeQueueItem {
            item_id: split_season_id,
            library_id,
            item_type: "Season".into(),
            name: split_season.name,
            observed_version_path: Some("/tv1/Show/Season 1".into()),
            media_path: Some("/tv1/Show/Season 1".into()),
            nfo_path: Some("/tv1/Show/Season 1/season.nfo".into()),
            image_paths: vec!["/tv1/Show/Season 1/poster.jpg".into()],
            ..Default::default()
        },
    ];
    let split_renamed =
        items::migrate_renamed_directory_paths_in_roots(&pool, library_id, "/tv1", "/tv3").await?;
    assert_eq!(split_renamed.affected_ids.len(), 2);

    // Late arrival of the pre-rename /tv1 scan snapshot must not overwrite /tv2 media_path
    // with /tv3 while retaining /tv2 NFO and image companions.
    assert_eq!(
        scrape_tracking::enqueue_scan_scrapes(&pool, &stale_primary_snapshot)
            .await?
            .0,
        2
    );
    let fetch_queued = |id: i64| {
        let pool = pool.clone();
        async move {
            sqlx::query_as::<_, (String, Option<String>, serde_json::Value)>(
                "SELECT media_path, nfo_path, image_paths FROM metadata_scrape_queue WHERE version_id = $1",
            )
            .bind(id)
            .fetch_one(&pool)
            .await
        }
    };
    assert_eq!(
        fetch_queued(split_series_id).await?,
        (
            "/tv2/Show".into(),
            Some("/tv2/Show/tvshow.nfo".into()),
            json!(["/tv2/Show/poster.jpg"]),
        )
    );
    assert_eq!(
        fetch_queued(split_season_id).await?,
        (
            "/tv2/Show/Season 1".into(),
            Some("/tv2/Show/Season 1/season.nfo".into()),
            json!(["/tv2/Show/Season 1/poster.jpg"]),
        )
    );

    libraries::delete(&pool, library_id).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn retry_failed_scrapes_waits_for_rename_before_reading_path() -> anyhow::Result<()> {
    use crate::common::{empty_media_insert, insert_test_library, wait_for_blocked_query};
    use emby_db::repo::{items, scrape_tracking};

    let (pool, admin, database) = create_isolated_test_pool("retry").await;
    let library = insert_test_library(&pool, "Rename", "movies").await;
    let mut movie = empty_media_insert("Movie".into(), "Movie", library);
    movie.path = Some("/old/movie.mkv".into());
    let id = items::insert(&pool, &movie).await?;
    let entity = items::entity_id_for_version(&pool, id).await?.unwrap();
    scrape_tracking::record_scrape_outcome(
        &pool,
        entity,
        "failed",
        Some("timeout"),
        Some(Utc::now() + Duration::hours(1)),
    )
    .await?;

    let mut rename = pool.begin().await?;
    let blocker = sqlx::query_scalar(
        "UPDATE media_versions SET path = '/new/movie.mkv' WHERE id = $1 RETURNING pg_backend_pid()",
    )
    .bind(id)
    .fetch_one(&mut *rename)
    .await?;
    let (retried, released) = tokio::join!(
        scrape_tracking::retry_failed_scrapes(&pool, None, Some("failed")),
        async {
            let (_, query) = wait_for_blocked_query(&mut rename, blocker).await?;
            assert!(
                query.contains("media_versions") && query.contains("FOR SHARE"),
                "{query}"
            );
            let unpinned: Option<i64> =
                sqlx::query_scalar("SELECT id FROM libraries WHERE id = $1 FOR UPDATE SKIP LOCKED")
                    .bind(library)
                    .fetch_optional(&mut *rename)
                    .await?;
            assert_eq!(
                unpinned, None,
                "retry must pin the library before the version"
            );
            let free: Option<i64> = sqlx::query_scalar(
                "SELECT id FROM media_entities WHERE id = $1 FOR UPDATE SKIP LOCKED",
            )
            .bind(entity)
            .fetch_optional(&mut *rename)
            .await?;
            assert_eq!(free, None, "retry must pin the entity before the version");
            rename.commit().await?;
            Ok::<_, anyhow::Error>(())
        },
    );
    released?;
    assert_eq!(retried?, 1);
    let path: String =
        sqlx::query_scalar("SELECT media_path FROM metadata_scrape_queue WHERE version_id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(path, "/new/movie.mkv");
    assert!(scrape_tracking::scrape_queue_item_due(&pool, id).await?);

    // Move the version while completion is waiting for its observed owner.
    // The old entity survives, so a stale joined snapshot would update it.
    let other = empty_media_insert("Target".into(), "Movie", library);
    let target = items::insert(&pool, &other).await?;
    let target_entity = items::entity_id_for_version(&pool, target).await?.unwrap();
    let queued_snapshot = scrape_tracking::queue_row_snapshot(&pool, id).await?;
    let mut movement = pool.begin().await?;
    let blocker =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM media_entities WHERE id=$1 FOR UPDATE")
            .bind(entity)
            .fetch_one(&mut *movement)
            .await?;
    let settlement = scrape_tracking::QueueSettlement::Queued(queued_snapshot);
    let (done, moved) = tokio::join!(
        scrape_tracking::settle_scrape_attempt(
            &pool,
            id,
            scrape_tracking::ScrapeResult::NoMatch,
            None,
            &settlement,
        ),
        async {
            let (_, sql) = wait_for_blocked_query(&mut movement, blocker).await?;
            assert!(sql.contains("media_entities"), "{sql}");
            sqlx::query("UPDATE media_versions v SET entity_id=t.entity_id, presentation_id=t.presentation_id FROM media_versions t WHERE v.id=$1 AND t.id=$2")
                .bind(id).bind(target).execute(&mut *movement).await?;
            movement.commit().await?;
            anyhow::Ok(())
        }
    );
    moved?;
    done?;
    let states = scrape_tracking::get_entity_scrape_states(&pool, &[entity, target_entity]).await?;
    assert_ne!(states[&entity].status.as_deref(), Some("no_match"));
    assert_eq!(states[&target_entity].status.as_deref(), Some("no_match"));
    drop_isolated_test_pool(pool, admin, &database).await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn jobs_scrape_queue_and_activity_seaorm_lifecycle() {
    use emby_db::models::ScrapeQueueItem;
    use emby_db::repo::{
        activity::{self, LockFreeMaintenanceOp},
        import_jobs, items, libraries,
        scrape_tracking::{self, ScrapeResult},
        users,
    };

    let _app = crate::common::TestApp::spawn().await;
    let pool = crate::common::test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    // 1. import_jobs lifecycle
    let job_id = Uuid::new_v4();
    let created = import_jobs::create_with_id(&pool, job_id, "Libraries", "https://emby.invalid")
        .await
        .unwrap();
    assert_eq!(created.state, "Queued");
    assert!(import_jobs::mark_running(&pool, job_id).await.unwrap());
    assert!(!import_jobs::mark_running(&pool, job_id).await.unwrap());

    let tracked_libs = [
        import_jobs::ImportLibrary {
            source_library_id: "lib_pending",
            name: "Pending Lib",
            collection_type: "movies",
        },
        import_jobs::ImportLibrary {
            source_library_id: "lib_running",
            name: "Running Lib",
            collection_type: "tvshows",
        },
        import_jobs::ImportLibrary {
            source_library_id: "lib_done",
            name: "Done Lib",
            collection_type: "movies",
        },
    ];
    import_jobs::register_libraries(&pool, job_id, &tracked_libs)
        .await
        .unwrap();
    // Duplicate registration must be a no-op
    import_jobs::register_libraries(&pool, job_id, &tracked_libs[..1])
        .await
        .unwrap();

    import_jobs::mark_library_running(&pool, job_id, "lib_running")
        .await
        .unwrap();
    import_jobs::mark_library_completed(&pool, job_id, "lib_done")
        .await
        .unwrap();

    let summary = json!({"movies": 3});
    import_jobs::update(
        &pool,
        job_id,
        &import_jobs::ProgressUpdate {
            phase: "importing",
            current_name: Some("Film A"),
            current_type: Some("Movie"),
            processed: 3,
            total: 10,
            imported: 2,
            skipped: 1,
            failed: 0,
            message: "正在导入",
            done: false,
            cancelled: false,
            error: None,
            summary_json: Some(&summary),
        },
    )
    .await
    .unwrap();

    let cancel_progress = import_jobs::ProgressUpdate {
        phase: "cancelled",
        current_name: None,
        current_type: None,
        processed: 4,
        total: 10,
        imported: 3,
        skipped: 1,
        failed: 0,
        message: "用户取消导入",
        done: true,
        cancelled: true,
        error: None,
        summary_json: None,
    };
    assert!(
        import_jobs::update(&pool, job_id, &cancel_progress)
            .await
            .unwrap()
    );
    assert!(
        !import_jobs::update(&pool, job_id, &cancel_progress)
            .await
            .unwrap()
    );

    let listed = import_jobs::list(&pool).await.unwrap();
    let job_row = listed.iter().find(|j| j.id == job_id).unwrap();
    assert_eq!(job_row.state, "Cancelled");
    assert_eq!(job_row.imported, 3);
    assert_eq!(job_row.summary_json, summary);
    assert!(job_row.completed_at.is_some());

    let lib_rows = import_jobs::list_libraries(&pool, &[job_id]).await.unwrap();
    assert_eq!(lib_rows.len(), 3);
    assert_eq!(
        lib_rows
            .iter()
            .find(|l| l.source_library_id == "lib_done")
            .unwrap()
            .state,
        "Completed"
    );
    assert_eq!(
        lib_rows
            .iter()
            .find(|l| l.source_library_id == "lib_pending")
            .unwrap()
            .state,
        "Cancelled"
    );
    assert_eq!(
        lib_rows
            .iter()
            .find(|l| l.source_library_id == "lib_running")
            .unwrap()
            .state,
        "Cancelled"
    );
    assert!(import_jobs::delete_finished(&pool, job_id).await.unwrap());

    // Both worker-reported failure and unexpected exit settle only unfinished libraries.
    for worker_snapshot in [true, false] {
        let failed = Uuid::new_v4();
        import_jobs::create_with_id(&pool, failed, "Libraries", "https://emby.invalid")
            .await
            .unwrap();
        import_jobs::register_libraries(&pool, failed, &tracked_libs)
            .await
            .unwrap();
        import_jobs::mark_library_running(&pool, failed, "lib_running")
            .await
            .unwrap();
        import_jobs::mark_library_completed(&pool, failed, "lib_done")
            .await
            .unwrap();
        if worker_snapshot {
            let snapshot = import_jobs::ProgressUpdate {
                phase: "error",
                error: Some("import failed"),
                message: "import failed",
                cancelled: false,
                ..cancel_progress.clone()
            };
            assert!(import_jobs::update(&pool, failed, &snapshot).await.unwrap());
        } else {
            assert!(
                import_jobs::mark_failed(&pool, failed, "import failed")
                    .await
                    .unwrap()
            );
        }
        assert!(
            !import_jobs::update(&pool, failed, &cancel_progress)
                .await
                .unwrap()
        );
        assert!(
            !import_jobs::mark_failed(&pool, failed, "late")
                .await
                .unwrap()
        );
        let libs = import_jobs::list_libraries(&pool, &[failed]).await.unwrap();
        assert_eq!(libs.len(), 3);
        for lib in libs {
            if lib.source_library_id == "lib_done" {
                assert_eq!(lib.state, "Completed");
            } else {
                assert_eq!(lib.state, "Failed");
                assert_eq!(lib.error.as_deref(), Some("import failed"));
            }
        }
        assert!(import_jobs::delete_finished(&pool, failed).await.unwrap());
    }

    // Run `cancel_interrupted` (startup-wide sweep of all Queued/Running jobs)
    // and malformed `metadata_scrape_queue.image_paths` error propagation against
    // an isolated disposable `*_test` database.
    {
        let (iso_pool, admin_pool, iso_db_name) = create_isolated_test_pool("cancel_iso").await;

        let interrupted_id = Uuid::new_v4();
        import_jobs::create_with_id(&iso_pool, interrupted_id, "Users", "https://emby.invalid")
            .await
            .unwrap();
        assert_eq!(import_jobs::cancel_interrupted(&iso_pool).await.unwrap(), 1);
        assert!(
            import_jobs::delete_finished(&iso_pool, interrupted_id)
                .await
                .unwrap()
        );

        let bad_lib = libraries::insert(
            &iso_pool,
            "CorruptQueueLib",
            "movies",
            &json!(["/tmp/corrupt_q"]),
            &json!({}),
        )
        .await
        .unwrap();
        let mut bad_movie =
            crate::common::empty_media_insert("CorruptQueueMovie".into(), "Movie", bad_lib);
        bad_movie.path = Some("/tmp/corrupt_q/bad.mkv".into());
        let bad_vid = items::insert(&iso_pool, &bad_movie).await.unwrap();
        let corrupt =
            "INSERT INTO metadata_scrape_queue (version_id, observed_type, name, image_paths)
             VALUES ($1, 'Movie', 'CorruptQueueMovie', '[\"/tmp/ok.jpg\", 123]'::jsonb)";
        let error = sqlx::query(corrupt)
            .bind(bad_vid)
            .execute(&iso_pool)
            .await
            .unwrap_err();
        assert_eq!(
            error.as_database_error().and_then(|e| e.constraint()),
            Some("metadata_scrape_queue_image_paths_strings")
        );
        // Inject a corrupt row in this test's private database to verify that
        // the read path also rejects malformed data.
        sqlx::query("ALTER TABLE metadata_scrape_queue DROP CONSTRAINT metadata_scrape_queue_image_paths_strings")
            .execute(&iso_pool).await.unwrap();
        sqlx::query(corrupt)
            .bind(bad_vid)
            .execute(&iso_pool)
            .await
            .unwrap();
        let decode_err = scrape_tracking::due_scrape_queue_item_with_snapshot(&iso_pool, bad_vid)
            .await
            .unwrap_err();
        assert!(
            decode_err.to_string().contains(&bad_vid.to_string()),
            "expected item_id in decode error, got: {decode_err:?}"
        );

        drop_isolated_test_pool(iso_pool, admin_pool, &iso_db_name).await;
    }

    // 2. scrape_tracking lifecycle
    let lib_id = libraries::insert(
        &pool,
        &format!("ScrapeLib_{suffix}"),
        "movies",
        &json!([format!("/tmp/scrapelib_{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();
    let mut movie =
        crate::common::empty_media_insert(format!("ScrapeMovie_{suffix}"), "Movie", lib_id);
    movie.path = Some(format!("/tmp/scrapelib_{suffix}/ScrapeMovie.mkv"));
    movie.production_year = Some(2026);
    let item_id = items::insert(&pool, &movie).await.unwrap();
    let entity_id = items::entity_id_for_version(&pool, item_id)
        .await
        .unwrap()
        .unwrap();

    let (queued, _) = scrape_tracking::enqueue_scan_scrapes(
        &pool,
        &[ScrapeQueueItem {
            item_id,
            library_id: lib_id,
            item_type: "Movie".into(),
            name: movie.name.clone(),
            production_year: Some(2026),
            media_path: None,
            observed_version_path: None,
            nfo_path: Some("/tmp/movie.nfo".into()),
            image_paths: vec!["/tmp/poster.jpg".into()],
            force_title_search: false,
            is_new: true,
            ..Default::default()
        }],
    )
    .await
    .unwrap();
    assert_eq!(queued, 1);
    // Re-enqueue with force_title_search=true, is_new=false -> must OR both flags to true
    scrape_tracking::enqueue_scan_scrapes(
        &pool,
        &[ScrapeQueueItem {
            item_id,
            library_id: lib_id,
            item_type: "Movie".into(),
            name: movie.name.clone(),
            production_year: Some(2026),
            media_path: None,
            observed_version_path: None,
            nfo_path: None,
            image_paths: vec![],
            force_title_search: true,
            is_new: false,
            ..Default::default()
        }],
    )
    .await
    .unwrap();

    assert!(scrape_tracking::scrape_counts(&pool, None).await.unwrap().0 >= 1);
    assert!(
        scrape_tracking::next_due_delay_secs(&pool)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        scrape_tracking::scrape_queue_item_due(&pool, item_id)
            .await
            .unwrap()
    );

    let due_items = scrape_tracking::list_resume_candidates(&pool, 100, &[], &[])
        .await
        .unwrap();
    assert!(due_items.iter().any(|i| i.item_id == item_id));
    let (due_entry, due_snapshot) =
        scrape_tracking::due_scrape_queue_item_with_snapshot(&pool, item_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(due_entry.media_path, movie.path);
    assert!(due_entry.force_title_search);
    assert!(due_entry.is_new);
    assert!(
        scrape_tracking::list_resume_candidates(&pool, 100, &[lib_id], &[])
            .await
            .unwrap()
            .iter()
            .all(|i| i.item_id != item_id)
    );

    scrape_tracking::settle_scrape_attempt(
        &pool,
        item_id,
        ScrapeResult::RetryableFailure("https://u:secret@example.org/?api_key=12345 failed"),
        None,
        &scrape_tracking::QueueSettlement::Queued(Some(due_snapshot)),
    )
    .await
    .unwrap();
    assert!(!scrape_tracking::can_catch_up(&pool, item_id).await.unwrap());
    assert!(
        !scrape_tracking::scrape_queue_item_due(&pool, item_id)
            .await
            .unwrap()
    );
    let states = scrape_tracking::get_entity_scrape_states(&pool, &[entity_id])
        .await
        .unwrap();
    let st = states.get(&entity_id).unwrap();
    assert_eq!(st.status.as_deref(), Some("failed"));
    assert!(!st.error.as_deref().unwrap_or_default().contains("12345"));
    let (q_cnt, fail_cnt, no_match_cnt) = scrape_tracking::scrape_counts(&pool, Some(lib_id))
        .await
        .unwrap();
    assert_eq!((q_cnt, fail_cnt, no_match_cnt), (1, 1, 0));

    assert_eq!(
        scrape_tracking::retry_failed_scrapes(&pool, Some(lib_id), Some("failed"))
            .await
            .unwrap(),
        1
    );
    // Pending scrape queue work takes precedence over catch-up until settled.
    assert!(!scrape_tracking::can_catch_up(&pool, item_id).await.unwrap());
    assert!(
        scrape_tracking::scrape_queue_item_due(&pool, item_id)
            .await
            .unwrap()
    );

    let retried_snapshot = scrape_tracking::queue_row_snapshot(&pool, item_id)
        .await
        .unwrap();
    scrape_tracking::settle_scrape_attempt(
        &pool,
        item_id,
        ScrapeResult::Ok,
        None,
        &scrape_tracking::QueueSettlement::Queued(retried_snapshot),
    )
    .await
    .unwrap();
    assert!(scrape_tracking::can_catch_up(&pool, item_id).await.unwrap());
    assert!(
        !scrape_tracking::scrape_queue_item_due(&pool, item_id)
            .await
            .unwrap()
    );

    // 3. activity lifecycle
    let uid = users::insert(
        &pool,
        &format!("act_u_{suffix}"),
        "hash",
        &json!({"IsAdministrator": false}),
        &json!({}),
    )
    .await
    .unwrap();
    let act1 = activity::insert(
        &pool,
        &format!("Login_{suffix}"),
        "AuthenticationSucceeded",
        Some(uid),
        None,
        "Info",
        Some("short"),
        Some("overview"),
    )
    .await
    .unwrap();
    users::delete(&pool, uid).await.unwrap();
    let act2 = {
        let tx = emby_db::begin_tx(&pool).await.unwrap();
        let id = activity::insert_deleted_user_tx(
            &tx,
            uid,
            &format!("Deleted_{suffix}"),
            "Account deleted",
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        id
    };

    let (entries, total) = activity::get_entries(
        &pool,
        0,
        Some(50),
        Some(Utc::now() - Duration::minutes(5)),
        true,
    )
    .await
    .unwrap();
    assert!(total >= 2);
    let e1 = entries.iter().find(|e| e.id == act1).unwrap();
    let e2 = entries.iter().find(|e| e.id == act2).unwrap();
    assert!(e1.activity_user_id.is_some());
    assert_eq!(e1.activity_user_id, e2.activity_user_id);
    assert_eq!(e2.user_id, None);

    let (_unbounded, zero_total) = activity::get_entries(&pool, 0, None, None, false)
        .await
        .unwrap();
    assert_eq!(zero_total, 0);

    let _ =
        activity::delete_older_than_batched(&pool, Utc::now() - Duration::days(3650), 100, None)
            .await
            .unwrap();
    let _ = activity::should_run_lock_free_maintenance_op(
        &pool,
        LockFreeMaintenanceOp::AnalyzeActivityLog,
    )
    .await
    .unwrap();
    let mut pass = activity::MaintenancePass::open(&pool).await.unwrap();
    let plan = pass
        .plan(&[LockFreeMaintenanceOp::VacuumAnalyzeActivityLog])
        .await
        .unwrap();
    assert!(
        pass.execute(&plan, LockFreeMaintenanceOp::VacuumAnalyzeActivityLog)
            .await
            .unwrap()
    );
    drop(pass);

    let _ = libraries::delete(&pool, lib_id).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn scrobble_concurrent_overlapping_batches_do_not_deadlock() {
    use std::sync::Arc;
    use tokio::sync::Barrier;

    use emby_db::repo::{
        items, libraries,
        scrobble::{
            self, BindingWriteError, RemoteBatch, RemoteResumeUpdate, RemoteUnwatchedUpdate,
            RemoteWatchedUpdate, ScrobbleAccountOptionsUpdate,
        },
        users,
    };

    let _app = crate::common::TestApp::spawn().await;
    let pool = crate::common::test_pool_with_size(8).await;
    let suffix = Uuid::new_v4().simple().to_string();

    let uid = users::insert(
        &pool,
        &format!("scrob_u_{suffix}"),
        "hash",
        &json!({"IsAdministrator": false}),
        &json!({}),
    )
    .await
    .unwrap();
    let lib_id = libraries::insert(
        &pool,
        &format!("ScrobLib_{suffix}"),
        "movies",
        &json!([format!("/tmp/scroblib_{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();

    let mut movies: Vec<(i64, i64)> = Vec::with_capacity(6);
    for idx in 0..6 {
        let mut ins =
            crate::common::empty_media_insert(format!("ScrobFilm_{idx}_{suffix}"), "Movie", lib_id);
        ins.path = Some(format!("/tmp/scroblib_{suffix}/Film_{idx}.mkv"));
        ins.production_year = Some(2020 + idx);
        ins.run_time_ticks = Some(72_000_000_000);
        ins.provider_ids = json!({"Tmdb": format!("88{idx}_{suffix}")});
        let vid = items::insert(&pool, &ins).await.unwrap();
        movies.push((vid, 0));
    }

    let targets =
        scrobble::resolve_media_targets(&pool, &movies.iter().map(|(v, _)| *v).collect::<Vec<_>>())
            .await
            .unwrap();
    assert_eq!(targets.len(), 6);
    for (vid, key_slot) in &mut movies {
        *key_slot = targets
            .iter()
            .find(|t| t.version_id == *vid)
            .unwrap()
            .content_id;
    }

    // Initial connect + conflict re-upsert bumps binding_version and rejects stale writes.
    let exp = Utc::now() + Duration::hours(2);
    let acc1 = scrobble::upsert_tokens(&pool, uid, "trakt", Some("alice"), "acc_1", "ref_1", exp)
        .await
        .unwrap();
    let acc2 = scrobble::upsert_tokens(
        &pool,
        uid,
        "trakt",
        Some("alice_rebound"),
        "acc_2",
        "ref_2",
        exp,
    )
    .await
    .unwrap();
    assert!(acc2.binding_version > acc1.binding_version);
    assert!(matches!(
        scrobble::update_tokens_if_refresh_matches(
            &pool,
            uid,
            "trakt",
            acc1.binding_version,
            "ref_2",
            "acc_stale",
            "ref_stale",
            exp,
        )
        .await,
        Err(BindingWriteError::StaleBinding)
    ));

    scrobble::update_tokens_if_refresh_matches(
        &pool,
        uid,
        "trakt",
        acc2.binding_version,
        "ref_2",
        "acc_3",
        "ref_3",
        exp,
    )
    .await
    .unwrap();
    let rotated = scrobble::get(&pool, uid, "trakt").await.unwrap().unwrap();
    assert_eq!(rotated.binding_version, acc2.binding_version);
    assert_eq!(rotated.access_token, "acc_3");

    let opted = scrobble::update_options(
        &pool,
        uid,
        "trakt",
        rotated.binding_version,
        &ScrobbleAccountOptionsUpdate {
            enabled: true,
            scrobble_enabled: true,
            sync_manual_playstate: true,
            sync_favorites: true,
            sync_collection: true,
            import_watched_enabled: true,
            import_playback_progress: true,
            skip_unwatched_import: false,
            excluded_library_ids: vec![],
        },
    )
    .await
    .unwrap();
    let bv = opted.binding_version;

    // A replay within the same microsecond must not advance the local pause,
    // even when timestamp text would have rounded up to the next microsecond.
    let base_time = chrono::DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap()
        - Duration::hours(1);
    for (nanos, expected) in [(0, 1), (999, 0)] {
        let pause = RemoteResumeUpdate {
            version_id: movies[0].0,
            expected_content_id: movies[0].1,
            position_ticks: 1_000_000,
            paused_at: base_time - Duration::minutes(1) + Duration::nanoseconds(nanos),
        };
        let applied =
            scrobble::apply_remote_batch(&pool, uid, "trakt", bv, RemoteBatch::Resume(&[pause]))
                .await
                .unwrap();
        assert_eq!(applied, expected);
    }

    // 8 stress rounds of overlapping watched (ascending) vs resume (descending) batches.
    for round in 0..8_i64 {
        let barrier = Arc::new(Barrier::new(2));
        let ts_resume = base_time + Duration::minutes(round * 2);
        let ts_watch = base_time + Duration::minutes(round * 2 + 1) + Duration::nanoseconds(999);

        let asc_watched: Vec<RemoteWatchedUpdate> = movies
            .iter()
            .map(|(vid, udk)| RemoteWatchedUpdate {
                version_id: *vid,
                expected_content_id: *udk,
                watched_at: Some(ts_watch),
                plays: (round as i32) + 1,
            })
            .collect();
        let desc_resume: Vec<RemoteResumeUpdate> = movies
            .iter()
            .rev()
            .map(|(vid, udk)| RemoteResumeUpdate {
                version_id: *vid,
                expected_content_id: *udk,
                position_ticks: 12_000_000_000 + round * 1_000_000,
                paused_at: ts_resume,
            })
            .collect();

        let pool_a = pool.clone();
        let bar_a = Arc::clone(&barrier);
        let task_a = tokio::spawn(async move {
            bar_a.wait().await;
            scrobble::apply_remote_batch(
                &pool_a,
                uid,
                "trakt",
                bv,
                RemoteBatch::Watched(&asc_watched),
            )
            .await
        });

        let pool_b = pool.clone();
        let bar_b = Arc::clone(&barrier);
        let task_b = tokio::spawn(async move {
            bar_b.wait().await;
            scrobble::apply_remote_batch(
                &pool_b,
                uid,
                "trakt",
                bv,
                RemoteBatch::Resume(&desc_resume),
            )
            .await
        });

        let (res_a, res_b) = tokio::join!(task_a, task_b);
        res_a.unwrap().expect("watched batch must not deadlock");
        res_b.unwrap().expect("resume batch must not deadlock");
    }

    let synced_movies = scrobble::list_syncable_movies(
        &pool,
        uid,
        &[lib_id],
        Default::default(),
        scrobble::SyncScope::All,
    )
    .await
    .unwrap();
    assert_eq!(synced_movies.len(), 6);
    assert!(synced_movies.iter().all(|m| m.played && m.play_count == 8));
    assert!(
        synced_movies
            .iter()
            .all(|m| m.last_played_date == Some(base_time + Duration::minutes(15)))
    );

    // Verify unwatched reversal on first movie when observed timestamps match.
    let first_synced = &synced_movies[0];
    let unwatched_applied = scrobble::apply_remote_batch(
        &pool,
        uid,
        "trakt",
        bv,
        RemoteBatch::Unwatched(&[RemoteUnwatchedUpdate {
            version_id: first_synced.version_id,
            expected_content_id: first_synced.content_id,
            observed_updated_at: first_synced.playback_position_updated_at,
            observed_last_played_at: first_synced.last_played_date,
        }]),
    )
    .await
    .unwrap();
    assert_eq!(unwatched_applied, 1);

    scrobble::update_sync_state(
        &pool,
        uid,
        "trakt",
        bv,
        &json!({"movies": "ok"}),
        &json!({"etag": "v1"}),
        Utc::now(),
        None,
    )
    .await
    .unwrap();
    assert!(
        scrobble::list_active_user_ids(&pool, "trakt")
            .await
            .unwrap()
            .contains(&uid)
    );
    assert!(
        !scrobble::list_active_user_ids(&pool, "ducklog")
            .await
            .unwrap()
            .contains(&uid)
    );
    let eligible = async || {
        scrobble::library_import_bindings(&pool)
            .await
            .unwrap()
            .contains(&(uid, "trakt".into(), bv))
    };
    assert!(eligible().await);
    let policies = scrobble::delivery_policies(&pool, Some(uid)).await.unwrap();
    assert_eq!(policies.len(), 1);
    assert_eq!(policies[0].binding_version, bv);
    assert!(policies[0].sync_favorites);
    scrobble::disable_with_error(&pool, uid, "trakt", bv, "ref_3", "invalid_grant")
        .await
        .unwrap();
    assert!(!eligible().await);
    assert!(
        scrobble::delivery_policies(&pool, Some(uid))
            .await
            .unwrap()
            .is_empty()
    );
    let revoked = scrobble::delete_returning_token(&pool, uid, "trakt")
        .await
        .unwrap();
    assert_eq!(revoked.as_deref(), Some("acc_3"));

    let _ = libraries::delete(&pool, lib_id).await;
    let _ = users::delete(&pool, uid).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn seaorm_sqlstate_visibility_policy_and_udk_locked_orm_contracts() {
    use emby_db::error::DbError;
    use emby_db::repo::{
        activity, api_keys, items, libraries, scrobble,
        user_data_key::{
            ResolvedMediaRef, resolve_media_refs_locked_in_tx,
            resolve_single_version_content_id_locked_in_tx,
        },
        users,
    };

    let _app = crate::common::TestApp::spawn().await;
    let pool = crate::common::test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    // 1. Live PG19 SQLSTATE 23505 (unique_violation) and 23503 (foreign_key_violation)
    //    must survive translation through the repository error boundary.
    let dup_key = format!("sqlstate_dup_{suffix}");
    api_keys::insert(&pool, &dup_key, "App", "1.0", "d1", 1, "Dev", "127.0.0.1")
        .await
        .unwrap();
    let dup_err = api_keys::insert(&pool, &dup_key, "App", "1.0", "d1", 1, "Dev", "127.0.0.1")
        .await
        .unwrap_err();
    assert_eq!(dup_err.sqlstate_code().as_deref(), Some("23505"));
    assert!(matches!(dup_err, DbError::Driver(_)));
    assert!(!dup_err.is_retryable_db_error());
    let _ = api_keys::delete_by_key(&pool, &dup_key).await;

    let fk_err = activity::insert(
        &pool,
        "FK check",
        "Test",
        Some(Uuid::new_v4()),
        None,
        "Info",
        None,
        None,
    )
    .await
    .unwrap_err();
    assert_eq!(fk_err.sqlstate_code().as_deref(), Some("23503"));
    assert!(matches!(fk_err, DbError::Driver(_)));
    assert!(!fk_err.is_retryable_db_error());

    // 2. `seaorm_visibility_condition`: parental_rating_limit (including Series->Episode inheritance)
    //    and `policy_tags` (`inclusive` partial-GIN `?|` & `exclusive` `NOT (... ?|)`).
    let uid = users::insert(
        &pool,
        &format!("vis_u_{suffix}"),
        "hash",
        &json!({"IsAdministrator": false}),
        &json!({}),
    )
    .await
    .unwrap();
    let lib_id = libraries::insert(
        &pool,
        &format!("VisLib_{suffix}"),
        "mixed",
        &json!([format!("/tmp/vislib_{suffix}")]),
        &json!({}),
    )
    .await
    .unwrap();

    let tmdb_pg = format!("9101_{suffix}");
    let mut pg_movie =
        crate::common::empty_media_insert(format!("PgAnime_{suffix}"), "Movie", lib_id);
    pg_movie.official_rating = Some("PG".into()); // rating value = 5
    pg_movie.tags = json!(["Anime", "Family"]);
    pg_movie.provider_ids = json!({"Tmdb": tmdb_pg});
    pg_movie.path = Some(format!("/tmp/vislib_{suffix}/pg.mkv"));
    let (pg_vid, _) = items::insert_migrated_item(&pool, &pg_movie).await.unwrap();

    let tmdb_r = format!("9102_{suffix}");
    let mut r_movie =
        crate::common::empty_media_insert(format!("RThriller_{suffix}"), "Movie", lib_id);
    r_movie.official_rating = Some("R".into()); // rating value = 9
    r_movie.tags = json!(["Thriller"]);
    r_movie.provider_ids = json!({"Tmdb": tmdb_r});
    r_movie.path = Some(format!("/tmp/vislib_{suffix}/r.mkv"));
    let (r_vid, _) = items::insert_migrated_item(&pool, &r_movie).await.unwrap();

    let tmdb_series = format!("9103_{suffix}");
    let mut series =
        crate::common::empty_media_insert(format!("Tv14Show_{suffix}"), "Series", lib_id);
    series.is_folder = true;
    series.official_rating = Some("TV-14".into()); // rating value = 8
    series.provider_ids = json!({"Tmdb": tmdb_series});
    series.path = Some(format!("/tmp/vislib_{suffix}/Show"));
    let (series_vid, _) = items::insert_migrated_item(&pool, &series).await.unwrap();

    let mut ep = crate::common::empty_media_insert(format!("Ep1_{suffix}"), "Episode", lib_id);
    ep.series_id = Some(series_vid);
    ep.parent_id = Some(series_vid);
    ep.parent_index_number = Some(1);
    ep.index_number = Some(2);
    ep.official_rating = None; // inherits TV-14 (8) from parent Series
    ep.tags = json!(["Anime"]);
    ep.path = Some(format!("/tmp/vislib_{suffix}/Show/S01E02.mkv"));
    let (ep_vid, _) = items::insert_migrated_item(&pool, &ep).await.unwrap();

    assert!(
        scrobble::list_syncable_movies(
            &pool,
            uid,
            &[lib_id],
            emby_db::repo::VisibilityPolicy {
                parental_rating_limit: Some(-1),
                ..Default::default()
            },
            scrobble::SyncScope::All
        )
        .await
        .unwrap()
        .is_empty()
    );
    let pg_only = scrobble::list_syncable_movies(
        &pool,
        uid,
        &[lib_id],
        emby_db::repo::VisibilityPolicy {
            parental_rating_limit: Some(5),
            ..Default::default()
        },
        scrobble::SyncScope::All,
    )
    .await
    .unwrap();
    assert_eq!(
        pg_only.iter().map(|m| m.version_id).collect::<Vec<_>>(),
        vec![pg_vid]
    );
    assert!(
        scrobble::list_syncable_episodes(
            &pool,
            uid,
            &[lib_id],
            emby_db::repo::VisibilityPolicy {
                parental_rating_limit: Some(5),
                ..Default::default()
            },
            scrobble::SyncScope::All
        )
        .await
        .unwrap()
        .is_empty()
    );
    let ep_allowed = scrobble::list_syncable_episodes(
        &pool,
        uid,
        &[lib_id],
        emby_db::repo::VisibilityPolicy {
            parental_rating_limit: Some(8),
            ..Default::default()
        },
        scrobble::SyncScope::All,
    )
    .await
    .unwrap();
    assert_eq!(
        ep_allowed.iter().map(|e| e.version_id).collect::<Vec<_>>(),
        vec![ep_vid]
    );

    let anime_tags = vec!["anime".to_string()];
    let inclusive_movies = scrobble::list_syncable_movies(
        &pool,
        uid,
        &[lib_id],
        emby_db::repo::VisibilityPolicy {
            blocked_tags: Some(&anime_tags),
            tag_blocking_mode_inclusive: true,
            ..Default::default()
        },
        scrobble::SyncScope::All,
    )
    .await
    .unwrap();
    assert_eq!(
        inclusive_movies
            .iter()
            .map(|m| m.version_id)
            .collect::<Vec<_>>(),
        vec![pg_vid]
    );
    let exclusive_movies = scrobble::list_syncable_movies(
        &pool,
        uid,
        &[lib_id],
        emby_db::repo::VisibilityPolicy {
            blocked_tags: Some(&anime_tags),
            tag_blocking_mode_inclusive: false,
            ..Default::default()
        },
        scrobble::SyncScope::All,
    )
    .await
    .unwrap();
    assert_eq!(
        exclusive_movies
            .iter()
            .map(|m| m.version_id)
            .collect::<Vec<_>>(),
        vec![r_vid]
    );

    // 3. `resolve_single_version_content_id_locked_in_tx` & `resolve_media_refs_locked_in_tx`
    //    Use separate transactions so Tier 1d advisory locks inside `resolve_media_refs_locked_in_tx`
    //    always precede Tier 2a/2c version/entity locks per the global lock hierarchy.
    let tx_pg = emby_db::begin_tx(&pool).await.unwrap();
    let pg_udk = resolve_single_version_content_id_locked_in_tx(&tx_pg, pg_vid)
        .await
        .unwrap()
        .unwrap();
    tx_pg.commit().await.unwrap();

    let tx_ep = emby_db::begin_tx(&pool).await.unwrap();
    let ep_udk = resolve_single_version_content_id_locked_in_tx(&tx_ep, ep_vid)
        .await
        .unwrap()
        .unwrap();
    tx_ep.commit().await.unwrap();

    let deferred_unlanded_key = format!("movie:tmdb:unlanded_{suffix}");
    let refs = vec![
        ResolvedMediaRef::local(r_vid),
        ResolvedMediaRef::DeferredProviderKey {
            canonical_key: format!("movie:tmdb:{}", tmdb_pg.to_lowercase()),
            media_type: "Movie".into(),
            lookup_providers: vec![("tmdb".into(), tmdb_pg.to_lowercase())],
            item_providers: vec![("tmdb".into(), tmdb_pg.to_lowercase())],
            parent_index_number: None,
            index_number: None,
            index_number_end: None,
        },
        ResolvedMediaRef::DeferredProviderKey {
            canonical_key: format!("episode:tmdb:{}:s1:e2", tmdb_series.to_lowercase()),
            media_type: "Episode".into(),
            lookup_providers: vec![("tmdb".into(), tmdb_series.to_lowercase())],
            item_providers: vec![],
            parent_index_number: Some(1),
            index_number: Some(2),
            index_number_end: None,
        },
        ResolvedMediaRef::DeferredProviderKey {
            canonical_key: deferred_unlanded_key.clone(),
            media_type: "Movie".into(),
            lookup_providers: vec![("tmdb".into(), format!("unlanded_{suffix}"))],
            item_providers: vec![("tmdb".into(), format!("unlanded_{suffix}"))],
            parent_index_number: None,
            index_number: None,
            index_number_end: None,
        },
    ];
    let tx_batch = emby_db::begin_tx(&pool).await.unwrap();
    let resolved = resolve_media_refs_locked_in_tx(&tx_batch, &refs)
        .await
        .unwrap();
    assert_eq!(resolved.len(), 4);
    assert!(!resolved[0].as_ref().unwrap().is_deferred);
    assert_eq!(resolved[1].as_ref().unwrap().content_id, pg_udk);
    assert!(!resolved[1].as_ref().unwrap().is_deferred);
    assert_eq!(resolved[2].as_ref().unwrap().content_id, ep_udk);
    assert!(!resolved[2].as_ref().unwrap().is_deferred);
    tx_batch.commit().await.unwrap();
    assert_eq!(
        resolved[3].as_ref().unwrap().content_id,
        crate::common::content_for_alias(&pool, &deferred_unlanded_key).await
    );
    assert!(resolved[3].as_ref().unwrap().is_deferred);

    let _ = libraries::delete(&pool, lib_id).await;
    let _ = users::delete(&pool, uid).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn udk_seaorm_migration_targets_content_key_merge_and_reidentify_vs_enrich()
-> anyhow::Result<()> {
    use crate::common::{empty_media_insert, insert_test_library, test_pool};
    use emby_db::repo::{
        items, libraries, playstate,
        user_data_key::{
            ResolvedMediaRef, migration_targets_for_versions, resolve_media_refs_locked_in_tx,
        },
        users,
    };

    let pool = test_pool().await;
    let name = format!("udk-{}", Uuid::new_v4());
    let user = users::insert(&pool, &name, "", &json!({}), &json!({})).await?;
    let library = insert_test_library(&pool, &name, "mixed").await;
    let mut movie = empty_media_insert("Film".into(), "Movie", library);
    movie.path = Some(format!("/tmp/{name}/film.mkv"));
    movie.provider_ids = json!({"Imdb": name});
    let film = items::insert(&pool, &movie).await?;
    let mut series = empty_media_insert("Show".into(), "Series", library);
    series.path = Some(format!("/tmp/{name}/show"));
    series.is_folder = true;
    series.provider_ids = json!({"Tmdb": name});
    let show = items::insert(&pool, &series).await?;
    let mut season = empty_media_insert("Season 2".into(), "Season", library);
    season.path = Some(format!("/tmp/{name}/show/S02"));
    season.is_folder = true;
    season.parent_id = Some(show);
    season.series_id = Some(show);
    season.index_number = Some(2);
    let season_id = items::insert(&pool, &season).await?;
    let mut episode = empty_media_insert("Episode 3".into(), "Episode", library);
    episode.path = Some(format!("/tmp/{name}/show/S02/E03.mkv"));
    episode.parent_id = Some(season_id);
    episode.series_id = Some(show);
    episode.parent_index_number = Some(2);
    episode.index_number = Some(3);
    let ep = items::insert(&pool, &episode).await?;

    assert!(migration_targets_for_versions(&pool, &[]).await?.is_empty());
    let targets =
        migration_targets_for_versions(&pool, &[film, show, season_id, ep, ep, -1]).await?;
    assert_eq!(targets.len(), 4);
    let expected = [
        (film, format!("movie:imdb:{name}")),
        (show, format!("series:tmdb:{name}")),
        (season_id, format!("season:tmdb:{name}:s2")),
        (ep, format!("episode:tmdb:{name}:s2:e3")),
    ];
    for (id, key) in &expected {
        assert_eq!(targets[id].version_id, *id);
        assert_eq!(
            targets[id].content_id,
            crate::common::content_for_alias(&pool, key).await
        );
    }
    // Locked validation also checks the captured parent key and provider IDs.
    let child_ref = |id, kind: &str, parent, index| {
        ResolvedMediaRef::local_target(
            targets[&id].clone(),
            kind.into(),
            vec![],
            vec![("tmdb".into(), name.clone())],
            parent,
            Some(index),
            None,
        )
    };
    let refs = [
        child_ref(season_id, "Season", None, 2),
        child_ref(ep, "Episode", Some(2), 3),
    ];
    let tx = emby_db::begin_tx(&pool).await?;
    let resolved = resolve_media_refs_locked_in_tx(&tx, &refs).await?;
    tx.commit().await?;
    assert_eq!(
        resolved[0].as_ref().unwrap().content_id,
        targets[&season_id].content_id
    );
    assert_eq!(
        resolved[1].as_ref().unwrap().content_id,
        targets[&ep].content_id
    );

    let film_key = targets[&film].content_id;
    check_udk_merge(&pool, user, film_key, ep, targets[&ep].content_id).await?;

    // Enrich an IMDb-only identity, then replace it with an unrelated work.
    let update = async |tmdb: &str, replace_provider_ids| {
        items::update_metadata(
            &pool,
            film,
            &items::MediaItemUpdate {
                provider_ids: Some(json!({"Tmdb": tmdb})),
                replace_provider_ids,
                ..Default::default()
            },
        )
        .await
    };
    update(&name, false).await?;
    let enriched = playstate::get(&pool, user, film).await?.unwrap();
    assert_eq!(
        enriched.content_id,
        crate::common::content_for_alias(&pool, &format!("movie:tmdb:{name}")).await
    );
    assert!(enriched.is_favorite);
    assert_eq!(enriched.play_count, 7);
    update(&format!("other-{name}"), true).await?;
    assert!(playstate::get(&pool, user, film).await?.is_none());
    let preserved: Vec<i64> = sqlx::query_scalar(
        "SELECT content_id FROM user_item_data WHERE user_id = $1 AND is_favorite",
    )
    .bind(user)
    .fetch_all(&pool)
    .await?;
    assert_eq!(preserved, [enriched.content_id]);

    // A manually absorbed, provisional secondary contributes its own state.
    let mut copy = empty_media_insert("Other copy".into(), "Movie", library);
    copy.path = Some(format!("/tmp/{name}/copy.mkv"));
    let secondary = items::insert(&pool, &copy).await?;
    playstate::mark_played(&pool, user, secondary, Utc::now()).await?;
    assert!(matches!(
        items::merge_versions_into_primary(&pool, film, &[secondary]).await?,
        items::MergeVersionsResult::Merged(_)
    ));
    let absorbed = playstate::get(&pool, user, film).await?.unwrap();
    assert_eq!(
        absorbed.content_id,
        crate::common::content_for_alias(&pool, &format!("movie:tmdb:other-{name}")).await
    );
    assert!(absorbed.played && !absorbed.is_favorite);

    libraries::delete(&pool, library).await?;
    users::delete(&pool, user).await?;
    Ok(())
}

async fn check_udk_merge(
    pool: &sqlx::PgPool,
    user: Uuid,
    film_key: i64,
    episode: i64,
    episode_key: i64,
) -> anyhow::Result<()> {
    use emby_db::repo::{collections, playlists, playstate, user_data_key::merge_content_keys};

    let first = crate::common::detached_content(pool, "Movie").await;
    let second = crate::common::detached_content(pool, "Movie").await;
    let reset = crate::common::detached_content(pool, "Episode").await;
    let title = format!("first-{user}");
    let recent = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    sqlx::query(
        "INSERT INTO user_item_data
            (user_id, content_id, play_count, is_favorite, played, last_played_date)
         VALUES ($1, $2, 7, true, true, $6::timestamptz - interval '2 days'),
                ($1, $3, 2, false, true, $6),
                ($1, $4, 3, false, true, $6 - interval '1 day'),
                ($1, $5, 9, false, true, $6)",
    )
    .bind(user)
    .bind(first)
    .bind(second)
    .bind(film_key)
    .bind(reset)
    .bind(recent)
    .execute(pool)
    .await?;
    playstate::mark_unplayed(pool, user, episode).await?;
    let collection = collections::insert(pool, &title, Some(user), false).await?;
    sqlx::query(
        "INSERT INTO collection_items (collection_id, content_id, sort_order)
         VALUES ($1, $2, 5), ($1, $3, 1), ($1, $4, 3)",
    )
    .bind(collection)
    .bind(first)
    .bind(second)
    .bind(film_key)
    .execute(pool)
    .await?;
    let playlist = playlists::insert(pool, &title, user, None).await?;
    sqlx::query(
        "INSERT INTO playlist_items (playlist_id, entry_id, content_id)
         VALUES ($1, 20, $2), ($1, 10, $3), ($1, 30, $2)",
    )
    .bind(playlist)
    .bind(first)
    .bind(second)
    .execute(pool)
    .await?;

    // Pause on the last parent. Both parents must exclude SHARE but allow KEY SHARE.
    let mut gate = pool.begin().await?;
    let blocker =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM playlists WHERE id = $1 FOR SHARE")
            .bind(playlist)
            .fetch_one(&mut *gate)
            .await?;
    let old = [first, second, reset];
    let new = [film_key, film_key, episode_key];
    let (merged, checked) = tokio::join!(merge_content_keys(pool, &old, &new), async {
        let (_, query) = crate::common::wait_for_blocked_query(&mut gate, blocker).await?;
        assert!(
            query.contains("playlists") && query.contains("FOR NO KEY UPDATE"),
            "{query}"
        );
        let locks: (bool, bool, bool) = sqlx::query_as(
            "SELECT EXISTS (SELECT FROM users WHERE id = $1 FOR UPDATE SKIP LOCKED),
                    EXISTS (SELECT FROM collections WHERE id = $2 FOR SHARE SKIP LOCKED),
                    EXISTS (SELECT FROM collections WHERE id = $2 FOR KEY SHARE SKIP LOCKED)",
        )
        .bind(user)
        .bind(collection)
        .fetch_one(&mut *gate)
        .await?;
        assert_eq!(locks, (false, false, true));
        gate.rollback().await?;
        anyhow::Ok(())
    });
    merged?;
    checked?;

    // A live key cannot be absorbed. An overlapping chain is ambiguous.
    merge_content_keys(pool, &[film_key], &[episode_key]).await?;
    assert!(matches!(
        merge_content_keys(pool, &[first, film_key], &[film_key, episode_key]).await,
        Err(emby_db::DbError::Conflict(_))
    ));
    type WatchState = (i64, i32, bool, bool, Option<chrono::DateTime<Utc>>);
    let state: Vec<WatchState> = sqlx::query_as(
        "SELECT content_id, play_count, is_favorite, played, last_played_date
         FROM user_item_data WHERE user_id = $1 ORDER BY play_count",
    )
    .bind(user)
    .fetch_all(pool)
    .await?;
    assert_eq!(
        state,
        [
            (episode_key, 0, false, false, None),
            (film_key, 7, true, true, Some(recent)),
        ]
    );
    let items: Vec<(i64, i32)> = sqlx::query_as(
        "SELECT content_id, sort_order FROM collection_items WHERE collection_id = $1",
    )
    .bind(collection)
    .fetch_all(pool)
    .await?;
    assert_eq!(items, [(film_key, 1)]);
    let entries: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT entry_id, content_id FROM playlist_items WHERE playlist_id = $1 ORDER BY entry_id",
    )
    .bind(playlist)
    .fetch_all(pool)
    .await?;
    assert_eq!(entries, [10, 20, 30].map(|id| (id, film_key)));
    Ok(())
}
