//! Sessions、PlaystateService、Auth/Keys 端点集成测试

use crate::common::{TestApp, emby_auth_header, test_pool};
use emby_db::repo::items::{self, MediaItemInsert};
use serde_json::{Value, json};
use uuid::Uuid;

// ── Sessions ─────────────────────────────────────────────────────────────────

/// GET /Sessions — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_get_sessions_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Sessions").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

/// GET /Sessions/PlayQueue — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_get_play_queue_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Sessions/PlayQueue").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

/// POST /Sessions/Capabilities — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_update_capabilities_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Sessions/Capabilities")
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// POST /Sessions/Capabilities/Full — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_update_full_capabilities_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Sessions/Capabilities/Full")
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// POST /Sessions/Playing — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_report_playback_started_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Sessions/Playing")
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// POST /Sessions/Playing/Progress — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_report_playback_progress_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Sessions/Playing/Progress")
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// POST /Sessions/Playing/Ping — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_ping_playback_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Sessions/Playing/Ping")
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// POST /Sessions/Playing/Stopped — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_report_playback_stopped_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Sessions/Playing/Stopped")
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// Hills sends a decimal Emby ItemId in a JSON-shaped body without declaring
/// application/json, and may rely on Stopped as the only durable resume write.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn hills_numeric_playback_stop_persists_resume_position() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;

    let user_id = Uuid::new_v4();
    let token = Uuid::new_v4().simple().to_string();
    sqlx::query(
        r#"INSERT INTO users (id, name, password_hash, policy)
           VALUES ($1, $2, 'unused', '{"IsAdministrator":true}'::jsonb)"#,
    )
    .bind(user_id)
    .bind(format!("Hills resume {user_id}"))
    .execute(&pool)
    .await
    .expect("Cannot create test user");
    let library_id: i64 =
        sqlx::query_scalar("INSERT INTO libraries (name, type) VALUES ($1, 'movies') RETURNING id")
            .bind(format!("Hills resume {user_id}"))
            .fetch_one(&pool)
            .await
            .expect("Cannot create test library");
    sqlx::query("INSERT INTO api_keys (key, name, user_id) VALUES ($1, 'Hills test', $2)")
        .bind(&token)
        .bind(user_id)
        .execute(&pool)
        .await
        .expect("Cannot create test API key");

    let item_id = items::insert(
        &pool,
        &MediaItemInsert {
            name: "Hills resume movie".into(),
            item_type: "Movie".into(),
            library_id,
            path: Some(format!("/media/{library_id}.mkv")),
            run_time_ticks: Some(36_000_000_000),
            provider_ids: json!({}),
            people: json!([]),
            genres: json!([]),
            studios: json!([]),
            tags: json!([]),
            chapters: json!([]),
            external_urls: json!([]),
            remote_trailers: json!([]),
            locked_fields: json!([]),
            extra_data: json!({}),
            media_sources: json!([]),
            media_streams: json!([]),
            ..Default::default()
        },
    )
    .await
    .expect("Cannot create test movie");
    let public_id = item_id;
    let auth = emby_auth_header(&token);

    let start = app
        .client
        .post(format!(
            "{}/emby/Sessions/Playing?UserId={user_id}",
            app.base_url
        ))
        .header("X-Emby-Authorization", &auth)
        // Deliberately omit Content-Type to match Hills.
        .body(json!({ "ItemId": public_id, "PositionTicks": 0 }).to_string())
        .send()
        .await
        .expect("Playback start request failed");
    assert_eq!(start.status(), 204);

    let started_state = emby_db::repo::playstate::get(&pool, user_id, item_id)
        .await
        .expect("Cannot query playback start state")
        .expect("Playback start did not create user state");
    assert_eq!(started_state.play_count, 1);
    assert_eq!(started_state.playback_position_ticks, 0);
    assert!(!started_state.played);
    let started_at = started_state
        .last_played_date
        .expect("Playback start did not set LastPlayedDate");

    let session_id: String = sqlx::query_scalar(
        "SELECT id FROM sessions WHERE user_id = $1 ORDER BY last_activity_date DESC LIMIT 1",
    )
    .bind(user_id)
    .fetch_one(&pool)
    .await
    .expect("Cannot find active Hills test session");
    let progress_reported_at = sqlx::query_scalar("SELECT NOW()")
        .fetch_one(&pool)
        .await
        .expect("Cannot read database clock");
    let progress_ticks = 800_000_000_i64;
    let affected = emby_db::repo::playstate::record_playback_progress_batch(
        &pool,
        &[(
            session_id.clone(),
            user_id,
            (item_id, item_id),
            progress_ticks,
            Some(36_000_000_000),
            None,
            progress_reported_at,
        )],
    )
    .await
    .expect("Cannot persist active playback batch");
    assert_eq!(affected, vec![user_id]);
    let progress_state = emby_db::repo::playstate::get(&pool, user_id, item_id)
        .await
        .expect("Cannot query batched resume state")
        .expect("Active progress did not create resume state");
    assert_eq!(progress_state.playback_position_ticks, progress_ticks);
    assert_eq!(progress_state.play_count, 1);
    assert_eq!(progress_state.last_played_date, Some(started_at));

    let position_ticks = 860_000_000_i64;
    let stopped = app
        .client
        .post(format!(
            "{}/emby/Sessions/Playing/Stopped?UserId={user_id}",
            app.base_url
        ))
        .header("X-Emby-Authorization", &auth)
        .body(json!({ "ItemId": public_id, "PositionTicks": position_ticks }).to_string())
        .send()
        .await
        .expect("Playback stop request failed");
    assert_eq!(stopped.status(), 204);

    let state = emby_db::repo::playstate::get(&pool, user_id, item_id)
        .await
        .expect("Cannot query resume state")
        .expect("Playback stop did not create resume state");
    assert_eq!(state.playback_position_ticks, position_ticks);
    assert!(!state.played);

    // A progress heartbeat queued before Stopped must not overwrite the final
    // position after the session's now-playing item has been cleared.
    let delayed_reported_at = sqlx::query_scalar("SELECT NOW()")
        .fetch_one(&pool)
        .await
        .expect("Cannot read database clock");
    let affected = emby_db::repo::playstate::record_playback_progress_batch(
        &pool,
        &[(
            session_id,
            user_id,
            (item_id, item_id),
            120_000_000,
            Some(36_000_000_000),
            None,
            delayed_reported_at,
        )],
    )
    .await
    .expect("Cannot apply delayed progress batch");
    assert!(affected.is_empty());
    let after_delayed = emby_db::repo::playstate::get(&pool, user_id, item_id)
        .await
        .expect("Cannot re-read resume state")
        .expect("Resume state disappeared");
    assert_eq!(after_delayed.playback_position_ticks, position_ticks);

    let resume = app
        .get_auth(
            &format!("/emby/Users/{user_id}/Items/Resume?Limit=10"),
            &token,
        )
        .send()
        .await
        .expect("Resume request failed");
    assert_eq!(resume.status(), 200);
    let resume: Value = resume.json().await.expect("Resume response is not JSON");
    let expected_public_id = public_id.to_string();
    assert_eq!(
        resume["Items"][0]["Id"].as_str(),
        Some(expected_public_id.as_str())
    );
    assert_eq!(
        resume["Items"][0]["UserData"]["PlaybackPositionTicks"].as_i64(),
        Some(position_ticks)
    );

    // A committed change must be observable even without an app-side purge.
    emby_db::repo::playstate::set_hide_from_resume(&pool, user_id, item_id, true)
        .await
        .unwrap();
    let hidden: Value = app
        .get_auth(
            &format!("/emby/Users/{user_id}/Items/Resume?Limit=10"),
            &token,
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hidden["Items"], json!([]));
    assert_eq!(hidden["TotalRecordCount"], 0);

    sqlx::query("DELETE FROM users WHERE id = $1")
        .bind(user_id)
        .execute(&pool)
        .await
        .expect("Cannot remove test user");
    sqlx::query("DELETE FROM libraries WHERE id = $1")
        .bind(library_id)
        .execute(&pool)
        .await
        .expect("Cannot remove test library");
}

/// POST /Sessions/{id}/Command — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_send_session_command_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Sessions/test-session-id/Command")
        .json(&serde_json::json!({ "Name": "Play" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// POST /Sessions/{id}/Message — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_send_session_message_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Sessions/test-session-id/Message")
        .json(&serde_json::json!({ "Text": "Hello" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// POST /Sessions/{id}/Viewing — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_instruct_viewing_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Sessions/test-session-id/Viewing")
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

// ── Auth/Keys ─────────────────────────────────────────────────────────────────

/// GET /Auth/Keys — 需要管理员认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_list_api_keys_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Auth/Keys").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

/// POST /Auth/Keys — 需要管理员认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_create_api_key_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.post("/Auth/Keys").send().await.unwrap();
    assert_eq!(resp.status(), 401);
    assert_api_key_revocation_from_two_devices(&app).await;
}

async fn assert_api_key_revocation_from_two_devices(app: &TestApp) {
    let pool = &app.state.db;
    let suffix = Uuid::new_v4().simple().to_string();
    let (owner, admin, _) = app
        .create_and_login_user(pool, &format!("keys-{suffix}"), true)
        .await;
    let (viewer, guest, _) = app
        .create_and_login_user(pool, &format!("guest-{suffix}"), false)
        .await;
    assert_eq!(
        app.get_auth("/Auth/Keys", &guest)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    for by_id in [false, true] {
        let name = format!("Device-{suffix}-{by_id}");
        let created = app
            .post_auth(&format!("/Auth/Keys?App={name}"), &admin)
            .send()
            .await
            .unwrap();
        assert_eq!(created.status(), 204);
        let page: Value = app
            .get_auth("/Auth/Keys?Limit=5000", &admin)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let rows = page["Items"].as_array().unwrap();
        assert_eq!(page["TotalRecordCount"], rows.len());
        for (query, has_total) in [("Limit=0", true), ("StartIndex=2147483647&Limit=1", false)] {
            let result: Value = app
                .get_auth(&format!("/Auth/Keys?{query}"), &admin)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(result["Items"], json!([]));
            assert_eq!(result["TotalRecordCount"].as_u64().unwrap() > 0, has_total);
        }
        let row = rows.iter().find(|entry| entry["AppName"] == name).unwrap();
        assert_eq!(row["UserId"], 0);
        let key = row["AccessToken"].as_str().unwrap();
        let devices = [format!("pc-{suffix}"), format!("phone-{suffix}")];
        let call = |device: &str| {
            app.get("/Auth/Keys").header("X-Emby-Authorization",
            format!(r#"MediaBrowser Token="{key}", Client="Example", DeviceId="{device}", Device="Test", Version="1.0""#)).send()
        };
        for device in &devices {
            assert_eq!(call(device).await.unwrap().status(), 200);
            assert!(
                app.state
                    .session_cache
                    .cached_api_key_session(key, device)
                    .await
                    .is_some()
            );
        }
        let key_sessions: Vec<String> = sqlx::query_scalar(
            "SELECT s.id FROM sessions s JOIN api_keys k ON k.id = s.api_key_id WHERE k.key = $1",
        )
        .bind(key)
        .fetch_all(pool)
        .await
        .unwrap();
        assert_eq!(key_sessions.len(), 2);
        let reference = if by_id {
            row["Id"].to_string()
        } else {
            key.to_owned()
        };
        let path = format!("/Auth/Keys/{reference}");
        assert_eq!(
            app.delete_auth(&path, &guest)
                .send()
                .await
                .unwrap()
                .status(),
            403
        );
        let deleted = if by_id {
            app.post_auth(&format!("{path}/Delete"), &admin)
                .send()
                .await
                .unwrap()
        } else {
            app.delete_auth(&path, &admin).send().await.unwrap()
        };
        assert_eq!(deleted.status(), 204);
        assert!(
            emby_db::repo::api_keys::get_by_key(pool, key)
                .await
                .unwrap()
                .is_none()
        );
        for id in &key_sessions {
            assert!(
                emby_db::repo::sessions::get_by_id(pool, id)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert!(app.state.session_cache.cached_session(key).await.is_none());
        for device in &devices {
            assert!(
                app.state
                    .session_cache
                    .cached_api_key_session(key, device)
                    .await
                    .is_none()
            );
            assert_eq!(call(device).await.unwrap().status(), 401);
        }
        assert_eq!(
            app.delete_auth(&path, &admin)
                .send()
                .await
                .unwrap()
                .status(),
            204
        );
    }
    check_login_and_key_on_one_device(app, owner, &format!("keys-{suffix}"), &admin).await;
    emby_db::repo::users::delete(pool, owner).await.unwrap();
    emby_db::repo::users::delete(pool, viewer).await.unwrap();
}

async fn check_login_and_key_on_one_device(app: &TestApp, owner: Uuid, name: &str, admin: &str) {
    let pool = &app.state.db;
    let key = Uuid::new_v4().simple().to_string();
    let device = format!("shared-{owner}");
    sqlx::query("INSERT INTO api_keys (key, name, user_id) VALUES ($1, 'Shared', $2)")
        .bind(&key)
        .bind(owner)
        .execute(pool)
        .await
        .unwrap();
    let response = app
        .get(&format!("/Users/{}", owner.simple()))
        .header(
            "X-Emby-Authorization",
            format!(r#"MediaBrowser Token="{key}", Client="Test", DeviceId="{device}""#),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let key_session = app
        .state
        .session_cache
        .cached_api_key_session(&key, &device)
        .await
        .unwrap();
    let (login_token, login_session) = app.authenticate(name, &device).await;
    assert_ne!(key_session.session_id, login_session);
    assert_eq!(
        app.delete_auth(&format!("/Auth/Keys/{key}"), admin)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert!(
        emby_db::repo::sessions::get_by_id(pool, &key_session.session_id)
            .await
            .unwrap()
            .is_none()
    );
    let remaining = emby_db::repo::sessions::get_by_token(pool, &login_token)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(remaining.id, login_session);
    assert_eq!(
        app.get_auth(&format!("/Users/{}", owner.simple()), &login_token)
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
}

/// GET /Auth/Providers — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_list_auth_providers_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Auth/Providers").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

// ── PlaystateService ──────────────────────────────────────────────────────────

/// POST /Users/{user_id}/PlayedItems/{id} — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_mark_played_requires_auth() {
    let app = TestApp::spawn().await;
    let uid = uuid::Uuid::new_v4();
    let iid = uuid::Uuid::new_v4();
    let resp = app
        .post(&format!("/Users/{uid}/PlayedItems/{iid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// DELETE /Users/{user_id}/PlayedItems/{id} — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_mark_unplayed_requires_auth() {
    let app = TestApp::spawn().await;
    let uid = uuid::Uuid::new_v4();
    let iid = uuid::Uuid::new_v4();
    let resp = app
        .delete(&format!("/Users/{uid}/PlayedItems/{iid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// POST /Users/{user_id}/FavoriteItems/{id} — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_mark_favorite_requires_auth() {
    let app = TestApp::spawn().await;
    let uid = uuid::Uuid::new_v4();
    let iid = uuid::Uuid::new_v4();
    let resp = app
        .post(&format!("/Users/{uid}/FavoriteItems/{iid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// DELETE /Users/{user_id}/FavoriteItems/{id} — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_unmark_favorite_requires_auth() {
    let app = TestApp::spawn().await;
    let uid = uuid::Uuid::new_v4();
    let iid = uuid::Uuid::new_v4();
    let resp = app
        .delete(&format!("/Users/{uid}/FavoriteItems/{iid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// POST /Users/{user_id}/Items/{item_id}/UserData — 需要认证
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_update_user_data_requires_auth() {
    let app = TestApp::spawn().await;
    let uid = uuid::Uuid::new_v4();
    let iid = uuid::Uuid::new_v4();
    let resp = app
        .post(&format!("/Users/{uid}/Items/{iid}/UserData"))
        .json(&serde_json::json!({ "IsFavorite": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

/// Real playback lifecycle when clients omit `ItemId` on `/Sessions/Playing/Progress`
/// and `/Sessions/Playing/Stopped` (relying on active session + `PlaySessionId`),
/// plus negative-value clamping on `/Users/{uid}/Items/{iid}/UserData` and
/// cross-user / playlist / collection authorization boundaries.
#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_omitted_itemid_stop_persists_playstate_and_userdata_clamps_negatives_and_isolation() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = &uuid::Uuid::new_v4().simple().to_string()[..8];

    let lib_a = emby_db::repo::libraries::insert(
        &pool,
        &format!("SessLibA_{suffix}"),
        "movies",
        &serde_json::json!([format!("/tmp/sess_a_{suffix}")]),
        &serde_json::json!({}),
    )
    .await
    .unwrap();
    let lib_b = emby_db::repo::libraries::insert(
        &pool,
        &format!("SessLibB_{suffix}"),
        "movies",
        &serde_json::json!([format!("/tmp/sess_b_{suffix}")]),
        &serde_json::json!({}),
    )
    .await
    .unwrap();

    let runtime_ticks = 100_000_000_000_i64;
    let movie_a = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_a,
            item_type: "Movie".into(),
            name: "Omitted Stop Film".into(),
            sort_name: Some("omitted stop film".into()),
            path: Some(format!("/tmp/sess_a_{suffix}/film1.mkv")),
            run_time_ticks: Some(runtime_ticks),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let movie_a2 = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_a,
            item_type: "Movie".into(),
            name: "Completion Film".into(),
            sort_name: Some("completion film".into()),
            path: Some(format!("/tmp/sess_a_{suffix}/film2.mkv")),
            run_time_ticks: Some(runtime_ticks),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let movie_secret_b = emby_db::repo::items::insert(
        &pool,
        &emby_db::repo::items::MediaItemInsert {
            library_id: lib_b,
            item_type: "Movie".into(),
            name: "Secret LibB Film".into(),
            sort_name: Some("secret libb film".into()),
            path: Some(format!("/tmp/sess_b_{suffix}/secret.mkv")),
            run_time_ticks: Some(runtime_ticks),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let movie_a_pub = movie_a;
    let movie_a2_pub = movie_a2;
    let movie_secret_b_pub = movie_secret_b;

    // User A sees ONLY lib_a; User B sees all libraries (both non-admin).
    let policy_a = serde_json::json!({
        "IsAdministrator": false,
        "IsDisabled": false,
        "EnableAllFolders": false,
        "EnabledFolders": [lib_a.to_string()],
    });
    let policy_b = serde_json::json!({
        "IsAdministrator": false,
        "IsDisabled": false,
        "EnableAllFolders": true,
        "EnabledFolders": [],
    });
    let user_a_name = format!("sess_ua_{suffix}");
    let user_b_name = format!("sess_ub_{suffix}");
    let user_a =
        emby_db::repo::users::insert(&pool, &user_a_name, "", &policy_a, &serde_json::json!({}))
            .await
            .unwrap();
    let _user_b =
        emby_db::repo::users::insert(&pool, &user_b_name, "", &policy_b, &serde_json::json!({}))
            .await
            .unwrap();

    let login_a: serde_json::Value = app
        .post("/Users/AuthenticateByName")
        .header(
            "X-Emby-Authorization",
            format!(r#"MediaBrowser Client="Test", Device="DevA", DeviceId="dev-a-{suffix}", Version="1.0""#),
        )
        .json(&serde_json::json!({ "Username": user_a_name, "Pw": "" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token_a = login_a["AccessToken"].as_str().unwrap().to_string();
    let auth_a = format!(
        r#"MediaBrowser Client="Test", Device="DevA", DeviceId="dev-a-{suffix}", Version="1.0", Token="{token_a}""#
    );

    let login_b: serde_json::Value = app
        .post("/Users/AuthenticateByName")
        .header(
            "X-Emby-Authorization",
            format!(r#"MediaBrowser Client="Test", Device="DevB", DeviceId="dev-b-{suffix}", Version="1.0""#),
        )
        .json(&serde_json::json!({ "Username": user_b_name, "Pw": "" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token_b = login_b["AccessToken"].as_str().unwrap().to_string();
    let auth_b = format!(
        r#"MediaBrowser Client="Test", Device="DevB", DeviceId="dev-b-{suffix}", Version="1.0", Token="{token_b}""#
    );

    // Simulate a session whose playing item became invisible after admission.
    let sid = login_a["SessionInfo"]["Id"].as_str().unwrap();
    for (item, visible) in [(movie_secret_b, false), (movie_a, true)] {
        emby_db::repo::playstate::commit_report(
            &pool,
            emby_db::repo::playstate::ReportWrite {
                session_id: sid,
                item_id: item,
                now_playing: emby_db::repo::playstate::NowPlaying::Start {
                    position: Some(876),
                    capabilities: None,
                },
                previous: None,
                history: None,
                activity: None,
                tracks: None,
            },
        )
        .await
        .unwrap();
        let sessions: Value = app
            .get_auth(&format!("/Sessions?Id={sid}"), &token_a)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(sessions[0]["Id"], sid);
        assert_eq!(sessions[0].get("NowPlayingItem").is_some(), visible);
        assert_eq!(sessions[0]["PlaylistLength"], i32::from(visible));
        assert_eq!(
            sessions[0]["PlayState"].get("PositionTicks").is_some(),
            visible
        );
    }
    emby_db::repo::playstate::commit_report(
        &pool,
        emby_db::repo::playstate::ReportWrite {
            session_id: sid,
            item_id: movie_a,
            now_playing: emby_db::repo::playstate::NowPlaying::Stop { capabilities: None },
            previous: None,
            history: None,
            activity: None,
            tracks: None,
        },
    )
    .await
    .unwrap();

    // 1. Start movie_a with ItemId, then Stop WITHOUT ItemId at 40% -> resume position MUST persist!
    assert_eq!(
        app.post("/Sessions/Playing")
            .header("X-Emby-Authorization", &auth_a)
            .json(&serde_json::json!({
                "ItemId": movie_a_pub.to_string(),
                "PositionTicks": 0,
                "PlaySessionId": "ps-omit-1",
                "NowPlayingQueue": [
                    {"Id": movie_secret_b, "PlaylistItemId": "hidden"},
                    {"Id": movie_a, "PlaylistItemId": "visible"}
                ]
            }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    // Session ownership does not imply access to every queued item.
    let queue: Value = app
        .get_auth("/Sessions/PlayQueue", &token_a)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(queue["TotalRecordCount"], 1);
    assert_eq!(queue["Items"][0]["Id"], movie_a.to_string());
    assert_eq!(queue["Items"][0]["PlaylistItemId"], "visible");
    assert_eq!(
        app.post("/Sessions/Playing/Stopped")
            .header("X-Emby-Authorization", &auth_a)
            .json(&serde_json::json!({
                "PositionTicks": 40_000_000_000_i64,
                "PlaySessionId": "ps-omit-1"
            }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    let state_a1 = emby_db::repo::playstate::get(&pool, user_a, movie_a)
        .await
        .unwrap()
        .expect("movie_a playstate must exist");
    assert_eq!(
        state_a1.playback_position_ticks, 40_000_000_000,
        "Stopped without ItemId MUST still persist resume PositionTicks to user_item_data"
    );
    assert!(!state_a1.played);

    // 2. Start movie_a2 with ItemId, then Stop WITHOUT ItemId at 95% -> MUST mark played=true & ticks=0!
    assert_eq!(
        app.post("/Sessions/Playing")
            .header("X-Emby-Authorization", &auth_a)
            .json(&serde_json::json!({
                "ItemId": movie_a2_pub.to_string(),
                "PositionTicks": 0,
                "PlaySessionId": "ps-omit-2"
            }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert_eq!(
        app.post("/Sessions/Playing/Stopped")
            .header("X-Emby-Authorization", &auth_a)
            .json(&serde_json::json!({
                "PositionTicks": 95_000_000_000_i64,
                "PlaySessionId": "ps-omit-2"
            }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    let state_a2 = emby_db::repo::playstate::get(&pool, user_a, movie_a2)
        .await
        .unwrap()
        .expect("movie_a2 playstate must exist");
    assert!(
        state_a2.played,
        "Stopped without ItemId at 95% MUST mark played=true in user_item_data"
    );
    assert_eq!(state_a2.playback_position_ticks, 0);

    // 3. POST /Users/{uid}/Items/{id}/UserData must clamp negative PlaybackPositionTicks and PlayCount to 0.
    assert_eq!(
        app.post(&format!(
            "/Users/{}/Items/{movie_a_pub}/UserData",
            user_a.simple()
        ))
        .header("X-Emby-Authorization", &auth_a)
        .json(&serde_json::json!({
            "PlaybackPositionTicks": -9999,
            "Played": false,
            "PlayCount": -5
        }))
        .send()
        .await
        .unwrap()
        .status(),
        204
    );
    let clamped = emby_db::repo::playstate::get(&pool, user_a, movie_a)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        clamped.playback_position_ticks, 0,
        "negative PlaybackPositionTicks must be clamped to 0"
    );
    assert_eq!(
        clamped.play_count, 0,
        "negative PlayCount must be clamped to 0"
    );

    // 4. Cross-user playstate isolation: User B cannot mutate User A's playstate (403).
    assert_eq!(
        app.post(&format!(
            "/Users/{}/PlayedItems/{movie_a_pub}",
            user_a.simple()
        ))
        .header("X-Emby-Authorization", &auth_b)
        .send()
        .await
        .unwrap()
        .status(),
        403
    );
    assert_eq!(
        app.post(&format!(
            "/Users/{}/Items/{movie_a_pub}/UserData",
            user_a.simple()
        ))
        .header("X-Emby-Authorization", &auth_b)
        .json(&serde_json::json!({ "Played": true }))
        .send()
        .await
        .unwrap()
        .status(),
        403
    );

    // 5. Playlist ownership, reordering, and duplicate removal.
    let pl: serde_json::Value = app
        .post(&format!(
            "/Playlists?Name=UserAList&Ids={movie_a_pub},{movie_a2_pub},{movie_a_pub}"
        ))
        .header("X-Emby-Authorization", &auth_a)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let pl_id = pl["Id"].as_str().unwrap();
    assert_eq!(pl["ItemAddedCount"], 3);

    // User B cannot view, add, remove, or reorder User A's playlist (403).
    assert_eq!(
        app.get_auth(&format!("/Playlists/{pl_id}/Items"), &token_b)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        app.post(&format!("/Playlists/{pl_id}/Items?Ids={movie_a_pub}"))
            .header("X-Emby-Authorization", &auth_b)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );

    // User A fetches playlist entries, moves entry 0 to index 2, verifies exact new order.
    let pl_items: serde_json::Value = app
        .get_auth(
            &format!("/Playlists/{pl_id}/Items?UserId={}", user_a.simple()),
            &token_a,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let entries = pl_items["Items"].as_array().unwrap();
    assert_eq!(entries.len(), 3);
    let e0 = entries[0]["PlaylistItemId"].as_str().unwrap().to_string();
    let e1 = entries[1]["PlaylistItemId"].as_str().unwrap().to_string();
    let e2 = entries[2]["PlaylistItemId"].as_str().unwrap().to_string();

    assert_eq!(
        app.post(&format!("/Playlists/{pl_id}/Items/{e0}/Move/2"))
            .header("X-Emby-Authorization", &auth_a)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    let reordered: serde_json::Value = app
        .get_auth(&format!("/Playlists/{pl_id}/Items"), &token_a)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let reordered_ids: Vec<&str> = reordered["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["PlaylistItemId"].as_str().unwrap())
        .collect();
    assert_eq!(reordered_ids, vec![e1.as_str(), e2.as_str(), e0.as_str()]);

    // Removing ONLY e0 keeps duplicate occurrence e2 intact!
    assert_eq!(
        app.delete(&format!("/Playlists/{pl_id}/Items?EntryIds={e0}"))
            .header("X-Emby-Authorization", &auth_a)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    let after_del: serde_json::Value = app
        .get_auth(&format!("/Playlists/{pl_id}/Items"), &token_a)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let after_del_ids: Vec<&str> = after_del["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["PlaylistItemId"].as_str().unwrap())
        .collect();
    assert_eq!(after_del_ids, vec![e1.as_str(), e2.as_str()]);

    // 6. Collection ownership & library visibility boundary:
    // User A creates a collection -> User B cannot mutate it (403);
    // User A cannot create a collection with inaccessible LibB movie (404).
    let col: serde_json::Value = app
        .post(&format!("/Collections?Name=UserACol&Ids={movie_a_pub}"))
        .header("X-Emby-Authorization", &auth_a)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let col_id = col["Id"].as_str().unwrap();
    assert_eq!(
        app.post(&format!("/Collections/{col_id}/Items?Ids={movie_a2_pub}"))
            .header("X-Emby-Authorization", &auth_b)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        app.post(&format!(
            "/Collections?Name=BlockedCol&Ids={movie_secret_b_pub}"
        ))
        .header("X-Emby-Authorization", &auth_a)
        .send()
        .await
        .unwrap()
        .status(),
        404
    );
}

struct PlaybackFixture {
    app: TestApp,
    pool: sqlx::PgPool,
    user_id: Uuid,
    token: String,
    session_id: String,
    a: i64,
    b: i64,
}

impl PlaybackFixture {
    async fn new() -> Self {
        Self::from_app(TestApp::spawn().await).await
    }

    async fn from_app(app: TestApp) -> Self {
        use crate::common::{insert_test_library, insert_test_series_and_episodes, unique_tmdb_id};

        let pool = app.state.db.clone();
        let name = format!("episode-playback-{}", Uuid::new_v4().simple());
        let library = insert_test_library(&pool, &name, "tvshows").await;
        let (_, episodes) = insert_test_series_and_episodes(
            &pool,
            library,
            &name,
            unique_tmdb_id(),
            24_000_000_000,
            &[(1, 1, "First"), (1, 2, "Second")],
        )
        .await;
        let (user_id, token, session_id) = app.create_and_login_user(&pool, &name, true).await;
        Self {
            app,
            pool,
            user_id,
            token,
            session_id,
            a: episodes[0],
            b: episodes[1],
        }
    }

    async fn report(&self, path: &str, body: Value) {
        let response = self
            .app
            .post_auth(path, &self.token)
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 204, "{path} {body}");
    }

    async fn session(&self) -> emby_db::models::SessionRow {
        emby_db::repo::sessions::get_by_id(&self.pool, &self.session_id)
            .await
            .unwrap()
            .unwrap()
    }

    async fn position_observation(
        &self,
        user: Uuid,
        item: i64,
    ) -> (i64, chrono::DateTime<chrono::Utc>) {
        sqlx::query_as(
            r#"SELECT u.playback_position_ticks, u.playback_position_updated_at
               FROM media_versions v
               JOIN media_entities e ON e.id = v.entity_id
               JOIN user_item_data u ON u.content_id = e.content_id
               WHERE v.id = $1 AND u.user_id = $2"#,
        )
        .bind(item)
        .bind(user)
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }
}

async fn playback_activity_failure_rolls_back_report_and_retry_commits_once() -> anyhow::Result<()>
{
    use sqlx::{Connection, PgConnection};

    // Keep the deliberately failing activity constraint out of other fixtures.
    let base = crate::common::test_database_url();
    let mut admin = PgConnection::connect(&base).await?;
    let name = format!("linlang_report_{}_test", Uuid::new_v4().simple());
    let mut url = reqwest::Url::parse(&base)?;
    url.set_path(&name);
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&mut admin)
        .await?;
    let result = tokio::spawn(async move {
        let app = TestApp::spawn_with_database_url(url.to_string()).await;
        let f = PlaybackFixture::from_app(app).await;
        check_report_rollback(&f).await?;
        check_report_session_scope(&f).await
    })
    .await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&mut admin)
    .await?;
    result?
}

async fn check_report_rollback(f: &PlaybackFixture) -> anyhow::Result<()> {
    use emby_db::repo::playstate;

    const START: &str = "/Sessions/Playing";
    const STOP: &str = "/Sessions/Playing/Stopped";
    f.report(
        START,
        json!({
            "ItemId": f.a,
            "MediaSourceId": format!("mediasource_{}", f.a),
            "PlaySessionId": "previous"
        }),
    )
    .await;
    // An omitted-ItemId Stop has only the active playback snapshot. Its
    // activity must use the current title without rewriting the Start.
    sqlx::query(
        "UPDATE media_entities SET name = 'Renamed episode' \
         WHERE id = (SELECT entity_id FROM media_versions WHERE id = $1)",
    )
    .bind(f.a)
    .execute(&f.pool)
    .await?;
    sqlx::query("UPDATE sessions SET device_name = 'Current screen' WHERE id = $1")
        .bind(&f.session_id)
        .execute(&f.pool)
        .await?;
    let viewer = emby_db::repo::activity::playback_names(&f.pool, f.user_id, "unknown-session")
        .await?
        .unwrap();
    assert_eq!(viewer.1, None);
    assert!(
        emby_db::repo::activity::playback_names(&f.pool, Uuid::new_v4(), &f.session_id)
            .await?
            .is_none()
    );
    f.report(STOP, json!({"PositionTicks": 600_000_000})).await;
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM activity_log WHERE user_id = $1 AND item_id = $2 \
         AND type IN ('playback.start', 'playback.stop') ORDER BY id",
    )
    .bind(f.user_id)
    .bind(f.a)
    .fetch_all(&f.pool)
    .await?;
    assert_eq!(names.len(), 2);
    assert!(names[0].contains("S1, Ep1 - First"));
    assert!(names[1].contains("S1, Ep1 - Renamed episode"));
    assert!(names[1].contains("Current screen") && names[1].contains(&viewer.0));
    assert!(!names[0].contains("Current screen"));
    let initial = f.session().await;
    assert_eq!(initial.now_playing_item_id, None);
    let start = json!({
        "ItemId": f.a, "PlaySessionId": "retry", "PositionTicks": 300_000_000,
        "PlaylistItemId": "queued", "IsPaused": true
    });
    // The omitted item on both stop attempts must resolve to the same active instance.
    let stop = json!({"PlaySessionId": "retry", "PositionTicks": 870_000_000});
    for (path, body, count, position, events) in [
        (START, start, 2, 600_000_000, 3_i64),
        (STOP, stop, 2, 870_000_000, 4),
    ] {
        let session = f.session().await;
        let prior = playstate::get(&f.pool, f.user_id, f.a).await?.unwrap();
        let observation = f.position_observation(f.user_id, f.a).await;
        sqlx::query(
            "ALTER TABLE activity_log ADD CONSTRAINT reject_playback \
             CHECK (type NOT IN ('playback.start', 'playback.stop')) NOT VALID",
        )
        .execute(&f.pool)
        .await?;
        let failure = f.app.post_auth(path, &f.token).json(&body).send().await?;
        assert_eq!(failure.status(), 500, "{path}");
        let unchanged = f.session().await;
        assert_eq!(unchanged.now_playing_item_id, session.now_playing_item_id);
        assert_eq!(
            unchanged.now_playing_position_ticks,
            session.now_playing_position_ticks
        );
        assert_eq!(unchanged.capabilities, session.capabilities);
        let history = playstate::get(&f.pool, f.user_id, f.a).await?.unwrap();
        assert_eq!(history.play_count, prior.play_count);
        assert_eq!(history.last_played_date, prior.last_played_date);
        assert_eq!(f.position_observation(f.user_id, f.a).await, observation);

        sqlx::query("ALTER TABLE activity_log DROP CONSTRAINT reject_playback")
            .execute(&f.pool)
            .await?;
        f.report(path, body).await;
        let committed = f.session().await;
        if path == START {
            assert_eq!(committed.now_playing_item_id, Some(f.a));
            assert_eq!(committed.now_playing_position_ticks, Some(300_000_000));
            assert_ne!(committed.capabilities, initial.capabilities);
        } else {
            assert_eq!(committed.now_playing_item_id, None);
            assert_eq!(committed.now_playing_position_ticks, None);
            assert_eq!(committed.capabilities, initial.capabilities);
        }
        let history = playstate::get(&f.pool, f.user_id, f.a).await?.unwrap();
        assert_eq!(history.play_count, count);
        assert_eq!(history.playback_position_ticks, position);
        let logged: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM activity_log WHERE user_id = $1 AND item_id = $2 \
             AND type IN ('playback.start', 'playback.stop')",
        )
        .bind(f.user_id)
        .bind(f.a)
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(logged, events);
    }
    Ok(())
}

async fn check_report_session_scope(f: &PlaybackFixture) -> anyhow::Result<()> {
    use emby_db::repo::playstate::{HistoryWrite, NowPlaying, ReportWrite, commit_report};

    // A second report may already own this session. The guarded stop must
    // leave both its position and its player capabilities intact.
    f.report(
        "/Sessions/Playing",
        json!({
            "ItemId": f.b, "PlaySessionId": "next", "PositionTicks": 120_000_000
        }),
    )
    .await;
    let before = f.session().await;
    let cleared = json!({});
    let stale = ReportWrite {
        session_id: &f.session_id,
        item_id: f.a,
        now_playing: NowPlaying::Stop {
            capabilities: Some(&cleared),
        },
        previous: None,
        history: None,
        activity: None,
        tracks: None,
    };
    assert!(!commit_report(&f.pool, stale).await?);
    let after = f.session().await;
    assert_eq!(
        emby_db::repo::sessions::now_playing_position(&f.pool, &f.session_id).await?,
        Some((after.now_playing_item_id, after.now_playing_position_ticks))
    );
    assert_eq!(
        emby_db::repo::sessions::capabilities(&f.pool, &f.session_id)
            .await?
            .as_ref(),
        Some(&after.capabilities)
    );
    assert_eq!(after.now_playing_item_id, Some(f.b));
    assert_eq!(after.now_playing_position_ticks, Some(120_000_000));
    assert_eq!(after.capabilities, before.capabilities);

    // A player-only report takes the same guarded path without a history write.
    let position_only = ReportWrite {
        session_id: &f.session_id,
        item_id: f.b,
        now_playing: NowPlaying::Progress {
            replace: Some(Some(130_000_000)),
            capabilities: None,
        },
        previous: None,
        history: None,
        activity: None,
        tracks: None,
    };
    assert!(commit_report(&f.pool, position_only).await?);
    let updated = f.session().await;
    assert_eq!(updated.now_playing_item_id, Some(f.b));
    assert_eq!(updated.now_playing_position_ticks, Some(130_000_000));
    assert_eq!(updated.capabilities, before.capabilities);

    // A bound API key without a device still owns history even though the
    // middleware did not insert a session row.
    let key_report = ReportWrite {
        session_id: "api-key-without-session",
        item_id: f.a,
        now_playing: NowPlaying::Start {
            position: Some(0),
            capabilities: None,
        },
        previous: None,
        history: Some(HistoryWrite::Start {
            user_id: f.user_id,
            at: chrono::Utc::now(),
        }),
        activity: None,
        tracks: None,
    };
    assert!(!commit_report(&f.pool, key_report).await?);
    let history = emby_db::repo::playstate::get(&f.pool, f.user_id, f.a)
        .await?
        .unwrap();
    assert_eq!(history.play_count, 3);
    assert_eq!(history.playback_position_ticks, 870_000_000);
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn delayed_completion_and_stop_cannot_change_the_next_episode() {
    let f = PlaybackFixture::from_app(TestApp::spawn_with_background_workers().await).await;
    f.report("/Sessions/Playing", json!({
        "ItemId": f.a, "PlaySessionId": "ps-A", "MediaSourceId": format!("mediasource_{}", f.a),
        "AudioStreamIndex": 2, "SubtitleStreamIndex": 3, "VolumeLevel": 74, "PlaylistItemId": "old"
    })).await;
    f.report(
        "/Sessions/Playing/Progress",
        json!({
            "PlaySessionId": "ps-A", "PositionTicks": 600_000_000, "IsPaused": true
        }),
    )
    .await;
    // A retry is a heartbeat. Its omitted fields cannot reset the active file.
    f.report(
        "/Sessions/Playing",
        json!({"ItemId": f.a, "PlaySessionId": "ps-A"}),
    )
    .await;
    assert_eq!(
        f.session().await.capabilities["LinlangSessionState"]["PlayerState"]["AudioStreamIndex"],
        2
    );
    assert_eq!(f.position_observation(f.user_id, f.a).await.0, 0);
    // No worker can write before the explicit flush below.
    f.report(
        "/Sessions/Playing",
        json!({"ItemId": f.b, "PlaySessionId": "ps-B"}),
    )
    .await;
    let settled = f.position_observation(f.user_id, f.a).await;
    assert_eq!(settled.0, 600_000_000);
    let switched = f.session().await;
    let state = &switched.capabilities["LinlangSessionState"];
    assert!(state["CurrentPlaylistItemId"].is_null());
    assert_eq!(state["PlayerState"]["VolumeLevel"], 74);
    for field in [
        "MediaSourceId",
        "AudioStreamIndex",
        "SubtitleStreamIndex",
        "IsPaused",
    ] {
        assert!(state["PlayerState"][field].is_null(), "{field}: {state}");
    }
    f.report(
        "/Sessions/Playing/Progress",
        json!({"PlaySessionId": "ps-B", "PositionTicks": 500_000_000}),
    )
    .await;
    for path in ["/Sessions/Playing/Progress", "/Sessions/Playing/Stopped"] {
        f.report(
            path,
            json!({"PlaySessionId": "ps-A", "PlayedToCompletion": true, "IsPaused": true}),
        )
        .await;
        f.report(
            path,
            json!({"ItemId": f.b, "PlaySessionId": "ps-A", "PlayedToCompletion": true}),
        )
        .await;
    }
    f.report(
        "/Sessions/Playing/Progress",
        json!({"ItemId": f.a, "PlaySessionId": "ps-A", "PositionTicks": 800_000_000}),
    )
    .await;
    f.app.flush_background_workers().await.unwrap();
    assert_eq!(f.position_observation(f.user_id, f.a).await, settled);
    let session = f.session().await;
    assert_eq!(session.now_playing_item_id, Some(f.b));
    assert_eq!(session.now_playing_position_ticks, Some(500_000_000));
    let player = &session.capabilities["LinlangSessionState"]["PlayerState"];
    assert_ne!(player["IsPaused"], true);
    let second = emby_db::repo::playstate::get(&f.pool, f.user_id, f.b)
        .await
        .unwrap()
        .unwrap();
    assert!(!second.played);
    assert_eq!(second.play_count, 1);

    f.report(
        "/Sessions/Playing/Progress",
        json!({"PlaySessionId": "ps-B", "PlayedToCompletion": true}),
    )
    .await;
    f.report("/Sessions/Playing/Stopped", json!({})).await;
    let second = emby_db::repo::playstate::get(&f.pool, f.user_id, f.b)
        .await
        .unwrap()
        .unwrap();
    assert!(second.played);
    assert_eq!(f.session().await.now_playing_item_id, None);

    // A manual reset supersedes a deferred seek before the switch.
    f.report(
        "/Sessions/Playing",
        json!({"ItemId": f.a, "PlaySessionId": "again"}),
    )
    .await;
    f.report(
        "/Sessions/Playing/Progress",
        json!({"PositionTicks": 900_000_000}),
    )
    .await;
    let reset = f
        .app
        .delete_auth(
            &format!("/Users/{}/PlayedItems/{}", f.user_id, f.a),
            &f.token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(reset.status(), 200);
    f.report(
        "/Sessions/Playing",
        json!({"ItemId": f.b, "PlaySessionId": "next"}),
    )
    .await;
    f.app.flush_background_workers().await.unwrap();
    assert_eq!(f.position_observation(f.user_id, f.a).await.0, 0);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn empty_stop_after_mark_unplayed_preserves_the_reset() {
    let f = PlaybackFixture::new().await;
    f.report("/Sessions/Playing", json!({"ItemId": f.a})).await;
    f.report(
        "/Sessions/Playing/Progress",
        json!({"PositionTicks": 9_600_000_000_i64}),
    )
    .await;
    let reset = f
        .app
        .delete_auth(
            &format!("/Users/{}/PlayedItems/{}", f.user_id, f.a),
            &f.token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(reset.status(), 200);
    f.report("/Sessions/Playing/Stopped", json!({})).await;
    let saved = emby_db::repo::playstate::get(&f.pool, f.user_id, f.a)
        .await
        .unwrap()
        .unwrap();
    assert!(!saved.played);
    assert_eq!(saved.playback_position_ticks, 0);
    assert!(saved.last_played_date.is_none());

    // Editing UserData during playback must not let an empty Stop
    // reuse the previous seek or derive completion from it.
    f.report(
        "/Sessions/Playing",
        json!({"ItemId":f.a,"PositionTicks":9_600_000_000_i64}),
    )
    .await;
    f.report(
        "/Sessions/Playing/Progress",
        json!({"PositionTicks":9_800_000_000_i64}),
    )
    .await;
    let edited = f
        .app
        .post_auth(
            &format!("/Users/{}/Items/{}/UserData", f.user_id, f.a),
            &f.token,
        )
        .json(&json!({"Played":false,"PlaybackPositionTicks":1_200_000_000_i64}))
        .send()
        .await
        .unwrap();
    assert_eq!(edited.status(), 204);
    f.report("/Sessions/Playing/Stopped", json!({})).await;
    let saved = emby_db::repo::playstate::get(&f.pool, f.user_id, f.a)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.playback_position_ticks, 1_200_000_000_i64);
    assert!(!saved.played);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn late_progress_cannot_reopen_explicit_or_threshold_completion() {
    let f = PlaybackFixture::new().await;
    // Displaying a near-end start is not a new completion observation.
    f.report(
        "/Sessions/Playing",
        json!({
            "ItemId": f.a, "PlaySessionId": "preview", "PositionTicks": 22_800_000_000_i64
        }),
    )
    .await;
    for paused in [true, false] {
        f.report(
            "/Sessions/Playing/Progress",
            json!({
                "PlaySessionId": "preview", "IsPaused": paused
            }),
        )
        .await;
    }
    f.report(
        "/Sessions/Playing/Stopped",
        json!({"PlaySessionId": "preview"}),
    )
    .await;
    let preview = emby_db::repo::playstate::get(&f.pool, f.user_id, f.a)
        .await
        .unwrap()
        .unwrap();
    assert!(!preview.played);
    assert_eq!(preview.playback_position_ticks, 0);
    for (item, completion) in [
        (f.a, json!({"PlayedToCompletion": true})),
        (f.b, json!({"PositionTicks": 22_800_000_000_i64})),
    ] {
        f.report("/Sessions/Playing", json!({"ItemId": item})).await;
        f.report("/Sessions/Playing/Progress", completion).await;
        f.report(
            "/Sessions/Playing/Progress",
            json!({"PositionTicks": 9_600_000_000_i64}),
        )
        .await;
        f.report("/Sessions/Playing/Stopped", json!({})).await;
        let saved = emby_db::repo::playstate::get(&f.pool, f.user_id, item)
            .await
            .unwrap()
            .unwrap();
        assert!(saved.played);
        assert_eq!(saved.playback_position_ticks, 0);
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn delegated_playback_keeps_its_user_on_omitted_progress_and_stop() {
    let f = PlaybackFixture::new().await;
    let name = format!("delegated-{}", Uuid::new_v4().simple());
    let (user, _, _) = f.app.create_and_login_user(&f.pool, &name, false).await;
    let start = format!("/Sessions/Playing?UserId={user}");
    // Keep an output owned by the delegated account on the same device. The
    // closed input makes FFmpeg exit immediately, retaining its output for
    // explicit cleanup without any dependence on codec availability.
    let device = f.session().await.device_id;
    let manager = &f.app.transcode_manager;
    let play_session = "delegated-stream";
    let mut handle = manager
        .start_hls_for(
            emby_media::command::TranscodeParams {
                input: "/dev/null".into(),
                ..Default::default()
            },
            emby_media::transcode::HlsStartTarget {
                session_id: play_session.into(),
                auth_session_id: String::new(),
                device_id: device.clone(),
                item_id: f.a.to_string(),
                user_id: user.to_string(),
            },
            emby_media::transcode::HlsRequestMetadata::default(),
        )
        .await
        .unwrap();
    assert!(
        handle
            .outcome_rx
            .wait_for(emby_media::transcode::ProcessOutcome::is_finished)
            .await
            .is_ok()
    );
    assert!(manager.session_owned_by_other_caller(play_session, f.user_id, &device));

    // Delegation changes who owns the history, never who may stop a stream.
    f.report(
        &start,
        json!({
            "ItemId": f.a, "PositionTicks": 600_000_000, "PlaySessionId": play_session
        }),
    )
    .await;
    f.report("/Sessions/Playing/Stopped", json!({})).await;
    assert!(manager.stop_for_caller(play_session, user, &device).await);
    assert_eq!(f.position_observation(user, f.a).await.0, 600_000_000);
    assert!(
        emby_db::repo::playstate::get(&f.pool, f.user_id, f.a)
            .await
            .unwrap()
            .is_none()
    );

    for (item, progress_path) in [
        (f.a, format!("/Sessions/Playing/Progress?UserId={user}")),
        (f.b, "/Sessions/Playing/Progress".to_owned()),
    ] {
        f.report(&start, json!({"ItemId": item})).await;
        f.report(&progress_path, json!({"PositionTicks": 9_600_000_000_i64}))
            .await;
        let progress = f.position_observation(user, item).await;
        assert_eq!(progress.0, 9_600_000_000);
        f.report("/Sessions/Playing/Stopped", json!({})).await;
        assert_eq!(f.position_observation(user, item).await, progress);
        assert!(
            emby_db::repo::playstate::get(&f.pool, f.user_id, item)
                .await
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn omitted_stop_position_survives_failed_resolution_and_late_progress() {
    playback_activity_failure_rolls_back_report_and_retry_commits_once()
        .await
        .unwrap();
    let f = PlaybackFixture::new().await;
    f.report("/Sessions/Playing", json!({"ItemId": f.a})).await;
    // TestApp has no progress writer. Stop must persist the final seek itself.
    for pos in [1_200_000_000, 860_000_000] {
        f.report("/Sessions/Playing/Progress", json!({"PositionTicks": pos}))
            .await;
    }
    // Force a fallible item lookup on the administrator's explicit stop.
    // A subsequent query-only retry still needs the original runtime.
    let failed = f
        .app
        .post_auth(
            &format!("/Sessions/Playing/Stopped?UserId={}", Uuid::new_v4()),
            &f.token,
        )
        .json(&json!({"ItemId": f.a, "PlaySessionId": "ps-A"}))
        .send()
        .await
        .unwrap();
    assert_eq!(failed.status(), 404);
    assert_eq!(f.session().await.now_playing_item_id, Some(f.a));
    let stopped = f
        .app
        .post_auth("/Sessions/Playing/Stopped?PlaySessionId=ps-A", &f.token)
        .header("Content-Type", "application/json")
        .body("")
        .send()
        .await
        .unwrap();
    assert_eq!(stopped.status(), 204);
    assert_eq!(f.session().await.now_playing_item_id, None);
    let saved = emby_db::repo::playstate::get(&f.pool, f.user_id, f.a)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.playback_position_ticks, 860_000_000);
    assert!(!saved.played);

    for body in [
        json!({"ItemId": f.a, "PlaySessionId": "ps-A", "IsPaused": true}),
        json!({"ItemId": f.a, "PositionTicks": 900_000_000}),
    ] {
        f.report("/Sessions/Playing/Progress", body).await;
        assert_eq!(f.session().await.now_playing_item_id, None);
    }
    let legacy = format!("/Users/{}/PlayingItems/{}/Progress", f.user_id, f.a);
    f.report(
        &legacy,
        json!({"PlaySessionId": "ps-A", "MediaSourceId": "v"}),
    )
    .await;
    assert_eq!(f.session().await.now_playing_item_id, None);
    f.report(
        "/Sessions/Playing/Progress",
        json!({"ItemId": f.a, "PlaySessionId": "new"}),
    )
    .await;
    assert_eq!(f.session().await.now_playing_item_id, Some(f.a));
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn partial_queue_and_malformed_stop_preserve_items_and_entry_ids() {
    let f = PlaybackFixture::new().await;
    f.report(
        "/Sessions/Playing",
        json!({
            "ItemId": f.a,
            "PlaySessionId": "queue",
            "NowPlayingQueue": [{"Id": f.a}, {"Id": f.b, "PlaylistItemId": 42}],
            "PlaylistIndex": 0,
            "PlaylistLength": 2
        }),
    )
    .await;
    assert_session_and_queue_scope(&f).await;
    assert_remote_playback_commands(&f).await;
    for update in [json!({"PlaylistIndex": 1}), json!({"PlaylistLength": 5})] {
        f.report("/Sessions/Playing/Progress", update).await;
    }
    let malformed = f
        .app
        .post_auth("/Sessions/Playing/Stopped?PlaySessionId=queue", &f.token)
        .header("Content-Type", "application/json")
        .body("{broken")
        .send()
        .await
        .unwrap();
    assert_eq!(malformed.status(), 204);
    let session = f.session().await;
    assert_eq!(session.now_playing_item_id, Some(f.a));
    let stored = &session.capabilities["LinlangSessionState"]["PlayQueue"];
    assert_eq!(stored["PlaylistIndex"], 1);
    assert_eq!(stored["PlaylistLength"], 5);

    let response = f
        .app
        .get_auth("/Sessions/PlayQueue", &f.token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let queue: Value = response.json().await.unwrap();
    assert_eq!(queue["TotalRecordCount"], 2);
    assert_eq!(queue["Items"][0]["Id"], f.a.to_string());
    assert!(queue["Items"][0]["PlaylistItemId"].is_null());
    assert_eq!(queue["Items"][1]["Id"], f.b.to_string());
    assert_eq!(queue["Items"][1]["PlaylistItemId"], "42");

    // Still active after malformed JSON, so a genuine empty stop can clear it.
    let stop = f
        .app
        .post_auth("/Sessions/Playing/Stopped", &f.token)
        .send()
        .await
        .unwrap();
    assert_eq!(stop.status(), 204);
    let session = f.session().await;
    assert_eq!(session.now_playing_item_id, None);
    assert!(session.capabilities["LinlangSessionState"]["PlayQueue"].is_null());

    // Without an intervening Stop, a standalone start can include a cursor
    // but omit the queue. It must not display the last playlist's entries.
    f.report(
        "/Sessions/Playing",
        json!({
            "ItemId": f.a, "PlaySessionId": "first",
            "NowPlayingQueue": [{"Id": f.a, "PlaylistItemId": "old"}]
        }),
    )
    .await;
    f.report(
        "/Sessions/Playing",
        json!({
            "ItemId": f.b, "PlaySessionId": "next",
            "PlaylistIndex": 0, "PlaylistLength": 1
        }),
    )
    .await;
    let queue: Value = f
        .app
        .get_auth("/Sessions/PlayQueue", &f.token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(queue["TotalRecordCount"], 1);
    assert_eq!(queue["Items"][0]["Id"], f.b.to_string());
    assert!(queue["Items"][0]["PlaylistItemId"].is_null());
    assert_logged_out_session_is_read_only(&f).await;
}

async fn assert_remote_playback_commands(f: &PlaybackFixture) {
    let mut socket = f.app.open_ws(&format!("/socket?api_key={}", f.token)).await;
    let play = format!("/Sessions/{}/Playing", f.session_id);
    for (path, body) in [
        (format!("{play}/Stop"), json!([])),
        (format!("{play}/Pause"), Value::Null),
        (play.clone(), json!({"ItemIds": "invalid"})),
        (play.clone(), json!({"ItemIds": [f.a, 1.5]})),
    ] {
        let response = f
            .app
            .post_auth(&path, &f.token)
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400, "{path} {body}");
    }
    // The first frame must be the valid command. A rejected Stop must never reach the player.
    f.report(
        &format!("{play}/Seek"),
        json!({"Command":"Stop","ControllingUserId":"spoof","SeekPositionTicks":500}),
    )
    .await;
    let seek = socket.next_data("Playstate").await;
    assert_eq!(seek["Command"], "Seek");
    assert_eq!(seek["SeekPositionTicks"], 500);
    assert_eq!(seek["ControllingUserId"], f.user_id.simple().to_string());
    assert_eq!(seek["Id"], f.session_id);
    f.report(&play, json!({"ItemIds":[f.a.to_string(),f.b]}))
        .await;
    let request = socket.next_data("Play").await;
    assert_eq!(request["ItemIds"], json!([f.a, f.b]));
    assert_eq!(request["Id"], f.session_id);
}

async fn assert_session_and_queue_scope(f: &PlaybackFixture) {
    let id = &f.session_id;
    for (target, count) in [
        (f.user_id.to_string(), 1),
        (f.user_id.simple().to_string(), 1),
        ("invalid".into(), 0),
    ] {
        let list: Value = f
            .app
            .get_auth(
                &format!("/Sessions?Id={id}&ControllableByUserId={target}"),
                &f.token,
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(list.as_array().unwrap().len(), count, "{target}");
    }
    let mut socket = f.app.open_ws(&format!("/socket?api_key={}", f.token)).await;
    let snapshot = socket.sessions_snapshot().await;
    let current = snapshot
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["Id"] == *id)
        .unwrap();
    assert_eq!(current["PlaylistLength"], 2);
    assert_eq!(current["NowPlayingItem"]["Id"], f.a.to_string());

    // An API key without a device has no queue of its own, even for an administrator.
    let key = Uuid::new_v4().simple().to_string();
    sqlx::query("INSERT INTO api_keys (key,name,user_id) VALUES ($1,'Queue scope',$2)")
        .bind(&key)
        .bind(f.user_id)
        .execute(&f.pool)
        .await
        .unwrap();
    for (query, count) in [
        (String::new(), 0),
        (format!("?Id={id}"), 2),
        (format!("?Id={id}&DeviceId=absent"), 0),
    ] {
        let page: Value = f
            .app
            .get(&format!("/Sessions/PlayQueue{query}"))
            .header("X-Emby-Token", &key)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(page["TotalRecordCount"], count, "{query}");
    }
}

async fn assert_logged_out_session_is_read_only(f: &PlaybackFixture) {
    let id = &f.session_id;
    let (_, admin, _) = f
        .app
        .create_and_login_user(&f.pool, &format!("session-admin-{id}"), true)
        .await;
    let logout = f
        .app
        .post_auth("/Sessions/Logout", &f.token)
        .send()
        .await
        .unwrap();
    assert_eq!(logout.status(), 204);
    let before = f.session().await;
    assert!(!before.is_active);
    let patch = f
        .app
        .post_auth(
            &format!("/Sessions/Capabilities?Id={id}&SupportsMediaControl=true"),
            &admin,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(patch.status(), 204);
    assert_eq!(f.session().await.capabilities, before.capabilities);
    let command = f
        .app
        .post_auth(&format!("/Sessions/{id}/Command/GoHome"), &admin)
        .send()
        .await
        .unwrap();
    assert_eq!(command.status(), 404);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn user_data_edits_affect_only_the_requested_fields() {
    use emby_db::repo::playstate;
    let f = PlaybackFixture::new().await;
    // The probe records 40 minutes. Refreshing the item with a 20-minute
    // catalogue estimate must not overwrite the file's measured duration.
    sqlx::query("UPDATE media_versions SET media_sources = '[{\"RunTimeTicks\":24000000000}]' WHERE id = $1")
        .bind(f.a)
        .execute(&f.pool)
        .await
        .unwrap();
    let stored: i64 = sqlx::query_scalar(
        "UPDATE media_versions SET run_time_ticks=12000000000 WHERE id=$1 RETURNING run_time_ticks",
    )
    .bind(f.a)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(stored, 24_000_000_000);
    let uid = f.user_id;
    let item = format!("/Users/{uid}/Items/{}", f.a);
    let path = format!("{item}/UserData");
    let favorite = format!("/Users/{uid}/FavoriteItems/{}", f.a);
    let edit = async |body: Value| {
        f.app
            .post_auth(&path, &f.token)
            .json(&body)
            .send()
            .await
            .unwrap()
            .status()
            .as_u16()
    };
    let action = async |url: &str| {
        f.app
            .post_auth(url, &f.token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    };
    let history = async || playstate::get(&f.pool, uid, f.a).await.unwrap().unwrap();
    let watermark = async || {
        sqlx::query_scalar::<_,Option<chrono::DateTime<chrono::Utc>>>(
        "SELECT playback_position_updated_at FROM user_item_data WHERE user_id=$1 AND content_id=$2"
    ).bind(uid).bind(history().await.content_id).fetch_one(&f.pool).await.unwrap()
    };
    assert_eq!(edit(json!({})).await, 204);
    assert!(playstate::get(&f.pool, uid, f.a).await.unwrap().is_none());
    let position = 6_000_000_000_i64;
    assert_eq!(
        edit(json!({"PlaybackPositionTicks":position,"PlayCount":2,"Played":true})).await,
        204
    );
    let when = watermark().await;
    let favorited = action(&favorite).await;
    assert_eq!(favorited["IsFavorite"], true);
    assert_eq!(favorited["PlayedPercentage"], 25);
    let hidden = action(&format!("{item}/HideFromResume?Hide=true")).await;
    assert_eq!(hidden, favorited);
    assert_eq!(
        action(&format!("{item}/Rating?Likes=false")).await,
        favorited
    );
    assert_eq!(edit(json!({"PlayCount":0})).await, 204);
    assert_eq!(
        edit(json!({"PlaybackPositionTicks":"bad","Played":false})).await,
        400
    );
    assert_eq!(
        edit(json!({"Played":false,"PlayCount":9999999999_i64})).await,
        400
    );
    let row = history().await;
    assert_eq!(row.play_count, 0);
    assert!(row.is_favorite && row.played && row.hide_from_resume);
    assert_eq!(row.playback_position_ticks, position);
    assert_eq!(when, watermark().await);
    assert_eq!(edit(json!({"Played":false})).await, 204);
    assert_eq!(history().await.playback_position_ticks, position);
    assert_eq!(
        edit(json!({"PlaybackPositionTicks":0,"Played":false,"PlayCount":0})).await,
        204
    );
    let row = history().await;
    assert!(row.is_favorite && !row.played && !row.hide_from_resume);
    assert_eq!(row.playback_position_ticks, 0);
    assert_eq!(row.last_played_date, None);
    assert_eq!(
        action(&format!("{favorite}/Delete")).await["IsFavorite"],
        false
    );
    assert!(!history().await.is_favorite);
    let before = watermark().await;
    assert!(
        playstate::set_played_many(&f.pool, uid, &[f.a, i64::MAX], Some(chrono::Utc::now()))
            .await
            .is_err()
    );
    assert_eq!(watermark().await, before);
    assert!(!history().await.played);

    // At 95% of the estimate this is still only 47.5% of the selected file.
    // Pausing without a seek must display the pending position immediately.
    let position = 11_400_000_000_i64;
    f.report("/Sessions/Playing", json!({"ItemId":f.a})).await;
    f.report(
        "/Sessions/Playing/Progress",
        json!({"PositionTicks":position}),
    )
    .await;
    f.report("/Sessions/Playing/Progress", json!({"IsPaused":true}))
        .await;
    let read = async |path: &str| {
        f.app
            .get_auth(path, &f.token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    };
    let session = read(&format!("/Sessions?Id={}", f.session_id)).await;
    assert_eq!(session[0]["PlayState"]["IsPaused"], true);
    assert_eq!(session[0]["PlayState"]["PositionTicks"], position);
    f.report("/Sessions/Playing/Stopped", json!({})).await;
    let saved = history().await;
    assert!(!saved.played);
    assert_eq!(saved.playback_position_ticks, position);
    let detail = read(&item).await;
    assert_eq!(detail["RunTimeTicks"], 24_000_000_000_i64);
    assert_eq!(detail["UserData"]["PlayedPercentage"], 47.5);
    let resume = read(&format!("/Users/{uid}/Items/Resume")).await;
    assert_eq!(resume["TotalRecordCount"], 1);
    assert_eq!(resume["Items"][0]["UserData"]["PlayedPercentage"], 47.5);
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn session_additional_users_follow_rename_and_deletion() {
    let app = TestApp::spawn().await;
    let pool = &app.state.db;
    let name = format!("owner-{}", Uuid::new_v4().simple());
    let (_, token, sid) = app.create_and_login_user(pool, &name, true).await;
    let guest =
        emby_db::repo::users::insert(pool, &format!("guest-{name}"), "", &json!({}), &json!({}))
            .await
            .unwrap();
    let renamed = format!("renamed-{name}");
    let sessions = format!("/Sessions?Id={sid}");
    let controlled = format!("{sessions}&ControllableByUserId={guest}");
    let list = async |path: &str| {
        app.get_auth(path, &token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Vec<Value>>()
            .await
            .unwrap()
    };
    app.post_auth(&format!("/Sessions/{sid}/Users/{guest}"), &token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(
        list(&controlled).await[0]["AdditionalUsers"][0]["UserName"],
        format!("guest-{name}")
    );
    app.post_auth(&format!("/Users/{guest}"), &token)
        .json(&json!({"Name": renamed, "Configuration": {}}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let updated = list(&controlled).await;
    let member = &updated[0]["AdditionalUsers"][0];
    assert_eq!(member["UserName"], renamed);
    assert_eq!(member["UserId"], guest.simple().to_string());
    assert!(member["UserInternalId"].is_number());
    let mut socket = app.open_ws(&format!("/socket?api_key={token}")).await;
    let snapshot = socket.sessions_snapshot().await;
    let current = snapshot
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["Id"] == sid)
        .unwrap();
    assert_eq!(&current["AdditionalUsers"][0], member);
    app.delete_auth(&format!("/Users/{guest}"), &token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert!(list(&controlled).await.is_empty());
    assert_eq!(list(&sessions).await[0]["AdditionalUsers"], json!([]));
}
