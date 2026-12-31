//! Integration tests for authentication endpoints.
//! Derived from openapi.json definitions.

use crate::common::{TestApp, test_database_url, test_pool};

/// POST /Users/AuthenticateByName — invalid credentials → 401
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_authenticate_by_name_invalid_credentials() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Users/AuthenticateByName")
        .json(&serde_json::json!({
            "Username": "nonexistent_user_xyz",
            "Pw": "wrong_password_xyz"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401, "Invalid credentials should return 401");
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(
        body.get("error_code").and_then(|v| v.as_str()),
        Some("Unauthorized")
    );
}

/// POST /Users/AuthenticateByName — missing username → 400
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_authenticate_by_name_missing_username() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Users/AuthenticateByName")
        .json(&serde_json::json!({ "Pw": "password" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400, "Missing username should return 400");
}

/// POST /Users/AuthenticateByName — empty body → 400 or 422
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_authenticate_by_name_empty_body() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Users/AuthenticateByName")
        .header("Content-Type", "application/json")
        .body("{}")
        .send()
        .await
        .unwrap();
    // Empty username is a validation error
    assert!(
        resp.status() == 400 || resp.status() == 422,
        "Empty body should return 400 or 422, got {}",
        resp.status()
    );
}

/// GET /Users/Public — no auth required → 200 with array body
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_get_public_users_no_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Users/Public").send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert!(
        body.is_array(),
        "GET /Users/Public should return a JSON array"
    );
}

/// GET /Users/Query — requires admin auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_query_users_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Users/Query").send().await.unwrap();
    assert_eq!(resp.status(), 401, "GET /Users/Query should require auth");
}

/// POST /Users/New — requires admin auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_create_user_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app
        .post("/Users/New")
        .json(&serde_json::json!({ "Name": "testuser", "Password": "pass" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401, "POST /Users/New should require auth");
}

/// X-Emby-Authorization header with invalid token → 401
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_invalid_token_returns_401() {
    let app = TestApp::spawn().await;
    let resp = app
        .get_auth("/Items", "invalid-token-that-does-not-exist")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401, "Invalid token should return 401");
    assert_eq!(
        resp.text().await.unwrap(),
        "Access token is invalid or expired."
    );
}

/// api_key query parameter with invalid key → 401
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_invalid_api_key_returns_401() {
    let app = TestApp::spawn().await;
    let resp = app
        .get("/Items?api_key=invalid-key-that-does-not-exist")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401, "Invalid api_key should return 401");
}

/// No auth header at all on a protected endpoint → Emby's plain-text 401.
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_no_auth_header_returns_401_with_error_body() {
    let app = TestApp::spawn().await;
    let resp = app.get("/Sessions").send().await.unwrap();
    assert_eq!(resp.status(), 401);
    assert_eq!(
        resp.text().await.unwrap(),
        "Access token is invalid or expired."
    );
}

/// Full auth flow: create user → authenticate → use token → logout
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_full_auth_flow() -> Result<(), Box<dyn std::error::Error>> {
    let app = TestApp::spawn_with_background_workers().await;
    let pool = &app.state.db;
    let resp = app.post("/Sessions/Logout").send().await?;
    assert_eq!(resp.status(), 401);

    let name = format!("auth-flow-{}", uuid::Uuid::new_v4().simple());
    let (user, token, session) = app.create_and_login_user(pool, &name, false).await;
    for endpoint in [
        "/Notifications/Services/Configured",
        "/Notifications/Services/Test",
        "/Notifications/Admin",
        "/emby/Webhooks/Test",
        "/Linlang/Webhooks/Test",
    ] {
        let denied = app
            .post_auth(endpoint, &token)
            .header("Content-Type", "application/json")
            .body("{")
            .send()
            .await?;
        assert_eq!(
            denied.status(),
            403,
            "{endpoint} must authorize before parsing"
        );
    }
    assert_eq!(
        app.get_auth("/Notifications/Types", &token)
            .send()
            .await?
            .status(),
        200
    );
    let device = format!("dev-{name}");
    let path = format!("/Users/{user}");
    let versions = || {
        sqlx::query_as::<_, (String, String)>(
            "SELECT s.xmin::text, u.xmin::text FROM sessions s JOIN users u ON u.id=s.user_id WHERE s.id=$1",
        )
        .bind(&session)
        .fetch_one(pool)
    };
    app.flush_background_workers().await?;
    let before = versions().await?;
    let cache = &app.state.session_cache;
    cache.remove_cached_session(&token).await;
    cache.cache_device_disabled(device.clone(), true).await;
    let denied = app.get_auth(&path, &token).send().await?;
    assert_eq!(denied.status(), 403);
    app.flush_background_workers().await?;
    assert_eq!(versions().await?, before, "denied cold request");

    cache.remove_cached_device_disabled(&device).await;
    let accepted = app.get_auth(&path, &token).send().await?;
    assert_eq!(accepted.status(), 200);
    app.flush_background_workers().await?;
    let active = versions().await?;
    assert_ne!(active.0, before.0);
    assert_ne!(active.1, before.1);

    // Logout itself passes through auth and queues one last heartbeat.
    let logout = app.post_auth("/Sessions/Logout", &token).send().await?;
    assert_eq!(logout.status(), 204);
    let revoked = versions().await?;
    app.flush_background_workers().await?;
    assert_eq!(versions().await?, revoked, "late heartbeat after logout");
    let rejected = app.get_auth(&path, &token).send().await?;
    assert_eq!(rejected.status(), 401);

    emby_db::repo::users::delete(pool, user).await?;
    sqlx::query("DELETE FROM devices WHERE id=$1")
        .bind(device)
        .execute(pool)
        .await?;
    Ok(())
}

async fn login_for_session_lock_test(
    pool: &sqlx::PgPool,
    id: uuid::Uuid,
    device: &str,
) -> (String, String) {
    let tx = emby_db::begin_tx(pool).await.unwrap();
    let user = emby_db::repo::users::lock_for_login(&tx, id)
        .await
        .unwrap()
        .unwrap();
    let session = emby_db::repo::sessions::login_tx(
        &tx,
        &user,
        emby_db::repo::sessions::SessionDevice {
            id: device,
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .unwrap();
    tx.commit().await.unwrap();
    (session.row.id, session.token)
}

#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn user_insert_policy_revocation_logout_and_delete_are_atomic() {
    let pool = test_pool().await;

    // 1. Inserting a disabled user immediately sets is_disabled = TRUE.
    let disabled_name = format!("disabled-user-{}", uuid::Uuid::new_v4().simple());
    let disabled_id = emby_db::repo::users::insert(
        &pool,
        &disabled_name,
        "",
        &serde_json::json!({ "IsDisabled": true }),
        &serde_json::json!({}),
    )
    .await
    .expect("Cannot insert disabled user");
    let disabled_row = emby_db::repo::users::get_by_id(&pool, disabled_id)
        .await
        .unwrap()
        .unwrap();
    assert!(disabled_row.is_disabled);
    assert!(
        !emby_db::repo::users::get_public(&pool, true)
            .await
            .unwrap()
            .iter()
            .any(|user| user.id == disabled_id)
    );
    let _ = emby_db::repo::users::delete(&pool, disabled_id)
        .await
        .unwrap();

    // 2. Atomic session+token creation, atomic logout, and atomic policy disable + revocation.
    let active_name = format!("active-user-{}", uuid::Uuid::new_v4().simple());
    let user_id = emby_db::repo::users::insert(
        &pool,
        &active_name,
        "",
        &serde_json::json!({ "IsDisabled": false }),
        &serde_json::json!({}),
    )
    .await
    .unwrap();
    let device_id = format!("login-{user_id}");
    let session_1 = format!("sess-1-{}", uuid::Uuid::new_v4().simple());
    let token_1 = format!("tok-1-{}", uuid::Uuid::new_v4().simple());
    emby_db::repo::sessions::upsert_with_access_token(
        &pool,
        &session_1,
        Some(user_id),
        &device_id,
        None,
        None,
        None,
        None,
        None,
        &serde_json::json!({}),
        &token_1,
    )
    .await
    .unwrap();
    assert!(
        emby_db::repo::sessions::get_by_token(&pool, &token_1)
            .await
            .unwrap()
            .is_some()
    );

    let token_stamp = || {
        sqlx::query_scalar::<_, String>(
            "SELECT xmin::text FROM session_access_tokens WHERE token = $1",
        )
        .bind(&token_1)
        .fetch_one(&pool)
    };
    let initial = token_stamp().await.unwrap();
    let reused = login_for_session_lock_test(&pool, user_id, &device_id).await;
    assert_eq!(reused.0, session_1);
    assert_eq!(reused.1, token_1);
    assert_eq!(token_stamp().await.unwrap(), initial);

    // Hold T until logout owns S and is waiting for T. A second login must
    // wait on S before reading any token, then see the committed logout.
    let mut barrier = pool.begin().await.unwrap();
    let blocker: i32 = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM session_access_tokens WHERE token = $1 FOR UPDATE",
    )
    .bind(&token_1)
    .fetch_one(&mut *barrier)
    .await
    .unwrap();
    let logout = tokio::spawn({
        let pool = pool.clone();
        let token = token_1.clone();
        async move { emby_db::repo::sessions::logout_by_access_token(&pool, &token).await }
    });
    let (logout_pid, _) = crate::common::wait_for_blocked_query(&mut barrier, blocker)
        .await
        .unwrap();
    let login = tokio::spawn({
        let pool = pool.clone();
        let device_id = device_id.clone();
        async move { login_for_session_lock_test(&pool, user_id, &device_id).await }
    });
    let (_, waiting) = crate::common::wait_for_blocked_query(&mut barrier, logout_pid)
        .await
        .unwrap();
    assert!(
        waiting.contains("FOR UPDATE") && waiting.contains("sessions"),
        "{waiting}"
    );
    barrier.commit().await.unwrap();
    logout.await.unwrap().unwrap();
    let (new_id, new_token) = login.await.unwrap();
    assert_ne!(new_id, session_1);
    assert_ne!(new_token, token_1);
    assert_eq!(
        emby_db::repo::sessions::get_by_token(&pool, &new_token)
            .await
            .unwrap()
            .unwrap()
            .id,
        new_id
    );
    assert!(
        emby_db::repo::sessions::get_by_token(&pool, &token_1)
            .await
            .unwrap()
            .is_none()
    );
    let sess_after_logout = emby_db::repo::sessions::get_by_id(&pool, &session_1)
        .await
        .unwrap()
        .unwrap();
    assert!(!sess_after_logout.is_active);

    // Issue a second session and revoke it atomically via policy disable.
    let session_2 = format!("sess-2-{}", uuid::Uuid::new_v4().simple());
    let token_2 = format!("tok-2-{}", uuid::Uuid::new_v4().simple());
    emby_db::repo::sessions::upsert_with_access_token(
        &pool,
        &session_2,
        Some(user_id),
        "dev-2",
        None,
        None,
        None,
        None,
        None,
        &serde_json::json!({}),
        &token_2,
    )
    .await
    .unwrap();
    let _ = emby_db::repo::users::update_policy(
        &pool,
        user_id,
        &serde_json::json!({ "IsDisabled": true }),
    )
    .await
    .unwrap();
    assert!(
        emby_db::repo::sessions::get_by_token(&pool, &token_2)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        emby_db::repo::sessions::get_by_token(&pool, &new_token)
            .await
            .unwrap()
            .is_none()
    );

    let device = emby_db::repo::devices::find_by_identifier(&pool, &device_id)
        .await
        .unwrap()
        .unwrap();
    let tx = emby_db::begin_tx(&pool).await.unwrap();
    assert!(
        emby_db::repo::devices::delete_tx(&tx, &device)
            .await
            .unwrap()
    );
    tx.commit().await.unwrap();

    // Attach a user image and verify user deletion cleans the user_images row.
    emby_db::repo::images::upsert_user_image(
        &pool,
        user_id,
        "Primary",
        0,
        &format!("/cache/user-{user_id}.jpg"),
        "avatar-tag",
        Some(200),
        Some(200),
        32,
        "jpeg",
    )
    .await
    .unwrap();
    let removed_user_images = emby_db::repo::users::delete(&pool, user_id).await.unwrap();
    assert_eq!(removed_user_images.len(), 1);
}

fn replace_database_name_in_url(url: &str, db_name: &str) -> String {
    let (without_query, query) = match url.split_once('?') {
        Some((base, q)) => (base, Some(q)),
        None => (url, None),
    };
    let slash_pos = without_query
        .rfind('/')
        .expect("database URL must contain a path slash");
    let prefix = &without_query[..=slash_pos];
    match query {
        Some(q) => format!("{prefix}{db_name}?{q}"),
        None => format!("{prefix}{db_name}"),
    }
}

/// Regression test covering:
/// 1. `POST /Users/{id}/Policy` omitting `IsDisabled` on a previously disabled
///    user must synchronize `users.is_disabled` to `false` (no split-brain).
/// 2. Legacy `POST /Users/{id}/Authenticate` must be reachable without an
///    existing access token.
/// 3. Login rejected for a disallowed device must NOT mutate `users.policy` in
///    DB prior to rejection.
/// 4. User-bound API keys must honor `EnableAllDevices` / `EnabledDevices`, and
///    cached API keys must still reject requests arriving from a disabled device.
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_auth_policy_disabled_sync_public_user_id_login_and_device_rejection() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;

    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let admin_name = format!("auth-adm-{suffix}");
    let alice_name = format!("auth-alice-{suffix}");
    let bob_name = format!("auth-bob-{suffix}");

    let admin_id = emby_db::repo::users::insert(
        &pool,
        &admin_name,
        "",
        &serde_json::json!({ "IsAdministrator": true, "EnableAllFolders": true }),
        &serde_json::json!({}),
    )
    .await
    .unwrap();
    let alice_id = emby_db::repo::users::insert(
        &pool,
        &alice_name,
        "",
        &serde_json::json!({ "IsAdministrator": false, "IsDisabled": false, "EnableAllFolders": true }),
        &serde_json::json!({}),
    )
    .await
    .unwrap();
    let bob_allowed_dev = format!("bob-allowed-{suffix}");
    let bob_denied_dev = format!("bob-denied-{suffix}");
    let bob_banned_dev = format!("bob-banned-{suffix}");
    let bob_id = emby_db::repo::users::insert(
        &pool,
        &bob_name,
        "",
        &serde_json::json!({
            "IsAdministrator": false,
            "IsDisabled": false,
            "EnableAllDevices": false,
            "EnabledDevices": [bob_allowed_dev]
        }),
        &serde_json::json!({}),
    )
    .await
    .unwrap();

    // Authenticate admin
    let admin_login: serde_json::Value = app
        .post("/Users/AuthenticateByName")
        .header(
            "X-Emby-Authorization",
            format!(r#"MediaBrowser Client="Test", Device="Test", DeviceId="adm-{suffix}", Version="1.0""#),
        )
        .json(&serde_json::json!({ "Username": admin_name, "Pw": "" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let admin_token = admin_login["AccessToken"].as_str().unwrap().to_string();

    // A malformed persisted preference is a response prerequisite for both
    // operations. Neither may provision an account or session on a 500.
    let original_preferences = {
        let mut runtime = app.state.runtime_config.write().await;
        let original = runtime.playback_track_preferences.clone();
        assert!(
            runtime
                .apply_setting("playback_track_preferences", Some("{}"))
                .is_err()
        );
        original
    };
    let rejected_name = format!("auth-rejected-{suffix}");
    let rejected = app
        .post_auth("/Users/New", &admin_token)
        .json(&serde_json::json!({ "Name": rejected_name }))
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), 500);
    assert!(
        !emby_db::repo::users::name_exists(&pool, &rejected_name)
            .await
            .unwrap()
    );
    let blocked_device = format!("auth-rejected-device-{suffix}");
    let rejected_login = app
        .post("/Users/AuthenticateByName")
        .header(
            "X-Emby-Authorization",
            format!(r#"MediaBrowser Client="Test", Device="Test", DeviceId="{blocked_device}", Version="1.0""#),
        )
        .json(&serde_json::json!({ "Username": alice_name, "Pw": "" }))
        .send()
        .await
        .unwrap();
    assert_eq!(rejected_login.status(), 500);
    let alice = emby_db::repo::users::get_by_id(&pool, alice_id)
        .await
        .unwrap()
        .unwrap();
    assert!(alice.last_login_at.is_none());
    assert!(alice.policy.get("AuthenticationProviderId").is_none());
    assert!(
        emby_db::repo::sessions::get_active_by_user_and_device(&pool, alice_id, &blocked_device)
            .await
            .unwrap()
            .is_none()
    );
    app.state
        .runtime_config
        .write()
        .await
        .playback_track_preferences = original_preferences;

    // 1. Disable Alice via Policy, then re-enable via partial policy omitting IsDisabled.
    let disable_alice = || {
        app.post_auth(&format!("/Users/{alice_id}/Policy"), &admin_token)
            .json(&serde_json::json!({
                "IsAdministrator": false,
                "IsDisabled": true,
                "EnableAllFolders": true
            }))
            .send()
    };
    let policy_state = async || {
        sqlx::query_as::<_, (String, i64)>(
            "SELECT u.xmin::text, (SELECT COUNT(*) FROM activity_log
                WHERE user_id = u.id AND type = 'user.policyupdated')
             FROM users u WHERE u.id = $1",
        )
        .bind(alice_id)
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    let original = policy_state().await;
    assert_eq!(disable_alice().await.unwrap().status(), 204);
    let disabled = policy_state().await;
    assert_ne!(disabled.0, original.0);
    assert_eq!(disabled.1, original.1 + 1);
    // A repeat sends the same partial policy without the normalized Live TV
    // flags. It must neither replace the tuple nor emit a second activity.
    assert_eq!(disable_alice().await.unwrap().status(), 204);
    assert_eq!(policy_state().await, disabled);

    let disabled_login = app
        .post("/Users/AuthenticateByName")
        .json(&serde_json::json!({ "Username": alice_name, "Pw": "" }))
        .send()
        .await
        .unwrap();
    assert_eq!(disabled_login.status(), 403);

    // Malformed replacement policies must not turn a disabled user back on.
    for invalid in [
        serde_json::json!([]),
        serde_json::json!({"IsDisabled": "false"}),
        serde_json::json!({"EnableAllFolders": 1}),
        serde_json::json!({"EnableAllDevices": null}),
        serde_json::json!({"EnabledDevices": ["phone", 1]}),
    ] {
        let response = app
            .post_auth(&format!("/Users/{alice_id}/Policy"), &admin_token)
            .json(&invalid)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400, "{invalid}");
        let stored = emby_db::repo::users::get_by_id(&pool, alice_id)
            .await
            .unwrap()
            .unwrap();
        assert!(stored.is_disabled);
        assert_eq!(stored.policy["IsDisabled"], true);
    }
    // Partial policy update omits IsDisabled (default false in effective_user_policy).
    let reenable_resp = app
        .post(&format!("/Users/{alice_id}/Policy"))
        .header("X-Emby-Token", &admin_token)
        .json(&serde_json::json!({
            "IsAdministrator": false,
            "EnableAllFolders": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(reenable_resp.status(), 204);

    let alice_row = emby_db::repo::users::get_by_id(&pool, alice_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !alice_row.is_disabled,
        "users.is_disabled must sync to false when policy omits IsDisabled"
    );
    let public_users: serde_json::Value = app
        .get("/Users/Public")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        public_users
            .as_array()
            .unwrap()
            .iter()
            .any(|u| u["Name"].as_str() == Some(alice_name.as_str())),
        "Re-enabled user must reappear in GET /Users/Public"
    );

    // 2. Unauthenticated POST /Users/{id}/Authenticate must succeed with valid credentials.
    let id_login_resp = app
        .post(&format!("/Users/{}/Authenticate", alice_id.simple()))
        .header(
            "X-Emby-Authorization",
            format!(r#"MediaBrowser Client="LegacyClient", Device="TV", DeviceId="alice-id-dev-{suffix}", Version="1.0""#),
        )
        .json(&serde_json::json!({ "Pw": "" }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        id_login_resp.status(),
        200,
        "Unauthenticated POST /Users/{{id}}/Authenticate must be public and succeed"
    );
    let id_login_body: serde_json::Value = id_login_resp.json().await.unwrap();
    assert_current_login_dates(&pool, alice_id, &id_login_body).await;
    assert!(
        id_login_body["AccessToken"]
            .as_str()
            .is_some_and(|t| !t.is_empty()),
        "POST /Users/{{id}}/Authenticate must issue an AccessToken"
    );

    // Wrong password on POST /Users/{id}/Authenticate returns 401.
    let bad_pw_resp = app
        .post(&format!("/Users/{}/Authenticate", alice_id.simple()))
        .json(&serde_json::json!({ "Pw": "wrong-password" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_pw_resp.status(), 401);

    // 3. Login denied by user device policy must NOT mutate users.policy in PostgreSQL.
    let denied_login = app
        .post("/Users/AuthenticateByName")
        .header(
            "X-Emby-Authorization",
            format!(r#"MediaBrowser Client="Test", Device="Test", DeviceId="{bob_denied_dev}", Version="1.0""#),
        )
        .json(&serde_json::json!({ "Username": bob_name, "Pw": "" }))
        .send()
        .await
        .unwrap();
    assert_eq!(denied_login.status(), 403);
    let bob_row_after_denied = emby_db::repo::users::get_by_id(&pool, bob_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        bob_row_after_denied
            .policy
            .get("AuthenticationProviderId")
            .is_none(),
        "Rejected device login must not mutate users.policy before authorization succeeds"
    );

    // 4. User-bound API key must enforce user_policy_allows_device, and cached API keys
    //    must still enforce global device disablement on subsequent requests from banned devices.
    let bob_api_key = format!("bob-key-{suffix}");
    sqlx::query(
        "INSERT INTO api_keys (key, name, user_id, app_version, ip_address) VALUES ($1, $2, $3, '1.0', '')",
    )
    .bind(&bob_api_key)
    .bind("BobScopedApp")
    .bind(bob_id)
    .execute(&pool)
    .await
    .unwrap();

    let denied_key_resp = app
        .get(&format!("/Users/{}", bob_id.simple()))
        .header("X-Emby-Token", &bob_api_key)
        .header("X-Emby-Device-Id", &bob_denied_dev)
        .send()
        .await
        .unwrap();
    assert!(
        denied_key_resp.status() == 401 || denied_key_resp.status() == 403,
        "User-bound API key from disallowed device must be rejected, got {}",
        denied_key_resp.status()
    );

    assert_one_device_load_for_cold_requests(&app, &bob_api_key, &bob_allowed_dev).await;
    let allowed_key_resp = app
        .get(&format!("/Users/{}", bob_id.simple()))
        .header("X-Emby-Token", &bob_api_key)
        .header("X-Emby-Device-Id", &bob_allowed_dev)
        .send()
        .await
        .unwrap();
    assert_eq!(
        allowed_key_resp.status(),
        200,
        "User-bound API key from allowed device must succeed"
    );

    let keys: serde_json::Value = app
        .get_auth("/Auth/Keys?Limit=5000", &admin_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let bound_key = keys["Items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["AccessToken"] == bob_api_key)
        .unwrap();
    assert_eq!(bound_key["UserId"], bob_id.simple().to_string());

    // Mark bob_banned_dev disabled in devices table; even though bob_api_key is now cached,
    // a request presenting bob_banned_dev MUST be rejected with 403.
    sqlx::query(
        "INSERT INTO devices (id, name, is_disabled) VALUES ($1, 'Banned Device', TRUE) \
         ON CONFLICT (id) DO UPDATE SET is_disabled = TRUE",
    )
    .bind(&bob_banned_dev)
    .execute(&pool)
    .await
    .unwrap();

    let banned_key_resp = app
        .get(&format!("/Users/{}", bob_id.simple()))
        .header("X-Emby-Token", &bob_api_key)
        .header("X-Emby-Device-Id", &bob_banned_dev)
        .send()
        .await
        .unwrap();
    assert_eq!(
        banned_key_resp.status(),
        403,
        "Cached API key must still block requests arriving from a disabled device"
    );

    // Cleanup
    let _ = sqlx::query("DELETE FROM api_keys WHERE key = $1")
        .bind(&bob_api_key)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM devices WHERE id = ANY($1)")
        .bind(&[
            bob_banned_dev,
            bob_allowed_dev,
            format!("adm-{suffix}"),
            format!("alice-id-dev-{suffix}"),
        ])
        .execute(&pool)
        .await;
    let _ = emby_db::repo::users::delete(&pool, bob_id).await;
    let _ = emby_db::repo::users::delete(&pool, alice_id).await;
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
}

async fn assert_one_device_load_for_cold_requests(app: &TestApp, key: &str, device: &str) {
    use emby_app::authentication::RequestDeviceInfo;
    let accounts = app.state.accounts();
    let mut barrier = app.state.db.begin().await.unwrap();
    let blocker: i32 =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM api_keys WHERE key=$1 FOR UPDATE")
            .bind(key)
            .fetch_one(&mut *barrier)
            .await
            .unwrap();
    let loads = std::cell::Cell::new(0);
    let requests = futures_util::future::join_all((0..8).map(|_| {
        accounts.authenticate_token(
            key,
            || Some(device.into()),
            |_, _| {
                loads.set(loads.get() + 1);
                RequestDeviceInfo {
                    device_id: device.into(),
                    client_name: None,
                    device_name: None,
                    version: None,
                    remote_end_point: None,
                    has_client_identity: false,
                    has_client_endpoint: false,
                }
            },
        )
    }));
    let release = async {
        crate::common::wait_for_blocked_query(&mut barrier, blocker)
            .await
            .unwrap();
        barrier.rollback().await.unwrap();
    };
    let (sessions, ()) = tokio::join!(requests, release);
    for result in sessions {
        assert_eq!(result.unwrap().device_id, device);
    }
    assert_eq!(loads.get(), 1);
}

async fn assert_login_audits_atomic(app: &TestApp, pool: &sqlx::PgPool, admin_token: &str) {
    let name = "login-audit";
    let device = "login-audit-device";
    let policy = serde_json::json!({ "EnableAllDevices": true });
    let uid = emby_db::repo::users::insert(pool, name, "", &policy, &serde_json::json!({}))
        .await
        .unwrap();
    let by_id = format!("/Users/{uid}/Authenticate");
    // Fail the second audit write after the first one and token insertion.
    sqlx::query(
        "ALTER TABLE activity_log ADD CONSTRAINT fail_first_login_audit CHECK (type <> 'user.policyupdated') NOT VALID",
    ).execute(pool).await.unwrap();
    for path in ["/Users/AuthenticateByName", by_id.as_str()] {
        let failed = app
            .post(path)
            .header("X-Emby-Device-Id", device)
            .json(&serde_json::json!({ "Username": name, "Pw": "" }))
            .send()
            .await
            .unwrap();
        assert_eq!(failed.status(), 500);
        let user = emby_db::repo::users::get_by_id(pool, uid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(user.policy, policy);
        assert!(user.last_login_at.is_none());
        assert!(
            app.state
                .authorization
                .cached_parsed_policy(uid)
                .await
                .is_none()
        );
        assert!(
            emby_db::repo::devices::find_by_identifier(pool, device)
                .await
                .unwrap()
                .is_none()
        );
        let no_writes: bool = sqlx::query_scalar(
            "SELECT NOT EXISTS(SELECT FROM sessions WHERE user_id = $1)
             AND NOT EXISTS(SELECT FROM activity_log WHERE user_id = $1)
             AND NOT EXISTS(SELECT FROM activity_log_user_ids WHERE user_id = $1)",
        )
        .bind(uid)
        .fetch_one(pool)
        .await
        .unwrap();
        assert!(no_writes);
    }
    sqlx::query("ALTER TABLE activity_log DROP CONSTRAINT fail_first_login_audit")
        .execute(pool)
        .await
        .unwrap();
    let (token, sid) = app.authenticate(name, device).await;
    // A device can authenticate again mid-playback without re-sending its
    // client metadata or capabilities. The existing session remains active.
    let guest = emby_db::repo::users::get_by_name(pool, "sole_admin")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        app.post_auth(
            "/Sessions/Capabilities?PlayableMediaTypes=Video&SupportedCommands=Pause&SupportsMediaControl=true",
            &token,
        )
        .send()
        .await
        .unwrap()
        .status(),
        204
    );
    let add_user_path = format!("/Sessions/{sid}/Users/{}", guest.id);
    // Non-admins cannot attach arbitrary users (or admins) to a session (M1-P1-6).
    assert_eq!(
        app.post_auth(&add_user_path, &token)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        app.post_auth(&add_user_path, admin_token)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    let library = crate::common::insert_test_library(pool, "Relogin", "movies").await;
    let mut movie = crate::common::empty_media_insert("Relogin".into(), "Movie", library);
    movie.path = Some("/media/relogin.mkv".into());
    let item_id = emby_db::repo::items::insert(pool, &movie).await.unwrap();
    emby_db::repo::sessions::update_now_playing(pool, &sid, Some(item_id), Some(12345))
        .await
        .unwrap();
    let second: serde_json::Value = app
        .post(&by_id)
        .header("X-Emby-Device-Id", device)
        .json(&serde_json::json!({ "Pw": "" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(second["AccessToken"], token);
    assert_eq!(second["SessionInfo"]["Id"], sid);
    let info = &second["SessionInfo"];
    assert_eq!(info["DeviceName"], "Test");
    assert_eq!(info["Client"], "IntegrationTest");
    assert_eq!(info["PlayableMediaTypes"][0], "Video");
    assert_eq!(info["SupportedCommands"][0], "Pause");
    assert_eq!(info["SupportsRemoteControl"], true);
    assert_eq!(info["AdditionalUsers"][0]["UserName"], guest.name);
    assert_eq!(info["NowPlayingItem"]["Name"], "Relogin");
    assert_eq!(info["PlayState"]["PositionTicks"], 12345);
    assert!(info.get("AccessToken").is_none());
    assert!(info.get("LinlangSessionState").is_none());
    let active: serde_json::Value = app
        .get_auth(&format!("/Sessions?Id={sid}"), &token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(info, &active[0]);
    let events: Vec<String> =
        sqlx::query_scalar("SELECT type FROM activity_log WHERE user_id = $1 ORDER BY id")
            .bind(uid)
            .fetch_all(pool)
            .await
            .unwrap();
    assert_eq!(
        events,
        [
            "user.authenticated",
            "user.policyupdated",
            "user.authenticated"
        ]
    );
}

/// Regression test on a fresh isolated database covering:
/// - `/Setup/Status` and `/Setup/InitialAdmin` first-run lifecycle
/// - Refusing self-deletion (`DELETE /Users/{self}`)
/// - Refusing deletion, demotion, or disabling of the last remaining active
///   administrator (both via user session and unbound admin API key)
/// - Allowing deletion/demotion/disabling once a second active administrator exists
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_last_active_administrator_cannot_be_deleted_demoted_or_disabled() {
    let base_db_url = test_database_url();
    let admin_db_url = replace_database_name_in_url(&base_db_url, "postgres");
    let isolated_db_name = format!(
        "linlang_admin_guard_{}_test",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );
    let isolated_db_url = replace_database_name_in_url(&base_db_url, &isolated_db_name);

    let maintenance_pool = emby_db::pool::create_pool(&admin_db_url, 2)
        .await
        .expect("Cannot connect to postgres maintenance database");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"CREATE DATABASE "{isolated_db_name}""#
    )))
    .execute(&maintenance_pool)
    .await
    .expect("Cannot create isolated test database");

    let test_result = tokio::spawn({
        let isolated_db_url = isolated_db_url.clone();
        async move {
            let app = TestApp::spawn_with_database_url(isolated_db_url.clone()).await;
            let pool = emby_db::pool::create_pool(&isolated_db_url, 4)
                .await
                .unwrap();

            // 1. First-run setup creates the sole initial administrator.
            let status_before: serde_json::Value = app
                .get("/Setup/Status")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(status_before["NeedsInitialAdmin"], true);

            let initial = || app.post("/Setup/InitialAdmin")
                .json(&serde_json::json!({
                    "Username": "sole_admin",
                    "Password": "StrongPassword123!"
                }))
                .send();
            let (left, right) = tokio::join!(initial(), initial());
            let mut statuses = [left.unwrap().status().as_u16(), right.unwrap().status().as_u16()];
            statuses.sort();
            assert_eq!(statuses, [204, 409]);
            let status_after: serde_json::Value = app.get("/Setup/Status").send().await.unwrap()
                .json().await.unwrap();
            assert_eq!(status_after["NeedsInitialAdmin"], false);
            assert_eq!(emby_db::repo::users::get_all(&pool).await.unwrap().len(), 1);

            let duplicate_setup = app
                .post("/Setup/InitialAdmin")
                .json(&serde_json::json!({
                    "Username": "another_admin",
                    "Password": "StrongPassword123!"
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(duplicate_setup.status(), 409);

            // Authenticate sole_admin
            let login: serde_json::Value = app
                .post("/Users/AuthenticateByName")
                .header(
                    "X-Emby-Authorization",
                    r#"MediaBrowser Client="Test", Device="Test", DeviceId="sole-admin-dev", Version="1.0""#,
                )
                .json(&serde_json::json!({
                    "Username": "sole_admin",
                    "Pw": "StrongPassword123!"
                }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let admin_token = login["AccessToken"].as_str().unwrap().to_string();
            let admin_id = login["User"]["Id"].as_str().unwrap().to_string();

            assert_user_directory(&app, &pool, &admin_token).await;
            assert_login_audits_atomic(&app, &pool, &admin_token).await;
            // Create a non-admin member and an unbound admin API key
            let member: serde_json::Value = app
                .post("/Users/New")
                .header("X-Emby-Token", &admin_token)
                .json(&serde_json::json!({ "Name": "member" }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let member_id = member["Id"].as_str().unwrap().to_string();

            assert_eq!(
                app.post("/Auth/Keys?app=AdminGuard")
                    .header("X-Emby-Token", &admin_token)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                204
            );
            let keys: serde_json::Value = app
                .get("/Auth/Keys")
                .header("X-Emby-Token", &admin_token)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let api_key = keys["Items"][0]["AccessToken"]
                .as_str()
                .unwrap()
                .to_string();

            // 2. Sole active admin cannot be deleted (by self or via unbound API key),
            //    demoted, or disabled.
            let del_self = app
                .delete(&format!("/Users/{admin_id}"))
                .header("X-Emby-Token", &admin_token)
                .send()
                .await
                .unwrap();
            assert_eq!(
                del_self.status(),
                400,
                "Admin must not be able to delete themselves / last active admin"
            );

            let del_via_key = app
                .post(&format!("/Users/{admin_id}/Delete"))
                .header("X-Emby-Token", &api_key)
                .send()
                .await
                .unwrap();
            assert_eq!(
                del_via_key.status(),
                400,
                "Even an unbound API key must not delete the last active admin"
            );

            let demote_sole = app
                .post(&format!("/Users/{admin_id}/Policy"))
                .header("X-Emby-Token", &api_key)
                .json(&serde_json::json!({
                    "IsAdministrator": false,
                    "IsDisabled": false
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(
                demote_sole.status(),
                400,
                "Must not demote the last active administrator"
            );

            let disable_sole = app
                .post(&format!("/Users/{admin_id}/Policy"))
                .header("X-Emby-Token", &api_key)
                .json(&serde_json::json!({
                    "IsAdministrator": true,
                    "IsDisabled": true
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(
                disable_sole.status(),
                400,
                "Must not disable the last active administrator"
            );

            // 3. Promote member to a second active admin.
            let promote_member = app
                .post(&format!("/Users/{member_id}/Policy"))
                .header("X-Emby-Token", &admin_token)
                .json(&serde_json::json!({
                    "IsAdministrator": true,
                    "IsDisabled": false
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(promote_member.status(), 204);

            // sole_admin STILL cannot delete themselves even with a second admin present.
            let del_self_with_two = app
                .delete(&format!("/Users/{admin_id}"))
                .header("X-Emby-Token", &admin_token)
                .send()
                .await
                .unwrap();
            assert_eq!(
                del_self_with_two.status(),
                400,
                "Admin must not delete their own active account"
            );

            // With member active as admin, unbound API key CAN demote sole_admin.
            let demote_first = app
                .post(&format!("/Users/{admin_id}/Policy"))
                .header("X-Emby-Token", &api_key)
                .json(&serde_json::json!({
                    "IsAdministrator": false,
                    "IsDisabled": false
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(demote_first.status(), 204);

            // Now member is the sole active admin -> disabling member MUST fail with 400.
            let disable_new_sole = app
                .post(&format!("/Users/{member_id}/Policy"))
                .header("X-Emby-Token", &api_key)
                .json(&serde_json::json!({
                    "IsAdministrator": true,
                    "IsDisabled": true
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(
                disable_new_sole.status(),
                400,
                "Must not disable the remaining sole active administrator"
            );

            // Deleting the now-demoted non-admin user via API key MUST succeed.
            let del_demoted = app
                .delete(&format!("/Users/{admin_id}"))
                .header("X-Emby-Token", &api_key)
                .send()
                .await
                .unwrap();
            assert_eq!(del_demoted.status(), 204);

            let (removed_id, removed_token, _) = app
                .create_and_login_user(&pool, "deleted-admin", true)
                .await;
            // A session-write failure must roll back the credential update,
            // token removal and, during recovery, consumption of the PIN.
            sqlx::query(
                "ALTER TABLE sessions ADD CONSTRAINT fail_session_revoke CHECK (is_active) NOT VALID",
            ).execute(&pool).await.unwrap();
            let failed_change = app
                .post_auth(&format!("/Users/{removed_id}/Password"), &api_key)
                .json(&serde_json::json!({ "NewPw": "not-committed" }))
                .send().await.unwrap();
            assert_eq!(failed_change.status(), 500);
            assert!(emby_db::repo::users::get_by_id(&pool, removed_id)
                .await.unwrap().unwrap().password_hash.is_empty());
            assert!(emby_db::repo::sessions::get_by_token(&pool, &removed_token)
                .await.unwrap().unwrap().is_active);
            let pin_key = "forgot_password_pin";
            emby_db::repo::settings::set(&pool, pin_key, "single-use").await.unwrap();
            let failed_reset = emby_db::repo::users::redeem_password_reset_pin_state(&pool, |_| {
                Ok::<_, emby_db::DbError>(emby_db::repo::users::PasswordResetRedeemDecision::ClearPassword(removed_id))
            }).await;
            assert!(failed_reset.is_err());
            assert_eq!(emby_db::repo::settings::get(&pool, pin_key).await.unwrap().as_deref(), Some("single-use"));
            sqlx::query("ALTER TABLE sessions DROP CONSTRAINT fail_session_revoke")
                .execute(&pool).await.unwrap();
            assert_eq!(
                app.get_auth("/Auth/Keys", &removed_token)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                200
            );
            assert!(app.state.session_cache.cached_session(&removed_token).await.is_some());
            assert_password_reset_ownership(&app,&pool,&api_key).await;
            assert_account_audits_atomic(&app, &pool, &api_key, removed_id, &removed_token).await;
            let removed = app.delete_auth(&format!("/Users/{removed_id}"), &api_key)
                .send().await.unwrap();
            assert_eq!(removed.status(), 204);
            assert!(emby_db::repo::users::get_by_id(&pool, removed_id).await.unwrap().is_none());
            assert!(app.state.session_cache.cached_session(&removed_token).await.is_none());
            assert_eq!(
                app.get_auth("/Auth/Keys", &removed_token)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                401
            );

            pool.close().await;
            drop(app);
        }
    })
    .await;

    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"DROP DATABASE IF EXISTS "{isolated_db_name}" WITH (FORCE)"#
    )))
    .execute(&maintenance_pool)
    .await;
    maintenance_pool.close().await;

    if let Err(err) = test_result {
        std::panic::resume_unwind(err.into_panic());
    }
}

#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn login_rate_limiting_exempts_lan_ignores_spoofed_proxy_headers_and_locks_public_ip() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let (_, admin_token, _) = app
        .create_and_login_user(&pool, &format!("rl-admin-{suffix}"), true)
        .await;
    let victim = format!("rl-victim-{suffix}");
    let victim_id = emby_db::repo::users::insert(
        &pool,
        &victim,
        &emby_app::user_helpers::password_hash_for("CorrectPass!1").unwrap(),
        &emby_app::user_helpers::default_user_policy(),
        &emby_app::user_helpers::default_user_configuration(),
    )
    .await
    .unwrap();

    // Ensure direct mode (IsBehindProxy = false): spoofed X-Forwarded-For must be ignored.
    assert_eq!(
        app.post_auth("/System/Configuration", &admin_token)
            .json(&serde_json::json!({ "IsBehindProxy": false }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    for _ in 0..6 {
        let resp = app
            .post("/Users/AuthenticateByName")
            .header("X-Forwarded-For", "203.0.113.77")
            .json(&serde_json::json!({ "Username": victim, "Pw": "wrong" }))
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            401,
            "Spoofed X-Forwarded-For must not trigger public rate limit when IsBehindProxy is false"
        );
    }

    // Enable proxy mode: LAN forwarded IP remains exempt, public forwarded IP locks out after 5 failures.
    assert_eq!(
        app.post_auth("/System/Configuration", &admin_token)
            .json(&serde_json::json!({ "IsBehindProxy": true }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    for _ in 0..6 {
        let resp = app
            .post("/Users/AuthenticateByName")
            .header("X-Forwarded-For", "192.168.50.10")
            .json(&serde_json::json!({ "Username": victim, "Pw": "wrong" }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 401, "LAN clients must remain exempt");
    }

    let attacker_ip = "203.0.113.99";
    for _ in 0..5 {
        let resp = app
            .post("/Users/AuthenticateByName")
            .header("X-Forwarded-For", attacker_ip)
            .json(&serde_json::json!({ "Username": victim, "Pw": "wrong" }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 401);
    }
    let blocked = app
        .post("/Users/AuthenticateByName")
        .header("X-Forwarded-For", attacker_ip)
        .json(&serde_json::json!({ "Username": victim, "Pw": "CorrectPass!1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(blocked.status(), 429);
    assert!(blocked.headers().contains_key("retry-after"));

    // Alternating to `/Users/{id}/Authenticate` or spoofing a leftmost loopback IP
    // in X-Forwarded-For (as appended by Nginx) must NOT bypass the lockout.
    let blocked_by_id = app
        .post(&format!("/Users/{}/Authenticate", victim_id.simple()))
        .header("X-Forwarded-For", attacker_ip)
        .json(&serde_json::json!({ "Pw": "CorrectPass!1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(blocked_by_id.status(), 429);

    let blocked_spoofed_xff = app
        .post("/Users/AuthenticateByName")
        .header("X-Forwarded-For", format!("127.0.0.1, {attacker_ip}"))
        .json(&serde_json::json!({ "Username": victim, "Pw": "CorrectPass!1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(blocked_spoofed_xff.status(), 429);

    // A different public IP can still authenticate legitimately and records its IP.
    let legit = app
        .post("/Users/AuthenticateByName")
        .header("X-Forwarded-For", "198.51.100.21")
        .json(&serde_json::json!({ "Username": victim, "Pw": "CorrectPass!1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(legit.status(), 200);
    let legit_body: serde_json::Value = legit.json().await.unwrap();
    assert_eq!(legit_body["SessionInfo"]["RemoteEndPoint"], "198.51.100.21");

    // Restore IsBehindProxy = false for sibling tests sharing the pool.
    assert_eq!(
        app.post_auth("/System/Configuration", &admin_token)
            .json(&serde_json::json!({ "IsBehindProxy": false }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    let _ = emby_db::repo::users::delete(&pool, victim_id).await;
}

#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn linlang_atomic_user_creation_and_private_collection_cascade_on_user_delete() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let (_, admin_token, _) = app
        .create_and_login_user(&pool, &format!("atomic-admin-{suffix}"), true)
        .await;

    let unique_name = format!("atomic_user_{suffix}");
    let created = app
        .post_auth("/Linlang/Users", &admin_token)
        .json(&serde_json::json!({
            "Name": unique_name,
            "Password": "AtomicUserPass!9"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 200);
    let created_json: serde_json::Value = created.json().await.unwrap();
    let user_id_str = created_json["Id"].as_str().unwrap().to_string();
    let user_uuid = uuid::Uuid::parse_str(&user_id_str).unwrap();
    assert_eq!(
        created_json["Policy"]["EnableContentDownloading"],
        serde_json::json!(false),
        "new users created via /Linlang/Users must default EnableContentDownloading to false"
    );

    assert_account_name_conflicts(&app, &pool, &admin_token, user_uuid, &unique_name).await;
    // Empty password login must be rejected immediately (zero empty-password window).
    let empty_pw_login = app
        .post("/Users/AuthenticateByName")
        .json(&serde_json::json!({ "Username": unique_name, "Pw": "" }))
        .send()
        .await
        .unwrap();
    assert_eq!(empty_pw_login.status(), 401);

    // Configured password succeeds immediately.
    let login = app
        .post("/Users/AuthenticateByName")
        .json(&serde_json::json!({ "Username": unique_name, "Pw": "AtomicUserPass!9" }))
        .send()
        .await
        .unwrap();
    assert_eq!(login.status(), 200);
    let user_token = login.json::<serde_json::Value>().await.unwrap()["AccessToken"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(!user_token.is_empty());

    // User owns a private collection with a polymorphic Collection image row;
    // deleting the user must CASCADE delete the private collection AND clean up
    // its polymorphic `images` row, never turning user_id NULL (public collection).
    let col_id =
        emby_db::repo::collections::insert(&pool, "PrivateSecretBoxSet", Some(user_uuid), false)
            .await
            .unwrap();
    emby_db::repo::images::upsert_owner_image(
        &pool,
        "Collection",
        col_id,
        "Primary",
        Some(0),
        "/tmp/nonexistent-private-collection-cover.jpg",
        "privtag123",
        Some(600),
        Some(900),
        1234,
        "jpg",
    )
    .await
    .unwrap();

    let del_resp = app
        .delete_auth(&format!("/Users/{user_id_str}"), &admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), 204);

    let remaining = emby_db::repo::collections::get_by_id(&pool, col_id)
        .await
        .unwrap();
    assert!(
        remaining.is_none(),
        "deleting user {user_uuid} must cascade-delete private collection {col_id} instead of making it public"
    );
    let remaining_img = emby_db::repo::images::get_owner_image_path_and_tag(
        &pool,
        "Collection",
        col_id,
        "Primary",
        0,
    )
    .await
    .unwrap();
    assert!(
        remaining_img.is_none(),
        "deleting user {user_uuid} must also delete polymorphic Collection image rows"
    );
}

#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn linlang_creation_copies_only_selected_permissions() {
    use crate::common::{detached_content, insert_test_library, with_isolated_app};
    use emby_db::repo::users;
    use serde_json::{Value, json};
    use uuid::Uuid;

    with_isolated_app(|app, pool| async move {
        let (admin, token, _) = app.create_and_login_user(&pool, "admin", true).await;
        let allowed = insert_test_library(&pool, "Family", "movies")
            .await
            .to_string();
        let hidden = insert_test_library(&pool, "Private", "movies")
            .await
            .to_string();
        let source = users::insert(
            &pool,
            "source",
            "",
            &json!({
                "IsAdministrator": false, "EnableAllFolders": false, "EnabledFolders": [allowed],
                "MaxParentalRating": 9, "BlockedTags": ["Violence"],
                "EnableVideoPlaybackTranscoding": false, "RemoteClientBitrateLimit": 4000000,
                "SimultaneousStreamLimit": 2, "EnableContentDeletion": true,
                "EnableContentDownloading": true, "EnableRemoteControlOfOtherUsers": true,
                "EnableAllDevices": false, "EnabledDevices": ["phone"]
            }),
            &json!({"AudioLanguagePreference": "jpn"}),
        )
        .await
        .unwrap();
        let ordinary = app.authenticate_token("source", "phone").await;
        sqlx::query(
            "INSERT INTO user_item_data (user_id, content_id, played) VALUES ($1, $2, true)",
        )
        .bind(source)
        .bind(detached_content(&pool, "Movie").await)
        .execute(&pool)
        .await
        .unwrap();

        let create = |actor: &str, name: &str, from: Option<Uuid>, groups: &[&str]| {
            app.post_auth("/Linlang/Users", actor)
                .json(&json!({
                    "Name": name, "Password": "MemberPass!7",
                    "CopyFromUserId": from, "UserCopyOptions": groups
                }))
                .send()
        };
        let all: &[&str] = &["Libraries", "ParentalControl", "Playback"];
        let denied = create(&ordinary, "member", Some(source), all)
            .await
            .unwrap();
        assert_eq!(denied.status(), 403);
        let created = create(&token, "member", Some(source), all).await.unwrap();
        assert_eq!(created.status(), 200);
        let user: Value = created.json().await.unwrap();
        let id = Uuid::parse_str(user["Id"].as_str().unwrap()).unwrap();
        let policy = &user["Policy"];
        assert_eq!(policy["EnableAllFolders"], false);
        assert_eq!(policy["EnabledFolders"], json!([allowed]));
        assert_eq!(policy["MaxParentalRating"], 9);
        assert_eq!(policy["BlockedTags"], json!(["Violence"]));
        assert_eq!(policy["EnableVideoPlaybackTranscoding"], false);
        assert_eq!(policy["RemoteClientBitrateLimit"], 4_000_000);
        assert_eq!(policy["SimultaneousStreamLimit"], 2);
        for key in [
            "IsAdministrator",
            "EnableContentDeletion",
            "EnableContentDownloading",
            "EnableRemoteControlOfOtherUsers",
        ] {
            assert_eq!(policy[key], false, "{key}");
        }
        assert_eq!(policy["EnableAllDevices"], true);
        assert_eq!(policy["EnabledDevices"], json!([]));
        assert!(policy.get("AuthenticationProviderId").is_none());
        assert!(
            user["Configuration"]
                .get("AudioLanguagePreference")
                .is_none()
        );
        let inherited: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT FROM sessions WHERE user_id = $1)
                 OR EXISTS (SELECT FROM user_item_data WHERE user_id = $1)",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(!inherited);

        let login = |password: &str| {
            app.post("/Users/AuthenticateByName")
                .json(&json!({"Username":"member", "Pw":password}))
                .send()
        };
        assert_eq!(login("").await.unwrap().status(), 401);
        let logged_in = login("MemberPass!7").await.unwrap();
        assert_eq!(logged_in.status(), 200);
        let member: Value = logged_in.json().await.unwrap();
        // Login initializes AuthenticationProviderId on the new account.
        for (key, value) in policy.as_object().unwrap() {
            assert_eq!(&member["User"]["Policy"][key], value, "{key}");
        }
        let views = app
            .get_auth(
                &format!("/Users/{id}/Views"),
                member["AccessToken"].as_str().unwrap(),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(views.status(), 200);
        let views: Value = views.json().await.unwrap();
        let libraries = views["Items"].as_array().unwrap();
        assert!(libraries.iter().any(|v| v["Id"] == allowed));
        assert!(libraries.iter().all(|v| v["Id"] != hidden));

        let partial = create(&token, "limited", Some(source), &["Libraries"])
            .await
            .unwrap();
        assert_eq!(partial.status(), 200);
        let partial: Value = partial.json().await.unwrap();
        assert_eq!(partial["Policy"]["EnabledFolders"], json!([allowed]));
        assert!(partial["Policy"].get("MaxParentalRating").is_none());
        assert_eq!(partial["Policy"]["BlockedTags"], json!([]));
        assert_eq!(partial["Policy"]["EnableVideoPlaybackTranscoding"], true);
        assert_eq!(partial["Policy"]["SimultaneousStreamLimit"], 0);

        let broken = users::insert(
            &pool,
            "broken",
            "",
            &json!({
                "IsAdministrator": false, "EnableAllFolders": false, "EnabledFolders": "bad"
            }),
            &json!({}),
        )
        .await
        .unwrap();
        for (from, groups, status) in [
            (Some(admin), all, 400),
            (Some(broken), all, 400),
            (Some(Uuid::new_v4()), all, 404),
            (None, all, 400),
            (Some(source), &[], 400),
            (Some(source), &["Libraries", "UserPolicy"], 400),
        ] {
            let response = create(&token, "rejected", from, groups).await.unwrap();
            assert_eq!(response.status(), status, "{from:?} {groups:?}");
        }
        assert!(
            users::get_by_name(&pool, "rejected")
                .await
                .unwrap()
                .is_none()
        );
    })
    .await;
}

// This database is private to the administrator test. An audit failure must
// roll back the mutation and session revocations together before a retry.
async fn assert_account_audits_atomic(
    app: &TestApp,
    pool: &sqlx::PgPool,
    admin: &str,
    id: uuid::Uuid,
    token: &str,
) {
    use emby_db::repo::{sessions, users};
    use serde_json::json;

    let before = users::get_by_id(pool, id).await.unwrap().unwrap();
    let source = users::insert(
        pool,
        "copy-source",
        "",
        &json!({"IsAdministrator":false}),
        &json!({}),
    )
    .await
    .unwrap();
    sqlx::query(
        "ALTER TABLE activity_log ADD CONSTRAINT fail_account_audit CHECK (
            type NOT IN ('user.created','user.passwordchanged','user.policyupdated','user.deleted')
        ) NOT VALID",
    )
    .execute(pool)
    .await
    .unwrap();
    for (path, from, options) in [
        ("/Users/New", id, json!(["UserConfiguration", "UserData"])),
        ("/Linlang/Users", source, json!(["Libraries"])),
    ] {
        let failed = app
            .post_auth(path, admin)
            .json(&json!({
                "Name": "rolled-back",
                "CopyFromUserId": from,
                "UserCopyOptions": options
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(failed.status(), 500);
        assert!(
            users::get_by_name(pool, "rolled-back")
                .await
                .unwrap()
                .is_none()
        );
    }
    let account = format!("/Users/{id}");
    for request in [
        app.post_auth(&format!("{account}/Password"), admin)
            .json(&json!({"NewPw":"rolled-back"})),
        app.post_auth(&format!("{account}/Policy"), admin)
            .json(&json!({"IsDisabled":true})),
        app.delete_auth(&account, admin),
    ] {
        assert_eq!(request.send().await.unwrap().status(), 500);
        let after = users::get_by_id(pool, id).await.unwrap().unwrap();
        assert_eq!(after.password_hash, before.password_hash);
        assert_eq!(after.policy, before.policy);
        assert!(
            sessions::get_by_token(pool, token)
                .await
                .unwrap()
                .unwrap()
                .is_active
        );
        assert_eq!(
            app.get_auth("/Auth/Keys", token)
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }
    sqlx::query("ALTER TABLE activity_log DROP CONSTRAINT fail_account_audit")
        .execute(pool)
        .await
        .unwrap();
}

// The surrounding test supplies a database dedicated to this app. Its rollback
// probe has left an invalid PIN record which must never be silently replaced.
async fn assert_password_reset_ownership(app: &TestApp, pool: &sqlx::PgPool, admin: &str) {
    use emby_db::repo::settings;
    use serde_json::{Value, json};
    let key = "forgot_password_pin";
    let (first, _, _) = app.create_and_login_user(pool, "reset-first", false).await;
    let (second, _, _) = app.create_and_login_user(pool, "reset-second", false).await;
    let issue = |name: &str| {
        app.post("/Users/ForgotPassword")
            .json(&json!({"EnteredUsername":name}))
            .send()
    };
    let redeem = |pin: &str| {
        app.post("/Users/ForgotPassword/Pin")
            .json(&json!({"Pin":pin}))
            .send()
    };
    assert_eq!(issue("reset-first").await.unwrap().status(), 500);
    assert_eq!(redeem("123456").await.unwrap().status(), 500);
    assert_eq!(
        settings::get(pool, key).await.unwrap().as_deref(),
        Some("single-use")
    );
    settings::apply_batch(pool, &[(key, None)]).await.unwrap();
    let (a, b) = tokio::join!(issue("reset-first"), issue("reset-second"));
    assert_eq!(a.unwrap().status(), 200);
    assert_eq!(b.unwrap().status(), 200);
    let record: Value =
        serde_json::from_str(&settings::get(pool, key).await.unwrap().unwrap()).unwrap();
    let owner = uuid::Uuid::parse_str(record["UserIds"][0].as_str().unwrap()).unwrap();
    assert!(owner == first || owner == second);
    let pin = record["Pin"].as_str().unwrap();
    let file = app.state.config.data_dir.join("passwordreset.txt");
    assert_eq!(
        tokio::fs::read_to_string(&file)
            .await
            .unwrap()
            .lines()
            .next(),
        Some(format!("Linlang password reset PIN: {pin}").as_str())
    );
    let (a, b) = tokio::join!(redeem(pin), redeem(pin));
    let a = a.unwrap().json::<Value>().await.unwrap();
    let b = b.unwrap().json::<Value>().await.unwrap();
    assert_ne!(
        a["Success"].as_bool().unwrap(),
        b["Success"].as_bool().unwrap()
    );
    assert!(!file.try_exists().unwrap());
    assert!(settings::get(pool, key).await.unwrap().is_none());

    let change = |id, fields: Value| {
        app.post_auth(&format!("/Users/{id}/Password"), admin)
            .json(&fields)
            .send()
    };
    assert_eq!(issue("reset-first").await.unwrap().status(), 200);
    let record = settings::get(pool, key).await.unwrap().unwrap();
    let first_pin = serde_json::from_str::<Value>(&record).unwrap()["Pin"]
        .as_str()
        .unwrap()
        .to_owned();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o077,
            0
        );
    }
    assert_eq!(
        change(second, json!({"NewPw":"other account"}))
            .await
            .unwrap()
            .status(),
        204
    );
    assert_eq!(
        settings::get(pool, key).await.unwrap().as_deref(),
        Some(record.as_str())
    );
    assert!(file.try_exists().unwrap());
    assert_eq!(
        change(first, json!({"NewPassword":"updated"}))
            .await
            .unwrap()
            .status(),
        204
    );
    assert!(settings::get(pool, key).await.unwrap().is_none());
    assert!(!file.try_exists().unwrap());
    assert_eq!(
        redeem(&first_pin)
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()["Success"],
        false
    );
    let before = emby_db::repo::users::get_by_id(pool, first)
        .await
        .unwrap()
        .unwrap();
    assert!(!before.password_hash.is_empty());
    for invalid in [
        json!({}),
        json!({"NewPw": null}),
        json!({"ResetPassword": false}),
    ] {
        assert_eq!(change(first, invalid).await.unwrap().status(), 400);
    }
    let after = emby_db::repo::users::get_by_id(pool, first)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.password_hash, before.password_hash);
    assert_eq!(
        change(first, json!({"NewPw":""})).await.unwrap().status(),
        204
    );
    assert!(
        emby_db::repo::users::get_by_id(pool, first)
            .await
            .unwrap()
            .unwrap()
            .password_hash
            .is_empty()
    );

    assert_eq!(issue("reset-second").await.unwrap().status(), 200);
    assert_eq!(
        app.delete_auth(&format!("/Users/{second}"), admin)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert!(!file.try_exists().unwrap());
    assert!(settings::get(pool, key).await.unwrap().is_none());
}

async fn assert_account_name_conflicts(
    app: &TestApp,
    pool: &sqlx::PgPool,
    token: &str,
    uid: uuid::Uuid,
    name: &str,
) {
    let other = format!("other_{name}");
    let create = |path, name: String| {
        app.post_auth(path, token)
            .json(&serde_json::json!({"Name": name}))
            .send()
    };
    let (a, b) = tokio::join!(
        create("/Users/New", other.clone()),
        create("/Linlang/Users", other.to_uppercase()),
    );
    let mut statuses = [a.unwrap().status().as_u16(), b.unwrap().status().as_u16()];
    statuses.sort();
    assert_eq!(statuses, [200, 400]);
    let before = emby_db::repo::users::get_by_id(pool, uid)
        .await
        .unwrap()
        .unwrap();
    let rejected = app
        .post_auth(&format!("/Users/{uid}"), token)
        .json(&serde_json::json!({"Name": other, "Configuration": {"SubtitleMode": "None"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), 400);
    let after = emby_db::repo::users::get_by_id(pool, uid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.name, name);
    assert_eq!(after.configuration, before.configuration);
    let saved = emby_db::repo::users::get_by_name(pool, &other)
        .await
        .unwrap()
        .unwrap();
    // The same combined write must also commit both fields for a free name.
    let free = format!("moved_{name}");
    let accepted = app
        .post_auth(&format!("/Users/{}", saved.id), token)
        .json(&serde_json::json!({
            "Name": free,
            "Configuration": {"SubtitleMode": "None", "LinlangCustomSubtitleMode": true}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 204);
    let renamed = emby_db::repo::users::get_by_id(pool, saved.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(renamed.name, free);
    assert_eq!(renamed.configuration["SubtitleMode"], "None");
    emby_db::repo::users::delete(pool, saved.id).await.unwrap();
}

async fn assert_user_directory(app: &TestApp, pool: &sqlx::PgPool, token: &str) {
    use emby_db::repo::users;
    use serde_json::{Value, json};
    let mut ids = Vec::new();
    for (name, policy) in [
        ("AMY", json!({})),
        ("alex", json!({})),
        ("Bill", json!({"IsHidden":true})),
        ("Cathy", json!({"IsDisabled":true})),
    ] {
        ids.push(
            users::insert(
                pool,
                name,
                if name == "AMY" { "stored-hash" } else { "" },
                &policy,
                &json!({"PrivateField":"hidden"}),
            )
            .await
            .unwrap(),
        );
    }
    let read = async |path: &str| {
        app.get_auth(path, token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    };
    let page = read(
        "/Users/Query?IsDisabled=false&IsHidden=false&StartIndex=1&Limit=1&SortOrder=Descending",
    )
    .await;
    assert_eq!(page["TotalRecordCount"], 3);
    assert_eq!(page["Items"].as_array().unwrap().len(), 1);
    assert_eq!(page["Items"][0]["Name"], "AMY");
    assert_eq!(page["Items"][0]["Prefix"], "A");
    let empty = read("/Users/Query?IsHidden=true&StartIndex=5&Limit=1").await;
    assert_eq!(empty["TotalRecordCount"], 1);
    assert_eq!(empty["Items"], json!([]));
    let count = read("/Users/Query?NameStartsWithOrGreater=b&Limit=0").await;
    assert_eq!(count["TotalRecordCount"], 3);
    assert_eq!(count["Items"], json!([]));
    let prefixes =
        read("/Users/Prefixes?IsDisabled=false&IsHidden=false&StartIndex=1&Limit=1").await;
    assert_eq!(
        prefixes,
        json!([{"Name":"A","Id":"A"},{"Name":"S","Id":"S"}])
    );
    let public = read("/Users/Public").await;
    assert!(
        public
            .as_array()
            .unwrap()
            .iter()
            .all(|u| u.get("Policy").is_none() && u["Name"] != "Bill" && u["Name"] != "Cathy")
    );
    for (name, has_password) in [("AMY", true), ("alex", false)] {
        let tile = public
            .as_array()
            .unwrap()
            .iter()
            .find(|user| user["Name"] == name)
            .unwrap();
        assert_eq!(tile["HasPassword"], has_password);
        assert_eq!(tile["HasConfiguredPassword"], has_password);
        assert!(tile["LastLoginDate"].is_string() && tile["LastActivityDate"].is_string());
        for field in ["DateCreated", "Configuration", "PasswordHash", "Policy"] {
            assert!(tile.get(field).is_none(), "{field}");
        }
    }
    for id in ids {
        users::delete(pool, id).await.unwrap();
    }
}

async fn assert_current_login_dates(pool: &sqlx::PgPool, id: uuid::Uuid, body: &serde_json::Value) {
    let row = emby_db::repo::users::get_by_id(pool, id)
        .await
        .unwrap()
        .unwrap();
    let user = &body["User"];
    for (field, stored) in [
        ("LastLoginDate", row.last_login_at),
        ("LastActivityDate", row.last_activity_at),
    ] {
        let current = chrono::DateTime::parse_from_rfc3339(user[field].as_str().unwrap()).unwrap();
        assert_eq!(
            current,
            stored.unwrap(),
            "{field} must come from this login"
        );
    }
}
