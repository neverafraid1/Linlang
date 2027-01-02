//! Integration tests for SystemService endpoints.
//! Derived from openapi.json definitions.

use crate::common::{TestApp, test_pool};

/// GET /System/Info/Public — no auth required → 200 with version fields
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_system_info_public_no_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/System/Info/Public").send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert!(
        body.get("Version").is_some(),
        "Response should have Version field"
    );
    assert!(
        body.get("ServerName").is_some(),
        "Response should have ServerName field"
    );
}

/// GET /System/Info — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_system_info_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/System/Info").send().await.unwrap();
    assert_eq!(resp.status(), 401, "Should return 401 without auth");
}

/// GET /System/Configuration — requires admin auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_system_configuration_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/System/Configuration").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

async fn assert_proxy_credentials_round_trip(
    app: &TestApp,
    pool: &emby_db::PgPool,
    token: &str,
) -> anyhow::Result<()> {
    use serde_json::{Value, json};
    let save = async |patch: Value| {
        let response = app
            .post_auth("/System/Configuration", token)
            .json(&patch)
            .send()
            .await?;
        assert_eq!(response.status(), 204);
        Ok::<_, anyhow::Error>(())
    };
    let read = async || {
        app.get_auth("/Linlang/MetadataProviders", token)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await
    };
    for password in ["first-private", "second-private"] {
        let proxy = format!("http://proxy-owner:{password}@127.0.0.1:8383");
        save(json!({"HttpProxy":proxy})).await?;
        let settings = read().await?;
        assert_eq!(settings["HttpProxyConfigured"], true);
        assert_eq!(settings["HttpProxy"], "********");
        assert!(!settings.to_string().contains(password));
        assert!(!settings.to_string().contains("proxy-owner"));
        save(json!({"HttpProxy":settings["HttpProxy"]})).await?;
        assert_eq!(
            emby_db::repo::settings::get(pool, "http_proxy").await?,
            Some(proxy)
        );
    }
    save(json!({"HttpProxy":""})).await?;
    let cleared = read().await?;
    assert_eq!(cleared["HttpProxy"], "");
    assert_eq!(cleared["HttpProxyConfigured"], false);
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn admin_health_reports_failures_without_mutating_rules() {
    use emby_db::repo::{items, libraries, tasks};
    use serde_json::{Value, json};

    const HEALTH: &str = "/Linlang/System/Health";
    crate::common::with_isolated_app(|app, pool| async move {
        let (admin_id, admin, _) = app.create_and_login_user(&pool, "admin", true).await;
        let (_, viewer, _) = app.create_and_login_user(&pool, "viewer", false).await;
        if let Err(error) = assert_proxy_credentials_round_trip(&app, &pool, &admin).await {
            panic!("proxy credential round trip failed: {error}");
        }
        assert_eq!(app.get(HEALTH).send().await.unwrap().status(), 401);
        assert_eq!(app.get_auth(HEALTH, &viewer).send().await.unwrap().status(), 403);

        let config = &app.state.config;
        for path in [&config.config_dir, &config.cache_dir, &config.transcode_dir] {
            tokio::fs::create_dir_all(path).await.unwrap();
        }
        let root = tempfile::tempdir().unwrap();
        let library = libraries::insert(
            &pool,
            "Movies",
            "movies",
            &json!([root.path()]),
            &json!({"LinlangMountSentinelFile": ".mounted"}),
        )
        .await
        .unwrap();
        let mut film = crate::common::empty_media_insert("Boundary".into(), "Movie", library);
        film.path = Some(root.path().join("Boundary.mkv").to_str().unwrap().into());
        film.community_rating = Some(9.9);
        let movie = items::insert(&pool, &film).await.unwrap();
        let create = async |name: &str| {
            let response = app.post_auth("/Linlang/VirtualLibraries", &admin)
                .json(&json!({
                    "Name": name, "CollectionType": "movies", "OutputMode": "collection",
                    "Config": {"SourceLibraryIds": [library.to_string()], "MaxCommunityRating": 9.9}
                }))
                .send().await.unwrap();
            assert_eq!(response.status(), 201);
            let created: Value = response.json().await.unwrap();
            assert_eq!(created["MatchedCount"], 1);
            created["Id"].as_str().unwrap().parse::<i64>().unwrap()
        };
        let good = create("Valid rule").await;
        let bad = create("Damaged rule").await;
        let report = async || {
            let response = app.get_auth(HEALTH, &admin).send().await.unwrap();
            assert_eq!(response.status(), 200);
            assert_eq!(response.headers()["cache-control"], "no-store");
            let result: Value = response.json().await.unwrap();
            result["Items"].as_array().unwrap().clone()
        };
        let initial = report().await;
        for (kind, status) in [("Tmdb", "Skipped"), ("Mount", "Error"), ("Database", "Ok")] {
            assert!(initial.iter().any(|row| row["Kind"] == kind && row["Status"] == status), "{initial:?}");
        }
        assert!(!initial.iter().any(|row| row["Kind"] == "Cache"));
        assert!(!initial.iter().any(|row| row["Kind"] == "SmartCollection" && row["Status"] == "Error"));
        assert!(!root.path().join(".mounted").exists());
        tokio::fs::write(root.path().join(".mounted"), b"ready").await.unwrap();

        sqlx::query("UPDATE smart_collections SET config = $1 WHERE collection_id = $2")
            .bind(json!({"Mode":"rules","SourceLibraryIds":"private-invalid-value"}))
            .bind(bad)
            .execute(&pool).await.unwrap();
        let rules = async || {
            sqlx::query_as::<_, (i64, String, String)>(
                "SELECT collection_id, config::text, xmin::text FROM smart_collections ORDER BY collection_id"
            ).fetch_all(&pool).await.unwrap()
        };
        let before = rules().await;
        let task = tasks::get_by_key(&pool, "RefreshLibrary").await.unwrap().unwrap();
        let reason = "catalog-sync-failed";
        tasks::set_last_execution_result_for_test(&pool, &task.id, json!({
            "Id": task.id, "Name": task.name, "Key": task.key,
            "Status": "Failed", "ErrorMessage": format!("{reason} https://example.invalid/?api_key=unpublished-key")
        })).await.unwrap();
        let other = tasks::list(&pool, None).await.unwrap().into_iter()
            .find(|row| row.id != task.id).unwrap();
        sqlx::query("UPDATE scheduled_tasks SET triggers = $1 WHERE id = $2")
            .bind(json!([{"Type":"UnknownSchedule"}])).bind(&other.id)
            .execute(&pool).await.unwrap();
        tokio::fs::remove_dir(&config.transcode_dir).await.unwrap();

        // Exercise a failed provider without sending any credentials outside the fixture.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (seen, mut requests) = tokio::sync::mpsc::channel(1);
        let mock = axum::Router::new().route(
            "/3/configuration",
            axum::routing::get(move |headers: axum::http::HeaderMap, uri: axum::http::Uri| async move {
                seen.try_send(()).unwrap();
                if headers.get("authorization").is_some_and(|value| value == "Bearer eyJ-health-key") {
                    return (axum::http::StatusCode::OK, r#"{"images":{"secure_base_url":"https://example.invalid/"}}"#);
                }
                assert_eq!(uri.query(), Some("api_key=test-health-api-key"));
                (axum::http::StatusCode::SERVICE_UNAVAILABLE, "private-provider-body")
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
        {
            let mut runtime = app.state.runtime_config.write().await;
            runtime.tmdb_api_base_override = Some(base);
            runtime.tmdb_api_key = Some("test-health-api-key".into());
        }
        let ping = app.get("/System/Ping").send().await.unwrap();
        assert_eq!(ping.status(), 200);
        assert!(requests.try_recv().is_err());
        let result = report().await;
        requests.try_recv().unwrap();
        app.state.runtime_config.write().await.tmdb_api_key = Some("eyJ-health-key".into());
        let recovered = report().await;
        requests.try_recv().unwrap();
        assert!(recovered.iter().any(|row| row["Kind"] == "Tmdb" && row["Status"] == "Ok"));
        server.abort();
        let serialized = serde_json::to_string(&result).unwrap();
        assert!(!serialized.contains("test-health-api-key"));
        assert!(!serialized.contains("private-provider-body"));
        assert!(result.iter().any(|row| row["Kind"] == "Tmdb" && row["Message"].as_str().unwrap().contains("503")));
        assert!(!serialized.contains("private-invalid-value"));
        assert!(!serialized.contains("unpublished-key"));
        for (kind, status) in [("Tmdb", "Error"), ("Mount", "Ok"), ("Database", "Ok"), ("Directory", "Ok")] {
            assert!(result.iter().any(|row| row["Kind"] == kind && row["Status"] == status), "{result:?}");
        }
        assert!(result.iter().any(|row| row["Kind"] == "Directory" && row["Status"] == "Error"));
        assert!(!config.transcode_dir.exists());
        for tool in ["ffmpeg", "ffprobe"] {
            let executable = result.iter().find(|row| row["Kind"] == "Probe" && row["Name"] == tool).unwrap();
            assert_eq!(executable["Status"], "Ok", "{executable}");
        }
        let failed = result.iter().find(|row| row["Kind"] == "Task" && row["Id"] == task.id).unwrap();
        assert_eq!(failed["Status"], "Error");
        assert!(failed["Message"].as_str().unwrap().contains(reason));
        let invalid = result.iter().find(|row| row["Kind"] == "Task" && row["Name"] == other.name).unwrap();
        assert_eq!(invalid["Status"], "Error");
        assert!(invalid.get("Id").is_none());
        let task_detail = app.get_auth(&format!("/ScheduledTasks/{}", task.id), &admin).send().await.unwrap();
        assert_eq!(task_detail.status(), 200);
        let mut affected = result.iter().filter(|row| row["Kind"] == "SmartCollection" && row["Status"] == "Error");
        let damaged = affected.next().unwrap();
        assert_eq!(damaged["Id"], bad.to_string());
        assert!(damaged["Name"].as_str().unwrap().contains("Damaged rule"));
        assert!(damaged["Message"].as_str().unwrap().contains("SourceLibraryIds"));
        assert!(affected.next().is_none());

        let detail = app.get_auth(&format!("/Users/{admin_id}/Items/{bad}"), &admin).send().await.unwrap();
        assert_eq!(detail.status(), 200);
        let box_set: Value = detail.json().await.unwrap();
        assert_eq!(box_set["Type"], "BoxSet");
        assert_eq!(box_set["Id"], bad.to_string());
        assert_eq!(rules().await, before);
        for id in [good, bad] {
            assert_eq!(
                emby_db::repo::items::query_ordered_version_ids(
                    &pool,
                    &emby_db::repo::items::ItemQuery {
                        collection_id: Some(id),
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
                [movie]
            );
        }
    }).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn full_scan_reports_offline_mount_and_acknowledges_only_healthy_libraries() {
    use emby_app::indexing::run_library_scan;
    use emby_db::repo::{items, libraries, settings};
    use serde_json::{Value, json};

    const INTERRUPTED: &str = "indexing.interrupted_libraries";
    crate::common::with_isolated_app(|app, pool| async move {
        let dir = tempfile::tempdir().unwrap();
        let add_library = async |name: &str| {
            let root = dir.path().join(name);
            tokio::fs::create_dir(&root).await.unwrap();
            tokio::fs::write(root.join("Arrival (2016).mkv"), b"fixture")
                .await
                .unwrap();
            libraries::insert(
                &pool,
                name,
                "movies",
                &json!([root]),
                &json!({"LinlangMountSentinelFile": ".ready"}),
            )
            .await
            .unwrap()
        };
        // The offline library sorts first in the scheduled full-scan work list.
        let offline = add_library("A").await;
        let healthy = add_library("B").await;
        tokio::fs::write(dir.path().join("B/.ready"), b"ok")
            .await
            .unwrap();
        let plan = json!({(offline.to_string()): [], (healthy.to_string()): []});
        settings::set(&pool, INTERRUPTED, &plan.to_string())
            .await
            .unwrap();
        let pending = async || {
            let raw = settings::get(&pool, INTERRUPTED).await.unwrap().unwrap();
            serde_json::from_str::<Value>(&raw).unwrap()
        };
        let indexer = app.state.indexer();
        let scan = |cancel| run_library_scan(&indexer, None, None, true, false, cancel, None);
        let (_stop, cancelled) = tokio::sync::watch::channel(true);
        scan(Some(cancelled)).await.unwrap();
        assert_eq!(pending().await, plan);

        let failure = scan(None).await.unwrap_err().to_string();
        assert!(
            failure.contains("Library 'A'") && failure.contains(".ready"),
            "{failure}"
        );
        assert_eq!(
            items::count_library_physical_versions(&pool, offline)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            items::count_library_physical_versions(&pool, healthy)
                .await
                .unwrap(),
            1
        );
        assert_eq!(pending().await, json!({(offline.to_string()): []}));

        tokio::fs::write(dir.path().join("A/.ready"), b"ok")
            .await
            .unwrap();
        scan(None).await.unwrap();
        assert_eq!(pending().await, json!({}));
        for id in [offline, healthy] {
            assert_eq!(
                items::count_library_physical_versions(&pool, id)
                    .await
                    .unwrap(),
                1
            );
        }
    })
    .await;
}

/// GET /ScheduledTasks — requires auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_scheduled_tasks_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.get("/ScheduledTasks").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

/// Unknown endpoints preserve Emby's plain-text file-not-found response.
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_unknown_endpoint_returns_404() {
    let app = TestApp::spawn().await;
    let resp = app
        .get("/NonExistentEndpoint/Foo/Bar")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
    assert_eq!(
        resp.headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("text/plain")
    );
    let body = resp.text().await.unwrap();
    assert_eq!(body, "找不到文件 “/NonExistentEndpoint/Foo/Bar” 。");
}

/// POST /System/Restart — requires admin auth → 401 without token
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_system_restart_requires_auth() {
    let app = TestApp::spawn().await;
    let resp = app.post("/System/Restart").send().await.unwrap();
    assert_eq!(resp.status(), 401);
}

mod activity;

/// GET /System/ActivityLog/Entries — access, durable identity, pagination and retention.
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_activity_log_requires_auth() -> anyhow::Result<()> {
    let app = TestApp::spawn().await;
    let resp = app.get("/System/ActivityLog/Entries").send().await.unwrap();
    assert_eq!(resp.status(), 401);
    activity::assert_rollback_and_history(&app).await
}

/// Module 11 contract suite: query middleware ordering & duplicate ApiKey,
/// Branding configuration & CSS, IsBehindProxy & Encoding HW accel
/// preservation, DisplayPreferences case-insensitivity & admin UserSettings
/// targeting, Environment admin-before-validation & ValidateWritable,
/// live-log WS 404 & session revocation, and API-key WS deviceId isolation +
/// DELETE /Devices eviction.
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_module11_system_branding_display_environment_middleware_and_ws_contracts()
-> anyhow::Result<()> {
    use serde_json::{Value, json};
    use uuid::Uuid;

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();

    let admin_name = format!("m11-admin-{suffix}");
    let user_name = format!("m11-user-{suffix}");
    let admin_id = emby_db::repo::users::insert(
        &pool,
        &admin_name,
        "",
        &json!({ "IsAdministrator": true, "EnableAllFolders": true }),
        &json!({}),
    )
    .await
    .unwrap();
    let user_id = emby_db::repo::users::insert(
        &pool,
        &user_name,
        "",
        &json!({ "IsAdministrator": false, "EnableAllFolders": true }),
        &json!({}),
    )
    .await
    .unwrap();

    let admin_token = app
        .authenticate_token(&admin_name, &format!("dev-m11-adm-{suffix}"))
        .await;
    let user_token = app
        .authenticate_token(&user_name, &format!("dev-m11-usr-{suffix}"))
        .await;

    // Only the in-process supervisor receives these commands.
    use emby_app::types::ServerControl;
    for (path, action) in [
        ("/System/Restart", ServerControl::Restart),
        ("/System/Shutdown", ServerControl::Shutdown),
    ] {
        let response = app.post_auth(path, &admin_token).send().await.unwrap();
        assert_eq!(response.status(), 204);
        assert_eq!(*app.control_rx.borrow(), action);
    }

    // Bug #6: Unauthenticated malformed query must return 401 (auth BEFORE query normalization)
    let unauth_bad_query = app.get("/Items?Limit=abc").send().await.unwrap();
    assert_eq!(
        unauth_bad_query.status(),
        401,
        "Unauthenticated /Items?Limit=abc must return 401, not 500"
    );

    // Bug #6: Repeated ApiKey query params must authenticate cleanly (200, not 401)
    let dup_apikey = app
        .get(&format!("/Items?apikey={admin_token}&ApiKey={admin_token}"))
        .send()
        .await
        .unwrap();
    assert_eq!(
        dup_apikey.status(),
        200,
        "Repeated apikey/ApiKey query parameters must not break authentication"
    );

    for invalid in [
        json!({"PublicPort":65536}),
        json!({"PublicPort":-1}),
        json!({"SimultaneousStreamLimit":-1}),
        json!({"LibraryMonitorDelaySeconds":2147483648_i64}),
        json!({"LocalNetworkSubnets":["203.0.113.0/33"]}),
        json!({"LocalNetworkAddresses":["2001:db8::/129"]}),
        json!({"RemoteIPFilter":["not-an-address"]}),
    ] {
        let rejected = app
            .post_auth("/System/Configuration", &admin_token)
            .json(&invalid)
            .send()
            .await?;
        assert_eq!(rejected.status(), 400, "{invalid}");
    }

    // Bug #8 & #9: Branding Configuration/CSS + IsBehindProxy + Encoding HW accel preservation
    let cfg_post = app
        .post("/System/Configuration")
        .header("X-Emby-Token", &admin_token)
        .json(&json!({
            "LoginDisclaimer": "Welcome M11",
            "CustomCss": "body { color: teal; }",
            "IsBehindProxy": true,
            "HardwareAcceleration": "vaapi"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(cfg_post.status(), 204);

    let cfg_get: Value = app
        .get("/System/Configuration")
        .header("X-Emby-Token", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        cfg_get["IsBehindProxy"], true,
        "POST /System/Configuration must persist IsBehindProxy"
    );
    assert_eq!(cfg_get["HardwareAcceleration"], "vaapi");

    let branding_cfg: Value = app
        .get("/Branding/Configuration")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(branding_cfg["LoginDisclaimer"], "Welcome M11");
    assert_eq!(branding_cfg["CustomCss"], "body { color: teal; }");

    let branding_css = app
        .get("/Branding/Css.css")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(branding_css, "body { color: teal; }");

    // Saving /System/Configuration/Encoding with EnableHardwareEncoding: true must NOT clobber "vaapi" to "auto"
    let enc_post = app
        .post("/System/Configuration/Encoding")
        .header("X-Emby-Token", &admin_token)
        .json(&json!({ "EnableHardwareEncoding": true, "H264Crf": 21 }))
        .send()
        .await
        .unwrap();
    assert_eq!(enc_post.status(), 204);
    let cfg_after_enc: Value = app
        .get("/System/Configuration")
        .header("X-Emby-Token", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        cfg_after_enc["HardwareAcceleration"], "vaapi",
        "Saving Encoding section with EnableHardwareEncoding=true must preserve specific HW accel backend 'vaapi'"
    );
    assert_eq!(cfg_after_enc["AllowHwTranscodeSoftwareFallback"], false);
    assert_eq!(cfg_after_enc["EnableSubtitleExtraction"], false);
    assert_eq!(cfg_after_enc["EnableOnTheFlyAttachmentExtraction"], false);

    let enc_default: Value = app
        .get("/System/Configuration/Encoding")
        .header("X-Emby-Token", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(enc_default["AllowHwTranscodeSoftwareFallback"], false);
    assert_eq!(enc_default["EnableSubtitleExtraction"], false);
    assert_eq!(enc_default["EnableOnTheFlyAttachmentExtraction"], false);

    let toggle_on = app
        .post("/System/Configuration")
        .header("X-Emby-Token", &admin_token)
        .json(&json!({
            "AllowHwTranscodeSoftwareFallback": true,
            "EnableSubtitleExtraction": true,
            "EnableOnTheFlyAttachmentExtraction": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(toggle_on.status(), 204);
    let enc_enabled: Value = app
        .get("/System/Configuration/Encoding")
        .header("X-Emby-Token", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(enc_enabled["AllowHwTranscodeSoftwareFallback"], true);
    assert_eq!(enc_enabled["EnableSubtitleExtraction"], true);
    assert_eq!(enc_enabled["EnableOnTheFlyAttachmentExtraction"], true);

    let toggle_off = app
        .post("/System/Configuration/Encoding")
        .header("X-Emby-Token", &admin_token)
        .json(&json!({
            "AllowHwTranscodeSoftwareFallback": false,
            "EnableSubtitleExtraction": false,
            "EnableOnTheFlyAttachmentExtraction": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(toggle_off.status(), 204);
    let cfg_disabled: Value = app
        .get("/System/Configuration")
        .header("X-Emby-Token", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cfg_disabled["AllowHwTranscodeSoftwareFallback"], false);
    assert_eq!(cfg_disabled["EnableSubtitleExtraction"], false);
    assert_eq!(cfg_disabled["EnableOnTheFlyAttachmentExtraction"], false);

    // Bug #10: DisplayPreferences client="Emby" vs "emby" & admin targeting /UserSettings/{other_user_id}
    let dp_post = app
        .post("/DisplayPreferences/usersettings?client=Emby")
        .header("X-Emby-Token", &admin_token)
        .json(&json!({
            "Client": "Emby",
            "CustomPrefs": { "homeSection0": "smalllibrarytiles" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(dp_post.status(), 204);

    let dp_lower: Value = app
        .get("/DisplayPreferences/usersettings?client=emby")
        .header("X-Emby-Token", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        dp_lower["CustomPrefs"]["homeSection0"], "smalllibrarytiles",
        "DisplayPreferences saved under client=Emby must be readable under client=emby"
    );

    let admin_us: Value = app
        .get(&format!("/UserSettings/{admin_id}"))
        .header("X-Emby-Token", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        admin_us["homeSection0"], "smalllibrarytiles",
        "/UserSettings/{{uid}} must reflect DisplayPreferences saved under client=Emby"
    );

    // Admin updating another user's /UserSettings/{user_id}/Partial must target user_id, not admin_id
    let other_us_post = app
        .post(&format!("/UserSettings/{user_id}/Partial"))
        .header("X-Emby-Token", &admin_token)
        .json(&json!({ "targetKey": "for-regular-user" }))
        .send()
        .await
        .unwrap();
    assert_eq!(other_us_post.status(), 204);

    let other_us_get: Value = app
        .get(&format!("/UserSettings/{user_id}"))
        .header("X-Emby-Token", &user_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        other_us_get["targetKey"], "for-regular-user",
        "Admin POST /UserSettings/{{user_id}}/Partial must update target user, not admin"
    );

    // Bug #11: Non-admin GET /Environment/DirectoryContents without Path must return 403 (not 400),
    // and POST /Environment/ValidatePath with ValidateWritable=true must reject read-only dirs.
    let env_non_admin = app
        .get("/Environment/DirectoryContents")
        .header("X-Emby-Token", &user_token)
        .send()
        .await
        .unwrap();
    assert_eq!(
        env_non_admin.status(),
        403,
        "Non-admin /Environment/DirectoryContents without Path must return 403"
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let ro_dir = std::env::temp_dir().join(format!("linlang-m11-ro-{suffix}"));
        std::fs::create_dir_all(&ro_dir).unwrap();
        std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        let ro_resp = app
            .post("/Environment/ValidatePath")
            .header("X-Emby-Token", &admin_token)
            .json(&json!({
                "Path": ro_dir.to_string_lossy(),
                "ValidateWritable": true
            }))
            .send()
            .await
            .unwrap();
        let _ = std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o755));
        let _ = std::fs::remove_dir_all(&ro_dir);
        assert_eq!(
            ro_resp.status(),
            403,
            "ValidatePath with ValidateWritable=true must reject read-only directory"
        );
    }

    // Bug #4: Missing log file on /System/Logs/{name}/Stream WS handshake must
    // return 404 (not 500), and an open live-log WS must close on session logout.
    let (missing_log_header, _stream) = app
        .ws_handshake(&format!(
            "/System/Logs/nonexistent-{suffix}.log/Stream?api_key={admin_token}"
        ))
        .await;
    assert!(
        missing_log_header.starts_with("HTTP/1.1 404"),
        "Missing log file WS handshake on /System/Logs/{{name}}/Stream must return 404, got: {missing_log_header}"
    );

    let log_dir = app.state.config.data_dir.join("logs");
    std::fs::create_dir_all(&log_dir).unwrap();
    let temp_log_name = "linlangserver.log";
    let temp_log_path = log_dir.join(temp_log_name);
    std::fs::write(&temp_log_path, "initial line\n").unwrap();
    let fake = log_dir.join("folder.log");
    std::fs::create_dir(&fake).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&temp_log_path, log_dir.join("alias.log")).unwrap();
    let logs: Value = app
        .get_auth("/System/Logs/Query", &admin_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(logs["TotalRecordCount"], 1);
    assert_eq!(logs["Items"][0]["Name"], temp_log_name);
    for path in [
        format!("/System/Logs/{temp_log_name}"),
        format!("/System/Logs/Log?Name={temp_log_name}"),
    ] {
        let response = app.get_auth(&path, &admin_token).send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.text().await.unwrap(), "initial line\n");
    }
    let lines = app
        .get_auth(
            &format!("/System/Logs/{temp_log_name}/Lines?Limit=1"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(
        lines,
        json!({"Items":["initial line"], "TotalRecordCount":1})
    );
    std::fs::write(&temp_log_path, b"first\nsecond\r\nthird")?;
    for (query, expected) in [
        ("", json!([])),
        ("?Limit=0", json!([])),
        ("?Tail=true", json!([])),
        ("?Tail=true&Limit=2", json!(["second", "third"])),
        ("?StartIndex=1&Limit=1", json!(["second"])),
    ] {
        let result: Value = app
            .get_auth(
                &format!("/System/Logs/{temp_log_name}/Lines{query}"),
                &admin_token,
            )
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(result, json!({"Items":expected,"TotalRecordCount":3}));
    }
    for unavailable in ["folder.log", "alias.log"] {
        let response = app
            .get_auth(&format!("/System/Logs/{unavailable}/Lines"), &admin_token)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 404);
    }
    let historical = "linlangserver.log.2001-01-01";
    std::fs::write(log_dir.join(historical), "history")?;
    let mut historical_ws = app
        .open_ws(&format!(
            "/System/Logs/{historical}/Stream?api_key={admin_token}"
        ))
        .await;
    let mut session_ws = app.open_ws(&format!("/socket?api_key={admin_token}")).await;
    assert_eq!(app.state.log_broadcast_tx.receiver_count(), 0);
    session_ws.ping().await;
    historical_ws.ping().await;
    let set_proxy_mode = |enabled: bool| {
        app.post_auth("/System/Configuration", &admin_token)
            .json(&json!({"IsBehindProxy":enabled}))
            .send()
    };
    assert_eq!(set_proxy_mode(true).await?.status(), 204);
    session_ws.ping().await;
    historical_ws.ping().await;
    assert_eq!(set_proxy_mode(false).await?.status(), 204);
    session_ws.assert_closed().await;
    historical_ws.assert_closed().await;
    std::fs::remove_file(log_dir.join(historical))?;
    let logout_admin_token = app
        .authenticate_token(&admin_name, &format!("dev-m11-logws-{suffix}"))
        .await;
    let mut log_ws = app
        .open_ws(&format!(
            "/System/Logs/{temp_log_name}/Stream?api_key={logout_admin_token}"
        ))
        .await;
    app.state.log_broadcast_tx.send("live line".into()).unwrap();
    assert_eq!(
        log_ws.next_data("LogLines").await["Lines"],
        json!(["live line"])
    );

    let logout_resp = app
        .post("/Sessions/Logout")
        .header("X-Emby-Token", &logout_admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(logout_resp.status(), 204);
    log_ws.assert_closed().await;
    #[cfg(unix)]
    std::fs::remove_file(log_dir.join("alias.log")).unwrap();
    std::fs::remove_dir(fake).unwrap();
    std::fs::remove_file(temp_log_path).unwrap();

    // Bug #5: API-key WebSockets with distinct ?deviceId= must not evict each other,
    // and DELETE /Devices?Id=devA must evict devA while keeping devB alive.
    let api_key = format!("m11-apikey-{suffix}");
    emby_db::repo::api_keys::insert(&pool, &api_key, "M11WsApp", "1.0", "", 0, "", "")
        .await
        .unwrap();
    let dev_a = format!("m11-dev-a-{suffix}");
    let dev_b = format!("m11-dev-b-{suffix}");
    for (dev_id, dev_name) in [(&dev_a, "Dev A"), (&dev_b, "Dev B")] {
        sqlx::query(
            "INSERT INTO devices (id, name, app_name, app_version, last_user_id, last_user_name) VALUES ($1, $2, 'M11App', '1.0', $3, $4)",
        )
        .bind(dev_id)
        .bind(dev_name)
        .bind(admin_id)
        .bind(&admin_name)
        .execute(&pool)
        .await
        .unwrap();
    }

    let mut ws_a = app
        .open_ws(&format!("/socket?api_key={api_key}&deviceId={dev_a}"))
        .await;
    let mut ws_b = app
        .open_ws(&format!("/socket?api_key={api_key}&deviceId={dev_b}"))
        .await;

    ws_a.ping().await;

    // Deleting dev_a must close ws_a while leaving ws_b open
    let del_dev_a = app
        .delete(&format!("/Devices?Id={dev_a}"))
        .header("X-Emby-Token", &admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(del_dev_a.status(), 204);

    ws_a.assert_closed().await;
    ws_b.ping().await;

    // Cleanup
    let del_dev_b = app
        .delete(&format!("/Devices?Id={dev_b}"))
        .header("X-Emby-Token", &admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(del_dev_b.status(), 204);
    ws_b.assert_closed().await;
    let _ = emby_db::repo::api_keys::delete_by_key(&pool, &api_key).await;
    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
    let _ = emby_db::repo::users::delete(&pool, user_id).await;
    Ok(())
}

/// Verifies that high-concurrency & cache tuning knobs are exposed via
/// `GET/POST /System/Configuration`, validated strictly, and persisted cleanly.
#[tokio::test]
#[ignore = "requires running PostgreSQL (run with --include-ignored)"]
async fn test_advanced_performance_configuration_roundtrip_and_validation() {
    use serde_json::{Value, json};
    use uuid::Uuid;

    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let admin_name = format!("adv-cfg-admin-{suffix}");
    let admin_id = emby_db::repo::users::insert(
        &pool,
        &admin_name,
        "",
        &json!({ "IsAdministrator": true, "EnableAllFolders": true }),
        &json!({}),
    )
    .await
    .unwrap();
    let admin_token = app
        .authenticate_token(&admin_name, &format!("dev-adv-{suffix}"))
        .await;

    let initial: Value = app
        .get("/System/Configuration")
        .header("X-Emby-Token", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        initial["ImageRenderConcurrency"].as_i64().is_some(),
        "GET /System/Configuration must expose ImageRenderConcurrency"
    );
    assert!(
        initial["ItemDetailCacheLimit"].as_i64().is_some(),
        "GET /System/Configuration must expose ItemDetailCacheLimit"
    );
    assert!(
        initial["ItemDtoConcurrency"].as_i64().is_some(),
        "GET /System/Configuration must expose ItemDtoConcurrency"
    );
    assert!(
        initial["PasswordVerificationConcurrency"]
            .as_i64()
            .is_some(),
        "GET /System/Configuration must expose PasswordVerificationConcurrency"
    );
    assert!(
        initial["DatabaseMaxConnections"].as_i64().is_some(),
        "GET /System/Configuration must expose DatabaseMaxConnections"
    );
    assert!(
        initial["ActiveDatabaseMaxConnections"].as_i64().is_some(),
        "GET /System/Configuration must expose ActiveDatabaseMaxConnections"
    );
    assert!(
        initial["DatabaseMaxConnectionsEnvOverride"]
            .as_bool()
            .is_some(),
        "GET /System/Configuration must expose DatabaseMaxConnectionsEnvOverride"
    );

    // Transcode concurrency must now support up to 256 (default 5), along with
    // all centralized advanced concurrency/cache parameters.
    let update = app
        .post("/System/Configuration")
        .header("X-Emby-Token", &admin_token)
        .json(&json!({
            "MaxConcurrentTranscodes": 128,
            "ImageRenderConcurrency": 8,
            "ItemDetailCacheLimit": 8192,
            "ItemDtoConcurrency": 16,
            "PasswordVerificationConcurrency": 8,
            "DatabaseMaxConnections": 80
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(update.status(), 204);

    let updated: Value = app
        .get("/System/Configuration")
        .header("X-Emby-Token", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(updated["MaxConcurrentTranscodes"], 128);
    assert_eq!(updated["ImageRenderConcurrency"], 8);
    assert_eq!(updated["ItemDetailCacheLimit"], 8192);
    assert_eq!(updated["ItemDtoConcurrency"], 16);
    assert_eq!(updated["PasswordVerificationConcurrency"], 8);
    assert_eq!(updated["DatabaseMaxConnections"], 80);

    // Out-of-range values must be rejected with 400
    for invalid in [
        json!({ "MaxConcurrentTranscodes": 0 }),
        json!({ "MaxConcurrentTranscodes": 257 }),
        json!({ "ImageRenderConcurrency": 0 }),
        json!({ "ImageRenderConcurrency": 33 }),
        json!({ "ItemDetailCacheLimit": 128 }),
        json!({ "ItemDetailCacheLimit": 100000 }),
        json!({ "ItemDtoConcurrency": 0 }),
        json!({ "PasswordVerificationConcurrency": 0 }),
        json!({ "DatabaseMaxConnections": 1 }),
        json!({ "DatabaseMaxConnections": 201 }),
    ] {
        let bad = app
            .post("/System/Configuration")
            .header("X-Emby-Token", &admin_token)
            .json(&invalid)
            .send()
            .await
            .unwrap();
        assert_eq!(
            bad.status(),
            400,
            "Invalid advanced config payload {invalid} must be rejected with 400"
        );
    }

    let _ = emby_db::repo::users::delete(&pool, admin_id).await;
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn b15_protocol_methods_errors_and_websocket_aliases_are_stable() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let name = format!("b15-{}", uuid::Uuid::new_v4().simple());
    let (uid, token, _) = app.create_and_login_user(&pool, &name, true).await;

    let resp = app
        .get("/mediabrowser/system/info/public/")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let info: serde_json::Value = resp.json().await.unwrap();
    for field in ["Version", "ServerName"] {
        assert!(
            info[field].as_str().is_some_and(|value| !value.is_empty()),
            "Expected a non-empty {field} in public system info"
        );
    }

    let resp = app.get("/ScheduledTasks").send().await.unwrap();
    assert_eq!(resp.status(), 401);

    let resp = app
        .get_auth("/emby/scheduledtasks/", &token)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let tasks: Vec<serde_json::Value> = resp.json().await.unwrap();
    assert!(tasks.iter().any(|task| task["Key"] == "RefreshLibrary"));

    for (label, request) in [
        (
            "GET /ScheduledTasks/missing-b15",
            app.get_auth("/ScheduledTasks/missing-b15", &token),
        ),
        (
            "POST /ScheduledTasks/Running/missing-b15",
            app.post_auth("/ScheduledTasks/Running/missing-b15", &token),
        ),
        (
            "DELETE /ScheduledTasks/Running/missing-b15",
            app.delete_auth("/ScheduledTasks/Running/missing-b15", &token),
        ),
        (
            "POST /ScheduledTasks/Running/missing-b15/Delete",
            app.post_auth("/ScheduledTasks/Running/missing-b15/Delete", &token),
        ),
    ] {
        let resp = request.send().await.unwrap();
        assert_eq!(resp.status(), 404, "{label} status");
        assert_eq!(
            resp.headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("text/plain"),
            "{label} content-type"
        );
        assert_eq!(resp.text().await.unwrap(), "Task not found", "{label} body");
    }

    for path in ["/embywebsocket", "/emby/EmbyWebSocket/", "/socket", "/hub"] {
        let (headers, stream) = app
            .ws_handshake(&format!("{path}?api_key={token}&deviceId=dev-{name}"))
            .await;
        assert!(
            headers.starts_with("HTTP/1.1 101"),
            "Expected WebSocket upgrade for {path}, got {headers}"
        );
        drop(stream);
    }

    emby_db::repo::users::delete(&pool, uid).await.unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn private_preferences_survive_configuration_edits_and_preserve_client_identity() {
    use emby_db::repo::users;
    use serde_json::{Value, json};
    let app = TestApp::spawn().await;
    let pool = &app.state.db;
    let (uid, token, _) = app
        .create_and_login_user(pool, &format!("prefs-{}", uuid::Uuid::new_v4()), true)
        .await;
    let post = async |path: &str, payload: Value| {
        app.post_auth(path, &token)
            .json(&payload)
            .send()
            .await
            .unwrap()
            .status()
            .as_u16()
    };
    let get = async |path: &str| {
        app.get_auth(path, &token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    };

    let user = format!("/Users/{uid}");
    let link = format!("{user}/Connect/Link");
    let typed = format!("{user}/TypedSettings/playback");
    let settings = format!("/UserSettings/{uid}");
    let partial = format!("{settings}/Partial");
    let config = format!("{user}/Configuration");
    let stale = json!({"TypedSettings":{},"DisplayPreferences":{},"ConnectLink":{"Id":"bad"},"OrderedViews":["bad"],"DisplayMissingEpisodes":true});
    assert_eq!(post(&config, stale.clone()).await, 204);
    let stored = users::configuration(pool, uid).await.unwrap();
    assert!(stored.get("ConnectLink").is_none());
    assert!(stored.get("OrderedViews").is_none());

    let (one, two, three, four) = tokio::join!(
        post(&link, json!({"Id":"original"})),
        post(&typed, json!({"Audio":"ja"})),
        post(&partial, json!({"autoplay":true})),
        post(&partial, json!({"theme":"dark"}))
    );
    assert_eq!((one, two, three, four), (204, 204, 204, 204));
    assert_eq!(
        post(
            "/DisplayPreferences/a?Client=Infuse",
            json!({"SortOrder":"Descending","CustomPrefs":{"tab":"a"}})
        )
        .await,
        204
    );
    assert_eq!(
        post(
            "/DisplayPreferences/a?Client=INFUSE",
            json!({"SortBy":"Name","CustomPrefs":{"tab":"b"}})
        )
        .await,
        204
    );
    // Distinct preferences share the same JSONB row. An identical save must
    // acknowledge the request without writing a new row or invalidating media.
    let stamp = || {
        sqlx::query_scalar::<_, i64>("SELECT xmin::text::bigint FROM users WHERE id=$1")
            .bind(uid)
            .fetch_one(pool)
    };
    let prior = stamp().await.unwrap();
    let epoch = app.state.media_cache.media_read_cache_epoch();
    for (path, payload) in [
        (link.as_str(), json!({"Id":"original"})),
        (typed.as_str(), json!({"Audio":"ja"})),
        (partial.as_str(), json!({"theme":"dark"})),
        (config.as_str(), stale.clone()),
        (
            "/DisplayPreferences/a?Client=INFUSE",
            json!({"SortBy":"Name","CustomPrefs":{"tab":"b"}}),
        ),
    ] {
        assert_eq!(post(path, payload).await, 204, "{path}");
        assert_eq!(stamp().await.unwrap(), prior, "{path}");
        assert_eq!(
            app.state.media_cache.media_read_cache_epoch(),
            epoch,
            "{path}"
        );
    }
    assert!(matches!(
        users::change_setting(pool, uuid::Uuid::new_v4(), users::SettingChange::Unlink).await,
        Err(emby_db::DbError::NotFound(_))
    ));
    let missing = format!("{user}/TypedSettings/not-saved");
    assert_eq!(get(&missing).await, json!({}));
    assert_eq!(post(&missing, Value::Null).await, 204);
    assert_eq!(get(&missing).await, Value::Null);
    assert_eq!(get(&typed).await, json!({"Audio":"ja"}));
    assert!(matches!(
        users::configuration_entry(pool, uuid::Uuid::new_v4(), "TypedSettings", "playback").await,
        Err(emby_db::DbError::NotFound(_))
    ));
    let no_client = get("/DisplayPreferences/a").await;
    assert_eq!(no_client["CustomPrefs"], json!({}));
    let infuse = get("/DisplayPreferences/a?Client=Infuse").await;
    assert_eq!(infuse["CustomPrefs"]["tab"], "b");
    assert_eq!(infuse["SortBy"], "Name");
    assert_eq!(
        get("/DisplayPreferences/b?Client=Infuse").await["CustomPrefs"],
        json!({})
    );

    for path in [format!("{config}/Partial"), config.clone()] {
        assert_eq!(post(&path, stale.clone()).await, 204);
        assert_eq!(get(&typed).await, json!({"Audio":"ja"}));
        assert_eq!(
            get(&settings).await,
            json!({"autoplay":"true","theme":"dark"})
        );
        let stored = users::configuration(pool, uid).await.unwrap();
        assert_eq!(stored["ConnectLink"]["Id"], "original");
        assert_eq!(
            stored["DisplayPreferences"]["a"].as_object().unwrap().len(),
            1
        );
        assert_eq!(post(&path, json!([])).await, 400);
        assert_eq!(users::configuration(pool, uid).await.unwrap(), stored);
    }
    assert_configuration_copy_isolates_accounts(&app, uid, &token).await;
    let public = get(&user).await;
    for key in ["DisplayPreferences", "TypedSettings", "ConnectLink"] {
        assert!(public["Configuration"].get(key).is_none());
    }
    assert_eq!(
        app.delete_auth(&link, &token)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    let before = users::configuration(pool, uid).await.unwrap();
    assert!(before.get("ConnectLink").is_none());
    assert_eq!(
        post(
            "/DisplayPreferences/a?Client=Emby",
            json!({"CustomPrefs":{"key":42}})
        )
        .await,
        400
    );
    assert_eq!(
        app.post_auth(&typed, &token)
            .body(vec![0xff])
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    assert_eq!(
        app.post_auth(&typed, &token)
            .header("Content-Type", "application/json")
            .body("{broken")
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    assert_eq!(users::configuration(pool, uid).await.unwrap(), before);

    sqlx::query("UPDATE users SET configuration=jsonb_set(configuration,'{DisplayPreferences,__emby__,emby,CustomPrefs}', 'false') WHERE id=$1")
        .bind(uid).execute(pool).await.unwrap();
    let broken = users::configuration(pool, uid).await.unwrap();
    assert_eq!(
        app.get_auth(&settings, &token)
            .send()
            .await
            .unwrap()
            .status(),
        500
    );
    assert_eq!(post(&partial, json!({"restore":"not allowed"})).await, 500);
    assert_eq!(users::configuration(pool, uid).await.unwrap(), broken);
    users::delete(pool, uid).await.unwrap();
}

async fn assert_configuration_copy_isolates_accounts(app: &TestApp, uid: uuid::Uuid, token: &str) {
    use emby_db::repo::users;
    use serde_json::{Value, json};
    let pool = &app.state.db;
    let original = users::configuration(pool, uid).await.unwrap();
    for (query, body) in [
        ("", json!({"Client":42,"CustomPrefs":{"theme":"bad"}})),
        ("?Client=Infuse", json!({"SortBy":false})),
        ("?Client=Infuse", json!({"SortOrder":"sideways"})),
    ] {
        let response = app
            .post_auth(&format!("/DisplayPreferences/a{query}"), token)
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400, "{body}");
    }
    let copied:Value = app.post_auth("/Users/New",token)
        .json(&json!({"Name":format!("copy-{uid}"),"CopyFromUserId":uid,"UserCopyOptions":["UserConfiguration"]}))
        .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let target = uuid::Uuid::parse_str(copied["Id"].as_str().unwrap()).unwrap();
    let config = users::configuration(pool, target).await.unwrap();
    assert_eq!(config["DisplayMissingEpisodes"], true);
    for key in ["ConnectLink", "DisplayPreferences", "TypedSettings"] {
        assert!(original.get(key).is_some());
        assert!(
            config.get(key).is_none(),
            "{key} must belong to its account"
        );
    }
    for path in [
        format!("/UserSettings/{target}"),
        format!("/Users/{target}/TypedSettings/playback"),
    ] {
        let reply: Value = app
            .get_auth(&path, token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(reply, json!({}), "{path}");
    }
    assert_eq!(users::configuration(pool, uid).await.unwrap(), original);
    users::delete(pool, target).await.unwrap();
}
