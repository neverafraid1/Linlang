//! End-to-end PostgreSQL + HTTP integration tests for Emby-compatible Webhooks
//! and `/Notifications/*` + `/Webhooks/*` + `/Linlang/Webhooks/*` endpoints.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Multipart, Path, State},
    http::{HeaderMap, StatusCode, Uri},
    response::IntoResponse,
    routing::post,
};
use emby_core::{concurrency::lock_unpoisoned, webhook::WebhookEvent};
use emby_db::repo::items::{self, MediaItemInsert};
use serde_json::{Value, json};
use tokio::{sync::mpsc, time::Instant};
use uuid::Uuid;

use crate::common::{TestApp, emby_auth_header, test_pool};

/// Serializes integration tests that mutate global `user_notifications` rows and
/// emit global events (`user.authenticationfailed`, `notifications.admin`) on the
/// shared test database so concurrent `TestApp` instances never cross-deliver.
static WEBHOOK_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Debug, Clone)]
struct CapturedWebhook {
    content_type: String,
    custom_secret: Option<String>,
    payload: Value,
    was_multipart: bool,
}

#[derive(Default)]
struct ReceiverState {
    received: Mutex<Vec<CapturedWebhook>>,
    changed: tokio::sync::Notify,
    fail_next_500: AtomicUsize,
}

/// Extract the JSON payload from either `multipart/form-data` (`name="data"`)
/// or raw `application/json`, mirroring MoviePilot v2 and Emby receivers.
fn parse_captured_body(content_type: &str, body: &[u8]) -> (Value, bool) {
    if let Some(boundary) = content_type
        .split(';')
        .find_map(|part| part.trim().strip_prefix("boundary="))
    {
        let boundary = boundary.trim_matches('"');
        let raw = String::from_utf8_lossy(body);
        let delimiter = format!("--{boundary}");
        for section in raw.split(&delimiter) {
            if section.contains("name=\"data\"")
                && let Some((_, part_body)) = section.split_once("\r\n\r\n")
            {
                let trimmed = part_body.trim_end_matches("\r\n").trim();
                let parsed: Value =
                    serde_json::from_str(trimmed).expect("multipart data part must be valid JSON");
                return (parsed, true);
            }
        }
        panic!("multipart/form-data webhook missing 'data' part: {raw}");
    }
    let parsed: Value = serde_json::from_slice(body).expect("raw JSON webhook body must parse");
    (parsed, false)
}

async fn spawn_mock_receiver() -> (String, Arc<ReceiverState>, tokio::task::JoinHandle<()>) {
    let state = Arc::new(ReceiverState::default());
    let router = Router::new()
        .route(
            "/hook",
            post(
                |State(st): State<Arc<ReceiverState>>, headers: HeaderMap, body: Bytes| async move {
                    if st
                        .fail_next_500
                        .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1))
                        .is_ok()
                    {
                        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    }
                    let content_type = headers
                        .get("content-type")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let custom_secret = headers
                        .get("x-webhook-secret")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string);
                    let (payload, was_multipart) = parse_captured_body(&content_type, &body);
                    st.received.lock().unwrap().push(CapturedWebhook {
                        content_type,
                        custom_secret,
                        payload,
                        was_multipart,
                    });
                    st.changed.notify_one();
                    StatusCode::OK.into_response()
                },
            ),
        )
        .with_state(Arc::clone(&state));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (
        format!("http://{addr}/hook?token=supersecret"),
        state,
        handle,
    )
}

async fn wait_for_events(state: &ReceiverState, min_count: usize) -> Vec<CapturedWebhook> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let changed = state.changed.notified();
        {
            let received = state.received.lock().unwrap();
            if received.len() >= min_count {
                return received.clone();
            }
        }
        tokio::time::timeout_at(deadline, changed)
            .await
            .expect("webhook was not received");
    }
}

/// A terminal record is published only after the retry loop finishes. An admin
/// notification also follows all previous deliveries in each endpoint's FIFO.
async fn wait_for_admin_deliveries(
    app: &TestApp,
    token: &str,
    ids: &[&str],
    count: usize,
) -> Vec<Value> {
    let mut seq_rx = app.webhooks.subscribe_deliveries();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let _ = *seq_rx.borrow_and_update();
        let records: Vec<Value> = app
            .get_auth("/Linlang/Webhooks/Deliveries", token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        if ids.iter().all(|id| {
            records
                .iter()
                .filter(|record| {
                    record["EndpointId"] == *id && record["Event"] == "notifications.admin"
                })
                .count()
                >= count
        }) {
            return records;
        }
        tokio::time::timeout_at(deadline, seq_rx.changed())
            .await
            .unwrap_or_else(|_| panic!("missing delivery record for {ids:?}: {records:?}"))
            .expect("webhook delivery sequence sender closed");
    }
}

async fn create_user_and_login(
    app: &TestApp,
    pool: &emby_db::PgPool,
    is_admin: bool,
) -> (Uuid, String) {
    let prefix = if is_admin { "wh_admin" } else { "wh_user" };
    let username = format!("{prefix}_{}", Uuid::new_v4().simple());
    let (user_id, token, _) = app.create_and_login_user(pool, &username, is_admin).await;
    (user_id, token)
}

async fn create_admin_and_login(app: &TestApp, pool: &emby_db::PgPool) -> (Uuid, String) {
    create_user_and_login(app, pool, true).await
}

async fn create_normal_user_and_login(app: &TestApp, pool: &emby_db::PgPool) -> (Uuid, String) {
    create_user_and_login(app, pool, false).await
}

fn assert_no_null_values(val: &Value, path: &str) {
    match val {
        Value::Null => panic!("unexpected null at {path}"),
        Value::Object(map) => {
            for (k, v) in map {
                assert_no_null_values(v, &format!("{path}.{k}"));
            }
        }
        Value::Array(arr) => {
            for (idx, v) in arr.iter().enumerate() {
                assert_no_null_values(v, &format!("{path}[{idx}]"));
            }
        }
        _ => {}
    }
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_webhooks_emby_rest_contract_and_permissions() {
    let _guard = WEBHOOK_TEST_LOCK.lock().await;
    let app = TestApp::spawn_with_webhooks().await;
    let pool = test_pool().await;
    let (admin_id, admin_token) = create_admin_and_login(&app, &pool).await;
    let (_user_id, user_token) = create_normal_user_and_login(&app, &pool).await;
    let (hook_url, receiver, receiver_handle) = spawn_mock_receiver().await;

    // 1. Read-only Emby metadata routes accessible to authenticated users.
    let types_resp = app
        .get_auth("/Notifications/Types", &user_token)
        .send()
        .await
        .unwrap();
    assert_eq!(types_resp.status(), 200);
    let categories: Vec<Value> = types_resp.json().await.unwrap();
    assert!(categories.iter().any(|c| c["Id"] == "library"));
    assert!(categories.iter().any(|c| c["Id"] == "playback"));

    let services_resp = app
        .get_auth("/Notifications/Services", &user_token)
        .send()
        .await
        .unwrap();
    assert_eq!(services_resp.status(), 200);
    let services: Vec<Value> = services_resp.json().await.unwrap();
    assert_eq!(services[0]["Id"], "webhooks");
    assert_eq!(
        services[0]["PluginId"],
        "85a7b1d4-fbda-4e85-a0a2-ac303c9946a4"
    );

    let defaults_resp = app
        .get_auth("/Notifications/Services/Defaults", &user_token)
        .send()
        .await
        .unwrap();
    assert_eq!(defaults_resp.status(), 200);
    let defaults: Value = defaults_resp.json().await.unwrap();
    assert_eq!(defaults["Options"]["EnableMultipartFormData"], "true");
    assert_eq!(defaults["GroupItems"], true);

    // 2. Normal user cannot list/create/test/deliveries.
    let forbidden = app
        .get_auth("/Notifications/Services/Configured", &user_token)
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden.status(), 403);

    // 3. /Webhooks/Sample supports case-insensitive boolean query normalization.
    let sample_mp = app
        .get_auth(
            "/Webhooks/Sample?enablemultipartformdata=true",
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(sample_mp.status(), 200);
    let sample_mp_json: Value = sample_mp.json().await.unwrap();
    assert_eq!(sample_mp_json["ContentType"], "multipart/form-data");
    assert_eq!(sample_mp_json["Parts"][0]["Name"], "data");

    let sample_raw = app
        .get_auth(
            "/Webhooks/Sample?EnableMultipartFormData=false",
            &admin_token,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(sample_raw.status(), 200);
    let sample_raw_json: Value = sample_raw.json().await.unwrap();
    assert_eq!(
        sample_raw_json["ContentType"],
        "application/json; charset=utf-8"
    );

    // 4. /Notifications/Services/Test accepts an unsaved config and returns 200 empty body.
    let test_resp = app
        .post("/Notifications/Services/Test")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "NotifierKey": "webhooks",
            "FriendlyName": "Unsaved Test",
            "Enabled": true,
            "Options": {
                "Url": hook_url,
                "EnableMultipartFormData": "true"
            },
            "CustomHeaders": {
                "X-Webhook-Secret": "top-secret-header"
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(test_resp.status(), 200);
    let captured = wait_for_events(&receiver, 1).await;
    assert_eq!(captured.len(), 1);
    assert!(captured[0].was_multipart);
    assert!(captured[0].content_type.starts_with("multipart/form-data"));
    assert_eq!(
        captured[0].custom_secret.as_deref(),
        Some("top-secret-header")
    );
    assert_eq!(captured[0].payload["Event"], "system.webhooktest");
    assert_no_null_values(&captured[0].payload, "payload");

    // 5. Create + verify write-only custom headers + numeric LibraryId roundtrip + delete.
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("wh-lib-{}", Uuid::new_v4().simple()),
        "movies",
        &json!(["/tmp/wh-lib"]),
        &json!({}),
    )
    .await
    .unwrap();
    let lib = emby_db::repo::libraries::get_by_id(&pool, lib_id)
        .await
        .unwrap()
        .unwrap();

    let save_resp = app
        .post("/Notifications/Services/Configured")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "NotifierKey": "webhooks",
            "FriendlyName": "MoviePilot",
            "Enabled": true,
            "GroupItems": false,
            "LibraryIds": [lib.id.to_string()],
            "EventIds": ["library.new", "library.deleted", "playback.start"],
            "Options": {
                "Url": hook_url,
                "EnableMultipartFormData": "false"
            },
            "CustomHeaders": {
                "X-Webhook-Secret": "persisted-secret"
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(save_resp.status(), 200);
    let saved: Value = save_resp.json().await.unwrap();
    let saved_id = saved["Id"].as_str().unwrap().to_string();
    assert_eq!(saved["LibraryIds"], json!([lib.id.to_string()]));
    assert_eq!(saved["HasCustomHeaders"], true);
    assert_eq!(saved["CustomHeaderNames"], json!(["X-Webhook-Secret"]));
    assert!(
        saved.get("CustomHeaders").is_none(),
        "GET/POST responses must never echo raw custom header values"
    );
    assert!(
        saved["Options"].get("Headers").is_none(),
        "Options must remain a strict string map"
    );
    // The queue retires deliveries when the stored endpoint timestamp changes.
    // Echoing a redacted form must preserve both queued work and the secret.
    let endpoint_id = Uuid::parse_str(&saved_id).unwrap();
    let endpoint = || emby_db::repo::notifications::get_by_id(&pool, endpoint_id);
    let before = endpoint().await.unwrap().unwrap();
    let repeated = app
        .post("/Notifications/Services/Configured")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&saved)
        .send()
        .await
        .unwrap();
    assert_eq!(repeated.status(), 200);
    assert_eq!(repeated.json::<Value>().await.unwrap(), saved);
    // A dispatcher whose initial load failed has no in-memory endpoints.
    // An identical save must restore subscriptions without retiring jobs.
    let (fs, _fs_rx) = tokio::sync::mpsc::channel(1);
    let (webhook, _webhook_rx) = tokio::sync::mpsc::channel(1);
    let (restarted, _, _) =
        emby_app::runtime::ServiceFactory::new(pool.clone(), (*app.state.config).clone(), fs);
    let restarted = restarted.with_webhook_sender(webhook);
    let fresh = Arc::new(restarted.webhooks());
    let events = restarted.library_events();
    assert!(!events.has_deleted_webhook_subscribers());
    let form = serde_json::from_value(saved.clone()).unwrap();
    fresh.save(admin_id, &form).await.unwrap();
    assert!(events.has_deleted_webhook_subscribers());
    let after = endpoint().await.unwrap().unwrap();
    assert_eq!(after.updated_at, before.updated_at);
    assert_eq!(after.custom_headers, before.custom_headers);

    // Each new service starts with no published configuration. A mutation
    // on an unrelated endpoint must restore the saved deletion subscriber.
    let cold_service = || {
        let (fs, _fs_rx) = tokio::sync::mpsc::channel(1);
        let (webhook, _webhook_rx) = tokio::sync::mpsc::channel(1);
        let (factory, _, _) =
            emby_app::runtime::ServiceFactory::new(pool.clone(), (*app.state.config).clone(), fs);
        let factory = factory.with_webhook_sender(webhook);
        let events = factory.library_events();
        assert!(!events.has_deleted_webhook_subscribers());
        (Arc::new(factory.webhooks()), events)
    };
    let mut other = form.clone();
    other.id = None;
    other.event_ids = vec!["playback.start".into()];
    for (name, enabled) in [("create", true), ("edit", true), ("disable", false)] {
        other.friendly_name = name.into();
        other.enabled = enabled;
        let (service, events) = cold_service();
        let Ok(saved) = service.save(admin_id, &other).await else {
            panic!("cold save failed")
        };
        assert!(events.has_deleted_webhook_subscribers());
        other = saved;
    }
    let (service, events) = cold_service();
    let Some(id) = other.id.as_deref().and_then(|id| Uuid::parse_str(id).ok()) else {
        panic!("missing test endpoint ID")
    };
    assert!(service.delete(id).await.is_ok());
    assert!(events.has_deleted_webhook_subscribers());

    // 6. /Linlang/Webhooks/Test against saved Id reuses persisted secret header and sends raw JSON.
    let admin_test_resp = app
        .post("/Linlang/Webhooks/Test")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "Id": saved_id,
            "NotifierKey": "webhooks",
            "FriendlyName": "MoviePilot",
            "Enabled": true,
            "Options": {
                "Url": hook_url,
                "EnableMultipartFormData": "false"
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(admin_test_resp.status(), 200);
    let admin_test_json: Value = admin_test_resp.json().await.unwrap();
    assert_eq!(admin_test_json["Ok"], true);
    assert_eq!(admin_test_json["StatusCode"], 200);

    let captured = wait_for_events(&receiver, 2).await;
    assert_eq!(captured.len(), 2);
    assert!(!captured[1].was_multipart);
    assert!(captured[1].content_type.starts_with("application/json"));
    assert_eq!(
        captured[1].custom_secret.as_deref(),
        Some("persisted-secret")
    );

    // 7. Deliveries log redacts query tokens.
    let del_resp = app
        .get_auth("/Linlang/Webhooks/Deliveries", &admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), 200);
    let deliveries: Vec<Value> = del_resp.json().await.unwrap();
    assert!(deliveries.len() >= 2);
    let log = Value::Array(deliveries.clone()).to_string();
    for secret in ["supersecret", "persisted-secret", "top-secret-header"] {
        assert!(
            !log.contains(secret),
            "delivery records must omit credentials"
        );
    }
    assert_eq!(deliveries[0]["StatusCode"], 200);
    let host_str = deliveries[0]["TargetHost"].as_str().unwrap();
    assert!(
        !host_str.contains("supersecret"),
        "delivery log must redact URL path & query secrets: {host_str}"
    );

    // 8. /Webhooks/Test requires auth and returns 204 when authenticated.
    assert_eq!(
        app.post("/Webhooks/Test").send().await.unwrap().status(),
        401
    );
    assert_eq!(
        app.post("/Webhooks/Test")
            .header("X-Emby-Authorization", emby_auth_header(&admin_token))
            .json(&json!({"Event": "system.webhooktest"}))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );

    // Cleanup
    let del_cfg = app
        .delete(&format!("/Notifications/Services/Configured?Id={saved_id}"))
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .send()
        .await
        .unwrap();
    assert_eq!(del_cfg.status(), 204);
    for endpoint in [
        "/Notifications/Services/Configured",
        "/Linlang/Webhooks/Test",
    ] {
        let stale = app
            .post(endpoint)
            .header("X-Emby-Authorization", emby_auth_header(&admin_token))
            .json(&saved)
            .send()
            .await
            .unwrap();
        assert_eq!(stale.status(), StatusCode::NOT_FOUND);
    }
    assert!(
        emby_db::repo::notifications::get_by_id(&pool, Uuid::parse_str(&saved_id).unwrap())
            .await
            .unwrap()
            .is_none()
    );
    let _ = emby_db::repo::libraries::delete(&pool, lib_id).await;
    receiver_handle.abort();
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_webhooks_playback_ordering_strm_sanitization_and_events() {
    let _guard = WEBHOOK_TEST_LOCK.lock().await;
    let app = TestApp::spawn_with_webhooks().await;
    let pool = test_pool().await;
    let (admin_id, admin_token) = create_admin_and_login(&app, &pool).await;
    let (hook_url, receiver, receiver_handle) = spawn_mock_receiver().await;

    // Seed TV library -> Series -> Season -> STRM Episode with TMDB ID & remote signed target.
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("wh-tv-{}", Uuid::new_v4().simple()),
        "tvshows",
        &json!(["/media/tv"]),
        &json!({}),
    )
    .await
    .unwrap();
    let series_id = items::insert(
        &pool,
        &MediaItemInsert {
            name: "Breaking Bad".into(),
            item_type: "Series".into(),
            library_id: lib_id,
            is_folder: true,
            is_synthetic: true,
            provider_ids: json!({ "Tmdb": "1396" }),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let season_id = items::insert(
        &pool,
        &MediaItemInsert {
            name: "Season 1".into(),
            item_type: "Season".into(),
            library_id: lib_id,
            parent_id: Some(series_id),
            series_id: Some(series_id),
            index_number: Some(1),
            is_folder: true,
            is_synthetic: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let ep_id = items::insert(
        &pool,
        &MediaItemInsert {
            name: "Pilot".into(),
            item_type: "Episode".into(),
            library_id: lib_id,
            parent_id: Some(season_id),
            series_id: Some(series_id),
            season_id: Some(season_id),
            parent_index_number: Some(1),
            index_number: Some(1),
            run_time_ticks: Some(30_000_000_000),
            path: Some("/media/tv/Breaking Bad/S01E01.strm".into()),
            strm_target: Some("https://cloud.example.com/115/file?sign=LEAKED_TOKEN".into()),
            provider_ids: json!({ "Tmdb": "62085" }),
            extra_data: json!({ "SeriesName": "Breaking Bad" }),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let ep_row = items::get_by_id(&pool, ep_id).await.unwrap().unwrap();
    let series_row = items::get_by_id(&pool, series_id).await.unwrap().unwrap();

    // Register MoviePilot-style webhook subscribing to playback, userdata, user, and admin events.
    let save_resp = app
        .post("/Notifications/Services/Configured")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "NotifierKey": "webhooks",
            "FriendlyName": "MP + HA",
            "Enabled": true,
            "GroupItems": false,
            "EventIds": [
                "playback.start",
                "playback.pause",
                "playback.unpause",
                "playback.stop",
                "item.markplayed",
                "item.markunplayed",
                "item.rate",
                "user.authenticationfailed",
                "notifications.admin"
            ],
            "Options": {
                "Url": hook_url,
                "EnableMultipartFormData": "true"
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(save_resp.status(), 200);
    let saved_id = save_resp.json::<Value>().await.unwrap()["Id"]
        .as_str()
        .unwrap()
        .to_string();

    // 1. Playback sequence: start -> progress(false) -> pause(true) -> duplicate pause(true) -> unpause(EventName) -> stop(95%)
    let auth_hdr = emby_auth_header(&admin_token);
    let ep_pub = ep_row.id.to_string();

    assert_eq!(
        app.post("/Sessions/Playing")
            .header("X-Emby-Authorization", &auth_hdr)
            .json(&json!({
                "ItemId": ep_pub,
                "PositionTicks": 0,
                "PlaySessionId": "ps-1",
                "IsPaused": false
            }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    // Normal time update (not paused) -> must NOT fire pause/unpause
    assert_eq!(
        app.post("/Sessions/Playing/Progress")
            .header("X-Emby-Authorization", &auth_hdr)
            .json(&json!({
                "ItemId": ep_pub,
                "PositionTicks": 1_000_000_000_i64,
                "PlaySessionId": "ps-1",
                "IsPaused": false
            }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    // Pause -> fires playback.pause
    assert_eq!(
        app.post("/Sessions/Playing/Progress")
            .header("X-Emby-Authorization", &auth_hdr)
            .json(&json!({
                "ItemId": ep_pub,
                "PositionTicks": 2_000_000_000_i64,
                "PlaySessionId": "ps-1",
                "IsPaused": true
            }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    // Duplicate paused heartbeat -> must NOT fire a second pause
    assert_eq!(
        app.post("/Sessions/Playing/Progress")
            .header("X-Emby-Authorization", &auth_hdr)
            .json(&json!({
                "ItemId": ep_pub,
                "PositionTicks": 2_000_000_000_i64,
                "PlaySessionId": "ps-1",
                "IsPaused": true
            }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    // Resume via EventName="Unpause" (without IsPaused) -> fires playback.unpause
    assert_eq!(
        app.post("/Sessions/Playing/Progress")
            .header("X-Emby-Authorization", &auth_hdr)
            .json(&json!({
                "ItemId": ep_pub,
                "PositionTicks": 3_000_000_000_i64,
                "PlaySessionId": "ps-1",
                "EventName": "Unpause"
            }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    // Stop at 95% -> PlayedToCompletion must be true
    assert_eq!(
        app.post("/Sessions/Playing/Stopped")
            .header("X-Emby-Authorization", &auth_hdr)
            .json(&json!({
                "ItemId": ep_pub,
                "PositionTicks": 28_500_000_000_i64,
                "PlaySessionId": "ps-1"
            }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );

    let playback_events = wait_for_events(&receiver, 4).await;
    assert_eq!(playback_events.len(), 4);
    let names: Vec<&str> = playback_events
        .iter()
        .map(|e| e.payload["Event"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        vec![
            "playback.start",
            "playback.pause",
            "playback.unpause",
            "playback.stop"
        ]
    );

    // Verify MoviePilot fields, zero nulls, and STRM direct URL sanitization.
    let stop_payload = &playback_events[3].payload;
    assert_no_null_values(stop_payload, "stop");
    let login = emby_db::repo::sessions::get_by_token(&pool, &admin_token)
        .await
        .unwrap()
        .unwrap();
    let session = &stop_payload["Session"];
    assert_eq!(session["Id"], login.id);
    assert_eq!(session["Client"], json!(login.client_name));
    assert_eq!(session["DeviceId"], login.device_id);
    assert_eq!(session["DeviceName"], json!(login.device_name));
    assert_eq!(session["ApplicationVersion"], json!(login.app_version));
    assert_eq!(session["RemoteEndPoint"], json!(login.remote_end_point));
    assert!(session.get("Capabilities").is_none());
    assert_eq!(stop_payload["Item"]["Id"], ep_row.id.to_string());
    assert_eq!(stop_payload["Item"]["SeriesId"], series_row.id.to_string());
    assert_eq!(stop_payload["Item"]["SeriesName"], "Breaking Bad");
    assert!(
        stop_payload["Title"]
            .as_str()
            .unwrap()
            .contains("Breaking Bad S01E01 - Pilot")
    );
    assert_eq!(stop_payload["Item"]["ParentIndexNumber"], 1);
    assert_eq!(stop_payload["Item"]["IndexNumber"], 1);
    assert_eq!(stop_payload["Item"]["ProviderIds"]["Tmdb"], "62085");
    assert_eq!(
        stop_payload["Item"]["Path"],
        "/media/tv/Breaking Bad/S01E01.strm"
    );
    assert_eq!(stop_payload["PlaybackInfo"]["PlayedToCompletion"], true);
    let serialized = serde_json::to_string(stop_payload).unwrap();
    assert!(
        !serialized.contains("LEAKED_TOKEN") && !serialized.contains("cloud.example.com"),
        "STRM remote target URL must never leak into webhook payload: {serialized}"
    );

    // 2. Favorite (item.rate), markplayed, markunplayed, auth failed, and admin notification (with 500 retry!).
    let admin_id_str = admin_id.simple().to_string();
    assert_eq!(
        app.post_auth(
            &format!("/Users/{admin_id_str}/FavoriteItems/{ep_pub}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .status(),
        200
    );
    assert_eq!(
        app.post_auth(
            &format!("/Users/{admin_id_str}/PlayedItems/{ep_pub}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .status(),
        200
    );
    assert_eq!(
        app.delete_auth(
            &format!("/Users/{admin_id_str}/PlayedItems/{ep_pub}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .status(),
        200
    );
    // Auth failed (unknown user)
    let bad_login = app
        .post("/Users/AuthenticateByName")
        .header("X-Emby-Authorization", emby_auth_header(""))
        .json(&json!({ "Username": "nonexistent_wh_user", "Pw": "wrong" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_login.status(), 401);

    // Finish preceding playback, user-data, and authentication events first.
    wait_for_events(&receiver, 8).await;
    // Force one transient 500 before admin notification (with OpenAPI boolean DisplayDateTime) to verify retry succeeds!
    receiver.fail_next_500.store(1, Ordering::SeqCst);
    let admin_notif = app
        .post("/Notifications/Admin?Name=BackupReady&Description=AllGood&Level=Warning")
        .header("X-Emby-Authorization", &auth_hdr)
        .json(&json!({ "DisplayDateTime": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(admin_notif.status(), 200);

    let all_events = wait_for_events(&receiver, 9).await;
    let all_names: Vec<&str> = all_events
        .iter()
        .map(|e| e.payload["Event"].as_str().unwrap())
        .collect();
    assert!(all_names.contains(&"item.rate"));
    assert!(all_names.contains(&"item.markplayed"));
    assert!(all_names.contains(&"item.markunplayed"));
    assert!(all_names.contains(&"user.authenticationfailed"));
    assert!(all_names.contains(&"notifications.admin"));
    let admin_ev = all_events
        .iter()
        .find(|e| e.payload["Event"] == "notifications.admin")
        .unwrap();
    assert_eq!(admin_ev.payload["Title"], "BackupReady");
    assert_eq!(admin_ev.payload["Severity"], "Warning");

    // A series rename changes subsequent notifications, not the STRM path
    // or the title recorded when the first play actually happened.
    for (path, body) in [
        (
            format!("/Items/{series_id}"),
            json!({"Name":"Renamed Show"}),
        ),
        (
            "/Sessions/Playing".into(),
            json!({"ItemId":ep_pub, "PlaySessionId":"ps-2"}),
        ),
        (
            "/Sessions/Playing/Stopped".into(),
            json!({"PlaySessionId":"ps-2"}),
        ),
    ] {
        let response = app
            .post_auth(&path, &admin_token)
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 204, "{path}");
    }
    let replay = wait_for_events(&receiver, all_events.len() + 2).await;
    for (event, expected) in replay[all_events.len()..]
        .iter()
        .zip(["playback.start", "playback.stop"])
    {
        let payload = &event.payload;
        assert_eq!(payload["Event"], expected);
        assert_eq!(payload["Item"]["Id"], ep_pub);
        assert_eq!(payload["Item"]["SeriesName"], "Renamed Show");
        assert_eq!(payload["Item"]["Path"], stop_payload["Item"]["Path"]);
        assert!(
            payload["Title"]
                .as_str()
                .unwrap()
                .contains("Renamed Show S01E01 - Pilot")
        );
    }
    let starts: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM activity_log WHERE user_id = $1 AND item_id = $2 AND type = 'playback.start' ORDER BY id",
    )
    .bind(admin_id)
    .bind(ep_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(starts.len(), 2);
    assert!(starts[0].contains("Breaking Bad - S1, Ep1 - Pilot"));
    assert!(starts[1].contains("Renamed Show - S1, Ep1 - Pilot"));

    // Cleanup
    let _ = app
        .delete(&format!("/Notifications/Services/Configured?Id={saved_id}"))
        .header("X-Emby-Authorization", &auth_hdr)
        .send()
        .await;
    let _ = emby_db::repo::libraries::delete(&pool, lib_id).await;
    receiver_handle.abort();
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_webhooks_multiversion_playback_and_omitted_itemid_pause_stop() {
    let _guard = WEBHOOK_TEST_LOCK.lock().await;
    let app = TestApp::spawn_with_webhooks().await;
    let pool = test_pool().await;
    let (_admin_id, admin_token) = create_admin_and_login(&app, &pool).await;
    let (hook_url, receiver, receiver_handle) = spawn_mock_receiver().await;

    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("wh-mv-{}", Uuid::new_v4().simple()),
        "movies",
        &json!(["/media/movies"]),
        &json!({}),
    )
    .await
    .unwrap();
    let lib = emby_db::repo::libraries::get_by_id(&pool, lib_id)
        .await
        .unwrap()
        .unwrap();

    // Two sibling physical versions sharing one presentation/entity via source_group.
    let v1080_id = items::insert(
        &pool,
        &MediaItemInsert {
            name: "Dune".into(),
            item_type: "Movie".into(),
            library_id: lib_id,
            source_group: Some("dune-2021".into()),
            run_time_ticks: Some(90_000_000_000),
            path: Some("/media/movies/Dune/Dune.1080p.mkv".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let v4k_id = items::insert(
        &pool,
        &MediaItemInsert {
            name: "Dune".into(),
            item_type: "Movie".into(),
            library_id: lib_id,
            source_group: Some("dune-2021".into()),
            run_time_ticks: Some(100_000_000_000),
            path: Some("/media/movies/Dune/Dune.2160p.mkv".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let v1080 = items::get_by_id(&pool, v1080_id).await.unwrap().unwrap();
    let v4k = items::get_by_id(&pool, v4k_id).await.unwrap().unwrap();

    let auth_hdr = emby_auth_header(&admin_token);
    let save_resp = app
        .post("/Notifications/Services/Configured")
        .header("X-Emby-Authorization", &auth_hdr)
        .json(&json!({
            "NotifierKey": "webhooks",
            "FriendlyName": "MV Scoped",
            "Enabled": true,
            "LibraryIds": [lib.id.to_string()],
            "EventIds": ["playback.start", "playback.pause", "playback.stop"],
            "Options": {
                "Url": hook_url,
                "EnableMultipartFormData": "true"
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(save_resp.status(), 200);
    let saved_id = save_resp.json::<Value>().await.unwrap()["Id"]
        .as_str()
        .unwrap()
        .to_string();

    // Start via 1080p canonical item ID, explicitly selecting the 4K MediaSourceId.
    let ms_4k = format!("mediasource_{}", v4k.id);
    assert_eq!(
        app.post("/Sessions/Playing")
            .header("X-Emby-Authorization", &auth_hdr)
            .json(&json!({
                "ItemId": v1080.id.to_string(),
                "MediaSourceId": ms_4k,
                "PositionTicks": 0,
                "PlaySessionId": "ps-mv-1",
                "IsPaused": false
            }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );

    // Pause WITHOUT ItemId -> must resolve cached 4K version and still emit playback.pause.
    assert_eq!(
        app.post("/Sessions/Playing/Progress")
            .header("X-Emby-Authorization", &auth_hdr)
            .json(&json!({
                "PositionTicks": 5_000_000_000_i64,
                "PlaySessionId": "ps-mv-1",
                "IsPaused": true
            }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );

    // Stop WITHOUT ItemId at 95% of 4K runtime (95e9 / 100e9) -> must report 4K path & PlayedToCompletion=true.
    assert_eq!(
        app.post("/Sessions/Playing/Stopped")
            .header("X-Emby-Authorization", &auth_hdr)
            .json(&json!({
                "PositionTicks": 95_000_000_000_i64,
                "PlaySessionId": "ps-mv-1"
            }))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );

    let events = wait_for_events(&receiver, 3).await;
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].payload["Event"], "playback.start");
    assert_eq!(
        events[0].payload["Item"]["Path"],
        "/media/movies/Dune/Dune.2160p.mkv"
    );
    assert_eq!(events[1].payload["Event"], "playback.pause");
    assert_eq!(
        events[1].payload["Item"]["Path"],
        "/media/movies/Dune/Dune.2160p.mkv"
    );
    assert_eq!(events[2].payload["Event"], "playback.stop");
    assert_eq!(
        events[2].payload["Item"]["Path"],
        "/media/movies/Dune/Dune.2160p.mkv"
    );
    assert_eq!(
        events[2].payload["PlaybackInfo"]["PlayedToCompletion"],
        true
    );

    // Cleanup
    let _ = app
        .delete(&format!("/Notifications/Services/Configured?Id={saved_id}"))
        .header("X-Emby-Authorization", &auth_hdr)
        .send()
        .await;
    let _ = emby_db::repo::libraries::delete(&pool, lib_id).await;
    receiver_handle.abort();
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_webhooks_library_validation_header_clearing_scoped_auth_and_4xx_no_retry() {
    let _guard = WEBHOOK_TEST_LOCK.lock().await;
    let app = TestApp::spawn_with_webhooks().await;
    let pool = test_pool().await;
    let (admin_id, admin_token) = create_admin_and_login(&app, &pool).await;
    let auth_hdr = emby_auth_header(&admin_token);
    let (hook_url, receiver, receiver_handle) = spawn_mock_receiver().await;

    // Seed one library and one movie to verify LibraryIds only accepts real libraries.
    let lib_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("wh-val-{}", Uuid::new_v4().simple()),
        "movies",
        &json!(["/media/val"]),
        &json!({}),
    )
    .await
    .unwrap();
    let movie_id = items::insert(
        &pool,
        &MediaItemInsert {
            name: "NotALibrary".into(),
            item_type: "Movie".into(),
            library_id: lib_id,
            path: Some("/media/val/movie.mkv".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let movie = items::get_by_id(&pool, movie_id).await.unwrap().unwrap();

    // 1. Passing a Movie ID or a random nonexistent UUID in LibraryIds MUST return 400.
    let bad_movie_lib = app
        .post("/Notifications/Services/Configured")
        .header("X-Emby-Authorization", &auth_hdr)
        .json(&json!({
            "NotifierKey": "webhooks",
            "FriendlyName": "BadLibMovie",
            "Enabled": true,
            "LibraryIds": [movie.id.to_string()],
            "EventIds": ["library.new"],
            "Options": { "Url": hook_url }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        bad_movie_lib.status(),
        StatusCode::BAD_REQUEST,
        "Movie ID must be rejected in LibraryIds"
    );

    let bad_uuid_lib = app
        .post("/Notifications/Services/Configured")
        .header("X-Emby-Authorization", &auth_hdr)
        .json(&json!({
            "NotifierKey": "webhooks",
            "FriendlyName": "BadLibUuid",
            "Enabled": true,
            "LibraryIds": [Uuid::new_v4().to_string()],
            "EventIds": ["library.new"],
            "Options": { "Url": hook_url }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        bad_uuid_lib.status(),
        StatusCode::BAD_REQUEST,
        "nonexistent UUID must be rejected in LibraryIds"
    );

    for (field, invalid) in [
        ("UserIds", json!([" "])),
        ("LibraryIds", json!([" "])),
        ("DeviceIds", json!([" "])),
        (
            "Options",
            json!({"Url": hook_url, "EnableMultipartFormData": "invalid"}),
        ),
    ] {
        let mut invalid_body = json!({"NotifierKey":"webhooks","Options":{"Url":hook_url}});
        invalid_body[field] = invalid;
        let rejected = app
            .post("/Notifications/Services/Configured")
            .header("X-Emby-Authorization", &auth_hdr)
            .json(&invalid_body)
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST, "{field}");
    }

    // 2. Save custom header -> update with ClearCustomHeaders=true -> test no longer sends old header.
    let created: Value = app
        .post("/Notifications/Services/Configured")
        .header("X-Emby-Authorization", &auth_hdr)
        .json(&json!({
            "NotifierKey": "webhooks",
            "FriendlyName": "HeaderClearTest",
            "Enabled": true,
            "UserIds": [admin_id.simple().to_string()],
            "EventIds": ["user.authenticationfailed"],
            "Options": { "Url": hook_url, "EnableMultipartFormData": "false" },
            "CustomHeaders": { "X-Webhook-Secret": "to-be-cleared" }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let scoped_id = created["Id"].as_str().unwrap().to_string();
    assert_eq!(created["HasCustomHeaders"], true);

    // Test and save share the same secret reuse rules. A corrupt stored
    // header cannot be dropped by a partial edit, even when the other is valid.
    let edit = json!({
        "Id": scoped_id, "NotifierKey": "webhooks", "Enabled": true,
        "Options": { "Url": hook_url }, "EventIds": ["user.authenticationfailed"]
    });
    let mut redirected = edit.clone();
    redirected["Options"]["Url"] = json!(format!("{hook_url}/different"));
    for endpoint in [
        "/Linlang/Webhooks/Test",
        "/Notifications/Services/Configured",
    ] {
        assert_eq!(
            app.post(endpoint)
                .header("X-Emby-Authorization", &auth_hdr)
                .json(&redirected)
                .send()
                .await
                .unwrap()
                .status(),
            400
        );
    }
    let id = Uuid::parse_str(&scoped_id).unwrap();
    let broken = json!({"X-Webhook-Secret": "to-be-cleared", "X-Broken": 42});
    sqlx::query("UPDATE user_notifications SET custom_headers=$2 WHERE id=$1")
        .bind(id)
        .bind(&broken)
        .execute(&pool)
        .await
        .unwrap();
    for endpoint in [
        "/Linlang/Webhooks/Test",
        "/Notifications/Services/Configured",
    ] {
        let rejected = app
            .post(endpoint)
            .header("X-Emby-Authorization", &auth_hdr)
            .json(&edit)
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), 500);
        assert!(!rejected.text().await.unwrap().contains("to-be-cleared"));
    }
    let stored = emby_db::repo::notifications::get_by_id(&pool, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.custom_headers, broken);
    sqlx::query("UPDATE user_notifications SET custom_headers=$2 WHERE id=$1")
        .bind(id)
        .bind(json!({"X-Webhook-Secret": "to-be-cleared"}))
        .execute(&pool)
        .await
        .unwrap();

    // A positional array is not an options object, even if Serde could decode it as a tuple.
    sqlx::query("UPDATE user_notifications SET options=$2 WHERE id=$1")
        .bind(id)
        .bind(json!([hook_url, false]))
        .execute(&pool)
        .await
        .unwrap();
    let invalid = app
        .post("/Linlang/Webhooks/Test")
        .header("X-Emby-Authorization", &auth_hdr)
        .json(&edit)
        .send()
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::INTERNAL_SERVER_ERROR);
    sqlx::query("UPDATE user_notifications SET options=$2 WHERE id=$1")
        .bind(id)
        .bind(&stored.options)
        .execute(&pool)
        .await
        .unwrap();

    let cleared: Value = app
        .post("/Notifications/Services/Configured")
        .header("X-Emby-Authorization", &auth_hdr)
        .json(&json!({
            "Id": scoped_id,
            "NotifierKey": "webhooks",
            "FriendlyName": "HeaderClearTest",
            "Enabled": true,
            "UserIds": [admin_id.simple().to_string()],
            "EventIds": ["user.authenticationfailed", "notifications.admin"],
            "Options": { "Url": hook_url, "EnableMultipartFormData": "false" },
            "ClearCustomHeaders": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(cleared.get("HasCustomHeaders").is_none());

    let test_res: Value = app
        .post("/Linlang/Webhooks/Test")
        .header("X-Emby-Authorization", &auth_hdr)
        .json(&json!({
            "Id": scoped_id,
            "NotifierKey": "webhooks",
            "FriendlyName": "HeaderClearTest",
            "Enabled": true,
            "Options": { "Url": hook_url, "EnableMultipartFormData": "false" }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(test_res["Ok"], true);
    let captured = wait_for_events(&receiver, 1).await;
    assert_eq!(
        captured[0].custom_secret, None,
        "cleared custom header must no longer be sent"
    );

    // 3. Unknown-user auth failure MUST NOT fire a webhook scoped to UserIds=[admin_id],
    //    while an unscoped webhook receives it once and rate-limits the immediate duplicate.
    let (global_url, global_receiver, global_handle) = spawn_mock_receiver().await;
    let global_cfg: Value = app
        .post("/Notifications/Services/Configured")
        .header("X-Emby-Authorization", &auth_hdr)
        .json(&json!({
            "NotifierKey": "webhooks",
            "FriendlyName": "GlobalAuthFailed",
            "Enabled": true,
            "EventIds": ["user.authenticationfailed", "notifications.admin"],
            "Options": { "Url": global_url, "EnableMultipartFormData": "false" }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let global_id = global_cfg["Id"].as_str().unwrap().to_string();

    let unknown_user = format!("ghost_{}", Uuid::new_v4().simple());
    for _ in 0..2 {
        let resp = app
            .post("/Users/AuthenticateByName")
            .header("X-Emby-Authorization", emby_auth_header(""))
            .json(&json!({ "Username": unknown_user, "Pw": "bad" }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }
    // 4. Non-retryable 400 response must attempt exactly once and appear in /Deliveries, then DELETE clears it.
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_c = Arc::clone(&attempts);
    let err_router = Router::new().route(
        "/bad400",
        post(move || {
            let attempts = Arc::clone(&attempts_c);
            async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                StatusCode::BAD_REQUEST
            }
        }),
    );
    let err_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let err_url = format!("http://{}/bad400", err_listener.local_addr().unwrap());
    let err_handle = tokio::spawn(async move {
        let _ = axum::serve(err_listener, err_router).await;
    });

    let err_cfg: Value = app
        .post("/Notifications/Services/Configured")
        .header("X-Emby-Authorization", &auth_hdr)
        .json(&json!({
            "NotifierKey": "webhooks",
            "FriendlyName": "Always400",
            "Enabled": true,
            "EventIds": ["notifications.admin"],
            "Options": { "Url": err_url, "EnableMultipartFormData": "false" }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let err_id = err_cfg["Id"].as_str().unwrap().to_string();

    assert_eq!(
        app.post("/Notifications/Admin?Name=Check400&Description=NoRetry")
            .header("X-Emby-Authorization", &auth_hdr)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let deliveries =
        wait_for_admin_deliveries(&app, &admin_token, &[&scoped_id, &global_id, &err_id], 1).await;
    let names = |state: &ReceiverState| {
        state
            .received
            .lock()
            .unwrap()
            .iter()
            .map(|record| record.payload["Event"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        names(&global_receiver),
        ["user.authenticationfailed", "notifications.admin"]
    );
    assert_eq!(
        names(&receiver),
        ["system.webhooktest", "notifications.admin"]
    );
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "400 Bad Request webhook response must not be retried"
    );
    assert!(
        deliveries.iter().any(|d| d["EndpointName"] == "Always400"
            && d["Success"] == false
            && d["StatusCode"] == 400),
        "failed 400 delivery must be recorded in /Linlang/Webhooks/Deliveries"
    );

    assert_eq!(
        app.delete("/Linlang/Webhooks/Deliveries")
            .header("X-Emby-Authorization", &auth_hdr)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    let cleared_deliveries: Vec<Value> = app
        .get_auth("/Linlang/Webhooks/Deliveries", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(cleared_deliveries.is_empty());

    // Cleanup
    for id in [scoped_id, global_id, err_id] {
        let _ = app
            .delete(&format!("/Notifications/Services/Configured?Id={id}"))
            .header("X-Emby-Authorization", &auth_hdr)
            .send()
            .await;
    }
    let _ = emby_db::repo::libraries::delete(&pool, lib_id).await;
    receiver_handle.abort();
    global_handle.abort();
    err_handle.abort();
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_webhooks_unrelated_delete_preserves_fifo_but_own_delete_stops_retry() {
    let _guard = WEBHOOK_TEST_LOCK.lock().await;
    let app = TestApp::spawn_with_webhooks().await;
    let pool = test_pool().await;
    let (_, token) = create_admin_and_login(&app, &pool).await;
    let auth = emby_auth_header(&token);
    let (other_url, other, other_handle) = spawn_mock_receiver().await;

    let (tx, mut received) = tokio::sync::mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let gate = Arc::clone(&release);
    let router = Router::new().route(
        "/hook",
        post(move |axum::Json(body): axum::Json<Value>| {
            let gate = Arc::clone(&gate);
            let tx = tx.clone();
            async move {
                let title = body["Title"].as_str().unwrap();
                tx.send(title.to_owned()).unwrap();
                match title {
                    "First" => {
                        gate.notified().await;
                        StatusCode::OK
                    }
                    "Obsolete" => {
                        gate.notified().await;
                        StatusCode::SERVICE_UNAVAILABLE
                    }
                    _ => StatusCode::OK,
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/hook", listener.local_addr().unwrap());
    let handle = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let configure = |target: &str| {
        app.post("/Notifications/Services/Configured")
            .header("X-Emby-Authorization", &auth)
            .json(&json!({
                "NotifierKey":"webhooks", "Enabled":true, "EventIds":["notifications.admin"],
                "Options":{"Url":target, "EnableMultipartFormData":"false"}
            }))
    };
    let primary: Value = configure(&url)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let secondary: Value = configure(&other_url)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = primary["Id"].as_str().unwrap();
    let delete = |id: &str| {
        app.delete(&format!("/Notifications/Services/Configured?Id={id}"))
            .header("X-Emby-Authorization", &auth)
    };
    let notify = |title: &str| {
        app.post(&format!("/Notifications/Admin?Name={title}"))
            .header("X-Emby-Authorization", &auth)
    };
    let mut next = async || {
        tokio::time::timeout(Duration::from_secs(10), received.recv())
            .await
            .expect("delivery did not start")
            .unwrap()
    };

    notify("First")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(next().await, "First");
    notify("Queued")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    // The other endpoint observed both events, so Queued is behind the blocked First.
    wait_for_events(&other, 2).await;
    delete(secondary["Id"].as_str().unwrap())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    release.notify_one();
    assert_eq!(next().await, "Queued");

    notify("Obsolete")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(next().await, "Obsolete");
    delete(id).send().await.unwrap().error_for_status().unwrap();
    release.notify_one();
    let deliveries = wait_for_admin_deliveries(&app, &token, &[id], 3).await;
    assert!(
        deliveries
            .iter()
            .any(|d| d["EndpointId"] == id && d["StatusCode"] == 503 && d["Success"] == false)
    );
    assert!(received.try_recv().is_err(), "deleted endpoint retried");
    handle.abort();
    other_handle.abort();
}

const TEST_BOT_TOKEN: &str = "123456789:AAH_test_token_value_1234567890";
const PARTY_EFFECT_ID: &str = "5046509860389126442";
const MOVIE_POSTER_PNG_B64: &str = concat!(
    "iVBORw0KGgoAAAANSUhEUgAAAMgAAAEsAQAAAACugcETAAAAHklEQVR42u3BMQEA",
    "AADCoPVPbQdvoAAAAAAAAADgNx54AAG94zQeAAAAAElFTkSuQmCC",
);
const CONFIGURED_SERVICES: &str = "/Notifications/Services/Configured";

struct CapturedTelegramRequest {
    bot_segment: String,
    method: String,
    fields: HashMap<String, String>,
    photo_bytes: Option<Vec<u8>>,
    json_body: Option<Value>,
    reply_markup: Option<Value>,
    message_effect_id: Option<String>,
    received_at: Instant,
}

async fn capture_telegram_photo(
    bot_segment: String,
    mut form: Multipart,
) -> anyhow::Result<CapturedTelegramRequest> {
    let received_at = Instant::now();
    let mut fields = HashMap::new();
    let mut photo_bytes = None;
    while let Some(field) = form.next_field().await? {
        let name = field.name().context("unnamed Telegram field")?.to_owned();
        let bytes = field.bytes().await?;
        if name == "photo" {
            photo_bytes = Some(bytes.to_vec());
        } else {
            fields.insert(name, String::from_utf8(bytes.to_vec())?);
        }
    }
    let reply_markup = fields
        .get("reply_markup")
        .map(|raw| serde_json::from_str(raw))
        .transpose()?;
    let message_effect_id = fields.remove("message_effect_id");
    Ok(CapturedTelegramRequest {
        bot_segment,
        method: "sendPhoto".into(),
        fields,
        photo_bytes,
        json_body: None,
        reply_markup,
        message_effect_id,
        received_at,
    })
}

type MockTelegramReply = (StatusCode, Value);

fn telegram_success(message_id: i64) -> MockTelegramReply {
    (
        StatusCode::OK,
        json!({"ok": true, "result": {"message_id": message_id}}),
    )
}

#[derive(Clone)]
struct BotResponder {
    tx: mpsc::UnboundedSender<CapturedTelegramRequest>,
    replies: Arc<Mutex<VecDeque<MockTelegramReply>>>,
    send_photo_count: Arc<AtomicUsize>,
}

impl BotResponder {
    fn respond(
        &self,
        request: CapturedTelegramRequest,
    ) -> Result<(StatusCode, Json<Value>), StatusCode> {
        if request.method == "sendPhoto" {
            self.send_photo_count.fetch_add(1, Ordering::SeqCst);
        }
        let (status, body) = match lock_unpoisoned(&self.replies).pop_front() {
            Some(reply) => reply,
            None => telegram_success(1),
        };
        self.tx
            .send(request)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        Ok((status, Json(body)))
    }
}

struct MockTelegram {
    addr: SocketAddr,
    replies: Arc<Mutex<VecDeque<MockTelegramReply>>>,
    send_photo_count: Arc<AtomicUsize>,
    rx: mpsc::UnboundedReceiver<CapturedTelegramRequest>,
    handle: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl MockTelegram {
    fn queue(&self, replies: impl IntoIterator<Item = MockTelegramReply>) {
        lock_unpoisoned(&self.replies).extend(replies);
    }
}

fn telegram_router(responder: BotResponder) -> Router {
    let photo = post(
        |State(api): State<BotResponder>, Path(bot): Path<String>, form: Multipart| async move {
            let request = capture_telegram_photo(bot, form)
                .await
                .map_err(|_| StatusCode::BAD_REQUEST)?;
            api.respond(request)
        },
    );
    let json = post(
        |State(api): State<BotResponder>,
         Path(bot_segment): Path<String>,
         uri: Uri,
         Json(body): Json<Value>| async move {
            let (_, method) = uri.path().rsplit_once('/').ok_or(StatusCode::BAD_REQUEST)?;
            let message_effect_id = body
                .get("message_effect_id")
                .map(|value| {
                    value
                        .as_str()
                        .map(str::to_owned)
                        .ok_or(StatusCode::BAD_REQUEST)
                })
                .transpose()?;
            api.respond(CapturedTelegramRequest {
                bot_segment,
                method: method.into(),
                fields: HashMap::new(),
                photo_bytes: None,
                reply_markup: body.get("reply_markup").cloned(),
                message_effect_id,
                json_body: Some(body),
                received_at: Instant::now(),
            })
        },
    );
    Router::new()
        .route("/{bot}/sendPhoto", photo)
        .route("/{bot}/sendMessage", json.clone())
        .route("/{bot}/editMessageCaption", json.clone())
        .route("/{bot}/editMessageText", json)
        .with_state(responder)
}

async fn spawn_mock_telegram() -> anyhow::Result<MockTelegram> {
    let (tx, rx) = mpsc::unbounded_channel();
    let replies = Arc::new(Mutex::new(VecDeque::new()));
    let send_photo_count = Arc::new(AtomicUsize::new(0));
    let router = telegram_router(BotResponder {
        tx,
        replies: Arc::clone(&replies),
        send_photo_count: Arc::clone(&send_photo_count),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let handle = tokio::spawn(async move { axum::serve(listener, router).await });
    Ok(MockTelegram {
        addr,
        replies,
        send_photo_count,
        rx,
        handle,
    })
}

async fn recv_telegram(
    rx: &mut mpsc::UnboundedReceiver<CapturedTelegramRequest>,
    timeout_secs: u64,
) -> anyhow::Result<CapturedTelegramRequest> {
    let request = tokio::time::timeout(Duration::from_secs(timeout_secs), rx.recv())
        .await
        .context("timed out waiting for Telegram request")?
        .context("mock Telegram server closed")?;
    ensure!(
        request.bot_segment == format!("bot{TEST_BOT_TOKEN}"),
        "unexpected Telegram bot path"
    );
    Ok(request)
}

impl CapturedTelegramRequest {
    fn field(&self, name: &str) -> anyhow::Result<&str> {
        self.fields
            .get(name)
            .map(String::as_str)
            .with_context(|| format!("missing Telegram field {name}"))
    }

    fn check_button(&self, text: &str, url: &str) -> anyhow::Result<()> {
        let markup = self.reply_markup.as_ref().context("missing reply_markup")?;
        ensure!(
            markup["inline_keyboard"] == json!([[{"text": text, "url": url}]]),
            "unexpected keyboard {markup}"
        );
        Ok(())
    }

    fn photo_caption(&self) -> anyhow::Result<&str> {
        ensure!(self.method == "sendPhoto", "received {}", self.method);
        let photo = self.photo_bytes.as_deref().context("missing photo part")?;
        ensure!(photo.starts_with(&[0xFF, 0xD8]), "expected JPEG photo");
        ensure!(self.field("chat_id")? == "123456789");
        ensure!(self.field("parse_mode")? == "HTML");
        self.field("caption")
    }

    fn message(&self, expected_text: &str) -> anyhow::Result<&Value> {
        ensure!(self.method == "sendMessage", "received {}", self.method);
        let body = self
            .json_body
            .as_ref()
            .context("missing sendMessage JSON")?;
        ensure!(body["parse_mode"] == "HTML");
        ensure!(body["link_preview_options"]["is_disabled"] == true);
        let text = body["text"].as_str().context("missing message text")?;
        ensure!(
            text.contains(expected_text),
            "expected {expected_text} in {text}"
        );
        Ok(body)
    }
}

// Check the original response before parsing, including error descriptions and unknown fields.
async fn redacted_telegram_json(request: reqwest::RequestBuilder) -> anyhow::Result<Value> {
    let response = request.send().await?;
    ensure!(
        response.status() == StatusCode::OK,
        "HTTP {}",
        response.status()
    );
    let raw = response.text().await?;
    ensure!(!raw.contains(TEST_BOT_TOKEN), "Telegram bot token leaked");
    ensure!(
        !raw.contains("AAH_test_token_value"),
        "Telegram secret leaked"
    );
    ensure!(!raw.contains("\"BotToken\""), "unexpected BotToken field");
    Ok(serde_json::from_str(&raw)?)
}

fn check_telegram_token(info: &Value, has_token: bool) -> anyhow::Result<()> {
    ensure!(info["NotifierKey"] == "telegram");
    ensure!(info["HasBotToken"] == has_token);
    ensure!(info.get("BotToken").is_none());
    ensure!(info["Options"].is_object());
    ensure!(info["Options"].get("BotToken").is_none());
    Ok(())
}

async fn wait_for_telegram_deliveries(
    app: &TestApp,
    token: &str,
    endpoint_id: &str,
    predicate: impl Fn(&[Value]) -> bool,
) -> anyhow::Result<Vec<Value>> {
    let mut seq_rx = app.webhooks.subscribe_deliveries();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let _ = *seq_rx.borrow_and_update();
        let request = app.get_auth("/Linlang/Webhooks/Deliveries", token);
        let Value::Array(mut records) = redacted_telegram_json(request).await? else {
            bail!("expected a delivery array");
        };
        records.retain(|record| record["EndpointId"] == endpoint_id);
        if predicate(&records) {
            return Ok(records);
        }
        tokio::time::timeout_at(deadline, seq_rx.changed())
            .await
            .map_err(|_| {
                anyhow::anyhow!("missing Telegram delivery for {endpoint_id}, received {records:?}")
            })?
            .context("webhook delivery sequence sender closed")?;
    }
}

struct TelegramTest<'a> {
    app: &'a TestApp,
    token: String,
    mock: MockTelegram,
    endpoints: Vec<String>,
    library_id: Option<i64>,
}

impl<'a> TelegramTest<'a> {
    async fn start(app: &'a TestApp) -> anyhow::Result<Self> {
        let (_, token) = create_admin_and_login(app, &app.state.db).await;
        Ok(Self {
            app,
            token,
            mock: spawn_mock_telegram().await?,
            endpoints: Vec::new(),
            library_id: None,
        })
    }

    async fn create_endpoint(&mut self, config: Value) -> anyhow::Result<String> {
        let request = self.app.post_auth(CONFIGURED_SERVICES, &self.token);
        let saved = redacted_telegram_json(request.json(&config)).await?;
        let id = saved["Id"]
            .as_str()
            .context("missing endpoint Id")?
            .to_owned();
        self.endpoints.push(id.clone());
        if config["NotifierKey"] == "telegram" {
            check_telegram_token(&saved, true)?;
        }
        Ok(id)
    }

    async fn create_library(&mut self, kind: &str) -> anyhow::Result<i64> {
        let id = emby_db::repo::libraries::insert(
            &self.app.state.db,
            &format!("telegram-{kind}-{}", Uuid::new_v4().simple()),
            kind,
            &json!([format!("/media/{kind}")]),
            &json!({}),
        )
        .await?;
        self.library_id = Some(id);
        Ok(id)
    }

    async fn subscribe(&mut self, library_id: i64, events: &[&str]) -> anyhow::Result<String> {
        self.create_endpoint(json!({
            "NotifierKey": "telegram",
            "FriendlyName": "Telegram Library",
            "Enabled": true,
            "BotToken": TEST_BOT_TOKEN,
            "GroupItems": true,
            "LibraryIds": [library_id.to_string()],
            "EventIds": events,
            "Options": {
                "ApiBaseUrl": format!("http://{}", self.mock.addr),
                "ChatId": "123456789",
                "ImageMode": "backdrop_first",
                "DebounceSeconds": "5",
                "MaxBatchSeconds": "15",
                "EditWindowMinutes": "15",
                "BulkDigestThreshold": "5"
            }
        }))
        .await
    }

    async fn upload_artwork(&self, item_id: i64, kind: &str) -> anyhow::Result<()> {
        let path = format!("/Items/{item_id}/Images/{kind}");
        let response = self
            .app
            .post_auth(&path, &self.token)
            .body(MOVIE_POSTER_PNG_B64)
            .send()
            .await?;
        ensure!(
            response.status() == StatusCode::NO_CONTENT,
            "upload {path} failed"
        );
        Ok(())
    }

    fn emit_library_new(&self, library_id: i64, item_ids: Vec<i64>) {
        self.app
            .state
            .library_events()
            .emit_webhook(WebhookEvent::LibraryNew {
                library_id,
                item_ids,
            });
    }

    async fn notify_admin(&self, query: &str) -> anyhow::Result<()> {
        let path = format!("/Notifications/Admin?{query}");
        let response = self.app.post_auth(&path, &self.token).send().await?;
        ensure!(response.status() == StatusCode::OK, "POST {path} failed");
        Ok(())
    }

    async fn wait_for_library_deliveries(&self, id: &str, count: usize) -> anyhow::Result<()> {
        let records = wait_for_telegram_deliveries(self.app, &self.token, id, |records| {
            records.len() >= count
        })
        .await?;
        ensure!(records.len() == count, "unexpected deliveries {records:?}");
        for record in records {
            ensure!(record["Event"] == "library.new");
            ensure!(record["NotifierKey"] == "telegram");
            ensure!(record["Success"] == true, "failed delivery {record}");
            ensure!(record["StatusCode"] == 200);
        }
        Ok(())
    }

    async fn cleanup(self) -> anyhow::Result<()> {
        self.mock.handle.abort();
        for id in self.endpoints {
            let path = format!("{CONFIGURED_SERVICES}?Id={id}");
            let response = self.app.delete_auth(&path, &self.token).send().await?;
            ensure!(
                response.status() == StatusCode::NO_CONTENT,
                "DELETE {path} failed"
            );
        }
        if let Some(id) = self.library_id {
            emby_db::repo::libraries::delete(&self.app.state.db, id).await?;
        }
        Ok(())
    }
}

async fn check_telegram_catalog(app: &TestApp, token: &str) -> anyhow::Result<()> {
    let services = redacted_telegram_json(app.get_auth("/Notifications/Services", token)).await?;
    let services = services.as_array().context("expected service array")?;
    ensure!(services.iter().any(|service| service["Id"] == "webhooks"));
    let telegram = services
        .iter()
        .find(|service| service["Id"] == "telegram")
        .context("Telegram service is missing")?;
    ensure!(telegram["PluginId"] == "f4b9e6a2-7c31-4d8e-9a52-1b6e4c8d3f01");

    let path = "/Notifications/Services/Defaults?NotifierKey=telegram";
    let defaults = redacted_telegram_json(app.get_auth(path, token)).await?;
    check_telegram_token(&defaults, false)?;
    for (key, expected) in [
        ("ApiBaseUrl", "https://api.telegram.org"),
        ("ImageMode", "backdrop_first"),
        ("DisableNotification", "false"),
        ("DebounceSeconds", "30"),
        ("MaxBatchSeconds", "180"),
        ("EditWindowMinutes", "15"),
        ("BulkDigestThreshold", "5"),
    ] {
        ensure!(
            defaults["Options"][key] == expected,
            "wrong default for {key}"
        );
    }
    Ok(())
}

async fn check_rejected_telegram_edits(
    app: &TestApp,
    token: &str,
    edit: &Value,
    addr: SocketAddr,
) -> anyhow::Result<()> {
    let mut redirected = edit.clone();
    redirected["Options"]["ApiBaseUrl"] = json!(format!("http://{addr}/proxy"));
    let mut nested = edit.clone();
    nested["Options"]["BotToken"] = json!(TEST_BOT_TOKEN);
    let mut headers = edit.clone();
    headers["CustomHeaders"] = json!({"X-Custom": "secret"});
    for (reason, invalid) in [
        ("changed API base", redirected),
        ("nested BotToken", nested),
        ("custom headers", headers),
    ] {
        let response = app
            .post_auth(CONFIGURED_SERVICES, token)
            .json(&invalid)
            .send()
            .await?;
        ensure!(
            response.status() == StatusCode::BAD_REQUEST,
            "accepted {reason}"
        );
    }
    Ok(())
}

async fn edit_and_disable_telegram(test: &TelegramTest<'_>, id: &str) -> anyhow::Result<Value> {
    let request = test.app.get_auth(CONFIGURED_SERVICES, &test.token);
    let configured = redacted_telegram_json(request).await?;
    let entry = configured
        .as_array()
        .context("expected configured services array")?
        .iter()
        .find(|entry| entry["Id"] == id)
        .context("Telegram endpoint missing from configured services")?;
    check_telegram_token(entry, true)?;
    ensure!(entry["FriendlyName"] == "Telegram Primary");
    ensure!(entry["Options"]["ChatId"] == "-1001234567890");
    ensure!(entry["Options"]["ApiBaseUrl"] == format!("http://{}", test.mock.addr));

    // Reuse the redacted configuration so the saved token is the only available credential.
    let mut edit = entry.clone();
    edit["FriendlyName"] = json!("Telegram Renamed");
    edit["Options"]["ChatId"] = json!("-1009876543210");
    let save = |body: &Value| {
        test.app
            .post_auth(CONFIGURED_SERVICES, &test.token)
            .json(body)
    };
    let edited = redacted_telegram_json(save(&edit)).await?;
    check_telegram_token(&edited, true)?;
    ensure!(edited["Id"] == id);
    ensure!(edited["FriendlyName"] == "Telegram Renamed");
    ensure!(edited["Options"]["ChatId"] == "-1009876543210");
    check_rejected_telegram_edits(test.app, &test.token, &edit, test.mock.addr).await?;

    edit["Enabled"] = json!(false);
    let disabled = redacted_telegram_json(save(&edit)).await?;
    check_telegram_token(&disabled, true)?;
    ensure!(disabled["Id"] == id);
    ensure!(disabled["Enabled"] == false);
    Ok(edit)
}

async fn check_disabled_telegram(test: &mut TelegramTest<'_>, id: &str) -> anyhow::Result<()> {
    let disabled = edit_and_disable_telegram(test, id).await?;
    let request = test.app.post_auth("/Linlang/Webhooks/Test", &test.token);
    let result = redacted_telegram_json(request.json(&disabled)).await?;
    ensure!(result["Ok"] == true);
    ensure!(result["StatusCode"] == 200);

    let sent = recv_telegram(&mut test.mock.rx, 30).await?;
    let body = sent.message("<b>Linlang 通知已就绪</b>")?;
    ensure!(body["chat_id"] == "-1009876543210");
    ensure!(sent.message_effect_id.is_none());
    ensure!(sent.reply_markup.is_none());
    let request = test
        .app
        .get_auth("/Linlang/Webhooks/Deliveries", &test.token);
    let records = redacted_telegram_json(request).await?;
    let record = records
        .as_array()
        .context("expected delivery array")?
        .iter()
        .find(|record| record["EndpointId"] == id)
        .context("missing Telegram test delivery")?;
    ensure!(record["NotifierKey"] == "telegram");
    ensure!(record["TargetHost"] == "127.0.0.1");
    ensure!(record["Event"] == "system.webhooktest");
    ensure!(record["Success"] == true);
    ensure!(record["StatusCode"] == 200);
    Ok(())
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_telegram_crud_secret_hygiene_and_disabled_test() -> anyhow::Result<()> {
    let _guard = WEBHOOK_TEST_LOCK.lock().await;
    let app = TestApp::spawn_with_webhooks().await;
    let mut test = TelegramTest::start(&app).await?;
    let result = async {
        check_telegram_catalog(&app, &test.token).await?;
        let config = telegram_group_config(test.mock.addr);
        let response = app
            .post_auth(CONFIGURED_SERVICES, &test.token)
            .json(&config)
            .send()
            .await?;
        ensure!(
            response.status() == StatusCode::BAD_REQUEST,
            "loopback Telegram ApiBaseUrl must be rejected under default PublicOnly policy"
        );
        app.allow_loopback_telegram_for_tests();
        let saved_id = test.create_endpoint(config).await?;
        check_disabled_telegram(&mut test, &saved_id).await
    }
    .await;
    test.cleanup().await?;
    result
}

fn telegram_group_config(addr: SocketAddr) -> Value {
    json!({
        "NotifierKey": "telegram",
        "FriendlyName": "Telegram Primary",
        "Enabled": true,
        "EventIds": ["library.new"],
        "BotToken": TEST_BOT_TOKEN,
        "Options": {
            "ApiBaseUrl": format!("http://{addr}"),
            "ChatId": "-1001234567890"
        }
    })
}

async fn check_telegram_group_test(test: &mut TelegramTest<'_>) -> anyhow::Result<()> {
    let request = test.app.post_auth("/Linlang/Webhooks/Test", &test.token);
    let config = telegram_group_config(test.mock.addr);
    let result = redacted_telegram_json(request.json(&config)).await?;
    ensure!(result["Ok"] == true);
    let sent = recv_telegram(&mut test.mock.rx, 30).await?;
    let body = sent.message("<b>Linlang 通知已就绪</b>")?;
    ensure!(body["chat_id"] == "-1001234567890");
    ensure!(sent.message_effect_id.is_none());
    Ok(())
}

async fn check_telegram_photo_retry(
    test: &mut TelegramTest<'_>,
    lib_id: i64,
    movie_id: i64,
    tg_id: &str,
) -> anyhow::Result<()> {
    test.mock.queue([
        (
            StatusCode::TOO_MANY_REQUESTS,
            json!({
                "ok": false,
                "error_code": 429,
                "description": "Too Many Requests",
                "parameters": {"retry_after": 2}
            }),
        ),
        telegram_success(101),
    ]);
    test.emit_library_new(lib_id, vec![movie_id]);
    let first = recv_telegram(&mut test.mock.rx, 30).await?;
    let second = recv_telegram(&mut test.mock.rx, 30).await?;
    let caption = second.photo_caption()?;
    ensure!(first.photo_caption()? == caption);
    let elapsed = second.received_at.duration_since(first.received_at);
    ensure!(
        elapsed >= Duration::from_millis(1800),
        "retried after {elapsed:?}"
    );
    for expected in [
        "Scarecrow &lt;A&amp;B&gt;",
        "<blockquote>",
        "<blockquote expandable>",
        "Two drifters &lt;cross&gt; &amp; travel.",
        "<code>FD</code>",
    ] {
        ensure!(
            caption.contains(expected),
            "missing {expected} in {caption}"
        );
    }
    let url = "https://www.themoviedb.org/movie/31587";
    ensure!(!caption.contains(url));
    second.check_button("🎬 TMDB", url)?;
    ensure!(second.message_effect_id.as_deref() == Some(PARTY_EFFECT_ID));
    ensure!(first.reply_markup == second.reply_markup);
    ensure!(first.message_effect_id == second.message_effect_id);
    test.wait_for_library_deliveries(tg_id, 1).await
}

async fn check_telegram_photo_fallback(
    test: &mut TelegramTest<'_>,
    lib_id: i64,
    tg_id: &str,
) -> anyhow::Result<()> {
    let movie = MediaItemInsert {
        library_id: lib_id,
        item_type: "Movie".into(),
        name: "Fallback Photo Film".into(),
        overview: Some("Needs text fallback".into()),
        provider_ids: json!({"Imdb": "tt12345"}),
        path: Some("/media/movies/Fallback.Film.2024.1080p.WEB-DL-GRP.mkv".into()),
        ..Default::default()
    };
    let movie_id = items::insert(&test.app.state.db, &movie).await?;
    test.upload_artwork(movie_id, "Primary").await?;
    test.mock.queue([
        (
            StatusCode::BAD_REQUEST,
            json!({
                "ok": false,
                "error_code": 400,
                "description": "Bad Request: IMAGE_PROCESS_FAILED"
            }),
        ),
        (
            StatusCode::TOO_MANY_REQUESTS,
            json!({"ok": false, "error_code": 429, "parameters": {"retry_after": 1}}),
        ),
        telegram_success(102),
    ]);
    test.emit_library_new(lib_id, vec![movie_id]);
    let photo = recv_telegram(&mut test.mock.rx, 30).await?;
    let fallback = recv_telegram(&mut test.mock.rx, 30).await?;
    ensure!(photo.photo_caption()?.contains("Fallback Photo Film"));
    let text = fallback.message("Fallback Photo Film")?;
    fallback.check_button("⭐️ IMDb", "https://www.imdb.com/title/tt12345/")?;
    ensure!(fallback.message_effect_id.as_deref() == Some(PARTY_EFFECT_ID));
    ensure!(photo.reply_markup == fallback.reply_markup);
    let retry = recv_telegram(&mut test.mock.rx, 30).await?;
    ensure!(retry.message("Fallback Photo Film")? == text);
    test.wait_for_library_deliveries(tg_id, 2).await?;
    ensure!(test.mock.rx.is_empty(), "extra Telegram fallback request");
    Ok(())
}

fn is_telegram_auth_failure(record: &Value) -> bool {
    record["Event"] == "notifications.admin"
        && record["Success"] == false
        && record["StatusCode"] == 401
}

async fn check_telegram_unauthorized(
    test: &mut TelegramTest<'_>,
    tg_id: &str,
) -> anyhow::Result<()> {
    let addr = test.mock.addr;
    let description = format!("Unauthorized at http://{addr}/bot{TEST_BOT_TOKEN}/sendMessage");
    test.mock.queue([
        (
            StatusCode::UNAUTHORIZED,
            json!({"ok": false, "error_code": 401, "description": description}),
        ),
        telegram_success(103),
    ]);
    test.notify_admin("Name=AuthFail401&Description=PermanentError")
        .await?;
    let failed = recv_telegram(&mut test.mock.rx, 30).await?;
    failed.message("AuthFail401")?;
    ensure!(failed.reply_markup.is_none());
    ensure!(failed.message_effect_id.is_none());
    wait_for_telegram_deliveries(test.app, &test.token, tg_id, |records| {
        records.iter().any(is_telegram_auth_failure)
    })
    .await?;

    // A retry would precede this sentinel in the same endpoint's FIFO.
    test.notify_admin("Name=SentinelAfter401&Description=ConfirmNoRetry")
        .await?;
    let next = recv_telegram(&mut test.mock.rx, 30).await?;
    next.message("SentinelAfter401")?;
    let records = wait_for_telegram_deliveries(test.app, &test.token, tg_id, |records| {
        records
            .iter()
            .any(|record| record["Event"] == "notifications.admin" && record["Success"] == true)
    })
    .await?;
    let mut failures = records
        .iter()
        .filter(|record| is_telegram_auth_failure(record));
    let failure = failures
        .next()
        .context("missing 401 delivery after sentinel")?;
    ensure!(failure["NotifierKey"] == "telegram");
    ensure!(failures.next().is_none(), "duplicate 401 delivery");
    ensure!(test.mock.rx.is_empty(), "unexpected request after sentinel");
    Ok(())
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_telegram_movie_send_photo_and_fallback_on_400_and_429() -> anyhow::Result<()> {
    let _guard = WEBHOOK_TEST_LOCK.lock().await;
    let app = TestApp::spawn_with_webhooks().await;
    app.allow_loopback_telegram_for_tests();
    let mut test = TelegramTest::start(&app).await?;
    let result = async {
        check_telegram_group_test(&mut test).await?;
        let lib_id = test.create_library("movies").await?;
        let movie = MediaItemInsert {
            library_id: lib_id,
            item_type: "Movie".into(),
            name: "Scarecrow <A&B>".into(),
            overview: Some("Two drifters <cross> & travel.".into()),
            provider_ids: json!({"Tmdb": "31587"}),
            path: Some("/media/movies/Scarecrow (1973) - 2160p.UHD.BluRay.REMUX.DTS-FD.mkv".into()),
            ..Default::default()
        };
        let movie_id = items::insert(&app.state.db, &movie).await?;
        test.upload_artwork(movie_id, "Primary").await?;
        let tg_id = test
            .subscribe(lib_id, &["library.new", "notifications.admin"])
            .await?;
        check_telegram_photo_retry(&mut test, lib_id, movie_id, &tg_id).await?;
        check_telegram_photo_fallback(&mut test, lib_id, &tg_id).await?;
        check_telegram_unauthorized(&mut test, &tg_id).await
    }
    .await;
    test.cleanup().await?;
    result
}

struct TelegramSeries {
    library_id: i64,
    series_id: i64,
    season_id: i64,
}

impl TelegramSeries {
    async fn insert(pool: &emby_db::PgPool, library_id: i64) -> anyhow::Result<Self> {
        let series = MediaItemInsert {
            library_id,
            item_type: "Series".into(),
            name: "Dark".into(),
            is_folder: true,
            is_synthetic: true,
            provider_ids: json!({"Tmdb": "70523"}),
            overview: Some("A missing child sets four families on a frantic hunt.".into()),
            ..Default::default()
        };
        let series_id = items::insert(pool, &series).await?;
        let season = MediaItemInsert {
            library_id,
            item_type: "Season".into(),
            name: "Season 1".into(),
            index_number: Some(1),
            parent_id: Some(series_id),
            series_id: Some(series_id),
            is_folder: true,
            is_synthetic: true,
            ..Default::default()
        };
        Ok(Self {
            library_id,
            series_id,
            season_id: items::insert(pool, &season).await?,
        })
    }

    async fn insert_episodes(
        &self,
        pool: &emby_db::PgPool,
        first: i32,
    ) -> anyhow::Result<[i64; 3]> {
        let mut ids = [0; 3];
        for (id, number) in ids.iter_mut().zip(first..) {
            let episode = MediaItemInsert {
                library_id: self.library_id,
                item_type: "Episode".into(),
                name: format!("S01E{number:02}"),
                parent_id: Some(self.season_id),
                series_id: Some(self.series_id),
                season_id: Some(self.season_id),
                parent_index_number: Some(1),
                index_number: Some(number),
                path: Some(format!("/media/tvshows/Dark/S01E{number:02}.mkv")),
                ..Default::default()
            };
            *id = items::insert(pool, &episode).await?;
        }
        Ok(ids)
    }
}

async fn check_telegram_series_edit(
    test: &mut TelegramTest<'_>,
    series: &TelegramSeries,
    tg_id: &str,
    barrier_receiver: &ReceiverState,
) -> anyhow::Result<()> {
    let pool = &test.app.state.db;
    let [ep4, ep5, ep6] = series.insert_episodes(pool, 4).await?;
    test.emit_library_new(series.library_id, vec![ep4, ep5, ep6]);

    // The dispatcher finishes enqueuing all three episodes in Stage A before it
    // dequeues this admin event. The edit must recheck which episodes still exist.
    test.notify_admin("Name=StageABarrier").await?;
    let barrier = wait_for_events(barrier_receiver, 1).await;
    ensure!(barrier[0].payload["Title"] == "StageABarrier");
    let deleted = items::delete(pool, ep6).await?;
    ensure!(deleted.version_ids.contains(&ep6), "S01E06 was not deleted");

    test.mock.queue([telegram_success(777)]);
    let edit = recv_telegram(&mut test.mock.rx, 30).await?;
    ensure!(
        edit.method == "editMessageCaption",
        "received {}",
        edit.method
    );
    edit.check_button("📺 TMDB", "https://www.themoviedb.org/tv/70523")?;
    ensure!(edit.message_effect_id.is_none());
    let body = edit.json_body.context("missing editMessageCaption JSON")?;
    ensure!(body["message_id"] == 777);
    ensure!(body["chat_id"] == "123456789");
    ensure!(body["parse_mode"] == "HTML");
    let caption = body["caption"].as_str().context("missing edited caption")?;
    ensure!(
        caption.contains("S01E01–E05"),
        "unexpected caption {caption}"
    );
    ensure!(caption.contains("共 5 集"));
    ensure!(!caption.contains("E06"));
    test.wait_for_library_deliveries(tg_id, 2).await?;
    ensure!(test.mock.send_photo_count.load(Ordering::SeqCst) == 1);
    ensure!(test.mock.rx.is_empty(), "unexpected request after edit");
    Ok(())
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_telegram_series_batch_coalescing_and_in_place_edit_caption() -> anyhow::Result<()> {
    let _guard = WEBHOOK_TEST_LOCK.lock().await;
    let app = TestApp::spawn_with_webhooks().await;
    app.allow_loopback_telegram_for_tests();
    let mut test = TelegramTest::start(&app).await?;
    let (url, barrier_receiver, barrier_handle) = spawn_mock_receiver().await;
    let result = async {
        let lib_id = test.create_library("tvshows").await?;
        let series = TelegramSeries::insert(&app.state.db, lib_id).await?;
        let [ep1, ep2, ep3] = series.insert_episodes(&app.state.db, 1).await?;
        test.upload_artwork(series.series_id, "Backdrop").await?;
        let tg_id = test.subscribe(lib_id, &["library.new"]).await?;
        test.create_endpoint(json!({
            "NotifierKey": "webhooks",
            "FriendlyName": "Stage A barrier",
            "Enabled": true,
            "EventIds": ["notifications.admin"],
            "Options": {"Url": url, "EnableMultipartFormData": "false"}
        }))
        .await?;

        test.mock.queue([telegram_success(777)]);
        test.emit_library_new(lib_id, vec![ep1, ep2, ep3]);
        let photo = recv_telegram(&mut test.mock.rx, 30).await?;
        let caption = photo.photo_caption()?;
        photo.check_button("📺 TMDB", "https://www.themoviedb.org/tv/70523")?;
        ensure!(photo.message_effect_id.as_deref() == Some(PARTY_EFFECT_ID));
        ensure!(
            caption.contains("S01E01–E03"),
            "unexpected caption {caption}"
        );
        ensure!(caption.contains("共 3 集"));

        // The delivery record appears only after the dispatcher caches message 777.
        test.wait_for_library_deliveries(&tg_id, 1).await?;
        check_telegram_series_edit(&mut test, &series, &tg_id, &barrier_receiver).await
    }
    .await;
    barrier_handle.abort();
    test.cleanup().await?;
    result
}
