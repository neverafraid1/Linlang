//! CloudDrive2 Emby-compatible endpoints, admin config persistence, playback
//! prefetch integration, and prefix-lookup PostgreSQL tests.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use emby_clouddrive::{
    CLOUDDRIVE_SETTING_KEY,
    grpc_web::{TRAILER_FRAME_FLAG, encode_data_frame},
    proto::{ProtoReader, ProtoWriter, WireType},
};
use emby_db::repo::items::{self, MediaItemInsert};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::common::{TestApp, emby_auth_header, test_pool};

#[derive(Default)]
struct IntegrationMockCd2State {
    prefetched_paths: Mutex<Vec<String>>,
    cancelled_paths: Mutex<Vec<String>>,
    closed_paths: Mutex<Vec<String>>,
    force_refreshed: Mutex<Vec<String>>,
    changed: tokio::sync::Notify,
}

impl IntegrationMockCd2State {
    async fn wait_until(&self, predicate: impl Fn(&Self) -> bool) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let notified = self.changed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if predicate(self) {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("timed out waiting for mock CloudDrive2 RPC");
    }
}

fn trailer_ok() -> Vec<u8> {
    let block = b"grpc-status:0\r\n";
    let mut out = Vec::with_capacity(5 + block.len());
    out.push(TRAILER_FRAME_FLAG);
    out.extend_from_slice(&(block.len() as u32).to_be_bytes());
    out.extend_from_slice(block);
    out
}

fn grpc_ok(payload: Vec<u8>) -> Response {
    let mut body = encode_data_frame(&payload);
    body.extend_from_slice(&trailer_ok());
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/grpc-web+proto")],
        body,
    )
        .into_response()
}

fn grpc_unauth() -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/grpc-web+proto"),
            (header::HeaderName::from_static("grpc-status"), "16"),
            (
                header::HeaderName::from_static("grpc-message"),
                "Unauthenticated",
            ),
        ],
        Vec::<u8>::new(),
    )
        .into_response()
}

fn verify_bearer(headers: &HeaderMap) -> bool {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        == Some("Bearer secret-cd2-token")
}

fn unwrap_frame(body: &Bytes) -> &[u8] {
    if body.len() >= 5 {
        let len = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
        &body[5..(5 + len).min(body.len())]
    } else {
        &[]
    }
}

fn read_string_field(slice: &[u8], target_field: u32) -> String {
    let mut r = ProtoReader::new(slice);
    while let Ok(Some((field, wire))) = r.read_tag() {
        if field == target_field && wire == WireType::LengthDelimited {
            return r.read_string().unwrap_or_default();
        }
        let _ = r.skip_field(wire);
    }
    String::new()
}

fn encode_file(
    name: &str,
    full_path: &str,
    size: u64,
    is_dir: bool,
    cloud_api: Option<(&str, &str, &str)>,
) -> Vec<u8> {
    let mut w = ProtoWriter::new();
    w.write_string(2, name);
    w.write_string(3, full_path);
    w.write_varint(4, size);
    if let Some((api, user, nick)) = cloud_api {
        let mut aw = ProtoWriter::new();
        aw.write_string(1, api);
        aw.write_string(2, user);
        aw.write_string(3, nick);
        w.write_bytes(9, &aw.into_bytes());
    }
    w.write_bool(30, is_dir);
    w.into_bytes()
}

async fn spawn_mock_cd2() -> (
    String,
    Arc<IntegrationMockCd2State>,
    tokio::task::JoinHandle<()>,
) {
    let state = Arc::new(IntegrationMockCd2State::default());
    let router = Router::new()
        .route(
            "/clouddrive.CloudDriveFileSrv/GetSystemInfo",
            post(|| async {
                let mut w = ProtoWriter::new();
                w.write_bool(1, true);
                w.write_string(2, "mock-cd2-account");
                w.write_bool(3, true);
                grpc_ok(w.into_bytes())
            }),
        )
        .route(
            "/clouddrive.CloudDriveFileSrv/GetMountPoints",
            post(|headers: HeaderMap| async move {
                if !verify_bearer(&headers) {
                    return grpc_unauth();
                }
                let mut mp = ProtoWriter::new();
                mp.write_string(1, "/CloudNAS");
                mp.write_string(2, "/");
                mp.write_bool(3, true);
                mp.write_bool(9, true);
                let mut res = ProtoWriter::new();
                res.write_bytes(1, &mp.into_bytes());
                grpc_ok(res.into_bytes())
            }),
        )
        .route(
            "/clouddrive.CloudDriveFileSrv/FindFileByPath",
            post(|headers: HeaderMap, body: Bytes| async move {
                if !verify_bearer(&headers) {
                    return grpc_unauth();
                }
                let path = read_string_field(unwrap_frame(&body), 2);
                let size = 100 * 1024 * 1024;
                grpc_ok(encode_file("S01E01.mkv", &path, size, false, None))
            }),
        )
        .route(
            "/clouddrive.CloudDriveFileSrv/GetSubFiles",
            post(
                |State(st): State<Arc<IntegrationMockCd2State>>,
                 headers: HeaderMap,
                 body: Bytes| async move {
                    if !verify_bearer(&headers) {
                        return grpc_unauth();
                    }
                    let slice = unwrap_frame(&body);
                    let mut r = ProtoReader::new(slice);
                    let mut path = String::new();
                    let mut force_refresh = false;
                    while let Ok(Some((field, wire))) = r.read_tag() {
                        match (field, wire) {
                            (1, WireType::LengthDelimited) => {
                                path = r.read_string().unwrap_or_default();
                            }
                            (2, WireType::Varint) => {
                                force_refresh = r.read_bool().unwrap_or(false);
                            }
                            _ => {
                                let _ = r.skip_field(wire);
                            }
                        }
                    }
                    if force_refresh {
                        st.force_refreshed.lock().unwrap().push(path.clone());
                        st.changed.notify_waiters();
                    }
                    let mut reply = ProtoWriter::new();
                    if path == "/" {
                        reply.write_bytes(
                            1,
                            &encode_file(
                                "115(10001)",
                                "/115(10001)",
                                0,
                                true,
                                Some(("115open", "10001", "My115")),
                            ),
                        );
                    } else {
                        reply.write_bytes(
                            1,
                            &encode_file(
                                "S01E01.mkv",
                                &format!("{path}/S01E01.mkv"),
                                100_000_000,
                                false,
                                None,
                            ),
                        );
                        reply.write_bytes(
                            1,
                            &encode_file(
                                "S01E01.nfo",
                                &format!("{path}/S01E01.nfo"),
                                1024,
                                false,
                                None,
                            ),
                        );
                        reply.write_bytes(
                            1,
                            &encode_file(
                                "S01E02.mkv",
                                &format!("{path}/S01E02.mkv"),
                                100_000_000,
                                false,
                                None,
                            ),
                        );
                    }
                    grpc_ok(reply.into_bytes())
                },
            ),
        )
        .route(
            "/clouddrive.CloudDriveFileSrv/PrefetchFileRanges",
            post(
                |State(st): State<Arc<IntegrationMockCd2State>>,
                 headers: HeaderMap,
                 body: Bytes| async move {
                    if !verify_bearer(&headers) {
                        return grpc_unauth();
                    }
                    let path = read_string_field(unwrap_frame(&body), 1);
                    st.prefetched_paths.lock().unwrap().push(path);
                    st.changed.notify_waiters();
                    let mut reply = ProtoWriter::new();
                    reply.write_varint(1, 1);
                    reply.write_varint(2, 2);
                    grpc_ok(reply.into_bytes())
                },
            ),
        )
        .route(
            "/clouddrive.CloudDriveFileSrv/CancelFilePrefetch",
            post(
                |State(st): State<Arc<IntegrationMockCd2State>>,
                 headers: HeaderMap,
                 body: Bytes| async move {
                    if !verify_bearer(&headers) {
                        return grpc_unauth();
                    }
                    let path = read_string_field(unwrap_frame(&body), 1);
                    st.cancelled_paths.lock().unwrap().push(path);
                    st.changed.notify_waiters();
                    grpc_ok(Vec::new())
                },
            ),
        )
        .route(
            "/clouddrive.CloudDriveFileSrv/CloseFileReader",
            post(
                |State(st): State<Arc<IntegrationMockCd2State>>,
                 headers: HeaderMap,
                 body: Bytes| async move {
                    if !verify_bearer(&headers) {
                        return grpc_unauth();
                    }
                    let path = read_string_field(unwrap_frame(&body), 1);
                    st.closed_paths.lock().unwrap().push(path);
                    st.changed.notify_waiters();
                    grpc_ok(Vec::new())
                },
            ),
        )
        .with_state(Arc::clone(&state));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{addr}"), state, handle)
}

async fn create_test_user_key(pool: &sqlx::PgPool, is_admin: bool) -> (Uuid, String) {
    let user_id = Uuid::new_v4();
    let token = Uuid::new_v4().simple().to_string();
    let policy = json!({ "IsAdministrator": is_admin });
    sqlx::query(
        "INSERT INTO users (id, name, password_hash, policy) VALUES ($1, $2, 'unused', $3)",
    )
    .bind(user_id)
    .bind(format!("cd2_test_{user_id}"))
    .bind(policy)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO api_keys (key, name, user_id) VALUES ($1, 'cd2-test', $2)")
        .bind(&token)
        .bind(user_id)
        .execute(pool)
        .await
        .unwrap();
    (user_id, token)
}

async fn cleanup_user(pool: &sqlx::PgPool, user_id: Uuid, token: &str) {
    let _ = sqlx::query("DELETE FROM api_keys WHERE key = $1")
        .bind(token)
        .execute(pool)
        .await;
    let _ = sqlx::query("DELETE FROM sessions WHERE user_id = $1")
        .bind(user_id)
        .execute(pool)
        .await;
    let _ = sqlx::query("DELETE FROM users WHERE id = $1")
        .bind(user_id)
        .execute(pool)
        .await;
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_clouddrive_emby_routes_auth_and_admin_guard() {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;

    // Unauthenticated rejected
    let unauth = app.get("/CloudDrive/Info").send().await.unwrap();
    assert_eq!(unauth.status(), 401);

    let (regular_user, regular_token) = create_test_user_key(&pool, false).await;

    // Non-admin user can access Emby-compatible /CloudDrive/* endpoints
    let info: Value = app
        .get_auth("/emby/clouddrive/info", &regular_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(info["ServerKind"], "Emby");
    assert_eq!(info["Connected"], false);
    assert!(info["Error"].as_str().is_some());

    let status_resp = app
        .get_auth("/CloudDrive/Status", &regular_token)
        .send()
        .await
        .unwrap();
    assert_eq!(status_resp.status(), 200);

    // Non-admin user is forbidden from Linlang admin CloudDrive config/test routes
    let cfg_resp = app
        .get_auth("/Linlang/CloudDrive/Config", &regular_token)
        .send()
        .await
        .unwrap();
    assert_eq!(cfg_resp.status(), 403);

    let test_resp = app
        .post("/Linlang/CloudDrive/Test")
        .header("X-Emby-Authorization", emby_auth_header(&regular_token))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(test_resp.status(), 403);

    cleanup_user(&pool, regular_user, &regular_token).await;
}

async fn restore_clouddrive_setting(pool: &sqlx::PgPool, previous: Option<String>) {
    match previous {
        Some(value) => {
            let _ = emby_db::repo::settings::set(pool, CLOUDDRIVE_SETTING_KEY, &value).await;
        }
        None => {
            let _ = sqlx::query("DELETE FROM server_settings WHERE key = $1")
                .bind(CLOUDDRIVE_SETTING_KEY)
                .execute(pool)
                .await;
        }
    }
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_clouddrive_config_all_endpoints_and_playback_prefetch_end_to_end()
-> anyhow::Result<()> {
    let app = TestApp::spawn().await;
    let pool = test_pool().await;
    let previous_setting = emby_db::repo::settings::get(&pool, CLOUDDRIVE_SETTING_KEY)
        .await
        .unwrap();
    let (mock_url, mock_state, mock_handle) = spawn_mock_cd2().await;

    let (admin_id, admin_token) = create_test_user_key(&pool, true).await;
    let (user_b_id, user_b_token) = create_test_user_key(&pool, false).await;
    let suffix = Uuid::new_v4().simple().to_string();
    let library_id: i64 = sqlx::query_scalar(
        "INSERT INTO libraries (name, type, paths) VALUES ($1, 'tvshows', $2) RETURNING id",
    )
    .bind(format!("cd2_lib_{suffix}"))
    .bind(json!(["/media/115(10001)/TV"]))
    .fetch_one(&pool)
    .await
    .unwrap();
    let mv_lib_id: i64 = sqlx::query_scalar(
        "INSERT INTO libraries (name, type, paths) VALUES ($1, 'movies', $2) RETURNING id",
    )
    .bind(format!("cd2_mv_{suffix}"))
    .bind(json!(["/media/115(10001)/Movies"]))
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query("UPDATE users SET policy = $1 WHERE id = $2")
        .bind(json!({
            "IsAdministrator": false,
            "EnableAllFolders": false,
            "EnabledFolders": [library_id.to_string(), mv_lib_id.to_string()]
        }))
        .bind(user_b_id)
        .execute(&pool)
        .await
        .unwrap();

    // 1. Test connection with draft credentials before saving
    let test_res: Value = app
        .post("/Linlang/CloudDrive/Test")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "CloudDriveUrl": mock_url,
            "ApiToken": "secret-cd2-token",
            "PathPrefixOverrides": "/CloudNAS=>/media"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(test_res["Ok"], true, "test_res={test_res}");
    assert_eq!(test_res["Authenticated"], true);
    assert_eq!(test_res["MountCount"], 1);

    // 2. Save config and verify secret redaction + secret preservation on partial update
    let saved_text = app
        .post("/Linlang/CloudDrive/Config")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "CloudDriveUrl": mock_url,
            "ApiToken": "secret-cd2-token",
            "EnableLibraryRefresh": true,
            "EnablePlaybackPrefetch": true,
            "PrefetchHeadMegabytes": 16,
            "PathPrefixOverrides": "/CloudNAS=>/media"
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!saved_text.contains("secret-cd2-token"));
    let saved: Value = serde_json::from_str(&saved_text).unwrap();
    assert_eq!(saved["HasApiToken"], true);

    for path in ["/Linlang/CloudDrive/Test", "/Linlang/CloudDrive/Config"] {
        let bad = app
            .post_auth(path, &admin_token)
            .json(&json!({"PathPrefixOverrides": "/CloudNAS=>/wrong\nbad"}))
            .send()
            .await
            .unwrap();
        assert_eq!(bad.status(), 400);
    }
    let patched: Value = app
        .post("/Linlang/CloudDrive/Config")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({ "PrefetchHeadMegabytes": 32 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(patched["HasApiToken"], true);
    assert_eq!(patched["PathPrefixOverrides"], "/CloudNAS=>/media");
    assert_eq!(patched["PrefetchHeadMegabytes"], 32);

    // 3. Verify Emby-compatible /CloudDrive/* endpoints against live mock CD2
    let info: Value = app
        .get_auth("/CloudDrive/Info", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(info["Connected"], true);
    assert_eq!(info["Authenticated"], true);
    assert_eq!(info["AccountName"], "mock-cd2-account");
    assert_eq!(info["CloudDriveVersion"], "1 mount(s)");

    let mappings: Value = app
        .get_auth("/emby/CloudDrive/PathMappings", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mappings["Mappings"][0]["ServerPrefix"], "/media");

    let clouds: Value = app
        .get_auth("/CloudDrive/Clouds", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(clouds["Clouds"][0]["ServerPath"], "/media/115(10001)");
    assert_eq!(clouds["Clouds"][0]["UserName"], "10001");

    let ep_server_path = "/media/115(10001)/TV/Show/S01E01.mkv";
    let resolve: Value = app
        .get_auth(
            &format!("/CloudDrive/Resolve?Path={ep_server_path}&path={ep_server_path}"),
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resolve["Found"], true);
    assert_eq!(resolve["CloudPath"], "/115(10001)/TV/Show/S01E01.mkv");
    assert_eq!(resolve["Size"], 100 * 1024 * 1024);

    // Form-encoded `+` decodes to space while `%2B` preserves literal `+`
    let resolve_plus: Value = app
        .get_auth(
            "/CloudDrive/Resolve?Path=%2Fmedia%2F115(10001)%2FTV%2FThe+Matrix+10%2B.mkv",
            &admin_token,
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resolve_plus["Found"], true);
    assert_eq!(
        resolve_plus["CloudPath"],
        "/115(10001)/TV/The Matrix 10+.mkv"
    );

    let notify: Value = app
        .post("/CloudDrive/NotifyFolderChanged?path=/media/115(10001)/TV/Show")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(notify["Refreshed"], true);
    assert_eq!(notify["CloudPath"], "/115(10001)/TV/Show");

    // 4. End-to-end playback hooks -> Start, 90% Progress (next video skipping .nfo), Stopped
    let item_id = items::insert(
        &pool,
        &MediaItemInsert {
            name: "Episode 1".into(),
            item_type: "Episode".into(),
            library_id,
            path: Some(ep_server_path.into()),
            run_time_ticks: Some(1_000_000),
            provider_ids: json!({}),
            genres: json!([]),
            studios: json!([]),
            tags: json!([]),
            people: json!([]),
            media_streams: json!([]),
            media_sources: json!([]),
            chapters: json!([]),
            extra_data: json!({}),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let start_resp = app
        .post("/Sessions/Playing")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({ "ItemId": item_id.to_string(), "PositionTicks": 0 }))
        .send()
        .await
        .unwrap();
    assert_eq!(start_resp.status(), 204);

    // Wait deterministically for spawned prefetch start RPC
    mock_state
        .wait_until(|st| !st.prefetched_paths.lock().unwrap().is_empty())
        .await;
    assert_eq!(
        mock_state.prefetched_paths.lock().unwrap()[0],
        "/115(10001)/TV/Show/S01E01.mkv"
    );

    // 91% progress -> warms S01E02.mkv (skipping S01E01.nfo)
    let prog_resp = app
        .post("/Sessions/Playing/Progress")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({ "ItemId": item_id.to_string(), "PositionTicks": 910_000 }))
        .send()
        .await
        .unwrap();
    assert_eq!(prog_resp.status(), 204);

    mock_state
        .wait_until(|st| st.prefetched_paths.lock().unwrap().len() >= 2)
        .await;
    assert_eq!(
        mock_state.prefetched_paths.lock().unwrap()[1],
        "/115(10001)/TV/Show/S01E02.mkv"
    );

    // Stop -> cancels prefetch & closes reader
    let stop_resp = app
        .post("/Sessions/Playing/Stopped")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({ "ItemId": item_id.to_string(), "PositionTicks": 950_000 }))
        .send()
        .await
        .unwrap();
    assert_eq!(stop_resp.status(), 204);

    mock_state
        .wait_until(|st| !st.closed_paths.lock().unwrap().is_empty())
        .await;
    assert_eq!(
        mock_state.cancelled_paths.lock().unwrap().as_slice(),
        &["/115(10001)/TV/Show/S01E01.mkv".to_string()]
    );
    assert_eq!(
        mock_state.closed_paths.lock().unwrap().as_slice(),
        &["/115(10001)/TV/Show/S01E01.mkv".to_string()]
    );

    // 5. PlaybackDirect is session-scoped: user B direct MUST NOT close admin's active playback
    let _ = app
        .post("/Sessions/Playing")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ItemId": item_id.to_string(),
            "PlaySessionId": "admin-play-2",
            "PositionTicks": 0
        }))
        .send()
        .await
        .unwrap();
    mock_state
        .wait_until(|st| st.prefetched_paths.lock().unwrap().len() >= 3)
        .await;
    let closed_before_direct = mock_state.closed_paths.lock().unwrap().len();

    let invalid = app
        .post_auth("/CloudDrive/PlaybackDirect", &admin_token)
        .json(&json!({"Path": ep_server_path, "Direct":"invalid"}))
        .send()
        .await
        .unwrap();
    assert_eq!(invalid.status(), 400);

    let direct_res: Value = app
        .post(&format!(
            "/CloudDrive/PlaybackDirect?Path={ep_server_path}&Direct=true"
        ))
        .header("X-Emby-Authorization", emby_auth_header(&user_b_token))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(direct_res["Accepted"], true);
    assert_eq!(direct_res["Direct"], true);
    assert_eq!(
        mock_state.closed_paths.lock().unwrap().len(),
        closed_before_direct,
        "User B PlaybackDirect must NOT close Admin's active server-streamed reader"
    );

    let out_of_scope_direct = app
        .post("/CloudDrive/PlaybackDirect?Path=/media/other-private/secret.mkv&Direct=true")
        .header("X-Emby-Authorization", emby_auth_header(&user_b_token))
        .send()
        .await
        .unwrap();
    assert_eq!(
        out_of_scope_direct.status(),
        403,
        "Non-admin PlaybackDirect must reject paths outside authorized libraries"
    );

    // User B's own Playing IS skipped synchronously inside publish_start -> begin_start
    let user_b_play = app
        .post("/Sessions/Playing")
        .header("X-Emby-Authorization", emby_auth_header(&user_b_token))
        .json(&json!({
            "ItemId": item_id.to_string(),
            "PlaySessionId": "user-b-play",
            "PositionTicks": 0
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(user_b_play.status(), 204);
    let pf: Value = app
        .get_auth("/CloudDrive/PrefetchStatus", &admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(pf["DirectSkips"].as_i64().unwrap_or(0) >= 1, "pf={pf}");

    // Stop Admin's active session cleanly
    let _ = app
        .post("/Sessions/Playing/Stopped")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ItemId": item_id.to_string(),
            "PlaySessionId": "admin-play-2",
            "PositionTicks": 100
        }))
        .send()
        .await
        .unwrap();
    mock_state
        .wait_until(|st| st.closed_paths.lock().unwrap().len() > closed_before_direct)
        .await;

    // 6. Multi-version MediaSourceId prefetch selects the exact chosen physical version
    let v1080_id = items::insert(
        &pool,
        &MediaItemInsert {
            name: "Dune".into(),
            item_type: "Movie".into(),
            library_id: mv_lib_id,
            path: Some("/media/115(10001)/Movies/Dune/Dune-1080p.mkv".into()),
            run_time_ticks: Some(1_000_000),
            provider_ids: json!({"Tmdb": "438631"}),
            genres: json!([]),
            studios: json!([]),
            tags: json!([]),
            people: json!([]),
            media_streams: json!([]),
            media_sources: json!([]),
            chapters: json!([]),
            extra_data: json!({}),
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
            library_id: mv_lib_id,
            path: Some("/media/115(10001)/Movies/Dune/Dune-4K.mkv".into()),
            run_time_ticks: Some(2_000_000),
            provider_ids: json!({"Tmdb": "438631"}),
            genres: json!([]),
            studios: json!([]),
            tags: json!([]),
            people: json!([]),
            media_streams: json!([]),
            media_sources: json!([]),
            chapters: json!([]),
            extra_data: json!({}),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let _ = items::merge_versions_into_primary(&pool, v1080_id, &[v4k_id])
        .await
        .unwrap();
    let v4k_row = items::get_by_id(&pool, v4k_id).await.unwrap().unwrap();
    let v4k_media_source_id = format!("mediasource_{}", v4k_row.id);

    let count_before_4k = mock_state.prefetched_paths.lock().unwrap().len();
    let play_4k_resp = app
        .post("/Sessions/Playing")
        .header("X-Emby-Authorization", emby_auth_header(&admin_token))
        .json(&json!({
            "ItemId": v1080_id.to_string(),
            "MediaSourceId": v4k_media_source_id,
            "PlaySessionId": "play-4k",
            "PositionTicks": 0
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(play_4k_resp.status(), 204);
    mock_state
        .wait_until(|st| st.prefetched_paths.lock().unwrap().len() > count_before_4k)
        .await;
    assert_eq!(
        mock_state
            .prefetched_paths
            .lock()
            .unwrap()
            .last()
            .map(String::as_str),
        Some("/115(10001)/Movies/Dune/Dune-4K.mkv"),
        "MediaSourceId must select the 4K physical version for prefetch"
    );

    // 7. Persisted config startup reload check
    let stored_raw = emby_db::repo::settings::get(&pool, CLOUDDRIVE_SETTING_KEY)
        .await
        .unwrap()
        .expect("saved CD2 config must exist in server_settings");
    let reloaded_cfg = emby_clouddrive::CloudDriveConfig::parse_persisted(Some(&stored_raw))?;
    let reloaded_service = emby_clouddrive::CloudDriveService::new(reloaded_cfg);
    let reloaded_info = reloaded_service.get_info("0.1.0", "Emby").await;
    assert!(reloaded_info.connected && reloaded_info.authenticated);

    // Restore original setting and clean up test rows
    restore_clouddrive_setting(&pool, previous_setting).await;
    let _ = emby_db::repo::libraries::delete(&pool, mv_lib_id).await;
    let _ = emby_db::repo::libraries::delete(&pool, library_id).await;
    cleanup_user(&pool, user_b_id, &user_b_token).await;
    cleanup_user(&pool, admin_id, &admin_token).await;
    mock_handle.abort();
    Ok(())
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_rename_path_migration_preserves_watch_history_and_atomic_orphan_and_subtitles()
-> anyhow::Result<()> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use emby_app::indexing::{PendingScanQueue, queue_incremental_scan_request, take_scan_request};
    use emby_db::repo::images;

    let app = TestApp::spawn().await;
    let root = tempfile::tempdir()?;
    let from = root.path().join("盗梦_100%");
    let to = root.path().join("盗梦空间 (2010)");
    tokio::fs::create_dir(&from).await?;
    let old = from.join("Inception.mkv");
    let movie_name = "Inception (2010) 4K.mkv";
    let renamed = from.join(movie_name);
    tokio::fs::write(&old, b"video").await?;
    tokio::fs::write(from.join("old.srt"), b"subtitle").await?;
    let png = STANDARD.decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC"
    )?;
    let poster = from.join("poster.png");
    tokio::fs::write(&poster, &png).await?;
    let pool = test_pool().await;
    let (user_id, token) = create_test_user_key(&pool, true).await;

    let suffix = Uuid::new_v4().simple().to_string();
    let library_id: i64 = sqlx::query_scalar(
        "INSERT INTO libraries (name, type, paths) VALUES ($1, 'movies', $2) RETURNING id",
    )
    .bind(format!("rename_preserve_{suffix}"))
    .bind(json!([root.path()]))
    .fetch_one(&pool)
    .await
    .unwrap();

    let old_path = old.to_str().unwrap();
    let new_file_path = renamed.to_str().unwrap();
    let version_id = items::insert(
        &pool,
        &MediaItemInsert {
            name: "Inception".into(),
            item_type: "Movie".into(),
            library_id,
            path: Some(old_path.into()),
            run_time_ticks: Some(88_800_000_000),
            provider_ids: json!({"Tmdb": "27205"}),
            genres: json!([]),
            studios: json!([]),
            tags: json!([]),
            people: json!([]),
            media_streams: json!([
                {"Index": 0, "Type": "Video", "Codec": "hevc"},
                {"Index": 1, "Type": "Subtitle", "IsExternal": true, "Path": from.join("old.srt")}
            ]),
            media_sources: json!([{"Id": "src-1", "Path": old_path, "MediaStreams": []}]),
            chapters: json!([]),
            extra_data: json!({}),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let owner = items::entity_id_for_version(&pool, version_id)
        .await?
        .unwrap();
    images::upsert_owner_image(
        &pool,
        "Entity",
        owner,
        "Primary",
        0,
        poster.to_str().unwrap(),
        "poster",
        Some(1),
        Some(1),
        png.len() as i64,
        "png",
    )
    .await?;
    let original = images::get_owner_image(&pool, "Entity", owner, "Primary", 0)
        .await?
        .unwrap();

    // Record user watch progress & favorite
    emby_db::repo::playstate::update_from_user_data(
        &pool,
        user_id,
        version_id,
        Some(12_345_000),
        Some(true),
        Some(2),
    )
    .await
    .unwrap();

    // 1. In-place file rename preserves version ID & user_item_data
    tokio::fs::rename(&old, &renamed).await?;
    let file_rename =
        items::migrate_renamed_file_path_in_roots(&pool, library_id, old_path, new_file_path)
            .await
            .unwrap();
    assert_eq!(file_rename.migrated_count, 1);
    assert!(!file_rename.conflicted);
    let after_file = items::get_by_id(&pool, version_id).await.unwrap().unwrap();
    assert_eq!(after_file.path.as_deref(), Some(new_file_path));
    let user_data = emby_db::repo::playstate::get(&pool, user_id, version_id)
        .await
        .unwrap()
        .expect("user watch data must survive same-library file rename");
    assert!(user_data.played);
    assert_eq!(user_data.playback_position_ticks, 12_345_000);

    // 2. A native watcher and a same-library CloudDrive rename both enter
    // this handler. The new paths must be usable even before the rescan.
    tokio::fs::rename(&from, &to).await?;
    let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
    let dir_rename = items::migrate_renamed_directory_paths_in_roots(
        &pool,
        library_id,
        from.to_str().unwrap(),
        to.to_str().unwrap(),
    )
    .await?;
    assert_eq!(dir_rename.migrated_count, 1);
    assert!(!dir_rename.conflicted);
    app.state.media_cache.invalidate_media_read_cache().await;
    queue_incremental_scan_request(&pending, library_id, to.clone()).await;
    let scan = take_scan_request(&pending).await.unwrap();
    assert_eq!(scan.library_id, Some(library_id));
    assert!(scan.incremental_paths.unwrap().contains(&to));
    let after_dir = items::get_by_id(&pool, version_id).await?.unwrap();
    assert_eq!(after_dir.path.as_deref(), to.join(movie_name).to_str());
    assert_eq!(
        after_dir.media_streams[1]["Path"],
        json!(to.join("old.srt"))
    );

    // A delayed cleanup captured the old path before the move.
    assert_eq!(
        images::delete_missing_file_records(&pool, "Entity", owner, [(original.id, original.path)])
            .await?,
        0
    );
    let saved = images::get_owner_image(&pool, "Entity", owner, "Primary", 0)
        .await?
        .unwrap();
    assert_eq!(saved.id, original.id);
    assert_eq!(saved.tag, original.tag);
    assert_eq!(std::path::Path::new(&saved.path), to.join("poster.png"));
    let response = app
        .get_auth(&format!("/Items/{version_id}/Images/Primary"), &token)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.bytes().await?.as_ref(), png.as_slice());
    let user_data_after_dir = emby_db::repo::playstate::get(&pool, user_id, version_id)
        .await
        .unwrap()
        .expect("user watch data must survive same-library directory rename");
    assert_eq!(user_data_after_dir.playback_position_ticks, 12_345_000);

    // 3. External subtitle sync updates external streams while preserving embedded video stream
    let moved_sub = to.join(movie_name).with_extension("zh.srt");
    tokio::fs::rename(to.join("old.srt"), &moved_sub).await?;
    let managed_sub_dir = app.state.config.data_dir.join("subtitles");
    let mut scanned_rows = items::get_scanner_items_by_paths(
        &pool,
        library_id,
        &[to.join(movie_name).to_string_lossy().into_owned()],
    )
    .await?;
    let write = scanned_rows[0]
        .apply_scan(
            &pool,
            items::ScanUpdate {
                subtitles: Some((
                    &[json!({
                        "Index": 0,
                        "Type": "Subtitle",
                        "Codec": "srt",
                        "IsExternal": true,
                        "Path": moved_sub
                    })],
                    &managed_sub_dir,
                )),
                ..Default::default()
            },
        )
        .await?
        .unwrap();
    assert!(write.changed);
    let after_sub = items::get_by_id(&pool, version_id).await.unwrap().unwrap();
    let streams = after_sub.media_streams.as_array().unwrap();
    assert_eq!(streams.len(), 2);
    assert_eq!(streams[0]["Type"], "Video");
    assert_eq!(streams[1]["Path"], json!(moved_sub));

    // 4. Atomic orphan TV container pruning deletes empty synthetic Season/Series only
    let tv_lib_id: i64 = sqlx::query_scalar(
        "INSERT INTO libraries (name, type, paths) VALUES ($1, 'tvshows', $2) RETURNING id",
    )
    .bind(format!("orphan_tv_{suffix}"))
    .bind(json!(["/media/TV"]))
    .fetch_one(&pool)
    .await
    .unwrap();
    let empty_series = items::insert(
        &pool,
        &MediaItemInsert {
            name: "Empty Show".into(),
            item_type: "Series".into(),
            library_id: tv_lib_id,
            is_folder: true,
            is_synthetic: true,
            provider_ids: json!({}),
            genres: json!([]),
            studios: json!([]),
            tags: json!([]),
            people: json!([]),
            media_streams: json!([]),
            media_sources: json!([]),
            chapters: json!([]),
            extra_data: json!({}),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let empty_season = items::insert(
        &pool,
        &MediaItemInsert {
            name: "Season 1".into(),
            item_type: "Season".into(),
            library_id: tv_lib_id,
            parent_id: Some(empty_series),
            series_id: Some(empty_series),
            is_folder: true,
            is_synthetic: true,
            provider_ids: json!({}),
            genres: json!([]),
            studios: json!([]),
            tags: json!([]),
            people: json!([]),
            media_streams: json!([]),
            media_sources: json!([]),
            chapters: json!([]),
            extra_data: json!({}),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let season_cleanup = items::delete_orphaned_synthetic_tv_containers(
        &pool,
        tv_lib_id,
        "Season",
        Some(&[empty_season]),
    )
    .await
    .unwrap();
    assert_eq!(season_cleanup.version_ids, vec![empty_season]);
    let series_cleanup = items::delete_orphaned_synthetic_tv_containers(
        &pool,
        tv_lib_id,
        "Series",
        Some(&[empty_series]),
    )
    .await
    .unwrap();
    assert_eq!(series_cleanup.version_ids, vec![empty_series]);

    let _ = emby_db::repo::libraries::delete(&pool, tv_lib_id).await;
    let _ = emby_db::repo::libraries::delete(&pool, library_id).await;
    cleanup_user(&pool, user_id, &token).await;
    Ok(())
}

#[tokio::test]
#[ignore = "需要 PostgreSQL（运行时加 --include-ignored）"]
async fn test_list_library_paths_under_prefix_escapes_wildcards_and_boundary() {
    let _app = TestApp::spawn().await;
    let pool = test_pool().await;

    let suffix = Uuid::new_v4().simple().to_string();
    let paths = json!(["/media/100%_Show", "/media/100%_Show2", "/media/100X_Show"]);
    let library_id = emby_db::repo::libraries::insert(
        &pool,
        &format!("prefix_test_{suffix}"),
        "tvshows",
        &paths,
        &json!({"EnableRealtimeMonitor": false}),
    )
    .await
    .unwrap();
    let visible = emby_db::repo::libraries::physical_paths(&pool, Some(&[library_id]))
        .await
        .unwrap();
    assert_eq!(visible, vec![(library_id, paths)]);
    assert!(
        emby_db::repo::libraries::physical_paths(&pool, Some(&[]))
            .await
            .unwrap()
            .is_empty()
    );

    for (name, path) in [
        ("match", "/media/100%_Show/S01/E01.mkv"),
        ("sibling", "/media/100%_Show2/S01/E01.mkv"),
        ("wildcard_false_pos", "/media/100X_Show/S01/E01.mkv"),
    ] {
        let _ = items::insert(
            &pool,
            &MediaItemInsert {
                name: name.into(),
                item_type: "Episode".into(),
                library_id,
                path: Some(path.into()),
                provider_ids: json!({}),
                genres: json!([]),
                studios: json!([]),
                tags: json!([]),
                people: json!([]),
                media_streams: json!([]),
                media_sources: json!([]),
                chapters: json!([]),
                extra_data: json!({}),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    let found: Vec<String> =
        items::list_scoped_physical_paths_after(&pool, library_id, &["/media/100%_Show"], None, 10)
            .await
            .unwrap()
            .into_iter()
            .map(|(_, path)| path)
            .collect();
    assert_eq!(found, vec!["/media/100%_Show/S01/E01.mkv".to_string()]);

    let _ = emby_db::repo::libraries::delete(&pool, library_id).await;
}
