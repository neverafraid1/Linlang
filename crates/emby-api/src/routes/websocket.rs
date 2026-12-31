//! WebSocket 端点 — 兼容 Emby/Jellyfin 客户端的 WebSocket 协议。
//!
//! Emby 客户端（Infuse、Emby Theater 等）通过 WebSocket 接收：
//! - KeepAlive ping/pong
//! - 管理员订阅的播放状态推送（Sessions）
//! - 媒体库更新通知（LibraryChanged）
//! - 计划任务进度（ScheduledTasksInfo）
//!
//! 连接 URL: /socket?api_key=TOKEN&deviceId=xxx
//! 或通过 Header: X-Emby-Authorization

use crate::{
    access::is_ws_auth_still_active,
    error::ApiResult,
    middleware::auth::AuthenticatedUser,
    state::{configure_ws_upgrade, send_ws_close, send_ws_message, ws_admission_error},
};
use axum::{
    Router,
    extract::{
        Extension, Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::Response,
    routing::get,
};
use emby_app::{
    authentication::Accounts,
    runtime::{
        WS_IDLE_LIVENESS_TIMEOUT, WS_PING_INTERVAL, WsAdmissionPermit, WsConnectionKind, WsLiveness,
    },
    sessions::projection::Sessions,
};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use tokio::sync::broadcast;
use tracing::{debug, info, warn};
use uuid::Uuid;

#[derive(Clone)]
pub struct Sockets {
    pub accounts: Accounts,
    pub sessions: Sessions,
    pub ws_broadcast_tx: Arc<broadcast::Sender<String>>,
    pub ws_admin_broadcast_tx: Arc<broadcast::Sender<String>>,
}

pub fn router() -> Router<Sockets> {
    Router::new()
        // Emby 客户端使用 /socket 或 /embywebsocket
        .route("/socket", get(ws_handler))
        .route("/embywebsocket", get(ws_handler))
        // Jellyfin 客户端使用 /socket 或 /hub
        .route("/hub", get(ws_handler))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct WsQuery {
    #[serde(alias = "DeviceId", alias = "deviceid")]
    device_id: Option<String>,
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Sockets>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<WsQuery>,
) -> ApiResult<Response> {
    let device_id = q
        .device_id
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| auth.device_id.clone());
    let permit = state
        .sessions
        .session_cache
        .try_admit_ws_connection(auth.user_id, WsConnectionKind::Session)
        .map_err(ws_admission_error)?;

    Ok(configure_ws_upgrade(ws)
        .on_upgrade(move |socket| handle_socket(socket, state, auth, device_id, permit)))
}

#[expect(
    clippy::cognitive_complexity,
    reason = "subproject-3: decompose into emby-app"
)]
async fn handle_socket(
    mut socket: WebSocket,
    state: Sockets,
    auth: AuthenticatedUser,
    device_id: String,
    mut permit: WsAdmissionPermit,
) {
    info!("WebSocket connected: device={device_id}");

    // 订阅全局广播
    let mut broadcast_rx = state.ws_broadcast_tx.subscribe();
    let mut admin_broadcast_rx = auth
        .is_admin
        .then(|| state.ws_admin_broadcast_tx.subscribe());
    let mut sessions_rx = None;
    // Remote-control commands are addressed directly by `auth.session_id`
    // (the database `sessions.id`). Because `auth_middleware` resolves
    // `?deviceId=` before authenticating WebSocket upgrades, API-key
    // connections already carry their exact per-device `auth.session_id`.
    let session_id = auth.session_id.clone();
    let Some(mut session_rx) = permit.register(session_id, &auth, &device_id) else {
        send_ws_close(&mut socket).await;
        return;
    };

    // Re-verify token and device active status after registration so revocations
    // that raced the HTTP 101 WebSocket upgrade window terminate immediately.
    if !is_ws_auth_still_active(&state.accounts, &auth, &device_id).await {
        info!("WebSocket token revoked during upgrade window: device={device_id}");
        send_ws_close(&mut socket).await;
        return;
    }

    let mut liveness = WsLiveness::new(WS_IDLE_LIVENESS_TIMEOUT);
    let mut ping_interval = tokio::time::interval(WS_PING_INTERVAL);
    ping_interval.tick().await; // 跳过第一次立即触发

    loop {
        tokio::select! {
            // 客户端消息
            msg = socket.recv() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        liveness.record_activity();
                        if !handle_client_message(&mut socket, &state, &auth, &mut sessions_rx, &text).await {
                            break;
                        }
                    }
                    Some(Ok(Message::Ping(data))) => {
                        liveness.record_activity();
                        if !send_ws_message(&mut socket, Message::Pong(data)).await {
                            break;
                        }
                    }
                    Some(Ok(Message::Binary(_) | Message::Pong(_))) => {
                        liveness.record_activity();
                    }
                    Some(Ok(Message::Close(_))) | None => {
                        info!("WebSocket disconnected: device={device_id}");
                        break;
                    }
                    Some(Err(e)) => {
                        warn!("WebSocket error for device={device_id}: {e}");
                        break;
                    }
                }
            }

            // 广播消息（来自服务器端推送）
            message = broadcast_rx.recv() => {
                match message {
                    Ok(msg) => {
                        if !send_ws_message(&mut socket, Message::Text(msg.into())).await {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                        debug!(skipped, "WebSocket global broadcast receiver lagged");
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }

            message = recv_optional(&mut admin_broadcast_rx) => {
                match message {
                    Ok(msg) => {
                        if !send_ws_message(&mut socket, Message::Text(msg.into())).await {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                        debug!(skipped, "WebSocket administrator broadcast receiver lagged");
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }

            message = recv_optional(&mut sessions_rx) => {
                match message {
                    Ok(msg) => {
                        if !send_ws_message(&mut socket, Message::Text(msg.into())).await {
                            break;
                        }
                    }
                    // Each message replaces the entire list. Read the latest next.
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => sessions_rx = None,
                }
            }

            message = session_rx.recv() => {
                match message {
                    Ok(msg) => {
                        if !send_ws_message(&mut socket, Message::Text(msg.into())).await {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                        debug!(skipped, "WebSocket session receiver lagged");
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        send_ws_close(&mut socket).await;
                        break;
                    }
                }
            }

            // 定期 KeepAlive + WebSocket Ping 探测半开连接
            _ = ping_interval.tick() => {
                if liveness.is_expired() {
                    info!("WebSocket liveness timeout: device={device_id}");
                    send_ws_close(&mut socket).await;
                    break;
                }
                let msg = json!({
                    "MessageType": "KeepAlive",
                    "MessageId": Uuid::new_v4().simple().to_string(),
                });
                if let Ok(text) = serde_json::to_string(&msg)
                    && !send_ws_message(&mut socket, Message::Text(text.into())).await
                {
                    break;
                }
                if !send_ws_message(&mut socket, Message::Ping(axum::body::Bytes::new())).await {
                    break;
                }
            }
        }
    }
}

/// 处理客户端发来的消息；发送超时或断开时返回 `false` 以便主循环及时退出。
async fn handle_client_message(
    socket: &mut WebSocket,
    state: &Sockets,
    auth: &AuthenticatedUser,
    sessions_rx: &mut Option<broadcast::Receiver<String>>,
    text: &str,
) -> bool {
    #[derive(Deserialize)]
    struct ClientMsg {
        #[serde(rename = "MessageType")]
        message_type: Option<String>,
    }

    let msg: ClientMsg = match serde_json::from_str(text) {
        Ok(m) => m,
        Err(_) => return true,
    };

    match msg.message_type.as_deref() {
        Some("KeepAlive") => {
            // 回复 KeepAlive
            let reply = json!({
                "MessageType": "KeepAlive",
                "MessageId": Uuid::new_v4().simple().to_string(),
            });
            if let Ok(t) = serde_json::to_string(&reply) {
                return send_ws_message(socket, Message::Text(t.into())).await;
            }
            true
        }
        Some("SessionsStart") if auth.is_admin => {
            sessions_rx.get_or_insert_with(|| {
                emby_app::sessions::projection::subscribe_sessions(&state.sessions)
            });
            true
        }
        Some("SessionsStop") => {
            *sessions_rx = None;
            true
        }
        Some("ScheduledTasksInfoStart") if auth.is_admin => {
            debug!("Client requested ScheduledTasksInfoStart");
            true
        }
        Some("ScheduledTasksInfoStop") => true,
        Some(other) => {
            debug!("Unknown WS message type: {other}");
            true
        }
        None => true,
    }
}

async fn recv_optional(
    receiver: &mut Option<broadcast::Receiver<String>>,
) -> Result<String, broadcast::error::RecvError> {
    match receiver {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use emby_app::runtime::ServiceFactory;
    use emby_app::runtime::SessionCache;
    use emby_core::config::AppConfig;

    use std::sync::Arc;

    #[tokio::test]
    async fn post_upgrade_auth_reverification_detects_cached_eviction_and_disabled_devices() {
        let config = AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 1,
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: "ffmpeg".into(),
            ffprobe_path: "ffprobe".into(),
            transcode_dir: std::env::temp_dir(),
            cache_dir: std::env::temp_dir(),
            config_dir: std::env::temp_dir(),
            data_dir: std::env::temp_dir(),
            server_id: "ws-auth-reverify".into(),
            web_dir: None,
        };
        let app = ServiceFactory::isolated(config).unwrap();
        app.db.close().await;
        let state = Sockets {
            accounts: app.accounts(),
            sessions: app.sessions(Arc::default()),
            ws_broadcast_tx: app.ws_broadcast_tx.clone(),
            ws_admin_broadcast_tx: app.ws_admin_broadcast_tx.clone(),
        };

        let user_id = Uuid::new_v4();
        let auth = AuthenticatedUser {
            user_id,
            user_name: Some("alice".into()),
            is_admin: false,
            is_api_key: false,
            device_id: "tv-1".into(),
            client_name: Some("Emby".into()),
            token: "live-token".into(),
            session_id: "sess-1".into(),
        };

        state
            .sessions
            .session_cache
            .cache_device_disabled("tv-1".into(), false)
            .await;
        state
            .sessions
            .session_cache
            .cache_session(
                "live-token".into(),
                SessionCache {
                    session_id: "sess-1".into(),
                    user_id,
                    user_name: Some("alice".into()),
                    device_id: "tv-1".into(),
                    is_admin: false,
                    is_api_key: false,
                    client_name: Some("Emby".into()),
                    device_name: Some("TV".into()),
                },
            )
            .await;
        assert!(is_ws_auth_still_active(&state.accounts, &auth, "tv-1").await);
        let stale_admin = AuthenticatedUser {
            is_admin: true,
            ..auth.clone()
        };
        assert!(!is_ws_auth_still_active(&state.accounts, &stale_admin, "tv-1").await);
        // Mismatched query `?deviceId=` must NOT short-circuit on `cached_session`
        // (must verify against DB user device policy instead).
        state
            .sessions
            .session_cache
            .cache_device_disabled("other-tv".into(), false)
            .await;
        assert!(!is_ws_auth_still_active(&state.accounts, &auth, "other-tv").await);

        // Multi-device API key cached per-(token, device_id) short-circuits cleanly.
        let api_auth = AuthenticatedUser {
            is_admin: true,
            is_api_key: true,
            token: "api-key-1".into(),
            ..auth.clone()
        };
        state
            .sessions
            .session_cache
            .cache_api_key_session(
                "api-key-1".into(),
                "script-dev-2".into(),
                SessionCache {
                    session_id: "sess-api-2".into(),
                    user_id,
                    user_name: Some("alice".into()),
                    device_id: "script-dev-2".into(),
                    is_admin: true,
                    is_api_key: true,
                    client_name: Some("Script".into()),
                    device_name: Some("Worker".into()),
                },
            )
            .await;
        state
            .sessions
            .session_cache
            .cache_device_disabled("script-dev-2".into(), false)
            .await;
        assert!(is_ws_auth_still_active(&state.accounts, &api_auth, "script-dev-2").await);
        assert!(!is_ws_auth_still_active(&state.accounts, &api_auth, "other-tv").await);

        // Device disabled during upgrade window -> rejected immediately.
        state
            .sessions
            .session_cache
            .cache_device_disabled("tv-1".into(), true)
            .await;
        assert!(!is_ws_auth_still_active(&state.accounts, &auth, "tv-1").await);
        state
            .sessions
            .session_cache
            .cache_device_disabled("tv-1".into(), false)
            .await;

        // Session revoked during upgrade window -> cache evicted & DB check rejects.
        state
            .sessions
            .session_cache
            .remove_cached_session("live-token")
            .await;
        assert!(!is_ws_auth_still_active(&state.accounts, &auth, "tv-1").await);
    }

    #[tokio::test]
    async fn api_key_device_id_sessions_route_remote_control_and_evict_independently() {
        use tokio::sync::broadcast::error::TryRecvError;

        let config = AppConfig {
            database_url: "postgres://localhost/unused".into(),
            database_max_connections: 1,
            server_host: "127.0.0.1".into(),
            server_port: 0,
            ffmpeg_path: "ffmpeg".into(),
            ffprobe_path: "ffprobe".into(),
            transcode_dir: std::env::temp_dir(),
            cache_dir: std::env::temp_dir(),
            config_dir: std::env::temp_dir(),
            data_dir: std::env::temp_dir(),
            server_id: "ws-server-id".into(),
            web_dir: None,
        };
        let app = ServiceFactory::isolated(config).unwrap();
        let cache = &app.session_cache;
        let user_id = Uuid::new_v4();

        let auth_a = AuthenticatedUser {
            user_id,
            user_name: Some("admin".into()),
            is_admin: true,
            is_api_key: true,
            device_id: "dev-a".into(),
            client_name: Some("API".into()),
            token: "api-key-token".into(),
            session_id: "api-sid-a".into(),
        };
        let auth_b = AuthenticatedUser {
            device_id: "dev-b".into(),
            session_id: "api-sid-b".into(),
            ..auth_a.clone()
        };

        let mut permit_a = cache
            .try_admit_ws_connection(user_id, WsConnectionKind::Session)
            .unwrap();
        let mut permit_b = cache
            .try_admit_ws_connection(user_id, WsConnectionKind::Session)
            .unwrap();
        let mut rx_a = permit_a
            .register(auth_a.session_id.clone(), &auth_a, &auth_a.device_id)
            .unwrap();
        let mut rx_b = permit_b
            .register(auth_b.session_id.clone(), &auth_b, &auth_b.device_id)
            .unwrap();

        // Remote-control lookup by exact DB `sessions.id` reaches only the target device.
        let conn_a = cache.ws_connections.get("api-sid-a").unwrap();
        let _ = conn_a.tx.send("play-a".into());
        drop(conn_a);
        assert_eq!(rx_a.try_recv().unwrap(), "play-a");
        assert_eq!(rx_b.try_recv(), Err(TryRecvError::Empty));

        // Deleting the server default device ID must NOT disconnect `?deviceId=` API-key sockets.
        cache.remove_cached_device_sessions("ws-server-id");
        assert_eq!(rx_a.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(rx_b.try_recv(), Err(TryRecvError::Empty));

        // Deleting `dev-a` disconnects ONLY `dev-a`, leaving `dev-b` intact.
        cache.remove_cached_device_sessions("dev-a");
        assert_eq!(rx_a.try_recv(), Err(TryRecvError::Closed));
        assert_eq!(rx_b.try_recv(), Err(TryRecvError::Empty));

        drop(permit_a);
        drop(permit_b);
        assert_eq!(cache.active_ws_count(), 0);
    }
}
