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
    access::{RequestNetworkEvidence, is_ws_auth_still_active},
    error::ApiResult,
    middleware::auth::AuthenticatedUser,
    state::{configure_ws_upgrade, send_ws_close, send_ws_message, ws_admission_error},
};
use axum::{
    Router,
    extract::{
        ConnectInfo, Extension, Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::HeaderMap,
    response::Response,
    routing::get,
};
use emby_app::{
    authentication::Accounts,
    runtime::{
        WS_IDLE_LIVENESS_TIMEOUT, WS_PING_INTERVAL, WsAdmissionPermit, WsConnectionKind, WsLiveness,
    },
    sessions::projection::{MAX_WS_SESSIONS_SNAPSHOT_BYTES, Sessions},
};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use tokio::sync::broadcast;
use tracing::{debug, info, warn};
use uuid::Uuid;

const WS_SESSION_MAX_WRITE_BUFFER_SIZE: usize = 1024 * 1024;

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
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<std::net::SocketAddr>>>,
    Query(q): Query<WsQuery>,
) -> ApiResult<Response> {
    let device_id = q
        .device_id
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| auth.device_id.clone());
    let peer_ip = connect_info.map(|Extension(ConnectInfo(addr))| addr.ip());
    let evidence = RequestNetworkEvidence::capture(&headers, peer_ip);
    let permit = state
        .sessions
        .session_cache
        .try_admit_ws_connection(auth.user_id, WsConnectionKind::Session)
        .map_err(ws_admission_error)?;

    Ok(configure_ws_upgrade(ws)
        .max_write_buffer_size(WS_SESSION_MAX_WRITE_BUFFER_SIZE)
        .on_upgrade(move |socket| handle_socket(socket, state, auth, device_id, permit, evidence)))
}

enum SocketEvent {
    Client(Option<Result<Message, axum::Error>>),
    Broadcast(&'static str, Result<String, broadcast::error::RecvError>),
    Tick,
}

async fn handle_socket(
    mut socket: WebSocket,
    state: Sockets,
    auth: AuthenticatedUser,
    device_id: String,
    mut permit: WsAdmissionPermit,
    evidence: RequestNetworkEvidence,
) {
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
    let Some(mut session_rx) = permit.register_session(session_id, &auth, &device_id) else {
        send_ws_close(&mut socket).await;
        return;
    };

    // Re-verify token and device active status after registration so revocations
    // that raced the HTTP 101 WebSocket upgrade window terminate immediately.
    let active = is_ws_auth_still_active(&state.accounts, &auth, &device_id, Some(&evidence)).await;
    drop(evidence);
    if !active || !permit.is_registered() {
        info!("WebSocket token revoked during upgrade window: device={device_id}");
        drop(session_rx);
        send_ws_close(&mut socket).await;
        drop(permit);
        state.sessions.notify_socket_change();
        return;
    }

    state.sessions.notify_socket_change();
    info!("WebSocket connected: device={device_id}");
    let mut liveness = WsLiveness::new(WS_IDLE_LIVENESS_TIMEOUT);
    let mut ping_interval = tokio::time::interval(WS_PING_INTERVAL);
    ping_interval.tick().await; // 跳过第一次立即触发

    while permit.is_registered() {
        let event = tokio::select! {
            msg = socket.recv() => SocketEvent::Client(msg),
            msg = broadcast_rx.recv() => SocketEvent::Broadcast("global", msg),
            msg = recv_optional(&mut admin_broadcast_rx) => SocketEvent::Broadcast("admin", msg),
            msg = recv_optional(&mut sessions_rx) => SocketEvent::Broadcast("sessions", msg),
            msg = session_rx.recv() => SocketEvent::Broadcast("session", msg),
            _ = ping_interval.tick() => SocketEvent::Tick,
        };
        // An evicted channel can still yield buffered commands. Independent
        // administrator and global channels may also win this select.
        if !permit.is_registered()
            || !dispatch_socket_event(
                &mut socket,
                &state,
                &auth,
                &permit,
                &mut liveness,
                &mut sessions_rx,
                event,
            )
            .await
        {
            break;
        }
    }
    // Stop accepting commands while the admission permit still tracks the close.
    drop(session_rx);
    send_ws_close(&mut socket).await;
    drop(permit);
    state.sessions.notify_socket_change();
}

async fn dispatch_socket_event(
    socket: &mut WebSocket,
    state: &Sockets,
    auth: &AuthenticatedUser,
    permit: &WsAdmissionPermit,
    liveness: &mut WsLiveness,
    sessions_rx: &mut Option<broadcast::Receiver<String>>,
    event: SocketEvent,
) -> bool {
    match event {
        SocketEvent::Client(Some(Ok(message))) => {
            liveness.record_activity();
            handle_client_frame(socket, state, auth, sessions_rx, message).await
        }
        SocketEvent::Client(Some(Err(error))) => {
            warn!(%error, device_id = %auth.device_id, "WebSocket error");
            false
        }
        SocketEvent::Client(None) => false,
        SocketEvent::Broadcast("sessions", Ok(msg))
            if msg.len() > MAX_WS_SESSIONS_SNAPSHOT_BYTES =>
        {
            warn!(
                payload_bytes = msg.len(),
                "Skipping oversized WebSocket Sessions snapshot"
            );
            true
        }
        SocketEvent::Broadcast(_, Ok(msg)) => {
            send_ws_message(socket, Message::Text(msg.into())).await
        }
        SocketEvent::Broadcast(channel, Err(broadcast::error::RecvError::Lagged(skipped))) => {
            debug!(channel, skipped, "WebSocket receiver lagged");
            true
        }
        SocketEvent::Broadcast("sessions", Err(broadcast::error::RecvError::Closed)) => {
            *sessions_rx = None;
            true
        }
        SocketEvent::Broadcast(_, Err(broadcast::error::RecvError::Closed)) => false,
        SocketEvent::Tick => !liveness.is_expired() && send_keep_alive(socket, permit).await,
    }
}

async fn handle_client_frame(
    socket: &mut WebSocket,
    state: &Sockets,
    auth: &AuthenticatedUser,
    sessions_rx: &mut Option<broadcast::Receiver<String>>,
    message: Message,
) -> bool {
    match message {
        Message::Text(text) => handle_client_message(socket, state, auth, sessions_rx, &text).await,
        Message::Ping(data) => send_ws_message(socket, Message::Pong(data)).await,
        Message::Binary(_) | Message::Pong(_) => true,
        Message::Close(_) => false,
    }
}

async fn send_keep_alive(socket: &mut WebSocket, permit: &WsAdmissionPermit) -> bool {
    let msg = json!({
        "MessageType": "KeepAlive",
        "MessageId": Uuid::new_v4().simple().to_string(),
    });
    send_ws_message(socket, Message::Text(msg.to_string().into())).await
        && permit.is_registered()
        && send_ws_message(socket, Message::Ping(axum::body::Bytes::new())).await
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
        app.runtime_config.write().await.client_network = Some(Default::default());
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
        assert!(is_ws_auth_still_active(&state.accounts, &auth, "tv-1", None).await);
        let stale_admin = AuthenticatedUser {
            is_admin: true,
            ..auth.clone()
        };
        assert!(!is_ws_auth_still_active(&state.accounts, &stale_admin, "tv-1", None).await);
        // Mismatched query `?deviceId=` must NOT short-circuit on `cached_session`
        // (must verify against DB user device policy instead).
        state
            .sessions
            .session_cache
            .cache_device_disabled("other-tv".into(), false)
            .await;
        assert!(!is_ws_auth_still_active(&state.accounts, &auth, "other-tv", None).await);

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
        assert!(is_ws_auth_still_active(&state.accounts, &api_auth, "script-dev-2", None).await);
        assert!(!is_ws_auth_still_active(&state.accounts, &api_auth, "other-tv", None).await);

        // Device disabled during upgrade window -> rejected immediately.
        state
            .sessions
            .session_cache
            .cache_device_disabled("tv-1".into(), true)
            .await;
        assert!(!is_ws_auth_still_active(&state.accounts, &auth, "tv-1", None).await);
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
        assert!(!is_ws_auth_still_active(&state.accounts, &auth, "tv-1", None).await);
    }

    #[tokio::test]
    async fn api_key_device_id_sessions_route_remote_control_and_evict_independently()
    -> Result<(), Box<dyn std::error::Error>> {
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
        let app = ServiceFactory::isolated(config)?;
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

        let open = |auth: &AuthenticatedUser| -> Result<_, Box<dyn std::error::Error>> {
            let mut permit = cache
                .try_admit_ws_connection(user_id, WsConnectionKind::Session)
                .map_err(|error| format!("admission failed: {error:?}"))?;
            let rx = permit
                .register_session(auth.session_id.clone(), auth, &auth.device_id)
                .ok_or("registration failed")?;
            Ok((permit, rx))
        };
        let (permit_a, mut rx_a) = open(&auth_a)?;
        let (permit_b, mut rx_b) = open(&auth_b)?;
        let (tab, mut sibling) = open(&auth_a)?;

        assert!(permit_a.is_registered() && tab.is_registered());
        assert_eq!(cache.send_session_ws_message("api-sid-a", "play-a"), 2);
        assert_eq!(rx_a.try_recv()?, "play-a");
        assert_eq!(sibling.try_recv()?, "play-a");
        assert_eq!(rx_b.try_recv(), Err(TryRecvError::Empty));

        // Deleting the server default device ID must NOT disconnect `?deviceId=` API-key sockets.
        cache.remove_cached_device_sessions("ws-server-id");
        assert_eq!(rx_a.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(rx_b.try_recv(), Err(TryRecvError::Empty));

        // Deleting `dev-a` disconnects ONLY `dev-a`, leaving `dev-b` intact.
        cache.remove_cached_device_sessions("dev-a");
        assert_eq!(rx_a.try_recv(), Err(TryRecvError::Closed));
        assert_eq!(rx_b.try_recv(), Err(TryRecvError::Empty));

        assert_eq!(sibling.try_recv(), Err(TryRecvError::Closed));
        assert!(!cache.has_live_session_ws("api-sid-a"));
        assert!(cache.has_live_session_ws("api-sid-b"));
        drop(tab);
        drop(permit_a);
        drop(permit_b);
        assert_eq!(cache.active_ws_count(), 0);
        Ok(())
    }
}
