use crate::error::ApiError;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use emby_app::runtime::WsAdmissionError;
use std::time::Duration;

pub(crate) const WS_MAX_MESSAGE_SIZE: usize = 64 * 1024;
pub(crate) const WS_MAX_FRAME_SIZE: usize = 64 * 1024;
pub(crate) const WS_MAX_WRITE_BUFFER_SIZE: usize = 256 * 1024;
pub(crate) const WS_SEND_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const WS_CLOSE_SEND_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) fn configure_ws_upgrade(ws: WebSocketUpgrade) -> WebSocketUpgrade {
    ws.max_message_size(WS_MAX_MESSAGE_SIZE)
        .max_frame_size(WS_MAX_FRAME_SIZE)
        .max_write_buffer_size(WS_MAX_WRITE_BUFFER_SIZE)
}

pub(crate) fn ws_admission_error(error: WsAdmissionError) -> ApiError {
    match error {
        WsAdmissionError::ShuttingDown => {
            ApiError::ServiceUnavailable("Server is shutting down".into())
        }
        WsAdmissionError::GlobalLimitReached => ApiError::TooManyRequests {
            message: "Server WebSocket connection limit reached".into(),
            retry_after_secs: 5,
        },
        WsAdmissionError::UserLimitReached => ApiError::TooManyRequests {
            message: "Too many concurrent WebSocket connections for this user".into(),
            retry_after_secs: 5,
        },
        WsAdmissionError::LogStreamLimitReached => ApiError::TooManyRequests {
            message: "Too many concurrent log stream connections".into(),
            retry_after_secs: 5,
        },
    }
}

pub(crate) async fn send_ws_message(socket: &mut WebSocket, message: Message) -> bool {
    matches!(
        tokio::time::timeout(WS_SEND_TIMEOUT, socket.send(message)).await,
        Ok(Ok(()))
    )
}

pub(crate) async fn send_ws_close(socket: &mut WebSocket) {
    let _ = tokio::time::timeout(WS_CLOSE_SEND_TIMEOUT, socket.send(Message::Close(None))).await;
}
