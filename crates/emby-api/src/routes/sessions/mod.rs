//! SessionsService + PlaystateService route handlers.

use crate::error::{ApiError, ApiResult};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{ConnectInfo, DefaultBodyLimit, Extension, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{delete, get, post},
};
use emby_app::runtime::WsMessage;
use emby_app::sessions::{SessionAction, SessionActor};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use std::net::SocketAddr;
use uuid::Uuid;

use crate::middleware::auth::AuthenticatedUser;
use crate::query::admin_page_window;
use emby_app::resource_ids::{parse_media_id, resolve_media_item_id_cached};

#[derive(Clone)]
pub struct SessionRoutes {
    pub sessions: Sessions,
    pub accounts: emby_app::authentication::Accounts,
    pub auth_keys: emby_app::authentication::keys::AuthKeys,
    pub playback: emby_app::playback::PlaybackService,
    pub resources: emby_app::resource_ids::ResourceLookup,
}

pub(super) const SESSION_WRITE_BODY_LIMIT: usize = 64 * 1024;

use emby_dto::session::{PlaybackProgressInfo, QueueItem};
use emby_playback::PlaybackReportKind;

mod api_keys;
mod control;
mod playstate;
mod runtime;

#[cfg(test)]
mod tests;

use api_keys::*;
use control::*;
use playstate::*;
use runtime::*;

use emby_app::sessions::projection::{
    Sessions, canonical_session_id, json_field, json_string, playlist_id_slots,
};
#[cfg(test)]
use emby_app::sessions::{PLAY_QUEUE_STATE_KEY, session_state_object};

pub fn router() -> Router<SessionRoutes> {
    let bounded_session_writes = Router::new()
        .route("/Sessions/Capabilities", post(update_capabilities))
        .route(
            "/Sessions/Capabilities/Full",
            post(update_full_capabilities),
        )
        .route("/Sessions/{id}/Command", post(send_command))
        .route("/Sessions/{id}/Playing", post(instruct_play))
        .route("/Sessions/{id}/Playing/{command}", post(playstate_command))
        .route("/Sessions/{id}/Message", post(send_message))
        .route("/Sessions/{id}/Viewing", post(instruct_viewing))
        .route(
            "/Sessions/Playing",
            playback_report(PlaybackReportKind::Start),
        )
        .route(
            "/Sessions/Playing/Progress",
            playback_report(PlaybackReportKind::Progress),
        )
        .route("/Sessions/Playing/Stopped", post(report_playback_stopped))
        .route(
            "/Users/{user_id}/PlayingItems/{id}",
            legacy_playback_report(PlaybackReportKind::Start).delete(report_user_stopped),
        )
        .route(
            "/Users/{user_id}/PlayingItems/{id}/Delete",
            post(report_user_stopped),
        )
        .route(
            "/Users/{user_id}/PlayingItems/{id}/Progress",
            legacy_playback_report(PlaybackReportKind::Progress),
        )
        .layer(DefaultBodyLimit::max(SESSION_WRITE_BODY_LIMIT));

    let admin_auth_keys = Router::new()
        .route("/Auth/Keys", get(list_api_keys).post(create_api_key))
        .route("/Auth/Keys/{key}", delete(delete_api_key))
        .route("/Auth/Keys/{key}/Delete", post(delete_api_key))
        .route_layer(axum::middleware::from_fn(
            crate::access::require_admin_layer,
        ));

    Router::new()
        // Sessions — 符合 openapi.json
        .route("/Sessions", get(get_sessions))
        .route("/Sessions/PlayQueue", get(get_play_queue))
        .route("/Sessions/{id}/Command/{command}", post(send_named_command))
        .route("/Sessions/{id}/System/{command}", post(send_named_command))
        .route(
            "/Sessions/{id}/Users/{user_id}",
            post(add_session_user).delete(remove_session_user),
        )
        .route(
            "/Sessions/{id}/Users/{user_id}/Delete",
            post(remove_session_user),
        )
        // Auth/Keys (admin-guarded via require_admin_layer; Auth/Providers remains accessible to all users)
        .merge(admin_auth_keys)
        .route("/Auth/Providers", get(list_auth_providers))
        // PlaystateService
        .route("/Sessions/Playing/Ping", post(ping_playback))
        .route(
            "/Users/{user_id}/PlayedItems/{id}",
            post(mark_played).delete(mark_unplayed),
        )
        .route(
            "/Users/{user_id}/PlayedItems/{id}/Delete",
            post(mark_unplayed),
        )
        .route(
            "/Users/{user_id}/Items/{id}/UserData",
            post(update_user_data),
        )
        .merge(bounded_session_writes)
}

pub(super) async fn parse_session_media_id(state: &SessionRoutes, id: &str) -> ApiResult<i64> {
    resolve_media_item_id_cached(&state.resources, id)
        .await?
        .ok_or_else(|| ApiError::ValidationError("Invalid item ID".into()))
}

pub(super) fn resolve_playback_report_item_id(id: &str) -> Option<i64> {
    parse_media_id(id)
}
