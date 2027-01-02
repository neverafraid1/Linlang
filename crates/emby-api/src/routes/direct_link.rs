//! Direct-link administrator configuration and resolver diagnostics.
use crate::{
    ApiError, ApiResult,
    access::{AdminUser, require_admin_layer},
    delivery::{DirectLinkRequest, diagnostic_context},
};
use axum::{
    Json, Router,
    extract::{ConnectInfo, Extension, State},
    http::HeaderMap,
    middleware::from_fn,
    routing::{get, post},
};
use emby_app::delivery::Delivery;
use emby_dto::admin::{
    DirectLinkCacheClearResult, DirectLinkConfigView, DirectLinkLogEntry, DirectLinkTestRequest,
    DirectLinkTestResult, UpdateDirectLinkConfigPayload,
};
use emby_playback::direct_link::DirectLinkRequestType;
use std::net::SocketAddr;

pub fn router() -> Router<Delivery> {
    Router::new()
        .route(
            "/Linlang/DirectLink/Config",
            get(get_config).post(update_config),
        )
        .route("/Linlang/DirectLink/Test", post(test_resolve))
        .route("/Linlang/DirectLink/Logs", get(get_logs))
        .route("/Linlang/DirectLink/Cache/Clear", post(clear_cache))
        .route_layer(from_fn(require_admin_layer))
}

async fn get_config(
    State(state): State<Delivery>,
    _admin: AdminUser,
) -> ApiResult<Json<DirectLinkConfigView>> {
    state.load().await?;
    Ok(Json(state.direct_link.config_view()))
}

async fn update_config(
    State(state): State<Delivery>,
    _admin: AdminUser,
    Json(patch): Json<UpdateDirectLinkConfigPayload>,
) -> ApiResult<Json<DirectLinkConfigView>> {
    Ok(Json(state.update(patch).await?))
}

pub(crate) fn parse_request_type(value: Option<&str>) -> ApiResult<DirectLinkRequestType> {
    match value.unwrap_or_default() {
        "" | "stream" => Ok(DirectLinkRequestType::Stream),
        "download" => Ok(DirectLinkRequestType::Download),
        "test" => Ok(DirectLinkRequestType::Test),
        _ => Err(ApiError::ValidationError("Invalid RequestType".into())),
    }
}

async fn test_resolve(
    State(state): State<Delivery>,
    AdminUser(auth): AdminUser,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Json(req): Json<DirectLinkTestRequest>,
) -> ApiResult<Json<DirectLinkTestResult>> {
    state.load().await?;
    let request_type = parse_request_type(req.request_type.as_deref())?;
    let (path, item) = state.test_source(&req).await?;
    let request = DirectLinkRequest {
        request_type,
        headers: &headers,
        connect_info,
        play_session_id: None,
    };
    let ctx = diagnostic_context(&state, &auth, item.as_ref(), &path, request).await?;
    Ok(Json(state.direct_link.test_resolve(ctx).await))
}

async fn get_logs(
    State(state): State<Delivery>,
    _admin: AdminUser,
) -> ApiResult<Json<Vec<DirectLinkLogEntry>>> {
    Ok(Json(state.direct_link.logs()))
}

async fn clear_cache(
    State(state): State<Delivery>,
    _admin: AdminUser,
) -> ApiResult<Json<DirectLinkCacheClearResult>> {
    Ok(Json(DirectLinkCacheClearResult {
        cleared_entries: state.direct_link.clear_cache(),
    }))
}
