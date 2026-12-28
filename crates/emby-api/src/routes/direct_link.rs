//! Direct-link administrator configuration and resolver diagnostics.
use crate::{
    ApiError, ApiResult,
    access::require_admin,
    delivery::{DirectLinkRequest, diagnostic_context},
    middleware::auth::AuthenticatedUser,
    resource_ids::parse_media_id,
    state::ApiState,
};
use axum::{
    Json, Router,
    extract::{ConnectInfo, Extension, State},
    http::HeaderMap,
    routing::{get, post},
};
use emby_db::models::MediaItemRow;
use emby_dto::admin::{
    DirectLinkCacheClearResult, DirectLinkConfigView, DirectLinkLogEntry, DirectLinkTestRequest,
    DirectLinkTestResult, UpdateDirectLinkConfigPayload,
};
use emby_playback::direct_link::DirectLinkRequestType;
use std::net::SocketAddr;

pub fn router() -> Router<ApiState> {
    Router::new()
        .route(
            "/Linlang/DirectLink/Config",
            get(get_config).post(update_config),
        )
        .route("/Linlang/DirectLink/Test", post(test_resolve))
        .route("/Linlang/DirectLink/Logs", get(get_logs))
        .route("/Linlang/DirectLink/Cache/Clear", post(clear_cache))
}

async fn get_config(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<DirectLinkConfigView>> {
    require_admin(&auth)?;
    state.direct_link.ensure_loaded(&state.db).await?;
    Ok(Json(state.direct_link.config_view()))
}

async fn update_config(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(patch): Json<UpdateDirectLinkConfigPayload>,
) -> ApiResult<Json<DirectLinkConfigView>> {
    require_admin(&auth)?;
    Ok(Json(state.direct_link.update(&state.db, patch).await?))
}

pub(crate) fn parse_request_type(value: Option<&str>) -> ApiResult<DirectLinkRequestType> {
    match value.unwrap_or_default() {
        "" | "stream" => Ok(DirectLinkRequestType::Stream),
        "download" => Ok(DirectLinkRequestType::Download),
        "test" => Ok(DirectLinkRequestType::Test),
        _ => Err(ApiError::ValidationError("Invalid RequestType".into())),
    }
}

pub(crate) async fn test_source(
    state: &ApiState,
    req: &DirectLinkTestRequest,
) -> ApiResult<(String, Option<MediaItemRow>)> {
    let Some(item_id) = req.item_id.as_deref() else {
        let path = req
            .path
            .as_deref()
            .map(str::trim)
            .filter(|path| !path.is_empty())
            .ok_or_else(|| ApiError::ValidationError("ItemId or Path is required".into()))?;
        return Ok((path.to_owned(), None));
    };

    let id = parse_media_id(item_id)
        .ok_or_else(|| ApiError::ValidationError("Invalid ItemId".into()))?;
    let row = emby_db::repo::items::get_by_id(&state.db, id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("Item {id} not found")))?;
    let path = row
        .play_path()
        .filter(|path| !path.trim().is_empty())
        .ok_or_else(|| ApiError::ValidationError("Item has no playback path".into()))?;
    Ok((path.to_owned(), Some(row)))
}

async fn test_resolve(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
    Json(req): Json<DirectLinkTestRequest>,
) -> ApiResult<Json<DirectLinkTestResult>> {
    require_admin(&auth)?;
    state.direct_link.ensure_loaded(&state.db).await?;
    let request_type = parse_request_type(req.request_type.as_deref())?;
    let (path, item) = test_source(&state, &req).await?;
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
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<Vec<DirectLinkLogEntry>>> {
    require_admin(&auth)?;
    Ok(Json(state.direct_link.logs()))
}

async fn clear_cache(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<DirectLinkCacheClearResult>> {
    require_admin(&auth)?;
    Ok(Json(DirectLinkCacheClearResult {
        cleared_entries: state.direct_link.clear_cache(),
    }))
}
