//! Admin CRUD, sync and presets for external lists.
use crate::{
    access::{AdminUser, require_admin_layer},
    error::ApiResult,
};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    middleware::from_fn,
    response::IntoResponse,
    routing::{get, post, put},
};
use emby_app::library_admin::{LibraryAdmin, lists as admin};
use serde::Deserialize;
#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct DeleteExternalListQuery {
    #[serde(alias = "deleteTarget", alias = "delete_target")]
    delete_target: Option<bool>,
}

pub fn router() -> Router<LibraryAdmin> {
    Router::new()
        .route(
            "/Linlang/ExternalLists",
            get(list_external_lists).post(create_external_list),
        )
        .route(
            "/Linlang/ExternalLists/Presets",
            get(get_external_list_presets),
        )
        .route(
            "/Linlang/ExternalLists/{id}",
            put(update_external_list).delete(delete_external_list),
        )
        .route(
            "/Linlang/ExternalLists/{id}/Sync",
            post(sync_external_list_handler),
        )
        .route_layer(from_fn(require_admin_layer))
}
async fn list_external_lists(
    State(state): State<LibraryAdmin>,
    _admin: AdminUser,
) -> ApiResult<Json<ExternalListListResponse>> {
    Ok(Json(admin::list_external_lists(&state).await?))
}
async fn create_external_list(
    State(state): State<LibraryAdmin>,
    _admin: AdminUser,
    Json(body): Json<CreateExternalListRequest>,
) -> ApiResult<Json<ExternalListDto>> {
    Ok(Json(admin::create_external_list(&state, body).await?))
}
async fn update_external_list(
    State(state): State<LibraryAdmin>,
    _admin: AdminUser,
    Path(id_str): Path<String>,
    Json(body): Json<UpdateExternalListRequest>,
) -> ApiResult<Json<ExternalListDto>> {
    Ok(Json(
        admin::update_external_list(&state, id_str, body).await?,
    ))
}
async fn delete_external_list(
    State(state): State<LibraryAdmin>,
    _admin: AdminUser,
    Path(id_str): Path<String>,
    Query(q): Query<DeleteExternalListQuery>,
) -> ApiResult<impl IntoResponse> {
    admin::delete_external_list(&state, id_str, q.delete_target.unwrap_or(true)).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn sync_external_list_handler(
    State(state): State<LibraryAdmin>,
    _admin: AdminUser,
    Path(id_str): Path<String>,
) -> ApiResult<Json<ExternalListSyncResponse>> {
    Ok(Json(
        admin::sync_external_list_handler(&state, id_str).await?,
    ))
}
async fn get_external_list_presets(
    _admin: AdminUser,
) -> ApiResult<Json<ExternalListPresetsResponse>> {
    Ok(Json(admin::get_external_list_presets()?))
}

use emby_dto::admin::{
    CreateExternalListRequest, ExternalListDto, ExternalListListResponse,
    ExternalListPresetsResponse, ExternalListSyncResponse, UpdateExternalListRequest,
};
