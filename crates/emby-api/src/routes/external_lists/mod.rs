//! Admin CRUD, sync and presets for external lists.
use crate::{access::require_admin, error::ApiResult, middleware::auth::AuthenticatedUser};
use axum::{
    Json, Router,
    extract::{Extension, Path, Query, State},
    http::StatusCode,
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
}
async fn list_external_lists(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<ExternalListListResponse>> {
    require_admin(&auth)?;
    Ok(Json(admin::list_external_lists(&state).await?))
}
async fn create_external_list(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<CreateExternalListRequest>,
) -> ApiResult<Json<ExternalListDto>> {
    require_admin(&auth)?;
    Ok(Json(admin::create_external_list(&state, body).await?))
}
async fn update_external_list(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id_str): Path<String>,
    Json(body): Json<UpdateExternalListRequest>,
) -> ApiResult<Json<ExternalListDto>> {
    require_admin(&auth)?;
    Ok(Json(
        admin::update_external_list(&state, id_str, body).await?,
    ))
}
async fn delete_external_list(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id_str): Path<String>,
    Query(q): Query<DeleteExternalListQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    admin::delete_external_list(&state, id_str, q.delete_target.unwrap_or(true)).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn sync_external_list_handler(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id_str): Path<String>,
) -> ApiResult<Json<ExternalListSyncResponse>> {
    require_admin(&auth)?;
    Ok(Json(
        admin::sync_external_list_handler(&state, id_str).await?,
    ))
}
async fn get_external_list_presets(
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<ExternalListPresetsResponse>> {
    require_admin(&auth)?;
    Ok(Json(admin::get_external_list_presets()?))
}

use emby_dto::admin::{
    CreateExternalListRequest, ExternalListDto, ExternalListListResponse,
    ExternalListPresetsResponse, ExternalListSyncResponse, UpdateExternalListRequest,
};
