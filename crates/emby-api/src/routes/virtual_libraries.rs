//! Admin CRUD, preview, templates, and shared query evaluation for dynamic
//! virtual smart libraries (`/Linlang/VirtualLibraries/*`).
use crate::{access::require_admin, error::ApiResult, middleware::auth::AuthenticatedUser};
use axum::{
    Json, Router,
    extract::{Extension, Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post, put},
};
use emby_app::library_admin::{LibraryAdmin, virtual_libraries as admin};
pub fn router() -> Router<LibraryAdmin> {
    Router::new()
        .route(
            "/Linlang/VirtualLibraries",
            get(list_virtual_libraries).post(create_virtual_library),
        )
        .route(
            "/Linlang/VirtualLibraries/Preview",
            post(preview_virtual_library),
        )
        .route(
            "/Linlang/VirtualLibraries/Templates",
            get(get_virtual_library_templates),
        )
        .route(
            "/Linlang/VirtualLibraries/{id}",
            put(update_virtual_library).delete(delete_virtual_library),
        )
        .route(
            "/Linlang/VirtualLibraries/{id}/Sync",
            post(sync_smart_collection_handler),
        )
}
async fn list_virtual_libraries(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<VirtualLibraryListResponse>> {
    require_admin(&auth)?;
    Ok(Json(admin::list_virtual_libraries(&state).await?))
}
async fn create_virtual_library(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<UpsertVirtualLibraryRequest>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let (output_mode, dto) = admin::create_virtual_library(&state, body).await?;
    let status = match output_mode {
        VirtualOutputModeDto::VirtualLibrary => StatusCode::OK,
        VirtualOutputModeDto::Collection => StatusCode::CREATED,
    };
    Ok((status, Json(dto)))
}
async fn update_virtual_library(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id_str): Path<String>,
    Json(body): Json<UpsertVirtualLibraryRequest>,
) -> ApiResult<Json<VirtualLibraryDto>> {
    require_admin(&auth)?;
    Ok(Json(
        admin::update_virtual_library(&state, id_str, body).await?,
    ))
}
async fn delete_virtual_library(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id_str): Path<String>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    admin::delete_virtual_library(&state, id_str).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn sync_smart_collection_handler(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id_str): Path<String>,
) -> ApiResult<Json<SmartCollectionSyncResponse>> {
    require_admin(&auth)?;
    Ok(Json(
        admin::sync_smart_collection_handler(&state, id_str).await?,
    ))
}
async fn get_virtual_library_templates(
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<Json<VirtualLibraryTemplatesResponse>> {
    require_admin(&auth)?;
    Ok(Json(admin::get_virtual_library_templates()?))
}
async fn preview_virtual_library(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<VirtualLibraryPreviewRequest>,
) -> ApiResult<Json<VirtualLibraryPreviewResponse>> {
    require_admin(&auth)?;
    Ok(Json(
        admin::preview_virtual_library(&state, auth.user_id, body).await?,
    ))
}

use emby_dto::admin::{
    SmartCollectionSyncResponse, UpsertVirtualLibraryRequest, VirtualLibraryDto,
    VirtualLibraryListResponse, VirtualLibraryPreviewRequest, VirtualLibraryPreviewResponse,
    VirtualLibraryTemplatesResponse, VirtualOutputModeDto,
};
