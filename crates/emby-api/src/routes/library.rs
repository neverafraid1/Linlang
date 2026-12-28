//! Emby library administration endpoints.
use crate::{access::require_admin, error::ApiResult, middleware::auth::AuthenticatedUser};
use axum::{
    Json, Router,
    extract::{Extension, Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use emby_app::library_admin::{
    LibraryAdmin,
    folders::{
        self, CreateVirtualFolderQuery, DeleteVirtualFolderQuery, RefreshLibraryQuery,
        RemovePathQuery,
    },
};
use serde_json::Value;
pub fn router() -> Router<LibraryAdmin> {
    Router::new()
        .route("/Library/Refresh", post(refresh_library))
        .route("/Library/Media/Updated", post(media_updated))
        .route("/Library/MediaFolders", get(get_media_folders))
        .route("/Library/PhysicalPaths", get(get_physical_paths))
        .route(
            "/Library/SelectableMediaFolders",
            get(get_selectable_folders),
        )
        .route("/Library/Movies/Added", post(media_updated))
        .route("/Library/Series/Added", post(media_updated))
        .route("/Library/Movies/Updated", post(media_updated))
        .route("/Library/Series/Updated", post(media_updated))
        .route("/Library/VirtualFolders/Query", get(query_virtual_folders))
        .route(
            "/Library/VirtualFolders",
            get(get_virtual_folders)
                .post(create_virtual_folder)
                .delete(delete_virtual_folder),
        )
        .route(
            "/Library/VirtualFolders/Delete",
            post(delete_virtual_folder),
        )
        .route("/Library/VirtualFolders/Name", post(rename_virtual_folder))
        .route(
            "/Library/VirtualFolders/Paths",
            post(add_virtual_folder_path).delete(remove_virtual_folder_path),
        )
        .route(
            "/Library/VirtualFolders/Paths/Update",
            post(update_virtual_folder_path),
        )
        .route(
            "/Library/VirtualFolders/Paths/Delete",
            post(remove_virtual_folder_path_post),
        )
        .route(
            "/Library/VirtualFolders/LibraryOptions",
            post(update_library_options),
        )
}
async fn refresh_library(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(query): Query<RefreshLibraryQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    folders::refresh_library(&state, query).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn media_updated(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    folders::media_updated(&state, auth.user_id, body).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn get_media_folders(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(
        folders::get_media_folders(&state, auth.user_id).await?,
    ))
}
async fn get_physical_paths(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    Ok(Json(folders::get_physical_paths(&state).await?))
}
async fn get_selectable_folders(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    Ok(Json(folders::get_selectable_folders(&state).await?))
}
async fn get_virtual_folders(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    Ok(Json(folders::get_virtual_folders(&state).await?))
}
async fn query_virtual_folders(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    Ok(Json(folders::query_virtual_folders(&state).await?))
}
async fn create_virtual_folder(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<CreateVirtualFolderQuery>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    folders::create_virtual_folder(&state, q, body).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn delete_virtual_folder(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<DeleteVirtualFolderQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    folders::delete_virtual_folder(&state, q).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn rename_virtual_folder(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    folders::rename_virtual_folder(&state, body).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn add_virtual_folder_path(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    folders::add_virtual_folder_path(&state, body).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn remove_virtual_folder_path(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<RemovePathQuery>,
    body: Option<Json<Value>>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    folders::remove_virtual_folder_path(&state, q, body.map(|Json(value)| value)).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn update_virtual_folder_path(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    folders::update_virtual_folder_path(&state, body).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn update_library_options(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    folders::update_library_options(&state, body).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn remove_virtual_folder_path_post(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    folders::remove_virtual_folder_path(&state, RemovePathQuery::default(), Some(body)).await?;
    Ok(StatusCode::NO_CONTENT)
}
