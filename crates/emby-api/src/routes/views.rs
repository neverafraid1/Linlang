use std::net::SocketAddr;

use crate::{ApiResult, access::browse_for_request, middleware::auth::AuthenticatedUser};
use axum::{
    Json, Router,
    extract::{ConnectInfo, Extension, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::get,
};
use emby_app::browse::{
    Browse,
    views::{self, LibraryDisplayPreferencesBody, SectionItemsQuery, SuggestionsQuery, ViewsQuery},
};
pub fn router() -> Router<Browse> {
    Router::new()
        .route("/Users/{user_id}/Views", get(get_user_views))
        .route(
            "/Users/{user_id}/Views/DisplayPreferences",
            get(get_library_display_preferences).post(update_library_display_preferences),
        )
        .route("/Users/{user_id}/HomeSections", get(get_home_sections))
        .route(
            "/Users/{user_id}/Sections/{section_id}/Items",
            get(get_section_items),
        )
        .route("/Users/{user_id}/Suggestions", get(get_user_suggestions))
}

async fn get_user_views(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id_str): Path<String>,
    Query(q): Query<ViewsQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(
        views::get_user_views(state, auth, user_id_str, q).await?,
    ))
}

async fn get_library_display_preferences(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id_str): Path<String>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(
        views::get_library_display_preferences(state, auth, user_id_str).await?,
    ))
}

async fn update_library_display_preferences(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id_str): Path<String>,
    Json(body): Json<LibraryDisplayPreferencesBody>,
) -> ApiResult<impl IntoResponse> {
    views::update_library_display_preferences(state, auth, user_id_str, body).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_home_sections(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id_str): Path<String>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(
        views::get_home_sections(state, auth, user_id_str).await?,
    ))
}

async fn get_section_items(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, section_id)): Path<(String, String)>,
    Query(q): Query<SectionItemsQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(
        views::get_section_items(state, auth, (user_id_str, section_id), q).await?,
    ))
}

async fn get_user_suggestions(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(user_id_str): Path<String>,
    Query(q): Query<SuggestionsQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(
        views::get_user_suggestions(state, auth, user_id_str, q).await?,
    ))
}
