use std::net::SocketAddr;

use crate::{ApiResult, access::browse_for_request, middleware::auth::AuthenticatedUser};
use axum::http::{HeaderMap, header};
use axum::{
    Json, Router,
    extract::{ConnectInfo, Extension, Path, Query, RawQuery, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use emby_app::browse::{
    Browse,
    discovery::{self, BrowseQuery},
};
use serde_json::json;
pub fn router(previews: emby_app::bif::PreviewAssets) -> Router<Browse> {
    Router::new()
        .route("/Movies/Recommendations", get(get_movie_recommendations))
        .route("/Shows/NextUp", get(get_next_up))
        .route("/Shows/Missing", get(get_missing_episodes))
        .route("/Shows/Upcoming", get(get_upcoming))
        .route("/Shows/{id}/Seasons", get(get_seasons))
        .route("/Shows/{id}/Episodes", get(get_episodes))
        .route("/Shows/{id}/Similar", get(get_similar_items))
        .route("/Movies/{id}/Similar", get(get_similar_items))
        .route("/Trailers/{id}/Similar", get(get_similar_items))
        // Items 扩展
        .route("/Items/{id}/Ancestors", get(get_item_ancestors))
        .route("/Items/{id}/Similar", get(get_similar_items))
        .route("/Items/{id}/Tags/Add", post(add_item_tags))
        .route("/Items/{id}/Tags/Delete", post(delete_item_tags))
        .route("/Items/{id}/ThemeMedia", get(get_theme_media))
        .route("/Items/{id}/ThemeVideos", get(get_theme_items))
        .route("/Items/{id}/ThemeSongs", get(get_theme_items))
        .route(
            "/Items/{id}/ThumbnailSet",
            get(get_thumbnail_set).with_state(previews),
        )
        .route(
            "/Videos/{id}/AdditionalParts",
            get(get_video_additional_parts),
        )
}

/// GET /Items/{id}/ThumbnailSet — returns cached seek thumbnail metadata.
async fn get_thumbnail_set(
    State(state): State<emby_app::bif::PreviewAssets>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    RawQuery(raw_query): RawQuery,
) -> Response {
    let width = match crate::query::parse_emby_optional_i32_query_parameter(
        raw_query.as_deref(),
        "Width",
    ) {
        Ok(width) => width,
        Err(error) => return error.into_response(),
    };
    let item = match emby_app::bif::accessible_bif_item(&state, auth.user_id, &id).await {
        Ok(Some(item)) => item,
        Ok(None) => return Json(json!({ "Thumbnails": [] })).into_response(),
        Err(error) => return crate::ApiError::from(error).into_response(),
    };
    let thumbnails: Vec<_> = emby_app::bif::cached_bif_asset(&state, &item, width)
        .await
        .into_iter()
        .flat_map(|asset| asset.manifest.thumbnails)
        .map(|frame| {
            json!({
                "PositionTicks": frame.position_ticks,
                "ImageTag": frame.image_tag,
            })
        })
        .collect();
    Json(json!({ "Thumbnails": thumbnails })).into_response()
}

async fn get_item_ancestors(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<BrowseQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(
        discovery::get_item_ancestors(state, auth, id, q).await?,
    ))
}

async fn get_video_additional_parts(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<BrowseQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(
        discovery::get_video_additional_parts(state, auth, id, q).await?,
    ))
}

async fn get_similar_items(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<BrowseQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(
        discovery::get_similar_items(state, auth, id, q).await?,
    ))
}

async fn add_item_tags(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> ApiResult<impl IntoResponse> {
    discovery::update_item_tags(state, auth, id, discovery::TagAction::Add, body).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_item_tags(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> ApiResult<impl IntoResponse> {
    discovery::update_item_tags(state, auth, id, discovery::TagAction::Delete, body).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_theme_media(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<BrowseQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(discovery::get_theme_media(state, auth, id, q).await?))
}

async fn get_theme_items(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<BrowseQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(discovery::get_theme_items(state, auth, id, q).await?))
}

async fn get_next_up(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<BrowseQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(discovery::get_next_up(state, auth, q).await?))
}

async fn get_missing_episodes(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<BrowseQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(discovery::get_missing_episodes(state, auth, q).await?))
}

async fn get_upcoming(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<BrowseQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(discovery::get_upcoming(state, auth, q).await?))
}

async fn get_seasons(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<BrowseQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(discovery::get_seasons(state, auth, id, q).await?))
}

async fn get_episodes(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<BrowseQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok((
        [(header::CONTENT_TYPE, "application/json")],
        discovery::get_episodes(state, auth, id, q).await?,
    ))
}

async fn get_movie_recommendations(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<BrowseQuery>,
    headers: HeaderMap,
    connect_info: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> ApiResult<impl IntoResponse> {
    let state = browse_for_request(state, &headers, connect_info).await?;
    Ok(Json(
        discovery::get_movie_recommendations(state, auth, q).await?,
    ))
}
