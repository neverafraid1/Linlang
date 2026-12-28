use crate::{
    ApiError, ApiResult,
    artwork::{ImageQuery, StoredImageOutcome, serve_person_image, serve_stored_image_row},
    middleware::auth::AuthenticatedUser,
    state::ApiState,
};
use axum::{
    Json, Router,
    body::Body,
    extract::{Extension, Path, Query, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use emby_app::browse::{
    Browse,
    taxonomy::{self, TaxonomyQuery},
};
pub fn router() -> Router<ApiState> {
    Router::new()
        .route("/Genres", get(list_genres))
        .route("/Genres/{name}", get(get_genre))
        .route(
            "/Genres/{name}/Images/{image_type}",
            get(get_genre_image).head(get_genre_image),
        )
        .route(
            "/Genres/{name}/Images/{image_type}/{index}",
            get(get_genre_image_by_index).head(get_genre_image_by_index),
        )
        .route("/Persons", get(list_persons))
        .route("/Persons/{name}", get(get_person))
        .route(
            "/Persons/{name}/Images/{image_type}",
            get(get_person_image).head(get_person_image),
        )
        .route(
            "/Persons/{name}/Images/{image_type}/{index}",
            get(get_person_image_by_index).head(get_person_image_by_index),
        )
        .route("/Studios", get(list_studios))
        .route("/Studios/{name}", get(get_studio))
        .route(
            "/Studios/{name}/Images/{image_type}",
            get(studio_image_not_found).head(studio_image_not_found),
        )
        .route(
            "/Studios/{name}/Images/{image_type}/{index}",
            get(studio_image_not_found).head(studio_image_not_found),
        )
        .route("/OfficialRatings", get(list_official_ratings))
}

async fn get_genre_image(
    method: Method,
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((name, image_type)): Path<(String, String)>,
    Query(q): Query<ImageQuery>,
    headers: HeaderMap,
) -> Response {
    serve_genre_image(
        &state,
        &auth,
        &name,
        &image_type,
        0,
        method != Method::HEAD,
        q,
        &headers,
    )
    .await
}

async fn get_genre_image_by_index(
    method: Method,
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((name, image_type, index)): Path<(String, String, i32)>,
    Query(q): Query<ImageQuery>,
    headers: HeaderMap,
) -> Response {
    serve_genre_image(
        &state,
        &auth,
        &name,
        &image_type,
        index,
        method != Method::HEAD,
        q,
        &headers,
    )
    .await
}

async fn get_person_image(
    method: Method,
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((name, image_type)): Path<(String, String)>,
    Query(q): Query<ImageQuery>,
    headers: HeaderMap,
) -> Response {
    if !image_type.eq_ignore_ascii_case("Primary") {
        return StatusCode::NOT_FOUND.into_response();
    }
    serve_person_image(
        &state,
        auth.user_id,
        &name,
        method != Method::HEAD,
        &q.normalized(),
        &headers,
    )
    .await
}

async fn get_person_image_by_index(
    method: Method,
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((name, image_type, index)): Path<(String, String, i32)>,
    Query(q): Query<ImageQuery>,
    headers: HeaderMap,
) -> Response {
    if index != 0 || !image_type.eq_ignore_ascii_case("Primary") {
        return StatusCode::NOT_FOUND.into_response();
    }
    serve_person_image(
        &state,
        auth.user_id,
        &name,
        method != Method::HEAD,
        &q.normalized(),
        &headers,
    )
    .await
}

async fn studio_image_not_found(Extension(_auth): Extension<AuthenticatedUser>) -> Response {
    StatusCode::NOT_FOUND.into_response()
}

#[allow(clippy::too_many_arguments)]
async fn serve_genre_image(
    state: &ApiState,
    auth: &AuthenticatedUser,
    name: &str,
    image_type: &str,
    index: i32,
    include_body: bool,
    q: ImageQuery,
    request_headers: &HeaderMap,
) -> Response {
    let q = q.normalized();
    if !known_image_type(image_type) {
        return ApiError::PlainText {
            status: StatusCode::BAD_REQUEST,
            message: format!("Requested value '{image_type}' was not found."),
        }
        .into_response();
    }
    let image_type = emby_app::image_store::canonical_image_type(image_type);

    let genre_id = match taxonomy::visible_genre_id(&state.browse, auth, name).await {
        Ok(genre) => genre,
        Err(error) => return ApiError::from(error).into_response(),
    };
    let row = match emby_db::repo::images::get_owner_image(
        &state.db,
        "Genre",
        genre_id,
        &image_type,
        index,
    )
    .await
    {
        Ok(row) => row,
        Err(error) => return crate::ApiError::from(error).into_response(),
    };
    let Some(img) = row else {
        return missing_genre_image_response(name, &image_type, include_body);
    };
    if let StoredImageOutcome::Served(response) =
        serve_stored_image_row(state, auth.user_id, &img, &q, request_headers, include_body).await
    {
        return response;
    }

    // An upload can reuse both the slot and the row ID. Only prune the exact
    // path observed missing, and leave any replacement's metadata untouched.
    match emby_db::repo::images::delete_missing_file_record(
        &state.db, img.id, &img.path, "Genre", genre_id,
    )
    .await
    {
        Ok(true) => state.media_cache.invalidate_media_read_cache().await,
        Ok(false) => {}
        Err(error) => {
            tracing::warn!(
                genre_id = genre_id,
                image_id = img.id,
                %error,
                "Cannot remove stale genre image row"
            );
        }
    }
    missing_genre_image_response(name, &image_type, include_body)
}

fn known_image_type(image_type: &str) -> bool {
    matches!(
        image_type.to_ascii_lowercase().as_str(),
        "primary"
            | "art"
            | "backdrop"
            | "banner"
            | "box"
            | "boxrear"
            | "chapter"
            | "disc"
            | "logo"
            | "menu"
            | "profile"
            | "screenshot"
            | "thumb"
    )
}

fn missing_genre_image_response(name: &str, image_type: &str, include_body: bool) -> Response {
    let message = format!("{name} does not have an image of type {image_type}");
    let builder = Response::builder()
        .status(StatusCode::NOT_FOUND)
        .header(header::CONTENT_TYPE, "text/plain")
        .header(header::CONTENT_LENGTH, message.len().to_string());
    if include_body {
        builder
            .body(Body::from(message))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    } else {
        builder
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    }
}

async fn list_genres(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<TaxonomyQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(taxonomy::list_genres(state, auth, q).await?))
}

async fn get_genre(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(name): Path<String>,
    Query(q): Query<TaxonomyQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(taxonomy::get_genre(state, auth, name, q).await?))
}

async fn list_persons(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<TaxonomyQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(taxonomy::list_persons(state, auth, q).await?))
}

async fn get_person(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(name): Path<String>,
    Query(q): Query<TaxonomyQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(taxonomy::get_person(state, auth, name, q).await?))
}

async fn list_studios(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<TaxonomyQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(taxonomy::list_studios(state, auth, q).await?))
}

async fn get_studio(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(name): Path<String>,
    Query(q): Query<TaxonomyQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(taxonomy::get_studio(state, auth, name, q).await?))
}

async fn list_official_ratings(
    State(state): State<Browse>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<TaxonomyQuery>,
) -> ApiResult<impl IntoResponse> {
    Ok(Json(taxonomy::list_official_ratings(state, auth, q).await?))
}
