use crate::{
    ApiError, ApiResult,
    artwork::{ImageQuery, StoredImageOutcome, serve_person_image, serve_stored_image_row},
    middleware::auth::AuthenticatedUser,
    state::ArtworkRoutes,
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
pub(crate) fn router() -> Router<ArtworkRoutes> {
    Router::new()
        .route("/Genres", get(list_genres))
        .route("/Genres/{name}", get(get_genre))
        .route(
            "/Genres/{name}/Images/{image_type}",
            get(get_genre_image).head(get_genre_image),
        )
        .route(
            "/Genres/{name}/Images/{image_type}/{index}",
            get(get_genre_image).head(get_genre_image),
        )
        .route("/Persons", get(list_persons))
        .route("/Persons/{name}", get(get_person))
        .route(
            "/Persons/{name}/Images/{image_type}",
            get(get_person_image).head(get_person_image),
        )
        .route(
            "/Persons/{name}/Images/{image_type}/{index}",
            get(get_person_image).head(get_person_image),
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

#[derive(serde::Deserialize)]
struct TaxonomyImagePath {
    name: String,
    image_type: String,
    index: Option<i32>,
}

async fn get_person_image(
    method: Method,
    State(state): State<ArtworkRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(path): Path<TaxonomyImagePath>,
    Query(q): Query<ImageQuery>,
    Query(scope): Query<TaxonomyQuery>,
    headers: HeaderMap,
) -> Response {
    if path.index.is_some_and(|i| i != 0) || !path.image_type.eq_ignore_ascii_case("Primary") {
        return StatusCode::NOT_FOUND.into_response();
    }
    let person = match taxonomy::visible_person(&state.browse, &auth, &path.name, &scope).await {
        Ok(person) => person,
        Err(emby_app::AppError::MissingObject) => {
            return (StatusCode::NOT_FOUND, "Image not found").into_response();
        }
        Err(error) => return ApiError::from(error).into_response(),
    };
    serve_person_image(
        &state,
        person.user_id,
        auth.principal(),
        person.record,
        method != Method::HEAD,
        &q.normalized(),
        &headers,
    )
    .await
}

async fn studio_image_not_found(Extension(_auth): Extension<AuthenticatedUser>) -> Response {
    StatusCode::NOT_FOUND.into_response()
}

async fn get_genre_image(
    method: Method,
    State(state): State<ArtworkRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(path): Path<TaxonomyImagePath>,
    Query(q): Query<ImageQuery>,
    Query(scope): Query<TaxonomyQuery>,
    headers: HeaderMap,
) -> Response {
    let name = path.name.as_str();
    let image_type = path.image_type.as_str();
    let index = path.index.unwrap_or(0);
    let include_body = method != Method::HEAD;
    let q = q.normalized();
    if !known_image_type(image_type) {
        return ApiError::PlainText {
            status: StatusCode::BAD_REQUEST,
            message: format!("Requested value '{image_type}' was not found."),
        }
        .into_response();
    }
    let image_type = emby_app::image_store::canonical_image_type(image_type);

    let genre_id = match taxonomy::visible_genre_id(&state.browse, &auth, name, &scope).await {
        Ok(genre) => genre,
        Err(error) => return ApiError::from(error).into_response(),
    };
    let owner = emby_app::artwork::assets::ImageOwner {
        storage_type: "Genre",
        storage_id: genre_id,
    };
    let row = match state.assets.owner_image(owner, &image_type, index).await {
        Ok(row) => row,
        Err(error) => return crate::ApiError::from(error).into_response(),
    };
    let Some(img) = row else {
        return missing_genre_image_response(name, &image_type, include_body);
    };
    if let StoredImageOutcome::Served(response) =
        serve_stored_image_row(&state, auth.user_id, &img, &q, &headers, include_body).await
    {
        return response;
    }

    // An upload can reuse both the slot and the row ID. Only prune the exact
    // path observed missing, and leave any replacement's metadata untouched.
    // Never mutate persisted metadata from unauthenticated image reads.
    if !auth.is_anonymous_image() {
        state.assets.prune_missing(owner, &[img]).await;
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
