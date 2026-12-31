use super::*;
use crate::access::{AdminUser, require_admin};

async fn save_uploaded_image(
    state: &ArtworkRoutes,
    _admin: &AdminUser,
    id: &str,
    image_type: &str,
    index: Option<i32>,
    body: axum::body::Bytes,
) -> ApiResult<StatusCode> {
    let body = decode_uploaded_image_body_async(body).await?;
    state
        .assets
        .change(
            id,
            image_type.to_owned(),
            ImageChange::Upload { index, body },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_owned_image(
    state: &ArtworkRoutes,
    auth: &AuthenticatedUser,
    id: &str,
    image_type: &str,
    index: Option<i32>,
) -> ApiResult<StatusCode> {
    require_admin(auth)?;
    state
        .assets
        .change(id, image_type.to_owned(), ImageChange::Delete { index })
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn upload_image(
    State(state): State<ArtworkRoutes>,
    admin: AdminUser,
    Path((id, image_type)): Path<(String, String)>,
    body: axum::body::Bytes,
) -> ApiResult<impl IntoResponse> {
    save_uploaded_image(&state, &admin, &id, &image_type, None, body).await
}

pub(crate) async fn upload_image_by_index(
    State(state): State<ArtworkRoutes>,
    admin: AdminUser,
    Path((id, image_type, index)): Path<(String, String, i32)>,
    body: axum::body::Bytes,
) -> ApiResult<impl IntoResponse> {
    save_uploaded_image(&state, &admin, &id, &image_type, Some(index), body).await
}

pub(crate) async fn delete_image(
    State(state): State<ArtworkRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, image_type)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    delete_owned_image(&state, &auth, &id, &image_type, None).await
}

pub(crate) async fn delete_image_by_index(
    State(state): State<ArtworkRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, image_type, index)): Path<(String, String, i32)>,
) -> ApiResult<impl IntoResponse> {
    delete_owned_image(&state, &auth, &id, &image_type, Some(index)).await
}

pub(crate) async fn delete_image_post(
    State(state): State<ArtworkRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, image_type)): Path<(String, String)>,
    Query(q): Query<ImageDeleteQuery>,
) -> ApiResult<impl IntoResponse> {
    delete_owned_image(&state, &auth, &id, &image_type, q.index).await
}

pub(crate) async fn update_image_index(
    State(state): State<ArtworkRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, image_type, index)): Path<(String, String, i32)>,
    Query(q): Query<ImageIndexQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    state
        .assets
        .change(
            &id,
            image_type,
            ImageChange::Reorder {
                from: index,
                to: q.new_index,
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn update_image_from_url(
    State(state): State<ArtworkRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, image_type, index)): Path<(String, String, i32)>,
    Query(q): Query<ImageUrlQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    state
        .assets
        .change(
            &id,
            image_type,
            ImageChange::Download {
                index: Some(index),
                url: q.url,
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(crate) struct RemoteImageQuery {
    pub(super) image_url: Option<String>,
}

/// Validate that a remote image proxy payload is a supported raster image
/// (rejecting HTML/SVG/active content) and build a safe response with sniffed
/// raster `Content-Type` and `X-Content-Type-Options: nosniff`.
pub(super) fn build_proxied_image_response(bytes: Vec<u8>) -> Response {
    if !has_image_signature(&bytes) {
        return ApiError::ValidationError("Remote resource is not a supported raster image".into())
            .into_response();
    }
    let content_type = format_to_mime(infer_image_format(&bytes));
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CACHE_CONTROL, IMAGE_CACHE_CONTROL_REVALIDATE)
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::CONTENT_LENGTH, bytes.len().to_string())
        .body(Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// Never forward upstream 401/403/407 verbatim as local authentication errors,
/// which would wrongly log out the Linlang client session.
pub(super) fn map_upstream_remote_image_error_status(status: StatusCode) -> Response {
    match status {
        StatusCode::UNAUTHORIZED
        | StatusCode::FORBIDDEN
        | StatusCode::PROXY_AUTHENTICATION_REQUIRED => {
            tracing::warn!(
                upstream_status = status.as_u16(),
                "Upstream remote image host rejected credentials; mapping to 502 Bad Gateway"
            );
            (
                StatusCode::BAD_GATEWAY,
                "Upstream image host rejected request",
            )
                .into_response()
        }
        other => other.into_response(),
    }
}

pub(crate) async fn proxy_remote_image_response(state: &RemoteImages, url: &str) -> Response {
    let _download_permit = match state.acquire_remote_image_download_permit().await {
        Ok(permit) => permit,
        Err(error) => return ApiError::from(error).into_response(),
    };
    match send_remote_image_request(state, reqwest::Method::GET, url).await {
        Ok(resp) => {
            let status =
                StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            if !status.is_success() {
                return map_upstream_remote_image_error_status(status);
            }
            let bytes = match read_remote_image_bytes(resp).await {
                Ok(bytes) => bytes,
                Err(error) => return ApiError::from(error).into_response(),
            };
            build_proxied_image_response(bytes)
        }
        Err(error @ emby_app::AppError::ValidationError(_)) => {
            ApiError::from(error).into_response()
        }
        Err(error) => {
            tracing::warn!(%error, "Failed to fetch remote image");
            (StatusCode::BAD_GATEWAY, "Failed to fetch remote image").into_response()
        }
    }
}

pub(crate) async fn get_remote_image(
    State(state): State<ArtworkRoutes>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<RemoteImageQuery>,
) -> Response {
    if let Err(error) = require_admin(&auth) {
        return error.into_response();
    }
    let url = match q.image_url {
        Some(u) if !u.trim().is_empty() => u,
        _ => return (StatusCode::BAD_REQUEST, "image_url required").into_response(),
    };
    proxy_remote_image_response(&state.images.remote, &url).await
}
