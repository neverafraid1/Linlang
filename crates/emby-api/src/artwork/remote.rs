use super::*;
use crate::access::require_admin;

fn broadcast_owner_image_change(state: &ApiState, id: &str, owner: ImageOwner) {
    if let Some(public_id) = parse_media_id(id).or_else(|| {
        (owner.storage_type != "Entity" && owner.storage_id > 3).then_some(owner.storage_id)
    }) {
        state.image_store().broadcast_image_change(public_id);
    }
}

async fn save_uploaded_image(
    state: &ApiState,
    auth: &AuthenticatedUser,
    id: &str,
    image_type: &str,
    index: Option<i32>,
    body: axum::body::Bytes,
) -> ApiResult<StatusCode> {
    require_admin(auth)?;
    let owner = resolve_image_owner_from_str(state, id).await?;
    let body = decode_uploaded_image_body(body)?;
    save_uploaded_image_bytes(
        state,
        owner.storage_type,
        owner.storage_id,
        image_type,
        index,
        body,
        None,
    )
    .await?;
    clear_taxonomy_auto_image(state, owner.storage_type, owner.storage_id, image_type).await?;
    broadcast_owner_image_change(state, id, owner);
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_owned_image(
    state: &ApiState,
    auth: &AuthenticatedUser,
    id: &str,
    image_type: &str,
    index: Option<i32>,
) -> ApiResult<StatusCode> {
    require_admin(auth)?;
    let owner = resolve_image_owner_from_str(state, id).await?;
    delete_image_rows(
        &state.image_store(),
        owner.storage_type,
        owner.storage_id,
        image_type,
        index,
    )
    .await?;
    clear_taxonomy_auto_image(state, owner.storage_type, owner.storage_id, image_type).await?;
    broadcast_owner_image_change(state, id, owner);
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn upload_image(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, image_type)): Path<(String, String)>,
    body: axum::body::Bytes,
) -> ApiResult<impl IntoResponse> {
    save_uploaded_image(&state, &auth, &id, &image_type, None, body).await
}

pub(crate) async fn upload_image_by_index(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, image_type, index)): Path<(String, String, i32)>,
    body: axum::body::Bytes,
) -> ApiResult<impl IntoResponse> {
    save_uploaded_image(&state, &auth, &id, &image_type, Some(index), body).await
}

pub(crate) async fn delete_image(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, image_type)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    delete_owned_image(&state, &auth, &id, &image_type, None).await
}

pub(crate) async fn delete_image_by_index(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, image_type, index)): Path<(String, String, i32)>,
) -> ApiResult<impl IntoResponse> {
    delete_owned_image(&state, &auth, &id, &image_type, Some(index)).await
}

pub(crate) async fn delete_image_post(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, image_type)): Path<(String, String)>,
    Query(q): Query<ImageDeleteQuery>,
) -> ApiResult<impl IntoResponse> {
    delete_owned_image(&state, &auth, &id, &image_type, q.index).await
}

pub(crate) async fn update_image_index(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, image_type, index)): Path<(String, String, i32)>,
    Query(q): Query<ImageIndexQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let request_id = parse_image_owner_id(&id)?;
    let owner = resolve_image_owner_result(&state, request_id).await?;
    let image_type = canonical_image_type(&image_type);
    let swapped = emby_db::repo::images::swap_owner_image_index(
        &state.db,
        owner.storage_type,
        owner.storage_id,
        &image_type,
        index,
        q.new_index,
    )
    .await?;
    if !swapped {
        return Err(ApiError::NotFound("Image not found".into()));
    }
    state.media_cache.invalidate_media_read_cache().await;
    broadcast_owner_image_change(&state, &id, owner);
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn update_image_from_url(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, image_type, index)): Path<(String, String, i32)>,
    Query(q): Query<ImageUrlQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let owner = resolve_image_owner_from_str(&state, &id).await?;
    save_remote_image(
        &state.images.remote,
        owner.storage_type,
        owner.storage_id,
        &image_type,
        Some(index),
        &q.url,
    )
    .await?;
    clear_taxonomy_auto_image(&state, owner.storage_type, owner.storage_id, &image_type).await?;
    broadcast_owner_image_change(&state, &id, owner);
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn clear_taxonomy_auto_image(
    state: &ApiState,
    owner_type: &str,
    owner_id: i64,
    image_type: &str,
) -> ApiResult<()> {
    if owner_type == "Genre" && image_type.eq_ignore_ascii_case("Primary") {
        emby_catalog::taxonomy::clear_genre_auto_primary(&state.db, owner_id).await?;
    }
    Ok(())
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
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::CONTENT_LENGTH, bytes.len().to_string())
        .body(Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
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
                return status.into_response();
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
    State(state): State<ApiState>,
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
