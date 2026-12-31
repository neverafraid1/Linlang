use super::*;
use crate::artwork::{
    ImageQuery, image_cache_control_for_query, image_response_builder,
    not_modified_image_response_with_cache_control,
};

/// GET/HEAD /Users/{user_id}/Images/{image_type} — 获取用户头像
pub(super) async fn get_user_image(
    method: axum::http::Method,
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, image_type)): Path<(String, String)>,
    Query(query): Query<ImageQuery>,
    headers: HeaderMap,
) -> axum::response::Response {
    serve_user_image(
        &state,
        &auth,
        &user_id_str,
        &image_type,
        0,
        &query,
        &headers,
        method != axum::http::Method::HEAD,
    )
    .await
}

pub(super) async fn get_user_image_by_index(
    method: axum::http::Method,
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, image_type, index)): Path<(String, String, i32)>,
    Query(query): Query<ImageQuery>,
    headers: HeaderMap,
) -> axum::response::Response {
    serve_user_image(
        &state,
        &auth,
        &user_id_str,
        &image_type,
        index,
        &query,
        &headers,
        method != axum::http::Method::HEAD,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn serve_user_image(
    state: &Users,
    auth: &AuthenticatedUser,
    user_id_str: &str,
    image_type: &str,
    index: i32,
    query: &ImageQuery,
    headers: &HeaderMap,
    include_body: bool,
) -> axum::response::Response {
    let uid = match Uuid::parse_str(user_id_str) {
        Ok(u) => u,
        Err(_) => return (StatusCode::BAD_REQUEST, "Invalid user ID").into_response(),
    };
    if let Err(error) = require_user_scope(auth, uid, "access") {
        return error.into_response();
    }
    let (user_name, row) = match users::avatar(state, uid, image_type, index).await {
        Ok(Some(data)) => data,
        Ok(None) => return user_image_not_found_response(user_id_str, image_type),
        Err(error) => return ApiError::from(error).into_response(),
    };
    let missing = || user_image_not_found_response(&user_name, image_type);
    let Some(img) = row else { return missing() };
    // GET and HEAD must resolve the same file, including after it disappears.
    let open = async {
        let file = tokio::fs::File::open(&img.path).await?;
        let meta = file.metadata().await?;
        Ok::<_, std::io::Error>((file, meta))
    };
    let (file, meta) = match open.await {
        Ok((file, meta)) if meta.is_file() => (file, meta),
        Ok(_) => return missing(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return missing(),
        Err(error) => {
            tracing::warn!(path = %img.path, %error, "User image open I/O error");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "User image temporarily unavailable",
            )
                .into_response();
        }
    };
    let cache_control = image_cache_control_for_query(query, &img.tag);
    if let Some(response) =
        not_modified_image_response_with_cache_control(headers, &img.tag, cache_control)
    {
        return response;
    }
    let mime = img
        .format
        .as_deref()
        .map(emby_app::artwork::format_to_mime)
        .unwrap_or("image/jpeg");
    let body = if include_body {
        Body::from_stream(ReaderStream::new(file))
    } else {
        Body::empty()
    };
    image_response_builder(mime, &img.tag, cache_control, Some(meta.len()))
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

pub(super) fn user_image_not_found_response(
    user_name: &str,
    image_type: &str,
) -> axum::response::Response {
    (
        StatusCode::NOT_FOUND,
        [(header::CONTENT_TYPE, "text/plain")],
        format!("{user_name} does not have an image of type {image_type}"),
    )
        .into_response()
}

/// POST /Users/{user_id}/Images/{image_type} — 上传用户头像
pub(super) async fn upload_user_image(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, image_type)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    save_user_image(&state, &auth, &user_id_str, &image_type, 0).await
}

pub(super) async fn upload_user_image_by_index(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, image_type, index)): Path<(String, String, i32)>,
) -> ApiResult<impl IntoResponse> {
    save_user_image(&state, &auth, &user_id_str, &image_type, index).await
}

pub(super) async fn save_user_image(
    state: &Users,
    auth: &AuthenticatedUser,
    user_id_str: &str,
    image_type: &str,
    index: i32,
) -> ApiResult<StatusCode> {
    let uid = parse_user_uuid(user_id_str)?;
    if !auth.is_admin && auth.user_id != uid {
        return Err(ApiError::Forbidden(
            "Cannot upload another user's image".into(),
        ));
    }
    state
        .accounts
        .user_name(uid)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("User {user_id_str} not found")))?;
    // Emby 4.9 accepts this compatibility upload but does not expose a user image
    // through the corresponding GET route, including for the user's own session.
    let _ = (state, image_type, index);

    Ok(StatusCode::NO_CONTENT)
}

/// DELETE /Users/{user_id}/Images/{image_type} — 删除用户头像
pub(super) async fn delete_user_image(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, image_type)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    delete_user_image_inner(&state, &auth, &user_id_str, &image_type, None).await
}

pub(super) async fn delete_user_image_by_index(
    State(state): State<Users>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, image_type, index)): Path<(String, String, i32)>,
) -> ApiResult<impl IntoResponse> {
    delete_user_image_inner(&state, &auth, &user_id_str, &image_type, Some(index)).await
}

pub(super) async fn delete_user_image_inner(
    state: &Users,
    auth: &AuthenticatedUser,
    user_id_str: &str,
    image_type: &str,
    index: Option<i32>,
) -> ApiResult<StatusCode> {
    let uid = parse_user_uuid(user_id_str)?;
    if !auth.is_admin && auth.user_id != uid {
        return Err(ApiError::Forbidden(
            "Cannot delete another user's image".into(),
        ));
    }
    users::delete_avatar(state, uid, image_type, index).await?;
    Ok(StatusCode::NO_CONTENT)
}
