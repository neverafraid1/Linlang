use super::*;

pub(super) async fn search_remote_handler(
    State(state): State<Metadata>,
    Extension(auth): Extension<AuthenticatedUser>,
    Json(body): Json<Value>,
    item_type: &str,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    Ok(Json(manual::search_remote(state, body, item_type).await?))
}

pub(super) async fn search_empty(
    Extension(auth): Extension<AuthenticatedUser>,
    Json(_body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    Ok(Json(json!([])))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct RemoteSearchImageQuery {
    pub(super) image_url: Option<String>,
    #[allow(dead_code)]
    pub(super) provider_name: Option<String>,
}

pub(super) async fn get_remote_search_image(
    State(state): State<Metadata>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<RemoteSearchImageQuery>,
) -> Response {
    if let Err(error) = require_admin(&auth) {
        return error.into_response();
    }
    let url = match q.image_url {
        Some(url) if !url.trim().is_empty() => url,
        _ => return (StatusCode::BAD_REQUEST, "ImageUrl required").into_response(),
    };
    crate::artwork::proxy_remote_image_response(&state.remote, &url).await
}

pub(super) async fn apply_search_result(
    State(state): State<Metadata>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<ApplySearchQuery>,
    Json(body): Json<Value>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let item_id = parse_metadata_apply_resource_id(&id)?;
    let accepted =
        manual::apply(state, item_id, body, q.replace_all_images.unwrap_or(false)).await?;
    Ok(if accepted {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::CONFLICT
    })
}
#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct ApplySearchQuery {
    pub(super) replace_all_images: Option<bool>,
}
