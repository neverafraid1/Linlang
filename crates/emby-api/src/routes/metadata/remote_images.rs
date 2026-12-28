use super::*;

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct RemoteImagesQuery {
    // The OpenAPI contract and reference server use `Type`. `ImageType` is
    // accepted by a few older clients but is deliberately ignored by Emby.
    #[serde(rename = "Type")]
    pub(super) image_type: Option<String>,
    #[serde(deserialize_with = "crate::query::empty_i32_as_none")]
    pub(super) start_index: Option<i32>,
    #[serde(deserialize_with = "crate::query::empty_i32_as_none")]
    pub(super) limit: Option<i32>,
    pub(super) provider_name: Option<String>,
    #[allow(dead_code)]
    pub(super) include_all_languages: Option<bool>,
}

pub(super) async fn get_remote_images(
    State(state): State<Metadata>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<RemoteImagesQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;

    let resource = require_metadata_read_resource(&state, &auth, &id).await?;
    let filter = manual::RemoteImagesFilter {
        image_type: q.image_type,
        provider_name: q.provider_name,
        start_index: q.start_index,
        limit: q.limit,
    };
    Ok(Json(manual::images(state, resource, filter).await?))
}
pub(super) async fn get_remote_image_providers(
    State(state): State<Metadata>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    let resource = match require_metadata_read_resource(&state, &auth, &id).await {
        Ok(resource) => resource,
        Err(ApiError::NotFound(_)) => return Err(emby_object_ref_error()),
        Err(error) => return Err(error),
    };
    Ok(Json(manual::providers(&state, resource).await?))
}
pub(super) async fn download_remote_image(
    State(state): State<Metadata>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(query): Query<DownloadRemoteImageQuery>,
    body: Option<Json<Value>>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let item_id = parse_metadata_download_resource_id(&id)?;

    let body = body.map(|Json(value)| value).unwrap_or_default();
    let url = query
        .image_url
        .or_else(|| {
            body.get("ImageUrl")
                .or_else(|| body.get("Url"))
                .or_else(|| body.get("url"))
                .and_then(|value| value.as_str())
                .map(str::to_owned)
        })
        .or(query.url)
        .filter(|url| !url.trim().is_empty());
    let image_type = query
        .image_type
        .or_else(|| {
            body.get("Type")
                .or_else(|| body.get("ImageType"))
                .and_then(|value| value.as_str())
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "Primary".to_string());

    match manual::download(state, item_id, url, image_type, query.wait).await? {
        manual::DownloadOutcome::Missing => Err(metadata_requested_item_not_found_error()),
        manual::DownloadOutcome::Busy if query.wait => Err(ApiError::PlainText {
            status: StatusCode::CONFLICT,
            message: "该图片正在下载，请稍后重试".into(),
        }),
        _ => Ok(StatusCode::NO_CONTENT),
    }
}
#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct DownloadRemoteImageQuery {
    pub(super) wait: bool,
    pub(super) image_url: Option<String>,
    #[serde(rename = "Type")]
    pub(super) image_type: Option<String>,
    #[allow(dead_code)]
    pub(super) provider_name: Option<String>,
    pub(super) url: Option<String>,
}
