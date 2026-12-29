use super::*;

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct UploadSubtitleRequest {
    language: Option<String>,
    format: Option<String>,
    is_forced: Option<bool>,
    is_hearing_impaired: Option<bool>,
    data: Option<String>,
    media_source_id: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct SubtitleSourceQuery {
    media_source_id: Option<String>,
}

fn decode_uploaded_subtitle(
    headers: &axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> ApiResult<(ManagedSubtitle, Option<String>)> {
    let json_upload = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("application/json"))
        || body.trim_ascii_start().starts_with(b"{");
    let (req, data) = if json_upload {
        use base64::Engine as _;
        let mut req: UploadSubtitleRequest = serde_json::from_slice(&body)
            .map_err(|_| ApiError::ValidationError("Invalid subtitle JSON".into()))?;
        let mut encoded = req
            .data
            .take()
            .ok_or_else(|| ApiError::ValidationError("Missing subtitle Data".into()))?;
        encoded.retain(|c| !c.is_whitespace());
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|error| {
                ApiError::ValidationError(format!("Invalid base64 subtitle Data: {error}"))
            })?;
        (req, axum::body::Bytes::from(bytes))
    } else {
        (UploadSubtitleRequest::default(), body)
    };
    let format = req.format.unwrap_or_else(|| "srt".into());
    let language = req
        .language
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("und")
        .to_owned();
    let subtitle = ManagedSubtitle {
        data,
        display_title: format!(
            "uploaded-{}.{format}",
            chrono::Utc::now().timestamp_millis()
        ),
        format,
        language,
        is_forced: req.is_forced.unwrap_or(false),
        is_hearing_impaired: req.is_hearing_impaired.unwrap_or(false),
    };
    Ok((subtitle, req.media_source_id))
}

pub(super) async fn upload_subtitle(
    State(state): State<SubtitleState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<SubtitleSourceQuery>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let item_id =
        parse_media_id(&id).ok_or_else(|| ApiError::ValidationError("Invalid item ID".into()))?;
    let (subtitle, source) = decode_uploaded_subtitle(&headers, body)?;
    if let (Some(query), Some(body)) = (&q.media_source_id, &source)
        && query != body
    {
        return Err(ApiError::ValidationError(
            "Conflicting MediaSourceId".into(),
        ));
    }
    let row = require_item_media_source_access(
        state.catalog_access(),
        auth.user_id,
        item_id,
        source.or(q.media_source_id).as_deref(),
    )
    .await
    .map_err(emby_app::AppError::from)?;
    let version_id = row.id;
    let (path, next_index) = save_managed_subtitle(&state, row, subtitle).await?;
    Ok(Json(json!({
        "Result": "Success",
        "ItemId": version_id.to_string(),
        "SubtitleStreamIndex": next_index,
        "Path": path.to_string_lossy(),
    })))
}

pub(super) async fn delete_subtitle(
    State(state): State<SubtitleState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, media_source_id, index)): Path<(String, String, i32)>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    delete_subtitle_stream(&state, auth.user_id, &id, Some(&media_source_id), index).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn delete_subtitle_by_index(
    State(state): State<SubtitleState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((id, index)): Path<(String, i32)>,
    Query(q): Query<SubtitleSourceQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    delete_subtitle_stream(
        &state,
        auth.user_id,
        &id,
        q.media_source_id.as_deref(),
        index,
    )
    .await?;
    Ok(StatusCode::NO_CONTENT)
}
