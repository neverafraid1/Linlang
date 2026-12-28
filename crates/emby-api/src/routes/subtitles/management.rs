use super::*;

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct UploadSubtitleRequest {
    language: Option<String>,
    format: Option<String>,
    is_forced: Option<bool>,
    is_hearing_impaired: Option<bool>,
    data: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct SubtitleDeleteQuery {
    media_source_id: Option<String>,
}

fn decode_uploaded_subtitle(body: &[u8]) -> ApiResult<(Vec<u8>, String, String, bool, bool)> {
    // Emby/Jellyfin UploadSubtitle submits JSON `{ Language, Format, IsForced,
    // IsHearingImpaired, Data: "<base64>" }`. Also accept raw subtitle bytes
    // for simple curl/tool uploads.
    if let Ok(req) = serde_json::from_slice::<UploadSubtitleRequest>(body)
        && let Some(encoded) = req.data.as_deref()
    {
        use base64::Engine as _;
        let cleaned: String = encoded.chars().filter(|c| !c.is_whitespace()).collect();
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(cleaned)
            .map_err(|error| {
                ApiError::ValidationError(format!("Invalid base64 subtitle Data: {error}"))
            })?;
        let format = sanitize_subtitle_format(req.format.as_deref());
        let language = req
            .language
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .unwrap_or("und")
            .to_string();
        return Ok((
            bytes,
            format,
            language,
            req.is_forced.unwrap_or(false),
            req.is_hearing_impaired.unwrap_or(false),
        ));
    }
    Ok((body.to_vec(), "srt".into(), "und".into(), false, false))
}

pub(super) async fn upload_subtitle(
    State(state): State<SubtitleState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    body: axum::body::Bytes,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let item_id =
        parse_media_id(&id).ok_or_else(|| ApiError::ValidationError("Invalid item ID".into()))?;
    state.require_item(item_id, &id).await?;
    let (subtitle_bytes, format, language, is_forced, is_hearing_impaired) =
        decode_uploaded_subtitle(&body)?;
    let file_name = format!(
        "uploaded-{}.{format}",
        chrono::Utc::now().timestamp_millis()
    );
    let (path, next_index) = save_managed_subtitle(
        &state,
        item_id,
        ManagedSubtitle {
            data: subtitle_bytes.into(),
            display_title: file_name,
            format,
            language,
            is_forced,
            is_hearing_impaired,
        },
    )
    .await?;
    Ok(Json(json!({
        "Result": "Success",
        "ItemId": item_id.to_string(),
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
    Query(q): Query<SubtitleDeleteQuery>,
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
