use super::*;
/// 手动触发单个媒体项的刮削
pub(super) async fn refresh_item_metadata(
    State(state): State<Metadata>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<RefreshQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let Some(item_id) = parse_metadata_read_resource_id(&id)? else {
        if q.probe_only {
            return Err(metadata_requested_item_not_found_error());
        }
        return Ok(StatusCode::NO_CONTENT);
    };

    manual::refresh(state, item_id, q).await?;
    Ok(StatusCode::NO_CONTENT)
}
#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct ResetMetadataQuery {
    pub(super) item_ids: Option<String>,
}

pub(super) async fn reset_item_metadata(
    State(state): State<Metadata>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<ResetMetadataQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let item_ids: Vec<i64> = q
        .item_ids
        .as_deref()
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(|id| id.parse::<i64>().map_err(|_| emby_guid_format_error()))
        .collect::<ApiResult<_>>()?;
    if item_ids.is_empty() {
        return Ok(StatusCode::NO_CONTENT);
    }

    manual::reset(&state, item_ids).await?;
    Ok(StatusCode::NO_CONTENT)
}
