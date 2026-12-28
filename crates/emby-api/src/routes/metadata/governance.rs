use super::*;
use emby_dto::admin::{
    MetadataIssuePage, MetadataIssueQuery, MetadataRetryRequest, MetadataRetryResult,
};
pub(super) async fn list_metadata_issues(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<MetadataIssueQuery>,
) -> ApiResult<Json<MetadataIssuePage>> {
    require_admin(&auth)?;

    Ok(Json(
        emby_app::metadata::issues(&state.scraping(), q, state.search_sort_flags().await).await?,
    ))
}
pub(super) async fn retry_failed(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(query): Query<MetadataRetryRequest>,
    body: Option<Json<MetadataRetryRequest>>,
) -> ApiResult<Json<MetadataRetryResult>> {
    require_admin(&auth)?;
    let request = body.map(|Json(value)| value).unwrap_or_default();

    Ok(Json(
        emby_app::metadata::retry_failed(&state.scraping(), query, request).await?,
    ))
}
