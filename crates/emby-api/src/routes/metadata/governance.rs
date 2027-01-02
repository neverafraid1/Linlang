use super::*;
use emby_dto::admin::{
    MetadataIssuePage, MetadataIssueQuery, MetadataRetryRequest, MetadataRetryResult,
};
pub(super) async fn list_metadata_issues(
    State(state): State<Metadata>,
    Query(q): Query<MetadataIssueQuery>,
) -> ApiResult<Json<MetadataIssuePage>> {
    Ok(Json(
        emby_app::metadata::issues(&state.service, q, state.search_sort_flags().await).await?,
    ))
}
pub(super) async fn retry_failed(
    State(state): State<Metadata>,
    Query(query): Query<MetadataRetryRequest>,
    body: Option<Json<MetadataRetryRequest>>,
) -> ApiResult<Json<MetadataRetryResult>> {
    let request = body.map(|Json(value)| value).unwrap_or_default();

    Ok(Json(
        emby_app::metadata::retry_failed(&state.service, query, request).await?,
    ))
}
