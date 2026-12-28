//! VideosService + HlsSegmentService route handlers.

use crate::error::{ApiError, ApiResult};
use axum::{
    Router,
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{delete, post},
};
use emby_app::library_admin::{
    LibraryAdmin,
    edits::{self, MergeOutcome},
};
use serde::Deserialize;

use crate::access::require_admin;
use crate::middleware::auth::AuthenticatedUser;
use emby_app::resource_ids::{is_well_formed_media_id, parse_media_id};

pub fn router() -> Router<LibraryAdmin> {
    Router::new()
        .route("/Videos/MergeVersions", post(merge_versions))
        .route(
            "/Videos/{id}/AlternateSources",
            delete(remove_alternate_sources),
        )
        .route(
            "/Videos/{id}/AlternateSources/Delete",
            post(remove_alternate_sources),
        )
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct MergeVersionsQuery {
    ids: Option<String>,
}

async fn merge_versions(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<MergeVersionsQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    let ids = parse_media_item_id_list(q.ids.as_deref())?;
    let message = match edits::merge(&state, ids).await? {
        MergeOutcome::Merged => return Ok(StatusCode::NO_CONTENT),
        MergeOutcome::TooFew => "Please supply at least two videos to merge.",
        MergeOutcome::Incompatible => "Versions must have the same library and media type.",
    };
    Err(ApiError::PlainText {
        status: StatusCode::BAD_REQUEST,
        message: message.into(),
    })
}

async fn remove_alternate_sources(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    if !is_well_formed_media_id(&id) {
        return Err(crate::access::emby_guid_format_error());
    }
    if let Some(item_id) = parse_media_id(&id) {
        edits::separate(&state, item_id).await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

fn parse_media_item_id_list(ids: Option<&str>) -> ApiResult<Vec<i64>> {
    ids.unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(|id| {
            id.parse::<i64>().map_err(|_| ApiError::PlainText {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                message: "Unrecognized Guid format.".into(),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use emby_app::resource_ids::is_well_formed_media_id;

    #[test]
    fn accepts_emby_numeric_media_id_syntax() {
        assert!(is_well_formed_media_id("42"));
        assert!(!is_well_formed_media_id(
            "00000000-0000-0000-0000-000000000001"
        ));
        assert!(!is_well_formed_media_id("not-a-media-id"));
    }
}
