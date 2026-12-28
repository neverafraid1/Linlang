//! Item deletion, version deletion, bulk deletion, DeleteInfo, and STRM deep delete.

use crate::access::emby_object_ref_error;
use crate::error::{ApiError, ApiResult};
use crate::middleware::auth::AuthenticatedUser;
use crate::resource_ids::parse_media_id;
use crate::state::ApiState;
use axum::{
    Json,
    body::Bytes,
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
};
use emby_app::browse::{
    items::query::parse_item_resource_id,
    params::{BulkMediaIdsQuery, csv_media_ids},
};
use emby_app::media_cleanup::{ContentDeletion, DeletionAction};
impl axum::extract::FromRef<ApiState> for ContentDeletion {
    fn from_ref(state: &ApiState) -> Self {
        Self::new(&state.inner)
    }
}
use serde::Deserialize;
use serde_json::{Value, json};

pub(super) async fn delete_item(
    State(deletion): State<ContentDeletion>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    let uid = parse_item_resource_id(&id)?;
    deletion
        .execute(auth.user_id, auth.is_admin, DeletionAction::Item(uid))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(super) struct DeleteVersionQuery {
    pub(super) delete_parent: bool,
}

/// Delete one physical version, or every selectable version in its playback
/// group when the Emby `DeleteParent` flag is set. This is deliberately
/// separate from `/Items/{Id}/Delete`: one canonical movie may contain
/// several physical files while still being represented by one item.
pub(super) async fn delete_item_version(
    State(deletion): State<ContentDeletion>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    Query(q): Query<DeleteVersionQuery>,
) -> ApiResult<impl IntoResponse> {
    deletion
        .execute(
            auth.user_id,
            auth.is_admin,
            DeletionAction::Version {
                id: parse_media_id(&id),
                delete_parent: q.delete_parent,
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn get_delete_info(
    State(deletion): State<ContentDeletion>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
) -> ApiResult<impl IntoResponse> {
    let uid = parse_media_id(&id);
    let paths = deletion
        .execute(auth.user_id, auth.is_admin, DeletionAction::Preview(uid))
        .await?
        .ok_or_else(emby_object_ref_error)?;
    Ok(Json(json!({ "Paths": paths })))
}

// ── 批量删除 ──────────────────────────────────────────────────

pub(super) async fn bulk_delete_items(
    State(deletion): State<ContentDeletion>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<BulkMediaIdsQuery>,
) -> ApiResult<impl IntoResponse> {
    let ids = csv_media_ids(q.ids.as_deref())?;
    deletion
        .delete_items(auth.user_id, auth.is_admin, &ids)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn bulk_delete_items_post(
    State(deletion): State<ContentDeletion>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(query): Query<BulkMediaIdsQuery>,
    body: Bytes,
) -> ApiResult<impl IntoResponse> {
    let ids = if body.is_empty() {
        csv_media_ids(query.ids.as_deref())?
    } else {
        let body: Value = serde_json::from_slice(&body)
            .map_err(|_| ApiError::ValidationError("Invalid delete request body".into()))?;
        body.get("Ids")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|value| match value {
                Value::String(id) => parse_media_id(id)
                    .ok_or_else(|| ApiError::ValidationError(format!("Invalid item ID: {id}"))),
                Value::Number(n) => n
                    .as_i64()
                    .filter(|id| *id > 3)
                    .ok_or_else(|| ApiError::ValidationError(format!("Invalid item ID: {n}"))),
                _ => Err(ApiError::ValidationError(
                    "Item ID must be a string or integer".into(),
                )),
            })
            .collect::<ApiResult<Vec<_>>>()?
    };
    deletion
        .delete_items(auth.user_id, auth.is_admin, &ids)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
