//! Item deletion, version deletion, bulk deletion, DeleteInfo, and STRM deep delete.

use crate::access::emby_object_ref_error;
use crate::error::{ApiError, ApiResult};
use crate::middleware::auth::AuthenticatedUser;
use emby_app::resource_ids::parse_media_id;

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

fn parse_bulk_delete_ids(query_ids: Option<&str>, body: &[u8]) -> ApiResult<Vec<i64>> {
    if body.is_empty() {
        return csv_media_ids(query_ids).map_err(Into::into);
    }
    let body: Value = serde_json::from_slice(body)
        .map_err(|_| ApiError::ValidationError("Invalid delete request body".into()))?;
    let obj = body.as_object().ok_or_else(|| {
        ApiError::ValidationError("Delete request body must be a JSON object".into())
    })?;
    if obj.is_empty() {
        let ids = csv_media_ids(query_ids)?;
        if ids.is_empty() {
            return Err(ApiError::ValidationError(
                "Delete request must specify Ids".into(),
            ));
        }
        return Ok(ids);
    }
    let Some(ids_value) = obj.get("Ids") else {
        return Err(ApiError::ValidationError(
            "Delete request body must contain an Ids array".into(),
        ));
    };
    let ids = ids_value
        .as_array()
        .ok_or_else(|| ApiError::ValidationError("Delete request Ids must be an array".into()))?;
    ids.iter()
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
        .collect()
}

pub(super) async fn bulk_delete_items_post(
    State(deletion): State<ContentDeletion>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(query): Query<BulkMediaIdsQuery>,
    body: Bytes,
) -> ApiResult<impl IntoResponse> {
    let ids = parse_bulk_delete_ids(query.ids.as_deref(), &body)?;
    deletion
        .delete_items(auth.user_id, auth.is_admin, &ids)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bulk_delete_post_validates_json_shape_and_query_fallback() {
        assert_eq!(parse_bulk_delete_ids(Some("10,11"), b"").unwrap(), [10, 11]);
        assert_eq!(parse_bulk_delete_ids(None, b"").unwrap(), Vec::<i64>::new());
        assert_eq!(
            parse_bulk_delete_ids(Some("10,11"), b"{}").unwrap(),
            [10, 11]
        );
        assert_eq!(
            parse_bulk_delete_ids(None, br#"{"Ids":[10,"11"]}"#).unwrap(),
            [10, 11]
        );
        assert_eq!(
            parse_bulk_delete_ids(None, br#"{"Ids":[]}"#).unwrap(),
            Vec::<i64>::new()
        );

        for (query, body) in [
            (None, &b"{}"[..]),
            (Some(""), &b"{}"[..]),
            (Some("bad"), &b"{}"[..]),
            (Some("10"), &b"[]"[..]),
            (Some("10"), &b"null"[..]),
            (Some("10"), &b"123"[..]),
            (Some("10"), &br#"{"Other":[10]}"#[..]),
            (Some("10"), &br#"{"Ids":null}"#[..]),
            (Some("10"), &br#"{"Ids":"10"}"#[..]),
            (Some("10"), &br#"{"Ids":10}"#[..]),
            (Some("10"), &br#"{"Ids":{}}"#[..]),
            (None, &br#"{"Ids":[null]}"#[..]),
            (None, &br#"{"Ids":[true]}"#[..]),
            (None, &br#"{"Ids":["bad"]}"#[..]),
            (None, &br#"{"Ids":[0]}"#[..]),
            (None, &br#"{"Ids":[3]}"#[..]),
            (None, &br#"{"Ids":[1.5]}"#[..]),
            (None, &b"{broken"[..]),
        ] {
            let err = parse_bulk_delete_ids(query, body)
                .expect_err("invalid bulk delete payload must fail validation");
            assert!(
                matches!(err, ApiError::ValidationError(_)),
                "query={query:?} body={} err={err:?}",
                String::from_utf8_lossy(body)
            );
        }
    }
}
