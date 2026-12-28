//! POST /Items/{id} metadata update handler and body field parsers.

use crate::access::{emby_guid_format_error, emby_object_ref_error, require_admin};
use crate::error::{ApiError, ApiResult};
use crate::middleware::auth::AuthenticatedUser;
use axum::{
    Json,
    extract::{Extension, Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use emby_app::library_admin::LibraryAdmin;
use emby_app::resource_ids::{is_well_formed_media_id, parse_media_id};
use serde_json::Value;

// ── POST /Items/{id} — update item metadata ──────────────────

pub(super) async fn update_item_handler(
    State(state): State<LibraryAdmin>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path(id): Path<String>,
    body: Option<Json<serde_json::Value>>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    // Emby's unregistered /Items/SyncMediaInfo path falls through here. With
    // no JSON body it resolves the literal path as an item ID before body
    // validation, yielding its GUID-format error instead of HTTP 415.
    let Some(Json(body)) = body else {
        if id == "SyncMediaInfo" {
            return parse_update_item_resource_id(&id).map(|_| StatusCode::NO_CONTENT);
        }
        return Err(ApiError::PlainText {
            status: StatusCode::UNSUPPORTED_MEDIA_TYPE,
            message: "Expected request with `Content-Type: application/json`".into(),
        });
    };
    if !body.is_object() {
        return Err(update_item_type_error(&body));
    }
    let uid = parse_update_item_resource_id(&id)?;
    emby_app::library_admin::edits::update(&state, uid, body).await?;
    Ok(StatusCode::NO_CONTENT)
}
pub(super) fn update_item_type_error(body: &Value) -> ApiError {
    ApiError::PlainText {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: format!(
            "Type definitions should start with a '{{', expecting serialized type 'UpdateItem', got string starting with: {body}"
        ),
    }
}

pub(super) fn parse_update_item_resource_id(id: &str) -> ApiResult<i64> {
    if let Some(uid) = parse_media_id(id) {
        return Ok(uid);
    }
    if is_well_formed_media_id(id) {
        return Err(emby_object_ref_error());
    }
    Err(emby_guid_format_error())
}
