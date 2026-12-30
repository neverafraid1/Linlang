//! DeviceService route handlers.

use crate::error::{ApiError, ApiResult};
use crate::query::admin_page_window;
use axum::{
    Json, Router,
    extract::{Extension, OriginalUri, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::num::IntErrorKind;

use crate::access::require_admin;
use crate::middleware::auth::AuthenticatedUser;
use emby_app::authentication::devices::{self, Devices};

fn device_not_found_response() -> Response {
    (
        StatusCode::NOT_FOUND,
        [(axum::http::header::CONTENT_TYPE, "text/plain")],
        "Exception of type 'MediaBrowser.Common.Extensions.ResourceNotFoundException' was thrown.",
    )
        .into_response()
}

fn device_options_json(custom_name: Option<&str>) -> Value {
    let mut options = serde_json::Map::new();
    if let Some(custom_name) = custom_name {
        options.insert("CustomName".into(), Value::String(custom_name.into()));
    }
    Value::Object(options)
}

fn empty_camera_upload_history(device_id: &str) -> Value {
    json!({
        "DeviceId": device_id,
        "FilesUploaded": [],
    })
}

fn is_unknown_internal_device_id(identifier: &str) -> bool {
    identifier
        .trim()
        .parse::<i64>()
        .is_ok_and(|internal_id| internal_id != 0)
}

pub fn router() -> Router<Devices> {
    Router::new()
        .route("/Devices", get(list_devices).delete(delete_device))
        .route("/Devices/Delete", post(delete_device))
        .route(
            "/Devices/Options",
            get(get_device_options).post(update_device_options),
        )
        .route("/Devices/Info", get(get_device_info))
        .route(
            "/Devices/CameraUploads",
            get(get_camera_uploads)
                .post(upload_camera_image)
                .delete(delete_camera_uploads),
        )
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct DevicesQuery {
    user_id: Option<String>,
    #[serde(rename = "StartIndex")]
    start_index: Option<String>,
    #[serde(rename = "Limit")]
    limit: Option<String>,
    #[serde(rename = "SortOrder")]
    _sort_order: Option<String>,
}

fn validate_legacy_user_id(value: Option<&str>) -> ApiResult<()> {
    let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(());
    };
    match value.parse::<i64>() {
        Ok(_) => Ok(()),
        Err(error)
            if matches!(
                error.kind(),
                IntErrorKind::PosOverflow | IntErrorKind::NegOverflow
            ) =>
        {
            Err(ApiError::PlainText {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                message: "Value was either too large or too small for an Int64.".into(),
            })
        }
        Err(_) => Err(ApiError::PlainText {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: format!("The input string '{value}' was not in a correct format."),
        }),
    }
}

fn parse_device_page_value(value: Option<&str>) -> ApiResult<Option<i32>> {
    value
        .map(|value| {
            value.parse::<i32>().map_err(|error| {
                let message = if matches!(
                    error.kind(),
                    IntErrorKind::PosOverflow | IntErrorKind::NegOverflow
                ) {
                    "Value was either too large or too small for an Int32.".into()
                } else {
                    format!("The input string '{value}' was not in a correct format.")
                };
                ApiError::PlainText {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    message,
                }
            })
        })
        .transpose()
}

async fn list_devices(
    State(state): State<Devices>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<DevicesQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    validate_legacy_user_id(q.user_id.as_deref())?;
    let start_index = parse_device_page_value(q.start_index.as_deref())?;
    let limit = parse_device_page_value(q.limit.as_deref())?;
    Ok(Json(
        devices::list(&state, admin_page_window(start_index, limit)).await?,
    ))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct DeviceIdQuery {
    id: Option<String>,
}

async fn delete_device(
    State(state): State<Devices>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<DeviceIdQuery>,
) -> ApiResult<impl IntoResponse> {
    require_admin(&auth)?;
    if let Some(id) = q.id.filter(|id| !id.trim().is_empty()) {
        devices::change(state, id, devices::DeviceChange::Delete).await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
struct DeviceOptions {
    custom_name: Option<String>,
}

async fn get_device_options(
    State(state): State<Devices>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<DeviceIdQuery>,
) -> ApiResult<Response> {
    require_admin(&auth)?;
    let Some(id) = q.id.as_deref().filter(|id| !id.trim().is_empty()) else {
        return Ok(device_not_found_response());
    };
    let row = devices::options(&state, id).await?;

    match row {
        Some(r) => Ok(Json(device_options_json(r.custom_name.as_deref())).into_response()),
        None if is_unknown_internal_device_id(id) => Ok(Json(json!({})).into_response()),
        None => Ok(device_not_found_response()),
    }
}

async fn update_device_options(
    State(state): State<Devices>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<DeviceIdQuery>,
    Json(body): Json<DeviceOptions>,
) -> ApiResult<Response> {
    require_admin(&auth)?;
    let Some(id) = q.id.as_deref().filter(|id| !id.trim().is_empty()) else {
        return Ok(device_not_found_response());
    };
    if !devices::change(
        state,
        id.to_owned(),
        devices::DeviceChange::Rename(body.custom_name),
    )
    .await?
    {
        return if is_unknown_internal_device_id(id) {
            Ok(StatusCode::NO_CONTENT.into_response())
        } else {
            Ok(device_not_found_response())
        };
    };
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn get_device_info(
    State(state): State<Devices>,
    Extension(auth): Extension<AuthenticatedUser>,
    Query(q): Query<DeviceIdQuery>,
) -> ApiResult<Response> {
    require_admin(&auth)?;
    let Some(id) = q.id.as_deref() else {
        return Ok(device_not_found_response());
    };
    let row = devices::info(&state, id).await?;

    match row {
        Some(value) => Ok(Json(value).into_response()),
        None if is_unknown_internal_device_id(id) => Ok(StatusCode::NO_CONTENT.into_response()),
        None => Ok(device_not_found_response()),
    }
}

async fn get_camera_uploads(Extension(auth): Extension<AuthenticatedUser>) -> impl IntoResponse {
    // Emby keeps a per-device upload history.  An empty history is still a
    // history object, rather than a generic item-query envelope.
    Json(empty_camera_upload_history(&auth.device_id))
}

async fn upload_camera_image(
    Extension(_auth): Extension<AuthenticatedUser>,
) -> ApiResult<Response> {
    // A successful camera upload must persist the binary, update the device
    // history, and schedule any configured ingest work.  Until that full
    // lifecycle exists, do not report a successful upload that discarded data.
    // Emby returns this exact failure for incomplete upload requests.
    Err(camera_upload_unavailable_error())
}

fn camera_upload_unavailable_error() -> ApiError {
    ApiError::PlainText {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: "Object reference not set to an instance of an object.".into(),
    }
}

async fn delete_camera_uploads(
    Extension(_auth): Extension<AuthenticatedUser>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    // Emby 4.9.5 exposes only history reads and upload writes at this path.
    // A DELETE request reaches its normal file-not-found response instead of
    // silently reporting a deletion that never happened.
    crate::router::emby_file_not_found_response(uri.path())
}

#[cfg(test)]
mod tests {
    use super::{
        admin_page_window, camera_upload_unavailable_error, device_options_json,
        empty_camera_upload_history, is_unknown_internal_device_id, parse_device_page_value,
        validate_legacy_user_id,
    };
    use crate::error::ApiError;
    use axum::http::StatusCode;
    use serde_json::json;

    #[test]
    fn device_options_omit_empty_custom_name_like_emby() {
        assert_eq!(device_options_json(None), json!({}));
        assert_eq!(
            device_options_json(Some("Living Room")),
            json!({ "CustomName": "Living Room" })
        );
    }

    #[test]
    fn camera_upload_without_a_persisted_lifecycle_is_not_a_false_success() {
        match camera_upload_unavailable_error() {
            ApiError::PlainText { status, message } => {
                assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
                assert_eq!(
                    message,
                    "Object reference not set to an instance of an object."
                );
            }
            other => panic!("expected plain-text error, got {other:?}"),
        }
    }

    #[test]
    fn empty_camera_upload_history_uses_embys_device_history_shape() {
        assert_eq!(
            empty_camera_upload_history("camera-device"),
            json!({
                "DeviceId": "camera-device",
                "FilesUploaded": [],
            })
        );
    }

    #[test]
    fn legacy_user_id_uses_emby_integer_errors() {
        assert!(validate_legacy_user_id(Some(" 1 ")).is_ok());
        assert!(validate_legacy_user_id(Some("+1")).is_ok());
        let format_error = validate_legacy_user_id(Some("1.0")).unwrap_err();
        assert!(
            format_error
                .to_string()
                .contains("The input string '1.0' was not in a correct format.")
        );
        let overflow = validate_legacy_user_id(Some("9223372036854775808")).unwrap_err();
        assert!(
            overflow
                .to_string()
                .contains("Value was either too large or too small for an Int64.")
        );
    }

    #[test]
    fn device_paging_matches_emby_default_and_bounded_pages() {
        assert_eq!(admin_page_window(None, None), (0, 300, false));
        assert_eq!(admin_page_window(Some(5), Some(5)), (5, 5, true));
        assert_eq!(admin_page_window(Some(5), None), (5, 1, true));
        assert_eq!(admin_page_window(None, Some(0)), (0, 0, true));
    }

    #[test]
    fn device_page_values_use_emby_int32_errors() {
        assert_eq!(parse_device_page_value(Some("-1")).unwrap(), Some(-1));
        let format_error = parse_device_page_value(Some("abc")).unwrap_err();
        assert!(
            format_error
                .to_string()
                .contains("The input string 'abc' was not in a correct format.")
        );
        let overflow = parse_device_page_value(Some("2147483648")).unwrap_err();
        assert!(
            overflow
                .to_string()
                .contains("Value was either too large or too small for an Int32.")
        );
    }

    #[test]
    fn unknown_nonzero_internal_device_ids_are_distinct_from_reported_ids() {
        assert!(is_unknown_internal_device_id(" 12 "));
        assert!(is_unknown_internal_device_id("-1"));
        assert!(!is_unknown_internal_device_id("0"));
        assert!(!is_unknown_internal_device_id("not-a-device"));
    }
}
