use super::*;

pub(super) const OBJECT_REFERENCE_NOT_SET: &str =
    "Object reference not set to an instance of an object.";
pub(super) const DYNAMIC_HLS_MISSING_SEGMENT_ERROR: &str =
    "Value cannot be null. (Parameter 'key')";
const UNRECOGNIZED_GUID_FORMAT: &str = "Unrecognized Guid format.";
const NON_MEDIA_SOURCE_CAST: &str = "Unable to cast object of type 'MediaBrowser.Controller.Entities.AggregateFolder' to type 'MediaBrowser.Controller.Entities.IHasMediaSources'.";

#[allow(clippy::result_large_err)]
pub(super) async fn resolve_streaming_item(
    access: emby_catalog::access::AccessService<'_>,
    auth: &AuthenticatedUser,
    id: &str,
    media_source_id: Option<&str>,
    projection: MediaSourceProjection,
) -> Result<(i64, emby_app::delivery::DeliverySource, MediaPermissions), Response> {
    let Some(item_id) = parse_media_id(id) else {
        return Err(streaming_id_error(id));
    };

    let (row, permissions) = require_media_source_with_permissions(
        access,
        auth.user_id,
        item_id,
        media_source_id,
        projection,
    )
    .await
    .map_err(|error| crate::ApiError::from(emby_app::AppError::from(error)).into_response())?;
    if !row.is_playable() {
        return Err(plain_streaming_error(NON_MEDIA_SOURCE_CAST));
    }
    if let Some(denial) = media_playback_denial(access, auth, &permissions).await {
        return Err(denial);
    }
    Ok((row.id, row.into(), permissions))
}

pub(super) fn streaming_id_error(id: &str) -> Response {
    plain_streaming_error(if is_well_formed_media_id(id) {
        OBJECT_REFERENCE_NOT_SET
    } else {
        UNRECOGNIZED_GUID_FORMAT
    })
}

pub(super) fn plain_streaming_error(message: &'static str) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        [(header::CONTENT_TYPE, "text/plain")],
        message,
    )
        .into_response()
}
