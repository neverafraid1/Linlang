use crate::{ApiResult, access::emby_guid_format_error};
use axum::{Json, extract::Path, response::IntoResponse};
use emby_app::browse::params::empty_items_value;
use emby_app::resource_ids::is_well_formed_media_id;
pub(crate) async fn get_instant_mix(Path(id): Path<String>) -> ApiResult<impl IntoResponse> {
    if !is_well_formed_media_id(&id) {
        return Err(emby_guid_format_error());
    }
    // InstantMix is empty on the reference server when no mix provider is
    // configured, including for a well-formed resource ID that does not exist.
    Ok(Json(empty_items_value()))
}
