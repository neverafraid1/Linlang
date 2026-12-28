pub(crate) mod params;
use crate::ApiError;
impl From<emby_catalog::lists::ListAccessError> for ApiError {
    fn from(value: emby_catalog::lists::ListAccessError) -> Self {
        use emby_catalog::lists::ListAccessError;
        match value {
            ListAccessError::MissingPlaylist => crate::access::emby_object_ref_error(),
            ListAccessError::Forbidden(reason) => ApiError::Forbidden(reason.into()),
            ListAccessError::Database(error) => emby_app::AppError::from(error).into(),
        }
    }
}
