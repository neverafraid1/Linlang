use crate::{AppError, AppResult, authentication::AuthenticatedUser};
pub(super) use emby_catalog::access::*;
use uuid::Uuid;
pub fn parse_emby_query_user_id(requested: Option<&str>) -> AppResult<Option<Uuid>> {
    requested
        .filter(|value| !value.is_empty())
        .map(parse_emby_path_user_id)
        .transpose()
}

/// Parses a required user identifier from an Emby URL path.
pub fn parse_emby_path_user_id(value: &str) -> AppResult<Uuid> {
    Uuid::parse_str(value).map_err(|_| AppError::InvalidMediaId)
}

pub fn authorized_item_path_user_id(
    auth: &AuthenticatedUser,
    raw_user_id: &str,
) -> AppResult<Uuid> {
    let user_id = parse_emby_path_user_id(raw_user_id)?;
    if !auth.is_admin && auth.user_id != user_id {
        return Err(AppError::Forbidden(
            "Cannot access another user's items".into(),
        ));
    }
    Ok(user_id)
}

pub(super) use crate::authentication::require_admin;
