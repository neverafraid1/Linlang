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

pub fn require_user_scope(
    auth: &AuthenticatedUser,
    target_user_id: Uuid,
    resource: &str,
) -> AppResult<Uuid> {
    if !auth.is_admin && auth.user_id != target_user_id {
        return Err(AppError::Forbidden(format!(
            "Cannot access another user's {resource}"
        )));
    }
    Ok(target_user_id)
}

pub fn authorized_path_user_id(
    auth: &AuthenticatedUser,
    raw_user_id: &str,
    resource: &str,
) -> AppResult<Uuid> {
    let user_id = parse_emby_path_user_id(raw_user_id)?;
    require_user_scope(auth, user_id, resource)
}

pub fn authorized_item_path_user_id(
    auth: &AuthenticatedUser,
    raw_user_id: &str,
) -> AppResult<Uuid> {
    authorized_path_user_id(auth, raw_user_id, "items")
}

pub fn authorized_optional_query_user_id(
    auth: &AuthenticatedUser,
    requested: Option<&str>,
    resource: &str,
) -> AppResult<Option<Uuid>> {
    parse_emby_query_user_id(requested)?
        .map(|user_id| require_user_scope(auth, user_id, resource))
        .transpose()
}

pub fn authorized_query_user_id(
    auth: &AuthenticatedUser,
    requested: Option<&str>,
    resource: &str,
) -> AppResult<Uuid> {
    Ok(authorized_optional_query_user_id(auth, requested, resource)?.unwrap_or(auth.user_id))
}

pub(super) use crate::authentication::require_admin;
