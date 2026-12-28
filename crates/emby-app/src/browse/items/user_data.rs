//! UserData attachment, favorites, ratings, HideFromResume, and download capability policy.

use crate::error::{AppError, AppResult};

use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use super::hierarchy::visible_collection_count;
use super::query::parse_item_resource_id;
use crate::authentication::AuthenticatedUser;
use crate::browse::Browse;
use crate::browse::access::{require_item_access, require_item_row_access};
use crate::resource_ids::{
    is_well_formed_media_id, parse_media_id, resolve_media_resource_kind_cached,
};
use emby_catalog::user_data::default_user_data_with_favorite;
use emby_core::state::MediaResourceKind;

pub(super) enum FavoriteResource {
    Media(i64),
    Person(emby_db::repo::people::PersonRow),
    Collection(emby_db::models::CollectionRow),
}

pub(super) async fn resolve_favorite_resource(
    state: &Browse,
    user_id: Uuid,
    is_admin: bool,
    id: &str,
) -> AppResult<FavoriteResource> {
    let item_id = parse_item_resource_id(id)?;
    match resolve_media_resource_kind_cached(&state.resources, item_id).await? {
        Some(MediaResourceKind::Person) => {
            let access =
                emby_catalog::access::UserAccessContext::load(state.catalog_access(), user_id)
                    .await?;
            let person = emby_db::repo::people::get_by_id_in_libraries(
                &state.db,
                item_id,
                &access.visible_library_ids,
                access.visibility_policy(),
            )
            .await?
            .ok_or_else(|| AppError::NotFound(format!("Item {id} not found")))?;
            Ok(FavoriteResource::Person(person))
        }
        Some(MediaResourceKind::Collection) => {
            let collection = emby_db::repo::collections::get_by_id(&state.db, item_id)
                .await?
                .ok_or_else(|| AppError::NotFound(format!("Item {id} not found")))?;
            // Reuse the normal BoxSet visibility rules so a direct favourite
            // request cannot disclose or pin a collection the user cannot browse,
            // while still allowing administrators to favourite empty BoxSets they
            // can browse.
            let count =
                visible_collection_count(state, user_id, is_admin, None, &[collection.id]).await?;
            if count == 0 {
                return Err(AppError::NotFound(format!("Item {id} not found")));
            }
            Ok(FavoriteResource::Collection(collection))
        }
        Some(MediaResourceKind::MediaVersion) => {
            require_item_access(state.catalog_access(), user_id, item_id).await?;
            Ok(FavoriteResource::Media(item_id))
        }
        _ => Err(AppError::NotFound(format!("Item {id} not found"))),
    }
}

async fn set_favorite_item(
    state: &Browse,
    auth: &AuthenticatedUser,
    user_id_str: &str,
    id_str: &str,
    is_favorite: bool,
) -> AppResult<Value> {
    let pool = &state.db;
    let user_id = Uuid::parse_str(user_id_str)
        .map_err(|_| AppError::ValidationError("Invalid user ID".into()))?;
    if !auth.is_admin && auth.user_id != user_id {
        return Err(AppError::Forbidden(
            "Cannot update another user's data".into(),
        ));
    }
    let resource = resolve_favorite_resource(state, user_id, auth.is_admin, id_str).await?;
    let media_id = match resource {
        FavoriteResource::Media(item_id) => {
            emby_db::repo::playstate::set_favorite(pool, user_id, item_id, is_favorite).await?;
            state
                .events
                .emit_webhook(emby_core::webhook::WebhookEvent::ItemUserData {
                    kind: emby_core::webhook::ItemUserDataWebhookKind::Rate,
                    user_id,
                    item_id,
                    library_id: None,
                    device_id: auth.device_id.clone(),
                    is_favorite: Some(is_favorite),
                });
            state
                .events
                .emit_scrobble(emby_core::scrobble::ScrobbleEvent::FavoriteChanged {
                    user_id,
                    item_id,
                    library_id: None,
                    is_favorite,
                });
            Some(item_id)
        }
        FavoriteResource::Person(person) => {
            emby_db::repo::people::set_favorite(pool, user_id, person.id, is_favorite).await?;
            None
        }
        FavoriteResource::Collection(collection) => {
            emby_db::repo::collections::set_favorite(pool, user_id, collection.id, is_favorite)
                .await?;
            None
        }
    };
    // Invalidate immediately after the write, even if reading the updated
    // play state for the response subsequently fails.
    state
        .media_cache
        .invalidate_user_media_read_cache(user_id)
        .await;
    Ok(match media_id {
        Some(item_id) => {
            emby_catalog::user_data::build_user_item_data_json(pool, user_id, item_id).await?
        }
        None => default_user_data_with_favorite(is_favorite),
    })
}

pub async fn mark_favorite(
    state: Browse,
    auth: AuthenticatedUser,
    (user_id_str, id_str): (String, String),
) -> AppResult<Value> {
    set_favorite_item(&state, &auth, &user_id_str, &id_str, true).await
}

pub async fn unmark_favorite(
    state: Browse,
    auth: AuthenticatedUser,
    (user_id_str, id_str): (String, String),
) -> AppResult<Value> {
    set_favorite_item(&state, &auth, &user_id_str, &id_str, false).await
}

// ── 隐藏/评分 ─────────────────────────────────────────────────

#[derive(Deserialize, Default)]
pub struct HideFromResumeQuery {
    #[serde(rename = "Hide")]
    pub(super) hide: Option<String>,
}

pub(super) fn parse_hide_from_resume(value: Option<&str>) -> AppResult<bool> {
    match value {
        None => Ok(false),
        Some(value) if value.eq_ignore_ascii_case("true") => Ok(true),
        Some(value) if value.eq_ignore_ascii_case("false") => Ok(false),
        Some(value) => Err(AppError::InvalidBrowseFilter(format!(
            "String '{value}' was not recognized as a valid Boolean."
        ))),
    }
}

pub async fn hide_from_resume(
    state: Browse,
    auth: AuthenticatedUser,
    (user_id_str, id_str): (String, String),
    query: HideFromResumeQuery,
) -> AppResult<Value> {
    let pool = &state.db;
    let hide = parse_hide_from_resume(query.hide.as_deref())?;
    // A user token always updates the authenticated user. The reference
    // endpoint ignores the URI UserId in that case, even when it is malformed.
    let user_id = if auth.is_admin {
        let user_id = Uuid::parse_str(&user_id_str).map_err(|_| AppError::InvalidMediaId)?;
        if emby_db::repo::users::get_by_id(pool, user_id)
            .await?
            .is_none()
        {
            return Err(AppError::MissingObject);
        }
        user_id
    } else {
        auth.user_id
    };
    if !is_well_formed_media_id(&id_str) {
        return Err(AppError::InvalidMediaId);
    }
    let item_id = parse_media_id(&id_str)
        .ok_or_else(|| AppError::NotFound(format!("Item {id_str} not found")))?;
    let item = emby_db::repo::items::get_by_id(pool, item_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Item {item_id} not found")))?;
    require_item_row_access(state.catalog_access(), user_id, &item).await?;
    emby_db::repo::playstate::set_hide_from_resume(pool, user_id, item_id, hide).await?;
    state
        .media_cache
        .invalidate_user_media_read_cache(user_id)
        .await;
    Ok(emby_catalog::user_data::build_user_item_data_json(pool, user_id, item_id).await?)
}

/// The stock server accepts `Likes` on POST `/Rating` and DELETE `/Rating`
/// without mapping it to favorites or persisting an exposed UserData rating.
pub async fn item_rating(
    state: Browse,
    auth: AuthenticatedUser,
    (user_id_str, id_str): (String, String),
) -> AppResult<Value> {
    let user_id = Uuid::parse_str(&user_id_str)
        .map_err(|_| AppError::ValidationError("Invalid user ID".into()))?;
    let item_id = parse_item_resource_id(&id_str)?;
    if !auth.is_admin && auth.user_id != user_id {
        return Err(AppError::Forbidden(
            "Cannot update another user's data".into(),
        ));
    }
    require_item_access(state.catalog_access(), user_id, item_id).await?;
    Ok(emby_catalog::user_data::build_user_item_data_json(&state.db, user_id, item_id).await?)
}
