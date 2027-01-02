//! UserData attachment, favorites, ratings, HideFromResume, and download capability policy.

use crate::error::{AppError, AppResult};

use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use super::hierarchy::is_collection_visible_to_user;
use super::query::parse_item_resource_id;
use crate::authentication::AuthenticatedUser;
use crate::browse::Browse;
use crate::browse::access::require_item_access;
use crate::resource_ids::{
    is_well_formed_media_id, parse_media_id, resolve_media_resource_kind_cached,
};
use emby_catalog::user_data::{
    default_user_data_json, default_user_data_with_favorite, user_data_json,
};
use emby_core::state::MediaResourceKind;

fn target_user(auth: &AuthenticatedUser, id: &str) -> AppResult<Uuid> {
    let user_id =
        Uuid::parse_str(id).map_err(|_| AppError::ValidationError("Invalid user ID".into()))?;
    if !auth.is_admin && auth.user_id != user_id {
        return Err(AppError::Forbidden(
            "Cannot update another user's data".into(),
        ));
    }
    Ok(user_id)
}

pub async fn set_favorite(
    state: Browse,
    auth: AuthenticatedUser,
    (user_id_str, id_str): (String, String),
    is_favorite: bool,
) -> AppResult<Value> {
    let user_id = target_user(&auth, &user_id_str)?;
    let item_id = parse_item_resource_id(&id_str)?;
    let kind = resolve_media_resource_kind_cached(&state.resources, item_id).await?;
    let jobs = state.jobs.clone();
    jobs.run_owned(async move {
        let pool = &state.db;
        let (response, changed) = match kind {
            Some(MediaResourceKind::Person) => {
                let access =
                    emby_catalog::access::UserAccessContext::load(state.catalog_access(), user_id)
                        .await?;
                if !emby_db::repo::people::has_visible_credit(
                    &state.db,
                    item_id,
                    &access.visible_library_ids,
                    access.visibility_policy(),
                )
                .await?
                {
                    return Err(AppError::NotFound(format!("Item {id_str} not found")));
                }
                let changed =
                    emby_db::repo::people::set_favorite(pool, user_id, item_id, is_favorite)
                        .await?;
                (default_user_data_with_favorite(is_favorite), changed)
            }
            Some(MediaResourceKind::Collection) => {
                let viewer_is_admin =
                    emby_catalog::access::UserAccessContext::load(state.catalog_access(), user_id)
                        .await?
                        .is_admin;
                if !is_collection_visible_to_user(&state, user_id, viewer_is_admin, item_id).await?
                {
                    return Err(AppError::NotFound(format!("Item {id_str} not found")));
                }
                let changed =
                    emby_db::repo::collections::set_favorite(pool, user_id, item_id, is_favorite)
                        .await?;
                (default_user_data_with_favorite(is_favorite), changed)
            }
            Some(MediaResourceKind::MediaVersion) => {
                let item = require_item_access(state.catalog_access(), user_id, item_id).await?;
                let (data, changed) =
                    emby_db::repo::playstate::set_favorite(pool, user_id, item_id, is_favorite)
                        .await?;
                let Some(data) = data else {
                    return Ok(default_user_data_json());
                };
                if !changed {
                    return Ok(user_data_json(&data, item.run_time_ticks));
                }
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
                (user_data_json(&data, item.run_time_ticks), true)
            }
            _ => return Err(AppError::NotFound(format!("Item {id_str} not found"))),
        };
        if changed {
            state
                .media_cache
                .invalidate_user_media_read_cache(user_id)
                .await;
        }
        Ok(response)
    })
    .await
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
        if !emby_db::repo::users::exists(pool, user_id).await? {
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
    let item = require_item_access(state.catalog_access(), user_id, item_id).await?;
    let runtime = item.run_time_ticks;
    state
        .jobs
        .clone()
        .run_owned(async move {
            let (data, changed) =
                emby_db::repo::playstate::set_hide_from_resume(&state.db, user_id, item_id, hide)
                    .await?;
            if changed {
                state
                    .media_cache
                    .invalidate_user_media_read_cache(user_id)
                    .await;
            }
            Ok(data
                .map(|row| user_data_json(&row, runtime))
                .unwrap_or_else(default_user_data_json))
        })
        .await
}

/// The stock server accepts `Likes` on POST `/Rating` and DELETE `/Rating`
/// without mapping it to favorites or persisting an exposed UserData rating.
pub async fn item_rating(
    state: Browse,
    auth: AuthenticatedUser,
    (user_id_str, id_str): (String, String),
) -> AppResult<Value> {
    let user_id = target_user(&auth, &user_id_str)?;
    let item_id = parse_item_resource_id(&id_str)?;
    let item = require_item_access(state.catalog_access(), user_id, item_id).await?;
    let data = emby_db::repo::playstate::get(&state.db, user_id, item_id).await?;
    Ok(data
        .map(|row| user_data_json(&row, item.run_time_ticks))
        .unwrap_or_else(default_user_data_json))
}
