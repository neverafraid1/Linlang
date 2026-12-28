//! UserData attachment, favorites, ratings, HideFromResume, and download capability policy.

pub use crate::catalog::apply_user_download_policy_to_items;
pub(crate) use crate::catalog::{apply_download_capability, attach_user_data_with_access};
use crate::error::{ApiError, ApiResult};
use axum::{
    Json,
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use emby_dto::base_item::BaseItemDto;
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use super::hierarchy::visible_collection_count;
use super::query::parse_item_resource_id;
use crate::middleware::auth::AuthenticatedUser;
use crate::resource_ids::{
    is_well_formed_media_id, parse_media_id, resolve_media_resource_kind_cached,
};
use crate::routes::access::{
    emby_guid_format_error, emby_object_ref_error, require_item_access, require_item_row_access,
};
use crate::state::ApiState;
pub use emby_catalog::user_data::{
    default_user_data_json, default_user_data_with_favorite, played_percentage, user_data_json,
};
use emby_core::state::MediaResourceKind;

pub async fn attach_user_data(
    state: &ApiState,
    dto: &mut BaseItemDto,
    user_id: Uuid,
) -> ApiResult<()> {
    let downloads_allowed =
        crate::routes::access::policy_allows(state, user_id, "EnableContentDownloading").await?;
    attach_user_data_with_capabilities(state, dto, user_id, downloads_allowed).await
}

pub(super) async fn attach_user_data_with_capabilities(
    state: &ApiState,
    dto: &mut BaseItemDto,
    user_id: Uuid,
    downloads_allowed: bool,
) -> ApiResult<()> {
    let Some(id_str) = dto.id.as_deref() else {
        return Ok(());
    };
    let Some(item_id) = parse_media_id(id_str) else {
        return Ok(());
    };
    if dto.item_type.as_deref() == Some("Person") {
        let is_favorite = emby_db::repo::people::is_favorite(&state.db, user_id, item_id).await?;
        dto.user_data = Some(default_user_data_with_favorite(is_favorite));
        return Ok(());
    }
    attach_user_data_for_item_id(state, dto, user_id, item_id, downloads_allowed).await
}

/// Attach user-scoped state when the caller already resolved the media-version ID.
pub(super) async fn attach_user_data_for_item_id(
    state: &ApiState,
    dto: &mut BaseItemDto,
    user_id: Uuid,
    item_id: i64,
    downloads_allowed: bool,
) -> ApiResult<()> {
    dto.user_data = Some(
        emby_db::repo::playstate::get(&state.db, user_id, item_id)
            .await?
            .map(|ud| user_data_json(&ud, dto.run_time_ticks))
            .unwrap_or_else(default_user_data_json),
    );
    apply_download_capability(dto, downloads_allowed);
    Ok(())
}

pub async fn attach_user_data_to_items(
    state: &ApiState,
    items: &mut [BaseItemDto],
    user_id: Uuid,
) -> ApiResult<()> {
    let downloads_allowed =
        crate::routes::access::policy_allows(state, user_id, "EnableContentDownloading").await?;

    attach_user_data_with_access(state, items, user_id, downloads_allowed, None).await
}

pub(super) async fn favorite_get_not_found(
    Path((user_id, item_id)): Path<(String, String)>,
) -> Response {
    ApiError::PlainText {
        status: StatusCode::NOT_FOUND,
        message: format!("找不到文件 “/Users/{user_id}/FavoriteItems/{item_id}” 。"),
    }
    .into_response()
}

pub(super) enum FavoriteResource {
    Media(i64),
    Person(emby_db::repo::people::PersonRow),
    Collection(emby_db::models::CollectionRow),
}

pub(super) async fn resolve_favorite_resource(
    state: &ApiState,
    user_id: Uuid,
    is_admin: bool,
    id: &str,
) -> ApiResult<FavoriteResource> {
    let item_id = parse_item_resource_id(id)?;
    match resolve_media_resource_kind_cached(&state.inner, item_id).await? {
        Some(MediaResourceKind::Person) => {
            let access = crate::routes::access::UserAccessContext::load(state, user_id).await?;
            let person = emby_db::repo::people::get_by_id_in_libraries(
                &state.db,
                item_id,
                &access.visible_library_ids,
                access.visibility_policy(),
            )
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("Item {id} not found")))?;
            Ok(FavoriteResource::Person(person))
        }
        Some(MediaResourceKind::Collection) => {
            let collection = emby_db::repo::collections::get_by_id(&state.db, item_id)
                .await?
                .ok_or_else(|| ApiError::NotFound(format!("Item {id} not found")))?;
            // Reuse the normal BoxSet visibility rules so a direct favourite
            // request cannot disclose or pin a collection the user cannot browse,
            // while still allowing administrators to favourite empty BoxSets they
            // can browse.
            let count =
                visible_collection_count(state, user_id, is_admin, None, &[collection.id]).await?;
            if count == 0 {
                return Err(ApiError::NotFound(format!("Item {id} not found")));
            }
            Ok(FavoriteResource::Collection(collection))
        }
        Some(MediaResourceKind::MediaVersion) => {
            require_item_access(state, user_id, item_id).await?;
            Ok(FavoriteResource::Media(item_id))
        }
        _ => Err(ApiError::NotFound(format!("Item {id} not found"))),
    }
}

async fn set_favorite_item(
    state: &ApiState,
    auth: &AuthenticatedUser,
    user_id_str: &str,
    id_str: &str,
    is_favorite: bool,
) -> ApiResult<Json<Value>> {
    let pool = &state.db;
    let user_id = Uuid::parse_str(user_id_str)
        .map_err(|_| ApiError::ValidationError("Invalid user ID".into()))?;
    if !auth.is_admin && auth.user_id != user_id {
        return Err(ApiError::Forbidden(
            "Cannot update another user's data".into(),
        ));
    }
    let resource = resolve_favorite_resource(state, user_id, auth.is_admin, id_str).await?;
    let media_id = match resource {
        FavoriteResource::Media(item_id) => {
            emby_db::repo::playstate::set_favorite(pool, user_id, item_id, is_favorite).await?;
            state
                .inner
                .emit_webhook(emby_core::webhook::WebhookEvent::ItemUserData {
                    kind: emby_core::webhook::ItemUserDataWebhookKind::Rate,
                    user_id,
                    item_id,
                    library_id: None,
                    device_id: auth.device_id.clone(),
                    is_favorite: Some(is_favorite),
                });
            state
                .inner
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
    Ok(Json(match media_id {
        Some(item_id) => {
            emby_catalog::user_data::build_user_item_data_json(pool, user_id, item_id).await?
        }
        None => default_user_data_with_favorite(is_favorite),
    }))
}

pub(super) async fn mark_favorite(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    set_favorite_item(&state, &auth, &user_id_str, &id_str, true).await
}

pub(super) async fn unmark_favorite(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    set_favorite_item(&state, &auth, &user_id_str, &id_str, false).await
}

// ── 隐藏/评分 ─────────────────────────────────────────────────

#[derive(Deserialize, Default)]
pub(super) struct HideFromResumeQuery {
    #[serde(rename = "Hide")]
    pub(super) hide: Option<String>,
}

pub(super) fn parse_hide_from_resume(value: Option<&str>) -> ApiResult<bool> {
    match value {
        None => Ok(false),
        Some(value) if value.eq_ignore_ascii_case("true") => Ok(true),
        Some(value) if value.eq_ignore_ascii_case("false") => Ok(false),
        Some(value) => Err(ApiError::PlainText {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: format!("String '{value}' was not recognized as a valid Boolean."),
        }),
    }
}

pub(super) async fn hide_from_resume(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
    Query(query): Query<HideFromResumeQuery>,
) -> ApiResult<impl IntoResponse> {
    let pool = &state.db;
    let hide = parse_hide_from_resume(query.hide.as_deref())?;
    // A user token always updates the authenticated user. The reference
    // endpoint ignores the URI UserId in that case, even when it is malformed.
    let user_id = if auth.is_admin {
        let user_id = Uuid::parse_str(&user_id_str).map_err(|_| emby_guid_format_error())?;
        if emby_db::repo::users::get_by_id(pool, user_id)
            .await?
            .is_none()
        {
            return Err(emby_object_ref_error());
        }
        user_id
    } else {
        auth.user_id
    };
    if !is_well_formed_media_id(&id_str) {
        return Err(emby_guid_format_error());
    }
    let item_id = parse_media_id(&id_str)
        .ok_or_else(|| ApiError::NotFound(format!("Item {id_str} not found")))?;
    let item = emby_db::repo::items::get_by_id(pool, item_id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("Item {item_id} not found")))?;
    require_item_row_access(&state, user_id, &item).await?;
    emby_db::repo::playstate::set_hide_from_resume(pool, user_id, item_id, hide).await?;
    state
        .media_cache
        .invalidate_user_media_read_cache(user_id)
        .await;
    Ok(Json(
        emby_catalog::user_data::build_user_item_data_json(pool, user_id, item_id).await?,
    ))
}

/// The stock server accepts `Likes` on POST `/Rating` and DELETE `/Rating`
/// without mapping it to favorites or persisting an exposed UserData rating.
pub(super) async fn item_rating(
    State(state): State<ApiState>,
    Extension(auth): Extension<AuthenticatedUser>,
    Path((user_id_str, id_str)): Path<(String, String)>,
) -> ApiResult<impl IntoResponse> {
    let user_id = Uuid::parse_str(&user_id_str)
        .map_err(|_| ApiError::ValidationError("Invalid user ID".into()))?;
    let item_id = parse_item_resource_id(&id_str)?;
    if !auth.is_admin && auth.user_id != user_id {
        return Err(ApiError::Forbidden(
            "Cannot update another user's data".into(),
        ));
    }
    require_item_access(&state, user_id, item_id).await?;
    Ok(Json(
        emby_catalog::user_data::build_user_item_data_json(&state.db, user_id, item_id).await?,
    ))
}
