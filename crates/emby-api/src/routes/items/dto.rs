//! Media item projections, version selection, and detail payload caching.

use crate::error::{ApiError, ApiResult};
use emby_dto::{base_item::BaseItemDto, enums::MediaStreamType, media_source::MediaSourceInfo};
use serde_json::Value;
use std::time::Duration;
use uuid::Uuid;

use super::hierarchy::attach_tv_folder_metadata;
use super::projection::{ItemProjection, project_item_dto_with_image_options};
use super::user_data::{default_user_data_json, user_data_json};
pub(super) use crate::catalog::rows_to_list_dtos_off_thread;
use crate::state::ApiState;
#[cfg(test)]
pub(super) use emby_catalog::item_dto::{
    canonical_parent_thumb, is_emby_hd_width, movie_entity_unique_key,
};
pub use emby_catalog::item_dto::{
    display_media_source_name, normalize_media_streams, row_to_dto, row_to_dto_with_server_id,
};
pub(super) use emby_catalog::presentation::stable_tag;
pub use emby_catalog::projection::rows_to_list_dtos_with_server_id;

/// Builds a playable-item detail DTO from every physical version in its
/// client-visible group. The requested physical item remains the DTO's `Id`,
/// while every selectable source retains the version ID that owns it.
pub(super) fn playable_item_dto_with_server_id(
    representative: emby_db::models::MediaItemRow,
    mut versions: Vec<emby_db::models::MediaItemRow>,
    server_id: Option<&str>,
) -> BaseItemDto {
    if versions.is_empty() {
        return row_to_dto_with_server_id(representative, server_id);
    }
    versions.sort_by_key(|row| row.id);
    let position = versions
        .binary_search_by_key(&representative.id, |row| row.id)
        .ok();
    let row = match position {
        Some(index) => versions.remove(index),
        None => representative,
    };
    let mut dto = row_to_dto_with_server_id(row, server_id);
    let (before, after) = versions.split_at(position.unwrap_or(versions.len()));
    let mut media_sources = media_sources_for_version_rows(before);
    if position.is_some() {
        media_sources.append(&mut dto.media_sources);
    }
    media_sources.extend(
        after
            .iter()
            .flat_map(emby_catalog::item_dto::row_to_media_sources),
    );
    let has_subtitles = media_sources.iter().any(|source| {
        source
            .media_streams
            .iter()
            .any(|stream| stream.stream_type == Some(MediaStreamType::Subtitle))
    });
    dto.media_source_count = (!media_sources.is_empty()).then_some(media_sources.len() as i32);
    dto.has_subtitles = Some(has_subtitles);
    dto.media_sources = media_sources;
    dto
}

/// Normalize all physical media sources while preserving their version-level
/// `ItemId` values. PlaybackInfo uses the same helper to expose an identical
/// version list after a client opens the representative playable item.
pub(crate) fn media_sources_for_version_rows(
    rows: &[emby_db::models::MediaItemRow],
) -> Vec<MediaSourceInfo> {
    rows.iter()
        .flat_map(emby_catalog::item_dto::row_to_media_sources)
        .collect()
}

pub(super) async fn dto_with_playable_versions(
    state: &ApiState,
    row: emby_db::models::MediaItemRow,
    server_id: Option<&str>,
) -> ApiResult<BaseItemDto> {
    if !matches!(row.r#type.as_str(), "Movie" | "Episode") {
        return Ok(row_to_dto_with_server_id(row, server_id));
    }
    let versions = emby_db::repo::items::get_by_entity_ids(&state.db, &[row.entity_id]).await?;
    // Do not make a detail view wait for cloud-drive I/O. Missing probe facts
    // are filled in the background; the next detail or PlaybackInfo request
    // observes the persisted result.
    crate::routes::media_info::queue_missing_playback_media_info(state, &versions);
    Ok(playable_item_dto_with_server_id(row, versions, server_id))
}

pub(super) const ITEM_DETAIL_SHARED_CACHE_TTL: Duration = Duration::from_secs(120);
pub(super) const ITEM_DETAIL_USER_CACHE_TTL: Duration = Duration::from_secs(30);

/// A detail page consists mostly of immutable catalogue metadata. Cache that
/// common payload by physical version, then add the user's play state below.
/// This keeps one hot title cheap for hundreds of users without ever sharing
/// favourites, resume position, or download policy between them.
pub(super) fn shared_item_detail_cache_key(item_id: i64) -> String {
    format!("item-detail:shared:{item_id}")
}

pub(super) fn user_item_detail_cache_key(item_id: i64) -> String {
    format!("item-detail:user:{item_id}")
}

pub(super) fn local_user_item_detail_cache_key(user_id: Uuid, item_id: i64) -> String {
    format!("item-detail:local:user:{user_id}:{item_id}")
}

pub(super) fn supports_shared_item_detail_cache(item_type: &str) -> bool {
    matches!(item_type, "Movie" | "Episode" | "Video" | "Trailer")
}

async fn cached_shared_item_detail(
    state: &ApiState,
    cache_key: &str,
    cache_epoch: u64,
    row: &emby_db::models::MediaItemRow,
) -> Option<Value> {
    let value = if let Some(value) = state.media_cache.cached_item_detail_locally(cache_key) {
        value
    } else {
        let value = state.media_cache.cached_media_read_json(cache_key).await?;
        state.media_cache.cache_item_detail_locally_if_current(
            cache_key.to_owned(),
            value.clone(),
            ITEM_DETAIL_USER_CACHE_TTL,
            cache_epoch,
        );
        value
    };
    // A cached metadata projection must not suppress a later retry of an
    // incomplete technical probe. The queue is single-flight, so this is only
    // bookkeeping while another probe is already active.
    crate::routes::media_info::queue_missing_playback_media_info(state, std::slice::from_ref(row));
    Some(value)
}

pub(super) async fn item_detail_payload(
    state: &ApiState,
    cache_epoch: u64,
    row: emby_db::models::MediaItemRow,
) -> ApiResult<Value> {
    if !supports_shared_item_detail_cache(&row.r#type) {
        return build_item_detail_payload(state, row).await;
    }
    let cache_key = shared_item_detail_cache_key(row.id);
    if let Some(value) = cached_shared_item_detail(state, &cache_key, cache_epoch, &row).await {
        return Ok(value);
    }
    let cache_lock = state.media_read_cache_lock(cache_key.clone());
    let _cache_lock_guard = cache_lock.lock().await;
    if let Some(value) = cached_shared_item_detail(state, &cache_key, cache_epoch, &row).await {
        return Ok(value);
    }
    let row_id = row.id;
    let value = build_item_detail_payload(state, row).await?;
    if state.media_cache.media_read_cache_epoch() == cache_epoch {
        state
            .media_cache
            .cache_item_detail_json(row_id, &cache_key, &value, ITEM_DETAIL_SHARED_CACHE_TTL)
            .await;
    }
    state.media_cache.cache_item_detail_locally_if_current(
        cache_key,
        value.clone(),
        ITEM_DETAIL_SHARED_CACHE_TTL,
        cache_epoch,
    );
    Ok(value)
}

pub(super) async fn build_item_detail_payload(
    state: &ApiState,
    row: emby_db::models::MediaItemRow,
) -> ApiResult<Value> {
    let mut dto =
        dto_with_playable_versions(state, row, Some(state.config.server_id.as_str())).await?;
    attach_tv_folder_metadata(state, std::slice::from_mut(&mut dto)).await?;
    Ok(project_item_dto_with_image_options(
        dto,
        ItemProjection::Detail,
        None,
        None,
        None,
        None,
    ))
}

pub(super) async fn attach_user_data_to_detail_payload(
    state: &ApiState,
    payload: &mut Value,
    user_id: Uuid,
    item_id: i64,
    downloads_allowed: bool,
) -> ApiResult<()> {
    let runtime_ticks = payload.get("RunTimeTicks").and_then(Value::as_i64);
    let user_data = emby_db::repo::playstate::get(&state.db, user_id, item_id)
        .await?
        .map(|data| user_data_json(&data, runtime_ticks))
        .unwrap_or_else(default_user_data_json);
    let object = payload
        .as_object_mut()
        .ok_or_else(|| ApiError::InternalError("Cached item detail is not an object".into()))?;
    object.insert("UserData".into(), user_data);
    if !downloads_allowed {
        object.insert("CanDownload".into(), Value::Bool(false));
    }
    Ok(())
}
