//! Media item projections, version selection, and detail payload caching.

use emby_db::{DbError, DbResult, repo::items};
use emby_dto::{base_item::BaseItemDto, enums::MediaStreamType, media_source::MediaSourceInfo};
use serde_json::Value;
use std::time::Duration;
use uuid::Uuid;

use super::projection::{ItemProjection, project_item_dto_with_image_options};
use super::user_data::{default_user_data_json, user_data_json};
use crate::MediaReadCache;
use crate::item_dto::row_to_dto_with_server_id;
use crate::tv_metadata::attach_tv_folder_metadata;

/// The caller owns the background probe queue and deduplicates pending work.
pub trait MediaProbeQueue: Sync {
    fn queue_missing(&self, rows: &[emby_db::models::MediaItemRow], cached_sources: &[Value]);
}

pub struct DetailContext<'a> {
    pub db: &'a emby_db::PgPool,
    pub media_cache: &'a MediaReadCache,
    pub server_id: &'a str,
    pub probes: &'a dyn MediaProbeQueue,
    pub policy: emby_db::repo::VisibilityPolicy<'a>,
}

/// Builds a playable-item detail DTO from every physical version in its
/// client-visible group. The requested physical item remains the DTO's `Id`,
/// while every selectable source retains the version ID that owns it.
pub fn playable_item_dto_with_server_id(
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
    media_sources.extend(after.iter().flat_map(crate::item_dto::row_to_media_sources));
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

/// Normalize physical media sources in version order.
pub(crate) fn media_sources_for_version_rows(
    rows: &[emby_db::models::MediaItemRow],
) -> Vec<MediaSourceInfo> {
    rows.iter()
        .flat_map(crate::item_dto::row_to_media_sources)
        .collect()
}

pub async fn dto_with_playable_versions(
    state: &DetailContext<'_>,
    row: emby_db::models::MediaItemRow,
    server_id: Option<&str>,
) -> DbResult<BaseItemDto> {
    if !items::MULTI_VERSION_ITEM_TYPES.contains(&row.r#type.as_str()) {
        return Ok(row_to_dto_with_server_id(row, server_id));
    }
    let versions = items::get_by_entity_ids(state.db, &[row.entity_id]).await?;
    // Do not make a detail view wait for cloud-drive I/O. Missing probe facts
    // are filled in the background; the next detail or PlaybackInfo request
    // observes the persisted result.
    state.probes.queue_missing(&versions, &[]);
    Ok(playable_item_dto_with_server_id(row, versions, server_id))
}

pub const ITEM_DETAIL_SHARED_CACHE_TTL: Duration = Duration::from_secs(120);
pub const ITEM_DETAIL_USER_CACHE_TTL: Duration = Duration::from_secs(30);

/// A detail page consists mostly of immutable catalogue metadata. Cache that
/// common payload by physical version, then add the user's play state below.
/// This keeps one hot title cheap for hundreds of users without ever sharing
/// favourites, resume position, or download policy between them.
pub fn shared_item_detail_cache_key(item_id: i64) -> String {
    format!("item-detail:shared:{item_id}")
}

pub fn user_item_detail_cache_key(item_id: i64) -> String {
    format!("item-detail:user:{item_id}")
}

pub fn local_user_item_detail_cache_key(user_id: Uuid, item_id: i64) -> String {
    format!("item-detail:local:user:{user_id}:{item_id}")
}

pub fn supports_shared_item_detail_cache(
    item_type: &str,
    policy: emby_db::repo::VisibilityPolicy<'_>,
) -> bool {
    // An episode can be visible while its parent's title or artwork is private.
    matches!(item_type, "Movie" | "Video" | "Trailer")
        || (item_type == "Episode" && !policy.is_restricted())
}

async fn cached_shared_item_detail(
    state: &DetailContext<'_>,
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
    let sources = value
        .get("MediaSources")
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice);
    state
        .probes
        .queue_missing(std::slice::from_ref(row), sources);
    Some(value)
}

pub async fn item_detail_payload(
    state: &DetailContext<'_>,
    cache_epoch: u64,
    row: emby_db::models::MediaItemRow,
) -> DbResult<Value> {
    if !supports_shared_item_detail_cache(&row.r#type, state.policy) {
        return build_item_detail_payload(state, row).await;
    }
    let cache_key = shared_item_detail_cache_key(row.id);
    if let Some(value) = cached_shared_item_detail(state, &cache_key, cache_epoch, &row).await {
        return Ok(value);
    }
    let cache_lock = state.media_cache.read_lock(cache_key.clone());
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

pub async fn build_item_detail_payload(
    state: &DetailContext<'_>,
    row: emby_db::models::MediaItemRow,
) -> DbResult<Value> {
    let mut dto = dto_with_playable_versions(state, row, Some(state.server_id)).await?;
    attach_tv_folder_metadata(state.db, std::slice::from_mut(&mut dto), state.policy).await?;
    Ok(project_item_dto_with_image_options(
        dto,
        ItemProjection::Detail,
        None,
        None,
        None,
        None,
    ))
}

pub async fn attach_user_data_to_detail_payload(
    state: &DetailContext<'_>,
    payload: &mut Value,
    user_id: Uuid,
    item_id: i64,
    downloads_allowed: bool,
) -> DbResult<()> {
    let runtime_ticks = payload.get("RunTimeTicks").and_then(Value::as_i64);
    let user_data = emby_db::repo::playstate::get(state.db, user_id, item_id)
        .await?
        .map(|data| user_data_json(&data, runtime_ticks))
        .unwrap_or_else(default_user_data_json);
    let object = payload
        .as_object_mut()
        .ok_or_else(|| DbError::InternalError("Cached item detail is not an object".into()))?;
    object.insert("UserData".into(), user_data);
    if !downloads_allowed {
        object.insert("CanDownload".into(), Value::Bool(false));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn only_shared_metadata_fills_coalesce_across_users() {
        let cache = MediaReadCache::new(None);
        let key = shared_item_detail_cache_key(11);
        let lock = cache.read_lock(key.clone());
        assert!(Arc::ptr_eq(&lock, &cache.clone().read_lock(key.clone())));
        assert!(!Arc::ptr_eq(
            &lock,
            &MediaReadCache::new(None).read_lock(key)
        ));
        let first = cache.read_lock(local_user_item_detail_cache_key(Uuid::from_u128(1), 11));
        let second = cache.read_lock(local_user_item_detail_cache_key(Uuid::from_u128(2), 11));
        assert!(!Arc::ptr_eq(&first, &second));
        assert!(!Arc::ptr_eq(&first, &lock));
        let unrestricted = emby_db::repo::VisibilityPolicy::default();
        assert!(supports_shared_item_detail_cache("Episode", unrestricted));
        assert!(!supports_shared_item_detail_cache("Series", unrestricted));
        assert!(!supports_shared_item_detail_cache("Season", unrestricted));
        let tags = ["blocked".to_owned()];
        for policy in [
            emby_db::repo::VisibilityPolicy {
                blocked_tags: Some(&tags),
                ..unrestricted
            },
            emby_db::repo::VisibilityPolicy {
                parental_rating_limit: Some(5),
                ..unrestricted
            },
        ] {
            assert!(!supports_shared_item_detail_cache("Episode", policy));
            assert!(supports_shared_item_detail_cache("Movie", policy));
        }
    }
}
