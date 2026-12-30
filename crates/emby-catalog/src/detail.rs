//! Media item projections, version selection, and detail payload caching.

use emby_db::{DbError, DbResult, repo::items};
use emby_dto::{base_item::BaseItemDto, enums::MediaStreamType, media_source::MediaSourceInfo};
use serde_json::Value;
use std::time::Duration;
use uuid::Uuid;

use super::projection::{ItemProjection, project_item_dto_with_image_options};
use super::user_data::user_data_for_content_id;
use crate::MediaReadCache;
use crate::item_dto::row_to_dto_with_server_id;
use crate::tv_metadata::attach_tv_folder_metadata;

/// The caller owns the background probe queue and deduplicates pending work.
pub trait MediaProbeQueue: Sync {
    fn queue_missing(&self, rows: &[emby_db::models::MediaItemRow]);
    fn needs_probe(&self, row: &emby_db::models::MediaItemRow) -> bool;
    fn retry_cached(&self, item_id: i64, sources: &[Value]);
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
fn playable_item_dto_with_server_id(
    mut versions: Vec<emby_db::models::MediaItemRow>,
    requested: usize,
    server_id: Option<&str>,
) -> BaseItemDto {
    let mut dto = row_to_dto_with_server_id(versions.remove(requested), server_id);
    let (before, after) = versions.split_at(requested);
    let mut media_sources = media_sources_for_version_rows(before);
    media_sources.append(&mut dto.media_sources);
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
        if matches!(row.r#type.as_str(), "Video" | "Trailer") {
            state.probes.queue_missing(std::slice::from_ref(&row));
        }
        return Ok(row_to_dto_with_server_id(row, server_id));
    }
    let (versions, requested) = items::playback_versions(state.db, row).await?;
    // Do not make a detail view wait for cloud-drive I/O. Missing probe facts
    // are filled in the background; the next detail or PlaybackInfo request
    // observes the persisted result.
    state.probes.queue_missing(&versions);
    Ok(playable_item_dto_with_server_id(
        versions, requested, server_id,
    ))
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

pub fn local_user_item_detail_cache_key(user_id: Uuid, item_id: i64) -> String {
    format!("item-detail:local:user:{user_id}:{item_id}")
}

pub fn supports_shared_item_detail_cache(item_type: &str) -> bool {
    matches!(item_type, "Movie" | "Video" | "Trailer" | "Episode")
}

#[derive(serde::Serialize, serde::Deserialize)]
struct SharedDetail {
    library_id: i64,
    content_id: i64,
    retry_probe: bool,
    payload: Value,
}

impl SharedDetail {
    fn matches(&self, id: i64, content_id: i64, kind: &str, libraries: &[i64]) -> bool {
        libraries.contains(&self.library_id)
            && self.content_id == content_id
            && self.payload.get("Id").and_then(Value::as_str) == Some(id.to_string().as_str())
            && self.payload.get("Type").and_then(Value::as_str) == Some(kind)
            && self.payload.get("UserData").is_none()
            && self.payload.get("CanDownload").is_none()
    }
}

/// Each viewer resolves the current authorized identity before joining this read.
/// The owner alone fetches the wide projection, versions, and parent metadata.
pub async fn item_detail_payload(
    state: &DetailContext<'_>,
    cache_epoch: u64,
    id: i64,
    content_id: i64,
    kind: &str,
    libraries: &[i64],
) -> DbResult<Value> {
    let not_found = || DbError::NotFound(format!("Item {id} not found"));
    let (bytes, hit) = state
        .media_cache
        .shared_detail_bytes(
            id,
            cache_epoch,
            |bytes| {
                serde_json::from_slice::<SharedDetail>(bytes)
                    .is_ok_and(|value| value.matches(id, content_id, kind, libraries))
            },
            async {
                let row = items::get_by_id(state.db, id)
                    .await?
                    .filter(|row| row.content_id == content_id && row.r#type == kind)
                    .ok_or_else(not_found)?;
                let library_id = row.library_id;
                if !libraries.contains(&library_id) {
                    return Err(not_found());
                }
                let retry_probe = state.probes.needs_probe(&row);
                let mut payload = build_item_detail_payload(state, row).await?;
                let fields = payload
                    .as_object_mut()
                    .ok_or_else(|| DbError::InternalError("Expected detail object".into()))?;
                fields.remove("UserData");
                fields.remove("CanDownload");
                let detail = SharedDetail {
                    library_id,
                    content_id,
                    retry_probe,
                    payload,
                };
                serde_json::to_vec(&detail)
                    .map(bytes::Bytes::from)
                    .map_err(|e| {
                        DbError::InternalError(format!("Cannot encode shared detail: {e}"))
                    })
            },
        )
        .await?;
    let detail: SharedDetail = serde_json::from_slice(&bytes)
        .map_err(|e| DbError::InternalError(format!("Cannot decode shared detail: {e}")))?;
    if !detail.matches(id, content_id, kind, libraries) {
        return Err(not_found());
    }
    if hit && detail.retry_probe {
        let sources = detail
            .payload
            .get("MediaSources")
            .and_then(Value::as_array)
            .map_or(&[][..], Vec::as_slice);
        state.probes.retry_cached(id, sources);
    }
    Ok(detail.payload)
}

pub async fn build_item_detail_payload(
    state: &DetailContext<'_>,
    row: emby_db::models::MediaItemRow,
) -> DbResult<Value> {
    let mut dto = dto_with_playable_versions(state, row, Some(state.server_id)).await?;
    attach_tv_folder_metadata(
        state.db,
        state.media_cache,
        std::slice::from_mut(&mut dto),
        state.policy,
    )
    .await?;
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
    content_id: i64,
    downloads_allowed: bool,
) -> DbResult<()> {
    let runtime_ticks = payload.get("RunTimeTicks").and_then(Value::as_i64);
    let user_data = user_data_for_content_id(state.db, user_id, content_id, runtime_ticks).await?;
    let object = payload
        .as_object_mut()
        .ok_or_else(|| DbError::InternalError("Cached item detail is not an object".into()))?;
    object.insert("UserData".into(), user_data);
    object.insert("CanDownload".into(), Value::Bool(downloads_allowed));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn shared_projection_must_match_the_requested_version_and_exclude_personal_state() {
        let mut value = SharedDetail {
            library_id: 37,
            content_id: 23,
            retry_probe: false,
            payload: serde_json::json!({"Id":"11","Type":"Movie"}),
        };
        assert!(value.matches(11, 23, "Movie", &[37]));
        assert!(!value.matches(11, 23, "Movie", &[38]));
        assert!(!value.matches(12, 23, "Movie", &[37]));
        assert!(!value.matches(11, 42, "Movie", &[37]));
        assert!(!value.matches(11, 23, "Episode", &[37]));
        value.payload["UserData"] = serde_json::json!({"Played":true});
        assert!(!value.matches(11, 23, "Movie", &[37]));
    }

    #[test]
    fn only_shared_metadata_fills_coalesce_across_users() {
        assert_ne!(
            local_user_item_detail_cache_key(Uuid::from_u128(1), 11),
            local_user_item_detail_cache_key(Uuid::from_u128(2), 11)
        );
        for kind in ["Episode", "Movie", "Trailer", "Video"] {
            assert!(supports_shared_item_detail_cache(kind));
        }
        assert!(!supports_shared_item_detail_cache("Series"));
        assert!(!supports_shared_item_detail_cache("Season"));
    }
}
