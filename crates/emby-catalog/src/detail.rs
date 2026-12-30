//! Media item projections, version selection, and typed observer-independent
//! in-process detail caching.

use emby_db::{DbError, DbResult, repo::items};
use emby_dto::{base_item::BaseItemDto, enums::MediaStreamType, media_source::MediaSourceInfo};
use serde_json::Value;
use std::sync::Arc;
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
    fn retry_cached(&self, entity_id: i64, item_id: i64, sibling_ids: &[i64]);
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
/// common typed DTO by physical version (indexed by canonical entity so
/// sibling mutations invalidate every copy), then project per request with the
/// caller's `Fields`, policy, and user play state.
pub fn shared_item_detail_cache_key(item_id: i64) -> String {
    format!("item-detail:shared:{item_id}")
}

pub fn local_user_item_detail_cache_key(user_id: Uuid, item_id: i64) -> String {
    format!("item-detail:local:user:{user_id}:{item_id}")
}

pub fn supports_shared_item_detail_cache(item_type: &str) -> bool {
    matches!(item_type, "Movie" | "Video" | "Trailer" | "Episode")
}

/// Observer-independent, typed catalog detail shared across unrestricted
/// viewers regardless of their requested `?Fields=` projection.
#[derive(Clone, Debug)]
pub struct SharedDetail {
    pub item_id: i64,
    pub entity_id: i64,
    pub library_id: i64,
    pub content_id: i64,
    pub item_type: String,
    pub retry_probe: bool,
    pub sibling_version_ids: Vec<i64>,
    pub dto: BaseItemDto,
    pub estimated_bytes: usize,
}

impl SharedDetail {
    pub fn matches(&self, id: i64, content_id: i64, kind: &str, libraries: &[i64]) -> bool {
        self.item_id == id
            && libraries.contains(&self.library_id)
            && self.content_id == content_id
            && self.item_type == kind
            && self.dto.user_data.is_none()
            && self.dto.can_download.is_none()
    }
}

/// Conservative heap + struct footprint estimate for dual-bounded in-process
/// caching of typed [`BaseItemDto`] values (avoids JSON serialization solely
/// for sizing while accounting for Rust heap allocations).
pub(crate) fn estimate_dto_bytes(dto: &BaseItemDto) -> usize {
    let opt_str = |s: &Option<String>| s.as_ref().map_or(0, |v| v.len() + 24);
    let mut bytes = std::mem::size_of::<SharedDetail>() + 512;
    bytes += opt_str(&dto.name)
        + opt_str(&dto.original_title)
        + opt_str(&dto.sort_name)
        + opt_str(&dto.overview)
        + opt_str(&dto.path)
        + opt_str(&dto.series_name)
        + opt_str(&dto.season_name)
        + opt_str(&dto.guid);
    bytes += dto.genres.iter().map(|s| s.len() + 24).sum::<usize>();
    bytes += dto.tags.iter().map(|s| s.len() + 24).sum::<usize>();
    bytes += dto.studios.len() * 96;
    bytes += dto.people.len() * 192;
    bytes += dto.chapters.len() * 128;
    bytes += dto.media_streams.len() * 256;
    bytes += dto
        .media_sources
        .iter()
        .map(|s| 384 + s.path.as_ref().map_or(0, String::len) + s.media_streams.len() * 256)
        .sum::<usize>();
    bytes += dto.provider_ids.as_ref().map_or(0, |m| m.len() * 64);
    bytes += dto.image_tags.len() * 64;
    bytes += dto.backdrop_image_tags.len() * 48;
    bytes
}

fn collect_sibling_version_ids(item_id: i64, dto: &BaseItemDto) -> Vec<i64> {
    let mut ids = vec![item_id];
    for source in &dto.media_sources {
        if let Some(id) = source
            .item_id
            .as_deref()
            .and_then(|s| s.parse::<i64>().ok())
        {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// Loads (or reuses) the observer-independent typed [`SharedDetail`] for `id`.
///
/// The shared singleflight loader intentionally does NOT capture the initiating
/// caller's `libraries` list so a single caller's scope cannot poison other
/// concurrent viewers. Each caller verifies its own library membership and
/// content identity independently after the shared load resolves.
pub async fn item_detail_shared(
    state: &DetailContext<'_>,
    cache_epoch: u64,
    id: i64,
    content_id: i64,
    kind: &str,
    libraries: &[i64],
) -> DbResult<Arc<SharedDetail>> {
    let not_found = || DbError::NotFound(format!("Item {id} not found"));
    let (detail, hit) = state
        .media_cache
        .shared_detail(id, cache_epoch, async {
            let row = items::get_by_id(state.db, id)
                .await?
                .ok_or_else(not_found)?;
            if !supports_shared_item_detail_cache(&row.r#type) {
                return Err(not_found());
            }
            let entity_id = row.entity_id;
            let library_id = row.library_id;
            let row_content_id = row.content_id;
            let item_type = row.r#type.clone();
            let retry_probe = state.probes.needs_probe(&row);
            let mut dto = dto_with_playable_versions(state, row, Some(state.server_id)).await?;
            attach_tv_folder_metadata(
                state.db,
                state.media_cache,
                std::slice::from_mut(&mut dto),
                emby_db::repo::VisibilityPolicy::default(),
            )
            .await?;
            dto.user_data = None;
            dto.can_download = None;
            let sibling_version_ids = collect_sibling_version_ids(id, &dto);
            let estimated_bytes = estimate_dto_bytes(&dto);
            Ok(Arc::new(SharedDetail {
                item_id: id,
                entity_id,
                library_id,
                content_id: row_content_id,
                item_type,
                retry_probe,
                sibling_version_ids,
                dto,
                estimated_bytes,
            }))
        })
        .await?;
    if !detail.matches(id, content_id, kind, libraries) {
        return Err(not_found());
    }
    if hit && detail.retry_probe {
        state
            .probes
            .retry_cached(detail.entity_id, id, &detail.sibling_version_ids);
    }
    Ok(detail)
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
        let dto = BaseItemDto {
            id: Some("11".into()),
            item_type: Some("Movie".into()),
            ..Default::default()
        };
        let mut value = SharedDetail {
            item_id: 11,
            entity_id: 100,
            library_id: 37,
            content_id: 23,
            item_type: "Movie".into(),
            retry_probe: false,
            sibling_version_ids: vec![11],
            estimated_bytes: estimate_dto_bytes(&dto),
            dto,
        };
        assert!(value.matches(11, 23, "Movie", &[37]));
        assert!(!value.matches(11, 23, "Movie", &[38]));
        assert!(!value.matches(12, 23, "Movie", &[37]));
        assert!(!value.matches(11, 42, "Movie", &[37]));
        assert!(!value.matches(11, 23, "Episode", &[37]));
        value.dto.user_data = Some(Default::default());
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
