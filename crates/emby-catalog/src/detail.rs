//! Media item projections, version selection, and typed observer-independent
//! in-process detail caching.

use emby_db::{DbError, DbResult, repo::items};
use emby_dto::{
    base_item::{BaseItemDto, BaseItemPerson},
    enums::MediaStreamType,
    media_source::{
        ChapterInfo, ExternalUrl, MediaSourceInfo, MediaStream, MediaUrl, NameLongIdPair,
    },
};
use serde_json::Value;
use std::collections::HashMap;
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

fn opt_str_bytes(value: &Option<String>) -> usize {
    value.as_ref().map_or(0, |v| v.len() + 24)
}

fn str_vec_bytes(values: &[String]) -> usize {
    std::mem::size_of_val(values) + values.iter().map(|v| v.len() + 24).sum::<usize>()
}

fn str_map_bytes(map: &HashMap<String, String>) -> usize {
    map.iter().map(|(k, v)| k.len() + v.len() + 64).sum()
}

fn name_id_pairs_bytes(values: &[NameLongIdPair]) -> usize {
    values
        .iter()
        .map(|pair| std::mem::size_of::<NameLongIdPair>() + opt_str_bytes(&pair.name))
        .sum()
}

fn estimate_person_bytes(person: &BaseItemPerson) -> usize {
    std::mem::size_of::<BaseItemPerson>()
        + opt_str_bytes(&person.name)
        + opt_str_bytes(&person.id)
        + opt_str_bytes(&person.public_id)
        + opt_str_bytes(&person.role)
        + opt_str_bytes(&person.person_type)
        + opt_str_bytes(&person.primary_image_tag)
}

fn estimate_chapter_bytes(chapter: &ChapterInfo) -> usize {
    std::mem::size_of::<ChapterInfo>()
        + opt_str_bytes(&chapter.name)
        + opt_str_bytes(&chapter.image_tag)
}

fn estimate_media_stream_bytes(stream: &MediaStream) -> usize {
    std::mem::size_of::<MediaStream>()
        + opt_str_bytes(&stream.codec)
        + opt_str_bytes(&stream.codec_tag)
        + opt_str_bytes(&stream.language)
        + opt_str_bytes(&stream.color_transfer)
        + opt_str_bytes(&stream.color_primaries)
        + opt_str_bytes(&stream.color_space)
        + opt_str_bytes(&stream.color_range)
        + opt_str_bytes(&stream.comment)
        + opt_str_bytes(&stream.time_base)
        + opt_str_bytes(&stream.channel_layout)
        + opt_str_bytes(&stream.title)
        + opt_str_bytes(&stream.extradata)
        + opt_str_bytes(&stream.display_title)
        + opt_str_bytes(&stream.nal_length_size)
        + opt_str_bytes(&stream.profile)
        + opt_str_bytes(&stream.aspect_ratio)
        + opt_str_bytes(&stream.path)
        + opt_str_bytes(&stream.pixel_format)
        + opt_str_bytes(&stream.extended_video_sub_type_description)
        + opt_str_bytes(&stream.video_range)
        + opt_str_bytes(&stream.video_range_type)
        + opt_str_bytes(&stream.localized_default)
        + opt_str_bytes(&stream.localized_forced)
        + opt_str_bytes(&stream.display_language)
        + opt_str_bytes(&stream.delivery_url)
        + opt_str_bytes(&stream.transcoding_sub_protocol)
        + opt_str_bytes(&stream.transcoding_container)
        + opt_str_bytes(&stream.item_id)
        + opt_str_bytes(&stream.server_id)
        + opt_str_bytes(&stream.mime_type)
}

fn estimate_media_source_bytes(source: &MediaSourceInfo) -> usize {
    std::mem::size_of::<MediaSourceInfo>()
        + opt_str_bytes(&source.item_id)
        + opt_str_bytes(&source.id)
        + opt_str_bytes(&source.path)
        + opt_str_bytes(&source.encoder_path)
        + opt_str_bytes(&source.probe_path)
        + opt_str_bytes(&source.container)
        + opt_str_bytes(&source.name)
        + opt_str_bytes(&source.sort_name)
        + opt_str_bytes(&source.etag)
        + opt_str_bytes(&source.open_token)
        + opt_str_bytes(&source.live_stream_id)
        + opt_str_bytes(&source.video_type)
        + opt_str_bytes(&source.iso_type)
        + opt_str_bytes(&source.direct_stream_url)
        + opt_str_bytes(&source.transcoding_url)
        + opt_str_bytes(&source.transcoding_sub_protocol)
        + opt_str_bytes(&source.transcoding_container)
        + opt_str_bytes(&source.server_id)
        + opt_str_bytes(&source.mime_type)
        + str_vec_bytes(&source.formats)
        + str_map_bytes(&source.required_http_headers)
        + source
            .media_streams
            .iter()
            .map(estimate_media_stream_bytes)
            .sum::<usize>()
        + source
            .chapters
            .iter()
            .map(estimate_chapter_bytes)
            .sum::<usize>()
}

fn estimate_dto_scalar_strings(dto: &BaseItemDto) -> usize {
    opt_str_bytes(&dto.name)
        + opt_str_bytes(&dto.original_title)
        + opt_str_bytes(&dto.server_id)
        + opt_str_bytes(&dto.id)
        + opt_str_bytes(&dto.guid)
        + opt_str_bytes(&dto.etag)
        + opt_str_bytes(&dto.playlist_item_id)
        + opt_str_bytes(&dto.date_created)
        + opt_str_bytes(&dto.date_modified)
        + opt_str_bytes(&dto.video_codec)
        + opt_str_bytes(&dto.audio_codec)
        + opt_str_bytes(&dto.container)
        + opt_str_bytes(&dto.mime_type)
        + opt_str_bytes(&dto.file_name)
        + opt_str_bytes(&dto.sort_name)
        + opt_str_bytes(&dto.forced_sort_name)
        + opt_str_bytes(&dto.premiere_date)
        + opt_str_bytes(&dto.path)
        + opt_str_bytes(&dto.official_rating)
        + opt_str_bytes(&dto.overview)
        + opt_str_bytes(&dto.play_access)
        + opt_str_bytes(&dto.parent_id)
        + opt_str_bytes(&dto.item_type)
        + opt_str_bytes(&dto.parent_logo_item_id)
        + opt_str_bytes(&dto.parent_backdrop_item_id)
        + opt_str_bytes(&dto.series_name)
        + opt_str_bytes(&dto.series_id)
        + opt_str_bytes(&dto.season_id)
        + opt_str_bytes(&dto.display_preferences_id)
        + opt_str_bytes(&dto.presentation_unique_key)
        + opt_str_bytes(&dto.status)
        + opt_str_bytes(&dto.air_time)
        + opt_str_bytes(&dto.display_order)
        + opt_str_bytes(&dto.series_primary_image_tag)
        + opt_str_bytes(&dto.season_name)
        + opt_str_bytes(&dto.video_type)
        + opt_str_bytes(&dto.primary_image_item_id)
        + opt_str_bytes(&dto.primary_image_tag)
        + opt_str_bytes(&dto.parent_logo_image_tag)
        + opt_str_bytes(&dto.parent_thumb_item_id)
        + opt_str_bytes(&dto.parent_thumb_image_tag)
        + opt_str_bytes(&dto.parent_primary_image_item_id)
        + opt_str_bytes(&dto.parent_primary_image_tag)
        + opt_str_bytes(&dto.media_type)
        + opt_str_bytes(&dto.end_date)
}

/// Conservative heap + struct footprint estimate for dual-bounded in-process
/// caching of typed [`BaseItemDto`] values (avoids JSON serialization solely
/// for sizing while accounting for every nested Rust heap allocation).
pub(crate) fn estimate_dto_bytes(dto: &BaseItemDto) -> usize {
    let mut bytes = std::mem::size_of::<SharedDetail>() + 512 + estimate_dto_scalar_strings(dto);
    bytes += str_vec_bytes(&dto.production_locations)
        + str_vec_bytes(&dto.taglines)
        + str_vec_bytes(&dto.genres)
        + str_vec_bytes(&dto.parent_backdrop_image_tags)
        + str_vec_bytes(&dto.tags)
        + str_vec_bytes(&dto.backdrop_image_tags)
        + str_vec_bytes(&dto.screenshot_image_tags);
    bytes += dto
        .external_urls
        .iter()
        .map(|u| {
            std::mem::size_of::<ExternalUrl>() + opt_str_bytes(&u.name) + opt_str_bytes(&u.url)
        })
        .sum::<usize>();
    bytes += dto
        .remote_trailers
        .iter()
        .map(|u| std::mem::size_of::<MediaUrl>() + opt_str_bytes(&u.url) + opt_str_bytes(&u.name))
        .sum::<usize>();
    bytes += dto.air_days.len() * std::mem::size_of::<emby_dto::enums::DayOfWeek>();
    bytes += dto.locked_fields.len() * std::mem::size_of::<emby_dto::enums::MetadataFields>();
    bytes += name_id_pairs_bytes(&dto.studios)
        + name_id_pairs_bytes(&dto.genre_items)
        + name_id_pairs_bytes(&dto.tag_items);
    bytes += dto.people.iter().map(estimate_person_bytes).sum::<usize>();
    bytes += dto
        .chapters
        .iter()
        .map(estimate_chapter_bytes)
        .sum::<usize>();
    bytes += dto
        .media_streams
        .iter()
        .map(estimate_media_stream_bytes)
        .sum::<usize>();
    bytes += dto
        .media_sources
        .iter()
        .map(estimate_media_source_bytes)
        .sum::<usize>();
    bytes += dto.provider_ids.as_ref().map_or(0, str_map_bytes);
    bytes += str_map_bytes(&dto.image_tags);
    bytes += dto.user_data.as_ref().map_or(0, |value| {
        crate::media::estimate_json_value_bytes(value) + 64
    });
    bytes
}

pub fn collect_sibling_version_ids(item_id: i64, dto: &BaseItemDto) -> Vec<i64> {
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

    #[tokio::test]
    async fn estimate_dto_bytes_accounts_for_nested_large_fields_and_prevents_oversized_admission()
    {
        let base = estimate_dto_bytes(&BaseItemDto::default());
        let big = "x".repeat(64 * 1024);

        let dto = BaseItemDto {
            taglines: vec![big.clone()],
            external_urls: vec![ExternalUrl {
                name: Some("IMDB".into()),
                url: Some(big.clone()),
            }],
            remote_trailers: vec![MediaUrl {
                name: Some("Trailer".into()),
                url: Some(big.clone()),
            }],
            production_locations: vec![big.clone()],
            genre_items: vec![NameLongIdPair {
                name: Some(big.clone()),
                id: Some(1),
            }],
            tag_items: vec![NameLongIdPair {
                name: Some(big.clone()),
                id: Some(2),
            }],
            forced_sort_name: Some(big.clone()),
            file_name: Some(big.clone()),
            etag: Some(big.clone()),
            presentation_unique_key: Some(big.clone()),
            parent_backdrop_image_tags: vec![big.clone()],
            screenshot_image_tags: vec![big.clone()],
            official_rating: Some(big.clone()),
            people: vec![BaseItemPerson {
                name: Some(big.clone()),
                role: Some(big.clone()),
                ..Default::default()
            }],
            chapters: vec![ChapterInfo {
                name: Some(big.clone()),
                ..Default::default()
            }],
            media_streams: vec![MediaStream {
                extradata: Some(big.clone()),
                comment: Some(big.clone()),
                ..Default::default()
            }],
            media_sources: vec![MediaSourceInfo {
                direct_stream_url: Some(big.clone()),
                required_http_headers: HashMap::from([("Authorization".into(), big.clone())]),
                media_streams: vec![MediaStream {
                    delivery_url: Some(big.clone()),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            provider_ids: Some(HashMap::from([("Tmdb".into(), big.clone())])),
            studios: vec![NameLongIdPair {
                name: Some(big.clone()),
                id: Some(3),
            }],
            image_tags: HashMap::from([("Primary".into(), big.clone())]),
            backdrop_image_tags: vec![big.clone()],
            ..Default::default()
        };

        let estimated = estimate_dto_bytes(&dto);
        // 24 distinct 64 KiB strings => must exceed 1.5 MiB conservatively.
        assert!(estimated >= base + 24 * 64 * 1024);

        // Single oversized entry must be rejected by MediaReadCache byte budget.
        let mut cache = MediaReadCache::new();
        cache.set_byte_limits(2 * 1024 * 1024, 512 * 1024);
        assert!(estimated > 512 * 1024);
        let detail = Arc::new(SharedDetail {
            item_id: 1,
            entity_id: 10,
            library_id: 2,
            content_id: 100,
            item_type: "Movie".into(),
            retry_probe: false,
            sibling_version_ids: vec![1],
            dto,
            estimated_bytes: estimated,
        });
        let (loaded, hit) = cache
            .shared_detail(1, 0, async move { Ok(detail) })
            .await
            .unwrap();
        assert!(!hit);
        assert_eq!(loaded.item_id, 1);
        assert!(cache.cached_shared_detail(1).is_none());
    }
}
