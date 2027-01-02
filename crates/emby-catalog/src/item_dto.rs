//! Shared media item rendering for catalog responses and webhook payloads.

use emby_dto::{
    base_item::{BaseItemDto, BaseItemPerson},
    enums::{ExtendedVideoTypes, LocationType, MediaProtocol, MediaSourceType, MediaStreamType},
    media_source::{MediaSourceInfo, MediaStream, NameLongIdPair},
};
use serde_json::Value;
use std::path::Path;

use crate::presentation::{emby_date, normalize_provider_ids, stable_tag};

pub fn decode_jsonb_or_default<T>(
    item_id: i64,
    field: &str,
    value: impl std::borrow::Borrow<Value>,
) -> T
where
    T: serde::de::DeserializeOwned + Default,
{
    let value = value.borrow();
    if value.is_null() {
        return T::default();
    }
    T::deserialize(value).unwrap_or_else(|error| {
        tracing::warn!(%item_id, field, %error, "Corrupt JSONB column; falling back to default");
        T::default()
    })
}

fn extra_string(extra: &Value, key: &str) -> Option<String> {
    extra.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn trimmed_extra_string(extra: &Value, key: &str) -> Option<String> {
    extra
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn extra_or_default<T: serde::de::DeserializeOwned + Default>(extra: &Value, key: &str) -> T {
    extra
        .get(key)
        .and_then(|value| T::deserialize(value).ok())
        .unwrap_or_default()
}

pub(crate) fn critic_rating(extra: &Value) -> Option<f32> {
    extra.get("CriticRating").and_then(|value| {
        value.as_f64().map(|number| number as f32).or_else(|| {
            value
                .as_str()
                .and_then(|text| text.trim().parse::<f32>().ok())
        })
    })
}

pub fn row_to_dto(row: emby_db::models::MediaItemRow) -> BaseItemDto {
    row_to_dto_with_server_id(row, None)
}

pub fn apply_delete_capability(dto: &mut BaseItemDto, delete_allowed: bool) {
    if !delete_allowed
        && !matches!(dto.item_type.as_deref(), Some("BoxSet" | "Playlist"))
        && dto.can_delete.is_some()
    {
        dto.can_delete = Some(false);
    }
}

impl crate::access::UserAccessContext {
    pub fn item_dto(&self, row: emby_db::models::MediaItemRow, server_id: &str) -> BaseItemDto {
        let mut item = row_to_dto_with_server_id(row, Some(server_id));
        self.apply_viewer_capabilities(std::slice::from_mut(&mut item));
        item
    }

    /// Applies viewer-scoped capability clipping (`CanDownload`, `CanDelete`)
    /// and `SimultaneousStreamLimit` STRM redaction to media item DTOs.
    pub fn apply_viewer_capabilities(&self, items: &mut [BaseItemDto]) {
        for item in &mut *items {
            crate::user_data::apply_download_capability(item, self.can_download);
            apply_delete_capability(item, self.can_delete);
        }
        self.apply_stream_limit(items);
    }

    pub fn apply_stream_limit(&self, items: &mut [BaseItemDto]) {
        if !self.stream_limited {
            return;
        }
        for item in items {
            if item.path.as_deref().is_some_and(is_remote_path) {
                item.path = None;
                item.file_name = None;
            }
            for source in &mut item.media_sources {
                require_server_playback(source);
            }
        }
    }

    // The shared detail cache holds serialized catalog data. Change only the
    // requesting viewer's decoded copy, leaving it usable for other viewers.
    pub fn apply_stream_limit_to_detail(&self, item: &mut Value) {
        if !self.stream_limited {
            return;
        }
        if let Some(fields) = item.as_object_mut()
            && fields
                .get("Path")
                .and_then(Value::as_str)
                .is_some_and(is_remote_path)
        {
            fields.remove("Path");
            fields.remove("FileName");
        }
        if let Some(sources) = item.get_mut("MediaSources").and_then(Value::as_array_mut) {
            for source in sources.iter_mut().filter_map(Value::as_object_mut) {
                if source.get("IsRemote") == Some(&Value::Bool(true)) {
                    for field in ["Path", "EncoderPath", "ProbePath"] {
                        source.remove(field);
                    }
                    source.insert("SupportsDirectPlay".into(), Value::Bool(false));
                    source.insert(
                        "RequiredHttpHeaders".into(),
                        Value::Object(Default::default()),
                    );
                }
            }
        }
    }
}

fn media_streams_safe_bitrate_bps(
    explicit: Option<u64>,
    media_streams: &[MediaStream],
    size: Option<i64>,
    run_time_ticks: Option<i64>,
) -> Option<u64> {
    let stream_iter = media_streams.iter().map(|s| {
        let kind = match s.stream_type {
            Some(MediaStreamType::Video) => "Video",
            Some(MediaStreamType::Audio) => "Audio",
            _ => "Other",
        };
        let br = s
            .bit_rate
            .and_then(|b| u64::try_from(b).ok())
            .filter(|&b| b > 0);
        (kind, br)
    });
    emby_core::media_info::resolve_total_bitrate_bps(explicit, stream_iter, size, run_time_ticks)
}

fn media_source_safe_bitrate_bps(source: &MediaSourceInfo) -> Option<u64> {
    let explicit = source
        .bitrate
        .and_then(|b| u64::try_from(b).ok())
        .filter(|&b| b > 0);
    media_streams_safe_bitrate_bps(
        explicit,
        &source.media_streams,
        source.size,
        source.run_time_ticks,
    )
}

fn is_remote_path(path: &str) -> bool {
    MediaProtocol::for_path(path).is_remote()
}

/// Keep the server-generated delivery URLs. Exposing the original STRM URL
/// would let players skip playback admission completely.
pub fn require_server_playback(source: &mut MediaSourceInfo) {
    if source.is_remote {
        source.supports_direct_play = false;
        source.path = None;
        source.probe_path = None;
        source.encoder_path = None;
        source.required_http_headers.clear();
    }
}

/// Bitmask of expensive `BaseItemDto` fields actually retained by a list
/// projection, allowing `rows_to_list_dtos_with_server_id` to skip synthesizing
/// `MediaSourceInfo`, hashing `Etag`/`PresentationUniqueKey`, formatting dates,
/// and cloning unrequested `extra_data` strings while keeping `row_to_dto` intact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ProjectedDtoMask(u32);

impl ProjectedDtoMask {
    pub(crate) const MEDIA_SOURCES: Self = Self(1 << 0);
    pub(crate) const STREAM_FACTS: Self = Self(1 << 1);
    pub(crate) const HAS_SUBTITLES: Self = Self(1 << 2);
    pub(crate) const CHAPTERS: Self = Self(1 << 3);
    pub(crate) const ETAG: Self = Self(1 << 4);
    pub(crate) const PRESENTATION_UNIQUE_KEY: Self = Self(1 << 5);
    pub(crate) const DATE_CREATED: Self = Self(1 << 6);
    pub(crate) const DATE_MODIFIED: Self = Self(1 << 7);
    pub(crate) const PREMIERE_DATE: Self = Self(1 << 8);
    pub(crate) const END_DATE: Self = Self(1 << 9);
    pub(crate) const FILE_NAME: Self = Self(1 << 10);
    pub(crate) const PATH: Self = Self(1 << 11);
    pub(crate) const CONTAINER: Self = Self(1 << 12);
    pub(crate) const GUID: Self = Self(1 << 13);
    pub(crate) const PARENT_ID: Self = Self(1 << 14);
    pub(crate) const PROVIDER_IDS: Self = Self(1 << 15);
    pub(crate) const IMAGES: Self = Self(1 << 16);
    pub(crate) const PARENT_IMAGES: Self = Self(1 << 17);
    pub(crate) const SORT_NAME: Self = Self(1 << 18);
    pub(crate) const FORCED_SORT_NAME: Self = Self(1 << 19);
    pub(crate) const STATUS: Self = Self(1 << 20);
    pub(crate) const CRITIC_RATING: Self = Self(1 << 21);
    pub(crate) const AIR_TIME: Self = Self(1 << 22);
    pub(crate) const AIR_DAYS: Self = Self(1 << 23);
    pub(crate) const LOCK_DATA: Self = Self(1 << 24);
    pub(crate) const PRODUCTION_LOCATIONS: Self = Self(1 << 25);
    pub(crate) const STUDIOS: Self = Self(1 << 26);
    pub(crate) const GENRE_ITEMS: Self = Self(1 << 27);
    pub(crate) const TAG_ITEMS: Self = Self(1 << 28);
    pub(crate) const DISPLAY_PREFERENCES_ID: Self = Self(1 << 29);
    pub(crate) const DISPLAY_ORDER: Self = Self(1 << 30);
    pub(crate) const FULL_DTO: Self = Self(1 << 31);
    pub(crate) const ALL: Self = Self(u32::MAX);

    pub(crate) fn contains(self, flag: Self) -> bool {
        (self.0 & flag.0) == flag.0
    }

    pub(crate) fn from_allowed_keys(keys: &std::collections::HashSet<&'static str>) -> Self {
        let any = |names: &[&str]| names.iter().any(|k| keys.contains(k));
        let mut bits = 0u32;
        for (cond, flag) in [
            (
                any(&[
                    "MediaSources",
                    "MediaStreams",
                    "Bitrate",
                    "MimeType",
                    "MediaSourceCount",
                ]),
                Self::MEDIA_SOURCES,
            ),
            (keys.contains("RealFrameRate"), Self::STREAM_FACTS),
            (keys.contains("HasSubtitles"), Self::HAS_SUBTITLES),
            (keys.contains("Chapters"), Self::CHAPTERS),
            (keys.contains("Etag"), Self::ETAG),
            (
                keys.contains("PresentationUniqueKey"),
                Self::PRESENTATION_UNIQUE_KEY,
            ),
            (keys.contains("DateCreated"), Self::DATE_CREATED),
            (keys.contains("DateModified"), Self::DATE_MODIFIED),
            (keys.contains("PremiereDate"), Self::PREMIERE_DATE),
            (keys.contains("EndDate"), Self::END_DATE),
            (keys.contains("FileName"), Self::FILE_NAME),
            (keys.contains("Path"), Self::PATH),
            (keys.contains("Container"), Self::CONTAINER),
            (keys.contains("Guid"), Self::GUID),
            (keys.contains("ParentId"), Self::PARENT_ID),
            (keys.contains("ProviderIds"), Self::PROVIDER_IDS),
            (
                any(&[
                    "ImageTags",
                    "BackdropImageTags",
                    "PrimaryImageAspectRatio",
                    "PrimaryImageTag",
                    "PrimaryImageItemId",
                    "ParentPrimaryImageTag",
                    "ParentPrimaryImageItemId",
                ]),
                Self::IMAGES,
            ),
            (
                any(&[
                    "SeriesPrimaryImageTag",
                    "ParentPrimaryImageTag",
                    "ParentPrimaryImageItemId",
                    "ParentLogoImageTag",
                    "ParentLogoItemId",
                    "ParentBackdropImageTags",
                    "ParentBackdropItemId",
                    "ParentThumbImageTag",
                    "ParentThumbItemId",
                ]),
                Self::PARENT_IMAGES,
            ),
            (keys.contains("SortName"), Self::SORT_NAME),
            (keys.contains("ForcedSortName"), Self::FORCED_SORT_NAME),
            (keys.contains("Status"), Self::STATUS),
            (keys.contains("CriticRating"), Self::CRITIC_RATING),
            (keys.contains("AirTime"), Self::AIR_TIME),
            (keys.contains("AirDays"), Self::AIR_DAYS),
            (keys.contains("LockData"), Self::LOCK_DATA),
            (
                keys.contains("ProductionLocations"),
                Self::PRODUCTION_LOCATIONS,
            ),
            (keys.contains("Studios"), Self::STUDIOS),
            (keys.contains("GenreItems"), Self::GENRE_ITEMS),
            (keys.contains("TagItems"), Self::TAG_ITEMS),
            (
                keys.contains("DisplayPreferencesId"),
                Self::DISPLAY_PREFERENCES_ID,
            ),
            (keys.contains("DisplayOrder"), Self::DISPLAY_ORDER),
        ] {
            if cond {
                bits |= flag.0;
            }
        }
        Self(bits)
    }
}

struct ResolvedMediaFields {
    media_streams: Vec<MediaStream>,
    media_sources: Vec<MediaSourceInfo>,
    chapters: Vec<emby_dto::media_source::ChapterInfo>,
    kind: SourceKind,
    real_frame_rate: Option<f32>,
    has_subtitles: Option<bool>,
    media_source_count: Option<i32>,
    bitrate: Option<i32>,
    mime_type: Option<String>,
}

fn classify_row_source_kind(row: &emby_db::models::MediaItemRow) -> SourceKind {
    if !is_strm_item_row(row) {
        return SourceKind::File;
    }
    if strm_row_has_scalar_media_info(row) {
        return SourceKind::StrmWithMetadata;
    }
    let streams_empty = row.media_streams.as_array().is_none_or(Vec::is_empty);
    let sources_empty = row.media_sources.as_array().is_none_or(Vec::is_empty);
    if streams_empty && sources_empty {
        return SourceKind::StrmPlaceholder;
    }
    let sources: Vec<MediaSourceInfo> =
        decode_jsonb_or_default(row.id, "media_sources", &row.media_sources);
    let streams: Vec<MediaStream> =
        decode_jsonb_or_default(row.id, "media_streams", &row.media_streams);
    if strm_item_has_target_media_info(row, &sources, &streams) {
        SourceKind::StrmWithMetadata
    } else {
        SourceKind::StrmPlaceholder
    }
}

fn resolve_media_fields(
    row: &emby_db::models::MediaItemRow,
    is_video_item: bool,
    normalized_container: Option<&str>,
    mask: ProjectedDtoMask,
) -> ResolvedMediaFields {
    if !mask.contains(ProjectedDtoMask::MEDIA_SOURCES) {
        let kind = classify_row_source_kind(row);
        let chapters = if mask.contains(ProjectedDtoMask::CHAPTERS) {
            normalized_chapters_for_item(row.id, &row.chapters)
        } else {
            Vec::new()
        };
        let (real_frame_rate, has_subtitles) = if mask.contains(ProjectedDtoMask::STREAM_FACTS)
            || mask.contains(ProjectedDtoMask::HAS_SUBTITLES)
        {
            let streams: Vec<MediaStream> =
                decode_jsonb_or_default(row.id, "media_streams", &row.media_streams);
            let fps = mask
                .contains(ProjectedDtoMask::STREAM_FACTS)
                .then(|| {
                    streams
                        .iter()
                        .find(|stream| stream.stream_type == Some(MediaStreamType::Video))
                        .and_then(|stream| stream.real_frame_rate)
                })
                .flatten();
            let subs = mask.contains(ProjectedDtoMask::HAS_SUBTITLES).then(|| {
                streams
                    .iter()
                    .any(|s| s.stream_type == Some(MediaStreamType::Subtitle))
            });
            (fps, subs)
        } else {
            (None, None)
        };
        return ResolvedMediaFields {
            media_streams: Vec::new(),
            media_sources: Vec::new(),
            chapters,
            kind,
            real_frame_rate,
            has_subtitles,
            media_source_count: None,
            bitrate: None,
            mime_type: None,
        };
    }

    let MediaDescription {
        media_streams,
        media_sources,
        chapters,
        kind,
    } = media_description(row);
    let real_frame_rate = media_streams
        .iter()
        .find(|stream| stream.stream_type == Some(MediaStreamType::Video))
        .and_then(|stream| stream.real_frame_rate);
    let has_subtitles = Some(
        media_streams
            .iter()
            .any(|s| s.stream_type == Some(MediaStreamType::Subtitle)),
    );
    let media_source_count = (!media_sources.is_empty()).then_some(media_sources.len() as i32);
    let bitrate = media_sources
        .iter()
        .filter_map(|s| s.bitrate)
        .filter(|&b| b > 0)
        .max()
        .or_else(|| {
            media_streams_safe_bitrate_bps(None, &media_streams, row.size, row.run_time_ticks)
                .and_then(|bps| i32::try_from(bps).ok())
        });
    let mime_type = if is_video_item && kind != SourceKind::StrmPlaceholder {
        media_sources
            .first()
            .and_then(|source| source.mime_type.clone())
            .or_else(|| {
                media_mime_type(normalized_container, row.path.as_deref()).map(str::to_string)
            })
    } else {
        None
    };
    ResolvedMediaFields {
        media_streams,
        media_sources,
        chapters,
        kind,
        real_frame_rate,
        has_subtitles,
        media_source_count,
        bitrate,
        mime_type,
    }
}

#[derive(Default)]
struct ResolvedImageFields {
    image_tags: std::collections::HashMap<String, String>,
    backdrop_image_tags: Vec<String>,
    primary_image_tag: Option<String>,
    primary_image_item_id: Option<String>,
    primary_image_aspect_ratio: Option<f64>,
    parent_primary_image_item_id: Option<String>,
    parent_primary_image_tag: Option<String>,
    parent_logo_item_id: Option<String>,
    parent_logo_image_tag: Option<String>,
    parent_backdrop_item_id: Option<String>,
    parent_backdrop_image_tags: Vec<String>,
    parent_thumb_item_id: Option<String>,
    parent_thumb_image_tag: Option<String>,
    series_primary_image_tag: Option<String>,
}

fn compute_primary_aspect_ratio(
    item_type: &str,
    width: Option<i32>,
    height: Option<i32>,
    has_primary_image: bool,
) -> Option<f64> {
    let video_aspect = match (width, height) {
        (Some(w), Some(h)) if w > 0 && h > 0 => Some(w as f64 / h as f64),
        _ => None,
    };
    if item_type == "Episode" {
        video_aspect.or(has_primary_image.then_some(16.0 / 9.0))
    } else if has_primary_image {
        Some(2.0 / 3.0)
    } else {
        video_aspect
    }
}

fn resolve_image_fields(
    row: &mut emby_db::models::MediaItemRow,
    id: &str,
    item_type: &str,
    mask: ProjectedDtoMask,
) -> ResolvedImageFields {
    let mut out = ResolvedImageFields::default();
    let has_images = mask.contains(ProjectedDtoMask::IMAGES);
    let has_parent_images = mask.contains(ProjectedDtoMask::PARENT_IMAGES);
    if !has_images && !has_parent_images {
        return out;
    }
    if has_images {
        out.image_tags =
            decode_jsonb_or_default(row.id, "image_tags", std::mem::take(&mut row.image_tags));
        out.primary_image_tag = out.image_tags.get("Primary").cloned();
        let has_primary = out.primary_image_tag.is_some();
        if has_primary {
            out.primary_image_item_id = Some(id.to_owned());
        }
        out.backdrop_image_tags = decode_jsonb_or_default(
            row.id,
            "backdrop_image_tags",
            std::mem::take(&mut row.backdrop_image_tags),
        );
        out.primary_image_aspect_ratio =
            compute_primary_aspect_ratio(item_type, row.width, row.height, has_primary);
    }
    if has_parent_images {
        let extra = &row.extra_data;
        let series_primary_image_tag = extra_string(extra, "SeriesPrimaryImageTag");
        let series_primary_image_item_id = extra_string(extra, "SeriesPrimaryImageItemId");
        let parent_logo_item_id = extra_string(extra, "ParentLogoItemId");
        let parent_logo_image_tag = extra_string(extra, "ParentLogoImageTag");
        let (parent_thumb_item_id, parent_thumb_image_tag) = canonical_parent_thumb(
            extra_string(extra, "ParentThumbItemId"),
            extra_string(extra, "ParentThumbImageTag"),
            series_primary_image_tag.as_deref(),
        );
        let has_primary = out.primary_image_tag.is_some();
        out.parent_primary_image_item_id = if has_primary {
            Some(id.to_owned())
        } else {
            series_primary_image_item_id.clone()
        };
        out.parent_primary_image_tag = out
            .primary_image_tag
            .clone()
            .or_else(|| series_primary_image_tag.clone());
        out.parent_logo_item_id = parent_logo_image_tag
            .as_ref()
            .and_then(|_| parent_logo_item_id.or(series_primary_image_item_id));
        out.parent_logo_image_tag = parent_logo_image_tag;
        out.parent_backdrop_item_id = extra_string(extra, "ParentBackdropItemId");
        out.parent_backdrop_image_tags = extra_or_default(extra, "ParentBackdropImageTags");
        out.parent_thumb_item_id = parent_thumb_item_id;
        out.parent_thumb_image_tag = parent_thumb_image_tag;
        out.series_primary_image_tag = series_primary_image_tag;
    }
    out
}

struct ResolvedExtraFields {
    status: Option<String>,
    critic_rating: Option<f32>,
    air_time: Option<String>,
    air_days: Vec<emby_dto::enums::DayOfWeek>,
    sort_name: Option<String>,
    forced_sort_name: Option<String>,
    lock_data: Option<bool>,
    production_locations: Vec<String>,
}

fn resolve_extra_fields(
    extra: &Value,
    row_sort_name: Option<String>,
    is_locked: bool,
    mask: ProjectedDtoMask,
) -> ResolvedExtraFields {
    let forced_sort_name = mask
        .contains(ProjectedDtoMask::FORCED_SORT_NAME)
        .then(|| trimmed_extra_string(extra, "ForcedSortName").or_else(|| row_sort_name.clone()))
        .flatten();
    let sort_name = if mask.contains(ProjectedDtoMask::SORT_NAME) {
        row_sort_name
    } else {
        None
    };
    ResolvedExtraFields {
        status: mask
            .contains(ProjectedDtoMask::STATUS)
            .then(|| extra_string(extra, "Status"))
            .flatten(),
        critic_rating: mask
            .contains(ProjectedDtoMask::CRITIC_RATING)
            .then(|| critic_rating(extra))
            .flatten(),
        air_time: mask
            .contains(ProjectedDtoMask::AIR_TIME)
            .then(|| trimmed_extra_string(extra, "AirTime"))
            .flatten(),
        air_days: if mask.contains(ProjectedDtoMask::AIR_DAYS) {
            extra_or_default(extra, "AirDays")
        } else {
            Vec::new()
        },
        sort_name,
        forced_sort_name,
        lock_data: mask.contains(ProjectedDtoMask::LOCK_DATA).then(|| {
            is_locked
                || extra
                    .get("LockData")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
        }),
        production_locations: if mask.contains(ProjectedDtoMask::PRODUCTION_LOCATIONS) {
            extra_or_default(extra, "ProductionLocations")
        } else {
            Vec::new()
        },
    }
}

fn compute_item_etag(
    id: &str,
    date_modified: Option<chrono::DateTime<chrono::Utc>>,
    series_name: &Option<String>,
    season_name: &Option<String>,
) -> String {
    // Parent renames change the displayed metadata without touching the child row.
    if series_name.is_some() || season_name.is_some() {
        stable_tag(&format!(
            "{id}:{date_modified:?}:{series_name:?}:{season_name:?}"
        ))
    } else {
        stable_tag(&format!("{id}:{date_modified:?}"))
    }
}

pub fn row_to_dto_with_server_id(
    row: emby_db::models::MediaItemRow,
    server_id: Option<&str>,
) -> BaseItemDto {
    row_to_dto_with_mask(row, server_id, ProjectedDtoMask::ALL)
}

pub(crate) fn row_to_dto_with_mask(
    mut row: emby_db::models::MediaItemRow,
    server_id: Option<&str>,
    mask: ProjectedDtoMask,
) -> BaseItemDto {
    let row_id = row.id;
    let id = row_id.to_string();
    let item_type = row.r#type.clone();
    let is_video_item = video_item_media_type(&item_type).is_some();
    let normalized_container = (mask.contains(ProjectedDtoMask::CONTAINER)
        || mask.contains(ProjectedDtoMask::MEDIA_SOURCES))
    .then(|| normalize_container_name(row.container.as_deref()))
    .flatten();
    let media = resolve_media_fields(&row, is_video_item, normalized_container.as_deref(), mask);
    let images = resolve_image_fields(&mut row, &id, &item_type, mask);
    let extra = resolve_extra_fields(&row.extra_data, row.sort_name.take(), row.is_locked, mask);

    let run_time_ticks = if media.kind == SourceKind::StrmPlaceholder {
        None
    } else {
        row.run_time_ticks
    };
    let size = if media.kind == SourceKind::StrmPlaceholder {
        Some(0)
    } else {
        row.size
    };
    let parent_id = mask
        .contains(ProjectedDtoMask::PARENT_ID)
        .then(|| {
            row.parent_id
                .or_else(|| {
                    (is_video_like(&item_type) || item_type == "Series").then_some(row.library_id)
                })
                .map(|pid| pid.to_string())
        })
        .flatten();
    let people = if row.people.as_array().is_some_and(Vec::is_empty) || row.people.is_null() {
        Vec::new()
    } else {
        normalize_people_for_item(
            &item_type,
            decode_jsonb_or_default(row_id, "people", row.people),
        )
    };
    let series_name = row.series_name;
    let season_name = if item_type == "Season" {
        Some(row.name.clone())
    } else {
        row.season_name
    };
    let etag = mask
        .contains(ProjectedDtoMask::ETAG)
        .then(|| compute_item_etag(&id, row.date_modified, &series_name, &season_name));
    let presentation_unique_key = mask
        .contains(ProjectedDtoMask::PRESENTATION_UNIQUE_KEY)
        .then(|| movie_entity_unique_key(&id, row.entity_id, &item_type, server_id));
    let file_name = mask
        .contains(ProjectedDtoMask::FILE_NAME)
        .then(|| {
            row.path.as_deref().and_then(|p| {
                std::path::Path::new(p)
                    .file_name()
                    .and_then(|s| s.to_str())
                    .map(str::to_string)
            })
        })
        .flatten();
    let studios = if mask.contains(ProjectedDtoMask::STUDIOS) {
        name_long_id_pairs_from_json(&row.studios, "studio")
    } else {
        Vec::new()
    };
    let genre_items = if mask.contains(ProjectedDtoMask::GENRE_ITEMS) {
        name_long_id_pairs_from_json(&row.genres, "genre")
    } else {
        Vec::new()
    };
    let tag_items = if mask.contains(ProjectedDtoMask::TAG_ITEMS) {
        name_long_id_pairs_from_json(&row.tags, "tag")
    } else {
        Vec::new()
    };
    let guid = mask
        .contains(ProjectedDtoMask::GUID)
        .then(|| {
            row.guid
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
        })
        .flatten();
    let full_dto = mask.contains(ProjectedDtoMask::FULL_DTO);

    BaseItemDto {
        id: Some(id.clone()),
        guid,
        server_id: server_id.map(str::to_string),
        name: Some(row.name),
        original_title: row.original_title,
        video_codec: row.video_codec,
        audio_codec: row.audio_codec,
        average_frame_rate: row.average_frame_rate,
        real_frame_rate: media.real_frame_rate,
        sort_name: extra.sort_name,
        forced_sort_name: extra.forced_sort_name,
        item_type: Some(item_type.clone()),
        etag,
        parent_id,
        series_id: row.series_id.map(|sid| sid.to_string()),
        season_id: row.season_id.map(|sid| sid.to_string()),
        series_name,
        season_name,
        index_number: row.index_number,
        index_number_end: row.index_number_end,
        parent_index_number: row.parent_index_number,
        production_year: row.production_year,
        community_rating: row.community_rating,
        critic_rating: extra.critic_rating,
        official_rating: row.official_rating,
        production_locations: extra.production_locations,
        overview: row.overview,
        run_time_ticks,
        is_folder: Some(row.is_folder),
        path: if mask.contains(ProjectedDtoMask::PATH) {
            row.path
        } else {
            None
        },
        container: if mask.contains(ProjectedDtoMask::CONTAINER) {
            normalized_container
        } else {
            None
        },
        mime_type: media.mime_type,
        size,
        bitrate: media.bitrate,
        file_name,
        width: row.width,
        height: row.height,
        provider_ids: (mask.contains(ProjectedDtoMask::PROVIDER_IDS)
            && row.provider_ids.is_object())
        .then(|| normalize_provider_ids(&row.provider_ids)),
        primary_image_tag: images.primary_image_tag,
        primary_image_item_id: images.primary_image_item_id,
        image_tags: images.image_tags,
        backdrop_image_tags: images.backdrop_image_tags,
        primary_image_aspect_ratio: images.primary_image_aspect_ratio,
        date_modified: mask
            .contains(ProjectedDtoMask::DATE_MODIFIED)
            .then(|| row.date_modified.map(emby_date))
            .flatten(),
        parent_primary_image_item_id: images.parent_primary_image_item_id,
        parent_primary_image_tag: images.parent_primary_image_tag,
        parent_logo_item_id: images.parent_logo_item_id,
        parent_logo_image_tag: images.parent_logo_image_tag,
        parent_backdrop_item_id: images.parent_backdrop_item_id,
        parent_backdrop_image_tags: images.parent_backdrop_image_tags,
        parent_thumb_item_id: images.parent_thumb_item_id,
        parent_thumb_image_tag: images.parent_thumb_image_tag,
        genres: decode_jsonb_or_default(row_id, "genres", row.genres),
        genre_items,
        studios,
        tags: decode_jsonb_or_default(row_id, "tags", row.tags),
        tag_items,
        taglines: row
            .tagline
            .into_iter()
            .filter(|value| !value.trim().is_empty())
            .collect(),
        external_urls: decode_jsonb_or_default(row_id, "external_urls", row.external_urls),
        remote_trailers: decode_jsonb_or_default(row_id, "remote_trailers", row.remote_trailers),
        locked_fields: decode_jsonb_or_default(row_id, "locked_fields", row.locked_fields),
        people,
        chapters: media.chapters,
        media_streams: media.media_streams,
        media_sources: media.media_sources,
        date_created: mask
            .contains(ProjectedDtoMask::DATE_CREATED)
            .then(|| emby_date(row.date_created)),
        premiere_date: mask
            .contains(ProjectedDtoMask::PREMIERE_DATE)
            .then(|| row.premiere_date.map(emby_date))
            .flatten(),
        end_date: mask
            .contains(ProjectedDtoMask::END_DATE)
            .then(|| row.end_date.map(emby_date))
            .flatten(),
        status: extra.status,
        air_time: extra.air_time,
        air_days: extra.air_days,
        can_delete: Some(matches!(
            item_type.as_str(),
            "Movie" | "Episode" | "Video" | "Trailer" | "Series" | "Season"
        )),
        can_download: Some(matches!(
            item_type.as_str(),
            "Movie" | "Episode" | "Video" | "Trailer"
        )),
        local_trailer_count: Some(0),
        part_count: if is_video_item { Some(1) } else { None },
        lock_data: extra.lock_data,
        enable_media_source_display: full_dto.then_some(true),
        has_subtitles: media.has_subtitles,
        is_hd: is_emby_hd_width(row.width),
        display_preferences_id: mask
            .contains(ProjectedDtoMask::DISPLAY_PREFERENCES_ID)
            .then(|| id.clone()),
        presentation_unique_key,
        display_order: (mask.contains(ProjectedDtoMask::DISPLAY_ORDER) && item_type == "Series")
            .then(|| "Aired".into()),
        supports_sync: Some(true),
        media_source_count: media.media_source_count,
        media_type: video_item_media_type(&item_type).map(String::from),
        series_primary_image_tag: images.series_primary_image_tag,
        location_type: full_dto.then_some(LocationType::FileSystem),
        play_access: full_dto.then(|| "Full".into()),
        video_type: (full_dto && is_video_item).then(|| "VideoFile".into()),
        ..Default::default()
    }
}

/// Movie versions identified as one canonical work share Emby's presentation
/// key even when their physical files live in different directories.
pub fn movie_entity_unique_key(
    item_id: &str,
    entity_id: i64,
    item_type: &str,
    server_id: Option<&str>,
) -> String {
    if item_type != "Movie" {
        return item_id.to_string();
    }

    let server_id = server_id
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(|id| id.replace('-', ""));

    match server_id {
        Some(server_id) => format!("p-linlang-Movie-{entity_id}-{server_id}"),
        None => format!("p-linlang-Movie-{entity_id}"),
    }
}

/// Emby uses the encoded video width for the `IsHD` projection and filter.
/// A portrait 1080x1920 file is therefore SD for this purpose, while a
/// 1280x544 file is HD.
pub fn is_emby_hd_width(width: Option<i32>) -> Option<bool> {
    width.map(|value| value >= 1280)
}

pub fn canonical_parent_thumb(
    item_id: Option<String>,
    image_tag: Option<String>,
    series_primary_image_tag: Option<&str>,
) -> (Option<String>, Option<String>) {
    if image_tag.as_deref() == series_primary_image_tag {
        (None, None)
    } else {
        (item_id, image_tag)
    }
}

pub fn normalize_media_streams(streams: Vec<MediaStream>) -> Vec<MediaStream> {
    normalize_stored_media_streams(streams, None)
}

fn normalize_stored_media_streams(
    mut streams: Vec<MediaStream>,
    stored: Option<&Value>,
) -> Vec<MediaStream> {
    for (position, stream) in streams.iter_mut().enumerate() {
        let stream_type = stream
            .stream_type
            .clone()
            .unwrap_or(MediaStreamType::Unknown);
        // The DTO's bool default cannot distinguish an absent legacy flag
        // from an explicit false. Read the corresponding JSON before sorting.
        if stream_type == MediaStreamType::Subtitle
            && let Some(raw) = stored.and_then(|rows| rows.get(position))
            && let Some(external) = emby_core::media_info::subtitle_is_external(raw)
        {
            stream.is_external = external;
        }
        stream.protocol.get_or_insert(MediaProtocol::File);

        if stream.display_language.is_none() {
            stream.display_language = stream.language.as_deref().map(display_language);
        }

        if stream.display_title.is_none() {
            stream.display_title = Some(match stream_type {
                MediaStreamType::Video => build_video_display_title(stream),
                MediaStreamType::Audio => build_audio_display_title(stream),
                MediaStreamType::Subtitle => build_subtitle_display_title(stream),
                _ => stream
                    .codec
                    .clone()
                    .or_else(|| stream.title.clone())
                    .unwrap_or_else(|| "Unknown".into()),
            });
        }

        if stream_type == MediaStreamType::Subtitle {
            let codec = stream.codec.as_deref().unwrap_or_default().to_lowercase();
            stream.is_text_subtitle_stream |= matches!(
                codec.as_str(),
                "srt" | "subrip" | "ass" | "ssa" | "vtt" | "webvtt" | "ttml"
            );
            stream.supports_external_stream |= stream.is_external;
        }
    }
    streams
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SourceKind {
    File,
    StrmPlaceholder,
    StrmWithMetadata,
}

struct MediaDescription {
    media_streams: Vec<MediaStream>,
    media_sources: Vec<MediaSourceInfo>,
    chapters: Vec<emby_dto::media_source::ChapterInfo>,
    kind: SourceKind,
}

pub fn row_to_media_sources(row: &emby_db::models::MediaItemRow) -> Vec<MediaSourceInfo> {
    media_description(row).media_sources
}

pub fn playback_media_sources_for_row(row: &emby_db::models::MediaItemRow) -> Vec<MediaSourceInfo> {
    let mut description = media_description(row);
    if description.kind != SourceKind::File {
        // Browsing may show the STRM wrapper. Playback needs a real container.
        let fallback = strm_playback_container(&description.media_sources, row);
        for source in &mut description.media_sources {
            if source.container.as_deref().is_none_or(|c| c == "strm") {
                source.container.clone_from(&fallback);
            }
            source.size.get_or_insert(0);
        }
    }
    description.media_sources
}

fn media_description(row: &emby_db::models::MediaItemRow) -> MediaDescription {
    let mut sources: Vec<MediaSourceInfo> =
        decode_jsonb_or_default(row.id, "media_sources", &row.media_sources);
    let streams = normalize_stored_media_streams(
        decode_jsonb_or_default(row.id, "media_streams", &row.media_streams),
        Some(&row.media_streams),
    );
    let kind = if !is_strm_item_row(row) {
        SourceKind::File
    } else if strm_item_has_target_media_info(row, &sources, &streams) {
        SourceKind::StrmWithMetadata
    } else {
        SourceKind::StrmPlaceholder
    };
    let chapters = normalized_chapters_for_item(row.id, &row.chapters);
    if sources.is_empty()
        && (kind != SourceKind::File || video_item_media_type(&row.r#type).is_some())
    {
        sources.push(MediaSourceInfo::default());
    }
    let item_id = row.id.to_string();
    for (index, source) in sources.iter_mut().enumerate() {
        // Preserve explicit alternate IDs, always derive the primary from its version.
        if index == 0 || source.id.as_deref().is_none_or(|id| id == item_id) {
            source.id = Some(format!("mediasource_{item_id}"));
        }
        source.item_id = Some(item_id.clone());
        // Never let a signed URL captured by an old probe override the current target.
        if let Some(target) = row.strm_target() {
            source.path = Some(target.to_owned());
        } else if source.path.is_none() {
            source.path.clone_from(&row.path);
        }
        let protocol = source
            .path
            .as_deref()
            .map(MediaProtocol::for_path)
            .unwrap_or_default();
        source.is_remote = protocol.is_remote();
        source.protocol = Some(protocol);
        source.source_type.get_or_insert(MediaSourceType::Default);
        source.supports_transcoding = true;
        source.supports_direct_stream = true;
        source.supports_direct_play = true;
        source.supports_probing = true;
        source.add_api_key_to_direct_stream_url.get_or_insert(false);
        source.has_mixed_protocols.get_or_insert(false);
        // Delivery URLs are request-specific, including the session, token and selected tracks.
        source.direct_stream_url = None;
        source.transcoding_url = None;
        if source.chapters.is_empty() {
            source.chapters.clone_from(&chapters);
        }
        if kind == SourceKind::File {
            if source.name.as_deref().is_none_or(|s| s.trim().is_empty()) {
                source.name = media_source_name(row, source.path.as_deref());
            }
            source.video_type.get_or_insert_with(|| "VideoFile".into());
        } else {
            source.name = source.path.as_deref().and_then(display_media_source_name);
            source.video_type = None;
            source.default_subtitle_stream_index = None;
        }
        if kind == SourceKind::StrmPlaceholder {
            source.container = Some("strm".into());
            source.mime_type = None;
            source.size = Some(0);
            source.run_time_ticks = None;
            source.bitrate = None;
            source.default_audio_stream_index = None;
            continue;
        }

        source.container = normalize_container_name(source.container.as_deref())
            .or_else(|| normalize_container_name(row.container.as_deref()));
        if source
            .mime_type
            .as_deref()
            .is_none_or(|s| s.trim().is_empty())
        {
            source.mime_type = media_mime_type(source.container.as_deref(), source.path.as_deref())
                .map(str::to_owned);
        }
        source.size = source.size.or(row.size);
        source.run_time_ticks = row.run_time_ticks;
        source.media_streams = if source.media_streams.is_empty() {
            streams.clone()
        } else {
            normalize_stored_media_streams(
                std::mem::take(&mut source.media_streams),
                row.media_sources
                    .get(index)
                    .and_then(|source| source.get("MediaStreams")),
            )
        };
        fill_stream_defaults(source, kind);
    }
    MediaDescription {
        media_streams: streams,
        media_sources: sources,
        chapters,
        kind,
    }
}

fn fill_stream_defaults(source: &mut MediaSourceInfo, kind: SourceKind) {
    source.bitrate = media_source_safe_bitrate_bps(source).and_then(|bps| i32::try_from(bps).ok());
    let streams = &source.media_streams;
    source.default_audio_stream_index = source.default_audio_stream_index.or_else(|| {
        streams
            .iter()
            .find(|s| s.stream_type == Some(MediaStreamType::Audio) && s.is_default)
            .or_else(|| {
                streams
                    .iter()
                    .find(|s| s.stream_type == Some(MediaStreamType::Audio))
            })
            .map(|s| s.index)
    });
    if kind == SourceKind::File && source.default_subtitle_stream_index.is_none() {
        source.default_subtitle_stream_index = streams
            .iter()
            .find(|s| s.stream_type == Some(MediaStreamType::Subtitle) && s.is_default)
            .map(|s| s.index);
    }
}

fn normalized_chapters_for_item(
    item_id: i64,
    value: &Value,
) -> Vec<emby_dto::media_source::ChapterInfo> {
    let mut chapters: Vec<emby_dto::media_source::ChapterInfo> =
        decode_jsonb_or_default(item_id, "chapters", value);
    for (index, chapter) in chapters.iter_mut().enumerate() {
        chapter.chapter_index.get_or_insert(index as i32);
    }
    chapters
}

fn video_item_media_type(item_type: &str) -> Option<&'static str> {
    matches!(item_type, "Movie" | "Episode" | "Video" | "Trailer").then_some("Video")
}

fn container_from_path(path: &str) -> Option<String> {
    let without_query = path
        .split(['?', '#'])
        .next()
        .unwrap_or(path)
        .trim_end_matches('/');
    std::path::Path::new(without_query)
        .extension()
        .and_then(|v| v.to_str())
        .and_then(|v| normalize_container_name(Some(v)))
}

fn strm_playback_container(
    stored_sources: &[MediaSourceInfo],
    row: &emby_db::models::MediaItemRow,
) -> Option<String> {
    stored_sources
        .iter()
        .find_map(|s| {
            s.container
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty() && !v.eq_ignore_ascii_case("strm"))
                .and_then(|v| normalize_container_name(Some(v)))
        })
        .or_else(|| {
            row.container
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty() && !v.eq_ignore_ascii_case("strm"))
                .and_then(|v| normalize_container_name(Some(v)))
        })
        .or_else(|| row.play_path().and_then(container_from_path))
}

fn is_strm_item_row(row: &emby_db::models::MediaItemRow) -> bool {
    row.strm_target().is_some()
        || row
            .path
            .as_deref()
            .is_some_and(|path| emby_core::media_info::is_strm_file(Path::new(path)))
}

fn has_non_strm_container(value: Option<&str>) -> bool {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .is_some_and(|value| !value.eq_ignore_ascii_case("strm"))
}

fn strm_row_has_scalar_media_info(row: &emby_db::models::MediaItemRow) -> bool {
    row.size.is_some_and(|size| size > 0)
        || row.run_time_ticks.is_some_and(|ticks| ticks > 0)
        || has_non_strm_container(row.container.as_deref())
        || row
            .video_codec
            .as_deref()
            .is_some_and(|codec| !codec.trim().is_empty())
        || row
            .audio_codec
            .as_deref()
            .is_some_and(|codec| !codec.trim().is_empty())
        || row.width.is_some_and(|width| width > 0)
        || row.height.is_some_and(|height| height > 0)
}

fn strm_item_has_target_media_info(
    row: &emby_db::models::MediaItemRow,
    sources: &[MediaSourceInfo],
    streams: &[MediaStream],
) -> bool {
    strm_row_has_scalar_media_info(row)
        || !streams.is_empty()
        || sources.iter().any(|source| {
            source.size.is_some_and(|size| size > 0)
                || source.run_time_ticks.is_some_and(|ticks| ticks > 0)
                || has_non_strm_container(source.container.as_deref())
                || !source.media_streams.is_empty()
        })
}

fn normalize_container_name(container: Option<&str>) -> Option<String> {
    container.map(str::trim).filter(|s| !s.is_empty()).map(|s| {
        match s.to_ascii_lowercase().as_str() {
            "matroska" => "mkv".to_string(),
            "quicktime" | "mov,mp4,m4a,3gp,3g2,mj2" => "mp4".to_string(),
            other => other.to_string(),
        }
    })
}

pub fn display_media_source_name(path: &str) -> Option<String> {
    let path_without_query = path
        .split(['?', '#'])
        .next()
        .unwrap_or(path)
        .trim_end_matches('/');
    let file_component = path_without_query.rsplit('/').next()?;

    // Remote STRM targets can carry an entire original path in their final URL
    // component (for example cd2's `%2F115%2F...%2Fmovie.mkv`). Decode only the
    // display component; the stored target and playback URL must remain verbatim.
    let decoded_component = if path_without_query.contains("://") {
        urlencoding::decode(file_component)
            .map(|value| value.into_owned())
            .unwrap_or_else(|_| file_component.to_string())
    } else {
        file_component.to_string()
    };

    std::path::Path::new(&decoded_component)
        .file_stem()
        .and_then(|name| name.to_str())
        .map(str::to_string)
}

fn media_source_name(row: &emby_db::models::MediaItemRow, path: Option<&str>) -> Option<String> {
    path.and_then(display_media_source_name)
        .or_else(|| row.path.as_deref().and_then(display_media_source_name))
        .or_else(|| Some(row.name.clone()))
}

fn build_video_display_title(stream: &MediaStream) -> String {
    let mut parts = Vec::new();
    if let Some(height) = stream.height {
        parts.push(if height >= 2160 {
            "4K".into()
        } else if height >= 1080 {
            "1080p".into()
        } else if height >= 720 {
            "720p".into()
        } else {
            format!("{height}p")
        });
    }
    if matches!(stream.extended_video_type, Some(ExtendedVideoTypes::Hdr10)) {
        parts.push("HDR 10".into());
    } else if stream
        .video_range
        .as_deref()
        .map(|v| v.to_lowercase().contains("hdr"))
        .unwrap_or(false)
    {
        parts.push(stream.video_range.clone().unwrap_or_default());
    }
    if let Some(codec) = stream.codec.as_deref() {
        parts.push(codec.to_uppercase());
    }
    if parts.is_empty() {
        "Video".into()
    } else {
        parts.join(" ")
    }
}

fn build_audio_display_title(stream: &MediaStream) -> String {
    let mut title = Vec::new();
    if let Some(lang) = stream.language.as_deref() {
        title.push(display_language(lang));
    }
    // AAC-LC is the normal AAC profile.  Emby presents it as "AAC", not the
    // implementation detail "LC"; exposing only the latter makes clients
    // show a misleading "LC stereo" label.
    let profile_is_baseline_aac = stream
        .codec
        .as_deref()
        .is_some_and(|codec| codec.eq_ignore_ascii_case("aac"))
        && stream
            .profile
            .as_deref()
            .is_some_and(|profile| profile.eq_ignore_ascii_case("lc"));
    if let Some(profile) = stream
        .profile
        .as_deref()
        .filter(|value| !value.is_empty() && !profile_is_baseline_aac)
    {
        title.push(profile.to_string());
    } else if let Some(codec) = stream.codec.as_deref() {
        title.push(codec.to_uppercase());
    }
    if let Some(layout) = stream.channel_layout.as_deref() {
        title.push(layout.to_string());
    } else if let Some(channels) = stream.channels {
        title.push(match channels {
            1 => "mono".into(),
            2 => "stereo".into(),
            n => format!("{n} ch"),
        });
    }
    if stream.is_default {
        title.push("(默认)".into());
    }
    if title.is_empty() {
        "Audio".into()
    } else {
        title.join(" ")
    }
}

fn build_subtitle_display_title(stream: &MediaStream) -> String {
    let mut title = Vec::new();
    if let Some(lang) = stream.language.as_deref() {
        title.push(display_subtitle_language(lang, stream.title.as_deref()));
    }
    if let Some(codec) = stream.codec.as_deref() {
        let codec = codec.to_uppercase();
        if stream.is_default {
            title.push(format!("(默认 {codec})"));
        } else {
            title.push(format!("({codec})"));
        }
    } else if stream.is_default {
        title.push("(默认)".into());
    }
    if stream.is_forced {
        title.push("(强制)".into());
    }
    if title.is_empty() {
        "Subtitle".into()
    } else {
        title.join(" ")
    }
}

fn display_subtitle_language(code: &str, title: Option<&str>) -> String {
    if let Some(title) = title {
        if title.contains("简体") || title.contains("简體") {
            return "Chinese Simplified".into();
        }
        if title.contains("繁体") || title.contains("繁體") {
            return "Chinese Traditional".into();
        }
    }
    display_language(code)
}

fn display_language(code: &str) -> String {
    match code.to_lowercase().as_str() {
        "chi" | "zho" | "zh" | "chs" | "cht" | "cn" | "zh-cn" | "zh-hans" => "Chinese",
        "eng" | "en" | "en-us" | "en-gb" => "English",
        "jpn" | "ja" | "jp" => "Japanese",
        "kor" | "ko" | "kr" => "Korean",
        "fre" | "fra" | "fr" => "French",
        "ger" | "deu" | "de" => "German",
        "spa" | "es" => "Spanish",
        "ita" | "it" => "Italian",
        "und" | "" => "Undetermined",
        other => other,
    }
    .to_string()
}

fn normalize_people(people: Vec<BaseItemPerson>) -> Vec<BaseItemPerson> {
    people
        .into_iter()
        .map(|mut person| {
            normalize_person_identity(&mut person);
            person
        })
        .collect()
}

pub fn normalize_people_for_item(
    item_type: &str,
    people: Vec<BaseItemPerson>,
) -> Vec<BaseItemPerson> {
    normalize_people(people)
        .into_iter()
        .filter_map(|mut person| {
            if item_type == "Episode" {
                if person.person_type.as_deref() == Some("Actor") {
                    person.person_type = Some("GuestStar".into());
                }
                if !person_has_primary_image(&person) {
                    return None;
                }
            }
            rewrite_person_public_id(&mut person);
            person
                .id
                .as_deref()
                .is_some_and(|id| !id.is_empty())
                .then_some(person)
        })
        .collect()
}

fn normalize_person_identity(person: &mut BaseItemPerson) {
    if person.id.as_deref().map(str::trim).unwrap_or("").is_empty()
        && let Some(name) = person
            .name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    {
        person.id = Some(format!("person-{}", stable_tag(name)));
    }
}

fn person_has_primary_image(person: &BaseItemPerson) -> bool {
    person
        .primary_image_tag
        .as_deref()
        .map(str::trim)
        .is_some_and(|tag| !tag.is_empty())
}

pub fn rewrite_person_public_id(person: &mut BaseItemPerson) {
    // Prefer the materialized decimal public ID. When a credit has not been
    // projected yet, never omit `Id` (strict-typed clients such as Flutter/Dart
    // cast `Id` as non-null `String`) and never emit either a synthetic number
    // that could collide with an unrelated media item or a raw provider key.
    if let Some(public_id) = public_person_id(person) {
        person.id = Some(public_id);
        return;
    }

    let fallback_seed = person
        .id
        .as_deref()
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .or_else(|| {
            person
                .name
                .as_deref()
                .map(str::trim)
                .filter(|name| !name.is_empty())
        });

    person.id = fallback_seed.map(|seed| {
        if seed.starts_with("person-") {
            seed.to_string()
        } else {
            format!("person-{}", stable_tag(seed))
        }
    });
}

pub fn public_person_id(person: &BaseItemPerson) -> Option<String> {
    person
        .public_id
        .as_deref()
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(ToOwned::to_owned)
}

pub fn stable_numeric_id(value: &str) -> i64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in value.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash % 2_147_483_647) as i64
}

fn name_long_id_pairs_from_json(value: &Value, namespace: &str) -> Vec<NameLongIdPair> {
    let Some(entries) = value.as_array() else {
        return Vec::new();
    };

    entries
        .iter()
        .filter_map(|entry| {
            if let Some(name) = entry
                .as_str()
                .map(str::trim)
                .filter(|name| !name.is_empty())
            {
                return Some(NameLongIdPair {
                    name: Some(name.to_string()),
                    id: Some(stable_numeric_id(&format!("{namespace}:{name}"))),
                });
            }

            let object = entry.as_object()?;
            let name = object
                .get("Name")
                .or_else(|| object.get("name"))
                .and_then(|value| value.as_str())
                .map(str::trim)
                .filter(|name| !name.is_empty())?
                .to_string();
            // Always derive Linlang's own deterministic numeric ID from the
            // canonical name rather than echoing a foreign source server's
            // imported `Id` (which `GenreIds`/`StudioIds` cannot resolve).
            let id = stable_numeric_id(&format!("{namespace}:{name}"));
            Some(NameLongIdPair {
                name: Some(name),
                id: Some(id),
            })
        })
        .collect()
}

pub fn is_video_like(item_type: &str) -> bool {
    matches!(item_type, "Movie" | "Episode" | "Video" | "Trailer")
}

/// Canonical media container -> MIME mapping shared across streaming,
/// `MediaSourceInfo`, and `BaseItemDto`.
fn known_container_mime(container: &str) -> Option<&'static str> {
    for candidate in container.split(',') {
        let mime = match candidate
            .trim()
            .trim_start_matches('.')
            .to_ascii_lowercase()
            .as_str()
        {
            "mp4" | "m4v" => Some("video/mp4"),
            "mkv" | "matroska" => Some("video/x-matroska"),
            "ts" | "m2ts" | "mts" | "mpegts" => Some("video/mp2t"),
            "webm" => Some("video/webm"),
            "mov" | "qt" => Some("video/quicktime"),
            "avi" => Some("video/x-msvideo"),
            "wmv" | "asf" => Some("video/x-ms-wmv"),
            "flv" => Some("video/x-flv"),
            "mpg" | "mpeg" => Some("video/mpeg"),
            "m4s" => Some("video/iso.segment"),
            "vtt" | "webvtt" => Some("text/vtt"),
            "mp3" => Some("audio/mpeg"),
            "aac" => Some("audio/aac"),
            "m4a" => Some("audio/mp4"),
            "ogg" | "oga" => Some("audio/ogg"),
            "flac" => Some("audio/flac"),
            "wav" => Some("audio/wav"),
            "m3u8" => Some("application/x-mpegURL"),
            _ => None,
        };
        if mime.is_some() {
            return mime;
        }
    }
    None
}

/// Container -> HTTP `Content-Type`, falling back to `application/octet-stream`.
pub fn container_to_mime(container: &str) -> &'static str {
    known_container_mime(container).unwrap_or("application/octet-stream")
}

/// Infer a concrete MIME type for a media source from its container or path
/// extension (ignoring `.strm` wrappers and unknown extensions).
pub fn media_mime_type(container: Option<&str>, path: Option<&str>) -> Option<&'static str> {
    if let Some(container) = container
        && !container.eq_ignore_ascii_case("strm")
        && let Some(mime) = known_container_mime(container)
    {
        return Some(mime);
    }
    let ext = path
        .and_then(|value| value.split('?').next())
        .and_then(|value| Path::new(value).extension())
        .and_then(|value| value.to_str())?;
    if ext.eq_ignore_ascii_case("strm") {
        return None;
    }
    known_container_mime(ext)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_subtitle_paths_are_classified_before_the_dto_loses_the_flag() {
        use serde_json::json;
        let mut row = emby_db::sample_media_row(false, json!([]), json!({}));
        row.path = Some("/movie.mkv".into());
        row.media_streams = json!([
            {"Type":"Subtitle", "Index":2, "Path":"old.srt"},
            {"Type":"Subtitle", "Index":3, "Path":"old.mkv"},
            {"Type":"Subtitle", "Index":4, "Path":"old.srt", "IsExternal":false}
        ]);
        row.media_sources = json!([{}, {"Id":"alias", "MediaStreams":[
            {"Type":"Subtitle", "Index":2, "Path":"other.mkv"},
            {"Type":"Subtitle", "Index":3, "Path":"other.ASS"}
        ]}]);
        let playback = playback_media_sources_for_row(&row);
        let dto = row_to_dto(row);
        let flags =
            |streams: &[MediaStream]| streams.iter().map(|s| s.is_external).collect::<Vec<_>>();
        assert_eq!(flags(&dto.media_streams), [true, false, false]);
        for sources in [dto.media_sources, playback] {
            assert_eq!(flags(&sources[0].media_streams), [true, false, false]);
            assert_eq!(flags(&sources[1].media_streams), [false, true]);
        }
    }

    #[test]
    fn detail_and_playback_describe_the_same_version_timeline() {
        use serde_json::json;
        let mut row = emby_db::sample_media_row(false, json!([]), json!({}));
        row.path = Some("/movie.mkv".into());
        row.run_time_ticks = Some(24_000_000_000);
        row.media_sources = json!([{"Id":"file"}, {"Id":"alias"}]);
        let dto = row_to_dto(row);
        assert_eq!(dto.run_time_ticks, Some(24_000_000_000));
        assert_eq!(dto.media_sources.len(), 2);
        for source in dto.media_sources {
            assert_eq!(source.run_time_ticks, dto.run_time_ticks);
        }
    }

    #[test]
    fn stream_limit_projects_only_remote_sources_in_cached_and_typed_details() {
        let mut row =
            emby_db::sample_media_row(false, serde_json::json!([]), serde_json::json!({}));
        row.path = Some("/media/film.mkv".into());
        row.media_sources = serde_json::json!([
            {"Path":"/media/film.mkv"},
            {"Path":"https://media.invalid/film.mp4?token=secret", "Id":"remote"}
        ]);
        let mut access = crate::access::UserAccessContext {
            is_admin: false,
            can_download: false,
            can_delete: false,
            stream_limited: false,
            visible_library_ids: vec![row.library_id],
            parental_rating_limit: None,
            tag_visibility_policy: None,
            block_unrated: Default::default(),
        };
        let unrestricted = access.item_dto(row.clone(), "server");
        assert!(unrestricted.media_sources[1].supports_direct_play);
        let mut cached = serde_json::json!(unrestricted);
        access.stream_limited = true;
        access.apply_stream_limit_to_detail(&mut cached);
        let limited = access.item_dto(row, "server");
        assert_eq!(cached, serde_json::json!(limited));
        assert_eq!(
            limited.media_sources[0].path,
            unrestricted.media_sources[0].path
        );
        assert!(limited.media_sources[0].supports_direct_play);
        assert!(limited.media_sources[1].path.is_none());
        assert!(!limited.media_sources[1].supports_direct_play);
    }

    #[test]
    fn catalog_and_playback_share_the_current_target_and_version_identity() {
        use serde_json::json;
        let mut row = emby_db::sample_media_row(false, json!([]), json!({}));
        row.path = Some("/movie.strm".into());
        row.strm_target = Some("https://cdn/movie.mkv?token=new".into());
        row.media_sources = json!([{
            "Path": "https://cdn/movie.mkv?token=old", "Protocol": "File",
            "DirectStreamUrl": "/old", "TranscodingUrl": "/old-session",
        }]);
        let catalog = row_to_media_sources(&row);
        let playback = playback_media_sources_for_row(&row);
        for source in [&catalog[0], &playback[0]] {
            assert_eq!(source.path.as_deref(), row.play_path());
            assert_eq!(source.id.as_deref(), Some("mediasource_1"));
            assert_eq!(source.item_id.as_deref(), Some("1"));
            assert!(source.is_remote);
            assert_eq!(source.protocol, Some(MediaProtocol::Http));
            assert!(source.direct_stream_url.is_none() && source.transcoding_url.is_none());
        }
        assert_eq!(catalog[0].container.as_deref(), Some("strm"));
        assert_eq!(playback[0].container.as_deref(), Some("mkv"));
        row.strm_target = Some("/files/new.mp4".into());
        row.media_streams = json!([{"Type":"Audio", "Index":3, "IsDefault":true}]);
        let playback = playback_media_sources_for_row(&row);
        assert!(!playback[0].is_remote);
        assert_eq!(playback[0].default_audio_stream_index, Some(3));
        assert_eq!(playback[0].container.as_deref(), Some("mp4"));
    }

    #[test]
    fn extra_fields_keep_distinct_string_and_typed_defaults() {
        let extra = serde_json::json!({
            "SeriesName": "  ",
            "ForcedSortName": "  Title  ",
            "AirTime": "  ",
            "ProductionLocations": ["London", 5]
        });
        assert_eq!(extra_string(&extra, "SeriesName").as_deref(), Some("  "));
        assert_eq!(
            trimmed_extra_string(&extra, "ForcedSortName").as_deref(),
            Some("Title")
        );
        assert_eq!(trimmed_extra_string(&extra, "AirTime"), None);
        assert!(extra_or_default::<Vec<String>>(&extra, "ProductionLocations").is_empty());
        assert!(extra_or_default::<Vec<String>>(&extra, "Missing").is_empty());
    }

    #[test]
    fn stream_limit_redacts_strm_paths_and_mkv_missing_video_bitrate_uses_size_duration() {
        let make_strm_row = |probed_container: Option<&str>,
                             bitrate: Option<i32>,
                             streams: Value,
                             size: Option<i64>,
                             ticks: Option<i64>| {
            let mut row =
                emby_db::sample_media_row(false, serde_json::json!([]), serde_json::json!({}));
            row.path = Some("/media/movie.strm".into());
            row.strm_target = Some("https://cdn.example/secret-movie.mkv?token=abc".into());
            row.container = probed_container.map(str::to_owned);
            row.size = size;
            row.run_time_ticks = ticks;
            row.media_streams = streams.clone();
            row.media_sources = serde_json::json!([{
                "Path": "https://cdn.example/secret-movie.mkv?token=abc",
                "Bitrate": bitrate,
                "Size": size,
                "RunTimeTicks": ticks,
                "MediaStreams": streams,
            }]);
            row
        };

        let unlimited = crate::access::UserAccessContext {
            is_admin: false,
            can_download: false,
            can_delete: false,
            stream_limited: false,
            visible_library_ids: vec![1],
            parental_rating_limit: None,
            tag_visibility_policy: None,
            block_unrated: Default::default(),
        };
        let stream_limited = crate::access::UserAccessContext {
            stream_limited: true,
            ..unlimited.clone()
        };

        // Standard Emby semantics: without SimultaneousStreamLimit, browse/detail DTOs
        // preserve STRM URLs (including unprobed or high-bitrate STRMs).
        let over_cap_row = make_strm_row(
            Some("mkv"),
            Some(20_000_000),
            serde_json::json!([]),
            None,
            None,
        );
        let unlimited_dto = unlimited.item_dto(over_cap_row.clone(), "srv");
        assert!(unlimited_dto.media_sources[0].path.is_some());
        assert!(unlimited_dto.media_sources[0].supports_direct_play);

        let unprobed_row = make_strm_row(None, None, serde_json::json!([]), None, None);
        let unlimited_unprobed = unlimited.item_dto(unprobed_row, "srv");
        assert!(unlimited_unprobed.media_sources[0].path.is_some());
        assert!(unlimited_unprobed.media_sources[0].supports_direct_play);

        // SimultaneousStreamLimit > 0 still redacts remote MediaSources[*].Path and
        // direct remote item.Path across both typed and cached detail DTOs.
        let limited_dto = stream_limited.item_dto(over_cap_row.clone(), "srv");
        assert_eq!(limited_dto.path.as_deref(), Some("/media/movie.strm"));
        assert!(limited_dto.media_sources[0].path.is_none());
        assert!(!limited_dto.media_sources[0].supports_direct_play);

        let mut cached_detail = serde_json::json!(unlimited_dto);
        stream_limited.apply_stream_limit_to_detail(&mut cached_detail);
        assert_eq!(cached_detail, serde_json::json!(limited_dto));

        let mut direct_remote_row = over_cap_row;
        direct_remote_row.path = Some("https://cdn.example/secret-movie.mkv?token=abc".into());
        direct_remote_row.strm_target = None;
        let limited_direct = stream_limited.item_dto(direct_remote_row, "srv");
        assert!(limited_direct.path.is_none());
        assert!(limited_direct.media_sources[0].path.is_none());

        // C6.3a remains intact: MKV missing video BitRate (audio-only 384 kbps tag +
        // 44 Mbps size/duration) falls through to size/duration instead of summing audio only.
        let mkv_missing_vbr = make_strm_row(
            Some("mkv"),
            None,
            serde_json::json!([
                {"Type": "Video", "Index": 0, "Codec": "h264"},
                {"Type": "Audio", "Index": 1, "Codec": "ac3", "BitRate": 384_000}
            ]),
            Some(5_500_000_000),
            Some(1_000 * 10_000_000),
        );
        let mkv_dto = unlimited.item_dto(mkv_missing_vbr, "srv");
        assert_eq!(mkv_dto.media_sources[0].bitrate, Some(44_000_000));
        assert_eq!(mkv_dto.bitrate, Some(44_000_000));
    }

    #[test]
    fn viewer_capabilities_clip_media_delete_and_download_without_affecting_lists() {
        let mut trailer =
            emby_db::sample_media_row(false, serde_json::json!([]), serde_json::json!({}));
        trailer.r#type = "Trailer".into();
        let denied = crate::access::UserAccessContext {
            is_admin: false,
            can_download: false,
            can_delete: false,
            stream_limited: false,
            visible_library_ids: vec![1],
            parental_rating_limit: None,
            tag_visibility_policy: None,
            block_unrated: Default::default(),
        };
        let denied_dto = denied.item_dto(trailer.clone(), "srv");
        assert_eq!(denied_dto.can_download, Some(false));
        assert_eq!(denied_dto.can_delete, Some(false));

        let allowed = crate::access::UserAccessContext {
            can_download: true,
            can_delete: true,
            ..denied.clone()
        };
        let allowed_dto = allowed.item_dto(trailer, "srv");
        assert_eq!(allowed_dto.can_download, Some(true));
        assert_eq!(allowed_dto.can_delete, Some(true));

        let mut box_set = BaseItemDto {
            item_type: Some("BoxSet".into()),
            can_delete: Some(true),
            can_download: Some(false),
            ..Default::default()
        };
        let mut playlist = BaseItemDto {
            item_type: Some("Playlist".into()),
            can_delete: Some(true),
            can_download: Some(false),
            ..Default::default()
        };
        denied.apply_viewer_capabilities(std::slice::from_mut(&mut box_set));
        denied.apply_viewer_capabilities(std::slice::from_mut(&mut playlist));
        assert_eq!(box_set.can_delete, Some(true));
        assert_eq!(playlist.can_delete, Some(true));
    }

    #[test]
    fn row_to_dto_leniently_normalizes_mixed_provider_ids_without_dropping_valid_keys() {
        use serde_json::json;
        use std::collections::HashMap;

        let mut row = emby_db::sample_media_row(false, json!([]), json!({}));
        row.provider_ids = json!({
            "Tmdb": 123,
            "Imdb": null,
            "Tvdb": "456",
            "CustomKey": "  val  ",
            "Blank": "   ",
        });
        let dto = row_to_dto(row);
        assert_eq!(
            dto.provider_ids,
            Some(HashMap::from([
                ("Tmdb".into(), "123".into()),
                ("Tvdb".into(), "456".into()),
                ("CustomKey".into(), "val".into()),
            ]))
        );

        let mut null_row = emby_db::sample_media_row(false, json!([]), json!({}));
        null_row.provider_ids = Value::Null;
        assert_eq!(row_to_dto(null_row).provider_ids, None);
    }
}
