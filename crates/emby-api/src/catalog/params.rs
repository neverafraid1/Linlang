//! Emby item query parameters and page envelopes shared across HTTP routes.
use crate::{
    ApiError, ApiResult,
    access::{UserAccessContext, emby_guid_format_error},
    resource_ids::{is_well_formed_media_id, parse_media_id},
};
use axum::{Json, extract::Path, response::IntoResponse};
use serde::Deserialize;
use serde_json::{Value, json};

fn csv_tokens(value: Option<&str>) -> impl Iterator<Item = &str> {
    value
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|token| !token.is_empty())
}

pub(crate) fn csv_values(value: Option<&str>) -> Vec<String> {
    csv_tokens(value).map(str::to_string).collect()
}

pub(crate) fn has_item_filter(filters: Option<&str>, needle: &str) -> bool {
    csv_tokens(filters).any(|filter| filter.eq_ignore_ascii_case(needle))
}

pub(crate) fn played_filter(explicit: Option<bool>, filters: Option<&str>) -> Option<bool> {
    explicit.or_else(|| {
        if has_item_filter(filters, "IsPlayed") {
            Some(true)
        } else {
            has_item_filter(filters, "IsUnplayed").then_some(false)
        }
    })
}

pub(crate) fn favorite_filter(explicit: Option<bool>, filters: Option<&str>) -> Option<bool> {
    explicit.or_else(|| has_item_filter(filters, "IsFavorite").then_some(true))
}

pub(crate) fn resumable_filter(explicit: Option<bool>, filters: Option<&str>) -> Option<bool> {
    explicit.or_else(|| has_item_filter(filters, "IsResumable").then_some(true))
}

fn resolve_media_types_item_types(media_types: Option<&str>) -> Option<Vec<String>> {
    let requested = csv_values(media_types);
    if requested.is_empty() {
        return None;
    }
    let wants_video = requested.iter().any(|mt| mt.eq_ignore_ascii_case("Video"));
    if wants_video {
        Some(vec![
            "Movie".into(),
            "Episode".into(),
            "Video".into(),
            "Trailer".into(),
        ])
    } else {
        Some(Vec::new())
    }
}

/// Intersects `include_types` with the canonical item types corresponding to
/// Emby's `MediaTypes` query parameter. Returns `true` when the intersection
/// is empty (forcing an empty query result).
pub(crate) fn intersect_media_types(
    include_types: &mut Vec<String>,
    media_types: Option<&str>,
    lowercase: bool,
) -> bool {
    let Some(media_type_items) = resolve_media_types_item_types(media_types) else {
        return false;
    };
    if media_type_items.is_empty() {
        return true;
    }
    if include_types.is_empty() {
        *include_types = if lowercase {
            media_type_items
                .into_iter()
                .map(|value| value.to_ascii_lowercase())
                .collect()
        } else {
            media_type_items
        };
        return false;
    }
    include_types.retain(|item_type| {
        media_type_items
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(item_type))
    });
    include_types.is_empty()
}

pub(crate) fn canonical_item_types(value: Option<&str>) -> Vec<String> {
    csv_tokens(value)
        .map(emby_db::repo::items::canonical_item_type)
        .collect()
}

pub(crate) fn item_type_filters(
    include: Option<&str>,
    exclude: Option<&str>,
    media_types: Option<&str>,
) -> (Vec<String>, Vec<String>, bool) {
    let mut include = canonical_item_types(include);
    let force_empty = intersect_media_types(&mut include, media_types, false);
    (include, canonical_item_types(exclude), force_empty)
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub(crate) struct BulkMediaIdsQuery {
    pub ids: Option<String>,
}

pub(crate) fn csv_media_ids(value: Option<&str>) -> ApiResult<Vec<i64>> {
    csv_tokens(value)
        .map(|id| {
            parse_media_id(id)
                .ok_or_else(|| ApiError::ValidationError(format!("Invalid item ID: {id}")))
        })
        .collect()
}

pub(crate) fn empty_items_value() -> Value {
    json!({ "Items": [], "TotalRecordCount": 0 })
}

pub(crate) fn paged_items_value(
    items: Vec<Value>,
    total: i32,
    start_index: Option<i64>,
    limit: Option<i64>,
    enable_total_record_count: Option<bool>,
) -> Value {
    let total = crate::query::emby_paged_total_record_count(
        enable_total_record_count,
        start_index,
        limit,
        total,
        items.len(),
    );
    json!({ "Items": items, "TotalRecordCount": total })
}

/// Catalog pages sort scope values without deduplicating or folding policy tags.
pub(crate) fn catalog_cache_key_fragment(
    access: &UserAccessContext,
    parent_id: Option<i64>,
    recursive: bool,
    include_types: Option<&[String]>,
) -> String {
    let mut types = include_types.unwrap_or_default().to_vec();
    types.sort();
    let mut tags = access.policy_tags().unwrap_or_default().to_vec();
    tags.sort();
    format!(
        "libraries={}:parent={}:recursive={recursive}:types={}:rating={:?}:tags={}:inc={}",
        crate::state::hash_sorted_id_list(&access.visible_library_ids),
        parent_id.map(|id| id.to_string()).unwrap_or_default(),
        types.join(","),
        access.parental_rating_limit,
        tags.join(","),
        access.policy_inclusive(),
    )
}

pub(crate) async fn get_instant_mix(Path(id): Path<String>) -> ApiResult<impl IntoResponse> {
    if !is_well_formed_media_id(&id) {
        return Err(emby_guid_format_error());
    }
    // InstantMix is empty on the reference server when no mix provider is
    // configured, including for a well-formed resource ID that does not exist.
    Ok(Json(empty_items_value()))
}
