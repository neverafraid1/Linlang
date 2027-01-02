//! Emby item query parameters and page envelopes shared across HTTP routes.
use crate::{AppError, AppResult, browse::access::UserAccessContext, resource_ids::parse_media_id};

use serde::Deserialize;
use serde_json::{Value, json};

pub(super) fn csv_tokens(value: Option<&str>) -> impl Iterator<Item = &str> {
    value
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|token| !token.is_empty())
}

pub fn csv_values(value: Option<&str>) -> Vec<String> {
    csv_tokens(value).map(str::to_string).collect()
}

pub fn has_item_filter(filters: Option<&str>, needle: &str) -> bool {
    csv_tokens(filters).any(|filter| filter.eq_ignore_ascii_case(needle))
}

pub fn played_filter(explicit: Option<bool>, filters: Option<&str>) -> Option<bool> {
    explicit.or_else(|| {
        if has_item_filter(filters, "IsPlayed") {
            Some(true)
        } else {
            has_item_filter(filters, "IsUnplayed").then_some(false)
        }
    })
}

pub fn favorite_filter(explicit: Option<bool>, filters: Option<&str>) -> Option<bool> {
    explicit.or_else(|| has_item_filter(filters, "IsFavorite").then_some(true))
}

pub fn resumable_filter(explicit: Option<bool>, filters: Option<&str>) -> Option<bool> {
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
pub fn intersect_media_types(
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

pub fn canonical_item_types(value: Option<&str>) -> Vec<String> {
    let mut types = Vec::new();
    for kind in csv_tokens(value).map(emby_db::repo::items::canonical_item_type) {
        if !types.contains(&kind) {
            types.push(kind);
        }
    }
    types
}

pub fn item_type_filters(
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
pub struct BulkMediaIdsQuery {
    pub ids: Option<String>,
}

pub fn csv_media_ids(value: Option<&str>) -> AppResult<Vec<i64>> {
    csv_tokens(value)
        .map(|id| {
            parse_media_id(id)
                .ok_or_else(|| AppError::ValidationError(format!("Invalid item ID: {id}")))
        })
        .collect()
}

pub(crate) const MAX_HTTP_ITEMS_LIMIT: i64 = 100_000;

pub(crate) fn normalize_http_items_limit(limit: Option<i64>) -> i64 {
    limit
        .unwrap_or(MAX_HTTP_ITEMS_LIMIT)
        .clamp(0, MAX_HTTP_ITEMS_LIMIT)
}

pub fn empty_items_value() -> Value {
    json!({ "Items": [], "TotalRecordCount": 0 })
}

pub fn paged_items_value(
    items: Vec<Value>,
    total: i32,
    start_index: Option<i64>,
    limit: Option<i64>,
    enable_total_record_count: Option<bool>,
) -> Value {
    let total = emby_dto::paging::emby_paged_total_record_count(
        enable_total_record_count,
        start_index,
        limit,
        total,
        items.len(),
    );
    json!({ "Items": items, "TotalRecordCount": total })
}

/// Catalog pages sort scope values without deduplicating or folding policy tags.
pub fn catalog_cache_key_fragment(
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
        "libraries={}:parent={}:recursive={recursive}:types={}:rating={:?}:tags={}:inc={}:unrated={}",
        crate::browse::hash_sorted_id_list(&access.visible_library_ids),
        parent_id.map(|id| id.to_string()).unwrap_or_default(),
        json!(types),
        access.parental_rating_limit,
        json!(tags),
        access.policy_inclusive(),
        access.block_unrated.bits(),
    )
}

#[cfg(test)]
mod tests {
    use super::{MAX_HTTP_ITEMS_LIMIT, normalize_http_items_limit};

    #[test]
    fn http_items_limit_caps_omitted_and_oversized_values_while_clamping_negatives() {
        for (raw, expected) in [
            (None, MAX_HTTP_ITEMS_LIMIT),
            (Some(999_999), MAX_HTTP_ITEMS_LIMIT),
            (Some(i64::MAX), MAX_HTTP_ITEMS_LIMIT),
            (Some(MAX_HTTP_ITEMS_LIMIT), MAX_HTTP_ITEMS_LIMIT),
            (Some(50), 50),
            (Some(0), 0),
            (Some(-1), 0),
            (Some(i64::MIN), 0),
        ] {
            assert_eq!(normalize_http_items_limit(raw), expected, "raw={raw:?}");
        }
    }
}
