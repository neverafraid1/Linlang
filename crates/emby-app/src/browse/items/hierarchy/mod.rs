//! TV folder counts/metadata, root library browsing, collections, playlists, and NextUp.

pub use crate::browse::ItemListOptions;
mod roots;
pub use roots::get_user_root;
pub(in crate::browse::items) use roots::*;
mod boxsets;
#[cfg(test)]
pub(super) use crate::browse::parent::apply_library_item_type;
pub(super) use crate::browse::parent::{BoxSetParentScope, RootBrowseMode};
pub(in crate::browse::items) use boxsets::*;

use crate::error::AppResult;
use emby_db::repo::items::ItemQuery;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

use super::dto::stable_tag;
use super::projection::{ItemProjection, apply_image_options_to_values, requested_fields};
use super::query::{
    ItemsQuery, RequestedItemId, SystemRootItem, csv_values,
    external_list_filters_from_items_query, requested_is_folder, root_total_record_count,
};
use crate::authentication::AuthenticatedUser;
use crate::browse::Browse;
use crate::browse::access::{UserAccessContext, authorized_item_path_user_id, visible_library_ids};
use crate::library_helpers::load_visible_libraries;
use emby_catalog::libraries::library_primary_image_tags;

pub(super) fn is_box_set_only_request(query: &ItemsQuery) -> bool {
    let item_types = csv_values(query.include_item_types.as_deref());
    item_types.len() == 1 && item_types[0].eq_ignore_ascii_case("BoxSet")
}

pub(super) fn is_playlist_only_request(query: &ItemsQuery) -> bool {
    let item_types = csv_values(query.include_item_types.as_deref());
    item_types.len() == 1 && item_types[0].eq_ignore_ascii_case("Playlist")
}

pub(super) fn collection_type_is_allowed(query: &ItemsQuery) -> bool {
    let included = csv_values(query.include_item_types.as_deref());
    let excluded = csv_values(query.exclude_item_types.as_deref());
    (included.is_empty()
        || included
            .iter()
            .any(|item_type| item_type.eq_ignore_ascii_case("BoxSet")))
        && !excluded
            .iter()
            .any(|item_type| item_type.eq_ignore_ascii_case("BoxSet"))
}

pub(super) fn requested_item_positions_with_virtual_entries(
    requested_ids: &[RequestedItemId],
    virtual_items: &[Value],
) -> HashMap<String, usize> {
    let virtual_ids: HashSet<&str> = virtual_items
        .iter()
        .filter_map(|item| item.get("Id").and_then(Value::as_str))
        .collect();
    let mut positions = HashMap::new();
    for (position, requested_id) in requested_ids.iter().enumerate() {
        match requested_id {
            RequestedItemId::Resource(id) => {
                positions.entry(id.to_string()).or_insert(position);
            }
            RequestedItemId::SystemRoot(root) if virtual_ids.contains(root.id()) => {
                positions.entry(root.id().to_string()).or_insert(position);
            }
            RequestedItemId::SystemRoot(_) => {}
        }
    }
    positions
}

/// The caller loads payloads only for the retained public IDs. A missing or
/// hidden ID must not consume a position, and duplicates use their first slot.
pub(super) fn requested_page(
    positions: &HashMap<String, usize>,
    ids: impl IntoIterator<Item = i64>,
    roots: &[Value],
    start_index: i64,
    limit: Option<i64>,
) -> (HashSet<String>, i32) {
    let mut visible: Vec<_> = ids
        .into_iter()
        .map(|id| id.to_string())
        .chain(
            roots
                .iter()
                .filter_map(|item| item["Id"].as_str().map(str::to_owned)),
        )
        .collect();
    visible.sort_unstable_by_key(|id| positions.get(id).copied().unwrap_or(usize::MAX));
    visible.dedup();
    let total = visible.len() as i32;
    let page = visible
        .into_iter()
        .skip(start_index.max(0) as usize)
        .take(limit.unwrap_or(i64::MAX).max(0) as usize)
        .collect();
    (page, total)
}
