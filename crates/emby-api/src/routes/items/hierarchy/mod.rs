//! TV folder counts/metadata, root library browsing, collections, playlists, and NextUp.

pub use crate::catalog::{ItemListOptions, finalize_item_list};
mod roots;
pub(in crate::routes::items) use roots::*;
mod boxsets;
#[cfg(test)]
pub(super) use crate::catalog::parent::apply_library_item_type;
pub(super) use crate::catalog::parent::{BoxSetParentScope, RootBrowseMode};
pub(in crate::routes::items) use boxsets::*;

use crate::error::ApiResult;
use axum::{
    Json,
    extract::{Extension, Path, State},
    response::IntoResponse,
};
use emby_db::repo::items::ItemQuery;
use serde_json::{Map, Value, json};
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};
use uuid::Uuid;

use super::dto::stable_tag;
use super::projection::{ItemProjection, apply_image_options_to_values, requested_fields};
use super::query::{
    ItemsQuery, RequestedItemId, SystemRootItem, csv_values,
    external_list_filters_from_items_query, requested_is_folder, root_total_record_count,
};
use crate::access::{UserAccessContext, authorized_item_path_user_id, visible_library_ids};
use crate::middleware::auth::AuthenticatedUser;
use crate::state::ApiState;
use emby_app::library_helpers::load_visible_libraries;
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

pub(super) async fn collections_requested_by_id(
    state: &ApiState,
    requested_ids: &[i64],
) -> ApiResult<Vec<emby_db::models::CollectionRow>> {
    if requested_ids.is_empty() {
        return Ok(Vec::new());
    }

    let collections: HashMap<i64, emby_db::models::CollectionRow> =
        emby_db::repo::collections::get_by_ids(&state.db, requested_ids)
            .await?
            .into_iter()
            .map(|collection| (collection.id, collection))
            .collect();
    Ok(requested_ids
        .iter()
        .filter_map(|id| collections.get(id).cloned())
        .collect())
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

pub(super) fn merge_requested_items_with_virtual_entries(
    mut media_items: Vec<Value>,
    mut collections: Vec<Value>,
    mut virtual_items: Vec<Value>,
    positions: &HashMap<String, usize>,
    start_index: i64,
    limit: Option<i64>,
) -> (Vec<Value>, i32) {
    media_items.append(&mut collections);
    media_items.append(&mut virtual_items);
    media_items.sort_by_key(|item| {
        item.get("Id")
            .and_then(Value::as_str)
            .and_then(|id| positions.get(id))
            .copied()
            .unwrap_or(usize::MAX)
    });
    paginate_projected_items(media_items, start_index, limit)
}

pub(super) fn paginate_projected_items(
    items: Vec<Value>,
    start_index: i64,
    limit: Option<i64>,
) -> (Vec<Value>, i32) {
    let total = items.len() as i32;
    let start = start_index.max(0) as usize;
    let take = limit
        .unwrap_or_else(|| items.len().saturating_sub(start) as i64)
        .max(0) as usize;
    (items.into_iter().skip(start).take(take).collect(), total)
}
