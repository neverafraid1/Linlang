//! External chart selection, visibility and virtual item projection.
mod access;
mod evaluation;
mod matching;
mod projection;

pub use access::{can_access_external_list_virtual_item, external_collection_scope};
pub use evaluation::select_chart_page;
use matching::canonical_external_media_type;
pub(crate) use matching::{
    collection_chart_counts, cover_versions, matched_local_targets_for_library,
    verified_cover_slots,
};
pub use matching::{
    library_chart_counts, resolve_external_list_for_library, select_chart_window,
    virtual_entry_allowed_by_policy,
};
pub use projection::{
    build_virtual_external_item_json, external_item_backdrop_image_tag,
    external_item_primary_image_tag, virtual_item_detail_json,
};

use crate::{
    access::{AccessService, UserAccessContext},
    presentation::{emby_date, stable_tag},
    user_data::{ListUserData, default_user_data_json},
};
use chrono::{DateTime, Utc};
use emby_db::models::{ExternalListItemRow, ExternalListRow, MediaItemRow};
use emby_db::repo::items::MediaItemFields;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

#[derive(Debug, Clone, Default)]
pub struct ExternalListEvalFilters<'a> {
    pub include_item_types: Vec<String>,
    pub exclude_item_types: Vec<String>,
    pub search_term: Option<&'a str>,
    pub years: Option<Vec<i32>>,
    pub genres: Vec<String>,
    pub studios: Vec<String>,
    pub min_community_rating: Option<f32>,
    /// Normalized extended predicates shared by local SQL and missing chart entries.
    pub metadata: emby_db::repo::items::ItemQuery,
    pub ids: Option<Vec<i64>>,
    pub name_starts_with: Option<&'a str>,
    pub name_starts_with_or_greater: Option<&'a str>,
    pub name_less_than: Option<&'a str>,
    pub sort_by: Option<&'a str>,
    pub sort_order: Option<&'a str>,
    pub is_played: Option<bool>,
    pub is_favorite: Option<bool>,
    pub is_resumable: Option<bool>,
    pub is_folder: Option<bool>,
    pub exclude_ids: Vec<i64>,
    pub local_only: bool,
    pub start_index: i64,
    pub limit: Option<i64>,
}

pub struct ChartQuery<'a> {
    pub user_id: Uuid,
    pub access: &'a UserAccessContext,
    pub visible_physical_ids: &'a [i64],
    pub fields: MediaItemFields,
}

pub enum ChartEntry {
    Local(Box<MediaItemRow>),
    Virtual(Box<ExternalListItemRow>),
}
