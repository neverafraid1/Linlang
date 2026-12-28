//! Input parsing shared by virtual libraries and external charts.
use crate::{AppError, AppResult};

pub(crate) fn parse_positive_ids(values: &[String], field_name: &str) -> Result<Vec<i64>, String> {
    let mut ids = Vec::with_capacity(values.len());
    for raw in values {
        let trimmed = raw.trim();
        let id = trimmed
            .parse::<i64>()
            .ok()
            .filter(|&id| id > 0)
            .ok_or_else(|| {
                format!("Invalid {field_name} ID '{raw}': must be a positive integer")
            })?;
        ids.push(id);
    }
    Ok(ids)
}

pub(crate) fn resolve_overview_update(raw: Option<&str>) -> (Option<&str>, bool) {
    match raw {
        Some(ov) => {
            let trimmed = ov.trim();
            if trimmed.is_empty() {
                (None, true)
            } else {
                (Some(trimmed), true)
            }
        }
        None => (None, false),
    }
}

pub(crate) fn parse_optional_adopt_collection_id(raw: Option<&str>) -> AppResult<Option<i64>> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let id = trimmed
        .parse::<i64>()
        .ok()
        .filter(|&id| id > 0)
        .ok_or_else(|| {
            AppError::ValidationError(format!("无效的合集 ID '{trimmed}'：必须为正整数"))
        })?;
    Ok(Some(id))
}

use emby_core::virtual_library::{
    VirtualHdrFilter, VirtualLibraryConfig, VirtualLibraryMode, VirtualRandomPickEvery,
    VirtualResolutionFilter, VirtualWatchedFilter,
};
use emby_dto::admin::{
    VirtualHdrFilterDto, VirtualLibraryConfigDto, VirtualLibraryModeDto, VirtualRandomPickEveryDto,
    VirtualResolutionFilterDto, VirtualWatchedFilterDto,
};
pub(crate) fn config_to_dto(config: &VirtualLibraryConfig) -> VirtualLibraryConfigDto {
    VirtualLibraryConfigDto {
        mode: match config.mode {
            VirtualLibraryMode::Rules => VirtualLibraryModeDto::Rules,
            VirtualLibraryMode::TasteRecommend => VirtualLibraryModeDto::TasteRecommend,
            VirtualLibraryMode::ExternalList => VirtualLibraryModeDto::ExternalList,
        },
        source_library_ids: config
            .source_library_ids
            .iter()
            .map(ToString::to_string)
            .collect(),
        genres: config.genres.clone(),
        exclude_genres: config.exclude_genres.clone(),
        tags: config.tags.clone(),
        exclude_tags: config.exclude_tags.clone(),
        min_year: config.min_year,
        max_year: config.max_year,
        min_community_rating: config.min_community_rating,
        max_community_rating: config.max_community_rating,
        min_runtime_minutes: config.min_runtime_minutes,
        max_runtime_minutes: config.max_runtime_minutes,
        production_locations: config.production_locations.clone(),
        studios: config.studios.clone(),
        people: config.people.clone(),
        external_ids: config.external_ids.clone(),
        resolution: match config.resolution {
            VirtualResolutionFilter::Any => VirtualResolutionFilterDto::Any,
            VirtualResolutionFilter::Uhd4k => VirtualResolutionFilterDto::Uhd4k,
            VirtualResolutionFilter::Hd => VirtualResolutionFilterDto::Hd,
        },
        hdr_mode: match config.hdr_mode {
            VirtualHdrFilter::Any => VirtualHdrFilterDto::Any,
            VirtualHdrFilter::Hdr => VirtualHdrFilterDto::Hdr,
            VirtualHdrFilter::DolbyVision => VirtualHdrFilterDto::DolbyVision,
            VirtualHdrFilter::Hdr10 => VirtualHdrFilterDto::Hdr10,
        },
        added_within_days: config.added_within_days,
        watched_filter: match config.watched_filter {
            VirtualWatchedFilter::Any => VirtualWatchedFilterDto::Any,
            VirtualWatchedFilter::Played => VirtualWatchedFilterDto::Played,
            VirtualWatchedFilter::Unplayed => VirtualWatchedFilterDto::Unplayed,
            VirtualWatchedFilter::Favorite => VirtualWatchedFilterDto::Favorite,
        },
        taste_seed_days: config.taste_seed_days,
        default_sort_by: config.default_sort_by.clone(),
        default_sort_order: config.default_sort_order.clone(),
        random_pick_every: match config.random_pick_every {
            VirtualRandomPickEvery::None => VirtualRandomPickEveryDto::None,
            VirtualRandomPickEvery::Day => VirtualRandomPickEveryDto::Day,
            VirtualRandomPickEvery::Week => VirtualRandomPickEveryDto::Week,
        },
        max_items: config.max_items,
        pinned_item_ids: config
            .pinned_item_ids
            .iter()
            .map(ToString::to_string)
            .collect(),
        external_list_id: config.external_list_id.map(|id| id.to_string()),
    }
}
