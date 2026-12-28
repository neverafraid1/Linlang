//! Resolve cover candidates within the same catalog scope as the source.
mod boxsets;
use crate::virtual_libraries::{physical_library_ids, virtual_library_allowed_types};
use boxsets::collect_boxsets_library_candidates;
use chrono::Utc;
use emby_core::virtual_library::{VirtualLibraryConfig, VirtualLibraryMode};
use emby_db::{
    DbResult, PgPool,
    models::{LibraryRow, MediaItemRow},
    repo::items::{CoverCandidate, ItemQuery},
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoverSelectionMode {
    #[default]
    TopRated,
    RecentlyAdded,
    Random,
}

const MIN_CANDIDATE_POOL: usize = 24;
const MAX_CANDIDATE_POOL: usize = 128;
const MAX_BOXSET_SAMPLE_COLLECTIONS: usize = 30;

pub enum CoverSource<'a> {
    Physical(&'a LibraryRow),
    Virtual(&'a LibraryRow, &'a VirtualLibraryConfig),
    Collection(i64),
}

/// Keep pins separate so a seeded shuffle affects the candidate pool only.
pub async fn candidate_entities(
    pool: &PgPool,
    source: CoverSource<'_>,
    mode: CoverSelectionMode,
    pinned: &[i64],
    excluded: &[i64],
    limit: usize,
) -> DbResult<(Vec<i64>, Vec<i64>)> {
    let candidate_limit = (limit.saturating_mul(5)).clamp(MIN_CANDIDATE_POOL, MAX_CANDIDATE_POOL);
    let pinned_entities = resolve_pinned_entities(pool, pinned).await?;
    let excluded_set = excluded.iter().copied().filter(|&id| id > 0).collect();
    let candidates = match source {
        CoverSource::Physical(library) => {
            collect_physical_library_candidates(pool, library, mode, &excluded_set, candidate_limit)
                .await?
        }
        CoverSource::Virtual(library, config) => {
            collect_virtual_library_candidates(
                pool,
                library,
                config,
                mode,
                &excluded_set,
                candidate_limit,
            )
            .await?
        }
        CoverSource::Collection(id) => {
            collect_collection_candidates(pool, id, mode, &excluded_set).await?
        }
    };
    Ok((pinned_entities, candidates))
}
async fn resolve_pinned_entities(pool: &PgPool, pinned: &[i64]) -> DbResult<Vec<i64>> {
    let clean_ids: Vec<i64> = pinned.iter().copied().filter(|&id| id > 0).collect();
    if clean_ids.is_empty() {
        return Ok(Vec::new());
    }
    let by_version = emby_db::repo::items::entity_ids_for_versions(pool, &clean_ids).await?;
    let mut entities = Vec::with_capacity(clean_ids.len());
    for version_id in clean_ids {
        if let Some(&entity_id) = by_version.get(&version_id) {
            entities.push(entity_id);
        }
    }
    Ok(entities)
}

async fn collect_physical_library_candidates(
    pool: &PgPool,
    library: &LibraryRow,
    mode: CoverSelectionMode,
    excluded_set: &HashSet<i64>,
    candidate_limit: usize,
) -> DbResult<Vec<i64>> {
    if library.r#type.eq_ignore_ascii_case("boxsets") {
        return collect_boxsets_library_candidates(
            pool,
            library,
            mode,
            excluded_set,
            candidate_limit,
        )
        .await;
    }

    let (sort_by, sort_order) = sql_sort_for_selection_mode(mode);
    let excluded_vec: Vec<i64> = excluded_set.iter().copied().collect();
    let base_query = ItemQuery {
        library_id: Some(library.id),
        item_types: Some(vec!["Movie".into(), "Series".into()]),
        exclude_ids: (!excluded_vec.is_empty()).then(|| excluded_vec.clone()),
        collapse_media_versions: true,
        sort_by: Some(sort_by.to_string()),
        sort_order: Some(sort_order.to_string()),
        start_index: 0,
        limit: Some(candidate_limit as i64),
        skip_total_count: true,
        ..ItemQuery::default()
    };

    let primary_rows = emby_db::repo::items::query_items(pool, &base_query)
        .await?
        .items;
    if !primary_rows.is_empty() {
        return Ok(prioritize_artwork_entity_ids(primary_rows));
    }

    // Fallback for non-Movie/Series physical libraries (e.g. home videos / music videos).
    let fallback_query = ItemQuery {
        item_types: Some(vec!["Video".into(), "MusicVideo".into()]),
        ..base_query
    };
    let fallback_rows = emby_db::repo::items::query_items(pool, &fallback_query)
        .await?
        .items;
    Ok(prioritize_artwork_entity_ids(fallback_rows))
}

async fn collect_virtual_library_candidates(
    pool: &PgPool,
    library: &LibraryRow,
    config: &VirtualLibraryConfig,
    mode: CoverSelectionMode,
    excluded_set: &HashSet<i64>,
    candidate_limit: usize,
) -> DbResult<Vec<i64>> {
    if config.mode == VirtualLibraryMode::ExternalList {
        return collect_external_list_library_candidates(
            pool,
            library,
            config,
            mode,
            excluded_set,
            candidate_limit,
        )
        .await;
    }

    let source_ids = physical_library_ids(
        pool,
        (!config.source_library_ids.is_empty()).then_some(config.source_library_ids.as_slice()),
        None,
        None,
    )
    .await?;
    if source_ids.is_empty() {
        return Ok(Vec::new());
    }

    let (sort_by, sort_order) = sql_sort_for_selection_mode(mode);
    let excluded_vec: Vec<i64> = excluded_set.iter().copied().collect();
    let allowed_types = virtual_library_allowed_types(&library.r#type);
    let (item_type, item_types) = if allowed_types.len() == 1 {
        (allowed_types.into_iter().next(), None)
    } else {
        (None, Some(allowed_types))
    };

    let virtual_rule = crate::virtual_libraries::build_virtual_library_rules(config, Utc::now());
    let query = ItemQuery {
        library_ids: Some(source_ids),
        item_type,
        item_types,
        exclude_ids: (!excluded_vec.is_empty()).then_some(excluded_vec),
        collapse_media_versions: true,
        sort_by: Some(sort_by.to_string()),
        sort_order: Some(sort_order.to_string()),
        start_index: 0,
        limit: Some(candidate_limit as i64),
        skip_total_count: true,
        virtual_rule: Some(virtual_rule),
        ..ItemQuery::default()
    };

    let rows = emby_db::repo::items::query_items(pool, &query).await?.items;
    Ok(prioritize_artwork_entity_ids(rows))
}

async fn collect_external_list_library_candidates(
    pool: &PgPool,
    library: &LibraryRow,
    config: &VirtualLibraryConfig,
    mode: CoverSelectionMode,
    excluded_set: &HashSet<i64>,
    candidate_limit: usize,
) -> DbResult<Vec<i64>> {
    let versions = crate::charts::cover_versions(
        pool,
        library.id,
        config.external_list_id,
        excluded_set,
        candidate_limit,
    )
    .await?;
    order_hydrated_versions(pool, &versions, mode).await
}

async fn collect_collection_candidates(
    pool: &PgPool,
    collection_id: i64,
    mode: CoverSelectionMode,
    excluded_set: &HashSet<i64>,
) -> DbResult<Vec<i64>> {
    let member_ids: Vec<i64> = emby_db::repo::collections::get_item_ids(pool, collection_id)
        .await?
        .into_iter()
        .filter(|id| !excluded_set.contains(id))
        .collect();
    order_hydrated_versions(pool, &member_ids, mode).await
}

pub(super) async fn order_hydrated_versions(
    pool: &PgPool,
    ordered_version_ids: &[i64],
    mode: CoverSelectionMode,
) -> DbResult<Vec<i64>> {
    if ordered_version_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = emby_db::repo::items::cover_candidates(pool, ordered_version_ids).await?;
    let mut by_id: HashMap<i64, CoverCandidate> =
        rows.into_iter().map(|row| (row.id, row)).collect();
    let mut ranked: Vec<(usize, CoverCandidate)> = ordered_version_ids
        .iter()
        .enumerate()
        .filter_map(|(pos, id)| by_id.remove(id).map(|row| (pos, row)))
        .collect();

    match mode {
        CoverSelectionMode::TopRated => {
            ranked.sort_by(|(pos_a, a), (pos_b, b)| {
                let rating_a = a.community_rating.unwrap_or(-1.0);
                let rating_b = b.community_rating.unwrap_or(-1.0);
                rating_b.total_cmp(&rating_a).then_with(|| pos_a.cmp(pos_b))
            });
        }
        CoverSelectionMode::RecentlyAdded => {
            ranked.sort_by(|(pos_a, a), (pos_b, b)| {
                b.date_created
                    .cmp(&a.date_created)
                    .then_with(|| pos_a.cmp(pos_b))
            });
        }
        CoverSelectionMode::Random => {}
    }

    let ordered_rows = ranked
        .into_iter()
        .map(|(_, row)| (row.entity_id, row.image_tags, row.backdrop_image_tags));
    Ok(prioritize_artwork(ordered_rows))
}

fn prioritize_artwork_entity_ids(rows: Vec<MediaItemRow>) -> Vec<i64> {
    prioritize_artwork(
        rows.into_iter()
            .map(|row| (row.entity_id, row.image_tags, row.backdrop_image_tags)),
    )
}

fn prioritize_artwork(
    rows: impl Iterator<Item = (i64, serde_json::Value, serde_json::Value)>,
) -> Vec<i64> {
    let mut with_art = Vec::new();
    let mut without_art = Vec::new();
    for (id, tags, backdrops) in rows {
        if tags
            .get("Primary")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|tag| !tag.is_empty())
            || backdrops.as_array().is_some_and(|tags| !tags.is_empty())
        {
            with_art.push(id);
        } else {
            without_art.push(id);
        }
    }
    with_art.extend(without_art);
    with_art
}

fn sql_sort_for_selection_mode(mode: CoverSelectionMode) -> (&'static str, &'static str) {
    match mode {
        CoverSelectionMode::TopRated => ("CommunityRating,DateCreated", "Descending,Descending"),
        CoverSelectionMode::RecentlyAdded => ("DateCreated", "Descending"),
        CoverSelectionMode::Random => ("CommunityRating,DateCreated", "Descending,Descending"),
    }
}
