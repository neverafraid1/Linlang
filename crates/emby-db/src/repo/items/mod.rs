//! Repository for canonical metadata entities, local presentation groups, and
//! their playable media versions.
//!
//! NOTE: Uses `sqlx::query_as` (runtime type checking) rather than `sqlx::query_as!` macros
//! to avoid requiring a live database connection at compile time.

mod counts;
mod episodes;
mod hierarchy;
mod lookup;
mod query;
mod series_metadata;
mod sort;
mod taste;
mod versions;
mod write;

#[cfg(test)]
mod tests;

pub use counts::{count_by_type_for_user_in_libraries, refresh_library_item_counts};
pub use episodes::{can_use_episode_browse_fast_path, query_episodes_lite};
pub use hierarchy::{
    TvFolderCountRow, get_library_root_entity_counts, get_next_up_for_series,
    get_next_up_for_series_projected, get_next_up_global, get_next_up_global_scoped,
    get_next_up_global_scoped_projected, get_series_backdrop_tags, get_series_child_people,
    get_tv_folder_avg_runtimes, get_tv_folder_child_paths, get_tv_folder_counts,
};
pub use lookup::{
    CatchUpEpisodeRow, CoverCandidate, MarkerEpisodeRow, MarkerSeriesRow, MigrationMediaCandidate,
    MigrationSeasonTarget, PlaybackHistoryItemMeta, PlaylistTarget, ScannerMediaItemRow,
    TvChildMigrationCandidate, count_library_paths_under_prefix, count_library_physical_versions,
    cover_candidates, entity_candidates_by_providers, entity_id_for_version,
    entity_ids_for_versions, existing_version_ids, find_canonical_entity_row_by_provider,
    find_scraped_episode_by_hierarchy, find_synthetic_season_by_number,
    find_synthetic_series_by_name_and_year, find_synthetic_series_by_path,
    find_synthetic_series_by_provider_ids, get_ancestors, get_by_entity_ids,
    get_by_entity_media_source_id, get_by_id, get_by_id_projected, get_by_ids,
    get_by_ids_projected, get_by_path, get_by_path_in_library, get_by_presentation_ids,
    get_episode_ids_by_seasons, get_episode_ids_by_series, get_item_tree_ids, get_item_tree_paths,
    get_provider_ids_for_version, get_recursive_refresh_version_ids, get_scanner_items_by_paths,
    get_similar_items, get_similar_items_projected, is_version_locked, list_episode_intros,
    list_library_paths_under_prefix, list_library_physical_paths_after,
    list_library_video_items_after, list_marker_episodes, list_marker_series,
    list_recent_episodes_for_catch_up_page, locked_hierarchy_targets,
    playback_history_item_meta_by_versions, playlist_targets,
    tv_child_candidates_by_series_providers, user_data_keys_for_versions,
    version_candidates_by_emby_import, version_candidates_by_paths,
};
pub use query::{
    ItemQuery, PagedResult, VirtualLibraryQuery, canonical_item_type, query_items,
    query_matching_targets, query_ordered_version_ids,
};
pub use series_metadata::{
    SeriesHierarchy, propagate_season_name, propagate_series_name, series_hierarchy,
};
pub type VirtualRuleQuery = VirtualLibraryQuery;
pub use sort::{SortClause, SortDirection, SortKey, SortSpec};
pub use taste::{UserTasteProfile, load_user_taste_profile};
pub use versions::{
    AttachCanonicalOutcome, MergeVersionsResult, attach_version_to_existing_entity,
    canonical_hierarchy_version_id, merge_versions_into_primary,
};
pub use write::{
    DeletedMediaCleanup, EpisodeStructureUpdate, MediaItemInsert, MediaItemUpdate, MigrationWrite,
    RenamedPathOutcome, add_entity_tags_for_version, apply_manual_identification, delete,
    delete_many, delete_many_matching_paths, delete_orphaned_synthetic_tv_containers,
    edit_media_streams, insert, insert_migrated_item, insert_with_status,
    invalidate_media_info_for_version, mark_chapters_probed_empty, merge_chapter_images,
    merge_intro_markers, migrate_renamed_directory_paths, migrate_renamed_file_path,
    persist_probed_media, remove_alternate_media_sources, remove_entity_tags_for_version,
    replace_media_content, replace_version_with_insert, reset_metadata_fields_for_versions,
    reset_provider_identity_for_version, set_item_public, sync_external_subtitles, update_chapters,
    update_media_info, update_metadata, update_scanned_display_name, update_strm_target,
    update_tv_episode_structure, update_version_path,
};

pub(super) const MEDIA_ITEM_FROM: &str = r#"
    media_versions version
    JOIN media_entities media_items ON media_items.id = version.entity_id
"#;

fn entity_search_text_sql(alias: &'static str) -> String {
    format!(
        r#"
COALESCE({alias}.name, '') || E'\n' ||
COALESCE({alias}.original_title, '') || E'\n' ||
COALESCE({alias}.sort_name, '') || E'\n' ||
COALESCE({alias}.extra_data->>'SeriesName', '') || E'\n' ||
COALESCE({alias}.extra_data->>'SeasonName', '') || E'\n' ||
COALESCE({alias}.extra_data->>'ParsedName', '')
"#
    )
}

// Keep lightweight and full projections column-compatible. Only the wide
// JSONB fields differ, including for STRM episodes with source-only runtime.
macro_rules! media_projection {
    ($json_columns:literal) => {
        concat!(r#"
    version.id, version.entity_id, version.presentation_id,
    media_items.guid, media_items.etag,
    media_items.name, media_items.original_title, media_items.sort_name,
    media_items.type as "type",
    media_items.parent_id,
    media_items.series_id,
    media_items.season_id,
    media_items.index_number, media_items.parent_index_number,
    media_items.production_year, media_items.community_rating, media_items.official_rating,
    media_items.date_created, GREATEST(media_items.date_modified, version.date_modified) AS date_modified,
    media_items.premiere_date, media_items.end_date,
    version.run_time_ticks, media_items.is_folder, version.path, media_items.library_id,
    media_items.overview, media_items.tagline,
    version.video_codec, version.audio_codec, version.width, version.height, version.average_frame_rate,
    version.container, version.size,
    version.media_source_run_time_ticks,
"#, $json_columns, r#"    COALESCE(media_items.extra_data, '{}'::jsonb) || COALESCE(version.extra_data, '{}'::jsonb) AS extra_data,
    media_items.is_locked,
    media_items.tmdb_collection_id,
    media_items.tmdb_collection_name,
    version.strm_target,
    version.intro_start_ticks,
    version.intro_end_ticks,
    version.credits_start_ticks
"#)
    };
}

pub(super) const SELECT_COLS: &str = media_projection!(
    r#"    version.media_sources, version.media_streams, media_items.provider_ids, media_items.image_tags,
    media_items.backdrop_image_tags, media_items.people, media_items.genres, media_items.studios,
    media_items.tags, version.chapters, media_items.external_urls, media_items.remote_trailers,
    media_items.locked_fields,
"#
);

/// Lightweight media item projection for list/search/browse requests that omit
/// the 10 wide JSONB columns (`media_sources`, `media_streams`, `people`,
/// `genres`, `studios`, `tags`, `chapters`, `external_urls`, `remote_trailers`,
/// `locked_fields`). Because `media_source_run_time_ticks` is stored inline on
/// `media_versions`, this projection performs zero TOAST reads on those columns.
pub const SELECT_COLS_LITE: &str = media_projection!(
    r#"    '[]'::jsonb AS media_sources, '[]'::jsonb AS media_streams,
    media_items.provider_ids, media_items.image_tags,
    media_items.backdrop_image_tags,
    '[]'::jsonb AS people, '[]'::jsonb AS genres, '[]'::jsonb AS studios,
    '[]'::jsonb AS tags, '[]'::jsonb AS chapters,
    '[]'::jsonb AS external_urls, '[]'::jsonb AS remote_trailers,
    '[]'::jsonb AS locked_fields,
"#
);

/// Backwards-compatible alias used by the dedicated episode browse fast path.
pub const SELECT_COLS_EPISODE_LITE: &str = SELECT_COLS_LITE;

/// Full entity/version projection used whenever a query is decoded into a
/// [`MediaItemRow`]. Keeping it in one place prevents storage migrations from
/// turning less common API paths into runtime decoding failures.
pub fn media_item_select_cols() -> &'static str {
    SELECT_COLS
}

/// Selects [`SELECT_COLS_LITE`] when `lite` is true, or full [`SELECT_COLS`].
pub fn select_cols_for(lite: bool) -> &'static str {
    if lite { SELECT_COLS_LITE } else { SELECT_COLS }
}

/// Returns the exact total record count directly from the fetched page whenever
/// no additional rows can exist beyond what was already returned (unpaged
/// queries starting at 0, or partial pages strictly smaller than `LIMIT`).
pub fn derived_total_from_page(
    start_index: i64,
    effective_limit: Option<i64>,
    row_count: usize,
) -> Option<i64> {
    let count = i64::try_from(row_count).ok()?;
    if start_index == 0 {
        match effective_limit {
            None => Some(count),
            Some(limit) if count < limit => Some(count),
            Some(_) => None,
        }
    } else if count > 0
        && let Some(limit) = effective_limit
        && count < limit
    {
        start_index.checked_add(count)
    } else {
        None
    }
}

pub(super) use crate::repo::visibility::inherited_official_rating_sql;
pub use crate::repo::visibility::{
    PARENTAL_RATING_VALUE_SQL, inherited_parental_rating_value_sql,
    matches_inherited_parental_rating_limit, matches_parental_rating_limit, parental_rating_value,
};
