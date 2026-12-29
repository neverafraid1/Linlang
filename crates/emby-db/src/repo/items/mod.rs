//! Repository for canonical metadata entities, local presentation groups, and
//! their playable media versions.

mod cleanup;
mod counts;
mod episodes;
mod hierarchy;
mod lookup;
mod provider_bindings;
mod query;
mod series_metadata;
mod sort;
mod taste;
mod version_locks;
pub(super) use version_locks::{lock_item_for_edit, lock_version_owners};
mod versions;
mod write;

#[cfg(test)]
mod tests;

pub use crate::repo::pagination::{
    PagedResult, SortClause, SortDirection, SortKey, SortSpec, derived_total_from_page,
};
pub use counts::count_by_type_for_user_in_libraries;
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
    TvChildMigrationCandidate, content_ids_for_versions, count_library_paths_under_prefix,
    count_library_physical_versions, cover_candidates, credits_for_edit, deletion_summaries,
    entity_candidates_by_providers, entity_id_for_version, entity_ids_for_versions,
    existing_version_ids, find_canonical_entity_row_by_provider, find_scraped_episode_by_hierarchy,
    find_synthetic_season_by_number, find_synthetic_series_by_name_and_year,
    find_synthetic_series_by_path, find_synthetic_series_by_provider_ids, get_ancestors,
    get_by_entity_ids, get_by_entity_media_source_id, get_by_id, get_by_id_projected, get_by_ids,
    get_by_ids_projected, get_by_path, get_by_path_in_library, get_by_presentation_ids,
    get_episode_ids_by_seasons, get_episode_ids_by_series, get_item_tree_ids, get_item_tree_paths,
    get_provider_ids_for_version, get_recursive_refresh_version_ids, get_scanner_items_by_paths,
    get_similar_items, get_similar_items_projected, get_visible_by_ids_projected,
    is_version_locked, list_episode_intros, list_library_paths_under_prefix,
    list_library_physical_paths_after, list_library_video_items_after, list_marker_episodes,
    list_marker_series, list_recent_episodes_for_catch_up_page, list_scoped_physical_paths_after,
    locked_hierarchy_targets, playback_history_item_meta_by_versions, playlist_targets,
    removal_candidates, removal_is_visible, tv_child_candidates_by_series_providers,
    version_candidates_by_emby_import, version_candidates_by_paths, version_paths_for_entity,
};
pub use query::{
    ItemQuery, VirtualLibraryQuery, canonical_item_type, query_items, query_matching_targets,
    query_ordered_version_ids,
};
pub use series_metadata::{SeriesHierarchy, series_hierarchy};
pub type VirtualRuleQuery = VirtualLibraryQuery;
pub use taste::{UserTasteProfile, load_user_taste_profile};
pub use versions::{
    AttachCanonicalOutcome, MULTI_VERSION_ITEM_TYPES, MergeVersionsResult,
    attach_version_to_existing_entity, canonical_hierarchy_version_id, merge_versions_into_primary,
    remove_alternate_media_sources,
};
pub use write::{
    DeletedMediaCleanup, EpisodeStructureUpdate, MediaItemInsert, MediaItemUpdate, MigrationWrite,
    RemovalScope, RenamedPathOutcome, ScanUpdate, ScanWrite, ScannedEpisode, StagedDeletion,
    TagAction, apply_manual_identification, delete, delete_many, delete_many_matching_paths,
    delete_orphaned_synthetic_tv_containers, detach_library_root, edit_media_streams,
    has_stream_path, insert, insert_migrated_item, insert_with_status,
    invalidate_media_info_for_version, mark_chapters_probed_empty, merge_chapter_images,
    merge_intro_markers, migrate_renamed_directory_paths, migrate_renamed_file_path,
    persist_probed_media, replace_media_content, replace_scanned_version,
    replace_version_with_insert, reset_metadata_fields_for_versions,
    reset_provider_identity_for_version, set_item_public, stage_planned_versions,
    sync_external_subtitles, update_chapters, update_item_tags, update_media_info, update_metadata,
    update_strm_target, update_tv_episode_structure, update_version_path,
};

pub(super) use crate::repo::visibility::inherited_official_rating_sql;
pub use crate::repo::visibility::{
    PARENTAL_RATING_VALUE_SQL, inherited_parental_rating_value_sql,
    matches_inherited_parental_rating_limit, matches_parental_rating_limit, parental_rating_value,
};
