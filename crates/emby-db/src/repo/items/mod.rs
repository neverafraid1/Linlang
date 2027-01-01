//! Repository for canonical metadata entities, local presentation groups, and
//! their playable media versions.

mod cleanup;
mod counts;
mod episodes;
mod hierarchy;
pub(in crate::repo) use hierarchy::series_parent_ids;
mod lookup;
mod provider_bindings;
pub(super) use provider_bindings::{is_unique_binding, provider_snapshot_matches};
mod query;
mod series_metadata;
mod sort;
mod taste;
mod tv_folders;
mod version_locks;
pub(super) use version_locks::{lock_item_for_edit, lock_version_owners};
mod versions;
mod write;
pub(super) use write::archive::lock_playback_admission;

/// Physical versions and atomic catalog checkpoints for archive operations.
pub mod archive {
    use uuid::Uuid;

    pub use super::write::archive::{
        ArchiveWashCommitInput, ArchiveWashCommitOutcome, Arrival, IncumbentLookupQuery,
        IncumbentLookupResult, commit_archive_wash_tx, find_incumbents_for_entity_or_episode,
        insert_arrival_in_tx, is_path_referenced_elsewhere, is_version_actively_playing,
    };

    /// Borrow the caller's `&DbTransaction` for the same transaction that inserted
    /// the arrival. The wrapper keeps SeaORM private (`emby-db-no-public-sea-orm`).
    /// The caller must roll back the insertion and hierarchy changes on false
    /// (lost execution) or error.
    #[allow(clippy::too_many_arguments)]
    pub async fn complete_arrival_job_in_tx(
        tx: &crate::DbTransaction,
        job_id: Uuid,
        execution_id: Uuid,
        target_library_id: i64,
        target_entity_id: i64,
        target_version_id: i64,
        target_path: &str,
        committed_revision: i64,
    ) -> crate::DbResult<bool> {
        super::write::archive::complete_arrival_job_in_tx(
            tx.conn(),
            job_id,
            execution_id,
            target_library_id,
            target_entity_id,
            target_version_id,
            target_path,
            committed_revision,
        )
        .await
    }
}

#[cfg(test)]
mod tests;

/// Optional catalog columns for a media read. Internal and detail reads
/// default to all fields. A list starts with BASIC and opts into the columns
/// needed by the final DTO, before building its SQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaItemFields {
    pub images: bool,
    /// Read just the primary tag when only the derived aspect ratio is visible.
    pub primary_image_only: bool,
    pub overview: bool,
    pub provider_ids: bool,
    pub people: bool,
    pub media_sources: bool,
    pub media_streams: bool,
    pub chapters: bool,
    pub genres: bool,
    pub studios: bool,
    pub tags: bool,
    pub external_urls: bool,
    pub remote_trailers: bool,
    pub locked_fields: bool,
}

impl MediaItemFields {
    /// Visibility checks need tags in addition to the scalar columns (including
    /// library, series and parental rating). Never use a list projection here.
    pub const ACCESS: Self = Self {
        images: false,
        tags: true,
        ..Self::BASIC
    };

    /// Playback source construction also uses chapter markers and stream facts.
    pub const PLAYBACK: Self = Self {
        media_sources: true,
        media_streams: true,
        chapters: true,
        ..Self::ACCESS
    };

    pub const BASIC: Self = Self {
        images: true,
        primary_image_only: false,
        overview: false,
        provider_ids: false,
        people: false,
        media_sources: false,
        media_streams: false,
        chapters: false,
        genres: false,
        studios: false,
        tags: false,
        external_urls: false,
        remote_trailers: false,
        locked_fields: false,
    };
}

impl Default for MediaItemFields {
    fn default() -> Self {
        Self {
            images: true,
            primary_image_only: false,
            overview: true,
            provider_ids: true,
            people: true,
            media_sources: true,
            media_streams: true,
            chapters: true,
            genres: true,
            studios: true,
            tags: true,
            external_urls: true,
            remote_trailers: true,
            locked_fields: true,
        }
    }
}

pub use crate::repo::pagination::{
    PagedResult, SortClause, SortDirection, SortKey, SortSpec, derived_total_from_page,
};
pub use counts::{
    count_by_type_for_user_in_libraries, count_by_type_for_user_in_libraries_with_policy,
};
pub use episodes::{
    EpisodeAnchor, can_use_episode_browse_fast_path, query_anchored_episode_page,
    query_episode_page,
};
pub use hierarchy::{
    TvFolderCountRow, get_library_root_entity_counts, get_next_up_for_series,
    get_next_up_for_series_projected, get_next_up_for_series_with_policy, get_next_up_global,
    get_next_up_global_scoped, get_next_up_global_scoped_projected, get_next_up_global_with_policy,
    get_series_backdrop_tags, get_series_child_people, get_tv_folder_avg_runtimes,
    get_tv_folder_child_paths, get_tv_folder_counts,
};
pub use lookup::{
    CatchUpEpisodeRow, CoverCandidate, DeleteCandidateRow, EmbyImportMarkers, MarkerEpisodeRow,
    MarkerSeriesRow, MigrationMediaCandidate, MigrationSeasonTarget, MigrationTargetRow,
    PlaybackHistoryItemMeta, PlaylistTarget, ScannerMediaItemRow, TvChildMigrationCandidate,
    content_ids_for_versions, count_library_paths_under_prefix, count_library_physical_versions,
    cover_candidates, credits_for_edit, delete_candidates_by_paths, deletion_summaries,
    emby_import_markers, entity_candidates_by_providers, entity_id_for_version,
    entity_ids_for_versions, entity_versions_by_emby_import, existing_version_ids,
    expand_playable_scope_entity_ids, find_canonical_entity_row_by_provider,
    find_scraped_episode_by_hierarchy, find_synthetic_season_by_number,
    find_synthetic_series_by_name_and_year, find_synthetic_series_by_path,
    find_synthetic_series_by_provider_ids, first_episode, get_ancestors, get_ancestors_projected,
    get_by_entity_media_source_id, get_by_id, get_by_id_projected, get_by_ids,
    get_by_ids_projected, get_by_path, get_by_path_in_library, get_by_path_projected,
    get_by_presentation_ids, get_entity_official_rating, get_episode_ids_by_seasons,
    get_episode_ids_by_series, get_item_tree_ids, get_item_tree_paths,
    get_provider_ids_for_version, get_recursive_refresh_version_ids, get_scanner_items_by_paths,
    get_similar_items, get_similar_items_projected, get_similar_items_with_policy,
    get_visible_ancestors_projected, get_visible_by_ids_projected, is_version_locked,
    item_type_for_version, list_episode_intros, list_library_paths_under_prefix,
    list_library_physical_paths_after, list_library_video_items_after, list_marker_episodes,
    list_marker_series, list_recent_episodes_for_catch_up_page, list_scoped_physical_paths_after,
    locked_hierarchy_targets, migration_targets_by_paths, now_playing_titles,
    path_in_library_exists, playback_history_item_meta_by_versions, playback_versions,
    playlist_targets, playlist_targets_with_policy, removal_candidates, removal_is_visible,
    tv_child_candidates_by_series_providers, version_candidates_by_emby_import,
    version_candidates_by_paths, version_paths_by_ids, version_paths_for_entity,
    visible_version_ids,
};
pub use query::{
    ItemQuery, MixedPage, VirtualLibraryQuery, canonical_item_type, count_rule_libraries,
    query_cover_artwork, query_items, query_matching_targets, query_mixed_items,
    query_ordered_version_ids,
};
pub use series_metadata::{SeriesHierarchy, series_hierarchy};
pub type VirtualRuleQuery = VirtualLibraryQuery;
pub use emby_core::episode_range::{EpisodeCoords, EpisodeSpan};
pub use taste::{UserTasteProfile, load_user_taste_profile};
pub use tv_folders::{TvFolder, visible_tv_folders};
pub use versions::{
    AttachCanonicalOutcome, MULTI_VERSION_ITEM_TYPES, MergeVersionsResult,
    attach_version_to_existing_entity, canonical_hierarchy_version_id, merge_versions_into_primary,
    remove_alternate_media_sources, visible_version_identity,
};
pub(crate) use write::decode_locked_fields;
pub use write::migrate_renamed_directory_paths_in_roots;
pub use write::migrate_renamed_file_path_in_roots;
pub use write::{
    DeletedMediaCleanup, EpisodeStructureUpdate, ManualIdentificationOutcome, MediaItemInsert,
    MediaItemUpdate, MigrationArtwork, MigrationMetadata, MigrationOutcome, MigrationStrm,
    MigrationWrite, RemovalScope, RenamedPathOutcome, ScanUpdate, ScanWrite, ScannedEpisode,
    SeasonNumber, StagedDeletion, TagAction, apply_manual_identification,
    apply_manual_identification_with_transfer, delete, delete_many, delete_many_matching_paths,
    delete_orphaned_synthetic_tv_containers, detach_library_root, edit_media_streams,
    edit_media_streams_and_check_paths, has_stream_path, insert, insert_independent_scan_files,
    insert_migrated_item, insert_scan_files_partitioned, insert_with_status,
    invalidate_media_info_for_version, is_managed_subtitle_path, mark_chapters_probed_empty,
    merge_chapter_images, merge_external_subtitles, merge_intro_markers,
    migrate_renamed_directory_paths, migrate_renamed_file_path, persist_probed_media,
    replace_media_content, replace_scanned_version, replace_version_with_insert,
    reset_metadata_fields_for_versions, reset_provider_identity_for_version, set_item_public,
    stage_planned_versions, sync_external_subtitles, update_chapters, update_item_tags,
    update_media_info, update_metadata, update_strm_target, update_tv_episode_structure,
    update_version_path,
};

pub(super) use crate::repo::visibility::inherited_official_rating_sql;
pub use crate::repo::visibility::{
    PARENTAL_RATING_VALUE_SQL, inherited_parental_rating_value_sql,
    matches_inherited_parental_rating_limit, matches_parental_rating_limit, parental_rating_value,
};
