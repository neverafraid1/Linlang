//! Handwritten SeaORM identifiers and query-result models for internal PG18
//! MVCC rollup tables whose primary keys (`bigint[]` and `xid8`) intentionally
//! use non-`TryFromU64` PostgreSQL types excluded from `sea-orm-cli` codegen,
//! plus the 42-table schema completeness registry.

use sea_orm::{DeriveIden, EntityName, FromQueryResult, Iden};

use crate::entities;

/// `public.person_library_set_counts` (`PRIMARY KEY (library_ids bigint[])`).
#[derive(Debug, Clone, Copy, DeriveIden)]
pub(crate) enum PersonLibrarySetCountsIden {
    #[sea_orm(iden = "person_library_set_counts")]
    Table,
    LibraryIds,
    IdentityCount,
    NameCount,
}

#[derive(Debug, Clone, FromQueryResult)]
pub(crate) struct PersonLibrarySetCountRow {
    pub library_ids: Vec<i64>,
    pub identity_count: i64,
    pub name_count: i64,
}

/// `public.person_count_dirty` (`PRIMARY KEY (xid xid8)`).
#[derive(Debug, Clone, Copy, DeriveIden)]
pub(crate) enum PersonCountDirtyIden {
    #[sea_orm(iden = "person_count_dirty")]
    Table,
    Xid,
}

/// Returns the sorted list of all 42 `public` PostgreSQL base tables covered by
/// [`crate::entities`] (40 generated standard-PK tables) and [`crate::entities_ext`]
/// (2 internal PG18 rollup tables).
pub fn covered_seaorm_table_names() -> Vec<String> {
    let mut names = vec![
        entities::activity_log::Entity.table_name().to_owned(),
        entities::activity_log_user_ids::Entity
            .table_name()
            .to_owned(),
        entities::api_keys::Entity.table_name().to_owned(),
        entities::collection_items::Entity.table_name().to_owned(),
        entities::collections::Entity.table_name().to_owned(),
        entities::devices::Entity.table_name().to_owned(),
        entities::emby_import_job_libraries::Entity
            .table_name()
            .to_owned(),
        entities::emby_import_jobs::Entity.table_name().to_owned(),
        entities::external_list_items::Entity
            .table_name()
            .to_owned(),
        entities::external_lists::Entity.table_name().to_owned(),
        entities::images::Entity.table_name().to_owned(),
        entities::libraries::Entity.table_name().to_owned(),
        entities::library_item_counts::Entity
            .table_name()
            .to_owned(),
        entities::media_entities::Entity.table_name().to_owned(),
        entities::media_entity_provider_ids::Entity
            .table_name()
            .to_owned(),
        entities::media_presentations::Entity
            .table_name()
            .to_owned(),
        entities::media_versions::Entity.table_name().to_owned(),
        entities::metadata_scrape_queue::Entity
            .table_name()
            .to_owned(),
        entities::people::Entity.table_name().to_owned(),
        entities::person_credits::Entity.table_name().to_owned(),
        entities::person_library_credits::Entity
            .table_name()
            .to_owned(),
        entities::playback_activity::Entity.table_name().to_owned(),
        entities::playback_reporting_ignored_users::Entity
            .table_name()
            .to_owned(),
        entities::playlist_items::Entity.table_name().to_owned(),
        entities::playlists::Entity.table_name().to_owned(),
        entities::remote_episode_catalog::Entity
            .table_name()
            .to_owned(),
        entities::scheduled_tasks::Entity.table_name().to_owned(),
        entities::server_settings::Entity.table_name().to_owned(),
        entities::session_access_tokens::Entity
            .table_name()
            .to_owned(),
        entities::sessions::Entity.table_name().to_owned(),
        entities::smart_collections::Entity.table_name().to_owned(),
        entities::taxonomy_items::Entity.table_name().to_owned(),
        entities::user_collection_data::Entity
            .table_name()
            .to_owned(),
        entities::user_images::Entity.table_name().to_owned(),
        entities::user_item_data::Entity.table_name().to_owned(),
        entities::user_notifications::Entity.table_name().to_owned(),
        entities::user_person_data::Entity.table_name().to_owned(),
        entities::user_scrobble_accounts::Entity
            .table_name()
            .to_owned(),
        entities::user_track_selections::Entity
            .table_name()
            .to_owned(),
        entities::users::Entity.table_name().to_owned(),
        PersonCountDirtyIden::Table.to_string(),
        PersonLibrarySetCountsIden::Table.to_string(),
    ];
    names.sort();
    names
}
