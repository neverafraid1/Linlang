//! A single owner for admin requests, first sync and scheduled runs.
use super::*;
use emby_catalog::library_admin::{
    DeletedLibrary, LibraryAdminService, set_backing_rule, validate_source_libraries,
};
use emby_core::state::MediaResourceKind;
use emby_db::repo::external_lists::{NewExternalList, UpdateExternalList};

pub struct ListInput {
    pub name: String,
    pub provider: &'static str,
    pub source_url: String,
    pub source_list_id: String,
    pub show_missing_items: bool,
    pub collection_type: String,
    pub source_library_ids: Vec<i64>,
    pub pinned_item_ids: Vec<i64>,
    pub max_items: Option<i32>,
    pub auto_refresh_hours: i32,
    pub enabled: bool,
}

pub enum ListAction<'a> {
    Create {
        input: ListInput,
        output_mode: &'a str,
        adopt: Option<i64>,
        overview: (Option<&'a str>, bool),
        sync_now: bool,
    },
    Update {
        id: i64,
        input: ListInput,
        overview: (Option<&'a str>, bool),
    },
    RenameLibrary {
        id: i64,
        library_id: i64,
        name: &'a str,
    },
    Delete {
        id: i64,
        delete_target: bool,
    },
    Sync {
        id: i64,
        cancel: Option<&'a watch::Receiver<bool>>,
    },
}

fn missing(id: i64) -> AppError {
    AppError::NotFound(format!("External list {id} not found"))
}

async fn load(state: &AppState, id: i64) -> AppResult<ExternalListRow> {
    external_lists::get_by_id(&state.db, id)
        .await?
        .ok_or_else(|| missing(id))
}

impl From<ExternalListRow> for ListOutcome {
    fn from(list: ExternalListRow) -> Self {
        Self {
            total_entries: list.total_entries as usize,
            matched_entries: list.matched_entries as usize,
            synced_collection_items: None,
            list,
        }
    }
}

/// A deleted list returns its last snapshot. Only explicit cancellation returns None.
pub async fn execute(state: &AppState, action: ListAction<'_>) -> AppResult<Option<ListOutcome>> {
    use ListAction::*;
    if let Create { input, .. } | Update { input, .. } = &action {
        validate_source_libraries(&state.db, &input.source_library_ids).await?;
    }
    let id = match &action {
        Create {
            input,
            output_mode,
            adopt,
            overview,
            sync_now,
        } => {
            let created = create(state, input, output_mode, *adopt, *overview).await?;
            if !sync_now {
                return Ok(Some(created.into()));
            }
            created.id
        }
        RenameLibrary { id, .. } | Delete { id, .. } | Sync { id, .. } | Update { id, .. } => *id,
    };
    let _guard = sync_lock_for_list(id).lock_owned().await;
    if let Sync { cancel, .. } = &action
        && is_cancelled(*cancel)
    {
        return Ok(None);
    }
    let current = load(state, id).await?;
    match action {
        Update {
            input, overview, ..
        } => {
            let updated = update(state, &current, &input, overview).await?;
            invalidate_targets(state).await;
            Ok(Some(updated.into()))
        }
        RenameLibrary {
            library_id, name, ..
        } => {
            let row = external_lists::rename_library(&state.db, id, library_id, name).await?;
            state.media_cache.invalidate_media_read_cache().await;
            state.indexing.notify_library_watchers();
            Ok(Some(row.into()))
        }
        Delete { delete_target, .. } => {
            remove(state, id, delete_target).await?;
            Ok(Some(current.into()))
        }
        Sync { cancel, .. } => sync::run_locked(state, &current, cancel).await,
        Create { .. } => match sync::run_locked(state, &current, None).await {
            Ok(outcome) => Ok(outcome),
            Err(error) => {
                // Initial sync failure leaves the newly created list editable.
                warn!(list_id=id,%error,"Initial sync failed, retaining external list");
                Ok(Some(load(state, id).await?.into()))
            }
        },
    }
}

async fn invalidate_targets(state: &AppState) {
    state.invalidate_all_visible_library_ids().await;
    state.media_cache.invalidate_media_read_cache().await;
}

async fn create(
    state: &AppState,
    input: &ListInput,
    output_mode: &str,
    adopt_col_id: Option<i64>,
    (overview, update): (Option<&str>, bool),
) -> AppResult<ExternalListRow> {
    let new_list = NewExternalList {
        name: &input.name,
        provider: input.provider,
        source_url: &input.source_url,
        source_list_id: &input.source_list_id,
        output_mode,
        target_library_id: None,
        target_collection_id: None,
        show_missing_items: input.show_missing_items,
        collection_type: &input.collection_type,
        source_library_ids: &input.source_library_ids,
        pinned_item_ids: &input.pinned_item_ids,
        max_items: input.max_items,
        auto_refresh_hours: input.auto_refresh_hours,
        enabled: input.enabled,
    };
    let (list, id, kind) = if output_mode == "collection" {
        let (row, id) = external_lists::insert_with_collection(
            &state.db,
            &new_list,
            adopt_col_id,
            overview,
            update,
        )
        .await?;
        (row, id, MediaResourceKind::Collection)
    } else {
        let (row, id) = LibraryAdminService::new(&state.db)
            .create_managed_library(&new_list)
            .await?;
        (row, id, MediaResourceKind::Library)
    };
    state.media_cache.cache_media_resource_kind(id, kind);
    invalidate_targets(state).await;
    Ok(list)
}

async fn update(
    state: &AppState,
    existing: &ExternalListRow,
    input: &ListInput,
    (overview, update_overview): (Option<&str>, bool),
) -> AppResult<ExternalListRow> {
    let list_id = existing.id;
    // The first successful fetch owns the transition from an adopted
    // collection to generated membership. Never clear it on a source reset.
    let same_source = existing.provider == input.provider
        && existing.source_url == input.source_url
        && existing.source_list_id == input.source_list_id;
    let local_matches = if same_source
        && existing.last_synced_at.is_some()
        && (existing.output_mode == "collection"
            || existing.pinned_item_ids != input.pinned_item_ids
            || existing.source_library_ids != input.source_library_ids
            || existing.max_items != input.max_items
            || existing.collection_type != input.collection_type)
    {
        let mut next = existing.clone();
        next.pinned_item_ids.clone_from(&input.pinned_item_ids);
        next.source_library_ids
            .clone_from(&input.source_library_ids);
        next.max_items = input.max_items;
        next.collection_type.clone_from(&input.collection_type);
        Some(sync::local_matches(state, &next).await?)
    } else {
        None
    };
    let updated = emby_db::repo::external_lists::update_and_reset_if_source_changed(
        &state.db,
        existing,
        &UpdateExternalList {
            local_matches,
            name: &input.name,
            provider: input.provider,
            source_url: &input.source_url,
            source_list_id: &input.source_list_id,
            output_mode: &existing.output_mode,
            show_missing_items: input.show_missing_items,
            collection_type: &input.collection_type,
            source_library_ids: &input.source_library_ids,
            pinned_item_ids: &input.pinned_item_ids,
            max_items: input.max_items,
            auto_refresh_hours: input.auto_refresh_hours,
            enabled: input.enabled,
        },
        overview,
        update_overview,
        |options| {
            set_backing_rule(
                options,
                list_id,
                &input.source_library_ids,
                &input.pinned_item_ids,
                input.max_items,
            )
        },
    )
    .await?
    .ok_or_else(|| missing(list_id))?;

    Ok(updated)
}

async fn remove(state: &AppState, list_id: i64, delete_target: bool) -> AppResult<()> {
    let deleted = LibraryAdminService::new(&state.db)
        .remove_external_list(list_id, delete_target)
        .await?
        .ok_or_else(|| missing(list_id))?;

    if let Some((id, image_paths)) = deleted.removed_library {
        state
            .library_removed(DeletedLibrary { id, image_paths })
            .await;
    } else {
        invalidate_targets(state).await;
    }
    if let Some(col_id) = deleted.removed_collection_id {
        state.media_cache.invalidate_media_resource_kind(col_id);
        crate::image_store::remove_unreferenced_image_paths(
            state,
            &deleted.removed_collection_images,
        )
        .await;
    }

    Ok(())
}
