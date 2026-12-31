//! A single owner for admin requests, first sync and scheduled runs.
use super::*;
use emby_core::state::MediaResourceKind;
use emby_db::repo::external_lists::{NewExternalList, UpdateExternalList};

#[derive(Clone)]
pub struct ListInput {
    pub name: String,
    pub provider: &'static str,
    pub source_url: String,
    pub source_list_id: String,
    pub show_missing_items: bool,
    pub collection_type: String,
    pub source_library_ids: Option<Vec<i64>>,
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
    },
    SyncDue {
        id: i64,
        at: chrono::DateTime<Utc>,
        cancel: Option<&'a watch::Receiver<bool>>,
    },
}

fn missing(id: i64) -> AppError {
    AppError::NotFound(format!("External list {id} not found"))
}

async fn load(state: &LibraryAdmin, id: i64) -> AppResult<ExternalListRow> {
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

/// Scheduled retry path used only when credentials/proxy changed after a
/// previous permanent failure on `id`.
pub(super) async fn execute_sync_due_including_permanent(
    state: &LibraryAdmin,
    id: i64,
    cancel: Option<&watch::Receiver<bool>>,
) -> AppResult<Option<ListOutcome>> {
    let Some(guard) = until_cancelled(cancel, sync_lock_for_list(id).lock_owned()).await else {
        return Ok(None);
    };
    if is_cancelled(cancel) {
        return Ok(None);
    }
    let Some(current) = external_lists::get_failed_scheduled_list(&state.db, id).await? else {
        return Ok(None);
    };
    sync::run_locked(state, guard, &current, SyncTrigger::Automatic, cancel).await
}

/// A deleted list returns its last snapshot. A skipped or cancelled scheduled
/// sync returns None without publishing any changes.
pub async fn execute(
    state: &LibraryAdmin,
    action: ListAction<'_>,
) -> AppResult<Option<ListOutcome>> {
    use ListAction::*;
    let id = match &action {
        Create {
            input,
            output_mode,
            adopt,
            overview,
            sync_now,
        } => {
            let created = create_owned(state, input, output_mode, *adopt, *overview).await?;
            if !sync_now {
                return Ok(Some(created.into()));
            }
            created.id
        }
        RenameLibrary { id, .. }
        | Delete { id, .. }
        | Sync { id }
        | SyncDue { id, .. }
        | Update { id, .. } => *id,
    };
    let cancel = match &action {
        SyncDue { cancel, .. } => *cancel,
        _ => None,
    };
    let Some(guard) = until_cancelled(cancel, sync_lock_for_list(id).lock_owned()).await else {
        return Ok(None);
    };
    // A previous list or a manual request may have occupied the worker since
    // the candidate IDs were read. Recheck using the same batch cutoff.
    let current = if let SyncDue { at, cancel, .. } = &action {
        if is_cancelled(*cancel) {
            return Ok(None);
        }
        let Some(current) = external_lists::get_if_due(&state.db, id, *at).await? else {
            return Ok(None);
        };
        current
    } else {
        load(state, id).await?
    };
    match action {
        Update {
            input, overview, ..
        } => {
            let updated = update_owned(state, guard, current, input, overview).await?;
            Ok(Some(updated.into()))
        }
        RenameLibrary {
            library_id, name, ..
        } => {
            let row = rename_owned(state, guard, current, library_id, name.to_owned()).await?;
            Ok(Some(row.into()))
        }
        Delete { delete_target, .. } => {
            remove_owned(state, guard, id, delete_target).await?;
            Ok(Some(current.into()))
        }
        SyncDue { cancel, .. } => {
            sync::run_locked(state, guard, &current, SyncTrigger::Automatic, cancel).await
        }
        Sync { .. } => sync::run_locked(state, guard, &current, SyncTrigger::Manual, None).await,
        Create { .. } => {
            match sync::run_locked(state, guard, &current, SyncTrigger::Automatic, None).await {
                Ok(outcome) => Ok(outcome),
                Err(error) => {
                    // Initial sync failure leaves the newly created list editable.
                    warn!(list_id=id,%error,"Initial sync failed, retaining external list");
                    Ok(Some(load(state, id).await?.into()))
                }
            }
        }
    }
}

async fn create_owned(
    state: &LibraryAdmin,
    input: &ListInput,
    output_mode: &str,
    adopt_col_id: Option<i64>,
    (overview, update_overview): (Option<&str>, bool),
) -> AppResult<ExternalListRow> {
    let owner = state.clone();
    let owned_input = input.clone();
    let output_mode = output_mode.to_owned();
    let overview = overview.map(str::to_owned);
    state
        .jobs
        .run_owned(async move {
            let new_list = NewExternalList {
                name: &owned_input.name,
                provider: owned_input.provider,
                source_url: &owned_input.source_url,
                source_list_id: &owned_input.source_list_id,
                output_mode: &output_mode,
                target_library_id: None,
                target_collection_id: None,
                show_missing_items: owned_input.show_missing_items,
                collection_type: &owned_input.collection_type,
                source_library_ids: owned_input.source_library_ids.as_deref(),
                pinned_item_ids: &owned_input.pinned_item_ids,
                max_items: owned_input.max_items,
                auto_refresh_hours: owned_input.auto_refresh_hours,
                enabled: owned_input.enabled,
            };
            let (result, kind) = if output_mode == "collection" {
                let result = external_lists::insert_with_collection(
                    &owner.db,
                    &new_list,
                    adopt_col_id,
                    overview.as_deref(),
                    update_overview,
                )
                .await;
                (result, MediaResourceKind::Collection)
            } else {
                let result = external_lists::insert_with_library(&owner.db, &new_list).await;
                (result, MediaResourceKind::Library)
            };
            if result.is_err() {
                owner.media_cache.clear_media_resource_kinds();
            }
            owner.invalidate_all_visible_library_ids().await;
            let (list, id) = result?;
            owner.media_cache.cache_media_resource_kind(id, kind);
            Ok::<_, AppError>(list)
        })
        .await
}

async fn update_owned(
    state: &LibraryAdmin,
    guard: OwnedMutexGuard<()>,
    existing: ExternalListRow,
    input: ListInput,
    (overview, update_overview): (Option<&str>, bool),
) -> AppResult<ExternalListRow> {
    let owner = state.clone();
    let overview = overview.map(str::to_owned);
    state
        .jobs
        .run_owned(async move {
            let _guard = guard;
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
                Some(sync::local_matches(&owner, &next).await?)
            } else {
                None
            };
            let updated = external_lists::update_and_reset_if_source_changed(
                &owner.db,
                &existing,
                &UpdateExternalList {
                    local_matches,
                    name: &input.name,
                    provider: input.provider,
                    source_url: &input.source_url,
                    source_list_id: &input.source_list_id,
                    output_mode: &existing.output_mode,
                    show_missing_items: input.show_missing_items,
                    collection_type: &input.collection_type,
                    source_library_ids: input.source_library_ids.as_deref(),
                    pinned_item_ids: &input.pinned_item_ids,
                    max_items: input.max_items,
                    auto_refresh_hours: input.auto_refresh_hours,
                    enabled: input.enabled,
                },
                overview.as_deref(),
                update_overview,
            )
            .await;
            let should_invalidate = match &updated {
                Ok(Some(row)) => {
                    *row != existing || (update_overview && existing.output_mode == "collection")
                }
                Ok(None) | Err(_) => true,
            };
            if should_invalidate {
                owner.invalidate_all_visible_library_ids().await;
            }
            let updated = updated?.ok_or_else(|| missing(list_id))?;
            Ok::<_, AppError>(updated)
        })
        .await
}

async fn rename_owned(
    state: &LibraryAdmin,
    guard: OwnedMutexGuard<()>,
    current: ExternalListRow,
    library_id: i64,
    name: String,
) -> AppResult<ExternalListRow> {
    let owner = state.clone();
    state
        .jobs
        .run_owned(async move {
            let _guard = guard;
            let row =
                external_lists::rename_library(&owner.db, current.id, library_id, &name).await;
            let should_invalidate = match &row {
                Ok(saved) => *saved != current,
                Err(_) => true,
            };
            if should_invalidate {
                owner.media_cache.invalidate_media_read_cache().await;
            }
            let row = row?;
            Ok::<_, AppError>(row)
        })
        .await
}

async fn remove_owned(
    state: &LibraryAdmin,
    guard: OwnedMutexGuard<()>,
    list_id: i64,
    delete_target: bool,
) -> AppResult<()> {
    let owner = state.clone();
    state
        .jobs
        .run_owned(async move {
            let _guard = guard;
            let result =
                external_lists::delete_with_targets(&owner.db, list_id, delete_target).await;
            owner.media_cache.clear_media_resource_kinds();
            owner.invalidate_all_visible_library_ids().await;
            if delete_target && result.is_err() {
                owner.indexing.notify_library_watchers();
            }
            let deleted = result?.ok_or_else(|| missing(list_id))?;

            if let Some((_, image_paths)) = deleted.removed_library {
                owner.indexing.notify_library_watchers();
                crate::image_store::remove_unreferenced_image_paths(&owner.images, &image_paths)
                    .await;
            }
            if deleted.removed_collection_id.is_some() {
                crate::image_store::remove_unreferenced_image_paths(
                    &owner.images,
                    &deleted.removed_collection_images,
                )
                .await;
            }
            Ok::<_, AppError>(())
        })
        .await
}
