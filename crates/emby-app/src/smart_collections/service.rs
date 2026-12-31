//! Rule mutations and materialization share the same owner for HTTP and scheduled work.
use std::sync::Arc;

use super::sync::{
    evaluate_smart_collection_matched_ids, lock_smart_collection_sync,
    parse_smart_collection_config,
};
use crate::{AppError, AppResult, library_admin::LibraryAdmin};
use emby_catalog::library_admin::{
    CollectionDestination, CollectionRule, LibraryAdminService, LibraryDeleteIntent,
    validate_source_libraries,
};
use emby_core::{
    state::MediaResourceKind,
    virtual_library::{VirtualLibraryConfig, VirtualLibraryMode},
};
use emby_db::{
    DbError,
    models::{LibraryRow, SmartCollectionRow},
    repo::{libraries, smart_collections},
};
use serde_json::json;

pub enum RuleTarget {
    VirtualLibrary(LibraryRow),
    SmartCollection(SmartCollectionRow),
}

/// Owned per-rule synchronization guard acquired before reading a mutable rule
/// and held through owned publication, invalidation, and disk cleanup.
pub struct RuleSyncGuard {
    id: i64,
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

pub enum RuleOutput {
    Library,
    Collection { adopt: Option<i64> },
}

pub struct RuleInput<'a> {
    pub name: &'a str,
    pub collection_type: &'a str,
    pub config: &'a VirtualLibraryConfig,
    pub overview: (Option<&'a str>, bool),
}

pub enum RuleAction<'a> {
    Save {
        existing: Option<Box<(RuleTarget, RuleSyncGuard)>>,
        output: RuleOutput,
        input: RuleInput<'a>,
    },
    Delete(i64),
    Sync(i64),
}

fn is_uncertain_commit_error(error: &DbError) -> bool {
    !matches!(
        error,
        DbError::NotFound(_)
            | DbError::MissingParent(_)
            | DbError::Conflict(_)
            | DbError::ValidationError(_)
    )
}

/// Load a virtual library or smart collection snapshot without taking the
/// per-rule sync lock. Mutable updates must use [`lock_and_load`].
pub async fn load(state: &LibraryAdmin, id: i64) -> AppResult<RuleTarget> {
    if let Some(library) = libraries::get_by_id(&state.db, id).await? {
        if library.virtual_library_config()?.is_none() {
            return Err(AppError::ValidationError("目标媒体库不是虚拟媒体库".into()));
        }
        return Ok(RuleTarget::VirtualLibrary(library));
    }
    let row = smart_collections::get_by_collection_id(&state.db, id)
        .await?
        .ok_or_else(|| {
            AppError::NotFound(format!(
                "Virtual library or smart collection {id} not found"
            ))
        })?;
    parse_smart_collection_config(&row.config)?;
    Ok(RuleTarget::SmartCollection(row))
}

/// Acquire the per-rule synchronization guard BEFORE loading the authoritative
/// rule snapshot so concurrent syncs cannot race between load and save.
pub async fn lock_and_load(
    state: &LibraryAdmin,
    id: i64,
) -> AppResult<(RuleTarget, RuleSyncGuard)> {
    let guard = lock_smart_collection_sync(id).await;
    let target = load(state, id).await?;
    Ok((target, RuleSyncGuard { id, _guard: guard }))
}

/// Delete returns the removed snapshot. Sync always reads the current rule
/// under the same per-collection guard as publication and conversion.
pub async fn execute(state: &LibraryAdmin, action: RuleAction<'_>) -> AppResult<RuleTarget> {
    match action {
        RuleAction::Save {
            existing,
            output,
            input,
        } => {
            let existing = existing.map(|boxed| *boxed);
            if let Some((RuleTarget::VirtualLibrary(library), _)) = &existing
                && library
                    .virtual_library_config()?
                    .is_some_and(|cfg| cfg.mode == VirtualLibraryMode::ExternalList)
            {
                return Err(AppError::ValidationError(
                    "外部榜单驱动的虚拟媒体库请通过 /Linlang/ExternalLists 接口管理".into(),
                ));
            }
            validate_source_libraries(&state.db, &input.config.source_library_ids).await?;
            match output {
                RuleOutput::Library => save_library(state, existing, input).await,
                RuleOutput::Collection { adopt } => {
                    save_collection(state, existing, input, adopt).await
                }
            }
        }
        RuleAction::Delete(id) => delete_rule(state, id).await,
        RuleAction::Sync(id) => sync_rule_owned(state, id).await,
    }
}

async fn delete_rule(state: &LibraryAdmin, id: i64) -> AppResult<RuleTarget> {
    let (target, guard) = lock_and_load(state, id).await?;
    let owner = state.clone();
    state
        .jobs
        .run_owned(async move {
            let _guard = guard;
            match &target {
                RuleTarget::VirtualLibrary(_) => {
                    let deleted = match LibraryAdminService::new(&owner.db)
                        .delete(id, LibraryDeleteIntent::VirtualLibrary)
                        .await
                    {
                        Ok(deleted) => deleted,
                        Err(error) => {
                            if is_uncertain_commit_error(&error) {
                                owner.media_cache.clear_media_resource_kinds();
                                owner.invalidate_all_visible_library_ids().await;
                                owner.indexing.notify_library_watchers();
                            }
                            return Err(AppError::from(error));
                        }
                    };
                    owner.library_removed(deleted).await;
                }
                RuleTarget::SmartCollection(row) => {
                    let images = match smart_collections::delete(&owner.db, row).await {
                        Ok(images) => images,
                        Err(error) => {
                            if is_uncertain_commit_error(&error) {
                                owner.media_cache.invalidate_media_resource_kind(id);
                                owner.media_cache.invalidate_media_read_cache().await;
                            }
                            return Err(AppError::from(error));
                        }
                    };
                    collection_removed(&owner, id, &images).await;
                }
            }
            Ok::<_, AppError>(target)
        })
        .await
}

async fn sync_rule_owned(state: &LibraryAdmin, id: i64) -> AppResult<RuleTarget> {
    let guard = lock_smart_collection_sync(id).await;
    let current = load_smart_collection_for_sync(&state.db, id).await?;
    let config = parse_smart_collection_config(&current.config)?;
    let enable_pinyin_sort = state
        .runtime_config
        .read()
        .await
        .enhancements
        .enable_pinyin_sort;
    let ordered_version_ids = evaluate_smart_collection_matched_ids(
        &state.db,
        current.collection_id,
        &current.collection_type,
        &config,
        None,
        enable_pinyin_sort,
    )
    .await?;
    let pool = state.db.clone();
    let cache = state.media_cache.clone();
    state
        .jobs
        .run_owned(async move {
            let _guard = guard;
            match smart_collections::refresh_members(&pool, &current, &ordered_version_ids).await {
                Ok(true) => cache.invalidate_media_read_cache().await,
                Ok(false) => {}
                Err(error) => {
                    if is_uncertain_commit_error(&error) {
                        cache.invalidate_media_read_cache().await;
                    }
                    return Err(AppError::from(error));
                }
            }
            reload_collection(&pool, id).await
        })
        .await
}

async fn load_smart_collection_for_sync(
    pool: &emby_db::PgPool,
    id: i64,
) -> AppResult<SmartCollectionRow> {
    let Some(current) = smart_collections::get_by_collection_id(pool, id).await? else {
        if let Some(lib) = libraries::get_by_id(pool, id).await? {
            let message = if lib.virtual_library_config()?.is_some() {
                "虚拟媒体库在读取时实时计算，无需手动同步；仅智能合集（BoxSet）支持手动同步"
            } else {
                "目标媒体库不是虚拟媒体库"
            };
            return Err(AppError::ValidationError(message.into()));
        }
        return Err(AppError::NotFound(format!(
            "Virtual library or smart collection {id} not found"
        )));
    };
    Ok(current)
}

#[cfg(test)]
pub(super) async fn sync_rule(
    pool: &emby_db::PgPool,
    cache: &emby_catalog::MediaReadCache,
    id: i64,
    cancel: Option<&tokio::sync::watch::Receiver<bool>>,
) -> AppResult<bool> {
    let invalidation = super::sync::BatchInvalidationState::new_for_test(cache.clone());
    let ran = sync_rule_deferred(None, pool, id, None, false, Some(&invalidation), cancel).await?;
    if invalidation.is_dirty() {
        cache.invalidate_media_read_cache().await;
    }
    Ok(ran)
}

pub(super) async fn sync_rule_deferred(
    jobs: Option<&crate::runtime::JobRuntime>,
    pool: &emby_db::PgPool,
    id: i64,
    preloaded_physical: Option<&[(i64, String)]>,
    enable_pinyin_sort: bool,
    invalidation: Option<&Arc<super::sync::BatchInvalidationState>>,
    cancel: Option<&tokio::sync::watch::Receiver<bool>>,
) -> AppResult<bool> {
    let Some(guard) =
        emby_core::concurrency::until_cancelled(cancel, lock_smart_collection_sync(id)).await
    else {
        return Ok(false);
    };
    let current = load_smart_collection_for_sync(pool, id).await?;
    let config = parse_smart_collection_config(&current.config)?;
    let ordered_version_ids = evaluate_smart_collection_matched_ids(
        pool,
        current.collection_id,
        &current.collection_type,
        &config,
        preloaded_physical,
        enable_pinyin_sort,
    )
    .await?;
    // Finish the current query, then decide whether to begin publication.
    // Once started, publication and marking batch invalidation must complete.
    if cancel.is_some_and(|rx| *rx.borrow()) {
        return Ok(false);
    }
    let publish = {
        let pool = pool.clone();
        let invalidation = invalidation.cloned();
        async move {
            let _guard = guard;
            match smart_collections::refresh_members(&pool, &current, &ordered_version_ids).await {
                Ok(changed) => {
                    if changed && let Some(state) = &invalidation {
                        state.mark_dirty_and_invalidate_if_orphaned().await;
                    }
                    Ok::<_, AppError>(true)
                }
                Err(error) => {
                    if is_uncertain_commit_error(&error)
                        && let Some(state) = &invalidation
                    {
                        state.mark_dirty_and_invalidate_if_orphaned().await;
                    }
                    Err(AppError::from(error))
                }
            }
        }
    };
    if let Some(jobs) = jobs {
        jobs.run_owned(publish).await
    } else {
        publish.await
    }
}

async fn finish_created_library(owner: &LibraryAdmin, id: i64) -> AppResult<RuleTarget> {
    owner
        .media_cache
        .cache_media_resource_kind(id, MediaResourceKind::Library);
    owner.invalidate_all_visible_library_ids().await;
    libraries::get_by_id(&owner.db, id)
        .await?
        .map(RuleTarget::VirtualLibrary)
        .ok_or_else(|| {
            AppError::InternalError("Created virtual library could not be reloaded".into())
        })
}

async fn save_library(
    state: &LibraryAdmin,
    existing: Option<(RuleTarget, RuleSyncGuard)>,
    input: RuleInput<'_>,
) -> AppResult<RuleTarget> {
    let name = input.name.to_owned();
    let collection_type = input.collection_type.to_owned();
    let config = input.config.clone();
    let options = if matches!(existing, Some((RuleTarget::VirtualLibrary(_), _))) {
        None
    } else {
        let mut options = json!({});
        VirtualLibraryConfig::write_into_library_options(&mut options, &config)
            .map_err(|error| AppError::ValidationError(error.to_string()))?;
        Some(options)
    };
    let owner = state.clone();
    state
        .jobs
        .run_owned(async move {
            match existing {
                Some((RuleTarget::VirtualLibrary(lib), guard)) => {
                    let _guard = guard;
                    let (library, changed) = match libraries::update_virtual_library(
                        &owner.db,
                        lib.id,
                        &name,
                        &collection_type,
                        &config,
                    )
                    .await
                    {
                        Ok(result) => result,
                        Err(error) => {
                            if is_uncertain_commit_error(&error) {
                                owner.invalidate_all_visible_library_ids().await;
                            }
                            return Err(AppError::from(error));
                        }
                    };
                    if changed {
                        owner.invalidate_all_visible_library_ids().await;
                    }
                    Ok(RuleTarget::VirtualLibrary(library))
                }
                Some((RuleTarget::SmartCollection(source), guard)) => {
                    let _guard = guard;
                    let options = options.unwrap_or_else(|| json!({}));
                    let (id, images) = match smart_collections::convert_to_library(
                        &owner.db,
                        &source,
                        &name,
                        &collection_type,
                        &options,
                    )
                    .await
                    {
                        Ok(result) => result,
                        Err(error) => {
                            if is_uncertain_commit_error(&error) {
                                owner
                                    .media_cache
                                    .invalidate_media_resource_kind(source.collection_id);
                                owner.invalidate_all_visible_library_ids().await;
                            }
                            return Err(AppError::from(error));
                        }
                    };
                    collection_removed(&owner, source.collection_id, &images).await;
                    finish_created_library(&owner, id).await
                }
                None => {
                    let options = options.unwrap_or_else(|| json!({}));
                    let id = match libraries::insert(
                        &owner.db,
                        &name,
                        &collection_type,
                        &json!([]),
                        &options,
                    )
                    .await
                    {
                        Ok(id) => id,
                        Err(error) => {
                            if is_uncertain_commit_error(&error) {
                                owner.invalidate_all_visible_library_ids().await;
                            }
                            return Err(AppError::from(error));
                        }
                    };
                    finish_created_library(&owner, id).await
                }
            }
        })
        .await
}

async fn save_collection(
    state: &LibraryAdmin,
    existing: Option<(RuleTarget, RuleSyncGuard)>,
    input: RuleInput<'_>,
    adopt: Option<i64>,
) -> AppResult<RuleTarget> {
    let mut guards = Vec::with_capacity(2);
    let (source_library, destination) = match existing {
        Some((RuleTarget::SmartCollection(row), guard)) => {
            guards.push(guard);
            (None, CollectionDestination::Update(row))
        }
        Some((RuleTarget::VirtualLibrary(source), source_guard)) => {
            if adopt == Some(source.id) {
                return Err(AppError::ValidationError(
                    "不能将虚拟媒体库转换为采纳自身".into(),
                ));
            }
            let destination = match adopt {
                Some(id) => CollectionDestination::Adopt(id),
                None => CollectionDestination::reserve(&state.db).await?,
            };
            let dest_id = destination.id();
            // Always acquire per-rule locks in strict ascending ID order to
            // prevent AB-BA deadlocks across concurrent conversions.
            if dest_id == source_guard.id {
                guards.push(source_guard);
            } else if dest_id > source_guard.id {
                guards.push(source_guard);
                let dest_guard = lock_smart_collection_sync(dest_id).await;
                guards.push(RuleSyncGuard {
                    id: dest_id,
                    _guard: dest_guard,
                });
            } else {
                let source_id = source_guard.id;
                drop(source_guard);
                let dest_guard = lock_smart_collection_sync(dest_id).await;
                let reacquired_source = lock_smart_collection_sync(source_id).await;
                guards.push(RuleSyncGuard {
                    id: dest_id,
                    _guard: dest_guard,
                });
                guards.push(RuleSyncGuard {
                    id: source_id,
                    _guard: reacquired_source,
                });
                let current = libraries::get_by_id(&state.db, source_id).await?;
                source.require_current_virtual_source(current.as_ref())?;
            }
            (Some(source), destination)
        }
        None => {
            let destination = match adopt {
                Some(id) => CollectionDestination::Adopt(id),
                None => CollectionDestination::reserve(&state.db).await?,
            };
            let dest_id = destination.id();
            let dest_guard = lock_smart_collection_sync(dest_id).await;
            guards.push(RuleSyncGuard {
                id: dest_id,
                _guard: dest_guard,
            });
            (None, destination)
        }
    };
    let id = destination.id();
    let RuleInput {
        name,
        collection_type,
        config,
        overview: (overview, update_overview),
    } = input;
    // Keep read-only evaluation outside the owned mutation boundary so a
    // client disconnect before SQL publication cleanly cancels the query.
    let enable_pinyin_sort = state
        .runtime_config
        .read()
        .await
        .enhancements
        .enable_pinyin_sort;
    let ids = evaluate_smart_collection_matched_ids(
        &state.db,
        id,
        collection_type,
        config,
        None,
        enable_pinyin_sort,
    )
    .await?;
    let config_json =
        serde_json::to_value(config).map_err(|error| AppError::InternalError(error.to_string()))?;
    let owner = state.clone();
    let name = name.to_owned();
    let overview = overview.map(str::to_owned);
    let collection_type = collection_type.to_owned();
    state
        .jobs
        .run_owned(async move {
            let _guards = guards;
            let rule = CollectionRule {
                name: &name,
                overview: overview.as_deref(),
                update_overview,
                collection_type: &collection_type,
                config: &config_json,
                ordered_version_ids: &ids,
            };
            if let Some(source) = source_library {
                let deleted = match LibraryAdminService::new(&owner.db)
                    .convert(&source, destination, rule)
                    .await
                {
                    Ok(deleted) => deleted,
                    Err(error) => {
                        if is_uncertain_commit_error(&error) {
                            owner.media_cache.clear_media_resource_kinds();
                            owner.invalidate_all_visible_library_ids().await;
                            owner.indexing.notify_library_watchers();
                        }
                        return Err(AppError::from(error));
                    }
                };
                owner.library_removed(deleted).await;
            } else {
                if let Err(error) = smart_collections::publish(&owner.db, destination, rule).await {
                    if is_uncertain_commit_error(&error) {
                        owner.media_cache.invalidate_media_resource_kind(id);
                        owner.media_cache.invalidate_media_read_cache().await;
                    }
                    return Err(AppError::from(error));
                }
                owner.media_cache.invalidate_media_read_cache().await;
            }
            owner
                .media_cache
                .cache_media_resource_kind(id, MediaResourceKind::Collection);
            reload_collection(&owner.db, id).await
        })
        .await
}

async fn reload_collection(pool: &emby_db::PgPool, id: i64) -> AppResult<RuleTarget> {
    smart_collections::get_by_collection_id(pool, id)
        .await?
        .map(RuleTarget::SmartCollection)
        .ok_or_else(|| AppError::NotFound(format!("Smart collection {id} not found")))
}

async fn collection_removed(state: &LibraryAdmin, id: i64, images: &[String]) {
    state.media_cache.invalidate_media_resource_kind(id);
    state.media_cache.invalidate_media_read_cache().await;
    crate::image_store::remove_unreferenced_image_paths(&state.images, images).await;
}
