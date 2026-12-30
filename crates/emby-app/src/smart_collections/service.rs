//! Rule mutations and materialization share the same owner for HTTP and scheduled work.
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
    models::{LibraryRow, SmartCollectionRow},
    repo::{libraries, smart_collections},
};
use serde_json::json;

pub enum RuleTarget {
    VirtualLibrary(LibraryRow),
    SmartCollection(SmartCollectionRow),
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
        existing: Option<&'a RuleTarget>,
        output: RuleOutput,
        input: RuleInput<'a>,
    },
    Delete(i64),
    Sync(i64),
}

/// Updates use the loaded snapshot to preserve the original output mode and
/// let the transaction reject a rule changed during evaluation.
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

/// Delete returns the removed snapshot. Sync always reads the current rule
/// under the same per-collection guard as publication and conversion.
pub async fn execute(state: &LibraryAdmin, action: RuleAction<'_>) -> AppResult<RuleTarget> {
    match action {
        RuleAction::Save {
            existing,
            output,
            input,
        } => {
            if let Some(RuleTarget::VirtualLibrary(library)) = existing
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
        RuleAction::Delete(id) => {
            let _guard = lock_smart_collection_sync(id).await;
            let target = load(state, id).await?;
            match &target {
                RuleTarget::VirtualLibrary(_) => {
                    let deleted = LibraryAdminService::new(&state.db)
                        .delete(id, LibraryDeleteIntent::VirtualLibrary)
                        .await?;
                    state.library_removed(deleted).await;
                }
                RuleTarget::SmartCollection(row) => {
                    let images = smart_collections::delete(&state.db, row).await?;
                    collection_removed(state, id, &images).await;
                }
            }
            Ok(target)
        }
        RuleAction::Sync(id) => {
            sync_rule(&state.db, &state.media_cache, id, None).await?;
            reload_collection(&state.db, id).await
        }
    }
}
pub(super) async fn sync_rule(
    pool: &emby_db::PgPool,
    cache: &emby_catalog::MediaReadCache,
    id: i64,
    cancel: Option<&tokio::sync::watch::Receiver<bool>>,
) -> AppResult<bool> {
    let Some(_guard) =
        emby_core::concurrency::until_cancelled(cancel, lock_smart_collection_sync(id)).await
    else {
        return Ok(false);
    };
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
    let config = parse_smart_collection_config(&current.config)?;
    let ordered_version_ids = evaluate_smart_collection_matched_ids(
        pool,
        current.collection_id,
        &current.collection_type,
        &config,
    )
    .await?;
    // Finish the current query, then decide whether to begin publication.
    // Once started, publication and its cache invalidation must complete.
    if cancel.is_some_and(|rx| *rx.borrow()) {
        return Ok(false);
    }
    if smart_collections::refresh_members(pool, &current, &ordered_version_ids).await? {
        cache.invalidate_media_read_cache().await;
    }
    Ok(true)
}

async fn save_library(
    state: &LibraryAdmin,
    existing: Option<&RuleTarget>,
    input: RuleInput<'_>,
) -> AppResult<RuleTarget> {
    let RuleInput {
        name,
        collection_type,
        config,
        ..
    } = input;
    if let Some(RuleTarget::VirtualLibrary(lib)) = existing {
        let (library, changed) =
            libraries::update_virtual_library(&state.db, lib.id, name, collection_type, config)
                .await?;
        if changed {
            state.invalidate_all_visible_library_ids().await;
        }
        return Ok(RuleTarget::VirtualLibrary(library));
    }
    let mut options = json!({});
    VirtualLibraryConfig::write_into_library_options(&mut options, config)
        .map_err(|error| AppError::ValidationError(error.to_string()))?;
    let id = if let Some(RuleTarget::SmartCollection(source)) = existing {
        let _guard = lock_smart_collection_sync(source.collection_id).await;
        let (id, images) = smart_collections::convert_to_library(
            &state.db,
            source,
            name,
            collection_type,
            &options,
        )
        .await?;
        collection_removed(state, source.collection_id, &images).await;
        id
    } else {
        libraries::insert(&state.db, name, collection_type, &json!([]), &options).await?
    };
    state
        .media_cache
        .cache_media_resource_kind(id, MediaResourceKind::Library);
    state.invalidate_all_visible_library_ids().await;
    libraries::get_by_id(&state.db, id)
        .await?
        .map(RuleTarget::VirtualLibrary)
        .ok_or_else(|| {
            AppError::InternalError("Created virtual library could not be reloaded".into())
        })
}

async fn save_collection(
    state: &LibraryAdmin,
    existing: Option<&RuleTarget>,
    input: RuleInput<'_>,
    adopt: Option<i64>,
) -> AppResult<RuleTarget> {
    let destination = match (existing, adopt) {
        (Some(RuleTarget::SmartCollection(row)), _) => CollectionDestination::Update(row.clone()),
        (_, Some(id)) => CollectionDestination::Adopt(id),
        (_, None) => CollectionDestination::reserve(&state.db).await?,
    };
    let id = destination.id();
    let _guard = lock_smart_collection_sync(id).await;
    let RuleInput {
        name,
        collection_type,
        config,
        overview: (overview, update_overview),
    } = input;
    let ids = evaluate_smart_collection_matched_ids(&state.db, id, collection_type, config).await?;
    let config =
        serde_json::to_value(config).map_err(|error| AppError::InternalError(error.to_string()))?;
    let rule = CollectionRule {
        name,
        overview,
        update_overview,
        collection_type,
        config: &config,
        ordered_version_ids: &ids,
    };
    if let Some(RuleTarget::VirtualLibrary(source)) = existing {
        let deleted = LibraryAdminService::new(&state.db)
            .convert(source.id, destination, rule)
            .await?;
        state.library_removed(deleted).await;
    } else {
        smart_collections::publish(&state.db, destination, rule).await?;
        state.media_cache.invalidate_media_read_cache().await;
    }
    state
        .media_cache
        .cache_media_resource_kind(id, MediaResourceKind::Collection);
    reload_collection(&state.db, id).await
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
