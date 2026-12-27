use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbErr, EntityTrait, QuerySelect,
    TransactionTrait,
    sea_query::{Expr, Query, UpdateStatement, extension::postgres::PgExpr},
};

use super::super::versions::entity_shared_elsewhere;
use super::*;
use crate::repo::items::version_locks::{
    clear_entity_provider_identity_tx, create_provisional_entity, move_presentation_to_entity,
};
use crate::{
    entities::{
        media_entities::{Column as EntCol, Entity as MediaEntities},
        media_versions::{Column as VerCol, Entity as MediaVersions},
    },
    orm::{orm_db, orm_err},
    repo::{
        search_index::entity_search_and_sort_keys,
        user_data_key::sync_locked_entities_user_data_keys_orm,
    },
};

// Wave 2 compile isolation. Remove this reference with the private helper in
// write/mod.rs. Metadata no longer calls it, even on a retry.
const _: () = {
    let _ = super::sync_canonical_keys_in_tx;
};

async fn sync_canonical_keys_in_tx_orm(
    tx: &DatabaseTransaction,
    canonical: &CanonicalVersion,
    replace_provider_ids: bool,
) -> AppResult<()> {
    let mut entities = vec![canonical.entity_id];
    entities.extend_from_slice(&canonical.locked_descendant_entity_ids);
    entities.sort_unstable();
    entities.dedup();

    // A redirect can enrich the survivor. The pre-mutation exclusions in
    // key_sync_extra keep the old source and its descendants isolated.
    let mode = if !canonical.redirected_to_existing_entity
        && (replace_provider_ids || canonical.source_conflicted)
    {
        KeySyncMode::Reidentify
    } else {
        KeySyncMode::Enrich
    };
    sync_locked_entities_user_data_keys_orm(tx, &entities, &canonical.key_sync_extra, mode).await
}

fn provider_ids_value(ids: &JsonValue, replace: bool) -> Expr {
    if replace {
        Expr::val(ids.clone())
    } else {
        // A malformed stored value must never turn the JSONB merge into an array.
        Expr::cust("CASE WHEN jsonb_typeof(provider_ids) = 'object' THEN provider_ids ELSE '{}'::jsonb END")
            .concatenate(ids.clone())
    }
}

/// Persist metadata and return the version that remains addressable after
/// identity resolution. For normal files this is `id`; a duplicate synthetic
/// Series/Season is collapsed into the canonical hierarchy version.
pub async fn update_metadata(pool: &PgPool, id: i64, row: &MediaItemUpdate) -> AppResult<i64> {
    let write = update_metadata_with_status(pool, id, row, false).await?;
    Ok(write.version_id)
}

impl MediaItemUpdate {
    /// Finalizing imported items must honor locks on both a direct target
    /// and a survivor selected under canonical provider locks.
    pub async fn apply_migration(
        &self,
        pool: &PgPool,
        id: i64,
        _hierarchy: bool,
    ) -> AppResult<MigrationWrite> {
        update_metadata_with_status(pool, id, self, true).await
    }
}

pub(super) async fn update_metadata_with_status(
    pool: &PgPool,
    id: i64,
    row: &MediaItemUpdate,
    abort_if_source_locked: bool,
) -> AppResult<MigrationWrite> {
    let provider_ids_obj = row.provider_ids.as_ref().filter(|v| v.is_object());
    let replace_provider_ids = row.replace_provider_ids && provider_ids_obj.is_some();
    let will_sync_key = provider_ids_obj.is_some()
        || row.index_number.is_some()
        || row.parent_index_number.is_some();

    let db = orm_db(pool);
    for _attempt in 0..4 {
        let transaction = db.begin().await.map_err(orm_err)?;
        let canonical = match canonical_entity_for_version_with_options(
            &transaction,
            id,
            provider_ids_obj,
            CanonicalResolveOptions {
                replace_provider_ids,
                write_provider_bindings: true,
                will_sync_key,
                abort_if_source_locked,
                ..Default::default()
            },
        )
        .await?
        {
            CanonicalResolution::Resolved(canonical) => canonical,
            CanonicalResolution::TargetChanged => {
                transaction.rollback().await.map_err(orm_err)?;
                continue;
            }
            CanonicalResolution::SourceLocked(entity_id) => {
                transaction.rollback().await.map_err(orm_err)?;
                return Ok(MigrationWrite::preserved(id, entity_id));
            }
        };
        let entity_id = canonical.entity_id;
        let canonical_provider_ids = canonical.provider_ids.as_ref().filter(|v| v.is_object());
        // When manual Identify redirects a source item onto an already-existing
        // canonical entity, never overwrite/shrink that target entity's full
        // provider_ids (and never mutate a locked target entity at all!).
        let effective_replace_provider_ids =
            replace_provider_ids && !canonical.redirected_to_existing_entity;
        let preserved_locked_target =
            canonical.redirected_to_existing_entity && canonical.target_is_locked;
        if !preserved_locked_target {
            write_entity_metadata(
                &transaction,
                entity_id,
                row,
                canonical_provider_ids,
                effective_replace_provider_ids,
            )
            .await?;
        }

        if will_sync_key || canonical.key_sync_extra.has_pending_work() {
            sync_canonical_keys_in_tx_orm(&transaction, &canonical, replace_provider_ids).await?;
        }

        if let Some(run_time_ticks) = row.run_time_ticks
            && (!preserved_locked_target || canonical.version_id == id)
        {
            let update = Query::update()
                .table(MediaVersions)
                .value(VerCol::RunTimeTicks, run_time_ticks)
                .value(VerCol::DateModified, Expr::current_timestamp())
                .and_where(VerCol::Id.eq(canonical.version_id))
                .take();
            transaction.execute(&update).await.map_err(orm_err)?;
        }
        transaction.commit().await.map_err(orm_err)?;
        return Ok(MigrationWrite {
            version_id: canonical.version_id,
            entity_id,
            created: false,
            preserved_locked_target,
        });
    }

    Err(AppError::InternalError(
        "Canonical entity target changed repeatedly while updating metadata".into(),
    ))
}

/// Skip absent or malformed fields. Explicit clears take priority over values.
fn metadata_fields(row: &MediaItemUpdate) -> (UpdateStatement, Option<JsonValue>) {
    let extra = row.extra_data.as_ref().and_then(JsonValue::as_object);
    let is_locked = row.is_locked.or_else(|| extra?.get("LockData")?.as_bool());
    let collection_field = |value: Option<&str>, key: &str| {
        non_empty_trimmed(value).or_else(|| non_empty_trimmed(extra?.get(key)?.as_str()))
    };
    let tmdb_collection_id =
        collection_field(row.tmdb_collection_id.as_deref(), "TmdbCollectionId");
    let tmdb_collection_name =
        collection_field(row.tmdb_collection_name.as_deref(), "TmdbCollectionName");
    let cleaned_extra_data = extra.cloned().and_then(|mut fields| {
        for key in STRIPPED_ENTITY_EXTRA_KEYS {
            fields.remove(key);
        }
        (!fields.is_empty()).then_some(JsonValue::Object(fields))
    });

    let mut update = Query::update();
    update.table(MediaEntities);
    for (column, value) in [
        (EntCol::Name, &row.name),
        (EntCol::OriginalTitle, &row.original_title),
        (EntCol::SortName, &row.sort_name),
        (EntCol::Overview, &row.overview),
        (EntCol::Tagline, &row.tagline),
        (EntCol::OfficialRating, &row.official_rating),
        (EntCol::TmdbCollectionId, &tmdb_collection_id),
        (EntCol::TmdbCollectionName, &tmdb_collection_name),
    ] {
        if let Some(value) = value {
            update.value(column, value.clone());
        }
    }
    for (column, value) in [
        (EntCol::BackdropImageTags, &row.backdrop_image_tags),
        (EntCol::People, &row.people),
        (EntCol::Genres, &row.genres),
        (EntCol::Studios, &row.studios),
        (EntCol::Tags, &row.tags),
        (EntCol::ExternalUrls, &row.external_urls),
        (EntCol::RemoteTrailers, &row.remote_trailers),
        (EntCol::LockedFields, &row.locked_fields),
    ] {
        if let Some(array) = value.as_ref().filter(|v| v.is_array()) {
            update.value(column, array.clone());
        }
    }
    if let Some(tags) = row.image_tags.as_ref().filter(|v| v.is_object()) {
        update.value(EntCol::ImageTags, tags.clone());
    }
    if row.clear_production_year {
        update.value(EntCol::ProductionYear, None::<i32>);
    } else if let Some(year) = row.production_year {
        update.value(EntCol::ProductionYear, year);
    }
    if row.clear_community_rating {
        update.value(EntCol::CommunityRating, None::<f32>);
    } else if let Some(rating) = normalized_community_rating(row.community_rating) {
        update.value(EntCol::CommunityRating, rating);
    }
    if let Some(value) = row.premiere_date {
        update.value(EntCol::PremiereDate, value);
    }
    if let Some(value) = row.end_date {
        update.value(EntCol::EndDate, value);
    }
    if let Some(value) = row.index_number {
        update.value(EntCol::IndexNumber, value);
    }
    if let Some(value) = row.parent_index_number {
        update.value(EntCol::ParentIndexNumber, value);
    }
    if let Some(value) = is_locked {
        update.value(EntCol::IsLocked, value);
    }
    (update, cleaned_extra_data)
}

async fn write_entity_metadata(
    tx: &DatabaseTransaction,
    entity_id: i64,
    row: &MediaItemUpdate,
    provider_ids: Option<&JsonValue>,
    replace: bool,
) -> AppResult<()> {
    let current = MediaEntities::find_by_id(entity_id)
        .select_only()
        .columns([
            EntCol::Name,
            EntCol::OriginalTitle,
            EntCol::SortName,
            EntCol::ExtraData,
        ])
        .into_tuple::<(String, Option<String>, Option<String>, JsonValue)>()
        .one(tx)
        .await
        .map_err(orm_err)?;
    let Some((name, original_title, sort_name, extra_data)) = current else {
        return Ok(());
    };

    let (mut update, patch) = metadata_fields(row);
    let extra_data = if patch.is_some() || !extra_data.is_object() {
        merge_entity_extra_data(&extra_data, patch.as_ref(), &[])
    } else {
        extra_data
    };
    let (search_text, pinyin_sort_name) = entity_search_and_sort_keys(
        row.name.as_deref().unwrap_or(&name),
        row.original_title.as_deref().or(original_title.as_deref()),
        row.sort_name.as_deref().or(sort_name.as_deref()),
        &extra_data,
    );
    if let Some(ids) = provider_ids {
        update.value(EntCol::ProviderIds, provider_ids_value(ids, replace));
    }
    update
        .value(EntCol::ExtraData, extra_data)
        .value(EntCol::SearchText, search_text)
        .value(EntCol::PinyinSortName, pinyin_sort_name)
        .value(EntCol::DateModified, Expr::current_timestamp())
        .and_where(EntCol::Id.eq(entity_id));
    tx.execute(&update).await.map_err(orm_err)?;
    Ok(())
}

/// Atomically apply manual remote-search identification in ONE transaction:
/// verifies `is_locked = FALSE`, resets the source entity (+ unlocked Series
/// descendants & `remote_episode_catalog` when identifying a Series), binds or
/// redirects onto the newly chosen `provider_ids`, and synchronizes
/// `user_data_key` without leaking old source state.
///
/// Returns `Ok(None)` if the source entity is locked (no changes committed);
/// otherwise returns `Ok(Some((canonical_version_id, unlocked_descendant_ids)))`.
pub async fn apply_manual_identification(
    pool: &PgPool,
    id: i64,
    provider_ids: &JsonValue,
) -> AppResult<Option<(i64, Vec<i64>)>> {
    if !provider_ids.is_object() {
        return Err(AppError::ValidationError(
            "provider_ids must be a JSON object".into(),
        ));
    }

    let db = orm_db(pool);
    for _attempt in 0..4 {
        let transaction = db.begin().await.map_err(orm_err)?;
        let canonical = match canonical_entity_for_version_with_options(
            &transaction,
            id,
            Some(provider_ids),
            CanonicalResolveOptions {
                replace_provider_ids: true,
                write_provider_bindings: true,
                will_sync_key: true,
                expected_target: None,
                abort_if_source_locked: true,
                reset_before_identify: true,
            },
        )
        .await?
        {
            CanonicalResolution::Resolved(canonical) => canonical,
            CanonicalResolution::TargetChanged => {
                transaction.rollback().await.map_err(orm_err)?;
                continue;
            }
            CanonicalResolution::SourceLocked(_) => {
                transaction.rollback().await.map_err(orm_err)?;
                return Ok(None);
            }
        };

        let entity_id = canonical.entity_id;
        let canonical_provider_ids = canonical.provider_ids.as_ref().filter(|v| v.is_object());
        let effective_replace_provider_ids = !canonical.redirected_to_existing_entity;
        if !(canonical.redirected_to_existing_entity && canonical.target_is_locked)
            && let Some(pids) = canonical_provider_ids
        {
            let update = Query::update()
                .table(MediaEntities)
                .value(
                    EntCol::ProviderIds,
                    provider_ids_value(pids, effective_replace_provider_ids),
                )
                .value(EntCol::DateModified, Expr::current_timestamp())
                .and_where(EntCol::Id.eq(entity_id))
                .take();
            transaction.execute(&update).await.map_err(orm_err)?;
        }

        sync_canonical_keys_in_tx_orm(&transaction, &canonical, true).await?;

        transaction.commit().await.map_err(orm_err)?;
        return Ok(Some((
            canonical.version_id,
            canonical.unlocked_descendant_representative_ids,
        )));
    }

    Err(AppError::InternalError(
        "Canonical entity target changed repeatedly while applying manual identification".into(),
    ))
}

/// Clear a version presentation's scraped provider identity before an
/// intentional title-based re-identification.
///
/// Metadata entities may be shared by multiple physical presentations. In
/// that case detach only the current presentation first, so repairing one
/// scanner grouping cannot erase another directory's trusted identity.
pub async fn reset_provider_identity_for_version(pool: &PgPool, id: i64) -> AppResult<bool> {
    let LockedReset {
        transaction,
        presentation_id,
        mut entity_id,
        descendant_ids,
    } = lock_reset_source(pool, id).await?;
    let (extra_data, production_year, locked) = MediaEntities::find_by_id(entity_id)
        .select_only()
        .columns([EntCol::ExtraData, EntCol::ProductionYear, EntCol::IsLocked])
        .into_tuple::<(JsonValue, Option<i32>, bool)>()
        .one(&transaction)
        .await
        .map_err(orm_err)?
        .ok_or_else(|| orm_err(DbErr::RecordNotFound("reset source".into())))?;

    if locked {
        transaction.commit().await.map_err(orm_err)?;
        return Ok(false);
    }
    if entity_shared_elsewhere(&transaction, entity_id, presentation_id).await? {
        let provisional_entity_id = create_provisional_entity(&transaction, entity_id).await?;
        let update = Query::update()
            .table(MediaEntities)
            .value(EntCol::ExtraData, extra_data)
            .value(EntCol::ProductionYear, production_year)
            .value(EntCol::DateModified, Expr::current_timestamp())
            .and_where(EntCol::Id.eq(provisional_entity_id))
            .take();
        transaction.execute(&update).await.map_err(orm_err)?;
        let _ = move_presentation_to_entity(
            &transaction,
            presentation_id,
            entity_id,
            provisional_entity_id,
        )
        .await?;
        entity_id = provisional_entity_id;
    }

    clear_entity_provider_identity_tx(&transaction, entity_id).await?;
    let mut entities_to_sync = vec![entity_id];
    entities_to_sync.extend(descendant_ids);
    entities_to_sync.sort_unstable();
    entities_to_sync.dedup();
    sync_locked_entities_user_data_keys_orm(
        &transaction,
        &entities_to_sync,
        &KeySyncExtra::default(),
        KeySyncMode::Reidentify,
    )
    .await?;
    transaction.commit().await.map_err(orm_err)?;
    Ok(true)
}
