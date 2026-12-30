use sea_orm::{DatabaseConnection, DatabaseTransaction, sea_query::UpdateStatement};

use super::super::versions::{
    CanonicalResolution, CanonicalResolveOptions, CanonicalVersion, LockedReset,
    canonical_entity_for_version_with_options, entity_shared_elsewhere, lock_reset_source,
};
use super::*;
use crate::repo::items::version_locks::{
    clear_entity_provider_identity_tx, create_provisional_entity, move_presentation_to_entity,
};
use emby_core::media_info::ProbedMediaFields;

async fn sync_canonical_keys_in_tx_orm(
    tx: &DatabaseTransaction,
    canonical: &CanonicalVersion,
    replace_provider_ids: bool,
) -> DbResult<()> {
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

/// Persist metadata and return the version that remains addressable after
/// identity resolution. For normal files this is `id`; a duplicate synthetic
/// Series/Season is collapsed into the canonical hierarchy version.
pub async fn update_metadata(pool: &PgPool, id: i64, row: &MediaItemUpdate) -> DbResult<i64> {
    let write = update_metadata_with_status(&orm_db(pool), id, row, MetadataSource::Manual).await?;
    Ok(write.version_id)
}

impl MediaItemUpdate {
    /// Background writes must honor locks on both a direct target
    /// and a survivor selected under canonical provider locks.
    pub async fn apply_unlocked(&self, pool: &PgPool, id: i64) -> DbResult<MigrationWrite> {
        update_metadata_with_status(&orm_db(pool), id, self, MetadataSource::Background).await
    }

    /// Store the imported file facts with their metadata, after resolving
    /// ownership. Only physical versions can carry technical media fields.
    pub async fn apply_imported(
        &self,
        pool: &PgPool,
        id: i64,
        media: Option<&ProbedMediaFields>,
        chapters: Option<&JsonValue>,
        hierarchy: bool,
    ) -> DbResult<MigrationWrite> {
        update_metadata_with_status(
            &orm_db(pool),
            id,
            self,
            MetadataSource::Import {
                media,
                chapters,
                hierarchy,
            },
        )
        .await
    }

    /// The final scrape patch was computed from this entity's field locks.
    /// Discard it if a concurrent edit changed the entity or its lock set.
    pub async fn apply_scraped(
        &self,
        pool: &PgPool,
        observed: &crate::models::MediaItemRow,
    ) -> DbResult<MigrationWrite> {
        update_metadata_with_status(
            &orm_db(pool),
            observed.id,
            self,
            MetadataSource::Scrape(observed),
        )
        .await
    }
}

#[derive(Clone, Copy)]
enum MetadataSource<'a> {
    Manual,
    Background,
    Scrape(&'a crate::models::MediaItemRow),
    Import {
        media: Option<&'a ProbedMediaFields>,
        chapters: Option<&'a JsonValue>,
        hierarchy: bool,
    },
}

async fn write_version_fields(
    tx: &DatabaseTransaction,
    id: i64,
    runtime: Option<i64>,
    source: MetadataSource<'_>,
) -> DbResult<()> {
    let mut update = Query::update();
    update.table(MediaVersions).and_where(VerCol::Id.eq(id));
    if let MetadataSource::Import {
        media: Some(media), ..
    } = source
    {
        streams::set_media_info(tx, id, &mut update, media, None).await?;
    } else if let Some(ticks) = runtime {
        // Compare the effective value enforced by set_version_runtime. A
        // metadata hint must not touch the version when its source owns this field.
        update.value(
            VerCol::RunTimeTicks,
            Expr::cust_with_values(
                "COALESCE(linlang_extract_media_source_run_time_ticks(media_sources), $1::bigint)",
                [(ticks > 0).then_some(ticks)],
            ),
        );
    }
    if let MetadataSource::Import {
        chapters: Some(entries),
        ..
    } = source
    {
        chapters::set_chapters(
            &mut update,
            entries.clone(),
            extract_skip_marker_ticks(entries),
        );
    }
    if !update.get_values().is_empty() {
        require_changed_fields(&mut update);
        update.value(VerCol::DateModified, Expr::current_timestamp());
        tx.execute(&update).await.map_err(orm_err)?;
    }
    Ok(())
}

async fn update_metadata_with_status(
    db: &DatabaseConnection,
    id: i64,
    row: &MediaItemUpdate,
    source: MetadataSource<'_>,
) -> DbResult<MigrationWrite> {
    let abort_if_source_locked = !matches!(source, MetadataSource::Manual);
    let observed = match source {
        MetadataSource::Scrape(row) => Some(row),
        _ => None,
    };
    let provider_ids_obj = row.provider_ids.as_ref();
    let replace_provider_ids = row.replace_provider_ids && provider_ids_obj.is_some();
    let will_sync_key = provider_ids_obj.is_some()
        || row.index_number.is_some()
        || row.parent_index_number.is_some();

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
                // LockData protects shared metadata. A physical file may still
                // receive its own tracks and chapters, never those of a sibling.
                if matches!(
                    source,
                    MetadataSource::Import {
                        hierarchy: false,
                        ..
                    }
                ) {
                    write_version_fields(&transaction, id, None, source).await?;
                    transaction.commit().await.map_err(orm_err)?;
                } else {
                    transaction.rollback().await.map_err(orm_err)?;
                }
                return Ok(MigrationWrite::preserved(id, entity_id));
            }
        };
        let entity_id = canonical.entity_id;
        let preserved_locked_target =
            canonical.redirected_to_existing_entity && canonical.target_is_locked;
        if !preserved_locked_target
            && !write_current_metadata(
                &transaction,
                entity_id,
                row,
                observed,
                canonical.bindings_changed,
            )
            .await?
        {
            // Canonical resolution may have changed bindings in this transaction.
            transaction.rollback().await.map_err(orm_err)?;
            return Ok(MigrationWrite::preserved(id, entity_id));
        }

        if will_sync_key || canonical.key_sync_extra.has_pending_work() {
            sync_canonical_keys_in_tx_orm(&transaction, &canonical, replace_provider_ids).await?;
        }

        if !preserved_locked_target || canonical.version_id == id {
            write_version_fields(
                &transaction,
                canonical.version_id,
                row.run_time_ticks,
                source,
            )
            .await?;
        }
        transaction.commit().await.map_err(orm_err)?;
        return Ok(MigrationWrite {
            version_id: canonical.version_id,
            entity_id,
            created: false,
            preserved_locked_target,
        });
    }

    Err(DbError::InternalError(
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
        update.value(EntCol::ObservedSeasonNumber, value);
    }
    if let Some(value) = is_locked {
        update.value(EntCol::IsLocked, value);
    }
    (update, cleaned_extra_data)
}

pub(super) async fn write_current_metadata(
    tx: &DatabaseTransaction,
    entity_id: i64,
    row: &MediaItemUpdate,
    observed: Option<&crate::models::MediaItemRow>,
    bindings_changed: bool,
) -> DbResult<bool> {
    let (mut update, patch) = metadata_fields(row);
    // The first scrape step only resolves ownership. Do not recalculate
    // search keys or touch the entity timestamp on an identical binding.
    let needs_search = row.name.is_some()
        || row.sort_name.is_some()
        || row.original_title.is_some()
        || patch.is_some();
    if needs_search || observed.is_some() {
        let mut query = MediaEntities::find_by_id(entity_id);
        if let Some(snapshot) = observed {
            if snapshot.entity_id != entity_id {
                return Ok(false);
            }
            query = query.filter(EntCol::LockedFields.eq(snapshot.locked_fields.clone()));
            // The provider was bound before artwork I/O. A later manual
            // reidentification must never be overwritten by this old result.
            query = query.filter(crate::repo::items::provider_snapshot_matches(
                &snapshot.provider_ids,
            ));
        }
        let current = query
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
            return Ok(false);
        };

        if needs_search {
            let extra_data = if patch.is_some() {
                let merged = merge_entity_extra_data(&extra_data, patch.as_ref(), &[]);
                if merged != extra_data {
                    update.value(EntCol::ExtraData, merged.clone());
                }
                merged
            } else {
                extra_data
            };
            let (search_text, pinyin_sort_name) = entity_search_and_sort_keys(
                row.name.as_deref().unwrap_or(&name),
                row.original_title.as_deref().or(original_title.as_deref()),
                row.sort_name.as_deref().or(sort_name.as_deref()),
                &extra_data,
            );
            update
                .value(EntCol::SearchText, search_text)
                .value(EntCol::PinyinSortName, pinyin_sort_name);
        }
    }
    let credits_changed = match &row.people {
        Some(people) => crate::repo::people::replace_credits(tx, entity_id, people).await?,
        None => false,
    };
    if !bindings_changed && !credits_changed {
        if update.get_values().is_empty() {
            return Ok(true);
        }
        require_changed_fields(&mut update);
    }
    update
        .value(EntCol::DateModified, Expr::current_timestamp())
        .and_where(EntCol::Id.eq(entity_id));
    tx.execute(&update).await.map_err(orm_err)?;
    Ok(true)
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
) -> DbResult<Option<(i64, Vec<i64>)>> {
    if !provider_ids.is_object() {
        return Err(DbError::ValidationError(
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
        if !(canonical.redirected_to_existing_entity && canonical.target_is_locked) {
            let update = Query::update()
                .table(MediaEntities)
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

    Err(DbError::InternalError(
        "Canonical entity target changed repeatedly while applying manual identification".into(),
    ))
}

/// Clear a version presentation's scraped provider identity before an
/// intentional title-based re-identification.
///
/// Metadata entities may be shared by multiple physical presentations. In
/// that case detach only the current presentation first, so repairing one
/// scanner grouping cannot erase another directory's trusted identity.
pub async fn reset_provider_identity_for_version(pool: &PgPool, id: i64) -> DbResult<bool> {
    let LockedReset {
        transaction,
        presentation_id,
        mut entity_id,
        descendant_ids,
    } = lock_reset_source(&orm_db(pool), id).await?;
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
