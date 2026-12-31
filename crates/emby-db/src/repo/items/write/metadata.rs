use sea_orm::{
    DatabaseConnection, DatabaseTransaction,
    sea_query::{UpdateStatement, extension::postgres::PgExpr},
};

use super::super::versions::{
    CanonicalResolution, CanonicalResolveOptions, CanonicalVersion, IdentityReset, MetadataLocks,
    attach_version_to_existing_entity_checked, canonical_entity_for_version_with_options,
};
use super::*;
use crate::repo::scrape_tracking::{
    ObservedScrapeIdentity, ScrapeAttachOutcome, ScrapeBindOutcome, TransferredScrapeQueue,
    has_validated_trusted_provider_ids_for_type, load_observed_scrape_identity_tx,
    normalize_validated_trusted_provider_id_for_type,
};
use emby_core::media_info::ProbedMediaFields;
use emby_core::metadata_fields::{field_locked, merged_lock_fields};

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

fn validate_title_search_provider_ids(provider_ids: Option<&JsonValue>) -> DbResult<()> {
    if provider_ids
        .is_none_or(|ids| user_data_key::trusted_provider_pairs_from_json(ids).is_empty())
    {
        return Err(DbError::ValidationError(
            "A title match requires a trusted provider ID".into(),
        ));
    }
    Ok(())
}

impl MediaItemUpdate {
    fn affects_identity(&self) -> bool {
        self.provider_ids.is_some()
            || self.index_number.is_some()
            || self.index_number_end.is_some()
            || self.clear_index_number_end
            || self.parent_index_number.is_some()
    }

    /// Background writes must honor locks on both a direct target
    /// and a survivor selected under canonical provider locks.
    pub async fn apply_unlocked(&self, pool: &PgPool, id: i64) -> DbResult<MigrationWrite> {
        update_metadata_with_status(&orm_db(pool), id, self, MetadataSource::Background).await
    }

    /// A title lookup must supply a trusted replacement before we may reset
    /// the old presentation. Both changes commit together.
    pub async fn bind_scraped(
        &self,
        pool: &PgPool,
        id: i64,
        force_title_search: bool,
    ) -> DbResult<MigrationWrite> {
        if !force_title_search {
            return self.apply_unlocked(pool, id).await;
        }
        validate_title_search_provider_ids(self.provider_ids.as_ref())?;
        update_metadata_with_status(&orm_db(pool), id, self, MetadataSource::TitleSearch).await
    }

    /// Bind a scraped identity only while the version's entity ID, normalized
    /// provider IDs, hierarchy coordinates, parent bindings, and lock state
    /// still match `observed`. Returns `Ok(None)` without mutating anything on
    /// drift, or returns the authoritative post-binding snapshot captured
    /// inside the binding transaction before commit.
    pub async fn bind_scraped_if_unchanged(
        &self,
        pool: &PgPool,
        observed: &ObservedScrapeIdentity,
        force_title_search: bool,
    ) -> DbResult<Option<ScrapeBindOutcome>> {
        let source = if force_title_search {
            validate_title_search_provider_ids(self.provider_ids.as_ref())?;
            MetadataSource::TitleSearch
        } else {
            MetadataSource::Background
        };
        let Some((write, post_bind_snapshot, transferred_queue)) =
            update_metadata_with_status_checked(
                &orm_db(pool),
                observed.version_id,
                self,
                source,
                Some(observed),
            )
            .await?
        else {
            return Ok(None);
        };
        let post_bind_snapshot = post_bind_snapshot.ok_or_else(|| {
            DbError::InternalError("Missing post-binding scrape identity snapshot".into())
        })?;
        Ok(Some(ScrapeBindOutcome {
            write,
            post_bind_snapshot,
            transferred_queue,
        }))
    }

    /// Conditionally attach a version onto an existing canonical entity only
    /// while the version's pre-remote-I/O identity, hierarchy, and locks still
    /// match `observed`. Returns `Ok(None)` when `observed` changed concurrently.
    pub async fn attach_version_if_unchanged(
        pool: &PgPool,
        observed: &ObservedScrapeIdentity,
        expected_target_entity_id: i64,
        incoming_provider_ids: &JsonValue,
        expected_episode_coords: Option<emby_core::episode_range::EpisodeCoords>,
    ) -> DbResult<Option<ScrapeAttachOutcome>> {
        attach_version_to_existing_entity_checked(
            pool,
            observed.version_id,
            expected_target_entity_id,
            incoming_provider_ids,
            expected_episode_coords,
            Some(observed),
        )
        .await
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
        // Compatibility callers only supply a version. Capture its identity
        // now and use the same locked writer as the page-based importer.
        use super::super::{MediaItemFields, MigrationTargetRow, get_by_id_projected};
        let row = get_by_id_projected(
            pool,
            id,
            MediaItemFields {
                images: false,
                provider_ids: true,
                locked_fields: true,
                ..MediaItemFields::BASIC
            },
        )
        .await?
        .ok_or_else(|| DbError::Conflict("Import target disappeared".into()))?;
        let observed = ObservedScrapeIdentity::from_row(&row)?;
        let physical = if hierarchy {
            None
        } else {
            Some(MigrationTargetRow {
                id,
                entity_id: row.entity_id,
                library_id: row.library_id,
                path: row
                    .path
                    .ok_or_else(|| DbError::Conflict("Missing physical path".into()))?,
                physical: !row.is_folder,
                item_type: row.r#type,
                parent_id: row.parent_id,
                series_id: row.series_id,
                season_id: row.season_id,
            })
        };
        Ok(self
            .apply_imported_checked(
                pool,
                MigrationMetadata {
                    observed: &observed,
                    physical: physical.as_ref(),
                    media,
                    chapters,
                    number: None,
                    credits: &[],
                },
            )
            .await?
            .write)
    }

    pub async fn apply_imported_checked(
        &self,
        pool: &PgPool,
        input: MigrationMetadata<'_>,
    ) -> DbResult<MigrationOutcome> {
        self.apply_imported_with_strm(pool, input, None).await
    }

    pub async fn apply_imported_with_strm(
        &self,
        pool: &PgPool,
        input: MigrationMetadata<'_>,
        strm: Option<MigrationStrm<'_>>,
    ) -> DbResult<MigrationOutcome> {
        let id = input.observed.version_id;
        if let Some(request) = input.number
            && input.physical.is_none_or(|row| {
                row.item_type != "Episode"
                    || row.season_id != Some(request.season_id)
                    || row.series_id != Some(request.series_id)
                    || self.parent_index_number != Some(request.number)
            })
        {
            return Err(DbError::Conflict("Invalid episode numbering target".into()));
        }
        if input.physical.is_none()
            && (input.media.is_some() || input.chapters.is_some() || strm.is_some())
        {
            return Err(DbError::ValidationError(
                "File fields require a physical target".into(),
            ));
        }
        if strm.is_some_and(|change| change.target.trim().is_empty()) {
            return Err(DbError::ValidationError("Empty STRM target".into()));
        }
        let marker = self
            .extra_data
            .as_ref()
            .and_then(|extra| extra.get("LinlangEmbyImport"))
            .filter(|value| value.is_object());
        let source = MetadataSource::Import {
            input,
            marker,
            strm,
        };
        let Some((write, Some(post_bind_snapshot), _)) = update_metadata_with_status_checked(
            &orm_db(pool),
            id,
            self,
            source,
            Some(input.observed),
        )
        .await?
        else {
            return Err(DbError::Conflict(
                "Media identity changed during import".into(),
            ));
        };
        Ok(MigrationOutcome {
            write,
            post_bind_snapshot,
        })
    }

    /// Use the locks of the owner selected under the transaction's row locks.
    /// Incoming locks take effect after their values have been imported once.
    fn preserve_import_fields(&mut self, local: &[String], incoming: &[String]) {
        let locked = |name: &str| field_locked(local, name);
        for (name, field) in [
            ("Name", &mut self.name),
            ("Collection", &mut self.tmdb_collection_id),
            ("Collection", &mut self.tmdb_collection_name),
        ] {
            if locked(name) {
                *field = None;
            }
        }
        for (name, field, clear) in [
            (
                "OriginalTitle",
                &mut self.original_title,
                &mut self.clear_original_title,
            ),
            ("SortName", &mut self.sort_name, &mut self.clear_sort_name),
            ("Overview", &mut self.overview, &mut self.clear_overview),
            ("Tagline", &mut self.tagline, &mut self.clear_tagline),
            (
                "OfficialRating",
                &mut self.official_rating,
                &mut self.clear_official_rating,
            ),
        ] {
            if locked(name) {
                *field = None;
                *clear = false;
            }
        }
        for (name, field) in [
            ("Cast", &mut self.people),
            ("Genres", &mut self.genres),
            ("Studios", &mut self.studios),
            ("Tags", &mut self.tags),
            ("ExternalUrls", &mut self.external_urls),
            ("RemoteTrailers", &mut self.remote_trailers),
            ("ProviderIds", &mut self.provider_ids),
        ] {
            if locked(name) {
                *field = None;
            }
        }
        if locked("ProductionYear") {
            self.production_year = None;
            self.clear_production_year = false;
        }
        if locked("CommunityRating") {
            self.community_rating = None;
            self.clear_community_rating = false;
        }
        if locked("PremiereDate") {
            self.premiere_date = None;
            self.clear_premiere_date = false;
        }
        if locked("EndDate") {
            self.end_date = None;
            self.clear_end_date = false;
        }
        self.index_number = self.index_number.filter(|_| !locked("IndexNumber"));
        if locked("IndexNumber") {
            self.index_number_end = None;
            self.clear_index_number_end = false;
        }
        self.parent_index_number = self
            .parent_index_number
            .filter(|_| !locked("ParentIndexNumber"));
        if let Some(JsonValue::Object(extra)) = &mut self.extra_data {
            extra.retain(|key, _| key == "LinlangEmbyImport" || !locked(key));
        }
        self.locked_fields = merged_lock_fields(local, incoming);
    }

    /// The final scrape patch was computed from this entity's field locks.
    /// Discard it if a concurrent edit changed the entity or its lock set.
    pub async fn apply_scraped(
        &self,
        pool: &PgPool,
        observed: &crate::models::MediaItemRow,
    ) -> DbResult<MigrationWrite> {
        let entity_id = observed.entity_id;
        let version_id = observed.id;
        let snapshot = ObservedScrapeIdentity::from_row(observed)?;
        Ok(self
            .apply_scraped_if_unchanged(pool, &snapshot)
            .await?
            .map(|outcome| outcome.write)
            .unwrap_or_else(|| MigrationWrite::preserved(version_id, entity_id)))
    }

    /// Apply the final scrape patch only while the version's entity,
    /// provider bindings, hierarchy coordinates, parent bindings, and locks
    /// still match `observed`. Returns `Ok(None)` without mutating anything on
    /// drift, or returns the authoritative post-apply snapshot captured inside
    /// the transaction before commit.
    pub async fn apply_scraped_if_unchanged(
        &self,
        pool: &PgPool,
        observed: &ObservedScrapeIdentity,
    ) -> DbResult<Option<ScrapeBindOutcome>> {
        let Some((write, post_bind_snapshot, transferred_queue)) =
            update_metadata_with_status_checked(
                &orm_db(pool),
                observed.version_id,
                self,
                MetadataSource::Background,
                Some(observed),
            )
            .await?
        else {
            return Ok(None);
        };
        let post_bind_snapshot = post_bind_snapshot.ok_or_else(|| {
            DbError::InternalError("Missing post-apply scrape identity snapshot".into())
        })?;
        Ok(Some(ScrapeBindOutcome {
            write,
            post_bind_snapshot,
            transferred_queue,
        }))
    }
}

#[derive(Clone, Copy)]
pub struct MigrationMetadata<'a> {
    pub observed: &'a ObservedScrapeIdentity,
    pub physical: Option<&'a super::super::MigrationTargetRow>,
    pub number: Option<SeasonNumber>,
    pub credits: &'a [crate::repo::people::ResolvedCredit],
    pub media: Option<&'a ProbedMediaFields>,
    pub chapters: Option<&'a JsonValue>,
}

/// The caller supplies pure source classification. The database reads the
/// inputs only after the checked writer has locked the physical version.
#[derive(Clone, Copy)]
pub struct MigrationStrm<'a> {
    pub target: &'a str,
    pub replace_content: fn(Option<&str>, &str, Option<i64>, &JsonValue, &JsonValue) -> bool,
}

#[derive(Clone, Copy)]
enum MetadataSource<'a> {
    Manual,
    Background,
    TitleSearch,
    Import {
        input: MigrationMetadata<'a>,
        marker: Option<&'a JsonValue>,
        strm: Option<MigrationStrm<'a>>,
    },
}

impl MigrationStrm<'_> {
    async fn apply_locked(
        self,
        tx: &DatabaseTransaction,
        id: i64,
        update: &mut UpdateStatement,
        local: &[String],
    ) -> DbResult<()> {
        let (old, size, streams, extra) = MediaVersions::find_by_id(id)
            .select_only()
            .columns([
                VerCol::StrmTarget,
                VerCol::Size,
                VerCol::MediaStreams,
                VerCol::ExtraData,
            ])
            .into_tuple::<(Option<String>, Option<i64>, JsonValue, JsonValue)>()
            .one(tx)
            .await
            .map_err(orm_err)?
            .ok_or_else(|| DbError::Conflict("STRM version disappeared".into()))?;
        if !extra.is_object()
            || extra
                .get("SourceTypeSwitched")
                .is_some_and(|flag| !flag.is_boolean())
        {
            return Err(DbError::ValidationError("Invalid STRM source state".into()));
        }
        if (self.replace_content)(old.as_deref(), self.target, size, &streams, &extra) {
            if field_locked(local, "Chapters") {
                return Err(DbError::Conflict(
                    "STRM replacement would clear locked chapters".into(),
                ));
            }
            streams::replace_media_content_tx(tx, id, Some(self.target), None).await?;
        } else if old.as_deref() != Some(self.target) {
            update.value(VerCol::StrmTarget, self.target);
        }
        Ok(())
    }
}

async fn write_version_fields(
    tx: &DatabaseTransaction,
    id: i64,
    runtime: Option<i64>,
    source: MetadataSource<'_>,
    local: &[String],
) -> DbResult<()> {
    let mut update = Query::update();
    update.table(MediaVersions).and_where(VerCol::Id.eq(id));
    // Duration, streams and the embedded playback source describe the same
    // file. Keep them consistent even when the shared metadata is locked.
    let protect_media = ["Runtime", "MediaSources", "MediaStreams"]
        .iter()
        .any(|field| field_locked(local, field));
    let imported = match source {
        MetadataSource::Import {
            input,
            marker,
            strm,
        } => {
            if let Some(physical) = input.physical {
                if physical.id != id {
                    return Err(DbError::Conflict("Physical import version changed".into()));
                }
                if let Some(marker) = marker {
                    update.value(
                        VerCol::ExtraData,
                        Expr::col(VerCol::ExtraData)
                            .concatenate(serde_json::json!({"LinlangEmbyImport": marker})),
                    );
                }
                if let Some(strm) = strm
                    && !protect_media
                {
                    strm.apply_locked(tx, id, &mut update, local).await?;
                }
            }
            Some(input)
        }
        _ => None,
    };
    if let Some(media) = imported.and_then(|input| input.media)
        && !protect_media
    {
        streams::set_media_info(tx, id, &mut update, media, None).await?;
    } else if let Some(ticks) = runtime
        && !protect_media
    {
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
    if let Some(entries) = imported.and_then(|input| input.chapters)
        && !field_locked(local, "Chapters")
    {
        chapters::set_chapters(
            &mut update,
            entries.clone(),
            extract_skip_marker_ticks(entries),
        );
    }
    if !update.get_values().is_empty() {
        require_changed_fields(&mut update);
        update.value(VerCol::DateModified, Expr::cust(NEXT_MODIFIED));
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
    update_metadata_with_status_checked(db, id, row, source, None)
        .await?
        .map(|(write, _, _)| write)
        .ok_or_else(|| DbError::Conflict("Observed entity snapshot changed unexpectedly".into()))
}

async fn load_trusted_bindings_for_entity_raw(
    tx: &DatabaseTransaction,
    entity_id: i64,
) -> DbResult<Vec<(String, String)>> {
    media_entity_provider_ids::Entity::find()
        .select_only()
        .columns([
            media_entity_provider_ids::Column::Provider,
            media_entity_provider_ids::Column::ExternalId,
        ])
        .filter(media_entity_provider_ids::Column::EntityId.eq(entity_id))
        .filter(media_entity_provider_ids::Column::Provider.is_in(user_data_key::TRUSTED_PROVIDERS))
        .order_by_asc(media_entity_provider_ids::Column::Provider)
        .into_tuple::<(String, String)>()
        .all(tx)
        .await
        .map_err(orm_err)
}

async fn maybe_clear_needs_confirmation_on_manual_provider_change(
    tx: &DatabaseTransaction,
    entity_id: i64,
    item_type: &str,
    before_trusted: &[(String, String)],
    bindings_changed: bool,
    redirected_to_existing_entity: bool,
) -> DbResult<()> {
    if !bindings_changed && !redirected_to_existing_entity {
        return Ok(());
    }
    let post_rows = load_trusted_bindings_for_entity_raw(tx, entity_id).await?;
    if post_rows.is_empty() {
        return Ok(());
    }
    let mut post_trusted = Vec::with_capacity(post_rows.len());
    for (provider, id) in post_rows {
        let Some(normalized) =
            normalize_validated_trusted_provider_id_for_type(item_type, &provider, &id)
        else {
            return Ok(());
        };
        post_trusted.push((provider, normalized));
    }
    post_trusted.sort();
    let mut before_normalized: Vec<(String, String)> = before_trusted
        .iter()
        .map(|(provider, id)| {
            let normalized =
                normalize_validated_trusted_provider_id_for_type(item_type, provider, id)
                    .unwrap_or_else(|| id.trim().to_ascii_lowercase());
            (provider.clone(), normalized)
        })
        .collect();
    before_normalized.sort();
    if !redirected_to_existing_entity && before_normalized == post_trusted {
        return Ok(());
    }
    MediaEntities::update_many()
        .col_expr(EntCol::ScrapeStatus, Expr::val(Option::<String>::None))
        .col_expr(EntCol::ScrapeError, Expr::val(Option::<String>::None))
        .col_expr(
            EntCol::ScrapeAttemptedAt,
            Expr::val(Option::<chrono::DateTime<chrono::Utc>>::None),
        )
        .col_expr(
            EntCol::ScrapeNextRetryAt,
            Expr::val(Option::<chrono::DateTime<chrono::Utc>>::None),
        )
        .filter(EntCol::Id.eq(entity_id))
        .filter(EntCol::ScrapeStatus.eq("needs_confirmation"))
        .exec(tx)
        .await
        .map_err(orm_err)?;
    Ok(())
}

type CheckedMetadataWrite = (
    MigrationWrite,
    Option<ObservedScrapeIdentity>,
    TransferredScrapeQueue,
);

async fn load_post_scrape_snapshot_tx(
    tx: &DatabaseTransaction,
    observed_bind: Option<&ObservedScrapeIdentity>,
    version_id: i64,
    entity_id: i64,
    fallback: bool,
) -> DbResult<Option<ObservedScrapeIdentity>> {
    let Some(observed) = observed_bind else {
        return Ok(None);
    };
    match load_observed_scrape_identity_tx(tx, version_id, entity_id).await? {
        Some(snapshot) => Ok(Some(snapshot)),
        None if fallback => Ok(Some(observed.clone())),
        None => Err(DbError::InternalError(
            "Locked canonical entity vanished before scrape commit".into(),
        )),
    }
}

async fn update_metadata_with_status_checked(
    db: &DatabaseConnection,
    id: i64,
    row: &MediaItemUpdate,
    source: MetadataSource<'_>,
    observed_bind: Option<&ObservedScrapeIdentity>,
) -> DbResult<Option<CheckedMetadataWrite>> {
    let locks = match source {
        MetadataSource::Manual => MetadataLocks::ManualEdit,
        MetadataSource::Import { .. } => MetadataLocks::Import,
        _ => MetadataLocks::RespectItem,
    };
    let checked = match source {
        MetadataSource::Import { input, .. } => Some(input),
        _ => None,
    };
    let number = checked.and_then(|input| input.number);
    let physical = checked.and_then(|input| input.physical);
    let incoming = match (locks, &row.locked_fields) {
        (MetadataLocks::Import | MetadataLocks::RespectItem, Some(fields)) => {
            decode_locked_fields(fields)?
        }
        _ => Vec::new(),
    };
    let provider_ids_obj = row.provider_ids.as_ref();
    let title_search = matches!(source, MetadataSource::TitleSearch);
    let replace_provider_ids =
        (row.replace_provider_ids || title_search) && provider_ids_obj.is_some();
    let will_sync_key = row.affects_identity() || number.is_some();

    let track_manual_provider_confirmation = matches!(source, MetadataSource::Manual)
        && row.clear_needs_confirmation_on_provider_change
        && provider_ids_obj.is_some();

    for _attempt in 0..4 {
        let transaction = db.begin().await.map_err(orm_err)?;
        let season = SeasonPlan::prepare(&transaction, number).await?;
        let canonical = match canonical_entity_for_version_with_options(
            &transaction,
            id,
            provider_ids_obj,
            CanonicalResolveOptions {
                replace_provider_ids,
                write_provider_bindings: true,
                will_sync_key,
                locks,
                reset: if title_search {
                    IdentityReset::TitleSearch
                } else {
                    IdentityReset::None
                },
                expected_target: None,
                episode_index_update: (
                    row.index_number,
                    row.index_number_end,
                    row.clear_index_number_end,
                ),
                observed_source: observed_bind,
                physical,
                season_versions: &season.ids,
            },
        )
        .await?
        {
            CanonicalResolution::Resolved(canonical) => *canonical,
            CanonicalResolution::TargetChanged => {
                transaction.rollback().await.map_err(orm_err)?;
                continue;
            }
            CanonicalResolution::StaleSnapshot => {
                transaction.rollback().await.map_err(orm_err)?;
                return Ok(None);
            }
            CanonicalResolution::SourceLocked(entity_id, local) => {
                let numbered_season = season.reconcile(&transaction, number, None).await?;
                let post_snapshot = load_post_scrape_snapshot_tx(
                    &transaction,
                    observed_bind,
                    id,
                    entity_id,
                    checked.is_none(),
                )
                .await?;
                // LockData protects shared metadata. A physical file may still
                // receive its own tracks and chapters, never those of a sibling.
                if physical.is_some() {
                    write_version_fields(&transaction, id, None, source, &local).await?;
                    transaction.commit().await.map_err(orm_err)?;
                } else {
                    transaction.rollback().await.map_err(orm_err)?;
                }
                return Ok(Some((
                    MigrationWrite {
                        numbered_season,
                        ..MigrationWrite::preserved(id, entity_id)
                    },
                    post_snapshot,
                    TransferredScrapeQueue::None,
                )));
            }
        };
        let entity_id = canonical.entity_id;
        if checked.is_some()
            && physical.is_none()
            && !matches!(canonical.item_type.as_str(), "Series" | "Season")
        {
            return Err(DbError::Conflict(
                "Expected an import hierarchy target".into(),
            ));
        }
        if let Some(expected) = physical
            && entity_id != expected.entity_id
        {
            let mut survivor = expected.clone();
            survivor.entity_id = entity_id;
            survivor
                .verify_locked(&transaction, canonical.version_id)
                .await?;
        }
        let numbered_season = season
            .reconcile(&transaction, number, Some(entity_id))
            .await?;
        let preserved_locked_target =
            canonical.redirected_to_existing_entity && canonical.target_is_locked;
        let local = &canonical.import_locks;
        let mut filtered;
        let row = if local.is_empty() {
            row
        } else {
            filtered = row.clone();
            filtered.preserve_import_fields(local, &incoming);
            &filtered
        };
        if !preserved_locked_target
            && !write_current_metadata(
                &transaction,
                entity_id,
                row,
                local,
                canonical.bindings_changed,
                checked.map_or(&[], |input| input.credits),
            )
            .await?
        {
            transaction.rollback().await.map_err(orm_err)?;
            return Ok(None);
        }

        // Resolve with the full candidate scope, then sync only identities
        // that survived the owner's field locks.
        if row.affects_identity()
            || canonical.redirected_to_existing_entity
            || canonical.key_sync_extra.has_pending_work()
        {
            sync_canonical_keys_in_tx_orm(&transaction, &canonical, replace_provider_ids).await?;
        }

        if !preserved_locked_target || canonical.version_id == id {
            write_version_fields(
                &transaction,
                canonical.version_id,
                row.run_time_ticks,
                source,
                local,
            )
            .await?;
        }
        // Canonical resolution already validated the incoming bindings under
        // lock. An empty or custom-only edit cannot confirm an identity.
        if track_manual_provider_confirmation
            && !preserved_locked_target
            && provider_ids_obj.is_some_and(|ids| {
                has_validated_trusted_provider_ids_for_type(&canonical.item_type, ids)
            })
        {
            maybe_clear_needs_confirmation_on_manual_provider_change(
                &transaction,
                entity_id,
                &canonical.item_type,
                &canonical.source_trusted_bindings,
                canonical.bindings_changed,
                canonical.redirected_to_existing_entity,
            )
            .await?;
        }
        let post_snapshot = load_post_scrape_snapshot_tx(
            &transaction,
            observed_bind,
            canonical.version_id,
            entity_id,
            false,
        )
        .await?;
        transaction.commit().await.map_err(orm_err)?;
        return Ok(Some((
            MigrationWrite {
                version_id: canonical.version_id,
                entity_id,
                created: false,
                numbered_season,
                attachment: canonical.redirected_to_existing_entity && physical.is_some(),
                preserved_locked_target,
                artwork: if preserved_locked_target || field_locked(local, "Images") {
                    MigrationArtwork::Preserve
                } else {
                    MigrationArtwork::Import
                },
            },
            post_snapshot,
            canonical.transferred_queue,
        )));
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
        (EntCol::TmdbCollectionId, &tmdb_collection_id),
        (EntCol::TmdbCollectionName, &tmdb_collection_name),
    ] {
        if let Some(value) = value {
            update.value(column, value.clone());
        }
    }
    for (column, value, clear) in [
        (
            EntCol::OriginalTitle,
            &row.original_title,
            row.clear_original_title,
        ),
        (EntCol::SortName, &row.sort_name, row.clear_sort_name),
        (EntCol::Overview, &row.overview, row.clear_overview),
        (EntCol::Tagline, &row.tagline, row.clear_tagline),
    ] {
        if clear {
            update.value(column, None::<String>);
        } else if let Some(value) = value {
            update.value(column, value.clone());
        }
    }
    if row.clear_official_rating {
        update.value(EntCol::OfficialRating, None::<String>);
    } else if let Some(rating) = row.official_rating.as_deref() {
        update.value(EntCol::OfficialRating, non_empty_trimmed(Some(rating)));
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
    if row.clear_premiere_date {
        update.value(EntCol::PremiereDate, None::<chrono::DateTime<chrono::Utc>>);
    } else if let Some(value) = row.premiere_date {
        update.value(EntCol::PremiereDate, value);
    }
    if row.clear_end_date {
        update.value(EntCol::EndDate, None::<chrono::DateTime<chrono::Utc>>);
    } else if let Some(value) = row.end_date {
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

async fn apply_episode_index_update(
    tx: &DatabaseTransaction,
    entity_id: i64,
    item_type: &str,
    (current_index, current_index_end): (Option<i32>, Option<i32>),
    local: &[String],
    row: &MediaItemUpdate,
    update: &mut UpdateStatement,
) -> DbResult<bool> {
    let effective_start = row.index_number.or(current_index);
    let effective_end = if row.clear_index_number_end {
        None
    } else {
        row.index_number_end.or(current_index_end)
    };
    emby_core::episode_range::EpisodeSpan::validate_edit(item_type, effective_start, effective_end)
        .map_err(|msg| DbError::ValidationError(msg.into()))?;
    if row.clear_index_number_end {
        update.value(EntCol::IndexNumberEnd, None::<i32>);
    } else if let Some(value) = row.index_number_end {
        update.value(EntCol::IndexNumberEnd, value);
    }
    if item_type == "Episode" && effective_end.is_some() {
        if field_locked(local, "ProviderIds") {
            let binding = media_entity_provider_ids::Entity::find()
                .filter(media_entity_provider_ids::Column::EntityId.eq(entity_id))
                .one(tx)
                .await
                .map_err(orm_err)?;
            if binding.is_some() {
                return Err(DbError::Conflict(
                    "Episode range would remove protected provider IDs".into(),
                ));
            }
            return Ok(false);
        }
        let deleted = media_entity_provider_ids::Entity::delete_many()
            .filter(media_entity_provider_ids::Column::EntityId.eq(entity_id))
            .exec(tx)
            .await
            .map_err(orm_err)?
            .rows_affected;
        return Ok(deleted > 0);
    }
    Ok(false)
}

pub(super) async fn write_current_metadata(
    tx: &DatabaseTransaction,
    entity_id: i64,
    row: &MediaItemUpdate,
    local: &[String],
    bindings_changed: bool,
    credits: &[crate::repo::people::ResolvedCredit],
) -> DbResult<bool> {
    let (mut update, patch) = metadata_fields(row);
    // The first scrape step only resolves ownership. Do not recalculate
    // search keys or touch the entity timestamp on an identical binding.
    let needs_search = row.name.is_some()
        || row.sort_name.is_some()
        || row.clear_sort_name
        || row.original_title.is_some()
        || row.clear_original_title
        || patch.is_some();
    let index_changed =
        row.index_number.is_some() || row.index_number_end.is_some() || row.clear_index_number_end;
    let mut cleared_multi_episode_bindings = false;
    if needs_search || index_changed {
        let current = MediaEntities::find_by_id(entity_id)
            .select_only()
            .columns([
                EntCol::Type,
                EntCol::Name,
                EntCol::OriginalTitle,
                EntCol::SortName,
                EntCol::ExtraData,
                EntCol::IndexNumber,
                EntCol::IndexNumberEnd,
            ])
            .into_tuple::<(
                String,
                String,
                Option<String>,
                Option<String>,
                JsonValue,
                Option<i32>,
                Option<i32>,
            )>()
            .one(tx)
            .await
            .map_err(orm_err)?;
        let Some((
            item_type,
            name,
            original_title,
            sort_name,
            extra_data,
            current_index,
            current_index_end,
        )) = current
        else {
            return Ok(false);
        };

        if index_changed {
            cleared_multi_episode_bindings = apply_episode_index_update(
                tx,
                entity_id,
                &item_type,
                (current_index, current_index_end),
                local,
                row,
                &mut update,
            )
            .await?;
        }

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
            let effective_original_title = if row.clear_original_title {
                None
            } else {
                row.original_title.as_deref().or(original_title.as_deref())
            };
            let effective_sort_name = if row.clear_sort_name {
                None
            } else {
                row.sort_name.as_deref().or(sort_name.as_deref())
            };
            let (search_text, pinyin_sort_name) = entity_search_and_sort_keys(
                row.name.as_deref().unwrap_or(&name),
                effective_original_title,
                effective_sort_name,
                &extra_data,
            );
            update
                .value(EntCol::SearchText, search_text)
                .value(EntCol::PinyinSortName, pinyin_sort_name);
        }
    }
    let credits_changed = match &row.people {
        Some(people) => {
            crate::repo::people::replace_credits(tx, entity_id, people, credits).await?
        }
        None => false,
    };
    if !bindings_changed && !cleared_multi_episode_bindings && !credits_changed {
        if update.get_values().is_empty() {
            return Ok(true);
        }
        require_changed_fields(&mut update);
    }
    update
        .value(EntCol::DateModified, Expr::cust(NEXT_MODIFIED))
        .and_where(EntCol::Id.eq(entity_id));
    tx.execute(&update).await.map_err(orm_err)?;
    Ok(true)
}

#[derive(Debug)]
pub struct ManualIdentificationOutcome {
    pub version_id: i64,
    pub unlocked_descendant_ids: Vec<i64>,
    pub transferred_queue: TransferredScrapeQueue,
}

/// Atomically apply manual remote-search identification in ONE transaction:
/// verifies the source has neither item nor field locks, resets it (+ unlocked Series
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
    Ok(
        apply_manual_identification_with_transfer(pool, id, provider_ids)
            .await?
            .map(|outcome| (outcome.version_id, outcome.unlocked_descendant_ids)),
    )
}

/// Return the queue movement committed in the same transaction as the redirect.
pub async fn apply_manual_identification_with_transfer(
    pool: &PgPool,
    id: i64,
    provider_ids: &JsonValue,
) -> DbResult<Option<ManualIdentificationOutcome>> {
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
                locks: MetadataLocks::RespectItem,
                reset: IdentityReset::Manual,
                episode_index_update: (None, None, false),
                observed_source: None,
                physical: None,
                season_versions: &[],
            },
        )
        .await?
        {
            CanonicalResolution::Resolved(canonical) => *canonical,
            CanonicalResolution::TargetChanged => {
                transaction.rollback().await.map_err(orm_err)?;
                continue;
            }
            CanonicalResolution::SourceLocked(..) | CanonicalResolution::StaleSnapshot => {
                transaction.rollback().await.map_err(orm_err)?;
                return Ok(None);
            }
        };

        let entity_id = canonical.entity_id;
        if !(canonical.redirected_to_existing_entity && canonical.target_is_locked) {
            // The selection ends the previous identity's scrape history, even
            // if the process exits before the background refresh starts.
            let update = Query::update()
                .table(MediaEntities)
                .value(EntCol::ScrapeStatus, None::<String>)
                .value(EntCol::ScrapeError, None::<String>)
                .value(
                    EntCol::ScrapeAttemptedAt,
                    None::<chrono::DateTime<chrono::Utc>>,
                )
                .value(
                    EntCol::ScrapeNextRetryAt,
                    None::<chrono::DateTime<chrono::Utc>>,
                )
                .value(EntCol::DateModified, Expr::cust(NEXT_MODIFIED))
                .and_where(EntCol::Id.eq(entity_id))
                .take();
            transaction.execute(&update).await.map_err(orm_err)?;
        }

        sync_canonical_keys_in_tx_orm(&transaction, &canonical, true).await?;

        transaction.commit().await.map_err(orm_err)?;
        return Ok(Some(ManualIdentificationOutcome {
            version_id: canonical.version_id,
            unlocked_descendant_ids: canonical.unlocked_descendant_representative_ids,
            transferred_queue: canonical.transferred_queue,
        }));
    }

    Err(DbError::InternalError(
        "Canonical entity target changed repeatedly while applying manual identification".into(),
    ))
}

/// Explicitly forget the presentation's identity. A title lookup uses
/// `bind_scraped` instead so its reset and binding commit together.
pub async fn reset_provider_identity_for_version(pool: &PgPool, id: i64) -> DbResult<bool> {
    let reset = MediaItemUpdate {
        provider_ids: Some(serde_json::json!({})),
        ..Default::default()
    };
    let result =
        update_metadata_with_status(&orm_db(pool), id, &reset, MetadataSource::TitleSearch).await?;
    Ok(!result.preserved_locked_target)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn import_keeps_locked_sort_and_extra_fields_in_sync() {
        let mut update = MediaItemUpdate {
            sort_name: Some("New sort".into()),
            genres: Some(json!([])),
            overview: Some("New overview".into()),
            production_year: Some(2026),
            clear_production_year: true,
            extra_data: Some(json!({
                "ForcedSortName":"New sort", "ProductionLocations":["New location"],
                "Status":"Returning", "LinlangEmbyImport":{"ItemId":"source"}
            })),
            ..Default::default()
        };
        let fields = ["SortTitle", "Country", "Genre", "Year", "Unrecognized"].map(String::from);
        update.preserve_import_fields(&fields, &["Genres".into(), "Overview".into()]);
        assert_eq!(update.sort_name, None);
        assert_eq!(update.genres, None);
        assert_eq!(update.production_year, None);
        assert!(!update.clear_production_year);
        assert_eq!(update.overview.as_deref(), Some("New overview"));
        assert_eq!(
            update.extra_data,
            Some(json!({"Status":"Returning", "LinlangEmbyImport":{"ItemId":"source"}}))
        );
        assert_eq!(
            update.locked_fields,
            Some(json!([
                "SortTitle",
                "Country",
                "Genre",
                "Year",
                "Unrecognized",
                "Overview"
            ]))
        );
    }

    #[test]
    fn preserve_import_fields_honors_provider_ids_and_external_urls_while_merging_nfo_locks() {
        let mut update = MediaItemUpdate {
            name: Some("Local NFO Title".into()),
            overview: Some("Rejected Overview".into()),
            provider_ids: Some(json!({"Tmdb": "222"})),
            external_urls: Some(json!([{"Name": "TheMovieDb", "Url": "https://example.com"}])),
            locked_fields: Some(json!([
                "Overview",
                "ProviderIds",
                "ExternalUrls",
                "Name",
                "Cast"
            ])),
            ..Default::default()
        };
        let db_locks = [
            "Overview".to_string(),
            "ProviderIds".to_string(),
            "ExternalUrls".to_string(),
        ];
        let incoming = [
            "Overview".to_string(),
            "ProviderIds".to_string(),
            "ExternalUrls".to_string(),
            "Name".to_string(),
            "Cast".to_string(),
        ];
        update.preserve_import_fields(&db_locks, &incoming);
        assert_eq!(update.name.as_deref(), Some("Local NFO Title"));
        assert_eq!(update.overview, None);
        assert_eq!(update.provider_ids, None);
        assert_eq!(update.external_urls, None);
        assert_eq!(
            update.locked_fields,
            Some(json!([
                "Overview",
                "ProviderIds",
                "ExternalUrls",
                "Name",
                "Cast"
            ]))
        );
    }

    #[test]
    fn normalize_validated_trusted_id_canonicalizes_and_rejects_invalid_entries() {
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Movie", "tmdb", " 00550 "),
            Some("550".into())
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Movie", "tmdb", "1396:00:01"),
            None
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Series", "tmdb", "1396:00"),
            None
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Season", "tmdb", "1396:00"),
            Some("1396:0".into())
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Season", "bangumi", "400602"),
            None
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Season", "bangumi", "400602:0"),
            Some("400602:0".into())
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Episode", "tmdb", "1396:00:01"),
            Some("1396:0:1".into())
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Movie", "imdb", " TT0137523 "),
            Some("tt0137523".into())
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Series", "tvdb", "81189"),
            Some("81189".into())
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Series", "bangumi", "400602"),
            Some("400602".into())
        );

        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Movie", "tmdb", "0"),
            None
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Movie", "tmdb", "abc"),
            None
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Episode", "tmdb", "1396:1:0"),
            None
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Movie", "imdb", "tt"),
            None
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Movie", "imdb", "12345"),
            None
        );
        assert_eq!(
            normalize_validated_trusted_provider_id_for_type("Movie", "douban", "12345"),
            None
        );
    }

    #[test]
    fn nullable_scalar_clears_emit_sql_null_and_honor_import_locks() {
        use sea_orm::sea_query::PostgresQueryBuilder;

        let update = MediaItemUpdate {
            original_title: Some("ignored".into()),
            clear_original_title: true,
            sort_name: Some("ignored".into()),
            clear_sort_name: true,
            overview: Some("ignored".into()),
            clear_overview: true,
            tagline: Some("ignored".into()),
            clear_tagline: true,
            premiere_date: Some(chrono::Utc::now()),
            clear_premiere_date: true,
            end_date: Some(chrono::Utc::now()),
            clear_end_date: true,
            ..Default::default()
        };
        let (stmt, _) = metadata_fields(&update);
        let (sql, _) = stmt.build(PostgresQueryBuilder);
        for col in [
            "\"original_title\" = $",
            "\"sort_name\" = $",
            "\"overview\" = $",
            "\"tagline\" = $",
            "\"premiere_date\" = $",
            "\"end_date\" = $",
        ] {
            assert!(str::contains(&sql, col), "missing {col} in {sql}");
        }
        let values = stmt.get_values();
        assert_eq!(values.len(), 6, "{sql}");

        let mut locked = update;
        let db_locks = [
            "OriginalTitle",
            "SortName",
            "Overview",
            "Tagline",
            "PremiereDate",
            "EndDate",
        ]
        .map(String::from);
        locked.preserve_import_fields(&db_locks, &[]);
        assert!(!locked.clear_original_title && locked.original_title.is_none());
        assert!(!locked.clear_sort_name && locked.sort_name.is_none());
        assert!(!locked.clear_overview && locked.overview.is_none());
        assert!(!locked.clear_tagline && locked.tagline.is_none());
        assert!(!locked.clear_premiere_date && locked.premiere_date.is_none());
        assert!(!locked.clear_end_date && locked.end_date.is_none());
    }
}
