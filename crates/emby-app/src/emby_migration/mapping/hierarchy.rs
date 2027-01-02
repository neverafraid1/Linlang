use super::*;

fn is_season_folder_name(name: &str) -> bool {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    if matches!(lower.as_str(), "specials" | "season" | "season unknown") {
        return true;
    }
    if let Some(rest) = lower.strip_prefix("season") {
        let digits = rest.trim_start_matches([' ', '.', '_', '-']);
        if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
            return true;
        }
    }
    if let Some(rest) = lower.strip_prefix('s')
        && !rest.is_empty()
        && rest.bytes().all(|b| b.is_ascii_digit())
    {
        return true;
    }
    trimmed.starts_with('第') && trimmed.ends_with('季')
}

/// Derives `(series_folder_path, season_folder_path)` from a remapped episode
/// file path while guaranteeing returned paths stay strictly below one of the
/// library's `allowed_roots`.
pub fn derive_episode_hierarchy_paths(
    episode_path: &Path,
    allowed_roots: &[PathBuf],
) -> (Option<String>, Option<String>) {
    let Some(parent) = episode_path.parent() else {
        return (None, None);
    };
    if !path_is_within_roots(parent, allowed_roots) {
        return (None, None);
    }
    let parent_name = parent.file_name().and_then(|n| n.to_str()).unwrap_or("");
    if is_season_folder_name(parent_name) {
        let season_path = Some(parent.to_string_lossy().into_owned());
        let series_path = parent
            .parent()
            .filter(|grandparent| path_is_within_roots(grandparent, allowed_roots))
            .map(|grandparent| grandparent.to_string_lossy().into_owned());
        return (series_path, season_path);
    }
    (Some(parent.to_string_lossy().into_owned()), None)
}

pub(in crate::emby_migration) type ExistingPhysicalTarget = items::MigrationTargetRow;

struct EpisodeSeason {
    source_series_id: Option<String>,
    explicit_parent_id: Option<String>,
    number: Option<i32>,
}

impl EpisodeSeason {
    fn resolve(item: &Value, context: &LibraryImportContext) -> Self {
        let parent_id = string_field(item, "ParentId");
        let parent = parent_id
            .as_deref()
            .and_then(|id| context.prefetched.index.seasons.get(id));
        let source_series_id = string_field(item, "SeriesId").or_else(|| parent?.series_id.clone());
        let explicit_parent_id = parent_id.filter(|id| Some(id) != source_series_id.as_ref());
        let number =
            i32_field(item, "ParentIndexNumber").or(parent.and_then(|season| season.number));
        Self {
            source_series_id,
            explicit_parent_id,
            number,
        }
    }

    fn record_series(&self, series_id: i64, context: &mut LibraryImportContext) {
        if let Some(id) = &self.source_series_id {
            context.source_series_targets.insert(id.clone(), series_id);
        }
    }

    fn is_implicit_unnumbered(&self) -> bool {
        self.number.is_none() && self.explicit_parent_id.is_none()
    }

    fn prefetched(&self, context: &LibraryImportContext) -> Option<usize> {
        if let Some(id) = &self.explicit_parent_id {
            return context
                .prefetched
                .index
                .seasons
                .get(id)
                .map(|season| season.position);
        }
        let key = (self.source_series_id.clone()?, Some(self.number?));
        context.prefetched.index.by_coordinate.get(&key).copied()
    }

    fn cached_target(
        &self,
        series_id: i64,
        context: &LibraryImportContext,
    ) -> Option<MigrationSeasonTarget> {
        // A coordinate hit cannot rule out an exact server-scoped match in
        // the database, especially when a number has just become available.
        if let Some(parent_id) = &self.explicit_parent_id {
            return context.source_season_targets.get(parent_id).copied();
        }
        let id = if self.is_implicit_unnumbered() {
            context.implicit_season_targets.get(&series_id)?
        } else {
            context
                .source_series_season_targets
                .get(&(self.source_series_id.clone()?, self.number?))?
        };
        Some(MigrationSeasonTarget {
            id: *id,
            index_number: self.number,
        })
    }

    fn record_direct_target(
        &self,
        series_id: i64,
        target: MigrationSeasonTarget,
        context: &mut LibraryImportContext,
    ) {
        self.record_series(series_id, context);
        if self.is_implicit_unnumbered() {
            context.implicit_season_targets.insert(series_id, target.id);
        } else {
            self.record_source_target(target, context);
        }
    }

    fn record_source_target(
        &self,
        target: MigrationSeasonTarget,
        context: &mut LibraryImportContext,
    ) {
        if let Some(parent_id) = &self.explicit_parent_id {
            context
                .explicit_season_owners
                .insert(target.id, parent_id.clone());
            context
                .source_season_targets
                .insert(parent_id.clone(), target);
        }
        if let (Some(series), Some(number)) = (&self.source_series_id, self.number) {
            context
                .source_series_season_targets
                .insert((series.to_owned(), number), target.id);
        }
    }
}

pub(in crate::emby_migration) struct ExistingHierarchy {
    season: EpisodeSeason,
    series_id: i64,
    target: Option<MigrationSeasonTarget>,
}

impl ExistingHierarchy {
    pub(in crate::emby_migration) fn number(&self) -> Option<items::SeasonNumber> {
        number_request(&self.season, self.series_id, self.target?)
    }

    pub(in crate::emby_migration) fn publish(
        self,
        context: &mut LibraryImportContext,
    ) -> Option<i32> {
        self.season.record_series(self.series_id, context);
        let mut target = self.target?;
        target.index_number = target.index_number.or(self.season.number);
        self.season.record_source_target(target, context);
        target.index_number
    }
}

fn number_request(
    season: &EpisodeSeason,
    series_id: i64,
    target: MigrationSeasonTarget,
) -> Option<items::SeasonNumber> {
    if target.index_number.is_some() {
        return None;
    }
    Some(items::SeasonNumber {
        series_id,
        season_id: target.id,
        number: season.number?,
    })
}

pub(in crate::emby_migration) async fn plan_episode_hierarchy(
    pool: &emby_db::PgPool,
    library_id: i64,
    source_server_id: &str,
    source_item: &Value,
    existing: &ExistingPhysicalTarget,
    context: &LibraryImportContext,
) -> AppResult<Option<ExistingHierarchy>> {
    let Some(series_id) = existing.series_id else {
        return Ok(None);
    };
    let season = EpisodeSeason::resolve(source_item, context);
    let target = if let Some(id) = existing.season_id
        && !season.is_implicit_unnumbered()
    {
        let Some(target) = match_direct_season(
            pool,
            library_id,
            series_id,
            source_server_id,
            &season,
            context,
            Some(id),
        )
        .await?
        else {
            return Ok(None);
        };
        Some(target)
    } else {
        None
    };
    Ok(Some(ExistingHierarchy {
        season,
        series_id,
        target,
    }))
}

pub fn hierarchy_target(source_item: &Value, context: &LibraryImportContext) -> Option<i64> {
    let id = string_field(source_item, "Id")?;
    match string_field(source_item, "Type").as_deref() {
        Some("Series") => context.source_series_targets.get(&id).copied(),
        Some("Season") => context
            .source_season_targets
            .get(&id)
            .map(|target| target.id)
            .or_else(|| {
                let number = i32_field(source_item, "IndexNumber")?;
                let source_series_id = string_field(source_item, "SeriesId")?;
                context
                    .source_series_season_targets
                    .get(&(source_series_id, number))
                    .copied()
                    .filter(|target| {
                        context
                            .explicit_season_owners
                            .get(target)
                            .is_none_or(|owner| owner == &id)
                    })
            }),
        _ => None,
    }
}

fn build_prefetched_hierarchy_insert(
    library_id: i64,
    source_item: &mut Value,
    source_server_id: &str,
    path: Option<String>,
    series_id: Option<i64>,
    season_number: Option<i32>,
    fallback_name: &str,
) -> items::MediaItemInsert {
    let name = take_string_field(source_item, "Name").unwrap_or_else(|| fallback_name.to_owned());
    take_field(source_item, "People");
    let item_type = if series_id.is_some() {
        "Season"
    } else {
        "Series"
    };
    items::MediaItemInsert {
        library_id,
        item_type: item_type.into(),
        is_folder: true,
        is_synthetic: true,
        parent_id: series_id,
        series_id,
        index_number: i32_field(source_item, "IndexNumber").or(season_number),
        path,
        run_time_ticks: i64_field(source_item, "RunTimeTicks"),
        ..build_migrated_metadata(source_item, source_server_id, name, None)
    }
}

fn synthetic_folder_defaults(library_id: i64) -> items::MediaItemInsert {
    items::MediaItemInsert {
        library_id,
        date_created: Utc::now(),
        is_folder: true,
        is_synthetic: true,
        ..items::MediaItemInsert::default()
    }
}

async fn match_direct_series(
    state: &MigrationService,
    library_id: i64,
    source_server_id: &str,
    source_series_id: Option<&str>,
    insert_path: &mut Option<String>,
    context: &LibraryImportContext,
) -> AppResult<Option<i64>> {
    if let Some(id) = source_series_id {
        if let Some(&target) = context.source_series_targets.get(id) {
            return Ok(Some(target));
        }
        let candidates =
            items::entity_versions_by_emby_import(&state.db, source_server_id, &[id.to_owned()])
                .await?;
        if let Some(existing) = candidates.get(id).and_then(|list| {
            list.iter()
                .find(|c| c.library_id == library_id && c.media_type == "Series")
        }) {
            return Ok(Some(existing.version_id));
        }
    }
    let Some(path) = insert_path.as_deref() else {
        return Ok(None);
    };
    if let Some(existing) =
        items::find_synthetic_series_by_path(&state.db, library_id, path).await?
    {
        let marker = existing
            .extra_data
            .get("LinlangEmbyImport")
            .and_then(|m| m.get("ItemId"))
            .and_then(Value::as_str);
        if marker.is_none() || marker == source_series_id {
            return Ok(Some(existing.id));
        }
        *insert_path = None;
    } else if items::path_in_library_exists(&state.db, library_id, path).await? {
        *insert_path = None;
    }
    Ok(None)
}

async fn match_direct_season(
    pool: &emby_db::PgPool,
    library_id: i64,
    series_id: i64,
    source_server_id: &str,
    season: &EpisodeSeason,
    context: &LibraryImportContext,
    existing_parent: Option<i64>,
) -> AppResult<Option<MigrationSeasonTarget>> {
    let target = match season.cached_target(series_id, context) {
        Some(target) => Some(target),
        None => {
            MigrationSeasonTarget::find_for_import(
                pool,
                library_id,
                series_id,
                source_server_id,
                season.explicit_parent_id.as_deref(),
                season.number,
            )
            .await?
        }
    };
    // Validate the existing path's parent before writing any new number.
    let target = target.filter(|target| existing_parent.is_none_or(|id| id == target.id));
    Ok(target)
}

/// The job owns the pending parent IDs so cancellation can finish cleanup
/// even if shutdown drops the physical write future.
#[derive(Default)]
pub(in crate::emby_migration) struct PendingHierarchy {
    snapshots: Vec<ObservedScrapeIdentity>,
    library_id: i64,
    created_series_id: Option<i64>,
    created_season_id: Option<i64>,
}

impl PendingHierarchy {
    pub(in crate::emby_migration) fn publish(&mut self, hierarchy: &mut HierarchyCoordinator) {
        // Only a committed child makes either container eligible for finalization.
        for observed in std::mem::take(self).snapshots {
            hierarchy.track_folder(observed);
        }
    }

    async fn insert_folder(
        &mut self,
        pool: &emby_db::PgPool,
        row: &items::MediaItemInsert,
    ) -> AppResult<i64> {
        let outcome = row.insert_migrated_checked(pool, None, &[]).await?;
        self.snapshots.push(outcome.post_bind_snapshot);
        let write = outcome.write;
        self.library_id = row.library_id;
        let created = write.created.then_some(write.version_id);
        match row.item_type.as_str() {
            "Series" => self.created_series_id = created,
            "Season" => self.created_season_id = created,
            _ => unreachable!("only synthetic TV folders are pending"),
        }
        Ok(write.version_id)
    }

    pub(in crate::emby_migration) async fn cleanup(&mut self, pool: &emby_db::PgPool) {
        let library_id = self.library_id;
        for (kind, id) in [
            ("Season", self.created_season_id),
            ("Series", self.created_series_id),
        ] {
            let Some(id) = id else { continue };
            if let Err(error) =
                items::delete_orphaned_synthetic_tv_containers(pool, library_id, kind, Some(&[id]))
                    .await
            {
                tracing::warn!(library_id, kind, id, %error, "Cannot remove empty import folder");
            }
        }
        *self = Self::default();
    }
}

pub(in crate::emby_migration) struct EpisodeHierarchy {
    season: EpisodeSeason,
    series_id: i64,
    target: MigrationSeasonTarget,
}

impl EpisodeHierarchy {
    pub(in crate::emby_migration) fn publish(mut self, context: &mut LibraryImportContext) {
        self.target.index_number = self.target.index_number.or(self.season.number);
        self.season
            .record_direct_target(self.series_id, self.target, context);
    }
}

/// Immutable inputs shared by physical insertion and parent materialization.
pub(in crate::emby_migration) struct PhysicalImport<'a> {
    pub(in crate::emby_migration) state: &'a MigrationService,
    pub(in crate::emby_migration) library_id: i64,
    pub(in crate::emby_migration) allowed_roots: &'a [PathBuf],
    pub(in crate::emby_migration) mappings: &'a [PathMapping],
    pub(in crate::emby_migration) source_server_id: &'a str,
    pub(in crate::emby_migration) people: &'a PersonImportCache,
}

async fn ensure_direct_episode_hierarchy(
    import: &PhysicalImport<'_>,
    source_item: &Value,
    target_path: &Path,
    context: &mut LibraryImportContext,
    pending: &mut PendingHierarchy,
) -> AppResult<EpisodeHierarchy> {
    let PhysicalImport {
        state,
        library_id,
        source_server_id,
        allowed_roots,
        ..
    } = *import;
    let season = EpisodeSeason::resolve(source_item, context);
    let source_series_id = season.source_series_id.as_deref();
    let (mut series_folder_path, season_folder_path) =
        derive_episode_hierarchy_paths(target_path, allowed_roots);
    let series_name = string_field(source_item, "SeriesName")
        .or_else(|| {
            series_folder_path
                .as_deref()
                .and_then(|p| Path::new(p).file_name())
                .and_then(|n| n.to_str())
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "Unknown Series".into());

    let matched_series = match_direct_series(
        state,
        library_id,
        source_server_id,
        source_series_id,
        &mut series_folder_path,
        context,
    )
    .await?;
    let series_id = if let Some(id) = matched_series {
        id
    } else {
        let prefetched =
            source_series_id.and_then(|id| context.prefetched.index.series.get(id).copied());
        let row = if let Some(series) = prefetched {
            build_prefetched_hierarchy_insert(
                library_id,
                &mut context.prefetched.folder(series).await?,
                source_server_id,
                series_folder_path,
                None,
                None,
                &series_name,
            )
        } else {
            let mut extra = Map::new();
            if let Some(src_sid) = source_series_id {
                extra.insert(
                    "LinlangEmbyImport".into(),
                    json!({ "ServerId": source_server_id, "ItemId": src_sid }),
                );
            }
            items::MediaItemInsert {
                name: series_name.clone(),
                sort_name: Some(series_name.to_lowercase()),
                item_type: "Series".into(),
                path: series_folder_path,
                extra_data: Value::Object(extra),
                ..synthetic_folder_defaults(library_id)
            }
        };
        pending.insert_folder(&state.db, &row).await?
    };

    let existing = match_direct_season(
        &state.db,
        library_id,
        series_id,
        source_server_id,
        &season,
        context,
        None,
    )
    .await?;
    let target = if let Some(target) = existing {
        target
    } else {
        let season_number = season.number;
        let season_name = string_field(source_item, "SeasonName").unwrap_or_else(|| {
            season_number
                .map(|n| format!("Season {n}"))
                .unwrap_or_else(|| "Season Unknown".into())
        });
        // The implicit (series, None) placeholder must leave a shared folder
        // available for the prefetched season even when it arrives first.
        let reserve_for_explicit = season.is_implicit_unnumbered()
            && source_series_id.is_some_and(|series| {
                context
                    .prefetched
                    .index
                    .by_coordinate
                    .contains_key(&(series.to_owned(), None))
            });
        let insert_season_path = if let Some(path) = season_folder_path.as_deref()
            && !reserve_for_explicit
            && !items::path_in_library_exists(&state.db, library_id, path).await?
        {
            Some(path.to_owned())
        } else {
            None
        };
        let row = if let Some(prefetched) = season.prefetched(context) {
            build_prefetched_hierarchy_insert(
                library_id,
                &mut context.prefetched.folder(prefetched).await?,
                source_server_id,
                insert_season_path,
                Some(series_id),
                season_number,
                &season_name,
            )
        } else {
            let mut extra = json!({
                "SeriesName": series_name,
                "SeasonName": season_name,
            });
            if let Some(pid) = &season.explicit_parent_id {
                extra["LinlangEmbyImport"] = json!({ "ServerId": source_server_id, "ItemId": pid });
            }
            items::MediaItemInsert {
                sort_name: Some(format!(
                    "{:04}-{}",
                    season_number.unwrap_or(-1),
                    season_name.to_lowercase()
                )),
                name: season_name,
                item_type: "Season".into(),
                parent_id: Some(series_id),
                series_id: Some(series_id),
                index_number: season_number,
                path: insert_season_path,
                extra_data: extra,
                ..synthetic_folder_defaults(library_id)
            }
        };
        MigrationSeasonTarget {
            id: pending.insert_folder(&state.db, &row).await?,
            index_number: season_number,
        }
    };

    Ok(EpisodeHierarchy {
        season,
        series_id,
        target,
    })
}

pub(in crate::emby_migration) async fn import_new_physical_item(
    import: PhysicalImport<'_>,
    source_item: &mut Value,
    target_path: &str,
    context: &mut LibraryImportContext,
    pending: &mut PendingHierarchy,
    cancel_rx: &mut ImportCancellation,
) -> AppResult<(
    ExistingPhysicalTarget,
    items::MigrationOutcome,
    Option<EpisodeHierarchy>,
)> {
    let PhysicalImport {
        state,
        library_id,
        source_server_id,
        ..
    } = import;
    let target_fs_path = Path::new(target_path);
    let item_type = match string_field(source_item, "Type").as_deref() {
        Some("Movie") => "Movie",
        Some("Episode") => "Episode",
        _ => "Video",
    };
    let name = take_string_field(source_item, "Name")
        .or_else(|| {
            target_fs_path
                .file_stem()
                .and_then(|s| s.to_str())
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "未命名媒体".into());
    let (index_number, index_number_end, _) = import_span(source_item, item_type, None)?;
    let (people, credits) = import_credits(source_item, source_server_id, import.people)?;
    take_field(source_item, "People");
    let mut row = items::MediaItemInsert {
        library_id,
        item_type: item_type.to_owned(),
        index_number,
        index_number_end,
        parent_index_number: i32_field(source_item, "ParentIndexNumber"),
        ..build_migrated_metadata(source_item, source_server_id, name, people)
    };
    let root = emby_library::mount::containing_library_root(import.allowed_roots, target_fs_path)
        .ok_or_else(|| AppError::ValidationError("File outside library".into()))?;
    until_cancelled(
        cancel_rx,
        fill_file_fields(&mut row, source_item, target_path, import.mappings, root),
    )
    .await
    .ok_or_else(|| AppError::Conflict("Import cancelled".into()))??;
    if is_cancelled(cancel_rx) {
        return Err(AppError::Conflict("Import cancelled".into()));
    }
    let hierarchy = if item_type == "Episode" {
        let hierarchy =
            ensure_direct_episode_hierarchy(&import, source_item, target_fs_path, context, pending)
                .await?;
        row.series_id = Some(hierarchy.series_id);
        row.season_id = Some(hierarchy.target.id);
        row.parent_id = row.season_id;
        row.parent_index_number = hierarchy.target.index_number.or(hierarchy.season.number);
        Some(hierarchy)
    } else {
        None
    };

    let number = hierarchy
        .as_ref()
        .and_then(|h| number_request(&h.season, h.series_id, h.target));
    let outcome = row
        .insert_migrated_checked(&state.db, number, &credits)
        .await?;
    let write = outcome.write;
    let target = ExistingPhysicalTarget {
        library_id,
        physical: true,
        path: target_path.to_owned(),
        id: write.version_id,
        entity_id: write.entity_id,
        item_type: row.item_type,
        parent_id: row.parent_id,
        series_id: row.series_id,
        season_id: row.season_id,
    };
    Ok((target, outcome, hierarchy))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn record_episode_hierarchy_context(
        pool: &emby_db::PgPool,
        library: i64,
        server: &str,
        item: &Value,
        existing: &ExistingPhysicalTarget,
        context: &mut LibraryImportContext,
    ) -> AppResult<Option<i32>> {
        Ok(
            plan_episode_hierarchy(pool, library, server, item, existing, context)
                .await?
                .and_then(|plan| plan.publish(context)),
        )
    }

    fn season_target(id: i64, index_number: Option<i32>) -> MigrationSeasonTarget {
        MigrationSeasonTarget { id, index_number }
    }

    #[test]
    fn episode_targets_use_prefetched_season_numbers_before_cached_coordinates() {
        let mut context = LibraryImportContext::default();
        context.implicit_season_targets.insert(10, 99);
        for n in [1, 2] {
            let id = format!("season-{n}");
            let season = json!({"Type": "Season", "Id": id, "SeriesId": "s", "IndexNumber": n});
            context.prefetched.index.record(&season, n as usize);
            let episode = json!({"SeriesId": "s", "ParentId": id});
            let resolved = EpisodeSeason::resolve(&episode, &context);
            assert_eq!(resolved.number, Some(n));
            assert_eq!(resolved.prefetched(&context), Some(n as usize));
            assert_eq!(resolved.cached_target(10, &context), None);

            let target = season_target(i64::from(n) + 10, Some(n));
            resolved.record_direct_target(10, target, &mut context);
            let by_number = json!({"SeriesId": "s", "ParentId": "s", "ParentIndexNumber": n});
            let resolved = EpisodeSeason::resolve(&by_number, &context);
            assert_eq!(resolved.cached_target(10, &context), Some(target));
            assert_eq!(resolved.prefetched(&context), Some(n as usize));
        }
        assert_eq!(context.implicit_season_targets[&10], 99);
    }

    #[test]
    fn explicit_unnumbered_seasons_share_neither_metadata_nor_targets() {
        let mut context = LibraryImportContext::default();
        for id in ["a", "b"] {
            context.prefetched.index.record(
                &json!({
                    "Type": "Season", "Id": id, "SeriesId": "s"
                }),
                usize::from(id == "b"),
            );
        }
        for (id, target) in [("a", 11), ("b", 12)] {
            let episode = json!({"SeriesId": "s", "ParentId": id});
            let resolved = EpisodeSeason::resolve(&episode, &context);
            assert_eq!(resolved.number, None);
            assert_eq!(resolved.prefetched(&context), Some(usize::from(id == "b")));
            assert_eq!(resolved.cached_target(10, &context), None);
            let target = season_target(target, None);
            resolved.record_direct_target(10, target, &mut context);
            assert_eq!(resolved.cached_target(10, &context), Some(target));
        }
        assert!(context.source_series_season_targets.is_empty());
        assert!(context.implicit_season_targets.is_empty());
        let missing = EpisodeSeason::resolve(&json!({"ParentId": "missing"}), &context);
        assert_eq!(missing.prefetched(&context), None);
        assert_eq!(missing.cached_target(10, &context), None);
    }

    #[test]
    fn mixed_unnumbered_parents_keep_separate_cache_entries_in_both_orders() {
        let season = json!({"Type": "Season", "Id": "season-u", "SeriesId": "s"});
        let implicit = json!({"SeriesId": "s", "ParentId": "s"});
        let explicit = json!({"SeriesId": "s", "ParentId": "season-u"});
        for order in [[&implicit, &explicit], [&explicit, &implicit]] {
            let mut context = LibraryImportContext::default();
            context.prefetched.index.record(&season, 0);
            for episode in order {
                let resolved = EpisodeSeason::resolve(episode, &context);
                assert_eq!(resolved.number, None);
                assert_eq!(resolved.cached_target(10, &context), None);
                let target = if episode == &explicit {
                    assert_eq!(resolved.prefetched(&context), Some(0));
                    assert_eq!(hierarchy_target(&season, &context), None);
                    12
                } else {
                    assert_eq!(resolved.prefetched(&context), None);
                    11
                };
                resolved.record_direct_target(10, season_target(target, None), &mut context);
            }
            let cached =
                |episode| EpisodeSeason::resolve(episode, &context).cached_target(10, &context);
            assert_eq!(cached(&implicit), Some(season_target(11, None)));
            assert_eq!(cached(&explicit), Some(season_target(12, None)));
            assert_eq!(hierarchy_target(&season, &context), Some(12));
        }
    }

    #[test]
    fn explicit_parent_retains_the_matched_season_number_for_later_episodes() {
        let mut context = LibraryImportContext::default();
        let season = json!({"Type": "Season", "Id": "volume", "SeriesId": "s"});
        context.prefetched.index.record(&season, 0);
        let episode = json!({"SeriesId": "s", "ParentId": "volume"});
        let resolved = EpisodeSeason::resolve(&episode, &context);
        assert_eq!(resolved.number, None);
        let matched = season_target(12, Some(0));
        resolved.record_direct_target(10, matched, &mut context);
        assert_eq!(hierarchy_target(&season, &context), Some(12));
        let later = EpisodeSeason::resolve(&episode, &context);
        assert_eq!(later.cached_target(10, &context), Some(matched));
        let numbered =
            EpisodeSeason::resolve(&json!({"SeriesId": "s", "ParentIndexNumber": 0}), &context);
        assert_eq!(numbered.cached_target(10, &context), None);
        assert!(context.implicit_season_targets.is_empty());
    }

    #[test]
    fn explicit_season_owns_the_episode_number_in_both_hierarchy_orders() {
        let a = json!({"Type": "Season", "Id": "a", "SeriesId": "s"});
        let b = json!({"Type": "Season", "Id": "b", "SeriesId": "s", "IndexNumber": 7});
        let episode = json!({"SeriesId": "s", "ParentId": "a", "ParentIndexNumber": 7});
        for order in [[&a, &b], [&b, &a]] {
            let mut context = LibraryImportContext::default();
            for item in order {
                context
                    .prefetched
                    .index
                    .record(item, usize::from(item == &b));
            }
            let parent = EpisodeSeason::resolve(&episode, &context);
            assert_eq!(parent.prefetched(&context), Some(0));
            parent.record_direct_target(10, season_target(12, Some(7)), &mut context);
            for item in order {
                let expected = (item == &a).then_some(12);
                assert_eq!(hierarchy_target(item, &context), expected);
            }
        }
    }

    #[tokio::test]
    async fn parent_season_supplies_series_for_new_and_existing_episodes() -> AppResult<()> {
        let mut context = LibraryImportContext::default();
        let series = json!({"Type": "Series", "Id": "s"});
        let season = json!({"Type": "Season", "Id": "a", "SeriesId": "s", "IndexNumber": 7});
        context.prefetched.index.record(&series, 1);
        context.prefetched.index.record(&season, 0);
        let episode = json!({"ParentId": "a"});
        let parent = EpisodeSeason::resolve(&episode, &context);
        assert_eq!(parent.source_series_id.as_deref(), Some("s"));
        assert_eq!(parent.number, Some(7));
        parent.record_direct_target(10, season_target(12, Some(7)), &mut context);
        assert_eq!(hierarchy_target(&series, &context), Some(10));
        assert_eq!(hierarchy_target(&season, &context), Some(12));

        context.source_series_targets.clear();
        let pool = emby_db::PgPool::connect_lazy("postgres://localhost:1/unused")
            .map_err(emby_db::DbError::from)?;
        pool.close().await;
        let existing = ExistingPhysicalTarget {
            physical: true,
            path: "/tv/ep".into(),
            library_id: 1,
            entity_id: 100,
            id: 1,
            item_type: "Episode".into(),
            parent_id: Some(12),
            series_id: Some(10),
            season_id: Some(12),
        };
        let number =
            record_episode_hierarchy_context(&pool, 1, "server", &episode, &existing, &mut context)
                .await?;
        assert_eq!(number, Some(7));
        assert_eq!(hierarchy_target(&series, &context), Some(10));
        Ok(())
    }

    #[test]
    fn recovered_season_number_does_not_target_an_unrelated_prefetched_season() {
        let mut context = LibraryImportContext::default();
        let season_a = json!({"Type": "Season", "Id": "src-season-a", "SeriesId": "s"});
        let season_b = json!({
            "Type": "Season", "Id": "src-season-b", "SeriesId": "s", "IndexNumber": 7
        });
        context.prefetched.index.record(&season_a, 0);
        context.prefetched.index.record(&season_b, 1);

        let existing = json!({"Id": "ep-1", "SeriesId": "s", "ParentId": "src-season-a"});
        let resolved = EpisodeSeason::resolve(&existing, &context);
        assert_eq!(resolved.number, None);
        let target = season_target(12, Some(7));
        resolved.record_source_target(target, &mut context);

        let episode = json!({"Id": "ep-2", "SeriesId": "s", "ParentId": "src-season-a"});
        let later = EpisodeSeason::resolve(&episode, &context);
        assert_eq!(later.cached_target(10, &context), Some(target));
        assert_eq!(hierarchy_target(&season_a, &context), Some(target.id));
        assert_eq!(hierarchy_target(&season_b, &context), None);
    }

    #[tokio::test]
    async fn existing_paths_cannot_seed_or_replace_implicit_seasons() -> AppResult<()> {
        let pool = emby_db::PgPool::connect_lazy("postgres://localhost:1/unused")
            .map_err(emby_db::DbError::from)?;
        pool.close().await;
        let existing = ExistingPhysicalTarget {
            physical: true,
            path: "/tv/ep".into(),
            library_id: 1,
            entity_id: 100,
            id: 1,
            item_type: "Episode".into(),
            parent_id: Some(11),
            series_id: Some(10),
            season_id: Some(11),
        };
        for item in [
            json!({"SeriesId": "s"}),
            json!({"SeriesId": "s", "ParentId": "s"}),
        ] {
            let mut context = LibraryImportContext::default();
            let implicit = EpisodeSeason::resolve(&item, &context);
            let number = record_episode_hierarchy_context(
                &pool,
                1,
                "server",
                &item,
                &existing,
                &mut context,
            )
            .await?;
            assert_eq!(number, None);
            assert_eq!(context.source_series_targets["s"], 10);
            assert_eq!(implicit.cached_target(10, &context), None);
            let eligible = season_target(12, None);
            implicit.record_direct_target(10, eligible, &mut context);
            let number = record_episode_hierarchy_context(
                &pool,
                1,
                "server",
                &item,
                &existing,
                &mut context,
            )
            .await?;
            assert_eq!(number, None);
            assert_eq!(implicit.cached_target(10, &context), Some(eligible));
            assert_eq!(implicit.cached_target(20, &context), None);
            assert!(context.source_season_targets.is_empty());
            assert!(context.source_series_season_targets.is_empty());
        }
        Ok(())
    }

    #[test]
    fn prefetched_series_insert_has_provider_identity_and_core_metadata_before_people() {
        let source = json!({
            "Id": "series", "Type": "Series", "Name": "Series A",
            "ProviderIds": {"Tmdb": "123"}, "OriginalTitle": "Original", "SortName": "A",
            "ProductionYear": 2022, "CommunityRating": 8.5, "OfficialRating": "TV-14",
            "DateCreated": "2022-01-01T00:00:00Z", "PremiereDate": "2022-02-01T00:00:00Z",
            "EndDate": "2023-01-01T00:00:00Z", "Overview": "Overview", "Taglines": ["First"],
            "Genres": ["Drama"], "Studios": [{"Name": "Studio"}], "Tags": ["Tag"],
            "ExternalUrls": [{"Url": "link"}], "RemoteTrailers": [{"Url": "trailer"}],
            "LockedFields": ["Name"], "Status": "Ended", "People": [{"Id": "actor"}]
        });
        let row = build_prefetched_hierarchy_insert(
            7,
            &mut source.clone(),
            "server",
            Some("/tv/A".into()),
            None,
            None,
            "Fallback",
        );
        assert!(row.is_synthetic && row.is_folder);
        assert_eq!(row.library_id, 7);
        assert_eq!(row.path.as_deref(), Some("/tv/A"));
        assert_eq!(
            (row.parent_id, row.series_id, row.index_number),
            (None, None, None)
        );
        assert_eq!(row.item_type, "Series");
        assert_eq!(row.name, "Series A");
        assert_eq!(row.original_title.as_deref(), Some("Original"));
        assert_eq!(row.sort_name.as_deref(), Some("A"));
        assert_eq!(row.production_year, Some(2022));
        assert_eq!(row.community_rating, Some(8.5));
        assert_eq!(row.official_rating.as_deref(), Some("TV-14"));
        assert_eq!(Some(row.date_created), date_field(&source, "DateCreated"));
        assert_eq!(row.premiere_date, date_field(&source, "PremiereDate"));
        assert_eq!(row.end_date, date_field(&source, "EndDate"));
        assert_eq!(row.overview.as_deref(), Some("Overview"));
        assert_eq!(row.tagline.as_deref(), Some("First"));
        assert_eq!(row.provider_ids, source["ProviderIds"]);
        assert_eq!(row.genres, source["Genres"]);
        assert_eq!(row.studios, source["Studios"]);
        assert_eq!(row.tags, source["Tags"]);
        assert_eq!(row.external_urls, source["ExternalUrls"]);
        assert_eq!(row.remote_trailers, source["RemoteTrailers"]);
        assert_eq!(row.locked_fields, source["LockedFields"]);
        assert_eq!(row.people, json!([]));
        assert_eq!(row.extra_data["Status"], "Ended");
        assert_eq!(
            row.extra_data["LinlangEmbyImport"],
            json!({"ServerId": "server", "ItemId": "series"})
        );
    }

    #[test]
    fn prefetched_season_uses_surviving_parent_and_safe_defaults() {
        let source = json!({
            "Id": "season", "Type": "Season", "SeriesId": "series", "IndexNumber": 0,
            "ProviderIds": null, "Genres": "invalid"
        });
        let row = build_prefetched_hierarchy_insert(
            7,
            &mut source.clone(),
            "server",
            None,
            Some(19),
            None,
            "Specials",
        );
        assert!(row.is_synthetic && row.is_folder);
        assert_eq!(row.item_type, "Season");
        assert_eq!(row.name, "Specials");
        assert_eq!((row.parent_id, row.series_id), (Some(19), Some(19)));
        assert_eq!(row.index_number, Some(0));
        assert_eq!(row.provider_ids, json!({}));
        assert_eq!(row.genres, json!([]));
        assert_eq!(row.extra_data["LinlangEmbyImport"]["ItemId"], "season");
    }
}
