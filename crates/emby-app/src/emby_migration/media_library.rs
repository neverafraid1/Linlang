use super::*;
use crate::library_helpers::validate_physical_library_path;

async fn fail_library_early(
    source_library: &SourceLibrary,
    progress_message: String,
    db_reason: &str,
    detail_error: impl ToString,
    reporter: &mut ProgressReporter<'_>,
) {
    reporter
        .progress
        .record_library_failure("library", source_library, detail_error);
    reporter.progress.processed += 1;
    reporter.progress.set_message(progress_message);
    if reporter
        .record_library_outcome(source_library, Some(db_reason))
        .await
    {
        reporter.report_progress(true).await;
    }
}

struct MediaItemInfo {
    entity_id: Option<i64>,
    name: String,
    item_type: String,
    path: Option<String>,
}

impl MediaItemInfo {
    fn new(item: &Value, mappings: &[PathMapping]) -> Self {
        Self {
            entity_id: None,
            name: string_field(item, "Name").unwrap_or_else(|| "未命名媒体".into()),
            item_type: string_field(item, "Type").unwrap_or_default(),
            path: string_field(item, "Path").map(|path| remap_path(&path, mappings)),
        }
    }
}

struct MediaTarget<'a> {
    state: &'a MigrationService,
    library_id: i64,
    source_server_id: &'a str,
    mappings: &'a [PathMapping],
    allowed_roots: Vec<std::path::PathBuf>,
    cancel_rx: ImportCancellation,
    context: LibraryImportContext,
    _guard: crate::runtime::LibraryImportGuard,
}

#[derive(Default)]
pub(super) struct PageTargets {
    existing_by_path: HashMap<String, (ExistingPhysicalTarget, ObservedScrapeIdentity)>,
    by_season: HashMap<(i64, i64), Vec<String>>,
    locked_hierarchy: HashMap<i64, i64>,
    incompatible_paths: HashSet<String>,
}

impl PageTargets {
    pub(super) fn insert(
        &mut self,
        row: ExistingPhysicalTarget,
        observed: ObservedScrapeIdentity,
    ) -> AppResult<()> {
        if !row.physical {
            self.incompatible_paths.insert(row.path);
            return Ok(());
        }
        let std::collections::hash_map::Entry::Vacant(entry) =
            self.existing_by_path.entry(row.path.clone())
        else {
            return Err(AppError::Conflict("Ambiguous physical import path".into()));
        };
        if let (Some(series), Some(season)) = (row.series_id, row.season_id) {
            self.by_season
                .entry((series, season))
                .or_default()
                .push(row.path.clone());
        }
        entry.insert((row, observed));
        Ok(())
    }

    pub(super) fn for_season_children(
        &mut self,
        change: items::SeasonNumber,
        mut visit: impl FnMut(&mut ObservedScrapeIdentity),
    ) {
        if let Some(paths) = self.by_season.get(&(change.series_id, change.season_id)) {
            for path in paths {
                if let Some((_, observed)) = self.existing_by_path.get_mut(path) {
                    visit(observed);
                }
            }
        }
    }
}

enum ItemCommitOutcome {
    Skipped,
    Committed(Box<CommittedItem>),
}

struct CommittedItem {
    outcome: items::MigrationOutcome,
    transition: Option<HierarchyTransition>,
    existing_parent: Option<ExistingHierarchy>,
    inserted: Option<(ExistingPhysicalTarget, Option<EpisodeHierarchy>)>,
}

impl CommittedItem {
    fn physical(
        outcome: items::MigrationOutcome,
        existing_parent: Option<ExistingHierarchy>,
        inserted: Option<(ExistingPhysicalTarget, Option<EpisodeHierarchy>)>,
    ) -> ItemCommitOutcome {
        ItemCommitOutcome::Committed(Box::new(Self {
            transition: outcome
                .write
                .numbered_season
                .map(HierarchyTransition::Numbered),
            outcome,
            existing_parent,
            inserted,
        }))
    }

    fn register(
        self,
        context: &mut LibraryImportContext,
        targets: &mut PageTargets,
        locks: &mut LockPlans,
        pending: &mut PendingHierarchy,
        info: &MediaItemInfo,
    ) -> AppResult<items::MigrationOutcome> {
        if let Some((row, parent)) = self.inserted {
            pending.publish(&mut context.hierarchy);
            if let Some(parent) = parent {
                parent.publish(context);
            }
            targets.insert(row, self.outcome.post_bind_snapshot.clone())?;
        } else if let Some((existing, observed)) = info
            .path
            .as_ref()
            .and_then(|path| targets.existing_by_path.get_mut(path))
            && existing.id == self.outcome.write.version_id
        {
            existing.entity_id = self.outcome.write.entity_id;
            *observed = self.outcome.post_bind_snapshot.clone();
        }
        if let Some(parent) = self.existing_parent {
            parent.publish(context);
        }
        if let Some(change) = self.transition {
            context.hierarchy.apply(change, locks, targets);
        }
        Ok(self.outcome)
    }
}

impl MediaTarget<'_> {
    async fn page_targets(&self, page: &SourcePage, hierarchy: bool) -> AppResult<PageTargets> {
        let db = &self.state.db;
        if hierarchy {
            // Resolve locks for all materialized folders, regardless of how
            // the episode found its parents on this run.
            let ids: Vec<_> = page
                .items
                .iter()
                .filter_map(|item| hierarchy_target(item, &self.context))
                .collect();
            return Ok(PageTargets {
                locked_hierarchy: items::locked_hierarchy_targets(db, &ids).await?,
                ..Default::default()
            });
        }
        let paths: Vec<_> = page
            .items
            .iter()
            .filter_map(|item| string_field(item, "Path"))
            .map(|path| remap_path(&path, self.mappings))
            .collect();
        let rows = items::migration_targets_by_paths(db, self.library_id, &paths).await?;
        let mut targets = PageTargets::default();
        for (target, observed) in rows {
            targets.insert(target, observed)?;
        }
        Ok(targets)
    }

    async fn commit_folder(
        &self,
        item: &mut Value,
        info: &MediaItemInfo,
        targets: &PageTargets,
        people: &PersonImportCache,
    ) -> AppResult<ItemCommitOutcome> {
        let Some(id) = hierarchy_target(item, &self.context) else {
            return Ok(ItemCommitOutcome::Skipped);
        };
        let row = migration_owner(self.state, id).await?;
        if row.library_id != self.library_id || row.r#type != info.item_type {
            return Err(AppError::Conflict("Hierarchy owner changed".into()));
        }
        let observed = match self.context.hierarchy.folder(id) {
            Some(snapshot) => snapshot.clone(),
            None => ObservedScrapeIdentity::from_row(&row)?,
        };
        let outcome = if targets.locked_hierarchy.contains_key(&id) || observed.is_locked {
            items::MigrationOutcome {
                write: items::MigrationWrite::preserved(id, row.entity_id),
                post_bind_snapshot: observed.clone(),
            }
        } else {
            let target = MetadataTarget {
                library_id: self.library_id,
                physical: None,
                strm_target: None,
                observed: observed.clone(),
                number: None,
            };
            import_source_item(
                self.state,
                item,
                target,
                self.mappings,
                self.source_server_id,
                people,
            )
            .await?
        };
        let transition = if info.item_type == "Series" {
            HierarchyTransition::series(&observed, &outcome.post_bind_snapshot)
        } else {
            None
        };
        Ok(ItemCommitOutcome::Committed(Box::new(CommittedItem {
            outcome,
            transition,
            existing_parent: None,
            inserted: None,
        })))
    }

    async fn commit_physical(
        &mut self,
        item: &mut Value,
        info: &MediaItemInfo,
        targets: &PageTargets,
        people: &PersonImportCache,
        pending: &mut PendingHierarchy,
    ) -> AppResult<ItemCommitOutcome> {
        let Some(path) = info.path.as_deref() else {
            return Ok(ItemCommitOutcome::Skipped);
        };
        let file = Path::new(path);
        if !matches!(info.item_type.as_str(), "Movie" | "Episode" | "Video")
            || targets.incompatible_paths.contains(path)
            || !path_is_within_roots(file, &self.allowed_roots)
        {
            return Err(AppError::ValidationError(
                "Invalid physical import target".into(),
            ));
        }
        let probe = probe_media_file(file, &self.allowed_roots);
        if until_cancelled(&mut self.cancel_rx, probe)
            .await
            .transpose()?
            != Some(true)
        {
            return Ok(ItemCommitOutcome::Skipped);
        }
        let Some((existing, observed)) = targets.existing_by_path.get(path) else {
            let (row, outcome, parent) = import_new_physical_item(
                PhysicalImport {
                    state: self.state,
                    library_id: self.library_id,
                    allowed_roots: &self.allowed_roots,
                    mappings: self.mappings,
                    source_server_id: self.source_server_id,
                    people,
                },
                item,
                path,
                &mut self.context,
                pending,
                &mut self.cancel_rx,
            )
            .await?;
            return Ok(CommittedItem::physical(outcome, None, Some((row, parent))));
        };
        if info.item_type != existing.item_type {
            return Err(AppError::Conflict(
                "Incompatible physical import target".into(),
            ));
        }
        let root = emby_library::mount::containing_library_root(&self.allowed_roots, file)
            .ok_or_else(|| AppError::ValidationError("File outside library".into()))?;
        let read = resolve_strm_target_if_applicable(root, file);
        let Some(strm_target) = until_cancelled(&mut self.cancel_rx, read)
            .await
            .transpose()?
        else {
            return Ok(ItemCommitOutcome::Skipped);
        };
        let parent = if existing.item_type == "Episode" {
            plan_episode_hierarchy(
                &self.state.db,
                self.library_id,
                self.source_server_id,
                &*item,
                existing,
                &self.context,
            )
            .await?
        } else {
            None
        };
        let target = MetadataTarget {
            library_id: self.library_id,
            physical: Some(existing),
            strm_target,
            observed: observed.clone(),
            number: parent.as_ref().and_then(ExistingHierarchy::number),
        };
        let outcome = import_source_item(
            self.state,
            item,
            target,
            self.mappings,
            self.source_server_id,
            people,
        )
        .await?;
        Ok(CommittedItem::physical(outcome, parent, None))
    }
}

async fn validate_import_roots(paths: &[String]) -> AppResult<()> {
    let mut seen = HashSet::new();
    for path in paths {
        validate_physical_library_path(path)?;
        if !seen.insert(Path::new(path)) {
            return Err(AppError::ValidationError("Duplicate library path".into()));
        }
        let root = std::path::PathBuf::from(path);
        match mount_probe(Path::new(path), move || real_directory(&root)).await {
            Ok(true) => {}
            Ok(false) => return Err(AppError::LibraryPathMissing(path.clone())),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ) =>
            {
                return Err(AppError::LibraryPathMissing(path.clone()));
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

async fn resolve_media_target_paths(
    source_library: &SourceLibrary,
    mappings: &[PathMapping],
    cancel_rx: &mut ImportCancellation,
    reporter: &mut ProgressReporter<'_>,
) -> Option<Vec<String>> {
    let target_paths: Vec<String> = source_library
        .locations
        .iter()
        .map(|path| remap_path(path, mappings))
        .collect();
    if target_paths.is_empty() {
        tracing::warn!(
            library = %source_library.name,
            "Emby import skipped source library without a media path"
        );
        let reason = "源媒体库未配置路径";
        fail_library_early(
            source_library,
            format!("跳过媒体库 {}：{reason}", source_library.name),
            reason,
            reason,
            reporter,
        )
        .await;
        return None;
    }
    if let Err(error) = until_cancelled(cancel_rx, validate_import_roots(&target_paths)).await? {
        tracing::warn!(
            library = %sanitized_display(&source_library.name, MAX_LABEL_CHARS),
            error = %sanitized_display(&error.to_string(), MAX_DETAIL_CHARS),
            "Emby import target path validation failed"
        );
        fail_library_early(
            source_library,
            format!("跳过媒体库 {}：{}", source_library.name, error),
            "Linlang 目标路径无效或不可访问",
            error,
            reporter,
        )
        .await;
        return None;
    }
    Some(target_paths)
}

async fn prepare_media_target<'a>(
    state: &'a MigrationService,
    source_library: &SourceLibrary,
    source_server_id: &'a str,
    mappings: &'a [PathMapping],
    source_library_targets: &mut HashMap<String, i64>,
    cancel_rx: &mut ImportCancellation,
    reporter: &mut ProgressReporter<'_>,
) -> Option<MediaTarget<'a>> {
    reporter.progress.enter_phase(
        "library",
        Some(&source_library.name),
        Some("Library"),
        format!("正在准备媒体库：{}", source_library.name),
    );
    reporter.report_progress(true).await;

    let target_paths =
        resolve_media_target_paths(source_library, mappings, cancel_rx, reporter).await?;

    let final_options = imported_library_options(source_library, &target_paths, source_server_id);
    let (library_id, guard) = match upsert_imported_library(
        state,
        source_library,
        &target_paths,
        &final_options,
        source_server_id,
    )
    .await
    {
        Ok(id) => id,
        Err(error) => {
            tracing::warn!(library = %source_library.name, %error, "Emby import could not create target library");
            fail_library_early(
                source_library,
                format!("媒体库 {} 创建失败：{}", source_library.name, error),
                "无法创建或更新媒体库",
                error,
                reporter,
            )
            .await;
            return None;
        }
    };
    if let Err(error) = register_library_aliases(source_library_targets, source_library, library_id)
    {
        reporter.fail(error.to_string());
        return None;
    }

    Some(MediaTarget {
        state,
        library_id,
        source_server_id,
        mappings,
        allowed_roots: target_paths
            .into_iter()
            .map(std::path::PathBuf::from)
            .collect(),
        cancel_rx: cancel_rx.clone(),
        context: LibraryImportContext::default(),
        _guard: guard,
    })
}

type ArtworkPipeline =
    BoundedStreamPipeline<(ArtworkPlan, MediaItemInfo), (MediaItemInfo, AppResult<()>)>;

struct MediaLibraryProgress<'a> {
    library: &'a SourceLibrary,
    server_id: &'a str,
    failed: bool,
    budget: LibraryProgressBudget,
    artwork: ArtworkPipeline,
    locks: LockPlans,
}

impl MediaLibraryProgress<'_> {
    fn record_item_failure(
        &mut self,
        progress: &mut MigrationProgress,
        stage: &str,
        item: &MediaItemInfo,
        error: &AppError,
    ) {
        self.failed = true;
        if let Some(id) = item.entity_id {
            self.locks.fail(id);
        }
        progress.failed += 1;
        tracing::warn!(
            stage,
            library = %sanitized_display(&self.library.name, MAX_LABEL_CHARS),
            item = %sanitized_display(&item.name, MAX_LABEL_CHARS),
            item_type = %sanitized_display(&item.item_type, MAX_LABEL_CHARS),
            path = %sanitized_display(item.path.as_deref().unwrap_or_default(), MAX_DETAIL_CHARS),
            error = %sanitized_display(&error.to_string(), MAX_DETAIL_CHARS),
            "Emby item import failed"
        );
        progress.record_failure_detail(
            stage,
            Some(&self.library.name),
            &item.name,
            Some(&item.item_type),
            item.path.as_deref(),
            error,
        );
    }

    fn complete(
        &mut self,
        progress: &mut MigrationProgress,
        item: &MediaItemInfo,
        failure: Option<(&str, &AppError)>,
    ) {
        self.budget.record_item_processed(progress);
        if let Some((stage, error)) = failure {
            self.record_item_failure(progress, stage, item, error);
        }
    }

    fn record_artwork(
        &mut self,
        progress: &mut MigrationProgress,
        item: &MediaItemInfo,
        result: &AppResult<()>,
    ) {
        if let Some(id) = item.entity_id {
            self.locks.complete_artwork(id);
        }
        self.complete(
            progress,
            item,
            result.as_ref().err().map(|error| ("artwork", error)),
        );
    }

    fn collect_artwork(&mut self, progress: &mut MigrationProgress) {
        while let Some((item, result)) = self.artwork.try_recv() {
            self.record_artwork(progress, &item, &result);
        }
    }

    async fn drain_artwork(
        &mut self,
        cancel_rx: &mut ImportCancellation,
        reporter: &mut ProgressReporter<'_>,
    ) {
        self.artwork.close_inputs();
        while let Some((item, result)) = self.artwork.recv().await {
            if is_cancelled(cancel_rx) {
                continue;
            }
            self.record_artwork(&mut reporter.progress, &item, &result);
            let done = self.budget.processed_items();
            let total = self.budget.budgeted_items();
            let name = &item.name;
            let msg = match &result {
                Err(error) => format!(
                    "图片导入失败 {name}（{} / {total}）：{error}",
                    done.min(total)
                ),
                Ok(()) => format_artwork_progress(name, done, total),
            };
            reporter
                .progress
                .enter_phase("artwork", Some(name), Some("Image"), msg);
            reporter.report_progress(false).await;
        }
    }

    async fn next_page(
        &mut self,
        pages: &mut tokio::sync::mpsc::Receiver<Result<SourcePage, String>>,
        cancel_rx: &mut ImportCancellation,
        reporter: &mut ProgressReporter<'_>,
    ) -> Option<SourcePage> {
        match until_cancelled(cancel_rx, pages.recv()).await?? {
            Ok(page) => Some(page),
            Err(message) => {
                self.failed = true;
                reporter
                    .progress
                    .record_library_failure("library", self.library, &message);
                reporter.progress.enter_phase(
                    "library",
                    Some(&self.library.name),
                    Some("Library"),
                    message,
                );
                reporter.report_progress(true).await;
                None
            }
        }
    }

    async fn prefetch_hierarchy(
        &mut self,
        source: &SourceEmby,
        context: &mut LibraryImportContext,
        cancel_rx: &mut ImportCancellation,
        reporter: &mut ProgressReporter<'_>,
    ) {
        let mut pages = spawn_source_page_stream(
            source.clone(),
            self.library.item_id.clone(),
            self.library.name.clone(),
            "Series,Season",
            cancel_rx.clone(),
        );
        while let Some(page) = self.next_page(&mut pages, cancel_rx, reporter).await {
            if let Err(error) = context.prefetched.append(page.items).await {
                self.failed = true;
                reporter
                    .progress
                    .record_library_failure("library", self.library, error);
                reporter.report_progress(true).await;
                break;
            }
        }
    }

    async fn prepare_page_people(
        &mut self,
        source: &SourceEmby,
        page: &SourcePage,
        eligible: impl Fn(&Value) -> bool,
        people: &mut PersonImportCache,
        cancel_rx: &mut ImportCancellation,
        reporter: &mut ProgressReporter<'_>,
    ) {
        let start = page.start;
        let pass_total = page.pass_total();
        let items: Vec<_> = page.items.iter().filter(|item| eligible(item)).collect();
        for (batch_index, source_items) in items.chunks(PERSON_ITEM_BATCH_SIZE).enumerate() {
            if is_cancelled(cancel_rx) {
                return;
            }
            self.collect_artwork(&mut reporter.progress);
            let missing = uncached_people(source_items.iter().copied(), people);
            if missing.is_empty() {
                continue;
            }
            let global_before = start.saturating_add(batch_index * PERSON_ITEM_BATCH_SIZE);
            reporter.progress.enter_phase(
                "people",
                Some(&self.library.name),
                Some("Library"),
                format_people_progress(&self.library.name, global_before, pass_total),
            );
            reporter.report_progress(true).await;
            let people_result = prepare_people(
                reporter.state,
                source,
                missing,
                self.server_id,
                people,
                cancel_rx,
            )
            .await;
            if is_cancelled(cancel_rx) {
                return;
            }
            if let Err(error) = people_result {
                reporter
                    .progress
                    .record_library_failure("people", self.library, &error);
                self.failed = true;
                reporter.progress.set_message(format!(
                    "媒体库 {} 的人物资料批量导入失败：{}",
                    self.library.name, error
                ));
                tracing::warn!(
                    library = %self.library.name,
                    start_index = start,
                    %error,
                    "Emby import could not prepare people for a source page"
                );
            } else {
                let global_after = start
                    .saturating_add(((batch_index + 1) * PERSON_ITEM_BATCH_SIZE).min(items.len()));
                reporter.progress.set_message(format_people_progress(
                    &self.library.name,
                    global_after,
                    pass_total,
                ));
            }
            reporter.report_progress(true).await;
        }
    }
}

struct FollowUpHint {
    images_locked: bool,
    chapter_tags: Option<Value>,
}

impl FollowUpHint {
    fn capture(item: &Value) -> Self {
        let images_locked = item["LockedFields"].as_array().is_some_and(|fields| {
            fields
                .iter()
                .filter_map(Value::as_str)
                .any(|name| name.trim().eq_ignore_ascii_case("Images"))
        });
        let chapter_tags = item
            .get("Chapters")
            .and_then(Value::as_array)
            .map(|chapters| {
                Value::Array(
                    chapters
                        .iter()
                        .map(|entry| match entry.get("ImageTag") {
                            None | Some(Value::Null) => Value::Null,
                            Some(tag) => json!({ "ImageTag": tag }),
                        })
                        .collect(),
                )
            });
        Self {
            images_locked,
            chapter_tags,
        }
    }

    fn restore_into(self, item: &mut Value) {
        let Some(object) = item.as_object_mut() else {
            return;
        };
        if self.images_locked {
            object.insert("LockedFields".into(), json!(["Images"]));
        }
        if let Some(chapters) = self.chapter_tags {
            object.insert("Chapters".into(), chapters);
        }
    }
}

struct MediaPage<'a> {
    targets: PageTargets,
    cache: &'a mut MigrationImportCache,
    hierarchy: bool,
    total: usize,
}

impl MediaPage<'_> {
    async fn follow_up(
        &mut self,
        item: &Value,
        info: &MediaItemInfo,
        committed: CommittedItem,
        target: &mut MediaTarget<'_>,
        locks: &mut LockPlans,
        pending: &mut PendingHierarchy,
    ) -> AppResult<Option<ArtworkPlan>> {
        if let Some(id) = string_field(item, "Id") {
            self.cache
                .record_source_item_target(id, committed.outcome.write.version_id);
        }
        let outcome =
            committed.register(&mut target.context, &mut self.targets, locks, pending, info)?;
        let season = info
            .path
            .as_ref()
            .and_then(|path| self.targets.existing_by_path.get(path))
            .and_then(|(row, _)| row.season_id);
        let Some(owner) = locks.prepare(
            item,
            outcome,
            &mut target.context.hierarchy,
            target.library_id,
            season,
        )?
        else {
            return Ok(None);
        };
        ArtworkPlan::capture(target.state, owner, item)
            .await
            .map(Some)
    }

    async fn import_item(
        &mut self,
        target: &mut MediaTarget<'_>,
        progress: &mut MediaLibraryProgress<'_>,
        mut item: Value,
        index: usize,
        reporter: &mut ProgressReporter<'_>,
    ) -> bool {
        progress.collect_artwork(&mut reporter.progress);
        let mut info = MediaItemInfo::new(&item, target.mappings);
        let follow_up_hint = FollowUpHint::capture(&item);
        info.entity_id = info
            .path
            .as_ref()
            .and_then(|path| self.targets.existing_by_path.get(path))
            .map(|(row, _)| row.entity_id);
        let position = format!("（{} / {}）", index.min(self.total), self.total);
        reporter.progress.enter_phase(
            "metadata",
            Some(&info.name),
            Some(&info.item_type),
            format!("正在导入：{}{position}", info.name),
        );
        let result = if self.hierarchy {
            target
                .commit_folder(&mut item, &info, &self.targets, &self.cache.people)
                .await
        } else {
            target
                .commit_physical(
                    &mut item,
                    &info,
                    &self.targets,
                    &self.cache.people,
                    &mut reporter.pending_hierarchy,
                )
                .await
        };
        match result {
            Ok(ItemCommitOutcome::Committed(committed)) => {
                follow_up_hint.restore_into(&mut item);
                info.entity_id = Some(committed.outcome.write.entity_id);
                reporter.progress.imported += 1;
                reporter
                    .progress
                    .set_message(format!("已导入：{}{position}", info.name));
                let plan = self
                    .follow_up(
                        &item,
                        &info,
                        *committed,
                        target,
                        &mut progress.locks,
                        &mut reporter.pending_hierarchy,
                    )
                    .await;
                if !progress
                    .schedule(plan, info, &mut target.cancel_rx, &mut reporter.progress)
                    .await
                {
                    return false;
                }
            }
            Ok(ItemCommitOutcome::Skipped) => {
                reporter.progress.skipped += 1;
                reporter
                    .progress
                    .set_message(format!("未找到对应的本地媒体文件，已跳过：{}", info.name));
                progress.complete(&mut reporter.progress, &info, None);
            }
            Err(error) => {
                reporter
                    .progress
                    .set_message(format!("导入失败 {}：{error}", info.name));
                progress.complete(&mut reporter.progress, &info, Some(("metadata", &error)));
                reporter.pending_hierarchy.cleanup(&target.state.db).await;
            }
        }
        reporter.report_progress(false).await;
        true
    }
}

impl MediaLibraryProgress<'_> {
    // A successful send transfers the sole completion to record_artwork.
    async fn schedule(
        &mut self,
        plan: AppResult<Option<ArtworkPlan>>,
        info: MediaItemInfo,
        cancel: &mut ImportCancellation,
        progress: &mut MigrationProgress,
    ) -> bool {
        match plan {
            Ok(Some(plan)) => {
                let id = info.entity_id;
                match until_cancelled(cancel, self.artwork.send((plan, info))).await {
                    Some(Ok(())) => {
                        if let Some(id) = id {
                            self.locks.begin_artwork(id);
                        }
                    }
                    Some(Err((_, info))) => {
                        let error = AppError::InternalError("Artwork worker stopped".into());
                        self.complete(progress, &info, Some(("artwork", &error)));
                    }
                    None => return false,
                }
            }
            Ok(None) => self.complete(progress, &info, None),
            Err(error) => self.complete(progress, &info, Some(("artwork", &error))),
        }
        true
    }
}

async fn import_media_page(
    source: &SourceEmby,
    target: &mut MediaTarget<'_>,
    progress: &mut MediaLibraryProgress<'_>,
    import_cache: &mut MigrationImportCache,
    page: SourcePage,
    hierarchy: bool,
    reporter: &mut ProgressReporter<'_>,
) -> bool {
    let start = page.start;
    let page_len = page.items.len();
    let pass_total = page.pass_total();
    let page_started_at = Instant::now();
    let targets = match target.page_targets(&page, hierarchy).await {
        Ok(targets) => targets,
        Err(error) => {
            progress.failed = true;
            reporter
                .progress
                .record_library_failure("library", progress.library, &error);
            reporter.progress.enter_phase(
                "library",
                Some(&progress.library.name),
                Some("Library"),
                format!("批量查询媒体目标失败：{error}"),
            );
            reporter.report_progress(true).await;
            return false;
        }
    };
    // Only folders receiving metadata need cast lookups. Keep the full page
    // for progress accounting and source-to-target mappings.
    progress
        .prepare_page_people(
            source,
            &page,
            |item| {
                !hierarchy
                    || hierarchy_target(item, &target.context)
                        .is_some_and(|id| !targets.locked_hierarchy.contains_key(&id))
            },
            &mut import_cache.people,
            &mut target.cancel_rx,
            reporter,
        )
        .await;
    let mut batch = MediaPage {
        targets,
        cache: import_cache,
        hierarchy,
        total: pass_total,
    };
    for (offset, item) in page.items.into_iter().enumerate() {
        if is_cancelled(&target.cancel_rx)
            || !batch
                .import_item(
                    target,
                    progress,
                    item,
                    start.saturating_add(offset + 1),
                    reporter,
                )
                .await
        {
            return false;
        }
    }
    tracing::info!(
        library = %progress.library.name,
        hierarchy,
        start_index = start,
        item_count = page_len,
        elapsed_ms = page_started_at.elapsed().as_millis() as u64,
        "Emby import source page processed"
    );
    true
}

async fn finalize_hierarchy(
    source: &SourceEmby,
    target: &mut MediaTarget<'_>,
    progress: &mut MediaLibraryProgress<'_>,
    import_cache: &mut MigrationImportCache,
    cancel_rx: &mut ImportCancellation,
    reporter: &mut ProgressReporter<'_>,
) {
    let mut store = std::mem::take(&mut target.context.prefetched);
    if is_cancelled(cancel_rx) {
        return;
    }
    store.index = HierarchyIndex::default();
    let total = store.record_count();
    progress
        .budget
        .add_pass_estimate(&mut reporter.progress, total);
    let mut start = 0;
    while start < total && !is_cancelled(cancel_rx) {
        let page = match store.page(start).await {
            Ok(page) => page,
            Err(error) => {
                progress.failed = true;
                reporter
                    .progress
                    .record_library_failure("library", progress.library, error);
                reporter.report_progress(true).await;
                return;
            }
        };
        start += page.items.len();
        if !import_media_page(source, target, progress, import_cache, page, true, reporter).await {
            return;
        }
    }
}

pub(super) async fn import_media_library(
    context: ImportContext<'_>,
    source_library: &SourceLibrary,
    source_library_targets: &mut HashMap<String, i64>,
    import_cache: &mut MigrationImportCache,
    cancel_rx: &mut ImportCancellation,
    reporter: &mut ProgressReporter<'_>,
) {
    let ImportContext {
        state,
        source,
        source_server_id,
        mappings,
    } = context;
    let Some(mut target) = prepare_media_target(
        state,
        source_library,
        source_server_id,
        mappings,
        source_library_targets,
        cancel_rx,
        reporter,
    )
    .await
    else {
        return;
    };
    let library_id = target.library_id;
    let artwork_state = state.clone();
    let artwork_source = source.clone();
    let artwork_images = Arc::clone(&import_cache.imported_images);
    let artwork_cancellation = cancel_rx.clone();
    let artwork_server = Arc::<str>::from(source_server_id);
    let artwork = BoundedStreamPipeline::spawn(
        IMPORT_IMAGE_CONCURRENCY,
        ARTWORK_PIPELINE_BUFFER,
        move |(plan, info): (ArtworkPlan, MediaItemInfo)| {
            let server = Arc::clone(&artwork_server);
            let state = artwork_state.clone();
            let source = artwork_source.clone();
            let imported_images = Arc::clone(&artwork_images);
            let cancel_rx = artwork_cancellation.clone();
            async move {
                let result = plan
                    .import(&state, &source, &server, &imported_images, cancel_rx)
                    .await;
                (info, result)
            }
        },
    );

    let mut progress = MediaLibraryProgress {
        library: source_library,
        server_id: source_server_id,
        failed: false,
        budget: LibraryProgressBudget::new(),
        artwork,
        locks: LockPlans::default(),
    };
    let tvshows = source_library.collection_type == "tvshows";
    if tvshows {
        progress
            .prefetch_hierarchy(source, &mut target.context, cancel_rx, reporter)
            .await;
    }

    let mut pages = spawn_source_page_stream(
        source.clone(),
        source_library.item_id.clone(),
        source_library.name.clone(),
        "Movie,Episode,Video",
        cancel_rx.clone(),
    );
    while let Some(page) = progress.next_page(&mut pages, cancel_rx, reporter).await {
        if page.start == 0 {
            let estimate = page.expected_total.unwrap_or(page.items.len());
            progress
                .budget
                .add_pass_estimate(&mut reporter.progress, estimate);
        }
        if page.items.is_empty()
            || !import_media_page(
                source,
                &mut target,
                &mut progress,
                import_cache,
                page,
                false,
                reporter,
            )
            .await
        {
            break;
        }
    }
    drop(pages);
    if tvshows {
        finalize_hierarchy(
            source,
            &mut target,
            &mut progress,
            import_cache,
            cancel_rx,
            reporter,
        )
        .await;
    }

    progress.drain_artwork(cancel_rx, reporter).await;
    if let Err(error) = progress.artwork.join().await {
        progress.failed = true;
        reporter
            .progress
            .record_library_failure("artwork", source_library, &error);
    }
    if is_cancelled(cancel_rx) {
        return;
    }

    for (owner, error) in progress.locks.finish(state, cancel_rx).await {
        progress.failed = true;
        reporter.progress.record_library_failure(
            "metadata",
            source_library,
            format!("Cannot protect owner {owner}: {error}"),
        );
    }
    if is_cancelled(cancel_rx) {
        return;
    }
    progress.budget.finish(&mut reporter.progress);
    finish_media_library(
        source,
        source_library,
        library_id,
        progress.failed,
        cancel_rx,
        reporter,
    )
    .await;
}

async fn finish_media_library(
    source: &SourceEmby,
    source_library: &SourceLibrary,
    library_id: i64,
    mut library_failed: bool,
    cancel_rx: &mut ImportCancellation,
    reporter: &mut ProgressReporter<'_>,
) {
    let state = reporter.state;
    if !super::artwork::import_library_artwork_stage(
        state,
        source,
        source_library,
        library_id,
        &mut library_failed,
        cancel_rx,
        reporter,
    )
    .await
    {
        return;
    }

    reporter
        .finish_library(source_library, LibraryStage::Media, library_failed)
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn inaccessible_smb_library_redacts_credentials_in_failure_and_progress()
    -> Result<(), Box<dyn std::error::Error>> {
        let library = source_library(&json!({
            "Id": "tv", "Name": "TV", "Locations": ["smb://user:pass@host/share"]
        }))
        .ok_or("missing fixture value")?;
        let error = validate_import_roots(&library.locations)
            .await
            .err()
            .ok_or("accepted invalid SMB root")?;
        let mut progress = MigrationProgress::default();
        progress.record_library_failure("library", &library, &error);
        progress.set_message(format!("跳过媒体库 {}：{error}", library.name));
        for text in [&progress.message, &progress.summary.failures[0].error] {
            assert!(text.contains("smb://***@host/share"), "{text}");
            assert!(!text.contains("user:pass"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn metadata_and_collected_artwork_errors_keep_the_remapped_item_identity()
    -> Result<(), Box<dyn std::error::Error>> {
        let library =
            source_library(&json!({"Id": "tv", "Name": "TV"})).ok_or("missing fixture value")?;
        let mut media = MediaLibraryProgress {
            library: &library,
            server_id: "source",
            failed: false,
            budget: LibraryProgressBudget::new(),
            locks: LockPlans::default(),
            artwork: ArtworkPipeline::spawn(1, 1, |(_, info)| async move {
                (info, Err(AppError::BadGateway("corrupt image".into())))
            }),
        };
        let item = json!({
            "Type": "Episode", "Name": "Pilot token=private",
            "Path": "/source/ep.mkv?sign=signed"
        });
        let mappings = [PathMapping {
            from: "/source".into(),
            to: "/local".into(),
        }];
        let info = MediaItemInfo::new(&item, &mappings);
        let mut progress = MigrationProgress::default();
        let error = AppError::ValidationError("invalid metadata".into());
        media.complete(&mut progress, &info, Some(("metadata", &error)));
        let plan = ArtworkPlan::test_plan();
        let (_sender, mut cancel) = tokio::sync::watch::channel(None);
        assert!(
            media
                .schedule(Ok(Some(plan)), info, &mut cancel, &mut progress)
                .await
        );
        assert_eq!(progress.processed, 1);
        media.artwork.join().await?;
        media.collect_artwork(&mut progress);
        media.collect_artwork(&mut progress);
        assert_eq!(progress.processed, 2);

        assert!(media.failed);
        assert_eq!(progress.failed, 2);
        assert_eq!(progress.summary.failures.len(), 2);
        assert_eq!(progress.summary.failures[0].stage, "metadata");
        assert_eq!(progress.summary.failures[1].stage, "artwork");
        for failure in &progress.summary.failures {
            assert_eq!(failure.library_name.as_deref(), Some("TV"));
            assert_eq!(failure.item_name, "Pilot token=[REDACTED]");
            assert_eq!(failure.item_type.as_deref(), Some("Episode"));
            assert_eq!(
                failure.path.as_deref(),
                Some("/local/ep.mkv?sign=[REDACTED]")
            );
            assert!(!failure.error.is_empty());
        }
        Ok(())
    }
}
