use super::*;
use emby_db::repo::collections::{self as collection_repo, CollectionUpsertOutcome};

// The plan already owns the checked collection snapshot. Keep it through lock
// adoption without cloning the owner or retaining the original source record.
struct CollectionArtwork {
    name: String,
    plan: AppResult<ArtworkPlan>,
    adopt_lock: bool,
}

impl CollectionArtwork {
    async fn finish(
        self,
        context: ImportContext<'_>,
        images: &ImportedImageCache,
        cancel: ImportCancellation,
    ) -> (String, AppResult<()>) {
        let result = async {
            let plan = self.plan?;
            plan.import(
                context.state,
                context.source,
                context.source_server_id,
                images,
                cancel.clone(),
            )
            .await?;
            if self.adopt_lock && !is_cancelled(&cancel) {
                plan.adopt_collection_lock(context.state).await?;
            }
            Ok(())
        }
        .await;
        (self.name, result)
    }
}

struct CollectionCommit {
    result: collection_repo::CollectionImport,
    unmatched: usize,
    lock: bool,
}

async fn commit_collection(
    resolver: &mut ResolverContext<'_>,
    item: &Value,
    name: &str,
    cancel: &mut ImportCancellation,
) -> AppResult<Option<CollectionCommit>> {
    let ImportContext {
        state,
        source,
        source_server_id,
        ..
    } = resolver.context;
    let id =
        string_field(item, "Id").ok_or_else(|| AppError::BadGateway("合集缺少源 ID".into()))?;
    let lock = source_lock(item)? == Some(true);
    let Some(members) = until_cancelled(cancel, source.collection_members(&id))
        .await
        .transpose()?
    else {
        return Ok(None);
    };
    let Some((refs, unmatched)) = resolver
        .container_refs(&members.descriptors, members.malformed, cancel)
        .await?
    else {
        return Ok(None);
    };
    let providers = item
        .get("ProviderIds")
        .cloned()
        .unwrap_or_else(|| json!({}));
    if is_cancelled(cancel) {
        return Ok(None);
    }
    let result = collection_repo::upsert_imported_checked(
        &state.db,
        source_server_id,
        &id,
        name,
        string_field(item, "Overview").as_deref(),
        &providers,
        false,
        &refs,
        unmatched == 0,
    )
    .await?;
    let unmatched = unmatched + result.unresolved_after_lock;
    Ok(Some(CollectionCommit {
        result,
        unmatched,
        lock: lock && unmatched == 0,
    }))
}

impl CollectionCommit {
    async fn follow_up(
        self,
        state: &MigrationService,
        name: String,
        item: &Value,
        progress: &mut MigrationProgress,
    ) -> Option<CollectionArtwork> {
        let unmatched = self.unmatched;
        let adopt_lock = match self.result.outcome {
            CollectionUpsertOutcome::Created {
                member_count,
                deferred_count,
                ..
            }
            | CollectionUpsertOutcome::Replaced {
                member_count,
                deferred_count,
                ..
            } => {
                progress.imported += 1;
                progress.summary.collections.imported += 1;
                if deferred_count > 0 {
                    progress.summary.collections.deferred += 1;
                }
                progress.set_message(if unmatched == 0 {
                    format!("已导入合集：{name}（{member_count} 部）")
                } else {
                    format!("已导入合集：{name}（{member_count} 部，{unmatched} 部未匹配）")
                });
                self.lock
            }
            CollectionUpsertOutcome::PreservedLocked { .. } => {
                Self::skip(progress, format!("合集 {name} 已锁定，保留本地内容"));
                return None;
            }
            CollectionUpsertOutcome::PreservedManaged { .. } => {
                Self::skip(
                    progress,
                    format!("合集 {name} 已由智能编排接管，已跳过覆盖"),
                );
                return None;
            }
            CollectionUpsertOutcome::PreservedIncomplete { .. } => {
                Self::skip(
                    progress,
                    format!("合集 {name} 存在未解析成员，已保留现有成员"),
                );
                false
            }
        };
        let plan = match self.result.snapshot {
            Some(snapshot) => {
                ArtworkPlan::capture(state, ArtworkOwner::Collection(snapshot), item).await
            }
            None => Err(AppError::MissingObject),
        };
        Some(CollectionArtwork {
            name,
            plan,
            adopt_lock,
        })
    }

    fn skip(progress: &mut MigrationProgress, message: String) {
        progress.skipped += 1;
        progress.summary.collections.skipped += 1;
        progress.set_message(message);
    }
}

struct CollectionProgress<'a> {
    library: &'a SourceLibrary,
    budget: LibraryProgressBudget,
    failed: bool,
    artwork_done: usize,
}

impl CollectionProgress<'_> {
    fn complete(&mut self, progress: &mut MigrationProgress) {
        self.budget.record_item_processed(progress);
    }

    async fn import_item(
        &mut self,
        resolver: &mut ResolverContext<'_>,
        item: Value,
        artwork: &mut Vec<CollectionArtwork>,
        cancel: &mut ImportCancellation,
        reporter: &mut ProgressReporter<'_>,
    ) -> bool {
        let name = string_field(&item, "Name").unwrap_or_else(|| "未命名合集".into());
        reporter.progress.enter_phase(
            "collection",
            Some(&name),
            Some("BoxSet"),
            format!("正在导入合集：{name}"),
        );
        reporter.report_progress(false).await;
        match commit_collection(resolver, &item, &name, cancel).await {
            Ok(None) => return false,
            Ok(Some(commit)) => {
                if let Some(task) = commit
                    .follow_up(resolver.context.state, name, &item, &mut reporter.progress)
                    .await
                {
                    artwork.push(task);
                } else {
                    self.complete(&mut reporter.progress);
                }
            }
            Err(error) => {
                self.failed = true;
                reporter.progress.record_collection_failure(
                    "collection",
                    self.library,
                    &name,
                    "BoxSet",
                    &error,
                );
                reporter
                    .progress
                    .set_message(format!("合集 {name} 导入失败：{error}"));
                self.complete(&mut reporter.progress);
                tracing::warn!(collection = %name, %error, "Emby collection import failed");
            }
        }
        reporter.report_progress(false).await;
        true
    }

    async fn finish_artwork(
        &mut self,
        context: ImportContext<'_>,
        tasks: Vec<CollectionArtwork>,
        images: &ImportedImageCache,
        total: usize,
        cancel: &ImportCancellation,
        reporter: &mut ProgressReporter<'_>,
    ) {
        let results = futures_util::stream::iter(
            tasks
                .into_iter()
                .map(|task| task.finish(context, images, cancel.clone())),
        )
        .buffer_unordered(IMPORT_IMAGE_CONCURRENCY);
        tokio::pin!(results);
        while let Some((name, result)) = results.next().await {
            if is_cancelled(cancel) {
                continue;
            }
            self.artwork_done += 1;
            self.complete(&mut reporter.progress);
            let msg = if let Err(error) = result {
                self.failed = true;
                reporter.progress.record_collection_failure(
                    "artwork",
                    self.library,
                    &name,
                    "Collection",
                    &error,
                );
                tracing::warn!(collection = %name, %error, "Emby collection artwork failed");
                format!(
                    "合集图片导入失败 {name}（{} / {total}）：{error}",
                    self.artwork_done.min(total)
                )
            } else {
                format_collection_artwork_progress(&name, self.artwork_done, total)
            };
            reporter
                .progress
                .enter_phase("artwork", Some(&name), Some("CollectionImage"), msg);
            reporter.report_progress(false).await;
        }
    }
}

pub(super) async fn import_collection_library(
    context: ImportContext<'_>,
    source_library: &SourceLibrary,
    source_library_targets: &HashMap<String, i64>,
    import_cache: &mut MigrationImportCache,
    cancel_rx: &mut ImportCancellation,
    reporter: &mut ProgressReporter<'_>,
) {
    let ImportContext { state, source, .. } = context;
    let images = Arc::clone(&import_cache.imported_images);
    let mut resolver = ResolverContext::new(context, source_library_targets, import_cache);
    reporter.progress.enter_phase(
        "collection",
        Some(&source_library.name),
        Some("CollectionLibrary"),
        format!("正在读取合集：{}", source_library.name),
    );
    reporter.report_progress(true).await;
    let mut cursor = SourcePageCursor::new(format!("collection library {}", source_library.name));
    let mut progress = CollectionProgress {
        library: source_library,
        failed: false,
        budget: LibraryProgressBudget::new(),
        artwork_done: 0,
    };
    loop {
        let fetch = cursor.next(|start| source.collection_page(&source_library.item_id, start));
        let page = match until_cancelled(cancel_rx, fetch).await {
            None => return,
            Some(Ok(None)) => break,
            Some(Ok(Some(page))) => page,
            Some(Err(error)) => {
                let message = format!("合集列表读取失败：{error}");
                reporter.progress.record_collection_failure(
                    "collection",
                    source_library,
                    &source_library.name,
                    "CollectionLibrary",
                    &message,
                );
                progress.failed = true;
                reporter.progress.set_message(message);
                reporter.report_progress(true).await;
                break;
            }
        };
        if page.start == 0 {
            progress.budget.add_pass_estimate(
                &mut reporter.progress,
                page.expected_total.unwrap_or(page.items.len()),
            );
        }
        let total = page.pass_total();
        let mut tasks = Vec::with_capacity(page.items.len());
        for item in page.items {
            if is_cancelled(cancel_rx)
                || !progress
                    .import_item(&mut resolver, item, &mut tasks, cancel_rx, reporter)
                    .await
            {
                return;
            }
        }
        progress
            .finish_artwork(context, tasks, &images, total, cancel_rx, reporter)
            .await;
    }
    if is_cancelled(cancel_rx) {
        return;
    }
    let ensure_result = emby_db::repo::libraries::ensure_system_boxsets_library(&state.db).await;
    if is_cancelled(cancel_rx) {
        return;
    }
    match ensure_result {
        Ok((Some(boxsets_lib), _)) => {
            if !super::artwork::import_library_artwork_stage(
                state,
                source,
                source_library,
                boxsets_lib.id,
                &mut progress.failed,
                cancel_rx,
                reporter,
            )
            .await
            {
                return;
            }
        }
        Ok((None, _)) => {}
        Err(error) => {
            reporter
                .progress
                .record_library_failure("artwork", source_library, &error);
            progress.failed = true;
            tracing::warn!(
                library = %source_library.name,
                %error,
                "Emby import could not resolve system boxsets library for artwork"
            );
            reporter.report_progress(true).await;
        }
    }

    progress.budget.finish(&mut reporter.progress);
    reporter
        .finish_library(source_library, LibraryStage::Collections, progress.failed)
        .await;
}
