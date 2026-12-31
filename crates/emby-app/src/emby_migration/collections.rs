use super::*;
use emby_db::repo::collections as collection_repo;

struct CollectionArtwork {
    item: Value,
    server_id: String,
    lock: bool,
    snapshot: AppResult<(ArtworkOwner, ArtworkPlan)>,
}

impl CollectionArtwork {
    async fn capture(
        state: &MigrationService,
        snapshot: Option<collection_repo::CollectionSnapshot>,
        item: &Value,
    ) -> AppResult<(ArtworkOwner, ArtworkPlan)> {
        let owner = ArtworkOwner::Collection(snapshot.ok_or(AppError::MissingObject)?);
        let plan = ArtworkPlan::capture(state, owner.clone(), item).await?;
        Ok((owner, plan))
    }

    async fn finish(
        self,
        state: &MigrationService,
        source: &SourceEmby,
        images: &ImportedImageCache,
        cancel_rx: ImportCancellation,
    ) -> AppResult<()> {
        let (owner, plan) = self.snapshot?;
        plan.import(state, source, &self.server_id, images, cancel_rx.clone())
            .await?;
        if self.lock && !is_cancelled(&cancel_rx) {
            let ArtworkOwner::Collection(snapshot) = owner else {
                return Err(AppError::MissingObject);
            };
            snapshot.adopt_lock(&state.db).await?;
        }
        Ok(())
    }
}

async fn next_collection_page(
    source: &SourceEmby,
    library: &SourceLibrary,
    tracker: &mut PageTracker,
) -> Result<(usize, SourcePage, PageDecision), String> {
    let start = tracker
        .next_start()
        .map_err(|error| format!("合集列表分页失败：{error}"))?;
    let page = source
        .collection_page(&library.item_id, start)
        .await
        .map_err(|error| {
            tracing::warn!(
                library = %library.name,
                start_index = start,
                %error,
                "Emby import could not read a collection page"
            );
            format!("合集列表读取失败：{error}")
        })?;
    let decision = tracker
        .record_page(&page.items, page.total)
        .map_err(|error| format!("合集列表分页异常：{error}"))?;
    Ok((start, page, decision))
}

async fn collection_members_for_import(
    source: &SourceEmby,
    source_id: &str,
    cache: &mut MigrationImportCache,
) -> AppResult<(Vec<SourceMediaDescriptor>, usize)> {
    let members = source.collection_members(source_id).await?;
    let descriptors: Vec<_> = members
        .iter()
        .filter_map(SourceMediaDescriptor::from_value)
        .collect();
    let unmatched = members.len() - descriptors.len();
    ensure_series_providers(source, &descriptors, &mut cache.series_provider_ids).await?;
    Ok((descriptors, unmatched))
}

#[allow(clippy::too_many_arguments)]
async fn import_single_collection(
    source_library: &SourceLibrary,
    source: &SourceEmby,
    source_collection: Value,
    source_server_id: &str,
    mappings: &[PathMapping],
    source_library_targets: &HashMap<String, i64>,
    import_cache: &mut MigrationImportCache,
    budget: &mut LibraryProgressBudget,
    library_failed: &mut bool,
    page_artwork: &mut Vec<CollectionArtwork>,
    cancel_rx: &mut ImportCancellation,
    reporter: &mut ProgressReporter<'_>,
) -> bool {
    let state = reporter.state;
    let name = string_field(&source_collection, "Name").unwrap_or_else(|| "未命名合集".into());
    let Some(source_id) = string_field(&source_collection, "Id") else {
        reporter.progress.record_collection_failure(
            "collection",
            source_library,
            &name,
            "BoxSet",
            "合集缺少源 ID",
        );
        *library_failed = true;
        budget.record_item_processed(&mut reporter.progress);
        reporter.progress.enter_phase(
            "collection",
            Some(&name),
            Some("BoxSet"),
            format!("合集 {name} 缺少源 ID，已跳过"),
        );
        reporter.report_progress(false).await;
        return true;
    };
    reporter.progress.enter_phase(
        "collection",
        Some(&name),
        Some("BoxSet"),
        format!("正在导入合集：{name}"),
    );
    reporter.report_progress(false).await;

    let result = async {
        let members = collection_members_for_import(source, &source_id, import_cache);
        let Some((descriptors, mut unmatched)) =
            until_cancelled(cancel_rx, members).await.transpose()?
        else {
            return Ok(None);
        };
        let resolved = resolve_media_batch(
            state,
            source_server_id,
            &descriptors,
            mappings,
            &import_cache.source_item_targets,
            source_library_targets,
            &import_cache.series_provider_ids,
        )
        .await?;
        let mut member_refs = Vec::with_capacity(resolved.len());
        for maybe_ref in resolved {
            match maybe_ref {
                Some(r) => member_refs.push(r),
                None => unmatched += 1,
            }
        }
        let provider_ids = source_collection
            .get("ProviderIds")
            .cloned()
            .unwrap_or_else(|| json!({}));
        let is_locked = source_lock(&source_collection)? == Some(true);
        if is_cancelled(cancel_rx) {
            return Ok(None);
        }
        let replace_existing_members = unmatched == 0;
        let outcome = collection_repo::upsert_imported_checked(
            &state.db,
            source_server_id,
            &source_id,
            &name,
            string_field(&source_collection, "Overview").as_deref(),
            &provider_ids,
            false, // Only the completion step can establish a source lock.
            &member_refs,
            replace_existing_members,
        )
        .await?;
        Ok::<_, AppError>(Some((outcome, unmatched, is_locked)))
    }
    .await;

    match result {
        Ok(None) => return !is_cancelled(cancel_rx),
        Ok(Some((result, unmatched, is_locked))) => {
            let collection_repo::CollectionImport {
                outcome,
                snapshot,
                unresolved_after_lock,
            } = result;
            let lock = is_locked && unmatched == 0 && unresolved_after_lock == 0;
            let unmatched = unmatched + unresolved_after_lock;
            match outcome {
                emby_db::repo::collections::CollectionUpsertOutcome::Created {
                    member_count,
                    deferred_count,
                    ..
                }
                | emby_db::repo::collections::CollectionUpsertOutcome::Replaced {
                    member_count,
                    deferred_count,
                    ..
                } => {
                    reporter.progress.imported += 1;
                    reporter.progress.summary.collections.imported += 1;
                    if deferred_count > 0 {
                        reporter.progress.summary.collections.deferred += 1;
                    }
                    reporter.progress.set_message(if unmatched == 0 {
                        format!("已导入合集：{name}（{member_count} 部）")
                    } else {
                        format!("已导入合集：{name}（{member_count} 部，{unmatched} 部未匹配）")
                    });
                    page_artwork.push(CollectionArtwork {
                        snapshot: CollectionArtwork::capture(state, snapshot, &source_collection)
                            .await,
                        item: source_collection,
                        server_id: source_server_id.into(),
                        lock,
                    });
                }
                emby_db::repo::collections::CollectionUpsertOutcome::PreservedIncomplete {
                    ..
                } => {
                    reporter.progress.skipped += 1;
                    reporter.progress.summary.collections.skipped += 1;
                    reporter
                        .progress
                        .set_message(format!("合集 {name} 存在未解析成员，已保留现有成员"));
                    page_artwork.push(CollectionArtwork {
                        snapshot: CollectionArtwork::capture(state, snapshot, &source_collection)
                            .await,
                        item: source_collection,
                        server_id: source_server_id.into(),
                        lock: false,
                    });
                }
                collection_repo::CollectionUpsertOutcome::PreservedLocked { .. } => {
                    reporter.progress.skipped += 1;
                    reporter.progress.summary.collections.skipped += 1;
                    budget.record_item_processed(&mut reporter.progress);
                    reporter
                        .progress
                        .set_message(format!("合集 {name} 已锁定，保留本地内容"));
                }
                emby_db::repo::collections::CollectionUpsertOutcome::PreservedManaged {
                    ..
                } => {
                    reporter.progress.skipped += 1;
                    reporter.progress.summary.collections.skipped += 1;
                    budget.record_item_processed(&mut reporter.progress);
                    reporter
                        .progress
                        .set_message(format!("合集 {name} 已由智能编排接管，已跳过覆盖"));
                }
            }
        }
        Err(error) => {
            reporter.progress.record_collection_failure(
                "collection",
                source_library,
                &name,
                "BoxSet",
                &error,
            );
            *library_failed = true;
            budget.record_item_processed(&mut reporter.progress);
            reporter
                .progress
                .set_message(format!("合集 {name} 导入失败：{error}"));
            tracing::warn!(collection = %name, %error, "Emby collection import failed");
        }
    }
    reporter.report_progress(false).await;
    true
}

#[allow(clippy::too_many_arguments)]
async fn import_collection_page_artwork(
    source_library: &SourceLibrary,
    source: &SourceEmby,
    page_artwork: Vec<CollectionArtwork>,
    imported_images: &Arc<ImportedImageCache>,
    pass_total: usize,
    collection_artwork_done: &mut usize,
    budget: &mut LibraryProgressBudget,
    library_failed: &mut bool,
    cancel_rx: &mut ImportCancellation,
    reporter: &mut ProgressReporter<'_>,
) {
    let state = reporter.state;
    let artwork_results = futures_util::stream::iter(page_artwork.into_iter().map(|task| {
        let state = state.clone();
        let source = source.clone();
        let imported_images = Arc::clone(imported_images);
        let cancel_rx = cancel_rx.clone();
        let name = string_field(&task.item, "Name").unwrap_or_else(|| "未命名合集".into());
        async move {
            let result = task
                .finish(&state, &source, &imported_images, cancel_rx)
                .await;
            (name, result)
        }
    }))
    .buffer_unordered(IMPORT_IMAGE_CONCURRENCY);
    tokio::pin!(artwork_results);
    while let Some((name, result)) = artwork_results.next().await {
        if is_cancelled(cancel_rx) {
            continue;
        }
        *collection_artwork_done += 1;
        budget.record_item_processed(&mut reporter.progress);
        let msg = if let Err(error) = result {
            reporter.progress.record_collection_failure(
                "artwork",
                source_library,
                &name,
                "Collection",
                &error,
            );
            *library_failed = true;
            tracing::warn!(collection = %name, %error, "Emby import could not import collection artwork");
            format!(
                "合集图片导入失败 {name}（{} / {pass_total}）：{error}",
                (*collection_artwork_done).min(pass_total)
            )
        } else {
            format_collection_artwork_progress(&name, *collection_artwork_done, pass_total)
        };
        reporter
            .progress
            .enter_phase("artwork", Some(&name), Some("CollectionImage"), msg);
        reporter.report_progress(false).await;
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
    let ImportContext {
        state,
        source,
        source_server_id,
        mappings,
    } = context;
    reporter.progress.enter_phase(
        "collection",
        Some(&source_library.name),
        Some("CollectionLibrary"),
        format!("正在读取合集：{}", source_library.name),
    );
    reporter.report_progress(true).await;

    let mut tracker = PageTracker::new(format!("collection library {}", source_library.name));
    let mut total_added = false;
    let mut library_failed = false;
    let mut budget = LibraryProgressBudget::new();
    let mut collection_artwork_done = 0usize;

    loop {
        if is_cancelled(cancel_rx) {
            return;
        }
        let fetch = next_collection_page(source, source_library, &mut tracker);
        let Some(result) = until_cancelled(cancel_rx, fetch).await else {
            return;
        };
        let (start, page, decision) = match result {
            Ok(page) => page,
            Err(message) => {
                reporter.progress.record_collection_failure(
                    "collection",
                    source_library,
                    &source_library.name,
                    "CollectionLibrary",
                    &message,
                );
                library_failed = true;
                reporter.progress.set_message(message);
                reporter.report_progress(true).await;
                break;
            }
        };
        if !total_added {
            let est = tracker.expected_total().unwrap_or(page.items.len());
            budget.add_pass_estimate(&mut reporter.progress, est);
            total_added = true;
        }
        if page.items.is_empty() {
            break;
        }
        let page_len = page.items.len();
        let pass_total = tracker
            .expected_total()
            .unwrap_or(start.saturating_add(page_len))
            .max(start.saturating_add(page_len));
        let mut page_artwork = Vec::with_capacity(page_len);
        for source_collection in page.items {
            if is_cancelled(cancel_rx)
                || !import_single_collection(
                    source_library,
                    source,
                    source_collection,
                    source_server_id,
                    mappings,
                    source_library_targets,
                    import_cache,
                    &mut budget,
                    &mut library_failed,
                    &mut page_artwork,
                    cancel_rx,
                    reporter,
                )
                .await
            {
                return;
            }
        }

        import_collection_page_artwork(
            source_library,
            source,
            page_artwork,
            &import_cache.imported_images,
            pass_total,
            &mut collection_artwork_done,
            &mut budget,
            &mut library_failed,
            cancel_rx,
            reporter,
        )
        .await;

        if is_cancelled(cancel_rx) {
            return;
        }
        if matches!(decision, PageDecision::Done) {
            break;
        }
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
                &mut library_failed,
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
            library_failed = true;
            tracing::warn!(
                library = %source_library.name,
                %error,
                "Emby import could not resolve system boxsets library for artwork"
            );
            reporter.report_progress(true).await;
        }
    }

    budget.finish(&mut reporter.progress);
    reporter
        .finish_library(source_library, LibraryStage::Collections, library_failed)
        .await;
}
