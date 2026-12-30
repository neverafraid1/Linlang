use super::*;

#[derive(Clone, Copy)]
pub(super) struct ImportContext<'a> {
    pub(super) state: &'a MigrationService,
    pub(super) source: &'a SourceEmby,
    pub(super) source_server_id: &'a str,
    pub(super) mappings: &'a [PathMapping],
}

pub fn is_cancelled(cancel_rx: &ImportCancellation) -> bool {
    cancel_rx.borrow().is_some()
}

pub async fn wait_cancelled(cancel_rx: &mut ImportCancellation) {
    if cancel_rx.wait_for(Option::is_some).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Race an upstream operation against cancellation, including a reason sent
/// before the operation started. Dropping the losing future stops its I/O.
pub async fn until_cancelled<T>(
    cancel_rx: &mut ImportCancellation,
    work: impl Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        _ = wait_cancelled(cancel_rx) => None,
        value = work => Some(value),
    }
}

/// Terminal outcome returned by the Emby migration worker to the supervisor.
/// The worker never persists or broadcasts a terminal (`Done=true`) state
/// directly; the supervisor always invalidates caches BEFORE settling DB and
/// WebSocket state.
pub(super) enum WorkerOutcome {
    Terminal(Box<MigrationProgress>),
    Fatal(String),
    AlreadySettled,
}

async fn prepare_cancelled(
    reporter: &mut ProgressReporter<'_>,
    reason: CancelReason,
) -> WorkerOutcome {
    let state = reporter.state;
    reporter.pending_hierarchy.cleanup(&state.db).await;
    reporter.progress.cancel(reason);
    WorkerOutcome::Terminal(Box::new(std::mem::take(&mut reporter.progress)))
}

async fn begin_import_job(
    state: &MigrationService,
    job_id: Uuid,
    cancel_rx: &ImportCancellation,
    reporter: &mut ProgressReporter<'_>,
) -> Result<(), WorkerOutcome> {
    let initial_reason = *cancel_rx.borrow();
    if let Some(reason) = initial_reason {
        return Err(prepare_cancelled(reporter, reason).await);
    }
    let started = import_jobs::mark_running(&state.db, job_id).await;
    let start_reason = *cancel_rx.borrow();
    if let Some(reason) = start_reason {
        return Err(prepare_cancelled(reporter, reason).await);
    }
    match started {
        Ok(true) => {}
        Ok(false) => {
            tracing::info!(%job_id, "Emby import job is no longer queued; skipping start");
            return Err(WorkerOutcome::AlreadySettled);
        }
        Err(error) => {
            tracing::error!(%job_id, %error, "Cannot mark Emby import job as running");
            return Err(WorkerOutcome::Fatal("无法启动后台导入任务".into()));
        }
    }
    state.broadcast_admin_ws(crate::runtime::WsMessage {
        message_type: "EmbyMigrationProgress".into(),
        data: json!({
            "JobId": job_id,
            "State": "Running",
            "Done": false,
        }),
        message_id: Uuid::new_v4().to_string(),
    });
    Ok(())
}

pub(super) async fn run_import_job(
    state: MigrationService,
    source: SourceEmby,
    request: MigrationRequest,
    mappings: Vec<PathMapping>,
    job_id: Uuid,
    mut cancel_rx: ImportCancellation,
) -> WorkerOutcome {
    let mut reporter = ProgressReporter::new(&state, job_id);
    if let Err(outcome) = begin_import_job(&state, job_id, &cancel_rx, &mut reporter).await {
        return outcome;
    }

    // The registry sends both shutdown and user cancellation to this run.
    // Race upstream waits at their call sites so cancellation cannot drop an
    // in-flight database mutation or its final status write.
    execute_import_job(
        &state,
        &source,
        &request,
        &mappings,
        &mut cancel_rx,
        &mut reporter,
    )
    .await;

    if reporter.already_settled {
        return WorkerOutcome::AlreadySettled;
    }
    if reporter.progress.done {
        return WorkerOutcome::Terminal(Box::new(reporter.progress));
    }
    let cancel_reason = *cancel_rx.borrow();
    if let Some(reason) = cancel_reason {
        return prepare_cancelled(&mut reporter, reason).await;
    }
    let error = "后台导入任务意外结束";
    tracing::error!(%job_id, error, "Emby import job ended without completion progress");
    WorkerOutcome::Fatal(error.into())
}

async fn import_preview(
    source: &SourceEmby,
    request: &MigrationRequest,
    cancel_rx: &mut ImportCancellation,
    reporter: &mut ProgressReporter<'_>,
) -> Option<MigrationPreview> {
    let preview_result = until_cancelled(cancel_rx, source.preview()).await?;
    let source_preview = match preview_result {
        Ok(preview) => preview,
        Err(error) => {
            tracing::warn!(error = %error, "Emby import could not reconnect to source server");
            reporter.fail(error.to_string());
            return None;
        }
    };
    let own_id = &reporter.state.server_id;
    if let Err(error) = reject_self_source_server(&source_preview.server_id, own_id) {
        reporter.fail(error.to_string());
        return None;
    }
    if let Some(expected) = request
        .expected_server_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && !source_preview.server_id.eq_ignore_ascii_case(expected)
    {
        reporter.fail("源 Emby 服务器身份与预览时不一致，请重新连接并核对映射后再导入");
        return None;
    }
    Some(source_preview)
}

struct PreparedImportJob<'a> {
    media_libraries: Vec<&'a SourceLibrary>,
    collection_libraries: Vec<&'a SourceLibrary>,
    selected_users: Vec<&'a SourceUser>,
    user_mapping_by_source: HashMap<String, Option<Uuid>>,
    extra_user_stages: usize,
    source_library_targets: HashMap<String, i64>,
}

async fn validate_import_job_selection<'a>(
    state: &MigrationService,
    source_preview: &'a MigrationPreview,
    request: &MigrationRequest,
    reporter: &mut ProgressReporter<'_>,
) -> Option<(
    Vec<&'a SourceLibrary>,
    Vec<&'a SourceUser>,
    HashMap<String, Option<Uuid>>,
)> {
    let selected_libraries = select_libraries(source_preview, request);
    let selected_users = select_users(source_preview, request);
    if let Err(error) = validate_selection(
        source_preview,
        request,
        &selected_libraries,
        &selected_users,
    ) {
        tracing::warn!(error = %error, "Emby import source selection is no longer valid");
        reporter.fail(error.to_string());
        return None;
    }
    let user_mapping_by_source: HashMap<String, Option<Uuid>> = request
        .user_mappings
        .iter()
        .map(|m| (m.source_user_id.trim().to_owned(), m.target_user_id))
        .collect();
    let selected_source_user_ids: Vec<String> =
        selected_users.iter().map(|u| u.id.clone()).collect();
    if let Err(error) = validate_effective_user_targets(
        &state.db,
        &source_preview.server_id,
        &selected_source_user_ids,
        &user_mapping_by_source,
    )
    .await
    {
        tracing::warn!(error = %error, "Emby import effective user target collision");
        reporter.fail(error.to_string());
        return None;
    }
    Some((selected_libraries, selected_users, user_mapping_by_source))
}

async fn prepare_import_job<'a>(
    state: &MigrationService,
    source_preview: &'a MigrationPreview,
    request: &MigrationRequest,
    reporter: &mut ProgressReporter<'_>,
) -> Option<PreparedImportJob<'a>> {
    let (selected_libraries, selected_users, user_mapping_by_source) =
        validate_import_job_selection(state, source_preview, request, reporter).await?;

    let extra_user_stages = UserSyncStage::enabled(request).count();
    let display_libraries: Vec<_> = selected_libraries
        .iter()
        .map(|library| {
            (
                &library.id,
                sanitized_display(&library.name, MAX_LABEL_CHARS),
                sanitized_display(&library.collection_type, MAX_LABEL_CHARS),
            )
        })
        .collect();
    let tracked_libraries: Vec<_> = display_libraries
        .iter()
        .map(|(id, name, collection_type)| import_jobs::ImportLibrary {
            source_library_id: id,
            name,
            collection_type,
        })
        .collect();
    let job_id = reporter.job_id;
    if let Err(error) = import_jobs::register_libraries(&state.db, job_id, &tracked_libraries).await
    {
        tracing::error!(%job_id, %error, "Cannot register Emby import library status");
        reporter.fail("无法记录导入媒体库状态");
        return None;
    }
    reporter.progress.total =
        selected_libraries.len() + selected_users.len() * (1 + extra_user_stages);

    let (collection_libraries, media_libraries): (Vec<_>, Vec<_>) = selected_libraries
        .into_iter()
        .partition(|library| library.collection_type == "boxsets");

    let source_library_targets = match imported_library_id_map(state, &source_preview.server_id)
        .await
    {
        Ok(map) => map,
        Err(error) => {
            tracing::warn!(error = %error, "Emby import could not load existing library mappings");
            reporter.fail(error.to_string());
            return None;
        }
    };

    Some(PreparedImportJob {
        media_libraries,
        collection_libraries,
        selected_users,
        user_mapping_by_source,
        extra_user_stages,
        source_library_targets,
    })
}

fn finish_import_job(cancel_rx: &ImportCancellation, reporter: &mut ProgressReporter<'_>) {
    if is_cancelled(cancel_rx) {
        return;
    }
    reporter.progress.phase = "complete".into();
    reporter.progress.current_name = None;
    reporter.progress.current_type = None;
    reporter.progress.done = true;
    reporter.progress.set_message(format!(
        "导入完成：成功 {}，跳过 {}，失败 {}",
        reporter.progress.imported, reporter.progress.skipped, reporter.progress.failed
    ));
    if reporter.progress.failed > 0 {
        tracing::warn!(
            imported = reporter.progress.imported,
            skipped = reporter.progress.skipped,
            failed = reporter.progress.failed,
            "Emby import completed with failures"
        );
    }
}

async fn execute_import_job(
    state: &MigrationService,
    source: &SourceEmby,
    request: &MigrationRequest,
    mappings: &[PathMapping],
    cancel_rx: &mut ImportCancellation,
    reporter: &mut ProgressReporter<'_>,
) {
    reporter.report_progress(true).await;
    if reporter.is_stopped() {
        return;
    }

    let Some(source_preview) = import_preview(source, request, cancel_rx, reporter).await else {
        return;
    };
    let Some(mut prepared) = prepare_import_job(state, &source_preview, request, reporter).await
    else {
        return;
    };
    let context = ImportContext {
        state,
        source,
        source_server_id: &source_preview.server_id,
        mappings,
    };
    let mut import_cache = MigrationImportCache::default();

    // Media must precede collections so membership can be resolved. Both
    // stages have exactly the same admission and terminal-state checks.
    for library in prepared
        .media_libraries
        .into_iter()
        .chain(prepared.collection_libraries)
    {
        if is_cancelled(cancel_rx) || !reporter.begin_library(library).await {
            return;
        }
        if library.collection_type == "boxsets" {
            import_collection_library(
                context,
                library,
                &prepared.source_library_targets,
                &mut import_cache,
                cancel_rx,
                reporter,
            )
            .await;
        } else {
            import_media_library(
                context,
                library,
                &mut prepared.source_library_targets,
                &mut import_cache,
                cancel_rx,
                reporter,
            )
            .await;
        }
        if reporter.is_stopped() {
            return;
        }
    }

    if is_cancelled(cancel_rx) {
        return;
    }
    let resolved_users = import_users_stage(
        state,
        source,
        &prepared.selected_users,
        &source_preview.server_id,
        &prepared.source_library_targets,
        &prepared.user_mapping_by_source,
        prepared.extra_user_stages,
        cancel_rx,
        reporter,
    )
    .await;
    if is_cancelled(cancel_rx) {
        return;
    }

    if !resolved_users.is_empty() {
        run_user_sync_stages(
            state,
            source,
            request,
            &resolved_users,
            &source_preview.server_id,
            mappings,
            &prepared.source_library_targets,
            &mut import_cache,
            cancel_rx,
            reporter,
        )
        .await;
        if is_cancelled(cancel_rx) {
            return;
        }
    }

    finish_import_job(cancel_rx, reporter);
}
