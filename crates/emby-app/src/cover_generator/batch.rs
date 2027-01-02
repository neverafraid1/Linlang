use super::*;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BatchGenerateParams {
    pub target_keys: Option<Vec<String>>,
    pub force: bool,
}

#[derive(Clone, Copy)]
enum BatchProgressScope<'a> {
    None,
    Key(&'a str),
    Run(&'a emby_db::repo::tasks::ClaimedTaskRun),
}

impl BatchProgressScope<'_> {
    fn is_tracked(self) -> bool {
        !matches!(self, Self::None)
    }

    async fn set_progress(self, db: &emby_db::PgPool, pct: f32) -> AppResult<()> {
        match self {
            Self::None => Ok(()),
            Self::Key(key) => {
                emby_db::repo::tasks::set_progress_by_key(db, key, pct).await?;
                Ok(())
            }
            Self::Run(run) => {
                emby_db::repo::tasks::set_progress_for_run(db, run, pct).await?;
                Ok(())
            }
        }
    }
}

pub async fn generate_batch_covers(
    state: &ImageStore,
    target_keys: Option<Vec<String>>,
    force: bool,
    cancel_rx: Option<watch::Receiver<bool>>,
    task_key: Option<&str>,
) -> AppResult<BatchGenerateOutcome> {
    let scope = task_key.map_or(BatchProgressScope::None, BatchProgressScope::Key);
    generate_batch_covers_scoped(
        state,
        BatchGenerateParams { target_keys, force },
        scope,
        cancel_rx,
    )
    .await
}

pub async fn generate_batch_covers_for_run(
    state: &ImageStore,
    params: BatchGenerateParams,
    task_run: Option<&emby_db::repo::tasks::ClaimedTaskRun>,
    cancel_rx: Option<tokio::sync::watch::Receiver<bool>>,
) -> AppResult<BatchGenerateOutcome> {
    let scope = task_run.map_or(BatchProgressScope::None, BatchProgressScope::Run);
    generate_batch_covers_scoped(state, params, scope, cancel_rx).await
}

async fn generate_batch_covers_scoped(
    state: &ImageStore,
    params: BatchGenerateParams,
    task_scope: BatchProgressScope<'_>,
    cancel_rx: Option<watch::Receiver<bool>>,
) -> AppResult<BatchGenerateOutcome> {
    let BatchGenerateParams { target_keys, force } = params;
    let requested = target_keys
        .as_deref()
        .map(parse_and_dedupe_target_keys)
        .transpose()?;
    let Some(_batch_guard) = until_cancelled(cancel_rx.as_ref(), batch_lock().lock()).await else {
        return Ok(BatchGenerateOutcome::default());
    };
    if is_cancelled(cancel_rx.as_ref()) {
        return Ok(BatchGenerateOutcome::default());
    }
    let initial_cfg = load_config(state).await?;
    if is_cancelled(cancel_rx.as_ref()) {
        return Ok(BatchGenerateOutcome::default());
    }
    let targets = list_scoped_targets(state, &initial_cfg, requested.as_deref()).await?;
    let mut outcome = BatchGenerateOutcome::default();

    let selected_targets = select_batch_targets(targets, requested, &mut outcome);
    let total = selected_targets.len();
    let progress = emby_core::concurrency::ProgressThrottle::new();
    for (idx, target) in selected_targets.into_iter().enumerate() {
        if is_cancelled(cancel_rx.as_ref()) {
            break;
        }
        let result = if let Some(status) = initial_cfg.batch_skip_status(
            &target.target_key,
            target.current_image_tag.as_deref(),
            force,
        ) {
            Ok(Some(CoverPublication::Skipped(
                status,
                target.current_image_tag.clone(),
            )))
        } else {
            process_single_batch_target(state, &target, force, cancel_rx.as_ref()).await
        };
        let (status, image_tag, error) = match result {
            Ok(None) => break,
            Ok(Some(CoverPublication::Generated(generated))) => {
                (BatchItemStatus::Generated, Some(generated.image_tag), None)
            }
            Ok(Some(CoverPublication::Skipped(status, tag))) => (status, tag, None),
            Err(error) => {
                warn!(target_key = %target.target_key, %error, "Failed to generate cover in batch run");
                (
                    BatchItemStatus::Failed,
                    target.current_image_tag,
                    Some(error.to_string()),
                )
            }
        };
        outcome.record(BatchItemOutcome {
            target_key: target.target_key,
            name: target.name,
            status,
            image_tag,
            error,
        });
        if task_scope.is_tracked() {
            let pct = ((idx + 1) as f32 / total as f32) * 100.0;
            if progress.should_report(pct, idx + 1 == total) {
                task_scope.set_progress(&state.db, pct).await?;
            }
        }
    }

    if total == 0 && task_scope.is_tracked() && !is_cancelled(cancel_rx.as_ref()) {
        task_scope.set_progress(&state.db, 100.0).await?;
    }

    Ok(outcome)
}

fn select_batch_targets(
    targets: Vec<CoverTargetSummary>,
    requested_keys: Option<Vec<(CoverTargetKind, i64)>>,
    outcome: &mut BatchGenerateOutcome,
) -> Vec<CoverTargetSummary> {
    let Some(keys) = requested_keys else {
        return targets;
    };
    let mut by_key: HashMap<_, _> = targets
        .into_iter()
        .map(|summary| ((summary.kind, summary.id), summary))
        .collect();
    let mut selected = Vec::with_capacity(keys.len());
    for key in keys {
        if let Some(summary) = by_key.remove(&key) {
            selected.push(summary);
        } else {
            let key = format_cover_target_key(key.0, key.1);
            outcome.record(BatchItemOutcome {
                target_key: key.clone(),
                name: key,
                status: BatchItemStatus::Failed,
                image_tag: None,
                error: Some("Target not found".to_string()),
            });
        }
    }
    selected
}

impl BatchGenerateOutcome {
    fn record(&mut self, result: BatchItemOutcome) {
        match result.status {
            BatchItemStatus::Generated => self.generated += 1,
            BatchItemStatus::SkippedExcluded => self.skipped_excluded += 1,
            BatchItemStatus::SkippedManual => self.skipped_manual += 1,
            BatchItemStatus::Failed => self.failed += 1,
        }
        self.results.push(result);
    }
}

impl CoverGeneratorConfig {
    pub(super) fn batch_skip_status(
        &self,
        key: &str,
        tag: Option<&str>,
        force: bool,
    ) -> Option<BatchItemStatus> {
        if self.is_excluded(key) {
            Some(BatchItemStatus::SkippedExcluded)
        } else if !force && self.respect_manual_covers && self.is_manual_cover(key, tag) {
            Some(BatchItemStatus::SkippedManual)
        } else {
            None
        }
    }
}

async fn process_single_batch_target(
    state: &ImageStore,
    target: &CoverTargetSummary,
    force: bool,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> AppResult<Option<CoverPublication>> {
    let Some(target_guard) = acquire_target_cover_lock(&target.target_key, cancel_rx).await else {
        return Ok(None);
    };
    if is_cancelled(cancel_rx) {
        return Ok(None);
    }
    let cfg = load_config(state).await?;
    if is_cancelled(cancel_rx) {
        return Ok(None);
    }
    if let Some(skipped) = early_post_lock_batch_skip(state, &cfg, target, force).await? {
        return Ok(Some(skipped));
    }
    if is_cancelled(cancel_rx) {
        return Ok(None);
    }
    let descriptor = resolve_target_by_id(state, target.kind, target.id).await?;
    if is_cancelled(cancel_rx) {
        return Ok(None);
    }
    let effective = prepare_effective_render_config(
        &cfg,
        descriptor.kind,
        descriptor.target_id,
        &descriptor.name,
        None,
    );
    let Some(rendered) =
        render_resolved_target(state, &descriptor, effective.resolved, 0, cancel_rx).await?
    else {
        return Ok(None);
    };
    if is_cancelled(cancel_rx) {
        return Ok(None);
    }
    // Once publication starts, run_owned commits or rolls back cleanly without mid-commit cancel.
    apply_rendered_cover(
        state,
        &descriptor,
        rendered.with_target_guard(target_guard),
        CoverAction::Batch { force },
    )
    .await
    .map(Some)
}

async fn early_post_lock_batch_skip(
    state: &ImageStore,
    cfg: &CoverGeneratorConfig,
    target: &CoverTargetSummary,
    force: bool,
) -> AppResult<Option<CoverPublication>> {
    if !cfg.is_excluded(&target.target_key) && (force || !cfg.respect_manual_covers) {
        return Ok(None);
    }
    let current_tag = emby_db::repo::images::get_owner_image_path_and_tag(
        &state.db,
        target.kind.owner_type(),
        target.id,
        "Primary",
        0,
    )
    .await?
    .map(|(_, tag)| tag);
    Ok(cfg
        .batch_skip_status(&target.target_key, current_tag.as_deref(), force)
        .map(|status| CoverPublication::Skipped(status, current_tag)))
}
