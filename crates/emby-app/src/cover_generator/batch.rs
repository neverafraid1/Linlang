use super::*;

pub async fn generate_batch_covers(
    state: &ImageStore,
    target_keys: Option<Vec<String>>,
    force: bool,
    cancel_rx: Option<watch::Receiver<bool>>,
    task_key: Option<&str>,
) -> AppResult<BatchGenerateOutcome> {
    let _batch_guard = batch_lock().lock().await;
    let initial_cfg = load_config(state).await?;
    let all_targets = list_targets(state, &initial_cfg).await?;
    let mut outcome = BatchGenerateOutcome::default();

    let selected_targets = select_batch_targets(all_targets, target_keys, &mut outcome)?;
    let total = selected_targets.len();
    for (idx, target) in selected_targets.into_iter().enumerate() {
        if cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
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
            process_single_batch_target(state, &target.target_key, force, cancel_rx.as_ref()).await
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
        if let Some(key) = task_key {
            let pct = ((idx + 1) as f32 / total as f32) * 100.0;
            emby_db::repo::tasks::set_progress_by_key(&state.db, key, pct).await?;
        }
    }

    if total == 0
        && let Some(key) = task_key
        && !cancel_rx.as_ref().is_some_and(|rx| *rx.borrow())
    {
        emby_db::repo::tasks::set_progress_by_key(&state.db, key, 100.0).await?;
    }

    Ok(outcome)
}

fn select_batch_targets(
    all_targets: Vec<CoverTargetSummary>,
    requested_keys: Option<Vec<String>>,
    outcome: &mut BatchGenerateOutcome,
) -> AppResult<Vec<CoverTargetSummary>> {
    let Some(raw_keys) = requested_keys else {
        return Ok(all_targets);
    };
    let canonical_keys = parse_and_dedupe_target_keys(&raw_keys)?;
    let mut by_key: HashMap<String, CoverTargetSummary> = all_targets
        .into_iter()
        .map(|summary| (summary.target_key.clone(), summary))
        .collect();
    let mut selected = Vec::with_capacity(canonical_keys.len());
    for key in canonical_keys {
        if let Some(summary) = by_key.remove(&key) {
            selected.push(summary);
        } else {
            outcome.record(BatchItemOutcome {
                target_key: key.clone(),
                name: key,
                status: BatchItemStatus::Failed,
                image_tag: None,
                error: Some("Target not found".to_string()),
            });
        }
    }
    Ok(selected)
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
    key: &str,
    force: bool,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> AppResult<Option<CoverPublication>> {
    let target_lock = target_cover_lock(key);
    let _target_guard = target_lock.lock().await;
    let descriptor = resolve_target_descriptor(state, key).await?;
    let cfg = load_config(state).await?;
    let rendered = render_for_descriptor(state, &descriptor, cfg, None).await?;
    if cancel_rx.is_some_and(|rx| *rx.borrow()) {
        return Ok(None);
    }
    apply_rendered_cover(state, &descriptor, rendered, CoverAction::Batch { force })
        .await
        .map(Some)
}
