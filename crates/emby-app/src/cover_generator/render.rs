use super::fonts::load_cover_fonts_for_text;
use super::*;

pub(super) struct EffectiveCoverRender {
    pub(super) resolved: ResolvedCoverTargetConfig,
    pub(super) saved_overrides: Option<CoverOverrideParams>,
}

pub async fn preview_target_cover(
    state: &ImageStore,
    params: CoverOverrideParams,
) -> AppResult<RenderedCover> {
    let descriptor = resolve_target_descriptor(state, &params.target_key).await?;
    let cfg = load_config(state).await?;
    let overrides = params.validated()?;
    let seed = overrides.random_seed.unwrap_or(0);
    let effective = prepare_effective_render_config(
        &cfg,
        descriptor.kind,
        descriptor.target_id,
        &descriptor.name,
        Some(&overrides),
    );
    render_resolved_target(state, &descriptor, effective.resolved, seed, None)
        .await?
        .ok_or_else(|| AppError::InternalError("Cover preview unexpectedly cancelled".into()))
}

/// Compute the effective normalized target configuration (including the
/// title-only-changed frozen subtitle decision) once so Preview, Generate,
/// `SaveConfig: true`, and subsequent batch refreshes stay in strict parity.
pub(super) fn prepare_effective_render_config(
    cfg: &CoverGeneratorConfig,
    target_kind: CoverTargetKind,
    target_id: i64,
    default_target_name: &str,
    overrides: Option<&CoverOverrideParams>,
) -> EffectiveCoverRender {
    let target_key = format_cover_target_key(target_kind, target_id);
    let mut effective_cfg = cfg.clone();
    let saved_overrides = overrides.map(|ov| {
        let existing = effective_cfg.targets.get(&target_key);
        let effective_ov =
            resolve_effective_overrides(existing, ov, target_kind, default_target_name);
        let entry = effective_cfg.targets.entry(target_key.clone()).or_default();
        merge_override_params_into_target_config(entry, &effective_ov);
        *entry = std::mem::take(entry).normalized();
        if let Some(format) = effective_ov.output_format {
            effective_cfg.default_output_format = format;
        }
        effective_ov
    });
    let resolved = effective_cfg.resolve_target(target_kind, target_id, default_target_name);
    EffectiveCoverRender {
        resolved,
        saved_overrides,
    }
}

fn resolve_effective_overrides(
    existing: Option<&CoverTargetConfig>,
    ov: &CoverOverrideParams,
    target_kind: CoverTargetKind,
    default_target_name: &str,
) -> CoverOverrideParams {
    let mut effective = ov.clone();
    let existing_subtitle_none = existing.is_none_or(|e| e.subtitle.is_none());
    // Changing only the title must not also change the resolved subtitle.
    if effective.title.is_some() && effective.subtitle.is_none() && existing_subtitle_none {
        let previous_title = existing
            .and_then(|e| e.title.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(default_target_name.trim());
        let bounded_previous = truncate_trimmed(previous_title, MAX_TITLE_LEN);
        effective.subtitle = Some(default_english_subtitle_for_kind(
            &bounded_previous,
            target_kind,
        ));
    } else if effective
        .subtitle
        .as_deref()
        .is_some_and(|s| s.trim().is_empty())
    {
        let bounded_default = truncate_trimmed(default_target_name, MAX_TITLE_LEN);
        effective.subtitle = Some(default_english_subtitle_for_kind(
            &bounded_default,
            target_kind,
        ));
    }
    effective
}

pub(super) async fn acquire_cover_render_permit(
    semaphore: &Arc<Semaphore>,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> AppResult<Option<tokio::sync::OwnedSemaphorePermit>> {
    match until_cancelled(cancel_rx, Arc::clone(semaphore).acquire_owned()).await {
        Some(Ok(permit)) => Ok(Some(permit)),
        Some(Err(_)) => Err(AppError::InternalError(
            "Cover render semaphore closed".into(),
        )),
        None => Ok(None),
    }
}

pub(super) async fn render_resolved_target(
    state: &ImageStore,
    descriptor: &TargetDescriptor,
    resolved: ResolvedCoverTargetConfig,
    seed: u64,
    cancel_rx: Option<&watch::Receiver<bool>>,
) -> AppResult<Option<RenderedCover>> {
    if is_cancelled(cancel_rx) {
        return Ok(None);
    }
    let Some(permit) = acquire_cover_render_permit(cover_render_semaphore(), cancel_rx).await?
    else {
        return Ok(None);
    };
    if is_cancelled(cancel_rx) {
        return Ok(None);
    }

    let (poster_limit, prefer_backdrop) =
        artwork_requirements(resolved.template, resolved.aspect_ratio);
    let Some(posters) = collect_target_posters_cancellable(
        state,
        descriptor,
        resolved.selection_mode,
        &resolved.pinned_item_ids,
        &resolved.excluded_item_ids,
        prefer_backdrop,
        seed,
        poster_limit,
        cancel_rx,
    )
    .await?
    else {
        return Ok(None);
    };
    if is_cancelled(cancel_rx) {
        return Ok(None);
    }

    let font = resolved.font;
    let english_font = resolved.english_font;
    let data_dir = state.data_dir().to_owned();
    let spec = CoverRenderSpec {
        template: resolved.template,
        aspect_ratio: resolved.aspect_ratio,
        title: resolved.title,
        subtitle: resolved.subtitle,
        font_scale: resolved.font_scale,
        color_mode: resolved.color_mode,
        bg_color: resolved.bg_color,
        output_format: resolved.output_format,
    };

    // Once submitted, the blocking closure holds `permit` until rendering finishes.
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let fonts = load_cover_fonts_for_text(
            &font,
            &english_font,
            &data_dir,
            spec.title.trim(),
            spec.subtitle.trim(),
        );
        render_cover(&spec, &posters, &fonts)
    })
    .await
    .map_err(|error| AppError::InternalError(format!("Cover render task failed: {error}")))?
    .map(Some)
    .map_err(|error| AppError::InternalError(format!("Cover render failed: {error}")))
}

impl CoverOverrideParams {
    fn validated(mut self) -> AppResult<Self> {
        self.bg_color = self
            .bg_color
            .as_deref()
            .map(|v| validate_hex_color(v, "BgColor"))
            .transpose()?;
        self.font = self
            .font
            .as_deref()
            .map(|v| validate_font_id(v, "Font"))
            .transpose()?;
        self.english_font = self
            .english_font
            .as_deref()
            .map(|v| validate_font_id(v, "EnglishFont"))
            .transpose()?;
        Ok(self)
    }
}

pub async fn generate_and_apply_cover(
    state: &ImageStore,
    params: GenerateCoverParams,
) -> AppResult<GeneratedCoverOutcome> {
    let (kind, id) = parse_target_key_checked(&params.overrides.target_key)?;
    let canonical_key = format_cover_target_key(kind, id);
    let target_lock = target_cover_lock(&canonical_key);
    let _target_guard = target_lock.lock().await;

    let descriptor = resolve_target_by_id(state, kind, id).await?;
    let cfg = load_config(state).await?;
    let overrides = params.overrides.validated()?;
    let seed = overrides.random_seed.unwrap_or(0);
    let effective = prepare_effective_render_config(
        &cfg,
        descriptor.kind,
        descriptor.target_id,
        &descriptor.name,
        Some(&overrides),
    );
    let rendered = render_resolved_target(state, &descriptor, effective.resolved, seed, None)
        .await?
        .ok_or_else(|| AppError::InternalError("Cover generation unexpectedly cancelled".into()))?;

    let saved_overrides = params
        .save_config
        .then(|| effective.saved_overrides.map(Box::new))
        .flatten();
    let action = CoverAction::Generate(saved_overrides);
    match apply_rendered_cover(state, &descriptor, rendered, action).await? {
        CoverPublication::Generated(result) => Ok(result),
        CoverPublication::Skipped(..) => Err(AppError::InternalError(
            "Unexpected skipped single cover".into(),
        )),
    }
}

pub(crate) enum CoverAction {
    Generate(Option<Box<CoverOverrideParams>>),
    Batch { force: bool },
}

pub(crate) enum CoverPublication {
    Generated(GeneratedCoverOutcome),
    Skipped(BatchItemStatus, Option<String>),
}

pub(super) fn finalize_generated_cover_config(
    mut cfg: CoverGeneratorConfig,
    target_key: &str,
    saved_overrides: Option<&CoverOverrideParams>,
    image_tag: String,
    generated_at: String,
) -> CoverGeneratorConfig {
    let entry = cfg.targets.entry(target_key.to_owned()).or_default();
    if let Some(overrides) = saved_overrides {
        merge_override_params_into_target_config(entry, overrides);
    }
    entry.last_generated_tag = Some(image_tag);
    entry.last_generated_at = Some(generated_at);
    cfg.normalized()
}

pub(crate) async fn apply_rendered_cover(
    state: &ImageStore,
    descriptor: &TargetDescriptor,
    rendered: RenderedCover,
    action: CoverAction,
) -> AppResult<CoverPublication> {
    let owner_type = descriptor.kind.owner_type();
    let id = descriptor.target_id;
    let target_key = descriptor.target_key.clone();
    // Reject malformed settings before creating a blob. Concurrent edits are
    // checked again at publication, under the same lock as config changes.
    load_config(state).await?;
    let jobs = state.jobs.clone();
    let state = state.clone();
    jobs.run_owned(async move {
        let image = state
            .stage_primary_image(&rendered.bytes, rendered.content_type)
            .await?;
        let (previous, changed) = {
            let _guard = config_lock().lock().await;
            let tx = emby_db::begin_tx(&state.db).await?;
            let raw =
                emby_db::repo::settings::get_locked_tx(&tx, COVER_GENERATOR_SETTING_KEY).await?;
            let cfg = parse_persisted_config(raw.as_deref())?;
            let previous =
                emby_db::repo::images::lock_owner_image_tx(&tx, owner_type, id, &image).await?;
            if let CoverAction::Batch { force } = action
                && let Some(status) = cfg.batch_skip_status(
                    &target_key,
                    previous.as_ref().map(|(_, tag)| tag.as_str()),
                    force,
                )
            {
                tx.rollback().await?;
                return Ok(CoverPublication::Skipped(
                    status,
                    previous.map(|(_, tag)| tag),
                ));
            }
            let saved_overrides = match &action {
                CoverAction::Generate(overrides) => overrides.as_deref(),
                CoverAction::Batch { .. } => None,
            };
            let updated_cfg = finalize_generated_cover_config(
                cfg,
                &target_key,
                saved_overrides,
                image.tag.clone(),
                Utc::now().to_rfc3339(),
            );
            let serialized = encode_config(&updated_cfg)?;
            let changed = !image.reused_blob
                || !previous
                    .as_ref()
                    .is_some_and(|(path, tag)| path == &image.path && tag == &image.tag);
            if changed {
                emby_db::repo::images::replace_locked_owner_image_tx(&tx, owner_type, id, &image)
                    .await?;
            }
            emby_db::repo::settings::set_tx(&tx, COVER_GENERATOR_SETTING_KEY, &serialized).await?;
            tx.commit().await?;
            (previous, changed)
        };
        if changed {
            state.media_cache.invalidate_media_read_cache().await;
            state.broadcast_image_change(id);
        }
        if let Some((path, _)) = previous
            && path != image.path
        {
            crate::image_store::remove_unreferenced_image_paths(&state, &[path]).await;
        }
        Ok(CoverPublication::Generated(GeneratedCoverOutcome {
            target_key,
            image_tag: image.tag,
            width: rendered.width,
            height: rendered.height,
            palette_hex: rendered.palette_hex,
        }))
    })
    .await
}

fn merge_override_params_into_target_config(
    entry: &mut CoverTargetConfig,
    ov: &CoverOverrideParams,
) {
    entry.template = ov.template.or(entry.template);
    entry.aspect_ratio = ov.aspect_ratio.or(entry.aspect_ratio);
    entry.selection_mode = ov.selection_mode.or(entry.selection_mode);
    entry.color_mode = ov.color_mode.or(entry.color_mode);
    entry.font_scale = ov.font_scale.or(entry.font_scale);
    for (field, value) in [
        (&mut entry.bg_color, &ov.bg_color),
        (&mut entry.font, &ov.font),
        (&mut entry.english_font, &ov.english_font),
        (&mut entry.title, &ov.title),
        (&mut entry.subtitle, &ov.subtitle),
    ] {
        if let Some(value) = value {
            let trimmed = value.trim();
            *field = (!trimmed.is_empty()).then(|| trimmed.to_owned());
        }
    }
    if let Some(ref pinned) = ov.pinned_item_ids {
        entry.pinned_item_ids = pinned.iter().copied().filter(|&id| id > 0).collect();
    }
    if let Some(ref excluded) = ov.excluded_item_ids {
        entry.excluded_item_ids = excluded.iter().copied().filter(|&id| id > 0).collect();
    }
}
