use super::fonts::load_cover_fonts_for_text;
use super::*;
use emby_catalog::covers::CoverAudience;

pub(crate) struct RenderedTarget {
    image: RenderedCover,
    contributors: Vec<i64>,
}

// The settings corruption regression supplies a synthetic, poster-free render.
#[cfg(test)]
impl From<RenderedCover> for RenderedTarget {
    fn from(image: RenderedCover) -> Self {
        Self {
            image,
            contributors: Vec::new(),
        }
    }
}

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
        .map(|rendered| rendered.image)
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
    // Ignore explicit empty/whitespace title overrides (which clear the title).
    if effective
        .title
        .as_deref()
        .is_some_and(|t| !t.trim().is_empty())
        && effective.subtitle.is_none()
        && existing_subtitle_none
    {
        effective.subtitle = Some(default_target_subtitle(default_target_name, target_kind));
    }
    // Preserve Some("") until merge: it clears an old explicit override and
    // lets resolve_target derive the default without freezing an automatic value.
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
) -> AppResult<Option<RenderedTarget>> {
    if is_cancelled(cancel_rx) {
        return Ok(None);
    }
    let Some(permit) = acquire_cover_render_permit(cover_render_semaphore(), cancel_rx).await?
    else {
        return Ok(None);
    };
    render_with_permit(state, descriptor, resolved, seed, cancel_rx, permit).await
}

async fn render_with_permit(
    state: &ImageStore,
    descriptor: &TargetDescriptor,
    resolved: ResolvedCoverTargetConfig,
    seed: u64,
    cancel_rx: Option<&watch::Receiver<bool>>,
    permit: tokio::sync::OwnedSemaphorePermit,
) -> AppResult<Option<RenderedTarget>> {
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
        let (entity_ids, inputs): (Vec<_>, Vec<_>) = posters
            .into_iter()
            .map(|poster| (poster.entity_id, poster.input))
            .unzip();
        render_cover(&spec, &inputs, &fonts).map(|image| {
            let contributors = image
                .decoded_poster_indices
                .iter()
                .filter_map(|&idx| entity_ids.get(idx).copied())
                .collect();
            RenderedTarget {
                image,
                contributors,
            }
        })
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
    Repair { stale_tag: String },
}

impl CoverAction {
    fn skip_status(
        &self,
        cfg: &CoverGeneratorConfig,
        key: &str,
        current: Option<&str>,
    ) -> Option<BatchItemStatus> {
        match self {
            Self::Generate(_) => None,
            Self::Batch { force } => cfg.batch_skip_status(key, current, *force),
            Self::Repair { stale_tag } => {
                if current != Some(stale_tag.as_str()) || cfg.is_manual_cover(key, current) {
                    return Some(BatchItemStatus::SkippedManual);
                }
                cfg.is_excluded(key)
                    .then_some(BatchItemStatus::SkippedExcluded)
            }
        }
    }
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
    contributors: Vec<i64>,
) -> CoverGeneratorConfig {
    let entry = cfg.targets.entry(target_key.to_owned()).or_default();
    if let Some(overrides) = saved_overrides {
        merge_override_params_into_target_config(entry, overrides);
    }
    entry.last_generated_tag = Some(image_tag);
    entry.last_generated_at = Some(generated_at);
    entry.last_generated_entity_ids = Some(contributors);
    cfg.normalized()
}

pub(crate) async fn apply_rendered_cover(
    state: &ImageStore,
    descriptor: &TargetDescriptor,
    rendered: impl Into<RenderedTarget>,
    action: CoverAction,
) -> AppResult<CoverPublication> {
    let RenderedTarget {
        image: rendered,
        contributors,
    } = rendered.into();
    let kind = descriptor.kind;
    let owner_type = kind.owner_type();
    let id = descriptor.target_id;
    let target_key = descriptor.target_key.clone();
    // Reject malformed settings before creating a blob. Concurrent edits are
    // checked again at publication, under the same lock as config changes.
    load_config(state).await?;
    let jobs = state.jobs.clone();
    let state = state.clone();
    jobs.run_owned(async move {
        // Re-read the target, grants, membership and item metadata after
        // rendering and before staging a blob on disk. Do not borrow a second
        // pool connection while holding the publication transaction.
        let current = resolve_target_by_id(&state, kind, id).await?;
        let plan = current
            .cover_source()
            .plan(&state.db, CoverAudience::Shared)
            .await?;
        if !plan.permits_contributors(&state.db, &contributors).await? {
            return Err(AppError::Conflict(
                "Cover contributors are no longer eligible".into(),
            ));
        }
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
            let previous_tag = previous.as_ref().map(|(_, tag)| tag.as_str());
            if let Some(status) = action.skip_status(&cfg, &target_key, previous_tag) {
                tx.rollback().await?;
                if !image.reused_blob {
                    crate::image_store::remove_unreferenced_image_paths(&state, &[image.path])
                        .await;
                }
                return Ok(CoverPublication::Skipped(
                    status,
                    previous.map(|(_, tag)| tag),
                ));
            }
            let saved_overrides = match &action {
                CoverAction::Generate(overrides) => overrides.as_deref(),
                CoverAction::Batch { .. } | CoverAction::Repair { .. } => None,
            };
            let updated_cfg = finalize_generated_cover_config(
                cfg,
                &target_key,
                saved_overrides,
                image.tag.clone(),
                Utc::now().to_rfc3339(),
                contributors,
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

pub(crate) async fn check_cover_delivery(
    state: &ImageStore,
    kind: CoverTargetKind,
    id: i64,
    image: &emby_db::models::ImageRow,
    audience: CoverAudience,
) -> AppResult<()> {
    let key = format_cover_target_key(kind, id);
    let cfg = load_config(state).await?;
    let hidden = || AppError::NotFound("Cover unavailable".into());
    if cfg.is_manual_cover(&key, Some(&image.tag)) {
        // The metadata may already describe a replacement. Never mistake
        // the old generated row for manual artwork in that case.
        let current =
            emby_db::repo::images::get_owner_image(&state.db, kind.owner_type(), id, "Primary", 0)
                .await?;
        return current
            .filter(|row| row.id == image.id && row.tag == image.tag && row.path == image.path)
            .map(|_| ())
            .ok_or_else(hidden);
    }

    let evidence = cfg
        .targets
        .get(&key)
        .and_then(|target| target.last_generated_entity_ids.as_deref());
    if let Some(ids) = evidence {
        if ids.is_empty() {
            return Ok(());
        }
        let descriptor = resolve_target_by_id(state, kind, id).await?;
        let plan = descriptor.cover_source().plan(&state.db, audience).await?;
        if plan.permits_contributors(&state.db, ids).await? {
            return Ok(());
        }
    }
    // Anonymous delivery is stricter than target eligibility. It cannot
    // trigger regeneration or change an unrelated user's shared image.
    if !matches!(audience, CoverAudience::Anonymous) && !cfg.is_excluded(&key) {
        schedule_cover_repair(state, key, image.tag.clone());
    }
    Err(hidden())
}

// Admit only one repair for a given target and only with available render
// capacity. The next authenticated miss or scheduled batch can revisit it.
fn schedule_cover_repair(state: &ImageStore, key: String, stale_tag: String) {
    let Ok(guard) = target_cover_lock(&key).try_lock_owned() else {
        return;
    };
    let Ok(permit) = Arc::clone(cover_render_semaphore()).try_acquire_owned() else {
        return;
    };
    let store = state.clone();
    let result = state.jobs.spawn_owned(async move {
        let _guard = guard;
        if let Err(error) = repair_cover(&store, &key, stale_tag, permit).await {
            warn!(%key, %error, "Cannot refresh stale generated cover");
        }
    });
    if let Err(error) = result {
        warn!(%error, "Cannot schedule cover regeneration");
    }
}

async fn repair_cover(
    state: &ImageStore,
    key: &str,
    stale_tag: String,
    permit: tokio::sync::OwnedSemaphorePermit,
) -> AppResult<()> {
    let target = resolve_target_descriptor(state, key).await?;
    let cfg = load_config(state).await?;
    let action = CoverAction::Repair { stale_tag };
    let current = emby_db::repo::images::get_owner_image_path_and_tag(
        &state.db,
        target.kind.owner_type(),
        target.target_id,
        "Primary",
        0,
    )
    .await?;
    if action
        .skip_status(&cfg, key, current.as_ref().map(|(_, tag)| tag.as_str()))
        .is_some()
    {
        return Ok(());
    }
    // A viewer can lose the target itself. In that case a denied read
    // must not replace a still-safe cover for the remaining audience.
    if let Some(ids) = cfg
        .targets
        .get(key)
        .and_then(|entry| entry.last_generated_entity_ids.as_deref())
    {
        let shared = target
            .cover_source()
            .plan(&state.db, CoverAudience::Shared)
            .await?;
        if shared.permits_contributors(&state.db, ids).await? {
            return Ok(());
        }
    }
    let resolved = cfg.resolve_target(target.kind, target.target_id, &target.name);
    if let Some(rendered) = render_with_permit(state, &target, resolved, 0, None, permit).await? {
        apply_rendered_cover(state, &target, rendered, action).await?;
    }
    Ok(())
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
