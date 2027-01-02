use super::*;

pub async fn load_config(state: &ImageStore) -> AppResult<CoverGeneratorConfig> {
    let raw = emby_db::repo::settings::get(&state.db, COVER_GENERATOR_SETTING_KEY).await?;
    stored_config(raw.as_deref())
}

// Persisted corruption is a server error at the HTTP boundary. Keep the
// decoder's validation error distinct from a database or serialization error.
pub(super) fn stored_config(raw: Option<&str>) -> AppResult<CoverGeneratorConfig> {
    parse_persisted_config(raw).map_err(|error| AppError::InternalError(error.to_string()))
}

pub(super) fn parse_persisted_config(raw: Option<&str>) -> AppResult<CoverGeneratorConfig> {
    let Some(raw) = raw else {
        return Ok(CoverGeneratorConfig::default());
    };
    let invalid =
        || AppError::ValidationError("Malformed persisted cover generator configuration".into());
    if !raw.trim_start().starts_with('{') {
        return Err(invalid());
    }
    let cfg: CoverGeneratorConfig = serde_json::from_str(raw).map_err(|_| invalid())?;
    // Only API edits may normalize values. Reject a baseline if a later
    // save would discard, merge, truncate or rewrite any stored override.
    if cfg.targets.values().any(|target| !target.valid_evidence()) || !cfg.is_canonical() {
        return Err(invalid());
    }
    Ok(cfg)
}

/// Re-read and validate under the row lock even if rendering started with a
/// valid snapshot. A failed edit cannot replace the original settings.
pub(super) async fn save_config(
    state: &ImageStore,
    edit: impl FnOnce(&mut CoverGeneratorConfig) -> AppResult<()>,
) -> AppResult<CoverGeneratorConfig> {
    let _guard = config_lock().lock().await;
    emby_db::repo::settings::update_locked(&state.db, COVER_GENERATOR_SETTING_KEY, |raw| {
        let current = stored_config(raw)?;
        let mut cfg = current.clone();
        edit(&mut cfg)?;
        let normalized = cfg.normalized();
        if normalized == current {
            return Ok((None, current));
        }
        let serialized = encode_config(&normalized)?;
        Ok((Some(serialized), normalized))
    })
    .await
}

pub(super) fn encode_config(cfg: &CoverGeneratorConfig) -> AppResult<String> {
    if cfg.targets.values().any(|target| !target.valid_evidence()) {
        return Err(AppError::ValidationError(
            "Invalid generated cover evidence".into(),
        ));
    }
    serde_json::to_string(cfg).map_err(|error| {
        AppError::InternalError(format!(
            "Failed to serialize cover generator config: {error}"
        ))
    })
}

pub async fn update_config(
    state: &ImageStore,
    req: UpdateCoverGeneratorConfigRequest,
) -> AppResult<CoverGeneratorConfig> {
    save_config(state, |cfg| apply_config_patch(cfg, req)).await
}

pub(super) fn apply_config_patch(
    cfg: &mut CoverGeneratorConfig,
    req: UpdateCoverGeneratorConfigRequest,
) -> AppResult<()> {
    apply_global_config_patch(cfg, &req)?;

    let mut explicitly_patched_excluded: HashMap<String, bool> = HashMap::new();
    if let Some(excluded_keys) = req.excluded_target_keys {
        let canonical_keys: Vec<_> = parse_and_dedupe_target_keys(&excluded_keys)?
            .into_iter()
            .map(|(kind, id)| format_cover_target_key(kind, id))
            .collect();
        let excluded_set: HashSet<&str> = canonical_keys.iter().map(String::as_str).collect();
        for (key, target) in &mut cfg.targets {
            target.excluded = excluded_set.contains(key.as_str());
        }
        cfg.excluded_target_keys = canonical_keys;
    }

    if let Some(targets) = req.targets {
        for (raw_key, patch) in targets {
            let (kind, id) = parse_target_key_checked(&raw_key)?;
            let canonical_key = format_cover_target_key(kind, id);
            let entry = cfg.targets.entry(canonical_key.clone()).or_default();
            let patched_excluded = apply_target_config_patch(entry, patch)?;
            if let Some(excluded) = patched_excluded {
                explicitly_patched_excluded.insert(canonical_key, excluded);
            }
        }
    }

    for (key, excluded) in explicitly_patched_excluded {
        sync_excluded_target_key(&mut cfg.excluded_target_keys, &key, excluded);
    }

    Ok(())
}

pub(super) fn apply_global_config_patch(
    cfg: &mut CoverGeneratorConfig,
    req: &UpdateCoverGeneratorConfigRequest,
) -> AppResult<()> {
    if let Some(template) = req.default_template {
        cfg.default_template = template_from_dto(template);
    }
    if let Some(ref font) = req.default_font {
        cfg.default_font = validate_font_id(font, "DefaultFont")?;
    }
    if let Some(ref english_font) = req.default_english_font {
        cfg.default_english_font = validate_font_id(english_font, "DefaultEnglishFont")?;
    }
    if let Some(font_scale) = req.default_font_scale {
        cfg.default_font_scale = font_scale_from_dto(font_scale);
    }
    if let Some(selection_mode) = req.default_selection_mode {
        cfg.default_selection_mode = selection_mode_from_dto(selection_mode);
    }
    if let Some(color_mode) = req.default_color_mode {
        cfg.default_color_mode = color_mode_from_dto(color_mode);
    }
    if let Some(ref bg_color) = req.default_bg_color {
        cfg.default_bg_color = validate_hex_color(bg_color, "DefaultBgColor")?;
    }
    if let Some(output_format) = req.default_output_format {
        cfg.default_output_format = image_format_from_dto(output_format);
    }
    if let Some(respect_manual_covers) = req.respect_manual_covers {
        cfg.respect_manual_covers = respect_manual_covers;
    }
    Ok(())
}

pub(super) fn apply_target_config_patch(
    entry: &mut CoverTargetConfig,
    patch: CoverTargetConfigPatchDto,
) -> AppResult<Option<bool>> {
    apply_target_style_patch(entry, &patch)?;
    apply_target_typography_patch(entry, &patch)?;
    apply_target_item_overrides_patch(entry, &patch)?;
    if let Some(excluded) = patch.excluded {
        entry.excluded = excluded;
        return Ok(Some(excluded));
    }
    Ok(None)
}

fn apply_nullable_text_patch(slot: &mut Option<String>, patch: &Option<Option<String>>) {
    if let Some(value) = patch {
        *slot = value
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
    }
}

fn apply_nullable_validated_patch(
    slot: &mut Option<String>,
    patch: &Option<Option<String>>,
    field_name: &str,
    validate: fn(&str, &str) -> AppResult<String>,
) -> AppResult<()> {
    if let Some(value) = patch {
        *slot = value
            .as_deref()
            .filter(|raw| !raw.trim().is_empty())
            .map(|raw| validate(raw, field_name))
            .transpose()?;
    }
    Ok(())
}

fn apply_target_style_patch(
    entry: &mut CoverTargetConfig,
    patch: &CoverTargetConfigPatchDto,
) -> AppResult<()> {
    if let Some(template) = patch.template {
        entry.template = template.map(template_from_dto);
    }
    if let Some(aspect_ratio) = patch.aspect_ratio {
        entry.aspect_ratio = aspect_ratio.map(aspect_ratio_from_dto);
    }
    if let Some(selection_mode) = patch.selection_mode {
        entry.selection_mode = selection_mode.map(selection_mode_from_dto);
    }
    if let Some(color_mode) = patch.color_mode {
        entry.color_mode = color_mode.map(color_mode_from_dto);
    }
    apply_nullable_validated_patch(
        &mut entry.bg_color,
        &patch.bg_color,
        "BgColor",
        validate_hex_color,
    )
}

fn apply_target_typography_patch(
    entry: &mut CoverTargetConfig,
    patch: &CoverTargetConfigPatchDto,
) -> AppResult<()> {
    apply_nullable_text_patch(&mut entry.title, &patch.title);
    apply_nullable_text_patch(&mut entry.subtitle, &patch.subtitle);
    apply_nullable_validated_patch(&mut entry.font, &patch.font, "Font", validate_font_id)?;
    apply_nullable_validated_patch(
        &mut entry.english_font,
        &patch.english_font,
        "EnglishFont",
        validate_font_id,
    )?;
    if let Some(font_scale) = patch.font_scale {
        entry.font_scale = font_scale.map(font_scale_from_dto);
    }
    Ok(())
}

fn apply_target_item_overrides_patch(
    entry: &mut CoverTargetConfig,
    patch: &CoverTargetConfigPatchDto,
) -> AppResult<()> {
    if let Some(ref pinned) = patch.pinned_item_ids {
        entry.pinned_item_ids = parse_positive_item_ids(pinned, "PinnedItemIds")?;
    }
    if let Some(ref excluded_items) = patch.excluded_item_ids {
        entry.excluded_item_ids = parse_positive_item_ids(excluded_items, "ExcludedItemIds")?;
    }
    Ok(())
}

fn sync_excluded_target_key(keys: &mut Vec<String>, target_key: &str, excluded: bool) {
    keys.retain(|existing| existing != target_key);
    if excluded {
        keys.push(target_key.to_string());
    }
}
