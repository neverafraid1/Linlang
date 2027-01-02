use super::*;

macro_rules! map_enum_fn {
    ($vis:vis $fn_name:ident: $src:ident -> $dst:ident { $($variant:ident),+ $(,)? }) => {
        $vis fn $fn_name(value: $src) -> $dst {
            match value {
                $($src::$variant => $dst::$variant,)+
            }
        }
    };
    ($to_fn:ident, $from_fn:ident: $domain:ident <-> $dto:ident { $($variant:ident),+ $(,)? }) => {
        map_enum_fn!(pub $to_fn: $domain -> $dto { $($variant),+ });
        map_enum_fn!(pub $from_fn: $dto -> $domain { $($variant),+ });
    };
}

map_enum_fn!(template_to_dto, template_from_dto: CoverTemplate <-> CoverTemplateDto {
    DiagonalCollage, LayeredFan, HeroBackdrop, GridCollage,
});
map_enum_fn!(aspect_ratio_to_dto, aspect_ratio_from_dto: CoverAspectRatio <-> CoverAspectRatioDto {
    Landscape16x9, Portrait2x3,
});
map_enum_fn!(
    selection_mode_to_dto,
    selection_mode_from_dto: CoverSelectionMode <-> CoverSelectionModeDto {
        TopRated, RecentlyAdded, Random,
    }
);
map_enum_fn!(color_mode_to_dto, color_mode_from_dto: CoverColorMode <-> CoverColorModeDto {
    AutoPalette, Custom,
});
map_enum_fn!(font_scale_to_dto, font_scale_from_dto: CoverFontScale <-> CoverFontScaleDto {
    Compact, Standard, Large,
});
map_enum_fn!(image_format_to_dto, image_format_from_dto: CoverImageFormat <-> CoverImageFormatDto {
    Jpeg, Webp,
});
map_enum_fn!(pub target_kind_to_dto: CoverTargetKind -> CoverTargetKindDto {
    Library, Collection,
});
map_enum_fn!(batch_status_to_dto: BatchItemStatus -> CoverBatchItemStatusDto {
    Generated, SkippedManual, SkippedExcluded, Failed,
});

pub fn font_info_to_dto(info: CoverFontInfo) -> CoverFontInfoDto {
    CoverFontInfoDto {
        id: info.id,
        name: info.name,
        is_custom: !info.builtin,
        is_latin_only: !info.supports_cjk,
        available: info.available,
        file_name: (!info.file_name.is_empty()).then_some(info.file_name),
    }
}

pub fn target_config_to_dto(cfg: CoverTargetConfig) -> CoverTargetConfigDto {
    CoverTargetConfigDto {
        template: cfg.template.map(template_to_dto),
        aspect_ratio: cfg.aspect_ratio.map(aspect_ratio_to_dto),
        title: cfg.title,
        subtitle: cfg.subtitle,
        font: cfg.font,
        english_font: cfg.english_font,
        font_scale: cfg.font_scale.map(font_scale_to_dto),
        selection_mode: cfg.selection_mode.map(selection_mode_to_dto),
        color_mode: cfg.color_mode.map(color_mode_to_dto),
        bg_color: cfg.bg_color,
        pinned_item_ids: cfg
            .pinned_item_ids
            .iter()
            .map(ToString::to_string)
            .collect(),
        excluded_item_ids: cfg
            .excluded_item_ids
            .iter()
            .map(ToString::to_string)
            .collect(),
        last_generated_tag: cfg.last_generated_tag,
        last_generated_at: cfg.last_generated_at,
        excluded: cfg.excluded,
    }
}

pub fn target_summary_to_dto(summary: CoverTargetSummary) -> CoverTargetSummaryDto {
    CoverTargetSummaryDto {
        target_key: summary.target_key,
        kind: target_kind_to_dto(summary.kind),
        id: summary.id.to_string(),
        name: summary.name,
        collection_type: summary.collection_type,
        is_virtual: summary.is_virtual,
        default_aspect_ratio: aspect_ratio_to_dto(summary.default_aspect_ratio),
        default_subtitle: summary.default_subtitle,
        has_primary_image: summary.has_primary_image,
        is_generated_cover: summary.is_generated_cover,
        has_manual_cover: summary.has_manual_cover,
        current_image_tag: summary.current_image_tag,
        config: target_config_to_dto(summary.config),
    }
}

pub fn build_config_response(
    cfg: &CoverGeneratorConfig,
    targets: Vec<CoverTargetSummary>,
    fonts: Vec<CoverFontInfo>,
) -> CoverGeneratorConfigResponse {
    CoverGeneratorConfigResponse {
        default_template: template_to_dto(cfg.default_template),
        default_font: cfg.default_font.clone(),
        default_english_font: cfg.default_english_font.clone(),
        default_font_scale: font_scale_to_dto(cfg.default_font_scale),
        default_selection_mode: selection_mode_to_dto(cfg.default_selection_mode),
        default_color_mode: color_mode_to_dto(cfg.default_color_mode),
        default_bg_color: cfg.default_bg_color.clone(),
        default_output_format: image_format_to_dto(cfg.default_output_format),
        respect_manual_covers: cfg.respect_manual_covers,
        excluded_target_keys: cfg.excluded_target_keys.clone(),
        fonts: fonts.into_iter().map(font_info_to_dto).collect(),
        targets: targets.into_iter().map(target_summary_to_dto).collect(),
    }
}

fn parse_optional_item_ids(
    values: Option<&[String]>,
    field_name: &str,
) -> AppResult<Option<Vec<i64>>> {
    values
        .map(|ids| parse_positive_item_ids(ids, field_name))
        .transpose()
}

macro_rules! override_params_from_request {
    ($req:expr) => {{
        let req = $req;
        Ok::<CoverOverrideParams, crate::AppError>(CoverOverrideParams {
            target_key: req.target_key,
            template: req.template.map(template_from_dto),
            aspect_ratio: req.aspect_ratio.map(aspect_ratio_from_dto),
            title: req.title,
            subtitle: req.subtitle,
            font: req.font,
            english_font: req.english_font,
            font_scale: req.font_scale.map(font_scale_from_dto),
            selection_mode: req.selection_mode.map(selection_mode_from_dto),
            color_mode: req.color_mode.map(color_mode_from_dto),
            bg_color: req.bg_color,
            output_format: req.output_format.map(image_format_from_dto),
            pinned_item_ids: parse_optional_item_ids(
                req.pinned_item_ids.as_deref(),
                "PinnedItemIds",
            )?,
            excluded_item_ids: parse_optional_item_ids(
                req.excluded_item_ids.as_deref(),
                "ExcludedItemIds",
            )?,
            random_seed: req.random_seed,
        })
    }};
}

pub fn preview_request_to_params(req: CoverPreviewRequest) -> AppResult<CoverOverrideParams> {
    override_params_from_request!(req)
}

pub fn generate_request_to_params(req: CoverGenerateRequest) -> AppResult<GenerateCoverParams> {
    let save_config = req.save_config;
    Ok(GenerateCoverParams {
        overrides: override_params_from_request!(req)?,
        save_config,
    })
}

pub fn generated_outcome_to_dto(outcome: GeneratedCoverOutcome) -> CoverGenerateResponse {
    CoverGenerateResponse {
        target_key: outcome.target_key,
        image_tag: outcome.image_tag,
        width: outcome.width,
        height: outcome.height,
        palette_hex: outcome.palette_hex,
    }
}

pub fn batch_outcome_to_dto(outcome: BatchGenerateOutcome) -> CoverBatchGenerateResponse {
    let results = outcome
        .results
        .into_iter()
        .map(|item| CoverBatchItemResultDto {
            target_key: item.target_key,
            name: item.name,
            status: batch_status_to_dto(item.status),
            image_tag: item.image_tag,
            error: item.error,
        })
        .collect();
    CoverBatchGenerateResponse {
        generated: outcome.generated,
        skipped_manual: outcome.skipped_manual,
        skipped_excluded: outcome.skipped_excluded,
        failed: outcome.failed,
        results,
    }
}
