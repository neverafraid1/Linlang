//! In-memory library and collection cover rendering.

mod draw;
mod encode;
pub mod error;
pub mod fonts;
pub mod palette;
pub mod spec;
mod templates;

use std::io::Cursor;

use fast_image_resize::{FilterType, ResizeAlg, ResizeOptions, Resizer};
use image::DynamicImage;
use tiny_skia::Pixmap;
use tracing::warn;

use encode::encode_canvas;
pub use error::CoverRenderError;
pub use fonts::{
    CoverFontBytes, LoadedCoverFonts, MAX_FONT_FILE_BYTES, chain_missing_any_glyph,
    validate_font_bytes, validate_font_metrics,
};
pub use palette::{
    CoverPalette, DEFAULT_BG_RGB, derive_palette, extract_dominant_color, format_hex_color,
    parse_hex_color,
};
pub use spec::{
    CoverAspectRatio, CoverColorMode, CoverFontScale, CoverImageFormat, CoverPosterInput,
    CoverRenderSpec, CoverTemplate, DEFAULT_COVER_BG_COLOR, RenderedCover, is_valid_hex_color,
    normalize_hex_color,
};

const MAX_POSTER_INPUT_BYTES: usize = 32 * 1024 * 1024;
const MAX_POSTER_DIMENSION: u32 = 8192;
const MAX_POSTER_DECODE_ALLOC: u64 = 128 * 1024 * 1024;
const MAX_DECODED_POSTERS: usize = 12;
const MAX_CARD_POSTER_EDGE: u32 = 1024;
const MAX_HERO_POSTER_EDGE: u32 = 1920;

pub fn artwork_requirements(template: CoverTemplate, ratio: CoverAspectRatio) -> (usize, bool) {
    match template {
        CoverTemplate::DiagonalCollage | CoverTemplate::GridCollage => (9, false),
        CoverTemplate::LayeredFan => (5, false),
        CoverTemplate::HeroBackdrop => (4, !ratio.is_portrait()),
    }
}

/// Render a cover using only the supplied artwork and font chains.
pub fn render_cover(
    spec: &CoverRenderSpec,
    posters: &[CoverPosterInput],
    fonts: &LoadedCoverFonts,
) -> Result<RenderedCover, CoverRenderError> {
    let (width, height) = spec.aspect_ratio.dimensions();
    let (decoded_posters, input_indices) = decode_poster_inputs(posters, spec.template);

    let base_rgb = match spec.color_mode {
        CoverColorMode::Custom => parse_hex_color(&spec.bg_color).unwrap_or(DEFAULT_BG_RGB),
        CoverColorMode::AutoPalette => palette::extract_dominant_color_refs(
            decoded_posters.iter().map(templates::DecodedPoster::pixels),
        ),
    };
    let palette = derive_palette(base_rgb);
    let palette_hex = format_hex_color(base_rgb);

    let title = spec.title.trim();
    let subtitle = spec.subtitle.trim();

    let mut canvas =
        Pixmap::new(width, height).ok_or(CoverRenderError::CanvasAllocation { width, height })?;

    let ctx = templates::TemplateRenderContext {
        title,
        subtitle,
        font_scale: spec.font_scale,
        palette: &palette,
        fonts,
        posters: &decoded_posters,
    };
    templates::render_template(&mut canvas, spec.template, spec.aspect_ratio, &ctx);

    let encoded = encode_canvas(&canvas, spec.output_format)?;
    Ok(RenderedCover {
        bytes: encoded,
        content_type: spec.output_format.content_type(),
        width,
        height,
        palette_hex,
        // One flag per decoded input gives the ordered, deduplicated union,
        // preserving original indices even when earlier decodes failed.
        decoded_poster_indices: input_indices
            .into_iter()
            .zip(decoded_posters)
            .filter_map(|(index, poster)| poster.used.get().then_some(index))
            .collect(),
    })
}

fn decode_poster_inputs(
    inputs: &[CoverPosterInput],
    template: CoverTemplate,
) -> (Vec<templates::DecodedPoster>, Vec<usize>) {
    let mut decoded = Vec::with_capacity(inputs.len().min(MAX_DECODED_POSTERS));
    let mut decoded_indices = Vec::with_capacity(inputs.len().min(MAX_DECODED_POSTERS));
    let mut resizer = Resizer::new();
    for (idx, item) in inputs.iter().take(MAX_DECODED_POSTERS).enumerate() {
        if item.bytes.is_empty() || item.bytes.len() > MAX_POSTER_INPUT_BYTES {
            warn!(
                bytes = item.bytes.len(),
                "Skipping cover poster outside allowed byte size"
            );
            continue;
        }
        let max_edge = if template == CoverTemplate::HeroBackdrop && (item.is_backdrop || idx == 0)
        {
            MAX_HERO_POSTER_EDGE
        } else {
            MAX_CARD_POSTER_EDGE
        };
        match decode_image_bounded(&item.bytes) {
            Ok(image) => {
                // Immediately shrink oversized posters with SIMD before decoding
                // the next source so peak RAM never holds multiple full-res 4K/8K buffers.
                let bounded = prescale_poster_simd(image, max_edge, &mut resizer);
                decoded.push(templates::DecodedPoster {
                    image: bounded,
                    used: std::cell::Cell::new(false),
                    is_backdrop: item.is_backdrop,
                });
                decoded_indices.push(idx);
            }
            Err(err) => {
                warn!(error = %err, "Skipping unreadable poster bytes during cover generation");
            }
        }
    }
    (decoded, decoded_indices)
}

fn fit_within_max_edge(width: u32, height: u32, max_edge: u32) -> (u32, u32) {
    let w_ratio = f64::from(max_edge) / f64::from(width.max(1));
    let h_ratio = f64::from(max_edge) / f64::from(height.max(1));
    let ratio = w_ratio.min(h_ratio);
    let dst_w = ((f64::from(width) * ratio).round() as u32).clamp(1, max_edge);
    let dst_h = ((f64::from(height) * ratio).round() as u32).clamp(1, max_edge);
    (dst_w, dst_h)
}

fn prescale_poster_simd(image: DynamicImage, max_edge: u32, resizer: &mut Resizer) -> DynamicImage {
    if image.width() <= max_edge && image.height() <= max_edge {
        return image;
    }
    let (dst_w, dst_h) = fit_within_max_edge(image.width(), image.height(), max_edge);
    let src = match image {
        DynamicImage::ImageLuma8(_)
        | DynamicImage::ImageLumaA8(_)
        | DynamicImage::ImageRgb8(_)
        | DynamicImage::ImageRgba8(_)
        | DynamicImage::ImageLuma16(_)
        | DynamicImage::ImageLumaA16(_)
        | DynamicImage::ImageRgb16(_)
        | DynamicImage::ImageRgba16(_)
        | DynamicImage::ImageRgb32F(_)
        | DynamicImage::ImageRgba32F(_) => image,
        other => DynamicImage::ImageRgba8(other.into_rgba8()),
    };
    let mut dst = DynamicImage::new(dst_w, dst_h, src.color());
    let options = ResizeOptions::new()
        .resize_alg(ResizeAlg::Convolution(FilterType::Bilinear))
        .use_alpha(true);
    match resizer.resize(&src, &mut dst, &options) {
        Ok(()) => {
            drop(src);
            dst
        }
        Err(err) => {
            warn!(error = %err, "SIMD poster prescale failed; falling back to scalar resize");
            src.resize(max_edge, max_edge, image::imageops::FilterType::Triangle)
        }
    }
}

fn decode_image_bounded(source: &[u8]) -> Result<DynamicImage, image::ImageError> {
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(MAX_POSTER_DIMENSION);
    limits.max_image_height = Some(MAX_POSTER_DIMENSION);
    limits.max_alloc = Some(MAX_POSTER_DECODE_ALLOC);

    let mut reader = image::ImageReader::new(Cursor::new(source)).with_guessed_format()?;
    reader.limits(limits);
    reader.decode()
}

#[cfg(test)]
pub(crate) mod test_support {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/cover_font.rs"
    ));
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::Arc;

    use image::{
        DynamicImage, GenericImageView, ImageFormat, Rgb, RgbImage, Rgba, RgbaImage,
        codecs::jpeg::JpegEncoder,
    };

    use super::encode::COVER_JPEG_QUALITY;
    use super::fonts::{
        FontFaceStack, glyph_advance_width, glyph_pair_kerning, outline_glyph_path,
    };
    use super::test_support::build_test_ttf_bytes;
    use super::{
        CoverAspectRatio, CoverColorMode, CoverFontBytes, CoverFontScale, CoverImageFormat,
        CoverPosterInput, CoverRenderSpec, CoverTemplate, DEFAULT_COVER_BG_COLOR, LoadedCoverFonts,
        MAX_CARD_POSTER_EDGE, MAX_DECODED_POSTERS, MAX_FONT_FILE_BYTES, MAX_HERO_POSTER_EDGE,
        MAX_POSTER_DECODE_ALLOC, MAX_POSTER_DIMENSION, MAX_POSTER_INPUT_BYTES,
        artwork_requirements, chain_missing_any_glyph, decode_poster_inputs, parse_hex_color,
        render_cover, validate_font_bytes, validate_font_metrics,
    };

    fn sample_spec(title: &str, subtitle: &str) -> CoverRenderSpec {
        CoverRenderSpec {
            template: CoverTemplate::DiagonalCollage,
            aspect_ratio: CoverAspectRatio::Landscape16x9,
            title: title.to_string(),
            subtitle: subtitle.to_string(),
            font_scale: CoverFontScale::Standard,
            color_mode: CoverColorMode::AutoPalette,
            bg_color: DEFAULT_COVER_BG_COLOR.to_string(),
            output_format: CoverImageFormat::Jpeg,
        }
    }

    fn synthetic_fonts(spec: &CoverRenderSpec) -> LoadedCoverFonts {
        let glyphs: Vec<_> = spec
            .title
            .chars()
            .chain(spec.subtitle.chars())
            .map(|ch| (ch, if ch.is_ascii() { 600 } else { 1000 }))
            .collect();
        let font: CoverFontBytes = Arc::from(build_test_ttf_bytes(&glyphs, &[]));
        LoadedCoverFonts {
            title_chain: vec![Arc::clone(&font)],
            subtitle_chain: vec![font],
        }
    }

    fn make_synthetic_poster(width: u32, height: u32, accent: [u8; 3]) -> Vec<u8> {
        let img = RgbImage::from_fn(width, height, |x, y| {
            let fx = (x * 255 / width.max(1)) as u8;
            let fy = (y * 255 / height.max(1)) as u8;
            let stripe = if ((x / 18) + (y / 18)) % 2 == 0 {
                24u8
            } else {
                0u8
            };
            Rgb([
                accent[0].saturating_sub(fx / 4).saturating_add(stripe),
                accent[1].saturating_sub(fy / 4).saturating_add(stripe),
                accent[2].saturating_add(fx / 5),
            ])
        });
        let mut buf = Vec::new();
        JpegEncoder::new_with_quality(&mut buf, 85)
            .encode_image(&img)
            .unwrap();
        buf
    }

    fn sample_posters() -> Vec<CoverPosterInput> {
        vec![
            CoverPosterInput {
                bytes: make_synthetic_poster(240, 360, [215, 62, 54]),
                is_backdrop: false,
            },
            CoverPosterInput {
                bytes: make_synthetic_poster(240, 360, [48, 128, 224]),
                is_backdrop: false,
            },
            CoverPosterInput {
                bytes: make_synthetic_poster(240, 360, [235, 168, 42]),
                is_backdrop: false,
            },
            CoverPosterInput {
                bytes: make_synthetic_poster(320, 180, [46, 178, 146]),
                is_backdrop: true,
            },
            CoverPosterInput {
                bytes: make_synthetic_poster(240, 360, [152, 74, 210]),
                is_backdrop: false,
            },
        ]
    }

    fn assert_non_uniform_image(img: &DynamicImage) {
        let rgb = img.to_rgb8();
        let (w, h) = rgb.dimensions();
        let mut min_luma = u16::MAX;
        let mut max_luma = 0u16;
        for gy in 0..16 {
            let y = (gy * h) / 16;
            for gx in 0..16 {
                let x = (gx * w) / 16;
                let [r, g, b] = rgb.get_pixel(x, y).0;
                let luma = u16::from(r) + u16::from(g) + u16::from(b);
                min_luma = min_luma.min(luma);
                max_luma = max_luma.max(luma);
            }
        }
        assert!(
            max_luma.saturating_sub(min_luma) >= 18,
            "rendered cover looks blank/uniform (min_luma={min_luma}, max_luma={max_luma})"
        );
    }

    #[test]
    fn renders_all_templates_aspect_ratios_and_formats_with_posters() {
        let posters = sample_posters();
        let mut spec = sample_spec("华语电影", "CHINESE MOVIES");
        let fonts = synthetic_fonts(&spec);

        for template in CoverTemplate::ALL {
            spec.template = template;
            for aspect_ratio in CoverAspectRatio::ALL {
                spec.aspect_ratio = aspect_ratio;
                let expected_dims = match aspect_ratio {
                    CoverAspectRatio::Landscape16x9 => (1920, 1080),
                    CoverAspectRatio::Portrait2x3 => (1000, 1500),
                };
                let requirements = match template {
                    CoverTemplate::DiagonalCollage | CoverTemplate::GridCollage => (9, false),
                    CoverTemplate::LayeredFan => (5, false),
                    CoverTemplate::HeroBackdrop => {
                        (4, aspect_ratio == CoverAspectRatio::Landscape16x9)
                    }
                };
                assert_eq!(artwork_requirements(template, aspect_ratio), requirements);

                for output_format in CoverImageFormat::ALL {
                    spec.output_format = output_format;
                    let rendered = render_cover(&spec, &posters, &fonts).unwrap();
                    assert_eq!((rendered.width, rendered.height), expected_dims);
                    assert_eq!(rendered.content_type, output_format.content_type());
                    assert!(parse_hex_color(&rendered.palette_hex).is_some());

                    match output_format {
                        CoverImageFormat::Jpeg => {
                            assert!(
                                rendered.bytes.starts_with(b"\xff\xd8\xff"),
                                "expected JPEG magic bytes for {template:?}/{aspect_ratio:?}"
                            );
                        }
                        CoverImageFormat::Webp => {
                            assert!(
                                rendered.bytes.starts_with(b"RIFF")
                                    && rendered.bytes.get(8..12) == Some(b"WEBP"),
                                "expected WebP magic bytes for {template:?}/{aspect_ratio:?}"
                            );
                        }
                    }

                    let decoded = image::load_from_memory(&rendered.bytes).unwrap();
                    assert_eq!(decoded.dimensions(), expected_dims);
                    assert_non_uniform_image(&decoded);
                }
            }
        }
    }

    #[test]
    fn renders_all_templates_gracefully_with_zero_posters_and_custom_color() {
        let mut spec = sample_spec("空媒体库测试", "MEDIA LIBRARY");
        spec.color_mode = CoverColorMode::Custom;
        spec.bg_color = "#223344".to_string();
        let fonts = synthetic_fonts(&spec);

        for template in CoverTemplate::ALL {
            spec.template = template;
            for aspect_ratio in CoverAspectRatio::ALL {
                spec.aspect_ratio = aspect_ratio;
                let rendered = render_cover(&spec, &[], &fonts).unwrap();
                assert_eq!((rendered.width, rendered.height), aspect_ratio.dimensions());
                assert_eq!(rendered.palette_hex, "#223344");
                assert!(rendered.bytes.starts_with(b"\xff\xd8\xff"));
                let decoded = image::load_from_memory(&rendered.bytes).unwrap();
                assert_eq!(decoded.dimensions(), aspect_ratio.dimensions());
                assert_non_uniform_image(&decoded);
            }
        }
    }

    #[test]
    fn skips_corrupt_poster_bytes_without_failing_render() {
        let posters = [
            CoverPosterInput {
                bytes: b"definitely not an image".to_vec(),
                is_backdrop: false,
            },
            CoverPosterInput {
                bytes: make_synthetic_poster(240, 360, [32, 160, 210]),
                is_backdrop: false,
            },
        ];
        let mut spec = sample_spec("高分佳作", "TOP RATED");
        spec.template = CoverTemplate::LayeredFan;
        let fonts = synthetic_fonts(&spec);
        let rendered = render_cover(&spec, &posters, &fonts).unwrap();
        assert_eq!((rendered.width, rendered.height), (1920, 1080));
        assert_ne!(rendered.palette_hex, DEFAULT_COVER_BG_COLOR);
    }

    #[test]
    fn renders_all_font_scales_and_portrait_only_hero_backdrop() {
        let posters = &sample_posters()[..2];
        let mut spec = sample_spec("CINEMA SHOWCASE", "TOP RATED");
        let fonts = synthetic_fonts(&spec);

        for font_scale in CoverFontScale::ALL {
            spec.font_scale = font_scale;
            for template in CoverTemplate::ALL {
                spec.template = template;
                let rendered = render_cover(&spec, posters, &fonts).unwrap();
                assert_eq!((rendered.width, rendered.height), (1920, 1080));
                let decoded = image::load_from_memory(&rendered.bytes).unwrap();
                assert_non_uniform_image(&decoded);
            }
        }
    }

    #[test]
    fn fallback_stack_resolves_glyphs_metrics_kerning_and_outlines() {
        let latin_bytes: CoverFontBytes = Arc::from(
            build_test_ttf_bytes(&[(' ', 300), ('A', 600), ('V', 600)], &[('A', 'V', -100)])
                .into_boxed_slice(),
        );
        let cjk_bytes: CoverFontBytes =
            Arc::from(build_test_ttf_bytes(&[('华', 1000)], &[]).into_boxed_slice());

        let chain = vec![latin_bytes, cjk_bytes];
        assert!(!chain_missing_any_glyph(&chain, "AV 华"));
        assert!(chain_missing_any_glyph(&chain, "🚀"));
        let stack = FontFaceStack::parse(&chain);
        assert!(!stack.is_empty());

        let (asc, desc) = stack.primary_line_metrics(100.0);
        assert!((asc - 80.0).abs() < 0.01);
        assert!((desc - (-20.0)).abs() < 0.01);

        // Primary font owns 'A' and 'V' with negative kerning.
        let res_a = stack.resolve_glyph('A').unwrap();
        let res_v = stack.resolve_glyph('V').unwrap();
        assert_eq!(res_a.font_index, 0);
        assert_eq!(res_v.font_index, 0);
        let kern = glyph_pair_kerning(
            res_a.face,
            res_a.glyph_id.unwrap(),
            res_v.glyph_id.unwrap(),
            100.0,
        );
        assert!((kern - (-10.0)).abs() < 0.01);

        let path_a = outline_glyph_path(res_a.face, res_a.glyph_id.unwrap(), 10.0, 90.0, 100.0);
        assert!(path_a.is_some());

        // Space glyph has an advance width of 30px (300/1000 * 100) and no outline path.
        let res_space = stack.resolve_glyph(' ').unwrap();
        assert_eq!(res_space.font_index, 0);
        let space_adv = glyph_advance_width(res_space.face, res_space.glyph_id, ' ', 100.0);
        assert!((space_adv - 30.0).abs() < 0.01);
        assert!(
            outline_glyph_path(
                res_space.face,
                res_space.glyph_id.unwrap(),
                10.0,
                90.0,
                100.0
            )
            .is_none()
        );

        // CJK glyph falls back to font index 1; unmapped glyph falls back cleanly without outline.
        let res_cjk = stack.resolve_glyph('华').unwrap();
        assert_eq!(res_cjk.font_index, 1);
        assert!(res_cjk.glyph_id.is_some());

        let res_missing = stack.resolve_glyph('🚀').unwrap();
        assert!(res_missing.glyph_id.is_none());
        assert!(glyph_advance_width(res_missing.face, res_missing.glyph_id, '🚀', 100.0) > 0.0);
    }

    #[test]
    fn render_rejects_oversized_inputs_and_bounds_decoded_posters() {
        assert_eq!(MAX_POSTER_INPUT_BYTES, 32 * 1024 * 1024);
        assert_eq!(MAX_POSTER_DIMENSION, 8192);
        assert_eq!(MAX_POSTER_DECODE_ALLOC, 128 * 1024 * 1024);
        assert_eq!(MAX_DECODED_POSTERS, 12);
        assert_eq!(MAX_CARD_POSTER_EDGE, 1024);
        assert_eq!(MAX_HERO_POSTER_EDGE, 1920);
        assert_eq!(COVER_JPEG_QUALITY, 90);

        let poster = |width, height| CoverPosterInput {
            bytes: make_synthetic_poster(width, height, [215, 62, 54]),
            is_backdrop: false,
        };
        // Pad a valid JPEG so only the byte limit prevents it from being decoded.
        let mut oversized = poster(32, 32);
        oversized.bytes.resize(MAX_POSTER_INPUT_BYTES + 1, 0);
        let rejected = [oversized, poster(8193, 16), poster(16, 8193)];
        let spec = sample_spec("华", "MOVIES");
        let fonts = synthetic_fonts(&spec);
        let (empty_decoded, empty_indices) = decode_poster_inputs(&rejected, spec.template);
        assert!(empty_decoded.is_empty());
        assert!(empty_indices.is_empty());
        let rendered = render_cover(&spec, &rejected, &fonts).unwrap();
        assert_eq!(rendered.palette_hex, DEFAULT_COVER_BG_COLOR);
        assert!(rendered.used_poster_indices().is_empty());

        let mut posters = vec![poster(32, 32); 13];
        posters[0] = poster(8192, 16);
        posters[1] = poster(16, 2048);
        posters[2] = poster(2048, 16);
        posters[2].is_backdrop = true;
        let (decoded, indices) = decode_poster_inputs(&posters, CoverTemplate::HeroBackdrop);
        assert_eq!(decoded.len(), 12);
        assert_eq!(indices, (0..12).collect::<Vec<_>>());
        assert_eq!(decoded[0].image.width(), 1920);
        assert_eq!(decoded[1].image.height(), 1024);
        assert_eq!(decoded[2].image.width(), 1920);
    }

    #[test]
    fn portrait_hero_tracks_only_drawn_and_sampled_inputs() -> Result<(), super::CoverRenderError> {
        let mut spec = sample_spec("A", "");
        spec.template = CoverTemplate::HeroBackdrop;
        spec.aspect_ratio = CoverAspectRatio::Portrait2x3;
        let fonts = synthetic_fonts(&spec);
        let mut inputs = sample_posters();
        inputs.truncate(4);
        inputs.swap(0, 3);
        spec.color_mode = CoverColorMode::Custom;
        let hero = render_cover(&spec, &inputs, &fonts)?;
        assert_eq!(hero.used_poster_indices(), &[1]);
        spec.color_mode = CoverColorMode::AutoPalette;
        let automatic = render_cover(&spec, &inputs, &fonts)?;
        assert_eq!(automatic.used_poster_indices(), &[0, 1, 2, 3]);
        inputs[0].bytes.clear();
        let partial = render_cover(&spec, &inputs, &fonts)?;
        assert_eq!(partial.used_poster_indices(), &[1, 2, 3]);
        assert!(
            render_cover(&spec, &[], &fonts)?
                .used_poster_indices()
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn render_is_independent_of_host_font_directories() {
        let spec = sample_spec("华语电影", "CHINESE MOVIES");
        let fonts = synthetic_fonts(&spec);
        let rendered = render_cover(&spec, &[], &fonts).unwrap();

        // Empty chains must leave the text undrawn even on hosts with suitable fonts.
        let no_fonts = render_cover(&spec, &[], &LoadedCoverFonts::default()).unwrap();
        let no_text = render_cover(&sample_spec("", ""), &[], &fonts).unwrap();
        assert!(no_fonts.bytes == no_text.bytes);
        assert!(rendered.bytes != no_fonts.bytes);
        assert!(rendered.bytes == render_cover(&spec, &[], &fonts).unwrap().bytes);
    }

    #[test]
    fn transparent_posters_and_invalid_fonts_do_not_panic() {
        assert_eq!(MAX_FONT_FILE_BYTES, 25 * 1024 * 1024);
        let mut font = build_test_ttf_bytes(&[('A', 600)], &[]);
        font.resize(MAX_FONT_FILE_BYTES, 0);
        assert!(validate_font_bytes(&font).is_ok());
        font.push(0);
        assert!(validate_font_bytes(&font).is_err());

        let invalid: CoverFontBytes = Arc::from(&b"invalid font"[..]);
        assert!(validate_font_bytes(&invalid).is_err());
        assert!(validate_font_metrics(&invalid).is_err());
        let fonts = LoadedCoverFonts {
            title_chain: vec![Arc::clone(&invalid)],
            subtitle_chain: vec![invalid],
        };
        let mut bytes = Cursor::new(Vec::new());
        let transparent = RgbaImage::from_pixel(32, 48, Rgba([255, 0, 0, 0]));
        DynamicImage::ImageRgba8(transparent)
            .write_to(&mut bytes, ImageFormat::Png)
            .unwrap();
        let posters = [CoverPosterInput {
            bytes: bytes.into_inner(),
            is_backdrop: false,
        }];
        let spec = sample_spec("华", "A");
        let rendered = render_cover(&spec, &posters, &fonts).unwrap();
        assert_eq!(rendered.palette_hex, DEFAULT_COVER_BG_COLOR);
        let decoded = image::load_from_memory(&rendered.bytes).unwrap();
        assert_eq!(decoded.dimensions(), (1920, 1080));
    }

    #[test]
    fn simd_prescale_preserves_aspect_ratio_pixel_type_and_transparent_edges() {
        let mut resizer = super::Resizer::new();

        // Oversized RGB poster keeps native Rgb8 format and exact aspect ratio.
        let rgb_src = DynamicImage::ImageRgb8(RgbImage::from_pixel(2048, 3072, Rgb([210, 80, 40])));
        let rgb_scaled = super::prescale_poster_simd(rgb_src, 1024, &mut resizer);
        assert_eq!(rgb_scaled.color(), image::ColorType::Rgb8);
        assert_eq!(rgb_scaled.dimensions(), (683, 1024));
        let [r, g, b] = rgb_scaled.as_rgb8().unwrap().get_pixel(340, 512).0;
        assert_eq!([r, g, b], [210, 80, 40]);

        // Oversized transparent RGBA PNG keeps Rgba8 and avoids dark edge halos.
        let rgba_src = DynamicImage::ImageRgba8(RgbaImage::from_fn(2048, 128, |x, _| {
            if x < 1024 {
                Rgba([255, 255, 255, 255])
            } else {
                Rgba([0, 0, 0, 0])
            }
        }));
        let rgba_scaled = super::prescale_poster_simd(rgba_src, 1024, &mut resizer);
        assert_eq!(rgba_scaled.color(), image::ColorType::Rgba8);
        assert_eq!(rgba_scaled.dimensions(), (1024, 64));
        let edge = rgba_scaled.as_rgba8().unwrap();
        for x in 508..516 {
            let [r, g, b, a] = edge.get_pixel(x, 32).0;
            if a > 0 {
                assert!(r >= 240 && g >= 240 && b >= 240, "dark halo at x={x}");
            }
        }
        assert_eq!(edge.get_pixel(800, 32).0[3], 0);
    }
}
