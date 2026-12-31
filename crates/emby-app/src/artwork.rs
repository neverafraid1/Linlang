//! Pixel operations for resolved image plans. Each render owns its resize buffers.

pub mod assets;
pub mod remote;
mod scheduler;
use crate::image_store::format_from_content_type;
use emby_catalog::{libraries::library_fallback_primary_image_tag, presentation::stable_tag};
use emby_metadata::images::{decode_image_with_limits, read_image_dimensions_with_limits};
use fast_image_resize::{FilterType, ResizeAlg, ResizeOptions, Resizer};
use image::{
    ColorType, DynamicImage, GenericImageView, ImageError, ImageFormat, RgbImage,
    codecs::jpeg::JpegEncoder,
};
pub use scheduler::{ImageRenderPermit, RenderBucket};
use std::io::{self, Cursor};

pub const DEFAULT_JPEG_QUALITY: u8 = 90;
/// Maximum pixel count for on-demand resized output variants (DCI 4K: 4096×2160).
/// Kept separate from `MAX_RENDER_DIMENSION` (8192) so extreme single-axis Fill
/// boxes such as 8192×80 stay allowed while 8192×8192 is rejected before work.
pub const MAX_RENDER_OUTPUT_PIXELS: u64 = 4096 * 2160;
/// Maximum working-buffer allocation budget (64 MiB) for on-demand resized
/// destination pixels plus JPEG RGB compositing scratch buffers.
pub const MAX_RENDER_WORKING_MEMORY_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenderImageFormat {
    Jpeg,
    Png,
    WebP,
}

impl RenderImageFormat {
    pub fn from_request(requested: Option<&str>, source_mime: &str) -> Self {
        requested
            .and_then(|value| Self::from_extension(&value.trim().to_ascii_lowercase()))
            .or_else(|| Self::from_source_mime(source_mime))
            .unwrap_or(Self::Jpeg)
    }

    pub fn from_source_mime(source_mime: &str) -> Option<Self> {
        format_from_content_type(source_mime).and_then(Self::from_extension)
    }

    fn from_extension(extension: &str) -> Option<Self> {
        match extension {
            "jpg" | "jpeg" => Some(Self::Jpeg),
            "png" => Some(Self::Png),
            "webp" => Some(Self::WebP),
            _ => None,
        }
    }

    pub fn mime(self) -> &'static str {
        match self {
            Self::Jpeg => "image/jpeg",
            Self::Png => "image/png",
            Self::WebP => "image/webp",
        }
    }

    pub fn extension(self) -> &'static str {
        match self {
            Self::Jpeg => "jpg",
            Self::Png => "png",
            Self::WebP => "webp",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResizeGeometry {
    Fit { width: u32, height: u32 },
    Fill { width: u32, height: u32 },
}

impl ResizeGeometry {
    pub fn dimensions(self) -> (u32, u32) {
        match self {
            Self::Fit { width, height } | Self::Fill { width, height } => (width, height),
        }
    }
}

fn pixel_bytes_for_color(color: ColorType) -> u64 {
    match color {
        ColorType::L8 => 1,
        ColorType::La8 => 2,
        ColorType::Rgb8 => 3,
        ColorType::Rgba8 => 4,
        ColorType::L16 => 2,
        ColorType::La16 => 4,
        ColorType::Rgb16 => 6,
        ColorType::Rgba16 => 8,
        ColorType::Rgb32F => 12,
        ColorType::Rgba32F => 16,
        _ => 4,
    }
}

fn checked_working_memory_bytes(
    width: u32,
    height: u32,
    dst_bytes_per_pixel: u64,
    extra_bytes_per_pixel: u64,
) -> Result<(), String> {
    if width == 0
        || height == 0
        || width > assets::MAX_RENDER_DIMENSION
        || height > assets::MAX_RENDER_DIMENSION
    {
        return Err(format!(
            "Requested render dimensions {width}x{height} exceed the {}px axis limit",
            assets::MAX_RENDER_DIMENSION
        ));
    }
    let pixels = u64::from(width)
        .checked_mul(u64::from(height))
        .ok_or_else(|| "Requested render dimensions overflow pixel budget".to_owned())?;
    if pixels > MAX_RENDER_OUTPUT_PIXELS {
        return Err(format!(
            "Requested render output {width}x{height} ({pixels} pixels) exceeds the {MAX_RENDER_OUTPUT_PIXELS}-pixel budget"
        ));
    }
    let dst_bytes = pixels
        .checked_mul(dst_bytes_per_pixel)
        .ok_or_else(|| "Requested render buffer size overflows working memory budget".to_owned())?;
    let extra_bytes = pixels.checked_mul(extra_bytes_per_pixel).ok_or_else(|| {
        "Requested render scratch size overflows working memory budget".to_owned()
    })?;
    let total_bytes = dst_bytes
        .checked_add(extra_bytes)
        .ok_or_else(|| "Requested render allocation overflows working memory budget".to_owned())?;
    if total_bytes > MAX_RENDER_WORKING_MEMORY_BYTES {
        return Err(format!(
            "Requested render working memory ({total_bytes} bytes) exceeds the {MAX_RENDER_WORKING_MEMORY_BYTES}-byte budget"
        ));
    }
    Ok(())
}

fn encode_scratch_bytes_per_pixel(color: ColorType, format: RenderImageFormat) -> u64 {
    match format {
        RenderImageFormat::Jpeg => match color {
            ColorType::Rgb8 | ColorType::L8 => 0,
            // Both `composite_over_black` (alpha) and `to_rgb8` (16-bit / float)
            // allocate a full-frame Rgb8 buffer alongside the decoded image.
            _ => 3,
        },
        RenderImageFormat::WebP => match color {
            ColorType::Rgb8 | ColorType::Rgba8 => 0,
            _ if color.has_alpha() => 4,
            _ => 3,
        },
        RenderImageFormat::Png => match color {
            ColorType::Rgb32F => 3,
            ColorType::Rgba32F => 4,
            _ => 0,
        },
    }
}

fn validate_encoded_image_budget(
    image: &DynamicImage,
    format: RenderImageFormat,
) -> Result<(), ImageError> {
    let (width, height) = image.dimensions();
    checked_working_memory_bytes(
        width,
        height,
        pixel_bytes_for_color(image.color()),
        encode_scratch_bytes_per_pixel(image.color(), format),
    )
    .map_err(|reason| ImageError::IoError(io::Error::new(io::ErrorKind::InvalidData, reason)))
}

/// Validates output pixel count and working-buffer memory budget for a planned
/// on-demand render (resize or encode-only) before allocating cache keys,
/// ETags, or pixel buffers.
pub fn validate_render_output_budget(
    width: u32,
    height: u32,
    format: RenderImageFormat,
) -> Result<(), String> {
    let jpeg_composite_bpp = if format == RenderImageFormat::Jpeg {
        3
    } else {
        0
    };
    checked_working_memory_bytes(width, height, 4, jpeg_composite_bpp)
}

/// Validates a resolved [`RenderPlan`] against the on-demand output pixel and
/// working-memory budget. Original passthrough skips decode/encode and is
/// unaffected; encode-only plans validate the source's native dimensions.
pub fn validate_render_plan_budget(
    plan: RenderPlan,
    source_dimensions: Option<(u32, u32)>,
) -> Result<(), String> {
    match plan {
        RenderPlan::Original => Ok(()),
        RenderPlan::EncodeOnly { format, .. } => {
            let (width, height) = source_dimensions.ok_or_else(|| {
                "Source dimensions are required to validate encode-only render budget".to_owned()
            })?;
            validate_render_output_budget(width, height, format)
        }
        RenderPlan::Resize {
            geometry, format, ..
        } => {
            let (width, height) = geometry.dimensions();
            validate_render_output_budget(width, height, format)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenderPlan {
    Original,
    EncodeOnly {
        format: RenderImageFormat,
        jpeg_quality: Option<u8>,
    },
    Resize {
        geometry: ResizeGeometry,
        format: RenderImageFormat,
        jpeg_quality: Option<u8>,
    },
}

impl RenderPlan {
    pub fn output_mime(self, original: &'static str) -> &'static str {
        match self {
            Self::Original => original,
            Self::EncodeOnly { format, .. } | Self::Resize { format, .. } => format.mime(),
        }
    }
}

pub fn format_to_mime(format: &str) -> &'static str {
    match format.to_lowercase().as_str() {
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "bmp" => "image/bmp",
        _ => "image/jpeg",
    }
}

pub fn resize_dynamic_image(
    src: DynamicImage,
    geometry: ResizeGeometry,
) -> Result<DynamicImage, ImageError> {
    use DynamicImage::*;

    let options = ResizeOptions::new()
        .resize_alg(ResizeAlg::Convolution(FilterType::Lanczos3))
        .use_alpha(true);
    let (width, height, options) = match geometry {
        ResizeGeometry::Fit { width, height } => (width, height, options),
        ResizeGeometry::Fill { width, height } => (
            width,
            height,
            options.fit_into_destination(Some((0.5, 0.5))),
        ),
    };

    // Keep native channel counts and precision for every supported pixel type.
    let src = match src {
        ImageLuma8(_) | ImageLumaA8(_) | ImageRgb8(_) | ImageRgba8(_) | ImageLuma16(_)
        | ImageLumaA16(_) | ImageRgb16(_) | ImageRgba16(_) | ImageRgb32F(_) | ImageRgba32F(_) => {
            src
        }
        other => ImageRgba8(other.into_rgba8()),
    };
    let dst_color = src.color();
    // Defense-in-depth: validate output pixel count and checked working-buffer
    // bytes (destination pixels + worst-case JPEG RGB compositing buffer) before
    // allocating the destination image.
    checked_working_memory_bytes(width, height, pixel_bytes_for_color(dst_color), 3).map_err(
        |reason| ImageError::IoError(io::Error::new(io::ErrorKind::InvalidData, reason)),
    )?;
    let mut dst = DynamicImage::new(width, height, dst_color);
    Resizer::new()
        .resize(&src, &mut dst, &options)
        .map_err(std::io::Error::other)?;
    Ok(dst)
}

/// JPEG has no alpha. Composite straight-alpha pixels over opaque black so
/// hidden color never leaks into the output, even at partially transparent edges.
fn composite_over_black(image: &DynamicImage) -> RgbImage {
    RgbImage::from_fn(image.width(), image.height(), |x, y| {
        let [r, g, b, alpha] = image.get_pixel(x, y).0;
        let composite = |channel: u8| ((u16::from(channel) * u16::from(alpha) + 127) / 255) as u8;
        image::Rgb([r, g, b].map(composite))
    })
}

pub fn encode_dynamic_image(
    image: &DynamicImage,
    format: RenderImageFormat,
    jpeg_quality: Option<u8>,
) -> Result<(Vec<u8>, &'static str), ImageError> {
    // Re-check against the actual decoded pixel format and conversion scratch
    // requirements (e.g. alpha-to-RGB compositing for JPEG) before allocating.
    validate_encoded_image_budget(image, format)?;
    let mut output = Vec::new();
    match format {
        RenderImageFormat::Jpeg => {
            let quality = jpeg_quality.unwrap_or(DEFAULT_JPEG_QUALITY).clamp(1, 100);
            let mut encoder = JpegEncoder::new_with_quality(&mut output, quality);
            match image {
                DynamicImage::ImageRgb8(rgb) => encoder.encode_image(rgb)?,
                DynamicImage::ImageLuma8(luma) => encoder.encode_image(luma)?,
                _ if image.color().has_alpha() => {
                    encoder.encode_image(&composite_over_black(image))?
                }
                _ => encoder.encode_image(&image.to_rgb8())?,
            }
        }
        RenderImageFormat::Png => {
            image.write_to(&mut Cursor::new(&mut output), ImageFormat::Png)?;
        }
        RenderImageFormat::WebP => {
            image.write_to(&mut Cursor::new(&mut output), ImageFormat::WebP)?;
        }
    }
    Ok((output, format.mime()))
}

pub fn render_dynamic_image_with_plan(
    image: DynamicImage,
    plan: RenderPlan,
) -> Result<(Vec<u8>, &'static str), ImageError> {
    match plan {
        // A generated placeholder has pixels but no original file to stream.
        RenderPlan::Original => encode_dynamic_image(&image, RenderImageFormat::Png, None),
        RenderPlan::EncodeOnly {
            format,
            jpeg_quality,
        } => encode_dynamic_image(&image, format, jpeg_quality),
        RenderPlan::Resize {
            geometry,
            format,
            jpeg_quality,
        } => {
            let resized = resize_dynamic_image(image, geometry)?;
            encode_dynamic_image(&resized, format, jpeg_quality)
        }
    }
}

pub fn render_bytes_with_plan(
    source: Vec<u8>,
    source_mime: &str,
    plan: RenderPlan,
) -> Result<(Vec<u8>, &'static str), ImageError> {
    match plan {
        RenderPlan::Original => {
            let mime = format_from_content_type(source_mime)
                .map(format_to_mime)
                .unwrap_or("image/jpeg");
            return Ok((source, mime));
        }
        RenderPlan::EncodeOnly { format, .. } => {
            let (width, height) = read_image_dimensions_with_limits(&source)?;
            validate_render_output_budget(width, height, format).map_err(|reason| {
                ImageError::IoError(io::Error::new(io::ErrorKind::InvalidData, reason))
            })?;
        }
        RenderPlan::Resize {
            geometry, format, ..
        } => {
            let (width, height) = geometry.dimensions();
            validate_render_output_budget(width, height, format).map_err(|reason| {
                ImageError::IoError(io::Error::new(io::ErrorKind::InvalidData, reason))
            })?;
        }
    }
    let image = decode_image_with_limits(&source)?;
    drop(source);
    render_dynamic_image_with_plan(image, plan)
}

pub fn build_library_placeholder_image(library_id: i64) -> DynamicImage {
    let tag = library_fallback_primary_image_tag(library_id);
    let bytes = tag.as_bytes();
    let width = 512;
    let height = 288;
    let byte = |idx: usize| bytes.get(idx).copied().unwrap_or(b'0');
    let base = [
        36 + (byte(0) % 80),
        48 + (byte(5) % 80),
        60 + (byte(10) % 80),
    ];
    let accent = [
        96 + (byte(3) % 120),
        96 + (byte(8) % 120),
        96 + (byte(13) % 120),
    ];
    let img = image::ImageBuffer::from_fn(width, height, |x, y| {
        let mix = (((x * 255) / width + (y * 255) / height) / 2) as u8;
        let band = if x > width / 7 && x < width / 7 + 18 {
            34
        } else {
            0
        };
        image::Rgba([
            base[0].saturating_add(((accent[0] as u16 * mix as u16) / 512) as u8),
            base[1].saturating_add(((accent[1] as u16 * mix as u16) / 512) as u8),
            base[2].saturating_add(((accent[2] as u16 * mix as u16) / 512) as u8),
            255u8.saturating_sub(band),
        ])
    });
    DynamicImage::ImageRgba8(img)
}

pub fn build_person_placeholder_image(seed: &str) -> DynamicImage {
    let tag = stable_tag(seed);
    let bytes = tag.as_bytes();
    let width = 300;
    let height = 450;
    let color = |idx: usize, base: u8, span: u8| {
        base.saturating_add(bytes.get(idx).copied().unwrap_or(b'0') % span)
    };
    let base = [color(0, 42, 62), color(5, 48, 58), color(10, 56, 54)];
    let accent = [color(3, 112, 90), color(8, 118, 86), color(13, 126, 78)];
    let img = image::ImageBuffer::from_fn(width, height, |x, y| {
        let mix = (((x * 255) / width + (y * 255) / height) / 2) as u8;
        let center_x = width / 2;
        let head_center_y = height / 3;
        let dx = x.abs_diff(center_x);
        let dy = y.abs_diff(head_center_y);
        let head = dx * dx + dy * dy < 54 * 54;
        let body = y > height / 2 && x > width / 5 && x < width - width / 5;
        let mut px = [
            base[0].saturating_add(((accent[0] as u16 * mix as u16) / 640) as u8),
            base[1].saturating_add(((accent[1] as u16 * mix as u16) / 640) as u8),
            base[2].saturating_add(((accent[2] as u16 * mix as u16) / 640) as u8),
            255,
        ];
        if head || body {
            px[0] = px[0].saturating_add(32);
            px[1] = px[1].saturating_add(32);
            px[2] = px[2].saturating_add(32);
        }
        image::Rgba(px)
    });
    DynamicImage::ImageRgba8(img)
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{Rgb, Rgba, RgbaImage};

    #[test]
    fn simd_resize_downscales_rgb8_and_crops_fill_centered() {
        let source = DynamicImage::new_rgb8(640, 360);
        let (jpeg, mime) =
            encode_dynamic_image(&source, RenderImageFormat::Jpeg, Some(90)).unwrap();
        let plan = RenderPlan::Resize {
            geometry: ResizeGeometry::Fit {
                width: 100,
                height: 56,
            },
            format: RenderImageFormat::Jpeg,
            jpeg_quality: Some(90),
        };
        let (resized, mime) = render_bytes_with_plan(jpeg, mime, plan).unwrap();
        assert_eq!(mime, "image/jpeg");
        assert_eq!(image::guess_format(&resized).unwrap(), ImageFormat::Jpeg);
        assert_eq!(
            image::load_from_memory(&resized).unwrap().dimensions(),
            (100, 56)
        );

        let bordered = RgbImage::from_fn(400, 200, |x, _| {
            if (100..300).contains(&x) {
                Rgb([0, 255, 0])
            } else {
                Rgb([255, 0, 0])
            }
        });
        let cropped = resize_dynamic_image(
            DynamicImage::ImageRgb8(bordered),
            ResizeGeometry::Fill {
                width: 100,
                height: 100,
            },
        )
        .unwrap();
        let pixels = cropped.as_rgb8().unwrap();
        assert_eq!(pixels.dimensions(), (100, 100));
        for x in [5, 50, 94] {
            assert_eq!(pixels.get_pixel(x, 50), &Rgb([0, 255, 0]));
        }
    }

    #[test]
    fn resize_preserves_native_pixel_types_and_each_can_encode_to_jpeg() {
        let geometry = ResizeGeometry::Fit {
            width: 8,
            height: 8,
        };
        for color in [
            ColorType::L8,
            ColorType::La8,
            ColorType::Rgb8,
            ColorType::Rgba8,
            ColorType::L16,
            ColorType::La16,
            ColorType::Rgb16,
            ColorType::Rgba16,
            ColorType::Rgb32F,
            ColorType::Rgba32F,
        ] {
            let image = DynamicImage::new(16, 16, color);
            let resized = resize_dynamic_image(image, geometry).unwrap();
            assert_eq!(resized.color(), color);
            let (jpeg, _) = encode_dynamic_image(&resized, RenderImageFormat::Jpeg, None).unwrap();
            assert_eq!(image::load_from_memory(&jpeg).unwrap().dimensions(), (8, 8));
        }
    }

    #[test]
    fn simd_resize_preserves_transparent_edges_without_dark_halo_and_composites_png_to_jpeg() {
        let logo = RgbaImage::from_fn(64, 32, |x, _| {
            if x < 32 {
                Rgba([255, 255, 255, 255])
            } else {
                Rgba([0, 0, 0, 0])
            }
        });
        let resized = resize_dynamic_image(
            DynamicImage::ImageRgba8(logo),
            ResizeGeometry::Fit {
                width: 32,
                height: 16,
            },
        )
        .unwrap();
        let edge = resized.as_rgba8().unwrap();
        let mut has_partial_alpha = false;
        for x in 12..20 {
            let [r, g, b, alpha] = edge.get_pixel(x, 8).0;
            if alpha > 0 {
                has_partial_alpha |= alpha < 255;
                assert!(r >= 230 && g >= 230 && b >= 230, "dark edge at x={x}");
            }
        }
        assert!(has_partial_alpha);

        let transparent_green = RgbaImage::from_fn(64, 32, |x, _| {
            if x < 32 {
                Rgba([0, 255, 0, 0])
            } else {
                Rgba([255, 255, 255, 255])
            }
        });
        let (jpeg, mime) = encode_dynamic_image(
            &DynamicImage::ImageRgba8(transparent_green),
            RenderImageFormat::Jpeg,
            Some(90),
        )
        .unwrap();
        assert_eq!(mime, "image/jpeg");
        let decoded = image::load_from_memory(&jpeg).unwrap().into_rgb8();
        assert!(decoded.get_pixel(8, 16).0.iter().all(|&v| v < 20));
        assert!(decoded.get_pixel(48, 16).0.iter().all(|&v| v > 235));
    }

    #[test]
    fn partial_alpha_rounds_over_black_for_jpeg_and_survives_webp_conversion() {
        let pixel = Rgba([201, 100, 5, 128]);
        let image = DynamicImage::ImageRgba8(RgbaImage::from_pixel(4, 2, pixel));
        assert_eq!(composite_over_black(&image).get_pixel(0, 0).0, [101, 50, 3]);

        let (png, mime) = encode_dynamic_image(&image, RenderImageFormat::Png, None).unwrap();
        let plan = RenderPlan::EncodeOnly {
            format: RenderImageFormat::WebP,
            jpeg_quality: None,
        };
        let (webp, mime) = render_bytes_with_plan(png, mime, plan).unwrap();
        assert_eq!(mime, "image/webp");
        assert_eq!(image::guess_format(&webp).unwrap(), ImageFormat::WebP);
        let decoded = image::load_from_memory(&webp).unwrap();
        assert_eq!(decoded.dimensions(), (4, 2));
        assert_eq!(decoded.get_pixel(0, 0), pixel);
    }

    #[test]
    fn placeholder_builders_generate_direct_dynamic_images() {
        let library = build_library_placeholder_image(42);
        let person = build_person_placeholder_image("actor");
        assert_eq!(library.dimensions(), (512, 288));
        assert_eq!(person.dimensions(), (300, 450));
        assert_eq!(library.as_rgba8().unwrap().get_pixel(74, 0)[3], 221);
        assert_eq!(person.as_rgba8().unwrap().get_pixel(150, 150)[3], 255);
        let (png, mime) = render_dynamic_image_with_plan(library, RenderPlan::Original).unwrap();
        assert_eq!(mime, "image/png");
        assert_eq!(image::guess_format(&png).unwrap(), ImageFormat::Png);
    }

    #[test]
    fn original_bytes_skip_decode_and_keep_the_source_mime() {
        let source = b"GIF89a".to_vec();
        let (bytes, mime) =
            render_bytes_with_plan(source, "image/gif", RenderPlan::Original).unwrap();
        assert_eq!(bytes, b"GIF89a");
        assert_eq!(mime, "image/gif");
    }

    #[test]
    fn render_output_budget_allows_fill_within_budget_and_rejects_oversized_allocations() {
        // 8192×80 Fill (655,360 pixels) and 3840×2160 / 4096×2160 (4K) fit cleanly.
        for (geometry, format) in [
            (
                ResizeGeometry::Fill {
                    width: assets::MAX_RENDER_DIMENSION,
                    height: 80,
                },
                RenderImageFormat::Png,
            ),
            (
                ResizeGeometry::Fit {
                    width: 3840,
                    height: 2160,
                },
                RenderImageFormat::Jpeg,
            ),
            (
                ResizeGeometry::Fill {
                    width: 4096,
                    height: 2160,
                },
                RenderImageFormat::Jpeg,
            ),
        ] {
            let plan = RenderPlan::Resize {
                geometry,
                format,
                jpeg_quality: (format == RenderImageFormat::Jpeg).then_some(90),
            };
            assert!(
                validate_render_plan_budget(plan, Some((50, 50))).is_ok(),
                "expected {geometry:?} ({format:?}) within budget"
            );
        }

        // Original passthrough is unaffected even for oversized native dimensions.
        assert!(
            validate_render_plan_budget(
                RenderPlan::Original,
                Some((assets::MAX_RENDER_DIMENSION, assets::MAX_RENDER_DIMENSION)),
            )
            .is_ok()
        );
        assert!(validate_render_plan_budget(RenderPlan::Original, None).is_ok());

        // 8192×80 actually resizes cleanly in resize_dynamic_image too.
        let wide = resize_dynamic_image(
            DynamicImage::new_rgb8(50, 50),
            ResizeGeometry::Fill {
                width: assets::MAX_RENDER_DIMENSION,
                height: 80,
            },
        )
        .unwrap();
        assert_eq!(wide.dimensions(), (assets::MAX_RENDER_DIMENSION, 80));

        // 8192×8192 exceeds both pixel and working-memory budgets and is rejected
        // both during planning and inside resize_dynamic_image without allocating.
        let huge = ResizeGeometry::Fill {
            width: assets::MAX_RENDER_DIMENSION,
            height: assets::MAX_RENDER_DIMENSION,
        };
        assert!(
            validate_render_plan_budget(
                RenderPlan::Resize {
                    geometry: huge,
                    format: RenderImageFormat::Jpeg,
                    jpeg_quality: Some(90),
                },
                Some((50, 50)),
            )
            .is_err()
        );
        let err = resize_dynamic_image(DynamicImage::new_rgb8(50, 50), huge).unwrap_err();
        assert!(matches!(
            err,
            ImageError::IoError(io_err) if io_err.kind() == io::ErrorKind::InvalidData
        ));

        // High-precision pixel formats (Rgba32F: 16 bpp + 3 bpp composite) hit the
        // checked 64 MiB working-memory cap even below MAX_RENDER_OUTPUT_PIXELS.
        let high_bpp = resize_dynamic_image(
            DynamicImage::new(16, 16, ColorType::Rgba32F),
            ResizeGeometry::Fill {
                width: 2048,
                height: 2048,
            },
        );
        assert!(matches!(
            high_bpp,
            Err(ImageError::IoError(io_err)) if io_err.kind() == io::ErrorKind::InvalidData
        ));
    }

    #[test]
    fn encode_only_enforces_pixel_and_actual_color_working_memory_budgets() {
        let encode_jpeg = RenderPlan::EncodeOnly {
            format: RenderImageFormat::Jpeg,
            jpeg_quality: Some(90),
        };
        let encode_webp = RenderPlan::EncodeOnly {
            format: RenderImageFormat::WebP,
            jpeg_quality: None,
        };

        // Planning checks native dimensions for EncodeOnly (fail-closed if unknown).
        assert!(validate_render_plan_budget(encode_jpeg, None).is_err());
        assert!(validate_render_plan_budget(encode_jpeg, Some((4096, 2160))).is_ok());
        assert!(
            validate_render_plan_budget(encode_jpeg, Some((assets::MAX_RENDER_DIMENSION, 80)))
                .is_ok()
        );
        assert!(validate_render_plan_budget(encode_jpeg, Some((5000, 5000))).is_err());
        assert!(validate_render_plan_budget(encode_webp, Some((5000, 5000))).is_err());

        // Compressible 5000×5000 grayscale-alpha PNG -> JPEG is rejected BEFORE
        // decoding pixels (and before allocating a 75 MB RGB composite buffer).
        let mut la8_png = Vec::new();
        DynamicImage::new(5000, 5000, ColorType::La8)
            .write_to(&mut Cursor::new(&mut la8_png), ImageFormat::Png)
            .unwrap();
        let bytes_err =
            render_bytes_with_plan(la8_png.clone(), "image/png", encode_jpeg).unwrap_err();
        assert!(matches!(
            bytes_err,
            ImageError::IoError(io_err) if io_err.kind() == io::ErrorKind::InvalidData
        ));

        // Original passthrough of the exact same 5000×5000 PNG skips decode/encode.
        let (passthrough, mime) =
            render_bytes_with_plan(la8_png.clone(), "image/png", RenderPlan::Original).unwrap();
        assert_eq!(mime, "image/png");
        assert_eq!(passthrough, la8_png);

        // Post-decode actual pixel-format check catches high-precision images
        // whose pixel count fits <= 4K but whose decoded + conversion scratch
        // exceeds the 64 MiB working-memory cap (e.g. 2500×2500 Rgba16 -> JPEG:
        // 6.25M * (8 + 3) = 68.75 MB > 64 MiB; 2048×2048 Rgba32F -> JPEG: 79.7 MB).
        for (width, height, color, format) in [
            (2500, 2500, ColorType::Rgba16, RenderImageFormat::Jpeg),
            (2048, 2048, ColorType::Rgba32F, RenderImageFormat::Jpeg),
            (4096, 2160, ColorType::La16, RenderImageFormat::WebP),
        ] {
            let img = DynamicImage::new(width, height, color);
            let err = encode_dynamic_image(&img, format, Some(90)).unwrap_err();
            assert!(
                matches!(
                    err,
                    ImageError::IoError(io_err) if io_err.kind() == io::ErrorKind::InvalidData
                ),
                "expected {width}x{height} {color:?} -> {format:?} to exceed 64 MiB budget"
            );
        }
    }
}

mod cleanup;
pub use cleanup::remove_unreferenced_image_paths;
pub struct ArtworkStore;
#[async_trait::async_trait]
impl emby_scraping::artwork::ArtworkPort for ArtworkStore {
    async fn remove_unreferenced(
        &self,
        pool: &emby_db::PgPool,
        cache_dir: &std::path::Path,
        paths: &[String],
    ) -> emby_db::DbResult<u64> {
        remove_unreferenced_image_paths(pool, cache_dir, paths).await
    }
}
