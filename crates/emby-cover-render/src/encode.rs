use std::io::Cursor;

use image::{DynamicImage, ImageFormat, RgbImage, codecs::jpeg::JpegEncoder};
use tiny_skia::Pixmap;

use crate::{CoverImageFormat, CoverRenderError};

pub(crate) const COVER_JPEG_QUALITY: u8 = 90;

pub(crate) fn encode_canvas(
    canvas: &Pixmap,
    format: CoverImageFormat,
) -> Result<Vec<u8>, CoverRenderError> {
    let width = canvas.width();
    let height = canvas.height();
    let mut rgb_bytes = Vec::with_capacity(width as usize * height as usize * 3);
    for px in canvas.pixels() {
        let c = px.demultiply();
        rgb_bytes.push(c.red());
        rgb_bytes.push(c.green());
        rgb_bytes.push(c.blue());
    }
    let rgb = RgbImage::from_raw(width, height, rgb_bytes).ok_or_else(|| {
        CoverRenderError::ImageEncode("Failed to assemble RGB buffer from canvas".to_string())
    })?;

    let mut out = Vec::new();
    match format {
        CoverImageFormat::Jpeg => {
            let mut encoder = JpegEncoder::new_with_quality(&mut out, COVER_JPEG_QUALITY);
            encoder
                .encode_image(&rgb)
                .map_err(|err| CoverRenderError::ImageEncode(err.to_string()))?;
        }
        CoverImageFormat::Webp => {
            DynamicImage::ImageRgb8(rgb)
                .write_to(&mut Cursor::new(&mut out), ImageFormat::WebP)
                .map_err(|err| CoverRenderError::ImageEncode(err.to_string()))?;
        }
    }
    Ok(out)
}
