//! Font validation and glyph layout over caller-supplied bytes.

use std::sync::Arc;

use tiny_skia::{Path as SkiaPath, PathBuilder};
use ttf_parser::{Face, GlyphId, OutlineBuilder};

/// Maximum allowed uploaded or loaded font file size (25 MiB).
pub const MAX_FONT_FILE_BYTES: usize = 25 * 1024 * 1024;

/// Zero-copy reference-counted raw TrueType/OpenType font bytes.
pub type CoverFontBytes = Arc<[u8]>;

/// Ordered raw font byte fallback stacks loaded for a cover render pass.
#[derive(Default, Clone)]
pub struct LoadedCoverFonts {
    pub title_chain: Vec<CoverFontBytes>,
    pub subtitle_chain: Vec<CoverFontBytes>,
}

/// Borrowed zero-copy stack of parsed `ttf_parser::Face` views over [`CoverFontBytes`].
pub(crate) struct FontFaceStack<'a> {
    faces: Vec<Face<'a>>,
}

/// Resolved glyph ownership within a [`FontFaceStack`].
#[derive(Clone, Copy)]
pub(crate) struct ResolvedGlyph<'s, 'a> {
    pub font_index: usize,
    pub face: &'s Face<'a>,
    pub glyph_id: Option<GlyphId>,
}

impl<'a> FontFaceStack<'a> {
    /// Parse zero-copy OpenType/TrueType table headers for each font in `chain`.
    pub(crate) fn parse(chain: &'a [CoverFontBytes]) -> Self {
        let faces = chain
            .iter()
            .filter_map(|bytes| Face::parse(bytes, 0).ok())
            .collect();
        Self { faces }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.faces.is_empty()
    }

    pub(crate) fn primary_line_metrics(&self, px_size: f32) -> (f32, f32) {
        if let Some(first) = self.faces.first() {
            scaled_line_metrics(first, px_size)
        } else {
            (px_size * 0.82, -px_size * 0.18)
        }
    }

    /// Select the first font in the fallback stack that owns a non-zero `GlyphId`
    /// for `ch`, or fall back cleanly to the primary face with `glyph_id: None`
    /// for missing glyphs or unmapped whitespace.
    pub(crate) fn resolve_glyph<'s>(&'s self, ch: char) -> Option<ResolvedGlyph<'s, 'a>> {
        let first = self.faces.first()?;
        for (font_index, face) in self.faces.iter().enumerate() {
            if let Some(gid) = face.glyph_index(ch)
                && gid.0 != 0
            {
                return Some(ResolvedGlyph {
                    font_index,
                    face,
                    glyph_id: Some(gid),
                });
            }
        }
        Some(ResolvedGlyph {
            font_index: 0,
            face: first,
            glyph_id: None,
        })
    }
}

/// Compute the font-unit-to-pixel scale factor for `px_size`.
#[inline]
pub(crate) fn face_scale(face: &Face<'_>, px_size: f32) -> f32 {
    px_size / f32::from(face.units_per_em().max(1))
}

/// Compute scaled `(ascender, descender)` in pixels for `px_size`.
pub(crate) fn scaled_line_metrics(face: &Face<'_>, px_size: f32) -> (f32, f32) {
    let scale = face_scale(face, px_size);
    let ascender = f32::from(face.ascender()) * scale;
    let descender = f32::from(face.descender()) * scale;
    if ascender > 0.0 {
        let normalized_descender = if descender > 0.0 {
            -descender
        } else {
            descender
        };
        (ascender, normalized_descender)
    } else {
        (px_size * 0.82, -px_size * 0.18)
    }
}

/// Compute scaled horizontal advance width for `glyph_id`, falling back to
/// `0.5 * px_size` for narrow whitespace or `px_size` for full-width/CJK characters.
pub(crate) fn glyph_advance_width(
    face: &Face<'_>,
    glyph_id: Option<GlyphId>,
    ch: char,
    px_size: f32,
) -> f32 {
    let scale = face_scale(face, px_size);
    if let Some(gid) = glyph_id
        && let Some(adv) = face.glyph_hor_advance(gid)
    {
        let scaled = f32::from(adv) * scale;
        if scaled > 0.0 || !ch.is_whitespace() {
            return scaled;
        }
    }
    default_char_advance(ch, px_size)
}

fn default_char_advance(ch: char, px_size: f32) -> f32 {
    if is_fullwidth_or_cjk(ch) {
        px_size
    } else if ch.is_whitespace() {
        px_size * 0.5
    } else {
        px_size * 0.55
    }
}

fn is_fullwidth_or_cjk(ch: char) -> bool {
    matches!(
        ch,
        '\u{2E80}'..='\u{9FFF}'
            | '\u{AC00}'..='\u{D7AF}'
            | '\u{F900}'..='\u{FAFF}'
            | '\u{FE30}'..='\u{FE4F}'
            | '\u{FF01}'..='\u{FF60}'
            | '\u{FFE0}'..='\u{FFE6}'
            | '\u{20000}'..='\u{323AF}'
    )
}

/// Sum horizontal non-cross-stream kerning adjustments between consecutive glyphs
/// belonging to the same font face.
pub(crate) fn glyph_pair_kerning(
    face: &Face<'_>,
    prev_id: GlyphId,
    curr_id: GlyphId,
    px_size: f32,
) -> f32 {
    let Some(kern_table) = face.tables().kern else {
        return 0.0;
    };
    let scale = face_scale(face, px_size);
    let mut total_units = 0i32;
    for subtable in kern_table.subtables {
        if subtable.horizontal
            && !subtable.has_cross_stream
            && !subtable.variable
            && let Some(kern_units) = subtable.glyphs_kerning(prev_id, curr_id)
        {
            total_units += i32::from(kern_units);
        }
    }
    total_units as f32 * scale
}

/// Adapter translating font design-unit outlines (+Y up) directly into a
/// `tiny_skia::PathBuilder` in canvas coordinates (+Y down from `baseline_y`).
pub(crate) struct OutlineSink<'a> {
    builder: &'a mut PathBuilder,
    pen_x: f32,
    baseline_y: f32,
    scale: f32,
}

impl<'a> OutlineSink<'a> {
    pub(crate) fn new(
        builder: &'a mut PathBuilder,
        pen_x: f32,
        baseline_y: f32,
        scale: f32,
    ) -> Self {
        Self {
            builder,
            pen_x,
            baseline_y,
            scale,
        }
    }

    #[inline]
    fn tx(&self, x: f32) -> f32 {
        self.pen_x + x * self.scale
    }

    #[inline]
    fn ty(&self, y: f32) -> f32 {
        self.baseline_y - y * self.scale
    }
}

impl OutlineBuilder for OutlineSink<'_> {
    fn move_to(&mut self, x: f32, y: f32) {
        self.builder.move_to(self.tx(x), self.ty(y));
    }

    fn line_to(&mut self, x: f32, y: f32) {
        self.builder.line_to(self.tx(x), self.ty(y));
    }

    fn quad_to(&mut self, x1: f32, y1: f32, x: f32, y: f32) {
        self.builder
            .quad_to(self.tx(x1), self.ty(y1), self.tx(x), self.ty(y));
    }

    fn curve_to(&mut self, x1: f32, y1: f32, x2: f32, y2: f32, x: f32, y: f32) {
        self.builder.cubic_to(
            self.tx(x1),
            self.ty(y1),
            self.tx(x2),
            self.ty(y2),
            self.tx(x),
            self.ty(y),
        );
    }

    fn close(&mut self) {
        self.builder.close();
    }
}

/// Extract a single glyph's vector outline positioned at `(pen_x, baseline_y)`.
/// Returns `None` cleanly for whitespace or contour-less glyphs.
pub(crate) fn outline_glyph_path(
    face: &Face<'_>,
    glyph_id: GlyphId,
    pen_x: f32,
    baseline_y: f32,
    px_size: f32,
) -> Option<SkiaPath> {
    let scale = face_scale(face, px_size);
    if scale <= 0.0 || !scale.is_finite() {
        return None;
    }
    let mut pb = PathBuilder::new();
    let mut sink = OutlineSink::new(&mut pb, pen_x, baseline_y, scale);
    let _bbox = face.outline_glyph(glyph_id, &mut sink)?;
    pb.finish()
}

fn parse_font_with_metrics(bytes: &[u8]) -> Result<Face<'_>, String> {
    if bytes.is_empty() {
        return Err("Font file is empty".to_string());
    }
    if bytes.len() > MAX_FONT_FILE_BYTES {
        return Err(format!(
            "Font file exceeds the {} MiB limit",
            MAX_FONT_FILE_BYTES / 1024 / 1024
        ));
    }
    let face = Face::parse(bytes, 0).map_err(|err| format!("Invalid font file: {err}"))?;
    if face.number_of_glyphs() == 0 || face.units_per_em() == 0 {
        return Err("Font file has invalid glyph or EM metrics".to_string());
    }
    Ok(face)
}

/// Validate the size and metrics of a font for the host cache.
pub fn validate_font_metrics(bytes: &[u8]) -> Result<(), String> {
    parse_font_with_metrics(bytes).map(|_| ())
}

/// Uploaded fonts must also provide a Unicode character map.
pub fn validate_font_bytes(bytes: &[u8]) -> Result<(), String> {
    let face = parse_font_with_metrics(bytes)?;
    if !face_has_unicode_cmap(&face) {
        return Err("Font file contains no character mappings".to_string());
    }
    Ok(())
}

fn face_has_unicode_cmap(face: &Face<'_>) -> bool {
    let Some(cmap) = face.tables().cmap else {
        return false;
    };
    for subtable in cmap.subtables {
        if subtable.is_unicode() {
            return true;
        }
    }
    false
}

/// Return true if any non-whitespace character lacks a glyph in every face.
pub fn chain_missing_any_glyph(chain: &[CoverFontBytes], text: &str) -> bool {
    if text.chars().all(char::is_whitespace) {
        return false;
    }
    let faces: Vec<Face<'_>> = chain
        .iter()
        .filter_map(|bytes| Face::parse(bytes, 0).ok())
        .collect();
    if faces.is_empty() {
        return true;
    }
    text.chars()
        .filter(|ch| !ch.is_whitespace())
        .any(|ch| !faces.iter().any(|face| face_has_glyph(face, ch)))
}

#[inline]
fn face_has_glyph(face: &Face<'_>, ch: char) -> bool {
    face.glyph_index(ch).is_some_and(|gid| gid.0 != 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::build_test_ttf_bytes;

    #[test]
    fn validate_font_bytes_accepts_valid_ttf_and_rejects_invalid_inputs() {
        let font = build_test_ttf_bytes(&[(' ', 300), ('A', 600), ('华', 1000)], &[]);
        assert!(validate_font_bytes(&font).is_ok());
        assert!(validate_font_metrics(&font).is_ok());
        for invalid in [&[][..], &b"not a valid font file"[..], &font[..24]] {
            assert!(validate_font_bytes(invalid).is_err());
            assert!(validate_font_metrics(invalid).is_err());
        }
        let oversized = vec![0; MAX_FONT_FILE_BYTES + 1];
        assert!(validate_font_metrics(&oversized).is_err());
        assert!(validate_font_bytes(&oversized).is_err());
    }

    #[test]
    fn only_uploads_require_a_unicode_cmap() {
        let mut font = build_test_ttf_bytes(&[('A', 600)], &[]);
        // Rename the first table without changing the metrics or its data.
        assert_eq!(&font[12..16], b"cmap");
        font[12..16].copy_from_slice(b"CMAP");
        assert!(validate_font_metrics(&font).is_ok());
        assert_eq!(
            validate_font_bytes(&font).unwrap_err(),
            "Font file contains no character mappings"
        );
    }

    #[test]
    fn chain_missing_any_glyph_ignores_whitespace_and_skips_invalid_faces() {
        let chain: Vec<CoverFontBytes> = vec![
            Arc::from(&b"invalid"[..]),
            Arc::from(build_test_ttf_bytes(&[('A', 600)], &[])),
            Arc::from(build_test_ttf_bytes(&[('华', 1000)], &[])),
        ];
        assert!(!chain_missing_any_glyph(&[], " \t\n"));
        assert!(chain_missing_any_glyph(&[], "A"));
        assert!(chain_missing_any_glyph(&chain[..1], "A"));
        assert!(chain_missing_any_glyph(&chain[..2], "A 华"));
        assert!(!chain_missing_any_glyph(&chain, "A 华"));
        assert!(chain_missing_any_glyph(&chain, "A 华🚀"));
    }
}
