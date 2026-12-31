//! Visual inputs and output of the cover renderer.

use serde::{Deserialize, Serialize};

pub const DEFAULT_COVER_BG_COLOR: &str = "#182235";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoverTemplate {
    #[default]
    DiagonalCollage,
    LayeredFan,
    HeroBackdrop,
    GridCollage,
}

impl CoverTemplate {
    pub const ALL: [Self; 4] = [
        Self::DiagonalCollage,
        Self::LayeredFan,
        Self::HeroBackdrop,
        Self::GridCollage,
    ];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum CoverAspectRatio {
    #[default]
    #[serde(rename = "landscape_16x9", alias = "landscape16x9", alias = "16:9")]
    Landscape16x9,
    #[serde(rename = "portrait_2x3", alias = "portrait2x3", alias = "2:3")]
    Portrait2x3,
}

impl CoverAspectRatio {
    pub const ALL: [Self; 2] = [Self::Landscape16x9, Self::Portrait2x3];

    pub const fn dimensions(self) -> (u32, u32) {
        match self {
            Self::Landscape16x9 => (1920, 1080),
            Self::Portrait2x3 => (1000, 1500),
        }
    }

    pub const fn is_portrait(self) -> bool {
        matches!(self, Self::Portrait2x3)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoverColorMode {
    #[default]
    AutoPalette,
    Custom,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoverFontScale {
    Compact,
    #[default]
    Standard,
    Large,
}

impl CoverFontScale {
    pub const ALL: [Self; 3] = [Self::Compact, Self::Standard, Self::Large];

    pub const fn multiplier(self) -> f32 {
        match self {
            Self::Compact => 0.84,
            Self::Standard => 1.0,
            Self::Large => 1.18,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoverImageFormat {
    #[default]
    Jpeg,
    Webp,
}

impl CoverImageFormat {
    pub const ALL: [Self; 2] = [Self::Jpeg, Self::Webp];

    pub const fn content_type(self) -> &'static str {
        match self {
            Self::Jpeg => "image/jpeg",
            Self::Webp => "image/webp",
        }
    }

    pub const fn extension(self) -> &'static str {
        match self {
            Self::Jpeg => "jpg",
            Self::Webp => "webp",
        }
    }
}

/// Validate a 6-digit `#RRGGBB` hex color string.
pub fn is_valid_hex_color(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 7 && bytes[0] == b'#' && bytes[1..].iter().all(u8::is_ascii_hexdigit)
}

/// Trim and normalize a `#RRGGBB` hex color string to uppercase `#RRGGBB`.
pub fn normalize_hex_color(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if is_valid_hex_color(trimmed) {
        Some(trimmed.to_ascii_uppercase())
    } else {
        None
    }
}

/// Raw source artwork bytes supplied to the cover renderer.
#[derive(Debug, Clone)]
pub struct CoverPosterInput {
    pub bytes: Vec<u8>,
    pub is_backdrop: bool,
}

/// Complete rendering specification for a library or collection cover.
#[derive(Debug, Clone)]
pub struct CoverRenderSpec {
    pub template: CoverTemplate,
    pub aspect_ratio: CoverAspectRatio,
    pub title: String,
    pub subtitle: String,
    pub font_scale: CoverFontScale,
    pub color_mode: CoverColorMode,
    pub bg_color: String,
    pub output_format: CoverImageFormat,
}

impl Default for CoverRenderSpec {
    fn default() -> Self {
        Self {
            template: CoverTemplate::default(),
            aspect_ratio: CoverAspectRatio::default(),
            title: String::new(),
            subtitle: String::new(),
            font_scale: CoverFontScale::default(),
            color_mode: CoverColorMode::default(),
            bg_color: DEFAULT_COVER_BG_COLOR.to_string(),
            output_format: CoverImageFormat::default(),
        }
    }
}

/// Encoded cover image output plus resolved canvas metadata.
#[derive(Debug, Clone)]
pub struct RenderedCover {
    pub bytes: Vec<u8>,
    pub content_type: &'static str,
    pub width: u32,
    pub height: u32,
    pub palette_hex: String,
    /// Original indices used for pixels or palette, in ascending order.
    /// Keep the public field name for callers constructing synthetic renders.
    pub decoded_poster_indices: Vec<usize>,
}

impl RenderedCover {
    pub fn used_poster_indices(&self) -> &[usize] {
        &self.decoded_poster_indices
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{from_value, json, to_value};

    #[test]
    fn aspect_ratios_accept_aliases_and_serialize_canonically() {
        for (ratio, canonical, aliases) in [
            (
                CoverAspectRatio::Landscape16x9,
                "landscape_16x9",
                ["landscape16x9", "16:9"],
            ),
            (
                CoverAspectRatio::Portrait2x3,
                "portrait_2x3",
                ["portrait2x3", "2:3"],
            ),
        ] {
            for value in [canonical, aliases[0], aliases[1]] {
                assert_eq!(from_value::<CoverAspectRatio>(json!(value)).unwrap(), ratio);
            }
            assert_eq!(to_value(ratio).unwrap(), canonical);
        }
    }

    #[test]
    fn visual_settings_preserve_defaults_and_snake_case_names() {
        let spec = CoverRenderSpec::default();
        assert_eq!(to_value(spec.template).unwrap(), "diagonal_collage");
        assert_eq!(to_value(spec.aspect_ratio).unwrap(), "landscape_16x9");
        assert_eq!(to_value(spec.font_scale).unwrap(), "standard");
        assert_eq!(to_value(spec.color_mode).unwrap(), "auto_palette");
        assert_eq!(to_value(spec.output_format).unwrap(), "jpeg");
        assert_eq!(spec.bg_color, "#182235");
        assert!(spec.title.is_empty() && spec.subtitle.is_empty());
        assert_eq!(
            to_value(CoverTemplate::ALL).unwrap(),
            json!([
                "diagonal_collage",
                "layered_fan",
                "hero_backdrop",
                "grid_collage"
            ])
        );
        assert_eq!(
            to_value(CoverFontScale::ALL).unwrap(),
            json!(["compact", "standard", "large"])
        );
        assert_eq!(to_value(CoverColorMode::Custom).unwrap(), "custom");
        assert_eq!(
            to_value(CoverImageFormat::ALL).unwrap(),
            json!(["jpeg", "webp"])
        );
    }

    #[test]
    fn hex_color_validation_and_normalization() {
        assert!(is_valid_hex_color("#182235"));
        assert!(is_valid_hex_color("#abcdef"));
        assert!(is_valid_hex_color("#ABCDEF"));
        assert!(!is_valid_hex_color("182235"));
        assert!(!is_valid_hex_color("#123"));
        assert!(!is_valid_hex_color("#1234567"));
        assert!(!is_valid_hex_color("#12345G"));
        assert!(!is_valid_hex_color(""));

        assert_eq!(
            normalize_hex_color("  #a1b2c3 "),
            Some("#A1B2C3".to_string())
        );
        assert_eq!(normalize_hex_color("not-a-color"), None);
    }
}
