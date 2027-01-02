//! Strict persisted configuration and defaults.

use std::collections::HashSet;
use std::path::{Component, Path};
use std::sync::LazyLock;

use regex::{Regex, RegexBuilder};
use serde::de::{MapAccess, Visitor, value::MapAccessDeserializer};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ArchiveConfigError {
    #[error("invalid archive configuration: {0}")]
    Invalid(&'static str),
    #[error("invalid archive JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid archive regex: {0}")]
    Regex(#[from] regex::Error),
    #[error("invalid episode rewrite: {0}")]
    Episode(&'static str),
}

use ArchiveConfigError::Invalid;

/// Require a JSON object even when Serde would accept a struct's fields
/// positionally. Used for records decoded outside the persisted config API.
pub(crate) struct Object<T>(pub T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor<T>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for ObjectVisitor<T> {
            type Value = Object<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(Object)
            }
        }
        deserializer.deserialize_map(ObjectVisitor(std::marker::PhantomData))
    }
}

pub(crate) fn compile_pattern(pat: &str) -> Result<Regex, ArchiveConfigError> {
    if pat.trim().is_empty() {
        return Err(Invalid("empty regex"));
    }
    Ok(RegexBuilder::new(pat).size_limit(256 * 1024).build()?)
}

fn validate_list(values: &[String], field: &'static str) -> Result<(), ArchiveConfigError> {
    let mut seen = HashSet::new();
    for value in values {
        if value.trim().is_empty() || value.contains('\0') || !seen.insert(value.to_lowercase()) {
            return Err(Invalid(field));
        }
    }
    Ok(())
}

// Serde can accept positional arrays for nested structs, and silently fills
// missing Option fields with None. An omitted episode range would widen a rule.
fn decode<T: serde::de::DeserializeOwned + Serialize>(raw: &str) -> Result<T, ArchiveConfigError> {
    let config: T = serde_json::from_str(raw)?;
    validate_number_tokens(raw, false)?;
    let original: Value = serde_json::from_str(raw)?;
    if !lossless(&original, &serde_json::to_value(&config)?) {
        return Err(Invalid("incomplete or noncanonical persisted object"));
    }
    Ok(config)
}

fn decode_value<T: serde::de::DeserializeOwned + Serialize>(
    value: &Value,
) -> Result<T, ArchiveConfigError> {
    let config = T::deserialize(value)?;
    if !lossless(value, &serde_json::to_value(&config)?) {
        return Err(Invalid("incomplete or noncanonical persisted object"));
    }
    Ok(config)
}

/// Check the native configuration documents inside a typed request before
/// storing them. The envelope may have optional or write-only fields. The
/// documents themselves must survive decoding without widening a rule, turning
/// a positional array into a record or rounding a score.
pub fn validate_config_fields(
    raw: &str,
    request: &impl Serialize,
    fields: &[&str],
) -> Result<(), ArchiveConfigError> {
    let input: Value = serde_json::from_str(raw)?;
    validate_number_tokens(raw, false)?;
    let encoded = serde_json::to_value(request)?;
    for field in fields {
        match (input.get(*field), encoded.get(*field)) {
            (Some(original), Some(decoded)) if lossless(original, decoded) => {}
            _ => return Err(Invalid("incomplete or noncanonical configuration")),
        }
    }
    Ok(())
}

// Both Value and a typed f64 can already have rounded the same input. Serde
// has checked the syntax, so skip complete strings (including escapes) and
// check the original number tokens before comparing the decoded objects.
pub(crate) fn validate_number_tokens(
    raw: &str,
    scores_only: bool,
) -> Result<(), ArchiveConfigError> {
    static TOKENS: LazyLock<Result<Regex, regex::Error>> = LazyLock::new(|| {
        Regex::new(r#""(?:[^"\\]|\\.)*"|(-?[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)"#)
    });
    let tokens = TOKENS.as_ref().map_err(Clone::clone)?;
    for token in tokens.captures_iter(raw).filter_map(|c| c.get(1)) {
        if !lossless_number(token.as_str(), scores_only)? {
            return Err(Invalid("persisted number would lose precision"));
        }
    }
    Ok(())
}

fn lossless_number(token: &str, scores_only: bool) -> Result<bool, ArchiveConfigError> {
    if !scores_only && !token.contains(['.', 'e', 'E']) {
        // The object comparison below also checks integer-to-f64 conversion.
        return Ok(token.parse::<i64>().is_ok() || token.parse::<u64>().is_ok());
    }
    let value: f64 = serde_json::from_str(token)?;
    if value.fract() == 0.0 {
        // A float's shortest decimal can hide rounding of large integers.
        let integer = value as i128;
        if !(i128::from(i64::MIN)..=i128::from(u64::MAX)).contains(&integer) {
            return Ok(false);
        }
    }
    Ok(decimal_parts(token) == Some(score_parts(value)?))
}

// Use the same decimal representation for persisted values and score arithmetic.
pub(crate) fn score_parts(value: f64) -> Result<(i128, i64), ArchiveConfigError> {
    let canonical = if value.fract() == 0.0 && value.abs() < u64::MAX as f64 {
        (value as i128).to_string()
    } else {
        serde_json::to_string(&value)?
    };
    decimal_parts(&canonical).ok_or(Invalid("invalid decimal score"))
}

// Compare decimal values, allowing equivalent spellings such as 0.10 and 1e-1.
fn decimal_parts(token: &str) -> Option<(i128, i64)> {
    let (mantissa, exponent) = match token.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i64>().ok()?),
        None => (token, 0),
    };
    let decimals = mantissa.split_once('.').map_or(0, |(_, frac)| frac.len());
    let digits = mantissa.replace('.', "");
    let significant = digits.trim_end_matches('0');
    if matches!(significant, "" | "-") {
        return Some((0, 0));
    }
    let zeros = digits.len() - significant.len();
    let power = exponent.checked_add(zeros as i64 - decimals as i64)?;
    Some((significant.parse().ok()?, power))
}

fn lossless(input: &Value, encoded: &Value) -> bool {
    match (input, encoded) {
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(key, value)| b.get(key).is_some_and(|v| lossless(value, v)))
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(left, right)| lossless(left, right))
        }
        // JSON clients can send an exact integer for a floating-point field.
        (Value::Number(a), Value::Number(b)) if !a.is_f64() && b.is_f64() => {
            let integer = a
                .as_i64()
                .map(i128::from)
                .or_else(|| a.as_u64().map(i128::from));
            b.as_f64().is_some_and(|n| Some(n as i128) == integer)
        }
        _ => input == encoded,
    }
}

macro_rules! persisted_config {
    ($($ty:ty),+) => {$(
        impl $ty {
            pub fn parse_persisted(raw: Option<&str>) -> Result<Self, ArchiveConfigError> {
                let config = match raw {
                    None => Self::default(),
                    Some(raw) => decode(raw)?,
                };
                config.validate()?;
                Ok(config)
            }

            pub fn parse_persisted_value(value: &Value) -> Result<Self, ArchiveConfigError> {
                let config: Self = decode_value(value)?;
                config.validate()?;
                Ok(config)
            }
        }
    )+};
}

persisted_config!(
    ArchiveFilterConfig,
    ArchiveWashConfig,
    ArchiveQualityProfileConfig,
    ArchiveNamingRuleConfig
);

macro_rules! policy {
    ($name:ident, $default:ident, $($variant:ident),+) => {
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(deny_unknown_fields, rename_all = "snake_case")]
        pub enum $name {
            #[default]
            $default,
            $($variant),+
        }

        impl $name {
            // All possible values are valid once the closed enum has decoded.
            pub fn validate(&self) -> Result<(), ArchiveConfigError> {
                Ok(())
            }
        }
    };
}

policy!(DiscPolicy, NeedsConfirmation, Ignore);
policy!(WashMode, MetaWeight, SizeOnly, KeepAll, SkipExisting);
policy!(IdentityPolicy, UniqueStrongMatch, VerifiedOnly);
policy!(SameNamePolicy, Disambiguate, NeedsConfirmation);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveFilterConfig {
    pub fallback_poll_enabled: bool,
    pub fallback_poll_interval_secs: u32,
    pub stability_window_secs: u32,
    pub min_filesize_mb: u32,
    /// Literal case-insensitive path substrings, including the dot in ".tmp".
    pub ignore_keywords: Vec<String>,
    pub disc_policy: DiscPolicy,
    pub sync_sidecar_subtitles: bool,
    pub cleanup_empty_source_dirs: bool,
}

impl Default for ArchiveFilterConfig {
    fn default() -> Self {
        Self {
            fallback_poll_enabled: true,
            fallback_poll_interval_secs: 300,
            stability_window_secs: 15,
            min_filesize_mb: 50,
            ignore_keywords: strings(&["sample", "trailer", "bonus", ".tmp"]),
            disc_policy: DiscPolicy::default(),
            sync_sidecar_subtitles: true,
            cleanup_empty_source_dirs: true,
        }
    }
}

impl ArchiveFilterConfig {
    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        if !(60..=86_400).contains(&self.fallback_poll_interval_secs) {
            return Err(Invalid("fallback_poll_interval_secs must be in 60..=86400"));
        }
        if !(5..=600).contains(&self.stability_window_secs) {
            return Err(Invalid("stability_window_secs must be in 5..=600"));
        }
        if self.min_filesize_mb > 102_400 {
            return Err(Invalid("min_filesize_mb exceeds 102400"));
        }
        validate_list(
            &self.ignore_keywords,
            "invalid or duplicate ignore_keywords",
        )
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveWashConfig {
    pub wash_mode: WashMode,
    pub tie_band: f64,
    pub upgrade_margin: f64,
    pub identity_policy: IdentityPolicy,
    pub same_name_policy: SameNamePolicy,
}

impl Default for ArchiveWashConfig {
    fn default() -> Self {
        Self {
            wash_mode: WashMode::default(),
            tie_band: 0.5,
            upgrade_margin: 1.0,
            identity_policy: IdentityPolicy::default(),
            same_name_policy: SameNamePolicy::default(),
        }
    }
}

impl ArchiveWashConfig {
    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        if !(0.0..=100.0).contains(&self.tie_band)
            || !(self.tie_band..=100.0).contains(&self.upgrade_margin)
        {
            return Err(Invalid("expected 0 <= tie_band <= upgrade_margin <= 100"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum DisposalPolicy {
    RecycleDir { path: String, retention_days: u32 },
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum SourceDisposalPolicy {
    KeepInPlace,
    RecycleDir { path: String, retention_days: u32 },
    Delete,
}

fn validate_recycle_dir(path: &str, days: u32) -> Result<(), ArchiveConfigError> {
    let dir = Path::new(path);
    if !dir.is_absolute()
        || dir.parent().is_none()
        || path.contains('\0')
        || dir.components().any(|c| c == Component::ParentDir)
    {
        return Err(Invalid(
            "recycle path must be an absolute non-root directory without '..'",
        ));
    }
    if days == 0 {
        return Err(Invalid("retention_days must be positive"));
    }
    Ok(())
}

impl DisposalPolicy {
    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        match self {
            Self::RecycleDir {
                path,
                retention_days,
            } => validate_recycle_dir(path, *retention_days),
            Self::Delete => Ok(()),
        }
    }
}

impl SourceDisposalPolicy {
    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        match self {
            Self::RecycleDir {
                path,
                retention_days,
            } => validate_recycle_dir(path, *retention_days),
            Self::KeepInPlace | Self::Delete => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveDisposalConfig {
    pub replaced_old_disposal: DisposalPolicy,
    pub lower_quality_source_disposal: SourceDisposalPolicy,
    pub hard_reject_source_disposal: SourceDisposalPolicy,
}

impl ArchiveDisposalConfig {
    /// The application supplies the backend-specific path and checks mount
    /// identity and overlap with source and library roots before use.
    pub fn recycle_dir(path: &str) -> Self {
        let retention_days = 30;
        let source = SourceDisposalPolicy::RecycleDir {
            path: path.into(),
            retention_days,
        };
        Self {
            replaced_old_disposal: DisposalPolicy::RecycleDir {
                path: path.into(),
                retention_days,
            },
            lower_quality_source_disposal: source.clone(),
            hard_reject_source_disposal: source,
        }
    }

    pub fn parse_persisted(
        raw: Option<&str>,
        recycle_path: &str,
    ) -> Result<Self, ArchiveConfigError> {
        let config = match raw {
            None => Self::recycle_dir(recycle_path),
            Some(raw) => decode(raw)?,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn parse_persisted_value(value: &Value) -> Result<Self, ArchiveConfigError> {
        let config: Self = decode_value(value)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        self.replaced_old_disposal.validate()?;
        self.lower_quality_source_disposal.validate()?;
        self.hard_reject_source_disposal.validate()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EditionBucketRule {
    pub name: String,
    /// The final fallback is the only bucket without a pattern.
    pub pattern: Option<String>,
}

impl EditionBucketRule {
    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        if self.name.trim().is_empty() {
            return Err(Invalid("empty edition bucket name"));
        }
        if let Some(pattern) = &self.pattern {
            compile_pattern(pattern)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScoreTier {
    pub pattern: String,
    pub score: f64,
}

impl ScoreTier {
    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        if !self.score.is_finite() {
            return Err(Invalid("non-finite tier score"));
        }
        compile_pattern(&self.pattern)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WeightedDimension {
    pub name: String,
    pub weight: f64,
    pub tiers: Vec<ScoreTier>,
}

pub(crate) const QUALITY_DIMENSION_COUNT: usize = DIMENSIONS.len();

pub(crate) fn is_quality_dimension(name: &str) -> bool {
    DIMENSIONS.iter().any(|&(key, _, _)| key == name)
}

impl WeightedDimension {
    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        if !is_quality_dimension(&self.name) {
            return Err(Invalid("unknown quality dimension"));
        }
        if !self.weight.is_finite() || self.weight < 0.0 || self.tiers.is_empty() {
            return Err(Invalid("invalid dimension weight or missing tiers"));
        }
        self.tiers.iter().try_for_each(ScoreTier::validate)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum HardRejectRule {
    /// Legacy tags match the original filename stem or a known release group.
    Tag {
        pattern: String,
    },
    /// Apply the pattern only to known evidence for this quality dimension.
    Dimension {
        name: String,
        pattern: String,
    },
    Extension {
        extension: String,
    },
}

impl HardRejectRule {
    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        match self {
            Self::Dimension { name, .. } if !is_quality_dimension(name) => {
                return Err(Invalid("unknown hard reject dimension"));
            }
            Self::Tag { pattern } | Self::Dimension { pattern, .. } => {
                if compile_pattern(pattern)?.is_match("") {
                    return Err(Invalid("hard reject tag matches empty input"));
                }
            }
            Self::Extension { extension } => {
                if extension.is_empty() || !extension.bytes().all(|b| b.is_ascii_alphanumeric()) {
                    return Err(Invalid("expected bare file extension"));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveQualityProfileConfig {
    pub edition_buckets: Vec<EditionBucketRule>,
    pub dimensions: Vec<WeightedDimension>,
    pub size_weight: f64,
    pub max_size_bonus: f64,
    pub hard_reject_tags: Vec<HardRejectRule>,
}

type DimensionDefault = (&'static str, f64, &'static [(&'static str, f64)]);

// Ordered from most specific to least specific within each dimension.
const DIMENSIONS: &[DimensionDefault] = &[
    (
        "video_format",
        1.35,
        &[
            ("4320p|8K", 32.),
            ("2160p|4K", 24.),
            ("1080p", 16.),
            ("720p", 8.),
        ],
    ),
    (
        "audio_codec",
        1.15,
        &[
            ("TrueHD.*Atmos", 16.),
            ("TrueHD|DTS-HD MA", 12.),
            ("DDP.*Atmos", 10.),
            ("DDP|DTS", 8.),
            ("AAC", 4.),
        ],
    ),
    (
        "resource_type",
        1.10,
        &[
            ("Remux", 24.),
            ("UHD BluRay", 20.),
            ("BluRay", 16.),
            ("WEB-DL", 12.),
            ("HDTV", 6.),
        ],
    ),
    ("dolby_vision", 1.10, &[("DV|DoVi|Dolby Vision", 8.)]),
    ("file_extension", 1.00, &[("^mkv$", 4.), ("^mp4$", 2.)]),
    (
        "dynamic_range",
        0.90,
        &[(r"HDR10\+|HDR10Plus", 8.), ("HDR10|HLG", 6.), ("HDR", 4.)],
    ),
    ("color_depth", 0.45, &[("12", 6.), ("10", 4.), ("8", 2.)]),
    (
        "video_codec",
        0.35,
        &[("AV1", 6.), ("HEVC|[hx].?265", 4.), ("AVC|[hx].?264", 2.)],
    ),
    (
        "subtitle",
        0.35,
        &[("zh|chi|中文|简|繁", 4.), ("eng|英文", 2.)],
    ),
    ("release_group", 0.30, &[(".+", 1.)]),
    (
        "frame_rate",
        0.02,
        &[("^(59|60|120)", 4.), ("^(23|24|25|29|30)", 2.)],
    ),
];

impl Default for ArchiveQualityProfileConfig {
    fn default() -> Self {
        let edition_buckets = [
            ("IMAX Enhanced", Some("IMAX Enhanced")),
            ("3D版", Some("3D")),
            ("IMAX", Some("IMAX")),
            ("导演剪辑版", Some("Director's Cut")),
            ("加长版", Some("Extended")),
            ("未删减版", Some("Uncut")),
            ("未分级版", Some("Unrated")),
            ("Best", None),
        ]
        .into_iter()
        .map(|(name, edition)| EditionBucketRule {
            name: name.into(),
            pattern: edition.map(|e| format!("(?i)^{e}$")),
        })
        .collect();
        let dimensions = DIMENSIONS
            .iter()
            .map(|&(name, weight, tiers)| WeightedDimension {
                name: name.into(),
                weight,
                tiers: tiers
                    .iter()
                    .map(|&(pattern, score)| ScoreTier {
                        pattern: format!("(?i){pattern}"),
                        score,
                    })
                    .collect(),
            })
            .collect();
        Self {
            edition_buckets,
            dimensions,
            size_weight: 0.15,
            max_size_bonus: 1.5,
            hard_reject_tags: Vec::new(),
        }
    }
}

impl ArchiveQualityProfileConfig {
    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        if ![self.size_weight, self.max_size_bonus]
            .iter()
            .all(|n| n.is_finite() && *n >= 0.0)
        {
            return Err(Invalid("invalid size bonus"));
        }
        if self.edition_buckets.is_empty() {
            return Err(Invalid("missing edition buckets"));
        }
        let mut names = HashSet::new();
        for (i, bucket) in self.edition_buckets.iter().enumerate() {
            bucket.validate()?;
            if !names.insert(&bucket.name)
                || bucket.pattern.is_none() != (i + 1 == self.edition_buckets.len())
            {
                return Err(Invalid(
                    "edition buckets need unique names and one final fallback",
                ));
            }
        }
        if self.dimensions.len() != DIMENSIONS.len() {
            return Err(Invalid("expected all 11 quality dimensions"));
        }
        let mut dimensions = HashSet::new();
        for dimension in &self.dimensions {
            dimension.validate()?;
            if !dimensions.insert(&dimension.name) {
                return Err(Invalid("duplicate quality dimension"));
            }
        }
        self.hard_reject_tags
            .iter()
            .try_for_each(HardRejectRule::validate)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum TextMatch {
    Literal(String),
    Regex(String),
}

pub(crate) enum CompiledMatch<'a> {
    Literal(&'a str),
    Regex(Regex),
}

impl TextMatch {
    fn compile(&self) -> Result<CompiledMatch<'_>, ArchiveConfigError> {
        match self {
            Self::Literal(text) if text.is_empty() => Err(Invalid("empty literal")),
            Self::Literal(text) => Ok(CompiledMatch::Literal(text)),
            Self::Regex(pattern) => Ok(CompiledMatch::Regex(compile_pattern(pattern)?)),
        }
    }

    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        self.compile().map(drop)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum RewriteRule {
    FilenameReplace {
        pattern: TextMatch,
        replacement: String,
    },
    SeasonEpisodeOffset {
        match_title_or_pattern: TextMatch,
        from_season: i32,
        episode_range: Option<(i32, i32)>,
        /// A provider tag without braces, e.g. "tmdb-123".
        target_provider_id: Option<String>,
        target_season: i32,
        episode_offset: i32,
    },
}

impl RewriteRule {
    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        self.compile().map(drop)
    }

    pub(crate) fn compile(&self) -> Result<CompiledMatch<'_>, ArchiveConfigError> {
        match self {
            Self::FilenameReplace {
                pattern,
                replacement,
            } => {
                if replacement.contains(['/', '\\', '\0']) {
                    return Err(Invalid("replacement must stay within the filename"));
                }
                pattern.compile()
            }
            Self::SeasonEpisodeOffset {
                match_title_or_pattern,
                from_season,
                episode_range,
                target_provider_id,
                target_season,
                ..
            } => {
                // Rewritten coordinates must round-trip through the four-digit
                // filename grammar shared with emby-core.
                if !(0..=9999).contains(from_season)
                    || !(0..=9999).contains(target_season)
                    || episode_range.is_some_and(|(a, b)| a < 0 || b < a)
                {
                    return Err(Invalid("invalid season or inclusive episode range"));
                }
                if let Some(id) = target_provider_id
                    && (id.contains(['{', '}', '[', ']'])
                        || emby_core::media_name::extract_provider_ids_from_text(&format!(
                            "{{{id}}}"
                        ))
                        .is_empty())
                {
                    return Err(Invalid("invalid target_provider_id"));
                }
                match_title_or_pattern.compile()
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CategoryRule {
    pub name: String,
    pub genre_ids: Vec<i32>,
    pub original_language: Vec<String>,
    pub origin_country: Vec<String>,
    pub fallback: bool,
}

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| (*s).into()).collect()
}

impl CategoryRule {
    fn new(name: &str, genres: &[i32], languages: &[&str], countries: &[&str]) -> Self {
        Self {
            name: name.into(),
            genre_ids: genres.to_vec(),
            original_language: strings(languages),
            origin_country: strings(countries),
            fallback: genres.is_empty() && languages.is_empty() && countries.is_empty(),
        }
    }

    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        if self.name.trim().is_empty()
            || self.name.contains(['/', '\\', '\0'])
            || matches!(self.name.as_str(), "." | "..")
        {
            return Err(Invalid("invalid category name"));
        }
        let no_filters = self.genre_ids.is_empty()
            && self.original_language.is_empty()
            && self.origin_country.is_empty();
        if no_filters != self.fallback || self.genre_ids.iter().any(|&id| id <= 0) {
            return Err(Invalid("invalid category filters"));
        }
        validate_list(&self.original_language, "invalid original_language")?;
        validate_list(&self.origin_country, "invalid origin_country")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Categories {
    pub movie: Vec<CategoryRule>,
    pub tv: Vec<CategoryRule>,
}

impl Default for Categories {
    fn default() -> Self {
        let rule = CategoryRule::new;
        Self {
            movie: vec![
                rule("动画电影", &[16], &[], &[]),
                rule("纪录片", &[99], &[], &[]),
                rule("演唱会", &[10402], &[], &[]),
                rule("华语电影", &[], &["zh", "cn", "bo", "za"], &[]),
                rule("外语电影", &[], &[], &[]),
            ],
            tv: vec![
                rule("儿童", &[10762], &[], &[]),
                rule("动漫", &[16], &[], &[]),
                rule("纪录片", &[99], &[], &[]),
                rule("综艺", &[10764, 10767], &[], &[]),
                rule("国产剧", &[], &[], &["CN", "HK", "TW", "MO"]),
                rule(
                    "欧美剧",
                    &[],
                    &[],
                    &[
                        "US", "GB", "CA", "AU", "NZ", "FR", "DE", "ES", "IT", "NL", "SE", "DK",
                        "NO", "FI", "IE", "RU",
                    ],
                ),
                rule(
                    "亚洲剧",
                    &[],
                    &[],
                    &["JP", "KR", "TH", "IN", "SG", "MY", "PH", "VN", "ID"],
                ),
                rule("未分类", &[], &[], &[]),
            ],
        }
    }
}

impl Categories {
    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        for rules in [&self.movie, &self.tv] {
            if rules.is_empty() {
                return Err(Invalid("missing category rules"));
            }
            for (i, rule) in rules.iter().enumerate() {
                rule.validate()?;
                if rule.fallback != (i + 1 == rules.len()) {
                    return Err(Invalid("categories need one final fallback"));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TemplateSet {
    pub directory: String,
    pub filename: String,
}

impl TemplateSet {
    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        for part in self.directory.split('/').chain([self.filename.as_str()]) {
            if matches!(part.trim(), "" | "." | "..") || part.contains(['/', '\\', '\0']) {
                return Err(Invalid("invalid template path segment"));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveNamingRuleConfig {
    pub rewrite_rules: Vec<RewriteRule>,
    pub custom_release_groups: Vec<String>,
    pub categories: Categories,
    pub movie_template: TemplateSet,
    pub tv_template: TemplateSet,
}

impl Default for ArchiveNamingRuleConfig {
    fn default() -> Self {
        let directory = "{{category}}/{{first_letter}}/{{title}} ({{year}}) {tmdb-{{tmdb_id}}}";
        let specs = "{{edition}}.{{video_format}}.{{resource_type}}.{{dolby_vision}}.{{dynamic_range}}.{{video_codec}}.{{audio_codec}}-{{releaseGroup}}.{{ext}}";
        Self {
            rewrite_rules: Vec::new(),
            custom_release_groups: Vec::new(),
            categories: Categories::default(),
            movie_template: TemplateSet {
                directory: directory.into(),
                filename: ["{{title}}.{{year}}", specs].join("."),
            },
            tv_template: TemplateSet {
                directory: [directory, "Season {{season}}"].join("/"),
                filename: ["{{title}}.{{season_episode}}", specs].join("."),
            },
        }
    }
}

pub(crate) fn validate_groups(groups: &[String]) -> Result<(), ArchiveConfigError> {
    if groups
        .iter()
        .any(|g| g.contains(['/', '\\']) || g.trim() != g)
    {
        return Err(Invalid("invalid release group"));
    }
    validate_list(groups, "empty or duplicate release group")
}

impl ArchiveNamingRuleConfig {
    pub fn validate(&self) -> Result<(), ArchiveConfigError> {
        self.rewrite_rules
            .iter()
            .try_for_each(RewriteRule::validate)?;
        validate_groups(&self.custom_release_groups)?;
        self.categories.validate()?;
        self.movie_template.validate()?;
        self.tv_template.validate()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_absent_settings_default() {
        let default = ArchiveFilterConfig::default();
        assert_eq!(ArchiveFilterConfig::parse_persisted(None).unwrap(), default);
        let mut json = serde_json::to_value(default).unwrap();
        json["trigger_mode"] = "manual".into();
        assert!(ArchiveFilterConfig::parse_persisted(Some(&json.to_string())).is_err());
        for raw in ["null", "{}", "[]", "{broken"] {
            assert!(ArchiveWashConfig::parse_persisted(Some(raw)).is_err());
        }
        let mut naming = serde_json::to_value(ArchiveNamingRuleConfig::default()).unwrap();
        naming["categories"]["tv"][0]["genre"] = 12.into();
        assert!(serde_json::from_value::<ArchiveNamingRuleConfig>(naming).is_err());
        assert!(
            serde_json::from_str::<DisposalPolicy>(
                r#"{"recycle_dir":{"path":"/bin","retention_days":30,"typo":true}}"#
            )
            .is_err()
        );
    }

    #[test]
    fn persisted_weights_accept_exact_integers_but_reject_precision_loss() {
        let mut profile = serde_json::to_value(ArchiveQualityProfileConfig::default()).unwrap();
        profile["dimensions"][0]["weight"] = 1.into();
        assert!(ArchiveQualityProfileConfig::parse_persisted(Some(&profile.to_string())).is_ok());
        profile["dimensions"][0]["weight"] = 9_007_199_254_740_993_u64.into();
        assert!(ArchiveQualityProfileConfig::parse_persisted(Some(&profile.to_string())).is_err());
    }

    fn profile_with_score(token: &str) -> Result<ArchiveQualityProfileConfig, ArchiveConfigError> {
        // Insert the token into raw JSON so the test never rounds it through Value.
        let mut profile = serde_json::to_value(ArchiveQualityProfileConfig::default())?;
        profile["dimensions"][0]["tiers"][0]["score"] = "SCORE".into();
        let raw = profile.to_string().replace(r#""SCORE""#, token);
        ArchiveQualityProfileConfig::parse_persisted(Some(&raw))
    }

    #[test]
    fn persisted_scores_reject_raw_integers_outside_json_integer_bounds() {
        for token in [
            "18446744073709551617",
            "18446744073709551616",
            "18446744073709551615",
            "-9223372036854775809",
        ] {
            assert!(profile_with_score(token).is_err(), "{token}");
        }
        for token in ["-9223372036854775808", "9007199254740994"] {
            assert!(profile_with_score(token).is_ok(), "{token}");
        }
    }

    #[test]
    fn persisted_decimals_must_round_trip_without_changing_value() {
        for token in [
            "0.10000000000000001",
            "9007199254740993.0",
            "18446744073709551617e0",
            "1e-400",
            "1e400",
        ] {
            assert!(profile_with_score(token).is_err(), "{token}");
        }
        for token in ["0.1", "0.1000", "1.25e-1", "1E+2", "0.0"] {
            assert!(profile_with_score(token).is_ok(), "{token}");
        }
    }

    #[test]
    fn numeric_validation_skips_escaped_json_strings() {
        let mut filter = ArchiveFilterConfig::default();
        filter
            .ignore_keywords
            .push(r#"\"18446744073709551617 1e400""#.into());
        let raw = serde_json::to_string(&filter).unwrap();
        assert_eq!(
            ArchiveFilterConfig::parse_persisted(Some(&raw)).unwrap(),
            filter
        );
    }

    #[test]
    fn persisted_disposal_rejects_positional_fields_and_invalid_retention() {
        let cfg = ArchiveDisposalConfig::parse_persisted(None, "/recycle").unwrap();
        let mut json = serde_json::to_value(&cfg).unwrap();
        let load = |value: &serde_json::Value| {
            ArchiveDisposalConfig::parse_persisted(Some(&value.to_string()), "/different")
        };
        assert_eq!(load(&json).unwrap(), cfg);
        json["replaced_old_disposal"]["recycle_dir"]["retention_days"] = 0.into();
        assert!(load(&json).is_err());
        json["replaced_old_disposal"]["recycle_dir"] = serde_json::json!(["/recycle", 30]);
        assert!(load(&json).is_err());
    }

    #[test]
    fn persisted_offsets_cannot_silently_lose_their_range_constraint() {
        let mut json = serde_json::to_value(ArchiveNamingRuleConfig::default()).unwrap();
        json["rewrite_rules"] = serde_json::json!([{"season_episode_offset":{
            "match_title_or_pattern": {"literal":"Show"}, "from_season":1,
            "target_season":2, "episode_offset":5, "target_provider_id":null
        }}]);
        assert!(ArchiveNamingRuleConfig::parse_persisted(Some(&json.to_string())).is_err());
        json["rewrite_rules"][0]["season_episode_offset"]["episode_range"] =
            serde_json::Value::Null;
        assert!(ArchiveNamingRuleConfig::parse_persisted(Some(&json.to_string())).is_ok());
    }

    #[test]
    fn filters_validate_even_if_polling_is_disabled() {
        let mut config = ArchiveFilterConfig::default();
        assert!(config.fallback_poll_enabled);
        assert_eq!(
            (
                config.fallback_poll_interval_secs,
                config.stability_window_secs
            ),
            (300, 15)
        );
        assert_eq!(config.min_filesize_mb, 50);
        assert_eq!(
            config.ignore_keywords,
            ["sample", "trailer", "bonus", ".tmp"]
        );
        assert!(config.sync_sidecar_subtitles && config.cleanup_empty_source_dirs);
        config.fallback_poll_enabled = false;
        for interval in [59, 60, 86_400, 86_401] {
            config.fallback_poll_interval_secs = interval;
            assert_eq!(config.validate().is_ok(), matches!(interval, 60 | 86_400));
        }
        config.fallback_poll_interval_secs = 60;
        for window in [4, 5, 600, 601] {
            config.stability_window_secs = window;
            assert_eq!(config.validate().is_ok(), matches!(window, 5 | 600));
        }
        config.stability_window_secs = 15;
        config.min_filesize_mb = 102_401;
        assert!(config.validate().is_err());
    }

    #[test]
    fn wash_thresholds_are_ordered_and_finite() {
        let mut wash = ArchiveWashConfig::default();
        assert_eq!((wash.tie_band, wash.upgrade_margin), (0.5, 1.0));
        assert_eq!(wash.wash_mode, WashMode::MetaWeight);
        assert_eq!(wash.identity_policy, IdentityPolicy::UniqueStrongMatch);
        assert_eq!(wash.same_name_policy, SameNamePolicy::Disambiguate);
        wash.upgrade_margin = wash.tie_band;
        assert!(wash.validate().is_ok());
        for margin in [0.49, 101.0, f64::NAN] {
            wash.upgrade_margin = margin;
            assert!(wash.validate().is_err());
        }
        wash.tie_band = -0.1;
        wash.upgrade_margin = 1.0;
        assert!(wash.validate().is_err());
    }

    #[test]
    fn recycle_requires_an_explicit_safe_directory() {
        let cfg = ArchiveDisposalConfig::recycle_dir("/mount/recycle");
        assert!(cfg.validate().is_ok());
        assert!(matches!(
            cfg.replaced_old_disposal,
            DisposalPolicy::RecycleDir {
                retention_days: 30,
                ..
            }
        ));
        assert_eq!(
            cfg.lower_quality_source_disposal,
            cfg.hard_reject_source_disposal
        );
        for path in ["", "relative", "/", "/safe/../other"] {
            assert!(ArchiveDisposalConfig::recycle_dir(path).validate().is_err());
        }
    }

    #[test]
    fn ordered_defaults_round_trip() {
        let profile = ArchiveQualityProfileConfig::default();
        profile.validate().unwrap();
        assert_eq!(
            profile
                .edition_buckets
                .iter()
                .map(|b| b.name.as_str())
                .collect::<Vec<_>>(),
            [
                "IMAX Enhanced",
                "3D版",
                "IMAX",
                "导演剪辑版",
                "加长版",
                "未删减版",
                "未分级版",
                "Best"
            ]
        );
        assert_eq!(
            profile
                .dimensions
                .iter()
                .map(|d| d.weight)
                .collect::<Vec<_>>(),
            [
                1.35, 1.15, 1.10, 1.10, 1.0, 0.90, 0.45, 0.35, 0.35, 0.30, 0.02
            ]
        );
        assert_eq!((profile.size_weight, profile.max_size_bonus), (0.15, 1.5));
        let json = serde_json::to_string(&profile).unwrap();
        assert_eq!(
            ArchiveQualityProfileConfig::parse_persisted(Some(&json)).unwrap(),
            profile
        );
        let naming = ArchiveNamingRuleConfig::default();
        naming.validate().unwrap();
        assert_eq!(
            naming
                .categories
                .movie
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            ["动画电影", "纪录片", "演唱会", "华语电影", "外语电影"]
        );
        assert_eq!(
            naming
                .categories
                .tv
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            [
                "儿童",
                "动漫",
                "纪录片",
                "综艺",
                "国产剧",
                "欧美剧",
                "亚洲剧",
                "未分类"
            ]
        );
        assert!(naming.tv_template.filename.contains("{{season_episode}}"));
        assert!(naming.movie_template.filename.contains("{{releaseGroup}}"));
    }

    #[test]
    fn rejects_missing_fallbacks_and_duplicate_dimensions() {
        let mut naming = ArchiveNamingRuleConfig::default();
        naming.categories.movie.pop();
        assert!(naming.validate().is_err());
        let mut profile = ArchiveQualityProfileConfig::default();
        profile.dimensions[1] = profile.dimensions[0].clone();
        assert!(profile.validate().is_err());
        let mut profile = ArchiveQualityProfileConfig::default();
        profile.edition_buckets.swap(0, 7);
        assert!(profile.validate().is_err());
    }

    #[test]
    fn regex_validation_covers_nested_rules_and_nfa_expansion() {
        for pattern in ["(?<=x)y", "a{100000}"] {
            let mut profile = ArchiveQualityProfileConfig::default();
            profile.edition_buckets[0].pattern = Some(pattern.into());
            assert!(profile.validate().is_err());
            let mut profile = ArchiveQualityProfileConfig::default();
            profile.dimensions[0].tiers[0].pattern = pattern.into();
            assert!(profile.validate().is_err());
            let mut profile = ArchiveQualityProfileConfig::default();
            profile.hard_reject_tags.push(HardRejectRule::Tag {
                pattern: pattern.into(),
            });
            assert!(profile.validate().is_err());
            let mut naming = ArchiveNamingRuleConfig::default();
            naming.rewrite_rules.push(RewriteRule::FilenameReplace {
                pattern: TextMatch::Regex(pattern.into()),
                replacement: String::new(),
            });
            assert!(naming.validate().is_err());
        }
    }

    #[test]
    fn parse_persisted_value_round_trips_and_fail_closes_bad_inputs() {
        let filter = ArchiveFilterConfig::default();
        let filter_val = serde_json::to_value(&filter).unwrap();
        assert_eq!(
            ArchiveFilterConfig::parse_persisted_value(&filter_val).unwrap(),
            filter
        );

        let wash = ArchiveWashConfig::default();
        let wash_val = serde_json::to_value(&wash).unwrap();
        assert_eq!(
            ArchiveWashConfig::parse_persisted_value(&wash_val).unwrap(),
            wash
        );

        let disposal = ArchiveDisposalConfig::recycle_dir("/recycle");
        let disposal_val = serde_json::to_value(&disposal).unwrap();
        assert_eq!(
            ArchiveDisposalConfig::parse_persisted_value(&disposal_val).unwrap(),
            disposal
        );

        let profile = ArchiveQualityProfileConfig::default();
        let mut profile_val = serde_json::to_value(&profile).unwrap();
        assert_eq!(
            ArchiveQualityProfileConfig::parse_persisted_value(&profile_val).unwrap(),
            profile
        );

        let naming = ArchiveNamingRuleConfig::default();
        let naming_val = serde_json::to_value(&naming).unwrap();
        assert_eq!(
            ArchiveNamingRuleConfig::parse_persisted_value(&naming_val).unwrap(),
            naming
        );

        // Unknown fields must fail closed.
        let mut unknown = filter_val.clone();
        unknown["trigger_mode"] = "manual".into();
        assert!(ArchiveFilterConfig::parse_persisted_value(&unknown).is_err());

        // Type mismatches, non-objects, float-for-integer, and positional arrays must fail closed.
        for bad in [
            serde_json::Value::Null,
            serde_json::json!({}),
            serde_json::json!([]),
            serde_json::json!("bad"),
        ] {
            assert!(ArchiveWashConfig::parse_persisted_value(&bad).is_err());
        }
        let mut float_for_int = filter_val;
        float_for_int["fallback_poll_interval_secs"] = serde_json::json!(300.5);
        assert!(ArchiveFilterConfig::parse_persisted_value(&float_for_int).is_err());

        let mut positional = disposal_val;
        positional["replaced_old_disposal"]["recycle_dir"] = serde_json::json!(["/recycle", 30]);
        assert!(ArchiveDisposalConfig::parse_persisted_value(&positional).is_err());

        // Missing Option fields (which could widen rewrite rule scope) must fail closed.
        let mut missing_opt = naming_val;
        missing_opt["rewrite_rules"] = serde_json::json!([{"season_episode_offset":{
            "match_title_or_pattern": {"literal":"Show"},
            "from_season": 1,
            "target_season": 2,
            "episode_offset": 5,
            "target_provider_id": null
        }}]);
        assert!(ArchiveNamingRuleConfig::parse_persisted_value(&missing_opt).is_err());

        // Integer-to-float precision loss must fail closed while exact integers succeed.
        profile_val["dimensions"][0]["weight"] = 1.into();
        assert!(ArchiveQualityProfileConfig::parse_persisted_value(&profile_val).is_ok());
        profile_val["dimensions"][0]["weight"] = 9_007_199_254_740_994_u64.into();
        assert!(ArchiveQualityProfileConfig::parse_persisted_value(&profile_val).is_ok());
        profile_val["dimensions"][0]["tiers"][0]["score"] = i64::MIN.into();
        assert!(ArchiveQualityProfileConfig::parse_persisted_value(&profile_val).is_ok());

        for lossy in [
            serde_json::Value::from(9_007_199_254_740_993_u64),
            serde_json::Value::from(u64::MAX),
            serde_json::Value::from(i64::MAX),
        ] {
            let mut bad_profile = serde_json::to_value(&profile).unwrap();
            bad_profile["dimensions"][0]["tiers"][0]["score"] = lossy;
            assert!(ArchiveQualityProfileConfig::parse_persisted_value(&bad_profile).is_err());
        }
    }
}
