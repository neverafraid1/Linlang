//! Conversion preview only. No mutation, regex backtracking or execution of
//! expressions. Diagnostics retain unsupported input for manual review.
use crate::config::{
    ArchiveConfigError, ArchiveNamingRuleConfig, ArchiveQualityProfileConfig, CategoryRule,
    HardRejectRule, Object, RewriteRule, ScoreTier, TextMatch, compile_pattern,
    validate_number_tokens,
};
use crate::parser::resource_type_names;
use regex::Regex;
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{MapAccess, Visitor},
};
use std::{collections::HashSet, fmt, marker::PhantomData, sync::LazyLock};
use thiserror::Error;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SymediaImportInput {
    /// JSON, retaining key order and duplicate keys until validated.
    pub meta_weight: Option<String>,
    pub category_yaml: Option<String>,
    /// One SY expression per line or a JSON array of expressions.
    pub custom_keywords: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct SymediaImportReport {
    pub profile: ArchiveQualityProfileConfig,
    pub naming: ArchiveNamingRuleConfig,
    pub matchers: Vec<ImportMatcher>,
    pub diagnostics: Vec<ImportDiagnostic>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosticKind {
    HardRejectSuggested,
    UnsupportedRegex,
    UnsupportedScore,
    UnsupportedKeyword,
    MissingSection,
}

#[derive(Debug, Clone, Serialize)]
pub struct ImportDiagnostic {
    pub kind: DiagnosticKind,
    pub location: String,
    pub source: String,
    pub message: String,
}

#[derive(Debug, Error)]
pub enum ImportError {
    #[error("invalid SY JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid SY configuration: {0}")]
    Config(#[from] ArchiveConfigError),
    #[error("invalid category.yaml at line {line}: {message}")]
    Yaml { line: usize, message: String },
    #[error("invalid SY rule: {0}")]
    Invalid(String),
}

/// ASCII alphanumeric boundaries deliberately allow underscore and CJK text
/// on either side. Rust's Unicode and ASCII \b both treat '_' as a word char.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ImportMatcher {
    Literal(String),
    Extension(String),
    Regex(String),
    AsciiWord { pattern: String },
}

impl ImportMatcher {
    fn translate_regex(source: &str) -> Result<Self, ArchiveConfigError> {
        let (flags, body) = source
            .strip_prefix("(?i)")
            .map_or(("", source), |s| ("(?i)", s));
        if let Some(inner) = body
            .strip_prefix("(?<![A-Za-z0-9])")
            .and_then(|s| s.strip_suffix("(?![A-Za-z0-9])"))
        {
            // A top-level alternation would bind only one of the two assertions.
            if inner.contains('|') && !grouped_alternatives(inner) {
                return Err(ArchiveConfigError::Invalid(
                    "ambiguous boundary alternation",
                ));
            }
            if compile_pattern(inner)?.is_match("") {
                return Err(ArchiveConfigError::Invalid("empty boundary matcher"));
            }
            return Ok(Self::AsciiWord {
                pattern: format!("{flags}{inner}"),
            });
        }
        Ok(Self::Regex(source.into()))
    }

    // Used only for boolean matches. Consuming the delimiters is not safe
    // for global search/replace, where adjacent hits can share a delimiter.
    pub fn pattern(&self) -> String {
        match self {
            Self::Literal(s) => format!("(?i){}", regex::escape(s)),
            Self::Extension(s) => format!("(?i)^{}$", regex::escape(s)),
            Self::Regex(s) => s.clone(),
            Self::AsciiWord { pattern } => {
                format!("(?:^|[^A-Za-z0-9])(?:{pattern})(?:$|[^A-Za-z0-9])")
            }
        }
    }

    // A resource label outside the parser's vocabulary can only be observed
    // in the original name. Never promote an arbitrary field regex to a tag.
    fn resource_tag(&self) -> Result<Option<Self>, ArchiveConfigError> {
        let canonical = match self {
            Self::Literal(label) => resource_type_names().any(|s| s.eq_ignore_ascii_case(label)),
            _ => {
                let re = compile_pattern(&self.pattern())?;
                resource_type_names().any(|s| re.is_match(s))
            }
        };
        if canonical {
            return Ok(None);
        }
        if matches!(self, Self::AsciiWord { .. }) {
            return Ok(Some(self.clone()));
        }
        if let Self::Regex(pattern) = self {
            let body = pattern.strip_prefix("(?i)").unwrap_or(pattern);
            if body.is_empty() || regex::escape(body) != body {
                return Err(ArchiveConfigError::Invalid(
                    "regex matches no canonical resource type and cannot safely become a filename tag",
                ));
            }
        }
        Ok(Some(Self::AsciiWord {
            pattern: self.pattern(),
        }))
    }

    fn veto(self, dimension: &str) -> Result<(Self, HardRejectRule), ArchiveConfigError> {
        if dimension == "resource_type"
            && let Some(tag) = self.resource_tag()?
        {
            let rule = HardRejectRule::Tag {
                pattern: tag.pattern(),
            };
            return Ok((tag, rule));
        }
        let rule = match &self {
            Self::Extension(extension) => HardRejectRule::Extension {
                extension: extension.clone(),
            },
            // Moving this regex to a whole-filename match would widen its scope.
            _ if dimension == "file_extension" => {
                return Err(ArchiveConfigError::Invalid(
                    "an extension regex cannot safely reject a whole filename",
                ));
            }
            _ if dimension == "custom_attributes" => HardRejectRule::Tag {
                pattern: self.pattern(),
            },
            _ => HardRejectRule::Dimension {
                name: dimension.into(),
                pattern: self.pattern(),
            },
        };
        Ok((self, rule))
    }
}

// Support a single parenthesized list of alternatives. Checking just the
// outer characters would also accept "(?:foo)|(?:bar)" and change its scope.
fn grouped_alternatives(inner: &str) -> bool {
    inner
        .strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
        .is_some_and(|body| !body.contains(['(', ')']))
}

// serde_json::Value would discard both duplicate keys and declaration order.
struct Ordered<T>(Vec<(String, T)>);
impl<'de, T: Deserialize<'de>> Deserialize<'de> for Ordered<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Entries<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for Entries<T> {
            type Value = Ordered<T>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a map of distinct keys")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut entries = vec![];
                let mut seen = HashSet::new();
                while let Some((k, v)) = map.next_entry::<String, T>()? {
                    if !seen.insert(k.clone()) {
                        return Err(serde::de::Error::custom(format!("duplicate key {k}")));
                    }
                    entries.push((k, v));
                }
                Ok(Ordered(entries))
            }
        }
        deserializer.deserialize_map(Entries(PhantomData))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Item {
    #[serde(alias = "label")]
    name: Option<String>,
    #[serde(alias = "pattern")]
    regex: Option<String>,
    #[serde(alias = "value")]
    score: f64,
}

impl Item {
    fn uses_regex(&self, source: &str) -> bool {
        self.regex.is_some() || source.contains("(?")
    }

    fn matcher(&self, dimension: &str, source: &str) -> Result<ImportMatcher, ArchiveConfigError> {
        let matcher = if self.uses_regex(source) {
            ImportMatcher::translate_regex(source)?
        } else if dimension == "file_extension" {
            let extension = source.strip_prefix('.').unwrap_or(source);
            if extension.is_empty() || !extension.bytes().all(|b| b.is_ascii_alphanumeric()) {
                return Err(ArchiveConfigError::Invalid("invalid extension"));
            }
            ImportMatcher::Extension(extension.into())
        } else {
            ImportMatcher::Literal(source.into())
        };
        compile_pattern(&matcher.pattern())?;
        Ok(matcher)
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Items {
    Rows(Vec<Object<Item>>),
    Map(Ordered<f64>),
}

impl Items {
    fn into_rows(self) -> Vec<Item> {
        match self {
            Self::Rows(items) => items.into_iter().map(|Object(item)| item).collect(),
            Self::Map(items) => items
                .0
                .into_iter()
                .map(|(name, score)| Item {
                    regex: None,
                    name: Some(name),
                    score,
                })
                .collect(),
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Dimension {
    Weighted {
        weight: f64,
        #[serde(alias = "tiers", alias = "rules", alias = "scores", alias = "values")]
        items: Items,
    },
    Simple(Items),
}

impl Dimension {
    fn rows(self, name: &str) -> Result<(Option<f64>, Vec<Item>), ImportError> {
        let (weight, items) = match self {
            Self::Weighted { weight, items } => (Some(weight), items),
            Self::Simple(items) => (None, items),
        };
        if weight.is_some_and(|w| !w.is_finite() || w < 0.) {
            return Err(ImportError::Invalid(format!("invalid weight for {name}")));
        }
        // Untagged deserialization can reinterpret incomplete weighted
        // objects (e.g. {"weight":1}) as lists of literal scores.
        const RESERVED: &[&str] = &["weight", "items", "tiers", "rules", "scores", "values"];
        if weight.is_none()
            && let Items::Map(map) = &items
            && map
                .0
                .iter()
                .any(|(key, _)| RESERVED.contains(&key.as_str()))
        {
            return Err(ImportError::Invalid(format!(
                "invalid weighted dimension {name}"
            )));
        }
        let rows = items.into_rows();
        if rows.is_empty() {
            return Err(ImportError::Invalid(format!("empty dimension {name}")));
        }
        Ok((weight, rows))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DimensionRow {
    #[serde(alias = "key", alias = "field", alias = "type")]
    name: String,
    weight: f64,
    #[serde(alias = "tiers", alias = "rules", alias = "scores", alias = "values")]
    items: Items,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Weights {
    Map(Ordered<Dimension>),
    Rows(Vec<Object<DimensionRow>>),
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum WeightDocument {
    Wrapped {
        #[serde(alias = "dimensions")]
        meta_weight: Weights,
    },
    Direct(Weights),
}

fn dimension_name(key: &str) -> &str {
    match key {
        "videoFormat" => "video_format",
        "resourceType" => "resource_type",
        "videoCodec" => "video_codec",
        "audioCodec" => "audio_codec",
        "releaseGroup" => "release_group",
        "fileExtension" | "fileExt" | "ext" => "file_extension",
        "dynamicRange" => "dynamic_range",
        "dolbyVision" => "dolby_vision",
        "colorDepth" => "color_depth",
        "frameRate" => "frame_rate",
        "customAttributes" => "custom_attributes",
        name => name,
    }
}

impl SymediaImportReport {
    fn diagnostic(
        &mut self,
        kind: DiagnosticKind,
        location: &str,
        source: &str,
        message: impl ToString,
    ) {
        self.diagnostics.push(ImportDiagnostic {
            kind,
            location: location.into(),
            source: source.into(),
            message: message.to_string(),
        });
    }

    fn tier(
        &mut self,
        name: &str,
        location: &str,
        item: Item,
    ) -> Result<Option<ScoreTier>, ImportError> {
        let source = item
            .regex
            .as_ref()
            .or(item.name.as_ref())
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| ImportError::Invalid(format!("{location}: missing matcher")))?;
        let matcher = match item.matcher(name, source) {
            Ok(matcher) => matcher,
            Err(e) if item.uses_regex(source) => {
                self.diagnostic(DiagnosticKind::UnsupportedRegex, location, source, e);
                return Ok(None);
            }
            Err(e) => return Err(e.into()),
        };
        if item.score <= -100. {
            let (matcher, rule) = match matcher.veto(name) {
                Ok(veto) => veto,
                Err(e) => {
                    self.diagnostic(DiagnosticKind::UnsupportedRegex, location, source, e);
                    return Ok(None);
                }
            };
            rule.validate()?;
            let scope = if name == "resource_type" && matches!(rule, HardRejectRule::Tag { .. }) {
                " for a non-canonical resource type using a token-bounded filename or release group tag"
            } else {
                ""
            };
            self.matchers.push(matcher);
            self.profile.hard_reject_tags.push(rule);
            self.diagnostic(
                DiagnosticKind::HardRejectSuggested,
                location,
                source,
                format!(
                    "score {} proposed as a hard reject{scope}, review before enabling",
                    item.score
                ),
            );
            return Ok(None);
        }
        if name == "custom_attributes" {
            self.diagnostic(
                DiagnosticKind::UnsupportedScore,
                location,
                source,
                format!(
                    "custom attribute score {} has no corresponding quality dimension",
                    item.score
                ),
            );
            return Ok(None);
        }
        let pattern = matcher.pattern();
        self.matchers.push(matcher);
        Ok(Some(ScoreTier {
            pattern,
            score: item.score,
        }))
    }

    fn dimension(&mut self, name: &str, raw: Dimension) -> Result<(), ImportError> {
        let (weight, rows) = raw.rows(name)?;
        let mut tiers = vec![];
        for (i, item) in rows.into_iter().enumerate() {
            if let Some(tier) = self.tier(name, &format!("{name}[{i}]"), item)? {
                tiers.push(tier);
            }
        }
        if name == "custom_attributes" {
            return Ok(());
        }
        let dimension = self
            .profile
            .dimensions
            .iter_mut()
            .find(|d| d.name == name)
            .ok_or_else(|| ImportError::Invalid(format!("unsupported dimension {name}")))?;
        // All entries may have been converted to vetoes or diagnostics.
        // Do not accidentally score the built-in tiers for this dimension.
        if tiers.is_empty() {
            tiers.push(ScoreTier {
                pattern: ".+".into(),
                score: 0.,
            });
        }
        if let Some(weight) = weight {
            dimension.weight = weight;
        }
        dimension.tiers = tiers;
        Ok(())
    }

    fn weights(&mut self, raw: &str) -> Result<(), ImportError> {
        let doc: WeightDocument = serde_json::from_str(raw)?;
        validate_number_tokens(raw, true)?;
        let (WeightDocument::Wrapped {
            meta_weight: weights,
        }
        | WeightDocument::Direct(weights)) = doc;
        let entries = match weights {
            Weights::Map(map) => map.0,
            Weights::Rows(rows) => rows
                .into_iter()
                .map(|Object(r)| {
                    (
                        r.name,
                        Dimension::Weighted {
                            weight: r.weight,
                            items: r.items,
                        },
                    )
                })
                .collect(),
        };
        if entries.is_empty() {
            return Err(ImportError::Invalid("empty meta_weight".into()));
        }
        let mut seen = HashSet::new();
        for (key, dim) in entries {
            let name = dimension_name(&key);
            if !seen.insert(name.to_owned()) {
                return Err(ImportError::Invalid(format!("duplicate dimension {name}")));
            }
            self.dimension(name, dim)?;
        }
        Ok(())
    }
}

// Strict mapping-only category.yaml subset. Scalars may be quoted CSV or
// simple inline lists. A bare category key is the SY fallback syntax.
struct YamlLine<'a> {
    number: usize,
    indent: usize,
    key: &'a str,
    value: &'a str,
}

fn yaml_error(line: usize, message: impl ToString) -> ImportError {
    ImportError::Yaml {
        line,
        message: message.to_string(),
    }
}

fn yaml_lines(raw: &str) -> Result<Vec<YamlLine<'_>>, ImportError> {
    let mut lines = vec![];
    for (i, line) in raw.lines().enumerate() {
        let number = i + 1;
        let error = |msg| yaml_error(number, msg);
        if line.chars().any(char::is_control) {
            return Err(error("control character or tab"));
        }
        let line = match line.split_once('#') {
            // A key-shaped token such as "#invalid:" is ambiguous. Require a
            // space after the comment marker in this case.
            Some((before, after))
                if before.trim().is_empty() && !after.starts_with(' ') && after.contains(':') =>
            {
                return Err(error("invalid mapping key beginning with #"));
            }
            Some((before, _)) if before.is_empty() || before.ends_with(' ') => before,
            Some(_) => return Err(error("expected whitespace before a comment")),
            None => line,
        }
        .trim_end();
        if line.is_empty() {
            continue;
        }
        let body = line.trim_start_matches(' ');
        let indent = line.len() - body.len();
        if !matches!(indent, 0 | 2 | 4) || body.starts_with(char::is_whitespace) {
            return Err(error("expected 0, 2 or 4 spaces"));
        }
        if body.contains(['&', '*', '!', '\\', '|', '>', '%', '\u{feff}']) {
            return Err(error("unsupported YAML syntax"));
        }
        let (key, value) = body
            .split_once(':')
            .ok_or_else(|| error("expected a mapping"))?;
        if key.is_empty()
            || key != key.trim()
            || key.contains(['[', ']', '{', '}', '"', '\''])
            || key.starts_with(['@', '`', '-', '?', ','])
            || (!value.is_empty() && !value.starts_with(' '))
            || value.contains(':')
        {
            return Err(error("invalid mapping key or value"));
        }
        lines.push(YamlLine {
            number,
            indent,
            key,
            value: value.trim(),
        });
    }
    Ok(lines)
}

fn unquote(text: &str) -> &str {
    for q in ['\'', '"'] {
        if let Some(value) = text.strip_prefix(q).and_then(|inner| inner.strip_suffix(q)) {
            return value;
        }
    }
    text
}

fn values<'a>(line: &YamlLine<'a>) -> Result<Vec<&'a str>, ImportError> {
    let raw = line.value;
    let list = raw.strip_prefix('[').and_then(|s| s.strip_suffix(']'));
    let body = list.unwrap_or_else(|| unquote(raw));
    let mut result = vec![];
    let mut seen = HashSet::new();
    for entry in body.split(',') {
        let entry = if list.is_some() {
            unquote(entry.trim())
        } else {
            entry.trim()
        };
        if entry.is_empty()
            || !entry.bytes().all(|b| b.is_ascii_alphanumeric())
            || !seen.insert(entry.to_ascii_lowercase())
        {
            return Err(yaml_error(
                line.number,
                "invalid or duplicate category value",
            ));
        }
        result.push(entry);
    }
    Ok(result)
}

fn category_field(rule: &mut CategoryRule, line: &YamlLine<'_>) -> Result<(), ImportError> {
    let error = |msg| yaml_error(line.number, msg);
    let items = values(line)?;
    match line.key {
        "genre_ids" => {
            for value in items {
                let id = value.parse().map_err(|_| error("expected a genre ID"))?;
                if id <= 0 || rule.genre_ids.contains(&id) {
                    return Err(error("invalid or duplicate genre ID"));
                }
                rule.genre_ids.push(id);
            }
        }
        "original_language" | "origin_country" | "production_countries" => {
            if items
                .iter()
                .any(|s| !(2..=3).contains(&s.len()) || !s.bytes().all(|b| b.is_ascii_alphabetic()))
            {
                return Err(error("invalid language or country code"));
            }
            let dest = if line.key == "original_language" {
                &mut rule.original_language
            } else {
                &mut rule.origin_country
            };
            if !dest.is_empty() {
                return Err(error("duplicate field"));
            }
            dest.extend(items.into_iter().map(str::to_owned));
        }
        "fallback" if matches!(line.value, "true" | "false") => {
            rule.fallback = line.value == "true"
        }
        _ => return Err(error("unsupported category field")),
    }
    Ok(())
}

fn category_rule(
    header: &YamlLine<'_>,
    fields: &[YamlLine<'_>],
) -> Result<CategoryRule, ImportError> {
    if header.indent != 2
        || !matches!(header.value, "" | "{}")
        || (!header.value.is_empty() && !fields.is_empty())
    {
        return Err(yaml_error(header.number, "expected category mapping"));
    }
    let mut rule = CategoryRule {
        name: header.key.into(),
        genre_ids: vec![],
        original_language: vec![],
        origin_country: vec![],
        fallback: fields.is_empty(),
    };
    let mut seen = HashSet::new();
    for field in fields {
        if !seen.insert(field.key) {
            return Err(yaml_error(field.number, "duplicate category field"));
        }
        category_field(&mut rule, field)?;
    }
    rule.validate().map_err(|e| yaml_error(header.number, e))?;
    Ok(rule)
}

fn section(mut lines: &[YamlLine<'_>], number: usize) -> Result<Vec<CategoryRule>, ImportError> {
    let mut rules = vec![];
    let mut names = HashSet::new();
    while let Some((head, rest)) = lines.split_first() {
        if !names.insert(head.key) {
            return Err(yaml_error(head.number, "duplicate category"));
        }
        let end = rest
            .iter()
            .position(|l| l.indent != 4)
            .unwrap_or(rest.len());
        let rule = category_rule(head, &rest[..end])?;
        lines = &rest[end..];
        if rule.fallback != lines.is_empty() {
            return Err(yaml_error(
                head.number,
                "expected exactly one final fallback",
            ));
        }
        rules.push(rule);
    }
    if rules.is_empty() {
        return Err(yaml_error(number, "empty category section"));
    }
    Ok(rules)
}

impl SymediaImportReport {
    fn categories(&mut self, raw: &str) -> Result<(), ImportError> {
        let parsed = yaml_lines(raw)?;
        let mut lines = parsed.as_slice();
        if lines.is_empty() {
            return Err(yaml_error(1, "empty document"));
        }
        let mut seen = HashSet::new();
        while let Some((head, rest)) = lines.split_first() {
            if head.indent != 0 || !head.value.is_empty() || !seen.insert(head.key) {
                return Err(yaml_error(head.number, "expected unique section"));
            }
            let dst = match head.key {
                "movie" => &mut self.naming.categories.movie,
                "tv" => &mut self.naming.categories.tv,
                _ => return Err(yaml_error(head.number, "expected movie or tv")),
            };
            let end = rest
                .iter()
                .position(|l| l.indent == 0)
                .unwrap_or(rest.len());
            *dst = section(&rest[..end], head.number)?;
            lines = &rest[end..];
        }
        for key in ["movie", "tv"] {
            if !seen.contains(key) {
                self.diagnostic(
                    DiagnosticKind::MissingSection,
                    "category.yaml",
                    key,
                    "section omitted, preview retains built-in categories",
                );
            }
        }
        Ok(())
    }
}

// Only translate additive offsets over a known season and title. An arbitrary
// Python expression, partial locator or global season rewrite cannot be
// represented by the parser's bounded SeasonEpisodeOffset.
fn offset_rule(
    title: &str,
    from: &str,
    to: &str,
    delta: &str,
    id: Option<&str>,
) -> Option<RewriteRule> {
    let title = title.trim();
    if title.is_empty()
        || title.contains([
            '\\', '(', ')', '[', ']', '?', '*', '+', '|', '^', '$', '{', '}', '.',
        ])
    {
        return None;
    }
    let from_season = from.parse().ok()?;
    let target_season = to.parse().ok()?;
    if from_season == 0 && target_season != 0 {
        return None;
    }
    Some(RewriteRule::SeasonEpisodeOffset {
        match_title_or_pattern: TextMatch::Literal(title.into()),
        from_season,
        episode_range: None,
        target_provider_id: id.map(|n| format!("tmdb-{n}")),
        target_season,
        episode_offset: delta.parse().ok()?,
    })
}

fn capture_offset(left: &str, right: &str) -> Result<Option<RewriteRule>, ArchiveConfigError> {
    static SOURCE_RE: LazyLock<Result<Regex, regex::Error>> =
        LazyLock::new(|| Regex::new(r"^(.+?)[ _-]+[Ss]([0-9]{1,4})[Ee]\((?:\\d|\[0-9\])\+\)$"));
    static DEST_RE: LazyLock<Result<Regex, regex::Error>> = LazyLock::new(|| {
        Regex::new(r"(?i)^\{\[tmdbid=([0-9]+);type=tv;s=([0-9]{1,4});e=\\1@([+-][0-9]+)\]\}$")
    });

    // Validate the original regex before recognizing the supported subset.
    // A numeric episode span retains neither digit width nor other constraints.
    compile_pattern(left)?;
    let source = SOURCE_RE.as_ref().map_err(Clone::clone)?;
    let destination = DEST_RE.as_ref().map_err(Clone::clone)?;
    let (Some(s), Some(t)) = (source.captures(left), destination.captures(right)) else {
        return Ok(None);
    };
    Ok(offset_rule(&s[1], &s[2], &t[2], &t[3], Some(&t[1])))
}

fn locator_offset(line: &str) -> Result<Option<RewriteRule>, ArchiveConfigError> {
    static LOCATOR_RE: LazyLock<Result<Regex, regex::Error>> = LazyLock::new(|| {
        Regex::new(r"(?i)^(?:(.+?)[ _-]+)?S([0-9]{1,4})E\s*<>\s*>>\s*(?:EP)?([+-][0-9]+)$")
    });
    static RENAME_RE: LazyLock<Result<Regex, regex::Error>> = LazyLock::new(|| {
        Regex::new(r"(?i)^(.+?)[ _-]+S([0-9]{1,4})\s*=>\s*(.+?)[ _-]+S([0-9]{1,4})$")
    });

    let locator = LOCATOR_RE.as_ref().map_err(Clone::clone)?;
    let (change, location) = line
        .split_once("&&")
        .map_or((None, line), |(a, b)| (Some(a.trim()), b.trim()));
    let Some(loc) = locator.captures(location) else {
        return Ok(None);
    };
    let title = loc.get(1).map(|m| m.as_str());
    let Some(change) = change else {
        return Ok(title.and_then(|name| offset_rule(name, &loc[2], &loc[2], &loc[3], None)));
    };
    let rename = RENAME_RE.as_ref().map_err(Clone::clone)?;
    let Some(parts) = rename.captures(change) else {
        return Ok(None);
    };
    if parts[1] != parts[3] || parts[4] != loc[2] || title.is_some_and(|s| s != &parts[1]) {
        return Ok(None);
    }
    Ok(offset_rule(&parts[1], &parts[2], &parts[4], &loc[3], None))
}

fn replacement_text(text: &str, captures: usize) -> Option<String> {
    let mut replacement = String::new();
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '$' => replacement.push_str("$$"),
            '\\' => {
                let index = chars.next()?.to_digit(10)? as usize;
                if index == 0 || index >= captures || chars.peek().is_some_and(char::is_ascii_digit)
                {
                    return None;
                }
                replacement.push('$');
                replacement.push_str(&format!("{{{index}}}"));
            }
            _ => replacement.push(c),
        }
    }
    Some(replacement)
}

fn keyword(line: &str) -> Result<Option<RewriteRule>, ArchiveConfigError> {
    if line.contains(">>") || line.contains("<>") || line.contains("&&") {
        return locator_offset(line);
    }
    let (left, right) = line
        .split_once("=>")
        .map_or((line, ""), |(a, b)| (a.trim(), b.trim()));
    if right.contains("{[") || right.contains("=>") {
        return capture_offset(left, right);
    }
    let regex = compile_pattern(left)?;
    if regex.is_match("") {
        return Ok(None);
    }
    if regex::escape(left) == left {
        return Ok(Some(RewriteRule::FilenameReplace {
            pattern: TextMatch::Literal(left.into()),
            replacement: right.into(),
        }));
    }
    Ok(
        replacement_text(right, regex.captures_len()).map(|replacement| {
            RewriteRule::FilenameReplace {
                pattern: TextMatch::Regex(left.into()),
                replacement,
            }
        }),
    )
}

impl SymediaImportReport {
    fn keywords(&mut self, raw: &str) -> Result<(), ImportError> {
        let trimmed = raw.trim_start();
        // Only an arrow outside the leading character class disambiguates a
        // line rule. An arrow inside a JSON string must not mask a bad array.
        let line_rule = trimmed
            .lines()
            .next()
            .and_then(|line| line.split_once("=>"))
            .is_some_and(|(left, _)| left.contains(']') && !left.contains('"'));
        let lines: Vec<String> = if trimmed.starts_with('[') && !line_rule {
            serde_json::from_str(raw)?
        } else {
            raw.lines().map(str::to_owned).collect()
        };
        if lines.is_empty() || raw.trim().is_empty() {
            return Err(ImportError::Invalid("empty custom_keywords".into()));
        }
        for (i, text) in lines.iter().enumerate() {
            let line = text.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let location = format!("custom_keywords line {}", i + 1);
            match keyword(line) {
                Ok(Some(rule)) => {
                    rule.validate()?;
                    self.naming.rewrite_rules.push(rule);
                }
                Ok(None) => self.diagnostic(
                    DiagnosticKind::UnsupportedKeyword,
                    &location,
                    line,
                    "cannot express this rewrite without changing its scope",
                ),
                Err(e) => self.diagnostic(DiagnosticKind::UnsupportedRegex, &location, line, e),
            }
        }
        Ok(())
    }
}

pub fn import_symedia_rules(
    input: &SymediaImportInput,
) -> Result<SymediaImportReport, ImportError> {
    let mut report = SymediaImportReport::default();
    if let Some(raw) = &input.meta_weight {
        report.weights(raw)?;
    }
    if let Some(raw) = &input.category_yaml {
        report.categories(raw)?;
    }
    if let Some(raw) = &input.custom_keywords {
        report.keywords(raw)?;
    }
    report.profile.validate()?;
    report.naming.validate()?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ArchiveDisposalConfig;
    use crate::parser::parse_media_name;
    use crate::scoring::{ArchiveDecision, evaluate_decision, hard_reject, score_spec};
    use crate::spec::{ContainerFactsInput, merge_spec};

    fn weights(raw: &str) -> Result<SymediaImportReport, ImportError> {
        import_symedia_rules(&SymediaImportInput {
            meta_weight: Some(raw.into()),
            ..Default::default()
        })
    }

    #[test]
    fn sy_tiers_are_ordered_and_unsafe_regexes_stay_visible() {
        let report = weights(
            r#"{
            "resourceType":{"weight":1.1,"items":[
                {"name":"Remux","regex":"(?<![A-Za-z0-9])Remux(?![A-Za-z0-9])","score":24},
                {"name":"bad","regex":"(?<=Blu)Ray","score":15},
                {"name":"AI超分","score":-500}
            ]}
        }"#,
        )
        .unwrap();
        report.profile.validate().unwrap();
        let dim = &report.profile.dimensions[2];
        assert_eq!(dim.tiers.len(), 1);
        assert_eq!(dim.tiers[0].score, 24.);
        assert!(
            matches!(&report.matchers[0],ImportMatcher::AsciiWord{pattern} if pattern=="Remux")
        );
        let regex = compile_pattern(&dim.tiers[0].pattern).unwrap();
        assert!(regex.is_match("中字_Remux.2160p"));
        assert!(!regex.is_match("XRemux"));
        assert!(!regex.is_match("Remux2"));
        let parsed = parse_media_name("Film.Remux.mkv", &[], &[]).unwrap();
        let score = score_spec(&merge_spec(None, &parsed, None), &report.profile).unwrap();
        assert_eq!(score.dimensions[2].points, Some(26.4));
        assert!(
            report
                .diagnostics
                .iter()
                .any(|d| d.source == "(?<=Blu)Ray" && d.kind == DiagnosticKind::UnsupportedRegex)
        );
        assert!(report.diagnostics.iter().any(|d| d.source == "AI超分"
            && d.kind == DiagnosticKind::HardRejectSuggested
            && d.message.contains("non-canonical resource type")
            && d.message.contains("token-bounded")));
        assert!(matches!(&report.profile.hard_reject_tags[..],
                [HardRejectRule::Tag { pattern }] if pattern.contains("AI超分")));
    }

    #[test]
    fn custom_vetoes_extensions_and_unsupported_rules_are_distinct() {
        let report = weights(
            r#"{"meta_weight":[
            {"field":"resourceType","weight":1.1,"scores":{"Remux":24}},
            {"field":"file_extension","weight":1,"items":[{"name":".mkv","score":4}]},
            {"field":"custom_attributes","weight":1,"rules":[
              {"name":"AI超分","score":-500},
              {"name":"high bitrate","regex":"HighRate","score":4},
              {"name":"bad","regex":"(?<![A-Za-z0-9])(?:foo)|(?:bar)(?![A-Za-z0-9])","score":-101}
            ]}
        ]}"#,
        )
        .unwrap();
        let tag = &report.profile.hard_reject_tags;
        assert_eq!(tag.len(), 1);
        assert_eq!(report.diagnostics.len(), 3);
        assert!(
            compile_pattern(&report.profile.dimensions[4].tiers[0].pattern)
                .unwrap()
                .is_match("mkv")
        );
        assert!(report.diagnostics.iter().any(|d| d.source == "HighRate"));
        assert!(
            report
                .diagnostics
                .iter()
                .any(|d| d.source.contains("foo") && d.kind == DiagnosticKind::UnsupportedRegex)
        );
    }

    #[test]
    fn imported_resource_tags_veto_whole_tokens_alongside_canonical_sources() {
        let report = weights(
            r#"{
            "resourceType":{"AI超分":-500,"AIUpscale":-500,"AI放大":-500,"HDTV":-500},
            "releaseGroup":{"Bad":-500}
        }"#,
        )
        .unwrap();
        let evaluate = |filename: &str| {
            let parsed = parse_media_name(filename, &[], &[]).unwrap();
            let facts = ContainerFactsInput {
                filename: filename.into(),
                ..Default::default()
            };
            let spec = merge_spec(Some(&facts), &parsed, None);
            evaluate_decision(
                &spec,
                &[],
                &Default::default(),
                &ArchiveDisposalConfig::recycle_dir("/bin"),
                &report.profile,
            )
        };
        for filename in [
            "Film.2024.AI超分.Remux.mkv",
            "Film.2024_aiupscale_Remux.mkv",
            "Film.2024.AI放大.Remux.mkv",
        ] {
            let ArchiveDecision::HardReject {
                rule: HardRejectRule::Tag { .. },
                report,
                ..
            } = evaluate(filename)
            else {
                panic!("missed resource tag in {filename}")
            };
            assert_eq!(
                report.incoming.dimensions[2].evidence.known().unwrap(),
                "Remux"
            );
        }
        for filename in [
            "Bad Boys.1995.1080p-GOOD.mkv",
            "Film.2024.XAI超分.Remux.mkv",
            "Film.2024.AIUpscale2.Remux.mkv",
            "Film.2024.HDTV.Remux.mkv",
        ] {
            assert!(
                matches!(evaluate(filename), ArchiveDecision::NewArrival { .. }),
                "{filename}"
            );
        }
        assert!(
            matches!(evaluate("Film.2024.HDTV.mkv"), ArchiveDecision::HardReject {
            rule: HardRejectRule::Dimension { name, .. }, ..
        } if name == "resource_type")
        );
    }

    #[test]
    fn resource_veto_regexes_preserve_boundaries_or_require_review() {
        let report = weights(
            r#"{"resourceType":[
            {"regex":"(?i)(?<![A-Za-z0-9])(?:AIUpscale|AI超分)(?![A-Za-z0-9])","score":-500},
            {"regex":"^AI.*$","score":-500},
            {"regex":"(?i)^remux$","score":-500}
        ]}"#,
        )
        .unwrap();
        let [
            HardRejectRule::Tag { pattern },
            HardRejectRule::Dimension { name, .. },
        ] = &report.profile.hard_reject_tags[..]
        else {
            panic!("unexpected resource veto scope")
        };
        assert_eq!(name, "resource_type");
        let re = compile_pattern(pattern).unwrap();
        assert!(re.is_match("Film.aiupscale.Remux"));
        assert!(!re.is_match("Film.XAI超分.Remux"));
        assert!(
            report
                .diagnostics
                .iter()
                .any(|d| d.kind == DiagnosticKind::UnsupportedRegex
                    && d.source == "^AI.*$"
                    && d.message.contains("no canonical resource type"))
        );
    }

    #[test]
    fn imported_vetoes_only_match_their_source_field() {
        for raw in [
            r#"{"releaseGroup":{"Bad":-500}}"#,
            r#"{"release_group":[{"regex":"(?i)Bad","score":-500}]}"#,
        ] {
            let report = weights(raw).unwrap();
            let json = serde_json::to_string(&report.profile).unwrap();
            let profile = ArchiveQualityProfileConfig::parse_persisted(Some(&json)).unwrap();
            for (filename, rejected) in [
                ("Bad Boys.1995.1080p-GOOD.mkv", false),
                ("Bad Boys.1995.1080p.mkv", false),
                ("Movie.1995.1080p-Bad.mkv", true),
            ] {
                let parsed = parse_media_name(filename, &[], &[]).unwrap();
                let facts = ContainerFactsInput {
                    filename: filename.into(),
                    ..Default::default()
                };
                let spec = merge_spec(Some(&facts), &parsed, None);
                assert_eq!(
                    hard_reject(&spec, &profile.hard_reject_tags)
                        .unwrap()
                        .is_some(),
                    rejected,
                    "{raw} {filename}"
                );
            }
        }
    }

    #[test]
    fn extensions_are_matched_as_complete_suffixes_even_for_vetoes() {
        let report = weights(r#"{"ext":{".mkv":4,".ts":-500}}"#).unwrap();
        let regex = compile_pattern(&report.profile.dimensions[4].tiers[0].pattern).unwrap();
        assert!(regex.is_match("MKV"));
        assert!(!regex.is_match("xmkv"));
        assert_eq!(
            report.profile.hard_reject_tags,
            [HardRejectRule::Extension {
                extension: "ts".into(),
            }]
        );
        let report = weights(r#"{"ext":[{"regex":"^ts$","score":-500}]}"#).unwrap();
        assert!(report.profile.hard_reject_tags.is_empty());
        assert_eq!(report.diagnostics[0].kind, DiagnosticKind::UnsupportedRegex);
    }

    #[test]
    fn grouped_ascii_boundary_alternatives_preserve_scope_and_flags() {
        let report = weights(
            r#"{"customAttributes":{
            "(?i)(?<![A-Za-z0-9])(?:AIUpscale|AI超分)(?![A-Za-z0-9])":-500
        }}"#,
        )
        .unwrap();
        let regex = compile_pattern(&report.matchers[0].pattern()).unwrap();
        assert!(regex.is_match("电影_aiupscale_"));
        assert!(regex.is_match("电影AI超分"));
        assert!(!regex.is_match("XAI超分"));
        assert!(!regex.is_match("AIUpscale2"));
    }

    #[test]
    fn malformed_weights_or_yaml_comments_do_not_silently_change_scope() {
        assert!(weights(r#"{"videoFormat":{"weight":1}}"#).is_err());
        assert!(weights(r#"{"videoFormat":{"weight":1,"items":[["1080p",null,12]]}}"#).is_err());
        assert!(categories("movie:\n  A:\n    genre_ids: 16#99\n  B:\ntv:\n  Other:").is_err());
    }

    #[test]
    fn accepts_literal_scores_and_rejects_lossy_or_malformed_input() {
        let report = weights(
            r#"{"resource_type":{"Remux":24,"BluRay":16},"releaseGroup":{"Bad":-100,"Other":-99}}"#,
        )
        .unwrap();
        assert_eq!(report.profile.dimensions[2].tiers[0].score, 24.);
        assert_eq!(report.profile.dimensions[9].tiers[0].score, -99.);
        assert_eq!(report.profile.hard_reject_tags.len(), 1);
        for raw in [
            "",
            "null",
            "{}",
            r#"{"unknown":{"Remux":24}}"#,
            r#"{"resourceType":{"Remux":1,"Remux":2}}"#,
            r#"{"resourceType":{"Remux":0.10000000000000001}}"#,
            r#"{"resourceType":{"Remux":2},"resource_type":{"BluRay":1}}"#,
            r#"{"videoFormat":{"weight":1,"tiers":3}}"#,
            r#"{"custom_attributes":{"weight":-2,"items":{"AI超分":-500}}}"#,
            r#"{"resourceType":[1,{"Remux":24}]}"#,
            r#"[["resourceType",1,{"Remux":24}]]"#,
            r#"[{"resourceType":{"Remux":24}}]"#,
            r#"{"releaseGroup":{"weight":2,"items":[{"name":"x","score":2,"typo":1}]}}"#,
        ] {
            assert!(weights(raw).is_err(), "{raw}");
        }
    }

    fn categories(raw: &str) -> Result<SymediaImportReport, ImportError> {
        import_symedia_rules(&SymediaImportInput {
            category_yaml: Some(raw.into()),
            ..Default::default()
        })
    }
    #[test]
    fn yaml_preserves_order_csv_inline_lists_and_empty_fallbacks() {
        let report = categories(
            r#"
movie:
  动画电影:
    genre_ids: "16" # first
  华语电影:
    original_language: 'zh,cn,bo,za'
  外语电影:
tv:
  综艺:
    genre_ids: [10764, 10767]
    origin_country: "CN,HK,TW"
  未分类:
    fallback: true
"#,
        )
        .unwrap();
        let cats = report.naming.categories;
        cats.validate().unwrap();
        assert_eq!(cats.movie[0].genre_ids, [16]);
        assert_eq!(cats.movie[1].original_language, ["zh", "cn", "bo", "za"]);
        assert_eq!(cats.tv[0].origin_country, ["CN", "HK", "TW"]);
        assert!(cats.movie[2].fallback && cats.tv[1].fallback);
    }

    #[test]
    fn yaml_rejects_reserved_plain_key_indicators() {
        for indicator in "@`&*!%?:-,[]{}#|>'\"".chars() {
            let yaml = format!("movie:\n  {indicator}invalid:\n");
            assert!(
                matches!(categories(&yaml), Err(ImportError::Yaml { line: 2, .. })),
                "{yaml}"
            );
        }
        assert!(categories("movie:\n  #invalid:\n  Other:\n").is_err());
        assert!(categories("movie:\n  # Fallback: all movies\n  Other:\n").is_ok());
    }

    #[test]
    fn yaml_rejects_ambiguous_indentation_tags_and_duplicates() {
        for bad in [
            " &root",
            " *root",
            " !custom",
            "\n   Film:",
            "\n\tFilm:",
            "\n    genre_ids: 16",
            "\n  Film:\n     genre_ids: 16",
            "\n  Film:\n    genre_ids: [16,]",
            "\n  Film:\n    original_language: +zh",
            "\n  Film:\n    genre_ids: 16\n    genre_ids: 99",
            "\n  Film:\n    genre_ids: 16\n  Film:",
            "\n  Film:\n    typo: 16",
            "\n  Film:\n    genre_ids: \"16",
            "\n  Film:\n    genre_ids: *ref",
        ] {
            let yaml = format!("movie:{bad}\n  Other:\ntv:\n  Other:");
            assert!(
                matches!(categories(&yaml), Err(ImportError::Yaml { .. })),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn leading_character_class_with_an_arrow_is_a_line_rewrite() {
        let input = SymediaImportInput {
            custom_keywords: Some("[abc] => x".into()),
            ..Default::default()
        };
        let report = import_symedia_rules(&input).unwrap();
        assert!(report.diagnostics.is_empty());
        assert_eq!(
            report.naming.rewrite_rules,
            [RewriteRule::FilenameReplace {
                pattern: TextMatch::Regex("[abc]".into()),
                replacement: "x".into()
            }]
        );
    }

    #[test]
    fn malformed_keyword_arrays_never_fall_back_to_regexes() {
        for raw in [
            "[null]",
            " \n [42]",
            "[{}]",
            "[false]",
            "[invalid]",
            r#"["ok",null]"#,
            r#"["[abc] => x",null]"#,
            r#"["a",]"#,
        ] {
            let input = SymediaImportInput {
                custom_keywords: Some(raw.into()),
                ..Default::default()
            };
            assert!(
                matches!(import_symedia_rules(&input), Err(ImportError::Json(_))),
                "{raw}"
            );
        }
        let input = SymediaImportInput {
            custom_keywords: Some(r#" ["[abc] => x"]"#.into()),
            ..Default::default()
        };
        assert_eq!(
            import_symedia_rules(&input)
                .unwrap()
                .naming
                .rewrite_rules
                .len(),
            1
        );
    }

    #[test]
    fn episode_offsets_do_not_discard_capture_constraints() {
        for (digits, kind) in [
            (r"\d{3}", DiagnosticKind::UnsupportedKeyword),
            (r"\d{3,1}", DiagnosticKind::UnsupportedRegex),
            ("[0-9]{2,4}", DiagnosticKind::UnsupportedKeyword),
            (r"\d{2,}", DiagnosticKind::UnsupportedKeyword),
            (r"\d+?", DiagnosticKind::UnsupportedKeyword),
            (r"\D+", DiagnosticKind::UnsupportedKeyword),
        ] {
            let line = format!(r"Show S02E({digits}) => {{[tmdbid=123;type=tv;s=1;e=\1@+52]}}");
            let report = import_symedia_rules(&SymediaImportInput {
                custom_keywords: Some(line.clone()),
                ..Default::default()
            })
            .unwrap();
            assert!(report.naming.rewrite_rules.is_empty(), "{line}");
            assert_eq!(report.diagnostics.len(), 1);
            assert_eq!(report.diagnostics[0].kind, kind, "{line}");
            assert_eq!(report.diagnostics[0].source, line);
            let parsed =
                parse_media_name("Show S02E01.mkv", &report.naming.rewrite_rules, &[]).unwrap();
            assert!(parsed.provider_ids.is_empty());
            let ep = parsed.episode.unwrap();
            assert_eq!((ep.season, ep.span.start()), (2, 1));
        }
    }

    #[test]
    fn keyword_combination_and_capture_replacement_do_not_evaluate_arithmetic() {
        let input = SymediaImportInput {
            custom_keywords: Some(
                r#"第([0-9]+)集 => S02E\1
租借女友 S02 => 租借女友 S01 && S01E <>  >> EP+12
第 <> 集 >> 2*EP+1
"#
                .into(),
            ),
            ..Default::default()
        };
        let report = import_symedia_rules(&input).unwrap();
        assert_eq!(report.diagnostics.len(), 1);
        assert!(report.diagnostics[0].source.contains("2*EP"));
        let parsed =
            parse_media_name("租借女友 第03集.mkv", &report.naming.rewrite_rules, &[]).unwrap();
        let episode = parsed.episode.unwrap();
        assert_eq!((episode.season, episode.span.start()), (1, 15));
    }

    #[test]
    fn keyword_offsets_retarget_whole_spans_after_filename_cleanup() {
        let input = SymediaImportInput {
            custom_keywords: Some(
                r#"# anime
别名 => 一念永恒
一念永恒 S02E(\d+) => {[tmdbid=123;type=tv;s=1;e=\1@+52]}
(?<=foo)bar => baz
"#
                .into(),
            ),
            ..Default::default()
        };
        let report = import_symedia_rules(&input).unwrap();
        assert_eq!(report.diagnostics.len(), 1);
        assert!(report.diagnostics[0].source.contains("(?<=foo)"));
        let rules = &report.naming.rewrite_rules;
        assert_eq!(rules.len(), 2);
        let parsed = parse_media_name("别名 S02E01-E02.mkv", rules, &[]).unwrap();
        assert_eq!(parsed.provider_ids["Tmdb"], "123");
        let episode = parsed.episode.unwrap();
        assert_eq!(
            (episode.season, episode.span.start(), episode.span.end()),
            (1, 53, Some(54))
        );
    }
}
