//! Pure comparison for an already identified entity. The caller supplies all
//! its candidate versions, including different editions, and checks playback
//! before executing an upgrade.
mod decimal;

use std::collections::HashSet;

use crate::config::{
    ArchiveConfigError, ArchiveDisposalConfig, ArchiveQualityProfileConfig, ArchiveWashConfig,
    DisposalPolicy, HardRejectRule, QUALITY_DIMENSION_COUNT, SourceDisposalPolicy, WashMode,
    compile_pattern, is_quality_dimension,
};
use crate::eligibility::video_stem;
use crate::spec::{CanonicalMediaSpec, TriState};
use decimal::Decimal;
use regex::Regex;
use serde::Serialize;

const BYTES_PER_GB: f64 = 1_073_741_824.;

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct ScoreBounds {
    pub min_possible: f64,
    pub max_possible: f64,
}

#[derive(Clone, Copy)]
struct ExactBounds {
    min: Decimal,
    max: Decimal,
}

impl ExactBounds {
    fn point(value: Decimal) -> Self {
        Self {
            min: value,
            max: value,
        }
    }

    fn add(&mut self, other: Self) {
        self.min = self.min + other.min;
        self.max = self.max + other.max;
    }

    fn report(self) -> Result<ScoreBounds, ArchiveConfigError> {
        let min_possible = self.min.report()?;
        let max_possible = if self.min == self.max {
            min_possible
        } else {
            self.max.report()?
        };
        Ok(ScoreBounds {
            min_possible,
            max_possible,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DimensionScore {
    pub name: String,
    pub evidence: TriState<String>,
    pub weight: f64,
    pub matched_pattern: Option<String>,
    pub tier_score: Option<f64>,
    /// None means unknown. Confirmed absence scores exactly zero.
    pub points: Option<f64>,
    pub bounds: ScoreBounds,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ScoreBreakdown {
    pub edition_bucket: String,
    pub dimensions: Vec<DimensionScore>,
    pub size_gb: Option<f64>,
    pub capped_size_bonus: Option<f64>,
    pub total: Option<f64>,
    pub bounds: ScoreBounds,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncumbentCandidate {
    pub version_id: i64,
    pub spec: CanonicalMediaSpec,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct IncumbentScore {
    pub version_id: i64,
    pub score: ScoreBreakdown,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DecisionReport {
    pub incoming: ScoreBreakdown,
    /// All incumbents in input order, including coexisting edition buckets.
    pub incumbents: Vec<IncumbentScore>,
    pub wash_mode: WashMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfirmationReason {
    MultipleIncumbents,
    PartialEpisodeOverlap,
    IncompleteEvidence,
    TieBand,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum ArchiveDecision {
    InvalidConfig {
        error: String,
    },
    HardReject {
        rule: HardRejectRule,
        disposal: SourceDisposalPolicy,
        report: DecisionReport,
    },
    NewArrival {
        report: DecisionReport,
    },
    KeepMultiVersion {
        report: DecisionReport,
    },
    NeedsConfirmation {
        reason: ConfirmationReason,
        report: DecisionReport,
    },
    SkipExisting {
        report: DecisionReport,
    },
    WashUpgrade {
        version_id: i64,
        disposal: DisposalPolicy,
        report: DecisionReport,
    },
    SkipBelowMargin {
        report: DecisionReport,
    },
    RejectLowerQuality {
        // The journal needs the exact bucket winner. Keep the public report unchanged.
        #[serde(skip)]
        version_id: i64,
        disposal: SourceDisposalPolicy,
        report: DecisionReport,
    },
}

fn evidence<'a>(
    spec: &'a CanonicalMediaSpec,
    name: &str,
) -> Result<&'a TriState<String>, ArchiveConfigError> {
    Ok(match name {
        "video_format" => &spec.video_format,
        "audio_codec" => &spec.audio_codec,
        "resource_type" => &spec.resource_type,
        "dolby_vision" => &spec.dolby_vision,
        "file_extension" => &spec.file_extension,
        "dynamic_range" => &spec.dynamic_range,
        "color_depth" => &spec.color_depth,
        "video_codec" => &spec.video_codec,
        "subtitle" => &spec.subtitle,
        "release_group" => &spec.release_group,
        "frame_rate" => &spec.frame_rate,
        _ => return Err(ArchiveConfigError::Invalid("unmapped quality dimension")),
    })
}

struct CompiledBucket<'a> {
    name: &'a str,
    regex: Option<Regex>,
}

struct CompiledTier<'a> {
    pattern: &'a str,
    score: f64,
    regex: Regex,
}

struct CompiledDimension<'a> {
    name: &'a str,
    weight: f64,
    tiers: Vec<CompiledTier<'a>>,
    unknown_low: f64,
    unknown_high: f64,
}

enum CompiledHardRejectMatcher<'a> {
    Tag(Regex),
    Dimension { name: &'a str, regex: Regex },
    Extension(&'a str),
}

struct CompiledHardReject<'a> {
    rule: &'a HardRejectRule,
    matcher: CompiledHardRejectMatcher<'a>,
}

impl<'a> CompiledHardReject<'a> {
    fn compile(rule: &'a HardRejectRule) -> Result<Self, ArchiveConfigError> {
        let matcher = match rule {
            HardRejectRule::Dimension { name, .. } if !is_quality_dimension(name) => {
                return Err(ArchiveConfigError::Invalid("unknown hard reject dimension"));
            }
            HardRejectRule::Tag { pattern } => {
                let regex = compile_pattern(pattern)?;
                if regex.is_match("") {
                    return Err(ArchiveConfigError::Invalid(
                        "hard reject tag matches empty input",
                    ));
                }
                CompiledHardRejectMatcher::Tag(regex)
            }
            HardRejectRule::Dimension { name, pattern } => {
                let regex = compile_pattern(pattern)?;
                if regex.is_match("") {
                    return Err(ArchiveConfigError::Invalid(
                        "hard reject tag matches empty input",
                    ));
                }
                CompiledHardRejectMatcher::Dimension { name, regex }
            }
            HardRejectRule::Extension { extension } => {
                if extension.is_empty() || !extension.bytes().all(|b| b.is_ascii_alphanumeric()) {
                    return Err(ArchiveConfigError::Invalid("expected bare file extension"));
                }
                CompiledHardRejectMatcher::Extension(extension)
            }
        };
        Ok(Self { rule, matcher })
    }

    fn matches(&self, spec: &CanonicalMediaSpec) -> Result<bool, ArchiveConfigError> {
        Ok(match &self.matcher {
            CompiledHardRejectMatcher::Tag(regex) => {
                let stem = video_stem(&spec.filename).unwrap_or(&spec.filename);
                regex.is_match(stem)
                    || spec
                        .release_group
                        .known()
                        .is_some_and(|s| regex.is_match(s))
            }
            CompiledHardRejectMatcher::Dimension { name, regex } => evidence(spec, name)?
                .known()
                .is_some_and(|s| regex.is_match(s)),
            CompiledHardRejectMatcher::Extension(extension) => spec
                .file_extension
                .known()
                .is_some_and(|ext| ext.eq_ignore_ascii_case(extension)),
        })
    }
}

struct CompiledProfile<'a> {
    edition_buckets: Vec<CompiledBucket<'a>>,
    dimensions: Vec<CompiledDimension<'a>>,
    size_weight: f64,
    size_cap: Decimal,
    hard_rejects: Vec<CompiledHardReject<'a>>,
}

impl<'a> CompiledProfile<'a> {
    fn compile(profile: &'a ArchiveQualityProfileConfig) -> Result<Self, ArchiveConfigError> {
        if ![profile.size_weight, profile.max_size_bonus]
            .iter()
            .all(|n| n.is_finite() && *n >= 0.0)
        {
            return Err(ArchiveConfigError::Invalid("invalid size bonus"));
        }
        if profile.edition_buckets.is_empty() {
            return Err(ArchiveConfigError::Invalid("missing edition buckets"));
        }
        let mut bucket_names = HashSet::with_capacity(profile.edition_buckets.len());
        let mut edition_buckets = Vec::with_capacity(profile.edition_buckets.len());
        for (i, bucket) in profile.edition_buckets.iter().enumerate() {
            if bucket.name.trim().is_empty() {
                return Err(ArchiveConfigError::Invalid("empty edition bucket name"));
            }
            let regex = bucket.pattern.as_deref().map(compile_pattern).transpose()?;
            if !bucket_names.insert(bucket.name.as_str())
                || regex.is_none() != (i + 1 == profile.edition_buckets.len())
            {
                return Err(ArchiveConfigError::Invalid(
                    "edition buckets need unique names and one final fallback",
                ));
            }
            edition_buckets.push(CompiledBucket {
                name: &bucket.name,
                regex,
            });
        }

        if profile.dimensions.len() != QUALITY_DIMENSION_COUNT {
            return Err(ArchiveConfigError::Invalid(
                "expected all 11 quality dimensions",
            ));
        }
        let mut seen_dimensions = HashSet::with_capacity(profile.dimensions.len());
        let mut dimensions = Vec::with_capacity(profile.dimensions.len());
        for dim in &profile.dimensions {
            if !is_quality_dimension(&dim.name) {
                return Err(ArchiveConfigError::Invalid("unknown quality dimension"));
            }
            if !dim.weight.is_finite() || dim.weight < 0.0 || dim.tiers.is_empty() {
                return Err(ArchiveConfigError::Invalid(
                    "invalid dimension weight or missing tiers",
                ));
            }
            let mut tiers = Vec::with_capacity(dim.tiers.len());
            let (mut unknown_low, mut unknown_high) = (0_f64, 0_f64);
            for tier in &dim.tiers {
                if !tier.score.is_finite() {
                    return Err(ArchiveConfigError::Invalid("non-finite tier score"));
                }
                let regex = compile_pattern(&tier.pattern)?;
                unknown_low = unknown_low.min(tier.score);
                unknown_high = unknown_high.max(tier.score);
                tiers.push(CompiledTier {
                    pattern: &tier.pattern,
                    score: tier.score,
                    regex,
                });
            }
            if !seen_dimensions.insert(dim.name.as_str()) {
                return Err(ArchiveConfigError::Invalid("duplicate quality dimension"));
            }
            dimensions.push(CompiledDimension {
                name: &dim.name,
                weight: dim.weight,
                tiers,
                unknown_low,
                unknown_high,
            });
        }

        let hard_rejects = profile
            .hard_reject_tags
            .iter()
            .map(CompiledHardReject::compile)
            .collect::<Result<Vec<_>, _>>()?;
        let size_cap = if profile.size_weight == 0. {
            Decimal::ZERO
        } else {
            Decimal::product(profile.max_size_bonus, 1.)?
        };

        Ok(Self {
            edition_buckets,
            dimensions,
            size_weight: profile.size_weight,
            size_cap,
            hard_rejects,
        })
    }

    fn bucket(&self, spec: &CanonicalMediaSpec) -> Result<String, ArchiveConfigError> {
        for rule in &self.edition_buckets {
            let Some(regex) = &rule.regex else {
                return Ok(rule.name.to_owned());
            };
            if let Some(edition) = &spec.edition
                && regex.is_match(edition)
            {
                return Ok(rule.name.to_owned());
            }
        }
        Err(ArchiveConfigError::Invalid("missing edition fallback"))
    }

    fn hard_reject(
        &self,
        spec: &CanonicalMediaSpec,
    ) -> Result<Option<&'a HardRejectRule>, ArchiveConfigError> {
        for rule in &self.hard_rejects {
            if rule.matches(spec)? {
                return Ok(Some(rule.rule));
            }
        }
        Ok(None)
    }

    /// GB is measured in binary gigabytes throughout, including SizeOnly comparisons.
    fn score(
        &self,
        spec: &CanonicalMediaSpec,
    ) -> Result<(ScoreBreakdown, ExactBounds), ArchiveConfigError> {
        let mut exact = ExactBounds::point(Decimal::ZERO);
        let dimensions = self
            .dimensions
            .iter()
            .map(|dim| score_dimension(spec, dim, &mut exact))
            .collect::<Result<Vec<_>, _>>()?;
        let size_gb = spec.size_bytes.map(|n| n as f64 / BYTES_PER_GB);
        // Only the logarithm is approximate. Its decimal value participates
        // in the same exact multiplication, cap and sum as the weighted tiers.
        let bonus = size_gb
            .map(|gb| Decimal::product(self.size_weight, (gb + 1.).ln()))
            .transpose()?
            .map(|b| b.min(self.size_cap));
        exact.add(bonus.map_or(
            ExactBounds {
                min: Decimal::ZERO,
                max: self.size_cap,
            },
            ExactBounds::point,
        ));
        let bounds = exact.report()?;
        let complete = (bonus.is_some() || self.size_cap == Decimal::ZERO)
            && dimensions.iter().all(|d| d.points.is_some());
        let score = ScoreBreakdown {
            edition_bucket: self.bucket(spec)?,
            dimensions,
            size_gb,
            capped_size_bonus: bonus.map(Decimal::report).transpose()?,
            total: complete.then_some(bounds.min_possible),
            bounds,
        };
        Ok((score, exact))
    }
}

fn score_dimension(
    spec: &CanonicalMediaSpec,
    dim: &CompiledDimension<'_>,
    total: &mut ExactBounds,
) -> Result<DimensionScore, ArchiveConfigError> {
    let value = evidence(spec, dim.name)?;
    let mut matched = None;
    if let TriState::Known(label) = value {
        for tier in &dim.tiers {
            if tier.regex.is_match(label) {
                matched = Some(tier);
                break;
            }
        }
    }
    let range = if *value == TriState::Unknown {
        // Even the most specific tier list may miss, so include zero on both
        // sides. Weights are nonnegative, so only weight the two extrema.
        ExactBounds {
            min: Decimal::product(dim.unknown_low, dim.weight)?,
            max: Decimal::product(dim.unknown_high, dim.weight)?,
        }
    } else {
        ExactBounds::point(Decimal::product(
            matched.map_or(0., |tier| tier.score),
            dim.weight,
        )?)
    };
    total.add(range);
    let bounds = range.report()?;
    Ok(DimensionScore {
        name: dim.name.to_owned(),
        evidence: value.clone(),
        weight: dim.weight,
        matched_pattern: matched.map(|tier| tier.pattern.to_owned()),
        tier_score: matched.map(|tier| tier.score),
        points: (*value != TriState::Unknown).then_some(bounds.min_possible),
        bounds,
    })
}

pub fn score_spec(
    spec: &CanonicalMediaSpec,
    profile: &ArchiveQualityProfileConfig,
) -> Result<ScoreBreakdown, ArchiveConfigError> {
    let compiled = CompiledProfile::compile(profile)?;
    compiled.score(spec).map(|(score, _)| score)
}

/// Can also be called before probing with just basename and extension evidence.
pub fn hard_reject<'a>(
    spec: &CanonicalMediaSpec,
    rules: &'a [HardRejectRule],
) -> Result<Option<&'a HardRejectRule>, ArchiveConfigError> {
    for rule in rules {
        let compiled = CompiledHardReject::compile(rule)?;
        if compiled.matches(spec)? {
            return Ok(Some(rule));
        }
    }
    Ok(None)
}

#[derive(Clone, Copy)]
enum Outcome {
    Confirm(ConfirmationReason),
    Upgrade,
    BelowMargin,
    Lower,
}

fn comparison(
    new: ExactBounds,
    old: ExactBounds,
    sizes: Option<(u64, u64)>,
    wash: &ArchiveWashConfig,
) -> Result<Outcome, ArchiveConfigError> {
    use ConfirmationReason::*;
    use Outcome::*;
    // Complete evidence is a point interval. A decision is deterministic only
    // when the entire difference interval falls in a single decision band.
    let (min_diff, max_diff, unit) = if wash.wash_mode == WashMode::SizeOnly {
        let Some((a, b)) = sizes else {
            return Ok(Confirm(IncompleteEvidence));
        };
        let diff = Decimal::bytes(a) - Decimal::bytes(b);
        (diff, diff, BYTES_PER_GB)
    } else {
        (new.min - old.max, new.max - old.min, 1.)
    };
    let tie = Decimal::product(wash.tie_band, unit)?;
    let lower = Decimal::ZERO - tie;
    let margin = Decimal::product(wash.upgrade_margin, unit)?;
    Ok(if min_diff >= lower && max_diff <= tie {
        Confirm(TieBand)
    } else if min_diff > margin {
        Upgrade
    } else if min_diff > tie && max_diff <= margin {
        BelowMargin
    } else if max_diff < lower {
        Lower
    } else {
        Confirm(IncompleteEvidence)
    })
}

fn decide(
    incoming: &CanonicalMediaSpec,
    incumbents: &[IncumbentCandidate],
    wash: &ArchiveWashConfig,
    disposal: &ArchiveDisposalConfig,
    profile: &ArchiveQualityProfileConfig,
) -> Result<ArchiveDecision, ArchiveConfigError> {
    use ArchiveDecision::*;
    use ConfirmationReason::*;
    wash.validate()?;
    disposal.validate()?;
    let compiled = CompiledProfile::compile(profile)?;
    let rejected = compiled.hard_reject(incoming)?;
    let (score, bounds) = compiled.score(incoming)?;
    let mut report = DecisionReport {
        incoming: score,
        incumbents: Vec::with_capacity(incumbents.len()),
        wash_mode: wash.wash_mode,
    };
    let mut matching = None;
    let mut multiple = false;
    for candidate in incumbents {
        let (score, exact) = compiled.score(&candidate.spec)?;
        if score.edition_bucket == report.incoming.edition_bucket {
            multiple = matching.replace((candidate, exact)).is_some();
        }
        report.incumbents.push(IncumbentScore {
            version_id: candidate.version_id,
            score,
        });
    }
    if let Some(rule) = rejected {
        return Ok(HardReject {
            rule: rule.clone(),
            disposal: disposal.hard_reject_source_disposal.clone(),
            report,
        });
    }
    let Some((old, old_bounds)) = matching else {
        return Ok(if incumbents.is_empty() {
            NewArrival { report }
        } else {
            KeepMultiVersion { report }
        });
    };
    if multiple {
        return Ok(NeedsConfirmation {
            reason: MultipleIncumbents,
            report,
        });
    }
    match wash.wash_mode {
        WashMode::KeepAll => return Ok(KeepMultiVersion { report }),
        WashMode::SkipExisting => return Ok(SkipExisting { report }),
        WashMode::SizeOnly | WashMode::MetaWeight => {}
    }
    if old.spec.episode != incoming.episode {
        return Ok(NeedsConfirmation {
            reason: PartialEpisodeOverlap,
            report,
        });
    }
    if !incoming.has_video_evidence() || !old.spec.has_video_evidence() {
        return Ok(NeedsConfirmation {
            reason: IncompleteEvidence,
            report,
        });
    }
    let sizes = incoming.size_bytes.zip(old.spec.size_bytes);
    Ok(match comparison(bounds, old_bounds, sizes, wash)? {
        Outcome::Confirm(reason) => NeedsConfirmation { reason, report },
        Outcome::Upgrade => WashUpgrade {
            version_id: old.version_id,
            disposal: disposal.replaced_old_disposal.clone(),
            report,
        },
        Outcome::BelowMargin => SkipBelowMargin { report },
        Outcome::Lower => RejectLowerQuality {
            version_id: old.version_id,
            disposal: disposal.lower_quality_source_disposal.clone(),
            report,
        },
    })
}

pub fn evaluate_decision(
    incoming: &CanonicalMediaSpec,
    incumbents: &[IncumbentCandidate],
    wash: &ArchiveWashConfig,
    disposal: &ArchiveDisposalConfig,
    profile: &ArchiveQualityProfileConfig,
) -> ArchiveDecision {
    decide(incoming, incumbents, wash, disposal, profile).unwrap_or_else(|e| {
        ArchiveDecision::InvalidConfig {
            error: e.to_string(),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse_media_name;
    use crate::spec::{ContainerFactsInput, TriState::*, merge_spec};
    use ArchiveDecision::*;
    use ConfirmationReason::*;

    fn film() -> CanonicalMediaSpec {
        CanonicalMediaSpec {
            filename: "Film.mkv".into(),
            size_bytes: Some(0),
            episode: None,
            edition: None,
            video_format: Known("1080p".into()),
            file_extension: Known("mkv".into()),
            dolby_vision: Absent,
            dynamic_range: Absent,
            video_codec: Absent,
            audio_codec: Absent,
            color_depth: Absent,
            subtitle: Absent,
            frame_rate: Absent,
            resource_type: Absent,
            release_group: Absent,
        }
    }
    fn candidate(spec: CanonicalMediaSpec) -> IncumbentCandidate {
        IncumbentCandidate {
            version_id: 42,
            spec,
        }
    }
    fn decide(
        new: &CanonicalMediaSpec,
        old: &[IncumbentCandidate],
        mode: WashMode,
        profile: &ArchiveQualityProfileConfig,
    ) -> ArchiveDecision {
        evaluate_decision(
            new,
            old,
            &ArchiveWashConfig {
                wash_mode: mode,
                ..Default::default()
            },
            &ArchiveDisposalConfig::recycle_dir("/recycle"),
            profile,
        )
    }
    fn compare(new: &CanonicalMediaSpec, old: CanonicalMediaSpec) -> ArchiveDecision {
        decide(
            new,
            &[candidate(old)],
            WashMode::MetaWeight,
            &Default::default(),
        )
    }

    #[test]
    fn breakdown_explains_every_weighted_tier_and_the_uncapped_bonus() {
        let facts = ContainerFactsInput {
            filename: "Film.2024.IMAX.Enhanced.Remux-FD.MKV".into(),
            size_bytes: Some(3 << 30),
            has_video_track: true,
            video_format: Known("2160p".into()),
            audio_codec: Known("TrueHD Atmos".into()),
            dynamic_range: Known("DV+HDR10+".into()),
            color_depth: Known("10 bit".into()),
            video_codec: Known("HEVC".into()),
            subtitle: Known("zh".into()),
            frame_rate: Known("23.976".into()),
            ..Default::default()
        };
        let parsed = parse_media_name(&facts.filename, &[], &[]).unwrap();
        let spec = merge_spec(Some(&facts), &parsed, None);
        let KeepMultiVersion { report } = compare(&spec, film()) else {
            panic!("different edition buckets must coexist")
        };
        assert_eq!(report.incumbents[0].version_id, 42);
        assert_eq!(report.incumbents[0].score.edition_bucket, "Best");
        let score = report.incoming;
        assert_eq!(score.edition_bucket, "IMAX Enhanced");
        let expected = [
            ("video_format", 1.35, 24., 32.4),
            ("audio_codec", 1.15, 16., 18.4),
            ("resource_type", 1.10, 24., 26.4),
            ("dolby_vision", 1.10, 8., 8.8),
            ("file_extension", 1., 4., 4.),
            ("dynamic_range", 0.90, 8., 7.2),
            ("color_depth", 0.45, 4., 1.8),
            ("video_codec", 0.35, 4., 1.4),
            ("subtitle", 0.35, 4., 1.4),
            ("release_group", 0.30, 1., 0.3),
            ("frame_rate", 0.02, 2., 0.04),
        ];
        assert_eq!(score.dimensions.len(), expected.len());
        for (dim, (name, weight, tier, points)) in score.dimensions.iter().zip(expected) {
            assert_eq!(dim.name, name);
            assert!(dim.matched_pattern.is_some());
            assert_eq!(dim.weight, weight);
            assert_eq!(dim.tier_score, Some(tier));
            assert_eq!(dim.points, Some(points));
        }
        let bonus = 0.15 * 4_f64.ln();
        assert_eq!(score.capped_size_bonus, Some(bonus));
        assert_eq!(score.total, Some(102.14 + bonus));
    }

    #[test]
    fn dual_range_scores_once_per_dimension_and_caps_size() {
        let parsed = parse_media_name("Film.mkv", &[], &[]).unwrap();
        let facts = ContainerFactsInput {
            has_video_track: true,
            dynamic_range: Known("DV+HDR10".into()),
            ..Default::default()
        };
        let merged = merge_spec(Some(&facts), &parsed, None);
        let spec = CanonicalMediaSpec {
            dolby_vision: merged.dolby_vision,
            dynamic_range: merged.dynamic_range,
            size_bytes: Some(1 << 50),
            ..film()
        };
        let score = score_spec(&spec, &Default::default()).unwrap();
        assert_eq!(score.dimensions.len(), 11);
        assert_eq!(score.capped_size_bonus, Some(1.5));
        let points = |name| {
            score
                .dimensions
                .iter()
                .find(|s| s.name == name)
                .unwrap()
                .points
        };
        assert_eq!(points("dolby_vision"), Some(8.0 * 1.10));
        assert_eq!(points("dynamic_range"), Some(6.0 * 0.90));
        let expected = 16. * 1.35 + 4. + 8. * 1.10 + 6. * 0.90 + 1.5;
        assert!((score.total.unwrap() - expected).abs() < 1e-10);
        assert_eq!(score.bounds.min_possible, score.bounds.max_possible);
        let mut profile = ArchiveQualityProfileConfig::default();
        profile.dimensions[0].tiers[0].pattern = "1080p".into();
        assert_eq!(
            score_spec(&film(), &profile).unwrap().dimensions[0].points,
            Some(32. * 1.35)
        );
    }

    #[test]
    fn subtitle_only_incumbent_is_never_a_zero_score_video() {
        let parsed = parse_media_name("Film.mkv", &[], &[]).unwrap();
        let facts = ContainerFactsInput {
            filename: "Film.mkv".into(),
            subtitle: Known("zh".into()),
            ..Default::default()
        };
        let old = merge_spec(Some(&facts), &parsed, None);
        let NeedsConfirmation {
            reason: IncompleteEvidence,
            report,
        } = compare(&film(), old)
        else {
            panic!("unsafe decision")
        };
        let score = &report.incumbents[0].score;
        assert_eq!(score.total, None);
        assert!(score.bounds.max_possible > report.incoming.bounds.max_possible);
        assert!(score.bounds.min_possible < report.incoming.bounds.min_possible);
        assert_eq!(score.dimensions[0].points, None);
    }

    #[test]
    fn size_and_high_scoring_tags_cannot_replace_an_unprobed_incumbent() {
        let parsed = parse_media_name("Film.mkv", &[], &[]).unwrap();
        let old = merge_spec(
            Some(&ContainerFactsInput {
                filename: "Film.mkv".into(),
                size_bytes: Some(1 << 30),
                subtitle: Known("zh".into()),
                ..Default::default()
            }),
            &parsed,
            None,
        );
        let new = CanonicalMediaSpec {
            size_bytes: Some(10 << 30),
            resource_type: Known("Remux".into()),
            ..film()
        };
        let mut profile = ArchiveQualityProfileConfig::default();
        profile.dimensions[2].weight = 100.;
        let list = [candidate(old)];
        for mode in [WashMode::MetaWeight, WashMode::SizeOnly] {
            assert!(matches!(
                decide(&new, &list, mode, &profile),
                NeedsConfirmation {
                    reason: IncompleteEvidence,
                    ..
                }
            ));
        }
    }

    #[test]
    fn audio_only_incoming_cannot_replace_video_in_either_wash_mode() {
        let facts = ContainerFactsInput {
            filename: "Film.2160p.Remux.mkv".into(),
            size_bytes: Some(10 << 30),
            audio_codec: Known("TrueHD Atmos".into()),
            ..Default::default()
        };
        let parsed = parse_media_name(&facts.filename, &[], &[]).unwrap();
        let incoming = merge_spec(Some(&facts), &parsed, None);
        let old = [candidate(film())];
        let profile = ArchiveQualityProfileConfig::default();
        let score = score_spec(&incoming, &profile).unwrap();
        let incumbent = score_spec(&old[0].spec, &profile).unwrap();
        assert!(score.bounds.min_possible > incumbent.bounds.max_possible + 1.);
        for mode in [WashMode::MetaWeight, WashMode::SizeOnly] {
            assert!(
                matches!(
                    decide(&incoming, &old, mode, &profile),
                    NeedsConfirmation {
                        reason: IncompleteEvidence,
                        ..
                    }
                ),
                "{mode:?}"
            );
        }
    }

    #[test]
    fn fractional_interval_starting_at_the_upgrade_margin_needs_confirmation() {
        let mut profile = ArchiveQualityProfileConfig::default();
        profile.dimensions[0].weight = 1.;
        profile.dimensions[0].tiers[2].score = 2.2;
        profile.dimensions[0].tiers[3].score = 1.2;
        profile.dimensions[4].weight = 0.;
        profile.dimensions[9].weight = 0.1;
        let new = CanonicalMediaSpec {
            release_group: Unknown,
            ..film()
        };
        let old = [candidate(CanonicalMediaSpec {
            video_format: Known("720p".into()),
            ..film()
        })];
        let wash = ArchiveWashConfig {
            wash_mode: WashMode::MetaWeight,
            tie_band: 0.5,
            upgrade_margin: 1.,
            ..Default::default()
        };
        let check = |new: &CanonicalMediaSpec, profile: &ArchiveQualityProfileConfig| {
            evaluate_decision(
                new,
                &old,
                &wash,
                &ArchiveDisposalConfig::recycle_dir("/bin"),
                profile,
            )
        };
        let NeedsConfirmation {
            reason: IncompleteEvidence,
            report,
        } = check(&new, &profile)
        else {
            panic!("the difference interval [1.0, 1.1] crosses the strict upgrade boundary")
        };
        assert_eq!(
            report.incoming.bounds,
            ScoreBounds {
                min_possible: 2.2,
                max_possible: 2.3
            }
        );
        assert_eq!(report.incumbents[0].score.total, Some(1.2));
        assert!(matches!(check(&film(), &profile), SkipBelowMargin { .. }));
        profile.dimensions[0].tiers[2].score = 2.2001;
        assert!(matches!(check(&new, &profile), WashUpgrade { .. }));
    }

    #[test]
    fn decimal_products_sums_and_both_tie_endpoints_are_exact() {
        let check = |new, old, weight, tie_band, upgrade_margin| {
            let mut profile = ArchiveQualityProfileConfig::default();
            profile.dimensions[0].weight = weight;
            profile.dimensions[0].tiers[2].score = new;
            profile.dimensions[0].tiers[3].score = old;
            let wash = ArchiveWashConfig {
                wash_mode: WashMode::MetaWeight,
                tie_band,
                upgrade_margin,
                ..Default::default()
            };
            let incumbent = CanonicalMediaSpec {
                video_format: Known("720p".into()),
                ..film()
            };
            evaluate_decision(
                &film(),
                &[candidate(incumbent)],
                &wash,
                &ArchiveDisposalConfig::recycle_dir("/bin"),
                &profile,
            )
        };
        // Both scores also include the mkv tier.
        for (new, old) in [(4.3, 3.8), (3.8, 4.3)] {
            assert!(matches!(
                check(new, old, 1., 0.5, 1.),
                NeedsConfirmation {
                    reason: TieBand,
                    ..
                }
            ));
        }
        assert!(matches!(
            check(4., 3., 0.1, 0., 0.1),
            SkipBelowMargin { .. }
        ));
        assert!(matches!(check(0.6, 0.5, 1., 0., 0.09), WashUpgrade { .. }));
        assert!(matches!(check(0.6, 0., 1., 0.5, 0.5), WashUpgrade { .. }));
        assert!(matches!(
            check(2.2_f64.next_up(), 1.2, 1., 0.5, 1.),
            WashUpgrade { .. }
        ));
    }

    #[test]
    fn capped_size_bonus_reaches_but_does_not_cross_the_margin() {
        let mut profile = ArchiveQualityProfileConfig {
            size_weight: 1.,
            max_size_bonus: 0.1,
            ..Default::default()
        };
        profile.dimensions[0].weight = 1.;
        profile.dimensions[0].tiers[2].score = 2.1;
        profile.dimensions[0].tiers[3].score = 1.2;
        profile.dimensions[4].weight = 0.;
        let new = CanonicalMediaSpec {
            size_bytes: Some(1 << 30),
            ..film()
        };
        let old = candidate(CanonicalMediaSpec {
            video_format: Known("720p".into()),
            ..film()
        });
        let SkipBelowMargin { report } = decide(&new, &[old], WashMode::MetaWeight, &profile)
        else {
            panic!("2.1 + 0.1 - 1.2 is exactly the margin")
        };
        assert_eq!(report.incoming.capped_size_bonus, Some(0.1));
        assert_eq!(report.incoming.total, Some(2.2));
    }

    #[test]
    fn size_only_preserves_a_single_byte_around_the_margin() {
        let new = CanonicalMediaSpec {
            size_bytes: Some(u64::MAX),
            ..film()
        };
        let old = |diff| {
            candidate(CanonicalMediaSpec {
                size_bytes: Some(u64::MAX - diff),
                ..film()
            })
        };
        let check = |diff| decide(&new, &[old(diff)], WashMode::SizeOnly, &Default::default());
        assert!(matches!(check(1 << 30), SkipBelowMargin { .. }));
        assert!(matches!(check((1 << 30) + 1), WashUpgrade { .. }));
    }

    #[test]
    fn uncertain_advantage_entirely_below_margin_skips() {
        let mut profile = ArchiveQualityProfileConfig::default();
        profile.dimensions[0].weight = 1.;
        profile.dimensions[0].tiers[2].score = 0.75;
        profile.dimensions[4].weight = 0.;
        let subtitles = &mut profile.dimensions[8];
        subtitles.weight = 1.;
        subtitles.tiers[0].score = -0.15;
        subtitles.tiers[1].score = 0.15;
        let new = CanonicalMediaSpec {
            subtitle: Unknown,
            ..film()
        };
        let old = CanonicalMediaSpec {
            video_format: Known("480p".into()),
            ..film()
        };
        let wash = ArchiveWashConfig {
            wash_mode: WashMode::MetaWeight,
            tie_band: 0.5,
            upgrade_margin: 1.,
            ..Default::default()
        };
        let SkipBelowMargin { report } = evaluate_decision(
            &new,
            &[candidate(old)],
            &wash,
            &ArchiveDisposalConfig::recycle_dir("/bin"),
            &profile,
        ) else {
            panic!("every difference in [0.6, 0.9] is a skip")
        };
        assert_eq!(report.incumbents[0].score.total, Some(0.));
        assert_eq!(report.incoming.total, None);
        assert_eq!(
            report.incoming.bounds,
            ScoreBounds {
                min_possible: 0.6,
                max_possible: 0.9
            }
        );
    }

    #[test]
    fn unknown_intervals_include_zero_negative_tiers_and_strict_margins() {
        let mut p = ArchiveQualityProfileConfig::default();
        let group = p
            .dimensions
            .iter_mut()
            .find(|d| d.name == "release_group")
            .unwrap();
        group.weight = 1.;
        group.tiers[0].score = -3.;
        let unknown = CanonicalMediaSpec {
            release_group: Unknown,
            ..film()
        };
        let points = score_spec(&unknown, &p).unwrap();
        assert_eq!(points.bounds.max_possible - points.bounds.min_possible, 3.);
        let check = |new: &CanonicalMediaSpec, old| {
            decide(new, &[candidate(old)], WashMode::MetaWeight, &p)
        };
        let strong = CanonicalMediaSpec {
            video_format: Known("2160p".into()),
            ..film()
        };
        assert!(matches!(
            check(&unknown, strong.clone()),
            RejectLowerQuality { version_id: 42, .. }
        ));
        assert!(matches!(
            check(&strong, unknown.clone()),
            WashUpgrade { version_id: 42, .. }
        ));
        assert!(matches!(
            check(&unknown, film()),
            NeedsConfirmation {
                reason: IncompleteEvidence,
                ..
            }
        ));
        let exact = CanonicalMediaSpec {
            color_depth: Known("8".into()),
            ..film()
        };
        assert!(matches!(
            check(&exact, unknown),
            NeedsConfirmation {
                reason: IncompleteEvidence,
                ..
            }
        ));
    }

    #[test]
    fn persisted_tags_match_stems_and_groups_but_group_vetoes_ignore_titles() {
        let spec = |filename: &str| {
            let parsed = parse_media_name(filename, &[], &[]).unwrap();
            let facts = ContainerFactsInput {
                filename: filename.into(),
                ..Default::default()
            };
            merge_spec(Some(&facts), &parsed, None)
        };
        let bad = spec("Movie.1995.1080p-Bad.mkv");
        let good = spec("Bad Boys.1995.1080p-GOOD.mkv");
        let tags = [serde_json::from_str(r#"{"tag":{"pattern":"^Bad$"}}"#).unwrap()];
        let groups = [HardRejectRule::Dimension {
            name: "release_group".into(),
            pattern: "Bad".into(),
        }];
        for rules in [&tags, &groups] {
            assert!(hard_reject(&bad, rules).unwrap().is_some());
            assert!(hard_reject(&good, rules).unwrap().is_none());
        }
        let title = spec("Bad.mkv");
        assert!(hard_reject(&title, &tags).unwrap().is_some());
        assert!(hard_reject(&title, &groups).unwrap().is_none());
    }

    #[test]
    fn tag_and_dimension_vetoes_do_not_fall_back_to_other_fields() {
        let mut spec = CanonicalMediaSpec {
            resource_type: Known("Remux".into()),
            release_group: Unknown,
            ..film()
        };
        let tags = [serde_json::from_str(r#"{"tag":{"pattern":"Remux"}}"#).unwrap()];
        let scoped = |name: &str| HardRejectRule::Dimension {
            name: name.into(),
            pattern: "Remux".into(),
        };
        assert!(hard_reject(&spec, &tags).unwrap().is_none());
        assert!(
            hard_reject(&spec, &[scoped("resource_type")])
                .unwrap()
                .is_some()
        );
        assert!(
            hard_reject(&spec, &[scoped("release_group")])
                .unwrap()
                .is_none()
        );
        assert!(hard_reject(&spec, &[scoped("typo")]).is_err());
        spec.filename = "Remux.mkv".into();
        assert!(hard_reject(&spec, &tags).unwrap().is_some());
        assert!(
            hard_reject(&spec, &[scoped("release_group")])
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn hard_reject_precedes_arrival_multiple_modes_and_scores() {
        let mut p = ArchiveQualityProfileConfig::default();
        p.hard_reject_tags.push(HardRejectRule::Tag {
            pattern: "AI超分".into(),
        });
        let new = CanonicalMediaSpec {
            filename: "Film.AI超分.mkv".into(),
            video_format: Known("4320p".into()),
            ..film()
        };
        let old = [candidate(film()), candidate(film())];
        for set in [&old[..], &old[..0]] {
            assert!(matches!(
                decide(&new, set, WashMode::KeepAll, &p),
                HardReject { .. }
            ));
        }
        p.hard_reject_tags = vec![HardRejectRule::Extension {
            extension: "MKV".into(),
        }];
        let disposal = ArchiveDisposalConfig {
            hard_reject_source_disposal: SourceDisposalPolicy::KeepInPlace,
            ..ArchiveDisposalConfig::recycle_dir("/bin")
        };
        assert!(matches!(
            evaluate_decision(&new, &old, &Default::default(), &disposal, &p),
            HardReject {
                disposal: SourceDisposalPolicy::KeepInPlace,
                ..
            }
        ));
    }

    #[test]
    fn buckets_are_ordered_and_only_same_bucket_competes() {
        let p = ArchiveQualityProfileConfig::default();
        for (edition, expected) in [
            ("IMAX Enhanced", "IMAX Enhanced"),
            ("3D", "3D版"),
            ("IMAX", "IMAX"),
            ("Director's Cut", "导演剪辑版"),
            ("Extended", "加长版"),
            ("Uncut", "未删减版"),
            ("Unrated", "未分级版"),
            ("Other", "Best"),
        ] {
            let spec = CanonicalMediaSpec {
                edition: Some(edition.into()),
                ..film()
            };
            assert_eq!(score_spec(&spec, &p).unwrap().edition_bucket, expected);
        }
        let imax = CanonicalMediaSpec {
            edition: Some("IMAX Enhanced".into()),
            ..film()
        };
        assert!(matches!(
            decide(&film(), &[], WashMode::SkipExisting, &p),
            NewArrival { .. }
        ));
        assert!(matches!(compare(&imax, film()), KeepMultiVersion { .. }));
        let old = [candidate(imax), candidate(film())];
        assert!(matches!(
            decide(&film(), &old, WashMode::SkipExisting, &p),
            SkipExisting { .. }
        ));
    }

    #[test]
    fn multiplicity_then_mode_then_episode_span_then_unknown() {
        let episode = |name| parse_media_name(name, &[], &[]).unwrap().episode;
        let new = CanonicalMediaSpec {
            episode: episode("Show.S01E02.mkv"),
            ..film()
        };
        let old = CanonicalMediaSpec {
            episode: episode("Show.S01E01-E02.mkv"),
            video_format: Unknown,
            ..film()
        };
        let p = ArchiveQualityProfileConfig::default();
        let list = [candidate(old.clone()), candidate(old.clone())];
        for mode in [WashMode::KeepAll, WashMode::SkipExisting] {
            assert!(matches!(
                decide(&new, &list, mode, &p),
                NeedsConfirmation {
                    reason: MultipleIncumbents,
                    ..
                }
            ));
        }
        assert!(matches!(
            decide(&new, &list[..1], WashMode::KeepAll, &p),
            KeepMultiVersion { .. }
        ));
        assert!(matches!(
            decide(&new, &list[..1], WashMode::SkipExisting, &p),
            SkipExisting { .. }
        ));
        assert!(matches!(
            compare(&new, old),
            NeedsConfirmation {
                reason: PartialEpisodeOverlap,
                ..
            }
        ));
    }

    #[test]
    fn a_better_single_episode_cannot_replace_a_complete_double_episode() {
        let new = CanonicalMediaSpec {
            episode: parse_media_name("Show.S01E02.mkv", &[], &[])
                .unwrap()
                .episode,
            video_format: Known("2160p".into()),
            size_bytes: Some(10 << 30),
            ..film()
        };
        let mut old = film();
        old.episode = parse_media_name("Show.S01E01-E02.mkv", &[], &[])
            .unwrap()
            .episode;
        for mode in [WashMode::MetaWeight, WashMode::SizeOnly] {
            let profile = ArchiveQualityProfileConfig::default();
            assert!(matches!(
                decide(&new, &[candidate(old.clone())], mode, &profile),
                NeedsConfirmation {
                    reason: PartialEpisodeOverlap,
                    ..
                }
            ));
            let matched = CanonicalMediaSpec {
                episode: new.episode,
                ..old.clone()
            };
            assert!(matches!(
                decide(&new, &[candidate(matched)], mode, &profile),
                WashUpgrade { version_id: 42, .. }
            ));
        }
    }

    #[test]
    fn exact_boundary_table_and_size_only_mode() {
        let mut p = ArchiveQualityProfileConfig::default();
        p.dimensions[0].weight = 1.;
        let check = |diff: f64| {
            let mut p = p.clone();
            p.dimensions[0].tiers[2].score = diff;
            let old = CanonicalMediaSpec {
                video_format: Absent,
                ..film()
            };
            decide(&film(), &[candidate(old)], WashMode::MetaWeight, &p)
        };
        for diff in [-0.5, 0., 0.5] {
            assert!(matches!(
                check(diff),
                NeedsConfirmation {
                    reason: TieBand,
                    ..
                }
            ));
        }
        for diff in [0.51, 1.] {
            assert!(matches!(check(diff), SkipBelowMargin { .. }));
        }
        assert!(matches!(check(1.01), WashUpgrade { .. }));
        assert!(matches!(check(-0.51), RejectLowerQuality { .. }));
        let large = CanonicalMediaSpec {
            size_bytes: Some(2 << 30),
            video_format: Unknown,
            ..film()
        };
        assert!(matches!(
            decide(&large, &[candidate(film())], WashMode::SizeOnly, &p),
            WashUpgrade { .. }
        ));
    }

    #[test]
    fn invalid_profile_never_authorizes_disposal() {
        let mut p = ArchiveQualityProfileConfig::default();
        p.hard_reject_tags.push(HardRejectRule::Tag {
            pattern: "(?<=bad)".into(),
        });
        assert!(matches!(
            decide(&film(), &[], WashMode::MetaWeight, &p),
            InvalidConfig { .. }
        ));
    }
}
