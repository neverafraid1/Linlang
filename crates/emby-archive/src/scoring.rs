//! Pure comparison for an already identified entity. The caller supplies all
//! its candidate versions, including different editions, and checks playback
//! before executing an upgrade.
use crate::config::{
    ArchiveConfigError, ArchiveDisposalConfig, ArchiveQualityProfileConfig, ArchiveWashConfig,
    DisposalPolicy, HardRejectRule, SourceDisposalPolicy, WashMode, WeightedDimension,
    compile_pattern,
};
use crate::spec::{CanonicalMediaSpec, TriState};
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct ScoreBounds {
    pub min_possible: f64,
    pub max_possible: f64,
}

impl ScoreBounds {
    fn exact(value: f64) -> Self {
        Self {
            min_possible: value,
            max_possible: value,
        }
    }

    fn add(&mut self, other: Self) -> Result<(), ArchiveConfigError> {
        self.min_possible += other.min_possible;
        self.max_possible += other.max_possible;
        if self.min_possible.is_finite() && self.max_possible.is_finite() {
            Ok(())
        } else {
            Err(ArchiveConfigError::Invalid("weighted score overflow"))
        }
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

fn score_dimension(
    spec: &CanonicalMediaSpec,
    dim: &WeightedDimension,
) -> Result<DimensionScore, ArchiveConfigError> {
    let value = evidence(spec, &dim.name)?;
    let mut matched = None;
    if let TriState::Known(label) = value {
        for tier in &dim.tiers {
            if compile_pattern(&tier.pattern)?.is_match(label) {
                matched = Some(tier);
                break;
            }
        }
    }
    let (points, bounds) = if *value == TriState::Unknown {
        // Even the most specific tier list may miss, so include zero on both
        // sides of the interval, including for entirely negative profiles.
        let mut range = ScoreBounds::exact(0.);
        for tier in &dim.tiers {
            let score = tier.score * dim.weight;
            range.min_possible = range.min_possible.min(score);
            range.max_possible = range.max_possible.max(score);
        }
        (None, range)
    } else {
        let score = matched.map_or(0., |tier| tier.score * dim.weight);
        (Some(score), ScoreBounds::exact(score))
    };
    Ok(DimensionScore {
        name: dim.name.clone(),
        evidence: value.clone(),
        weight: dim.weight,
        matched_pattern: matched.map(|tier| tier.pattern.clone()),
        tier_score: matched.map(|tier| tier.score),
        points,
        bounds,
    })
}

fn bucket(
    spec: &CanonicalMediaSpec,
    p: &ArchiveQualityProfileConfig,
) -> Result<String, ArchiveConfigError> {
    for rule in &p.edition_buckets {
        let Some(pattern) = &rule.pattern else {
            return Ok(rule.name.clone());
        };
        if let Some(edition) = &spec.edition
            && compile_pattern(pattern)?.is_match(edition)
        {
            return Ok(rule.name.clone());
        }
    }
    Err(ArchiveConfigError::Invalid("missing edition fallback"))
}

/// GB is measured in binary gigabytes throughout, including SizeOnly comparisons.
fn score_validated(
    spec: &CanonicalMediaSpec,
    p: &ArchiveQualityProfileConfig,
) -> Result<ScoreBreakdown, ArchiveConfigError> {
    let dimensions = p
        .dimensions
        .iter()
        .map(|dim| score_dimension(spec, dim))
        .collect::<Result<Vec<_>, _>>()?;
    let size_gb = spec.size_bytes.map(|n| n as f64 / 1_073_741_824.);
    let bonus = size_gb.map(|gb| (p.size_weight * (gb + 1.).ln()).min(p.max_size_bonus));
    let mut bounds = ScoreBounds::exact(0.);
    for dim in &dimensions {
        bounds.add(dim.bounds)?;
    }
    let possible_bonus = if p.size_weight == 0. {
        0.
    } else {
        p.max_size_bonus
    };
    bounds.add(bonus.map_or(
        ScoreBounds {
            min_possible: 0.,
            max_possible: possible_bonus,
        },
        ScoreBounds::exact,
    ))?;
    let complete =
        (bonus.is_some() || possible_bonus == 0.) && dimensions.iter().all(|d| d.points.is_some());
    Ok(ScoreBreakdown {
        edition_bucket: bucket(spec, p)?,
        dimensions,
        size_gb,
        capped_size_bonus: bonus,
        total: complete.then_some(bounds.min_possible),
        bounds,
    })
}

pub fn score_spec(
    spec: &CanonicalMediaSpec,
    profile: &ArchiveQualityProfileConfig,
) -> Result<ScoreBreakdown, ArchiveConfigError> {
    profile.validate()?;
    score_validated(spec, profile)
}

/// Can also be called before probing with just basename and extension evidence.
pub fn hard_reject<'a>(
    spec: &CanonicalMediaSpec,
    rules: &'a [HardRejectRule],
) -> Result<Option<&'a HardRejectRule>, ArchiveConfigError> {
    for rule in rules {
        rule.validate()?;
        let hit = match rule {
            HardRejectRule::Tag { pattern } => compile_pattern(pattern)?.is_match(&spec.filename),
            HardRejectRule::Dimension { name, pattern } => {
                let re = compile_pattern(pattern)?;
                evidence(spec, name)?
                    .known()
                    .is_some_and(|s| re.is_match(s))
            }
            HardRejectRule::Extension { extension } => spec
                .file_extension
                .known()
                .is_some_and(|ext| ext.eq_ignore_ascii_case(extension)),
        };
        if hit {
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

fn comparison(new: &ScoreBreakdown, old: &ScoreBreakdown, wash: &ArchiveWashConfig) -> Outcome {
    use ConfirmationReason::*;
    use Outcome::*;
    // Complete evidence is a point interval. A decision is deterministic only
    // when the entire difference interval falls in a single decision band.
    let (min_diff, max_diff) = if wash.wash_mode == WashMode::SizeOnly {
        let Some((a, b)) = new.size_gb.zip(old.size_gb) else {
            return Confirm(IncompleteEvidence);
        };
        (a - b, a - b)
    } else {
        (
            new.bounds.min_possible - old.bounds.max_possible,
            new.bounds.max_possible - old.bounds.min_possible,
        )
    };
    if min_diff >= -wash.tie_band && max_diff <= wash.tie_band {
        Confirm(TieBand)
    } else if min_diff > wash.upgrade_margin {
        Upgrade
    } else if min_diff > wash.tie_band && max_diff <= wash.upgrade_margin {
        BelowMargin
    } else if max_diff < -wash.tie_band {
        Lower
    } else {
        Confirm(IncompleteEvidence)
    }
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
    profile.validate()?;
    let rejected = hard_reject(incoming, &profile.hard_reject_tags)?;
    let report = DecisionReport {
        incoming: score_validated(incoming, profile)?,
        incumbents: incumbents
            .iter()
            .map(|c| {
                Ok(IncumbentScore {
                    version_id: c.version_id,
                    score: score_validated(&c.spec, profile)?,
                })
            })
            .collect::<Result<_, ArchiveConfigError>>()?,
        wash_mode: wash.wash_mode,
    };
    if let Some(rule) = rejected {
        return Ok(HardReject {
            rule: rule.clone(),
            disposal: disposal.hard_reject_source_disposal.clone(),
            report,
        });
    }
    let mut matching = incumbents
        .iter()
        .zip(&report.incumbents)
        .filter(|(_, i)| i.score.edition_bucket == report.incoming.edition_bucket);
    let Some((old, scored)) = matching.next() else {
        return Ok(if incumbents.is_empty() {
            NewArrival { report }
        } else {
            KeepMultiVersion { report }
        });
    };
    if matching.next().is_some() {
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
    Ok(match comparison(&report.incoming, &scored.score, wash) {
        Outcome::Confirm(reason) => NeedsConfirmation { reason, report },
        Outcome::Upgrade => WashUpgrade {
            version_id: old.version_id,
            disposal: disposal.replaced_old_disposal.clone(),
            report,
        },
        Outcome::BelowMargin => SkipBelowMargin { report },
        Outcome::Lower => RejectLowerQuality {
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
            ("video_format", 1.35, 24.),
            ("audio_codec", 1.15, 16.),
            ("resource_type", 1.10, 24.),
            ("dolby_vision", 1.10, 8.),
            ("file_extension", 1., 4.),
            ("dynamic_range", 0.90, 8.),
            ("color_depth", 0.45, 4.),
            ("video_codec", 0.35, 4.),
            ("subtitle", 0.35, 4.),
            ("release_group", 0.30, 1.),
            ("frame_rate", 0.02, 2.),
        ];
        let mut sum = 0.;
        assert_eq!(score.dimensions.len(), expected.len());
        for (dim, (name, weight, tier)) in score.dimensions.iter().zip(expected) {
            assert_eq!(dim.name, name);
            assert!(dim.matched_pattern.is_some());
            assert_eq!(dim.weight, weight);
            assert_eq!(dim.tier_score, Some(tier));
            assert_eq!(dim.points, Some(weight * tier));
            sum += weight * tier;
        }
        let bonus = 0.15 * 4_f64.ln();
        assert_eq!(score.capped_size_bonus, Some(bonus));
        assert_eq!(score.total, Some(sum + bonus));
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
            RejectLowerQuality { .. }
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
