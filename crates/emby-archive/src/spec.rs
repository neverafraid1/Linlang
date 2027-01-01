//! Merge probe evidence with filename-only attributes. A missing observation
//! is different from a probe which positively ruled a feature out.
use crate::config::Object;
use crate::parser::{EpisodeMatch, ParsedMediaName};
use TriState::{Absent, Known, Unknown};
use serde::{Deserialize, Deserializer, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum TriState<T> {
    Known(T),
    Absent,
    #[default]
    Unknown,
}

impl<T> TriState<T> {
    fn is_unknown(&self) -> bool {
        matches!(self, Unknown)
    }

    pub fn known(&self) -> Option<&T> {
        match self {
            Known(value) => Some(value),
            Absent | Unknown => None,
        }
    }
}

/// The adapter supplies the original basename and size even for an unprobed
/// file. Track labels are normalized by the adapter (e.g. "2160p", "HEVC").
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContainerFactsInput {
    pub filename: String,
    pub size_bytes: Option<u64>,
    pub has_video_track: bool,
    pub video_format: TriState<String>,
    pub dolby_vision: TriState<String>,
    /// Accepts both separate base layers and combined probe labels.
    pub dynamic_range: TriState<String>,
    pub color_depth: TriState<String>,
    pub video_codec: TriState<String>,
    pub frame_rate: TriState<String>,
    pub audio_codec: TriState<String>,
    pub subtitle: TriState<String>,
}

/// Minimal media_versions.extra_data.archive_spec. Scores and bucket names
/// are deliberately recomputed against the current profile.
/// Edition is required. For scored attributes, omission means unknown,
/// null means confirmed absence, and a string is the observed value.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PersistedArchiveSpec {
    pub edition: Option<String>,
    #[serde(
        skip_serializing_if = "TriState::is_unknown",
        serialize_with = "serialize_evidence"
    )]
    pub resource_type: TriState<String>,
    #[serde(
        skip_serializing_if = "TriState::is_unknown",
        serialize_with = "serialize_evidence"
    )]
    pub release_group: TriState<String>,
}

fn serialize_evidence<S: serde::Serializer>(
    value: &TriState<String>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    value.known().serialize(serializer)
}

fn attribute<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    let value = Option::<String>::deserialize(d)?;
    if value.as_ref().is_some_and(|s| {
        s.is_empty() || s.trim() != s || s.contains(['/', '\\']) || s.chars().any(char::is_control)
    }) {
        return Err(serde::de::Error::custom("invalid archive attribute"));
    }
    Ok(value)
}

fn deserialize_evidence<'de, D: Deserializer<'de>>(d: D) -> Result<TriState<String>, D::Error> {
    Ok(attribute(d)?.map_or(Absent, Known))
}

impl<'de> Deserialize<'de> for PersistedArchiveSpec {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Fields {
            #[serde(deserialize_with = "attribute")]
            edition: Option<String>,
            #[serde(default, deserialize_with = "deserialize_evidence")]
            resource_type: TriState<String>,
            #[serde(default, deserialize_with = "deserialize_evidence")]
            release_group: TriState<String>,
        }
        let Object(fields) = Object::<Fields>::deserialize(d)?;
        Ok(Self {
            edition: fields.edition,
            resource_type: fields.resource_type,
            release_group: fields.release_group,
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CanonicalMediaSpec {
    pub filename: String,
    pub size_bytes: Option<u64>,
    pub episode: Option<EpisodeMatch>,
    pub edition: Option<String>,
    pub video_format: TriState<String>,
    pub audio_codec: TriState<String>,
    pub resource_type: TriState<String>,
    pub dolby_vision: TriState<String>,
    pub file_extension: TriState<String>,
    pub dynamic_range: TriState<String>,
    pub color_depth: TriState<String>,
    pub video_codec: TriState<String>,
    pub subtitle: TriState<String>,
    pub release_group: TriState<String>,
    pub frame_rate: TriState<String>,
}

impl CanonicalMediaSpec {
    // merge_spec leaves all video fields unknown without a video track.
    // File size, subtitles and release attributes cannot establish a probe.
    pub(crate) fn has_video_evidence(&self) -> bool {
        [
            &self.video_format,
            &self.dolby_vision,
            &self.dynamic_range,
            &self.color_depth,
            &self.video_codec,
            &self.frame_rate,
        ]
        .into_iter()
        .any(|field| !matches!(field, Unknown))
    }
}

impl From<&CanonicalMediaSpec> for PersistedArchiveSpec {
    fn from(spec: &CanonicalMediaSpec) -> Self {
        Self {
            edition: spec.edition.clone(),
            resource_type: spec.resource_type.clone(),
            release_group: spec.release_group.clone(),
        }
    }
}

fn dv_tag(tag: &str) -> bool {
    matches!(tag, "DV" | "DOVI" | "DOLBYVISION")
        || ["DOVIP", "DVP", "DOVIPROFILE"].iter().any(|prefix| {
            tag.strip_prefix(prefix)
                .is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
        })
}

fn range_label(label: &str) -> (bool, TriState<String>) {
    let tag = label.to_ascii_uppercase().replace([' ', '_', '-'], "");
    match tag.as_str() {
        "DV+HDR10" | "DOVI+HDR10" | "DOVIWITHHDR10" | "DOLBYVISIONWITHHDR10" => {
            (true, Known("HDR10".into()))
        }
        "DV+HLG" | "DOVI+HLG" | "DOVIWITHHLG" | "DOLBYVISIONWITHHLG" => (true, Known("HLG".into())),
        "DV+HDR10+" | "DOVI+HDR10+" => (true, Known("HDR10+".into())),
        "HDR10PLUS" => (false, Known("HDR10+".into())),
        "HYBRIDLOGGAMMA" | "HYPERLOGGAMMA" => (false, Known("HLG".into())),
        _ if dv_tag(&tag) => (true, Unknown),
        _ => (false, Known(label.into())),
    }
}

// Supplemental filename hints are only usable with a real video stream.
// In particular a bare DV profile does not establish its base-layer range.
fn video_range(
    facts: &ContainerFactsInput,
    basename: &str,
) -> (TriState<String>, TriState<String>) {
    let mut dv = facts.dolby_vision.clone();
    let mut range = facts.dynamic_range.clone();
    if let Known(label) = &range {
        let (combined, base) = range_label(label);
        if combined && !matches!(dv, Known(_)) {
            dv = Known("DV".into());
        }
        return (dv, base);
    }
    if range == Unknown && !matches!(dv, Known(_)) {
        let name = basename.to_ascii_uppercase();
        for part in name.split(['.', ' ', '_', '-', '[', ']']) {
            let (has_dv, base) = range_label(part);
            if has_dv && dv == Unknown {
                dv = Known("DV".into());
            }
            if base
                .known()
                .is_some_and(|v| matches!(v.as_str(), "HDR10+" | "HDR10" | "HLG" | "HDR"))
            {
                range = base;
            }
        }
    }
    (dv, range)
}

pub fn merge_spec(
    container: Option<&ContainerFactsInput>,
    parsed: &ParsedMediaName,
    persisted: Option<&PersistedArchiveSpec>,
) -> CanonicalMediaSpec {
    let (edition, resource_type, release_group) = match persisted {
        Some(s) => (&s.edition, s.resource_type.clone(), s.release_group.clone()),
        None => (
            &parsed.edition,
            parsed.resource_type.clone().map_or(Absent, Known),
            parsed.release_group.clone().map_or(Absent, Known),
        ),
    };
    let mut spec = CanonicalMediaSpec {
        episode: parsed.episode,
        edition: edition.clone(),
        resource_type,
        release_group,
        ..Default::default()
    };
    let Some(facts) = container else {
        return spec;
    };
    spec.filename = facts
        .filename
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or_default()
        .to_owned();
    spec.file_extension = spec
        .filename
        .rsplit_once('.')
        .filter(|(stem, ext)| !stem.is_empty() && !ext.is_empty())
        .map_or(Unknown, |(_, ext)| Known(ext.to_ascii_lowercase()));
    spec.size_bytes = facts.size_bytes;
    spec.audio_codec = facts.audio_codec.clone();
    spec.subtitle = facts.subtitle.clone();
    if facts.has_video_track {
        spec.video_format = facts.video_format.clone();
        spec.video_codec = facts.video_codec.clone();
        spec.color_depth = facts.color_depth.clone();
        spec.frame_rate = facts.frame_rate.clone();
        (spec.dolby_vision, spec.dynamic_range) = video_range(facts, &spec.filename);
    }
    spec
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse_media_name;

    fn merge(facts: &ContainerFactsInput) -> CanonicalMediaSpec {
        let parsed = parse_media_name(&facts.filename, &[], &[]).unwrap();
        merge_spec(Some(facts), &parsed, None)
    }

    #[test]
    fn explicit_video_evidence_beats_conflicting_filename_and_never_invents_hdr() {
        let mut facts = ContainerFactsInput {
            filename: "Film.2020.HDR10.1080p.mkv".into(),
            has_video_track: true,
            video_format: Known("2160p".into()),
            dynamic_range: Known("DoViP7".into()),
            ..Default::default()
        };
        let spec = merge(&facts);
        assert_eq!(spec.video_format, Known("2160p".into()));
        assert_eq!(spec.dolby_vision, Known("DV".into()));
        assert_eq!(spec.dynamic_range, Unknown);
        for (tag, other) in [
            ("DV+HDR10", "HDR10"),
            ("DOVIWithHDR10", "HDR10"),
            ("DOVIWithHLG", "HLG"),
        ] {
            facts.dynamic_range = Known(tag.into());
            let spec = merge(&facts);
            assert_eq!(spec.dolby_vision, Known("DV".into()));
            assert_eq!(spec.dynamic_range, Known(other.into()));
        }
        facts.filename = "Film.DoViP7.mkv".into();
        facts.dynamic_range = Known("SDR".into());
        facts.dolby_vision = Absent;
        assert_eq!(merge(&facts).dolby_vision, Absent);
        facts.dolby_vision = Unknown;
        facts.dynamic_range = Unknown;
        assert_eq!(merge(&facts).dolby_vision, Known("DV".into()));
        assert_eq!(merge(&facts).dynamic_range, Unknown);
    }

    #[test]
    fn subtitle_only_is_not_a_video_probe_even_with_filename_hints() {
        let facts = ContainerFactsInput {
            filename: "Film.1080p.DV.HDR10.mkv".into(),
            subtitle: Known("zh".into()),
            ..Default::default()
        };
        let spec = merge(&facts);
        assert_eq!(spec.subtitle, Known("zh".into()));
        assert_eq!(spec.video_format, Unknown);
        assert_eq!(spec.dolby_vision, Unknown);
        assert_eq!(spec.dynamic_range, Unknown);
        assert_eq!(spec.file_extension, Known("mkv".into()));
    }

    #[test]
    fn range_hints_are_basename_only_and_can_supplement_absent_dv() {
        let mut facts = ContainerFactsInput {
            filename: "parent.DV.HDR10.folder/Film.mkv".into(),
            has_video_track: true,
            ..Default::default()
        };
        let spec = merge(&facts);
        assert_eq!((spec.dolby_vision, spec.dynamic_range), (Unknown, Unknown));
        facts.filename = "Film.HDR10Plus.mkv".into();
        facts.dolby_vision = Absent;
        assert_eq!(merge(&facts).dynamic_range, Known("HDR10+".into()));
        facts.filename = r"parent.HLG.folder\Film.DV.HDR10.mkv".into();
        let spec = merge(&facts);
        assert_eq!(spec.dolby_vision, Absent);
        assert_eq!(spec.dynamic_range, Known("HDR10".into()));
        facts.dynamic_range = Known("HLG".into());
        assert_eq!(merge(&facts).dynamic_range, Known("HLG".into()));
    }

    #[test]
    fn persisted_attributes_require_edition_and_reject_malformed_or_duplicate_evidence() {
        for raw in [
            r#"{}"#,
            r#"{"edition":"","resource_type":null,"release_group":null}"#,
            r#"{"edition":null,"resource_type":"  ","release_group":null}"#,
            r#"{"edition":null,"resource_type":null,"release_group":" A"}"#,
            r#"{"edition":null,"edition":"IMAX","resource_type":null,"release_group":null}"#,
            r#"{"edition":null,"resource_type":null,"resource_type":"Remux"}"#,
            r#"{"edition":null,"release_group":null,"release_group":null}"#,
            r#"{"edition":null,"resource_type":false}"#,
            r#"{"edition":null,"release_group":{}}"#,
            r#"{"resource_type":null,"release_group":null}"#,
            r#"[null,null,null]"#,
        ] {
            assert!(
                serde_json::from_str::<PersistedArchiveSpec>(raw).is_err(),
                "{raw}"
            );
        }
        let obj = serde_json::to_string(&PersistedArchiveSpec::default()).unwrap();
        assert_eq!(
            serde_json::from_str::<PersistedArchiveSpec>(&obj).unwrap(),
            PersistedArchiveSpec::default()
        );
    }

    #[test]
    fn persisted_evidence_round_trips_unknown_absent_and_known_across_renames() {
        let renamed = parse_media_name("Film.2024.IMAX.Remux-FD.mkv", &[], &[]).unwrap();
        for (resource_type, release_group, json) in [
            (Unknown, Absent, r#"{"edition":null,"release_group":null}"#),
            (Absent, Unknown, r#"{"edition":null,"resource_type":null}"#),
            (
                Known("BluRay".into()),
                Known("GOOD".into()),
                r#"{"edition":null,"resource_type":"BluRay","release_group":"GOOD"}"#,
            ),
        ] {
            let spec = CanonicalMediaSpec {
                resource_type,
                release_group,
                ..Default::default()
            };
            let serialized = serde_json::to_string(&PersistedArchiveSpec::from(&spec)).unwrap();
            assert_eq!(serialized, json);
            let saved = serde_json::from_str(&serialized).unwrap();
            assert_eq!(merge_spec(None, &renamed, Some(&saved)), spec);
        }
    }

    #[test]
    fn explicit_absences_survive_misleading_renames() {
        let saved =
            serde_json::from_str(r#"{"edition":null,"resource_type":null,"release_group":null}"#)
                .unwrap();
        let renamed = parse_media_name("Film.2024.IMAX.Remux-FD.mkv", &[], &[]).unwrap();
        let spec = merge_spec(None, &renamed, Some(&saved));
        assert_eq!(spec.edition, None);
        assert_eq!(spec.resource_type, Absent);
        assert_eq!(spec.release_group, Absent);
    }

    #[test]
    fn physical_attributes_round_trip_across_renames() {
        let parsed = parse_media_name("Film.2024.IMAX.Enhanced.Remux-FD.mkv", &[], &[]).unwrap();
        let saved = PersistedArchiveSpec::from(&merge_spec(None, &parsed, None));
        let renamed = parse_media_name("Film.2024.mkv", &[], &[]).unwrap();
        let spec = merge_spec(None, &renamed, Some(&saved));
        assert_eq!(spec.edition.as_deref(), Some("IMAX Enhanced"));
        assert_eq!(spec.resource_type, Known("Remux".into()));
        assert_eq!(spec.release_group, Known("FD".into()));
        assert_eq!(spec.video_format, Unknown);
        assert!(
            serde_json::from_str::<PersistedArchiveSpec>(
                r#"{"edition":null,"resource_type":null,"release_group":null,"score":0}"#
            )
            .is_err()
        );
    }
}
