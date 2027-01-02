//! Projection between the shared live probe and the pure evidence model.
use super::{
    config::ArchiveNamingRuleConfig,
    storage::{name, text},
    *,
};
use crate::media_probe::{
    LocalProbeAuth, MediaProbeRequest, ProbeIntent, ProbeResult, resolve_media_probe_authorized,
};
use emby_archive::{
    parser::{ParsedMediaName, parse_media_name},
    scoring::{DecisionReport, IncumbentCandidate},
    spec::{CanonicalMediaSpec, ContainerFactsInput, PersistedArchiveSpec, TriState, merge_spec},
};
use emby_core::{media_info::ProbedMediaFields, webhook::ArchiveWashNotification};
use emby_db::models::{LibraryRow, MediaItemRow};
use emby_dto::{
    enums::{ExtendedVideoTypes, MediaStreamType},
    media_source::MediaStream,
};
use emby_scraping::pre_identify::IdentifiedWork;
use std::path::{Path, PathBuf};
pub(super) fn streams(value: &Value) -> AppResult<Vec<MediaStream>> {
    <Vec<MediaStream> as serde::Deserialize>::deserialize(value).map_err(invalid)
}
pub(super) fn subtitle_streams(video: &Path, paths: &[PathBuf]) -> AppResult<Vec<Value>> {
    let stem = video
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(|| invalid("Missing video stem"))?;
    Ok(emby_library::ingestion::build_external_subtitle_streams(
        paths,
        stem,
        stem,
        &[],
    ))
}

pub(super) fn has_video(streams: &[MediaStream]) -> bool {
    streams
        .iter()
        .any(|s| s.stream_type == Some(MediaStreamType::Video))
}
fn audio_label(s: &MediaStream) -> Option<String> {
    let codec = s.codec.as_deref()?;
    let normalized = match codec.to_ascii_lowercase().as_str() {
        "eac3" | "e-ac-3" | "ddp" => "DDP",
        "dts"
            if s.profile
                .as_deref()
                .is_some_and(|p| p.contains("DTS-HD MA")) =>
        {
            "DTS-HD MA"
        }
        "truehd" => "TrueHD",
        _ => codec,
    };
    let atmos = match s.is_atmos {
        Some(value) => value,
        None if emby_media::probe::profile_rules_out_atmos(codec, s.profile.as_deref()) => false,
        None => {
            return emby_media::probe::atmos_profile(codec, s.profile.as_deref()?)
                .map(str::to_owned);
        }
    };
    Some(format!("{normalized}{}", if atmos { " Atmos" } else { "" }))
}
const AUDIO_TIER_TRUEHD_ATMOS: u8 = 5;
const AUDIO_TIER_LOSSLESS_HD: u8 = 4;
const AUDIO_TIER_DDP_ATMOS: u8 = 3;
const AUDIO_TIER_DDP_DTS: u8 = 2;
const AUDIO_TIER_AAC: u8 = 1;
const AUDIO_TIER_OTHER: u8 = 0;

fn audio_quality_tier(label: &str) -> u8 {
    let lower = label.to_ascii_lowercase();
    if lower.contains("truehd") && lower.contains("atmos") {
        AUDIO_TIER_TRUEHD_ATMOS
    } else if lower.contains("truehd") || lower.contains("dts-hd ma") {
        AUDIO_TIER_LOSSLESS_HD
    } else if lower.contains("ddp") && lower.contains("atmos") {
        AUDIO_TIER_DDP_ATMOS
    } else if lower.contains("ddp") || lower == "dts" || lower.starts_with("dts") {
        AUDIO_TIER_DDP_DTS
    } else if lower == "aac" {
        AUDIO_TIER_AAC
    } else {
        AUDIO_TIER_OTHER
    }
}

fn unknown_audio_potential_tier(s: &MediaStream) -> u8 {
    let Some(codec) = s.codec.as_deref() else {
        return AUDIO_TIER_TRUEHD_ATMOS;
    };
    match codec.to_ascii_lowercase().as_str() {
        "truehd" => AUDIO_TIER_TRUEHD_ATMOS,
        "eac3" | "e-ac-3" | "ddp" => AUDIO_TIER_DDP_ATMOS,
        _ => AUDIO_TIER_TRUEHD_ATMOS,
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct AudioRank {
    tier: u8,
    channels: i32,
    is_default: bool,
    index: std::cmp::Reverse<i32>,
    pos: std::cmp::Reverse<usize>,
}

fn select_audio_codec(tracks: &[MediaStream]) -> TriState<String> {
    use std::cmp::Reverse;
    let mut has_audio = false;
    let mut best_known: Option<(AudioRank, String)> = None;
    let mut max_unknown_tier: Option<u8> = None;

    for (pos, stream) in tracks
        .iter()
        .enumerate()
        .filter(|(_, s)| s.stream_type == Some(MediaStreamType::Audio))
    {
        has_audio = true;
        match audio_label(stream) {
            Some(label) => {
                let rank = AudioRank {
                    tier: audio_quality_tier(&label),
                    channels: stream.channels.unwrap_or(0),
                    is_default: stream.is_default,
                    index: Reverse(stream.index),
                    pos: Reverse(pos),
                };
                if best_known.as_ref().is_none_or(|(best, _)| rank > *best) {
                    best_known = Some((rank, label));
                }
            }
            None => {
                let ceiling = unknown_audio_potential_tier(stream);
                max_unknown_tier = Some(max_unknown_tier.map_or(ceiling, |cur| cur.max(ceiling)));
            }
        }
    }

    if !has_audio {
        return TriState::Absent;
    }
    match (best_known, max_unknown_tier) {
        (Some((best, _)), Some(unknown_ceiling)) if unknown_ceiling > best.tier => {
            TriState::Unknown
        }
        (Some((_, label)), _) => TriState::Known(label),
        (None, _) => TriState::Unknown,
    }
}

// A scope film often has its black bars cropped (e.g. 3840 × 1608).
// Keep the same width thresholds as the Telegram quality label.
fn resolution(width: Option<i32>, height: Option<i32>) -> TriState<String> {
    let lines = match (width.unwrap_or_default(), height.unwrap_or_default()) {
        (7600.., _) | (_, 4200..) => 4320,
        (3800.., _) | (_, 2100..) => 2160,
        (1900.., _) | (_, 1000..) => 1080,
        (1200.., _) | (_, 700..) => 720,
        (_, h @ 1..) => h,
        _ => return TriState::Unknown,
    };
    TriState::Known(format!("{lines}p"))
}
fn video_facts(facts: &mut ContainerFactsInput, s: &MediaStream) {
    use ExtendedVideoTypes as Range;
    use TriState::{Absent, Known, Unknown};
    facts.has_video_track = true;
    facts.video_format = resolution(s.width, s.height);
    facts.video_codec = s.codec.clone().map_or(Unknown, Known);
    facts.frame_rate = s
        .average_frame_rate
        .or(s.real_frame_rate)
        .map_or(Unknown, |v| Known(v.to_string()));
    facts.color_depth = s.bit_depth.map_or(Unknown, |d| Known(format!("{d}bit")));
    facts.dolby_vision = match (&s.extended_video_type, s.dv_profile) {
        (_, Some(p)) => Known(format!("DoViP{p}")),
        (Some(Range::DolbyVision), _) => Known("DV".into()),
        (None, None) if s.video_range.is_none() => Unknown,
        _ => Absent,
    };
    facts.dynamic_range = match s.extended_video_type {
        Some(Range::Hdr10Plus) => Known("HDR10+".into()),
        Some(Range::Hdr10) => Known("HDR10".into()),
        Some(Range::HyperLogGamma) => Known("HLG".into()),
        Some(Range::DolbyVision) => {
            use emby_media::probe::{DynamicRange, dovi_base_layer};
            match dovi_base_layer(s.dv_bl_signal_compatibility_id) {
                DynamicRange::DolbyVisionWithHdr10 => Known("HDR10".into()),
                DynamicRange::DolbyVisionWithHlg => Known("HLG".into()),
                _ if matches!(s.dv_bl_signal_compatibility_id, Some(0 | 2)) => Absent,
                _ => Unknown,
            }
        }
        _ => match s.video_range_type.as_deref().or(s.video_range.as_deref()) {
            Some("SDR") => Absent,
            Some(v) => Known(v.into()),
            None => Unknown,
        },
    }
}
pub(super) fn spec_for(
    parsed: &ParsedMediaName,
    p: &Path,
    size: i64,
    tracks: &[MediaStream],
    saved: Option<&PersistedArchiveSpec>,
) -> AppResult<CanonicalMediaSpec> {
    use TriState::{Absent, Known, Unknown};
    let mut facts = ContainerFactsInput {
        filename: name(p)?.into(),
        size_bytes: u64::try_from(size).ok(),
        ..Default::default()
    };
    if let Some(v) = tracks
        .iter()
        .find(|s| s.stream_type == Some(MediaStreamType::Video))
    {
        video_facts(&mut facts, v);
        facts.audio_codec = select_audio_codec(tracks);
        let subs: Vec<_> = tracks
            .iter()
            .filter(|s| s.stream_type == Some(MediaStreamType::Subtitle))
            .collect();
        let tags: Vec<_> = subs
            .iter()
            .flat_map(|s| [s.language.as_deref(), s.title.as_deref()])
            .flatten()
            .collect();
        facts.subtitle = if subs.is_empty() {
            Absent
        } else if tags.is_empty() {
            Unknown
        } else {
            Known(tags.join(" "))
        };
    }
    Ok(merge_spec(Some(&facts), parsed, saved))
}
pub(super) fn incumbents(
    rows: &[MediaItemRow],
    parsed: &ParsedMediaName,
    naming: &ArchiveNamingRuleConfig,
) -> AppResult<Vec<IncumbentCandidate>> {
    rows.iter()
        .map(|row| {
            let path = Path::new(
                row.path
                    .as_deref()
                    .ok_or_else(|| invalid("Missing incumbent path"))?,
            );
            let saved = row
                .extra_data
                .get("archive_spec")
                .map(<PersistedArchiveSpec as serde::Deserialize>::deserialize)
                .transpose()
                .map_err(invalid)?;
            let mut old = parse_media_name(name(path)?, &[], &naming.custom_release_groups)
                .map_err(invalid)?;
            // The catalog query has already proven the complete episode span.
            old.episode = parsed.episode;
            let spec = spec_for(
                &old,
                path,
                row.size.unwrap_or(-1),
                &streams(&row.media_streams)?,
                saved.as_ref(),
            )?;
            Ok(IncumbentCandidate {
                version_id: row.id,
                spec,
            })
        })
        .collect()
}
pub(super) fn context(
    s: &CanonicalMediaSpec,
    w: &IdentifiedWork,
    category: String,
) -> template::TemplateContext {
    let label = |v: &TriState<String>| v.known().cloned().unwrap_or_default();
    template::TemplateContext {
        category,
        title: w.title.clone(),
        year: w.year,
        tmdb_id: w.tmdb_id.map(|v| v.to_string()),
        episode: s.episode,
        edition: s.edition.clone().unwrap_or_default(),
        video_format: label(&s.video_format),
        resource_type: label(&s.resource_type),
        dolby_vision: label(&s.dolby_vision),
        dynamic_range: label(&s.dynamic_range),
        color_depth: label(&s.color_depth),
        video_codec: label(&s.video_codec),
        audio_codec: label(&s.audio_codec),
        frame_rate: label(&s.frame_rate),
        subtitle: label(&s.subtitle),
        release_group: label(&s.release_group),
        ext: label(&s.file_extension),
    }
}
fn quality(s: &CanonicalMediaSpec) -> Box<str> {
    [
        &s.video_format,
        &s.resource_type,
        &s.dolby_vision,
        &s.dynamic_range,
        &s.video_codec,
    ]
    .into_iter()
    .filter_map(|v| v.known().map(String::as_str))
    .collect::<Vec<_>>()
    .join(" ")
    .into()
}
pub(super) fn notification(
    work: &IdentifiedWork,
    lib: &LibraryRow,
    report: &DecisionReport,
    new: &CanonicalMediaSpec,
    old: &IncumbentCandidate,
) -> AppResult<ArchiveWashNotification> {
    let score = &report
        .incumbents
        .iter()
        .find(|i| i.version_id == old.version_id)
        .ok_or_else(|| conflict("Incomplete score report"))?
        .score;
    let episode = new.episode.map(|e| {
        format!(
            "S{:02}E{:02}{}",
            e.season,
            e.span.start(),
            e.span
                .end()
                .map(|n| format!("-E{n:02}"))
                .unwrap_or_default()
        )
        .into()
    });
    Ok(ArchiveWashNotification {
        title: work.title.clone().into(),
        original_title: work.original_title.clone().map(Into::into),
        year: work.year,
        media_type: if new.episode.is_some() {
            "Episode"
        } else {
            "Movie"
        }
        .into(),
        season_episode: episode,
        rating: work.vote_average,
        overview: work.overview.clone().map(Into::into),
        library_name: lib.name.clone().into(),
        edition_bucket: Some(report.incoming.edition_bucket.clone().into()),
        old_quality_label: quality(&old.spec),
        new_quality_label: quality(new),
        old_score: score.total.unwrap_or(score.bounds.max_possible),
        new_score: report
            .incoming
            .total
            .unwrap_or(report.incoming.bounds.min_possible),
        audio_label: new.audio_codec.known().cloned().map(Into::into),
        old_size_bytes: old.spec.size_bytes,
        new_size_bytes: new.size_bytes,
        release_group: new.release_group.known().cloned().map(Into::into),
        tmdb_id: work.tmdb_id.map(|id| id.to_string().into()),
        imdb_id: work.imdb_id.clone().map(Into::into),
        ..Default::default()
    })
}
impl ArchiveService {
    pub(super) async fn probe(
        &self,
        p: &Path,
        roots: Vec<PathBuf>,
        size: i64,
    ) -> AppResult<ProbeResult> {
        let source = emby_media::strm::MediaSource::Local { path: p.to_owned() };
        let auth = LocalProbeAuth::Policy {
            policy: emby_media::probe::LocalProbeRootPolicy::direct_only(roots),
            cloud: self.index.indexing.cloud.as_deref(),
        };
        let req = MediaProbeRequest {
            intent: ProbeIntent::Scan,
            content: (0, 0),
            source: &source,
            media_path: Some(p),
            data_dir: &self.data_dir,
            prefer_sidecar: false,
            persist_mode: emby_core::settings::MediaInfoPersistMode::Off,
            allow_live_probe: true,
            allow_remote_strm_probe: false,
            remote_strm_interval_ms: 0,
            probe_semaphore: &self.budget.probe_semaphore,
            background_cpu_budget: Some(&self.budget.background_cpu_budget),
            background_probe_gate: Some(&self.budget.background_probe_gate),
            remote_strm_throttle: None,
            known_sibling_sidecar: Some(None),
            check_central_sidecar: false,
            known_local_file_size: Some(size),
        };
        resolve_media_probe_authorized(req, auth)
            .await
            .map_err(internal)?
            .ok_or_else(|| conflict("Archive probe unavailable"))
    }
}

pub(super) fn cached_probe(value: &Value, fp: &str, path: &Path) -> AppResult<ProbedMediaFields> {
    let obj = value
        .as_object()
        .filter(|map| map.len() == 2)
        .ok_or_else(|| invalid("Invalid cached probe payload"))?;
    let saved_fp = obj
        .get("fingerprint")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("Invalid cached probe fingerprint"))?;
    let source = obj
        .get("source")
        .ok_or_else(|| invalid("Missing cached probe source"))?;
    if saved_fp != fp {
        return Err(conflict("Stale probe fingerprint"));
    }
    crate::media_probe::parse_mediainfo_sidecar(
        &serde_json::to_vec(source).map_err(internal)?,
        text(path)?,
    )
    .map_err(invalid)?
    .to_db_fields()
    .map_err(internal)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn archive_cropped_video_preserves_resolution_tier() {
        for (width, height, tier) in [
            (3840, 1608, "2160p"),
            (1920, 800, "1080p"),
            (1280, 532, "720p"),
        ] {
            assert_eq!(
                resolution(Some(width), Some(height)),
                TriState::Known(tier.into())
            );
        }
        assert_eq!(resolution(None, None), TriState::Unknown);
    }

    #[test]
    fn archive_evaluating_reuses_matching_probe_and_rejects_other_content() -> AppResult<()> {
        let path = Path::new("/incoming/Example.mkv");
        let fact = json!({"fingerprint":"unchanged","source":{"Size":4096,"MediaStreams":[
            {"Type":"Video","Width":3840,"Height":2160,"Codec":"hevc","DvProfile":7,"DvBlSignalCompatibilityId":6,"ExtendedVideoType":"DolbyVision"},
            {"Index":1,"Type":"Audio","Codec":"truehd","IsAtmos":true}
        ]}});
        let cached = cached_probe(&fact, "unchanged", path)?;
        assert!(cached_probe(&fact, "restored", path).is_err());
        let parsed = parse_media_name("Example.mkv", &[], &[]).map_err(invalid)?;
        let spec = spec_for(&parsed, path, 4096, &streams(&cached.media_streams)?, None)?;
        assert_eq!(spec.video_format.known().map(String::as_str), Some("2160p"));
        assert_eq!(
            spec.dynamic_range.known().map(String::as_str),
            Some("HDR10")
        );
        assert_eq!(
            spec.dolby_vision.known().map(String::as_str),
            Some("DoViP7")
        );
        assert_eq!(
            spec.audio_codec.known().map(String::as_str),
            Some("TrueHD Atmos")
        );
        Ok(())
    }

    #[test]
    fn archive_live_dolby_audio_survives_projection_and_drives_wash() -> AppResult<()> {
        use emby_archive::{
            config::ArchiveDisposalConfig,
            scoring::{ArchiveDecision, ConfirmationReason, evaluate_decision},
        };
        use emby_media::probe::{MediaFacts, Track, TrackKind};

        let projected = |height, codec: &str, atmos, profile: Option<&str>| {
            let facts = MediaFacts {
                container: Some("mkv".into()),
                size: Some(4096),
                run_time_ticks: None,
                bitrate: None,
                tracks: vec![
                    Track {
                        kind: TrackKind::Video,
                        height: Some(height),
                        codec: Some("hevc".into()),
                        video_range: Some("SDR".into()),
                        bit_depth: Some(10),
                        average_frame_rate: Some(24.0),
                        ..Default::default()
                    },
                    Track {
                        index: 1,
                        kind: TrackKind::Audio,
                        codec: Some(codec.into()),
                        channels: Some(6),
                        channel_layout: Some("5.1".into()),
                        is_atmos: Some(atmos),
                        profile: profile.map(str::to_owned),
                        ..Default::default()
                    },
                ],
            };
            let fields = crate::media_probe::project(facts, "Film.WEB-DL.mkv")
                .to_db_fields()
                .map_err(internal)?;
            assert_eq!(fields.media_streams[1]["IsAtmos"], atmos);
            Ok::<_, AppError>(fields.media_streams)
        };
        let parsed = parse_media_name("Film.WEB-DL.mkv", &[], &[]).map_err(invalid)?;
        let spec = |raw: &Value| {
            spec_for(
                &parsed,
                Path::new("Film.WEB-DL.mkv"),
                4096,
                &streams(raw)?,
                None,
            )
        };
        let compare = |new: &CanonicalMediaSpec, old| {
            evaluate_decision(
                new,
                &[IncumbentCandidate {
                    version_id: 42,
                    spec: old,
                }],
                &Default::default(),
                &ArchiveDisposalConfig::recycle_dir("/recycle"),
                &Default::default(),
            )
        };
        for (codec, atmos, profile, label) in [
            ("eac3", false, None, "DDP"),
            ("truehd", false, None, "TrueHD"),
            ("eac3", true, Some("DDP Atmos"), "DDP Atmos"),
        ] {
            let mut old = projected(1080, codec, atmos, profile)?;
            let mut new = projected(2160, codec, atmos, profile)?;
            let incoming = spec(&new)?;
            assert_eq!(incoming.audio_codec, TriState::Known(label.into()));
            assert_eq!(incoming.resource_type, TriState::Known("WEB-DL".into()));
            assert!(matches!(
                compare(&incoming, spec(&old)?),
                ArchiveDecision::WashUpgrade { version_id: 42, .. }
            ));

            if profile.is_none() {
                for row in [&mut old, &mut new] {
                    row[1]
                        .as_object_mut()
                        .ok_or_else(|| invalid("missing audio"))?
                        .remove("IsAtmos");
                    assert_eq!(spec(row)?.audio_codec, TriState::Unknown);
                }
                assert!(matches!(
                    compare(&spec(&new)?, spec(&old)?),
                    ArchiveDecision::NeedsConfirmation {
                        reason: ConfirmationReason::IncompleteEvidence,
                        ..
                    }
                ));
            }
        }
        Ok(())
    }

    #[test]
    fn archive_legacy_atmos_is_unknown_unless_profile_proves_it() -> AppResult<()> {
        let path = Path::new("/in/Film.mkv");
        let parsed = parse_media_name("Film.mkv", &[], &[]).map_err(invalid)?;
        for (audio, expected) in [
            (json!({"Codec":"truehd"}), TriState::Unknown),
            (
                json!({"Codec":"eac3","Profile":"unknown"}),
                TriState::Unknown,
            ),
            (
                json!({"Codec":"eac3","Profile":"JOC"}),
                TriState::Known("DDP Atmos".into()),
            ),
            (
                json!({"Codec":"truehd","IsAtmos":false}),
                TriState::Known("TrueHD".into()),
            ),
            (json!({"Codec":"aac"}), TriState::Known("aac".into())),
        ] {
            let mut audio = audio;
            audio["Type"] = "Audio".into();
            let tracks = streams(&json!([{"Type":"Video"},audio]))?;
            assert_eq!(
                spec_for(&parsed, path, 10, &tracks, None)?.audio_codec,
                expected
            );
        }
        Ok(())
    }

    #[test]
    fn archive_incoming_and_catalog_sidecars_score_the_same_language() -> AppResult<()> {
        let files = ["Film.mkv", "Film.zh.srt", "Film.2.mkv", "Film.2.en.srt"].map(PathBuf::from);
        let companions = storage::companions(&files[0], &files);
        let parsed = parse_media_name("Film.mkv", &[], &[]).map_err(invalid)?;
        let mut tracks = streams(&serde_json::json!([{"Type":"Video","Height":1080}]))?;
        tracks.extend(streams(&Value::Array(subtitle_streams(
            &files[0],
            &companions,
        )?))?);
        let incoming = spec_for(&parsed, &files[0], 100, &tracks, None)?;
        let old = streams(&serde_json::json!([{"Type":"Video","Height":1080},
            {"Type":"Subtitle","IsExternal":true,"Language":"zh"}]))?;
        assert_eq!(incoming.subtitle, TriState::Known("zh".into()));
        assert_eq!(
            incoming.subtitle,
            spec_for(&parsed, &files[0], 100, &old, None)?.subtitle
        );
        Ok(())
    }

    #[test]
    fn archive_subtitles_alone_cannot_supply_video_evidence() -> AppResult<()> {
        let subs = json!([{"Type":"Subtitle","IsExternal":true,"Language":"zh"}]);
        assert!(
            crate::indexing::source::media_info_requires_background_probe(
                &subs, None, false, false
            )
        );
        assert!(!has_video(&streams(&subs)?));
        Ok(())
    }

    #[test]
    fn archive_multi_audio_prefers_highest_quality_tier_earlier_index_and_unknown_protection()
    -> AppResult<()> {
        let path = Path::new("/in/Film.mkv");
        let parsed = parse_media_name("Film.mkv", &[], &[]).map_err(invalid)?;

        // 1. TrueHD Atmos 5.1 + trailing AC3 5.1 -> must select TrueHD Atmos, not trailing AC3.
        let tracks = streams(&json!([
            {"Index":0,"Type":"Video","Height":2160},
            {"Index":1,"Type":"Audio","Codec":"truehd","Channels":6,"IsAtmos":true,"IsDefault":false},
            {"Index":2,"Type":"Audio","Codec":"ac3","Channels":6,"IsDefault":false}
        ]))?;
        assert_eq!(
            spec_for(&parsed, path, 10, &tracks, None)?.audio_codec,
            TriState::Known("TrueHD Atmos".into())
        );

        // 2. Default AAC 2.0 + non-default TrueHD Atmos 7.1 -> quality tier beats IsDefault.
        let tracks = streams(&json!([
            {"Index":0,"Type":"Video","Height":2160},
            {"Index":1,"Type":"Audio","Codec":"aac","Channels":2,"IsDefault":true},
            {"Index":2,"Type":"Audio","Codec":"truehd","Channels":8,"IsAtmos":true,"IsDefault":false}
        ]))?;
        assert_eq!(
            spec_for(&parsed, path, 10, &tracks, None)?.audio_codec,
            TriState::Known("TrueHD Atmos".into())
        );

        // 3. Unknown TrueHD (legacy IsAtmos=None) + AC3 5.1 -> Unknown preserves IncompleteEvidence.
        let tracks = streams(&json!([
            {"Index":0,"Type":"Video","Height":2160},
            {"Index":1,"Type":"Audio","Codec":"truehd","Channels":8},
            {"Index":2,"Type":"Audio","Codec":"ac3","Channels":6,"IsDefault":true}
        ]))?;
        assert_eq!(
            spec_for(&parsed, path, 10, &tracks, None)?.audio_codec,
            TriState::Unknown
        );

        // 4. Unknown EAC3 (ceiling DDP Atmos) does not downgrade a confirmed TrueHD track.
        let tracks = streams(&json!([
            {"Index":0,"Type":"Video","Height":2160},
            {"Index":1,"Type":"Audio","Codec":"eac3","Channels":6},
            {"Index":2,"Type":"Audio","Codec":"truehd","Channels":6,"IsAtmos":false}
        ]))?;
        assert_eq!(
            spec_for(&parsed, path, 10, &tracks, None)?.audio_codec,
            TriState::Known("TrueHD".into())
        );

        // 5. Equal-tier equal-channel tie breaks toward the earlier stream index, not the last.
        let tracks = streams(&json!([
            {"Index":1,"Type":"Video","Height":2160},
            {"Index":2,"Type":"Audio","Codec":"eac3","Channels":6,"IsAtmos":false,"IsDefault":false},
            {"Index":3,"Type":"Audio","Codec":"dts","Channels":6,"IsDefault":false}
        ]))?;
        assert_eq!(
            spec_for(&parsed, path, 10, &tracks, None)?.audio_codec,
            TriState::Known("DDP".into())
        );
        Ok(())
    }
}
