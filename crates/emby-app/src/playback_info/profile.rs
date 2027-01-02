//! DeviceProfile matching and effective bitrate planning for `PlaybackInfo`.
use super::urls::direct_stream_container;
use emby_dto::{
    enums::MediaStreamType,
    media_source::{MediaSourceInfo, MediaStream},
};
use emby_media::playback::plan::{
    BitrateBudget, BitrateBudgetError, SourceBitrateFacts, TrackPlan,
    hls_mpegts_supports_audio_copy,
};
use std::borrow::Cow;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DirectPlayProfile {
    pub media_type: Option<String>,
    pub containers: Vec<String>,
    pub video_codecs: Vec<String>,
    pub audio_codecs: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlaybackDeviceProfileInfo {
    pub max_streaming_bitrate: Option<i64>,
    pub direct_play_profiles: Vec<DirectPlayProfile>,
}

/// Compute the smallest positive remote bitrate cap (bits/sec) from user and
/// server configuration for remote callers; returns `None` for LAN callers or
/// when neither limit is configured.
pub fn effective_remote_bitrate_cap(
    is_remote_client: bool,
    user_remote_limit: u64,
    global_remote_limit: u64,
) -> Option<u64> {
    if !is_remote_client {
        return None;
    }
    emby_core::media_info::effective_remote_bitrate_cap(user_remote_limit, global_remote_limit)
}

/// Compute the effective max streaming bitrate (bits/sec) by taking the
/// smallest positive value across client request, user remote policy, and
/// global remote policy.
pub fn effective_max_bitrate(
    client_max: Option<i64>,
    is_remote_client: bool,
    user_remote_limit: u64,
    global_remote_limit: u64,
) -> Option<i64> {
    let remote_cap =
        effective_remote_bitrate_cap(is_remote_client, user_remote_limit, global_remote_limit)
            .and_then(|limit| i64::try_from(limit).ok());
    [client_max.filter(|&v| v > 0), remote_cap]
        .into_iter()
        .flatten()
        .min()
}

/// Structured DeviceProfile compatibility facts keeping video and audio
/// compatibility independent even when video requires transcoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct DirectPlayCompatibility {
    pub direct_play_ok: bool,
    pub video_ok: bool,
    pub audio_ok: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SourcePlaybackPlan {
    pub supports_direct_play: bool,
    pub supports_direct_stream: bool,
    pub supports_transcoding: bool,
    pub transcode_video_codec: &'static str,
    pub transcode_audio_codec: &'static str,
    pub transcode_video_bitrate: Option<u64>,
    pub transcode_audio_bitrate: Option<u64>,
    pub exceeds_max_bitrate: bool,
    pub blocked_by_rate_limit: bool,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct SourcePlanPolicy {
    pub allow_direct_play: bool,
    pub allow_direct_stream: bool,
    pub allow_transcoding: bool,
    pub video_transcoding_allowed: bool,
    pub audio_transcoding_allowed: bool,
    pub remuxing_allowed: bool,
    pub effective_max_bitrate: Option<i64>,
}

struct TranscodeSelection {
    supported: bool,
    video_codec: &'static str,
    audio_codec: &'static str,
    video_bitrate: Option<u64>,
    audio_bitrate: Option<u64>,
    rejected_by_budget: bool,
}

pub(super) fn plan_source_playback(
    source: &MediaSourceInfo,
    selected_audio_index: Option<i32>,
    profiles: &[DirectPlayProfile],
    policy: SourcePlanPolicy,
) -> SourcePlaybackPlan {
    let facts = SourceTrackFacts::extract(source, selected_audio_index);
    let compat = evaluate_direct_play_profiles(&facts, profiles);
    let cap_bps = policy
        .effective_max_bitrate
        .and_then(|limit| u64::try_from(limit).ok())
        .filter(|&limit| limit > 0);
    let exceeds_max_bitrate =
        cap_bps.is_some_and(|limit| facts.bitrates.total_bps.is_some_and(|br| br > limit));

    let supports_direct_play = source.supports_direct_play
        && policy.allow_direct_play
        && compat.direct_play_ok
        && !exceeds_max_bitrate;
    let supports_direct_stream = source.supports_direct_stream
        && policy.allow_direct_stream
        && compat.direct_play_ok
        && !exceeds_max_bitrate;

    let transcode = resolve_transcode_choice(
        source.supports_transcoding,
        &facts,
        compat,
        cap_bps,
        supports_direct_play || supports_direct_stream,
        policy,
    );

    let blocked_by_rate_limit = !supports_direct_play
        && !supports_direct_stream
        && !transcode.supported
        && (exceeds_max_bitrate || transcode.rejected_by_budget);

    SourcePlaybackPlan {
        supports_direct_play,
        supports_direct_stream,
        supports_transcoding: transcode.supported,
        transcode_video_codec: transcode.video_codec,
        transcode_audio_codec: transcode.audio_codec,
        transcode_video_bitrate: transcode.video_bitrate,
        transcode_audio_bitrate: transcode.audio_bitrate,
        exceeds_max_bitrate,
        blocked_by_rate_limit,
    }
}

fn plan_for_pair(
    facts: &SourceTrackFacts,
    encode_video: bool,
    encode_audio: bool,
    cap_bps: Option<u64>,
) -> Result<BitrateBudget, BitrateBudgetError> {
    let video = if facts.is_audio_only {
        TrackPlan::Absent
    } else if encode_video {
        TrackPlan::Encode("libx264".into())
    } else {
        TrackPlan::Copy
    };
    let audio = if !facts.has_audio {
        TrackPlan::Absent
    } else if encode_audio {
        TrackPlan::Encode("aac".into())
    } else {
        TrackPlan::Copy
    };
    BitrateBudget::plan(&video, &audio, facts.bitrates, None, None, cap_bps)
}

fn candidate_allowed(
    encode_video: bool,
    encode_audio: bool,
    facts: &SourceTrackFacts,
    video_copy_ok: bool,
    audio_copy_ok: bool,
    policy: SourcePlanPolicy,
) -> bool {
    if encode_video && (facts.is_audio_only || !policy.video_transcoding_allowed) {
        return false;
    }
    if encode_audio && (!facts.has_audio || !policy.audio_transcoding_allowed) {
        return false;
    }
    if !encode_video && !facts.is_audio_only && !video_copy_ok {
        return false;
    }
    if !encode_audio && facts.has_audio && !audio_copy_ok {
        return false;
    }
    if !encode_video && !encode_audio && !policy.remuxing_allowed {
        return false;
    }
    true
}

fn resolve_transcode_choice(
    source_supports_transcoding: bool,
    facts: &SourceTrackFacts,
    compat: DirectPlayCompatibility,
    cap_bps: Option<u64>,
    direct_available: bool,
    policy: SourcePlanPolicy,
) -> TranscodeSelection {
    let none = |rejected_by_budget| TranscodeSelection {
        supported: false,
        video_codec: "copy",
        audio_codec: "copy",
        video_bitrate: None,
        audio_bitrate: None,
        rejected_by_budget,
    };
    if !source_supports_transcoding || !policy.allow_transcoding {
        return none(false);
    }

    let video_copy_ok = facts.is_audio_only || compat.video_ok;
    // Transcoding output is HLS MPEG-TS: audio stream copy requires BOTH client
    // codec compatibility AND MPEG-TS container copy support (e.g. aac/ac3/eac3/mp3,
    // excluding opus/vorbis/flac). Unprobed sources without audio codec stay allowed.
    let audio_copy_ok = !facts.has_audio
        || (compat.audio_ok
            && facts
                .audio_codec
                .as_deref()
                .is_none_or(|codec| hls_mpegts_supports_audio_copy(Some(codec))));

    // When direct playback is already available, keep the historical preference
    // of advertising an encoded fallback URL when transcoding is permitted,
    // while still running `BitrateBudget::plan` so VideoBitRate + AudioBitRate
    // strictly obey `cap_bps`.
    let mut candidates = Vec::with_capacity(5);
    if direct_available {
        candidates.push((
            policy.video_transcoding_allowed && !facts.is_audio_only,
            policy.audio_transcoding_allowed && facts.has_audio,
        ));
    }
    // Otherwise prefer minimal transcoding: remux -> audio-only -> video-only -> full.
    candidates.extend([(false, false), (false, true), (true, false), (true, true)]);

    let mut rejected_by_budget = false;
    for (encode_video, encode_audio) in candidates {
        if !candidate_allowed(
            encode_video,
            encode_audio,
            facts,
            video_copy_ok,
            audio_copy_ok,
            policy,
        ) {
            continue;
        }
        match plan_for_pair(facts, encode_video, encode_audio, cap_bps) {
            Ok(budget) => {
                return TranscodeSelection {
                    supported: true,
                    video_codec: if encode_video { "h264" } else { "copy" },
                    audio_codec: if encode_audio { "aac" } else { "copy" },
                    video_bitrate: budget.encoded_video_bps,
                    audio_bitrate: budget.encoded_audio_bps,
                    rejected_by_budget: false,
                };
            }
            Err(BitrateBudgetError::ExceedsCap) => rejected_by_budget = true,
        }
    }

    none(rejected_by_budget)
}

pub(super) struct SourceTrackFacts {
    is_audio_only: bool,
    has_audio: bool,
    container: String,
    video_codec: Option<String>,
    audio_codec: Option<String>,
    bitrates: SourceBitrateFacts,
}

impl SourceTrackFacts {
    fn extract(source: &MediaSourceInfo, selected_audio_index: Option<i32>) -> Self {
        let video_stream = source
            .media_streams
            .iter()
            .find(|s| s.stream_type == Some(MediaStreamType::Video));
        let audio_stream = selected_audio_index
            .and_then(|idx| {
                source
                    .media_streams
                    .iter()
                    .find(|s| s.stream_type == Some(MediaStreamType::Audio) && s.index == idx)
            })
            .or_else(|| {
                source
                    .media_streams
                    .iter()
                    .find(|s| s.stream_type == Some(MediaStreamType::Audio))
            });

        let has_video = video_stream.is_some();
        let has_known_audio = audio_stream.is_some();
        let explicit_bps = source
            .bitrate
            .and_then(|b| u64::try_from(b).ok())
            .filter(|&b| b > 0);
        let stream_bitrates = source.media_streams.iter().map(|s| {
            let kind = match s.stream_type {
                Some(MediaStreamType::Video) => "Video",
                Some(MediaStreamType::Audio) => "Audio",
                _ => "Other",
            };
            let br = s
                .bit_rate
                .and_then(|b| u64::try_from(b).ok())
                .filter(|&b| b > 0);
            (kind, br)
        });
        let total_bps = emby_core::media_info::resolve_total_bitrate_bps(
            explicit_bps,
            stream_bitrates,
            source.size,
            source.run_time_ticks,
        );
        let video_bps = video_stream
            .and_then(|s| s.bit_rate)
            .and_then(|b| u64::try_from(b).ok())
            .filter(|&b| b > 0);
        let audio_bps = audio_stream
            .and_then(|s| s.bit_rate)
            .and_then(|b| u64::try_from(b).ok())
            .filter(|&b| b > 0);

        Self {
            is_audio_only: !has_video && has_known_audio,
            // Treat an unprobed source (no streams recorded yet) as potentially
            // having audio so fallback URLs remain consistent with `TrackInventory::Unknown`.
            has_audio: has_known_audio || source.media_streams.is_empty(),
            container: canonical_container(direct_stream_container(source)).into_owned(),
            video_codec: video_stream.and_then(stream_canonical_codec),
            audio_codec: audio_stream.and_then(stream_canonical_codec),
            bitrates: SourceBitrateFacts {
                total_bps,
                video_bps,
                audio_bps,
            },
        }
    }
}

fn stream_canonical_codec(stream: &MediaStream) -> Option<String> {
    let raw = stream.codec.as_deref()?.trim();
    (!raw.is_empty()).then(|| canonical_profile_codec(raw).into_owned())
}

pub(super) fn evaluate_direct_play_profiles(
    facts: &SourceTrackFacts,
    profiles: &[DirectPlayProfile],
) -> DirectPlayCompatibility {
    if profiles.is_empty() {
        return DirectPlayCompatibility {
            direct_play_ok: true,
            video_ok: true,
            audio_ok: true,
        };
    }

    let expected_type = if facts.is_audio_only {
        "audio"
    } else {
        "video"
    };
    let relevant: Vec<&DirectPlayProfile> = profiles
        .iter()
        .filter(|profile| {
            profile
                .media_type
                .as_deref()
                .map(str::trim)
                .is_none_or(|t| t.is_empty() || t.eq_ignore_ascii_case(expected_type))
        })
        .collect();

    if relevant.is_empty() {
        return DirectPlayCompatibility {
            direct_play_ok: false,
            video_ok: facts.is_audio_only,
            audio_ok: !facts.has_audio,
        };
    }

    let mut any_video = false;
    let mut any_audio = false;

    for profile in relevant {
        let container_ok =
            profile_list_matches(&profile.containers, &facts.container, canonical_container);
        let video_ok = facts.video_codec.as_deref().is_none_or(|codec| {
            profile_list_matches(&profile.video_codecs, codec, canonical_profile_codec)
        });
        let audio_ok = facts.audio_codec.as_deref().is_none_or(|codec| {
            profile_list_matches(&profile.audio_codecs, codec, canonical_profile_codec)
        });

        if container_ok && video_ok && audio_ok {
            return DirectPlayCompatibility {
                direct_play_ok: true,
                video_ok: true,
                audio_ok: true,
            };
        }
        any_video |= video_ok;
        any_audio |= audio_ok;
    }

    DirectPlayCompatibility {
        direct_play_ok: false,
        video_ok: facts.is_audio_only || any_video,
        audio_ok: !facts.has_audio || any_audio,
    }
}

fn profile_list_matches<F>(allowed: &[String], actual: &str, mut normalize: F) -> bool
where
    F: for<'a> FnMut(&'a str) -> Cow<'a, str>,
{
    if allowed.is_empty() {
        return true;
    }
    let actual = normalize(actual);
    let mut has_positive = false;
    let mut matched_positive = false;
    for entry in allowed {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(excluded) = trimmed.strip_prefix('-') {
            if normalize(excluded) == actual {
                return false;
            }
        } else {
            has_positive = true;
            if normalize(trimmed) == actual {
                matched_positive = true;
            }
        }
    }
    !has_positive || matched_positive
}

fn ascii_lowercase_cow(raw: &str) -> Cow<'_, str> {
    if raw.bytes().any(|b| b.is_ascii_uppercase()) {
        Cow::Owned(raw.to_ascii_lowercase())
    } else {
        Cow::Borrowed(raw)
    }
}

fn canonical_container(raw: &str) -> Cow<'_, str> {
    let trimmed = raw.trim().trim_start_matches('.');
    if trimmed.eq_ignore_ascii_case("matroska") || trimmed.eq_ignore_ascii_case("mkv") {
        Cow::Borrowed("mkv")
    } else if ["mpegts", "ts", "m2ts", "mts"]
        .iter()
        .any(|alias| trimmed.eq_ignore_ascii_case(alias))
    {
        Cow::Borrowed("ts")
    } else {
        ascii_lowercase_cow(trimmed)
    }
}

const PROFILE_CODEC_ALIASES: &[(&[&str], &str)] = &[
    (&["avc", "x264", "h264", "libx264"], "h264"),
    (&["h265", "x265", "hevc", "libx265"], "hevc"),
    (&["av01", "av1", "libaom-av1"], "av1"),
    (&["mp4a", "aac"], "aac"),
    (&["ec3", "eac3"], "eac3"),
    (&["a52", "ac3"], "ac3"),
    (&["dca", "dts"], "dts"),
    (&["libopus", "opus"], "opus"),
    (&["libvorbis", "vorbis"], "vorbis"),
    (&["libmp3lame", "mp3"], "mp3"),
];

fn canonical_profile_codec(raw: &str) -> Cow<'_, str> {
    let trimmed = raw.trim();
    for &(aliases, canonical) in PROFILE_CODEC_ALIASES {
        if aliases
            .iter()
            .any(|alias| trimmed.eq_ignore_ascii_case(alias))
        {
            return Cow::Borrowed(canonical);
        }
    }
    ascii_lowercase_cow(trimmed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_list_matches_borrows_canonical_aliases_and_respects_exclusions() {
        assert!(matches!(
            canonical_container(" .MKV "),
            Cow::Borrowed("mkv")
        ));
        assert!(matches!(canonical_container("mp4"), Cow::Borrowed("mp4")));
        assert!(matches!(canonical_container("MP4"), Cow::Owned(ref s) if s == "mp4"));
        assert!(matches!(
            canonical_profile_codec("LIBX265"),
            Cow::Borrowed("hevc")
        ));
        assert!(matches!(
            canonical_profile_codec("flac"),
            Cow::Borrowed("flac")
        ));

        let codecs = vec!["AVC".into(), "HEVC".into(), "-h265".into()];
        assert!(profile_list_matches(
            &codecs,
            "x264",
            canonical_profile_codec
        ));
        assert!(!profile_list_matches(
            &codecs,
            "hevc",
            canonical_profile_codec
        ));
        assert!(profile_list_matches(
            &["-avi".into()],
            "Matroska",
            canonical_container
        ));
        assert!(!profile_list_matches(
            &["-avi".into()],
            "AVI",
            canonical_container
        ));
    }
}
