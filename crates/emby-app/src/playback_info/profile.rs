//! DeviceProfile matching and effective bitrate planning for `PlaybackInfo`.
use super::urls::direct_stream_container;
use emby_dto::{
    enums::MediaStreamType,
    media_source::{MediaSourceInfo, MediaStream},
};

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
    [user_remote_limit, global_remote_limit]
        .into_iter()
        .filter(|&limit| limit > 0)
        .min()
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DirectPlayEvaluation {
    /// At least one profile supports container, video codec, and audio codec
    /// (or no DirectPlayProfiles were supplied).
    Full,
    /// Video and audio codecs are supported, but the container is not.
    ContainerOnlyMismatch,
    /// Video codec is supported (or item is audio-only), but audio codec needs transcoding.
    VideoCompatibleAudioIncompatible,
    /// Video codec is not supported by any declared DirectPlayProfile.
    VideoIncompatible,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SourcePlaybackPlan {
    pub supports_direct_play: bool,
    pub supports_direct_stream: bool,
    pub supports_transcoding: bool,
    pub transcode_video_codec: &'static str,
    pub transcode_audio_codec: &'static str,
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

pub(super) fn plan_source_playback(
    source: &MediaSourceInfo,
    selected_audio_index: Option<i32>,
    profiles: &[DirectPlayProfile],
    policy: SourcePlanPolicy,
) -> SourcePlaybackPlan {
    let facts = SourceTrackFacts::extract(source, selected_audio_index);
    let evaluation = evaluate_direct_play_profiles(&facts, profiles);
    let exceeds_max_bitrate = policy
        .effective_max_bitrate
        .filter(|&limit| limit > 0)
        .is_some_and(|limit| facts.total_bitrate.is_some_and(|br| br > limit));
    let video_exceeds_bitrate = policy
        .effective_max_bitrate
        .filter(|&limit| limit > 0)
        .is_some_and(|limit| {
            facts
                .video_bitrate
                .or(facts.total_bitrate)
                .is_some_and(|br| br > limit)
        });

    let profile_allows_direct = evaluation == DirectPlayEvaluation::Full;
    let supports_direct_play = source.supports_direct_play
        && policy.allow_direct_play
        && profile_allows_direct
        && !exceeds_max_bitrate;
    let supports_direct_stream = source.supports_direct_stream
        && policy.allow_direct_stream
        && profile_allows_direct
        && !exceeds_max_bitrate;

    let (supports_transcoding, transcode_video_codec, transcode_audio_codec) =
        resolve_transcode_choice(
            source.supports_transcoding,
            &facts,
            evaluation,
            exceeds_max_bitrate,
            video_exceeds_bitrate,
            supports_direct_play || supports_direct_stream,
            policy,
        );

    let blocked_by_rate_limit = !supports_direct_play
        && !supports_direct_stream
        && !supports_transcoding
        && exceeds_max_bitrate;

    SourcePlaybackPlan {
        supports_direct_play,
        supports_direct_stream,
        supports_transcoding,
        transcode_video_codec,
        transcode_audio_codec,
        exceeds_max_bitrate,
        blocked_by_rate_limit,
    }
}

fn resolve_transcode_choice(
    source_supports_transcoding: bool,
    facts: &SourceTrackFacts,
    evaluation: DirectPlayEvaluation,
    exceeds_max_bitrate: bool,
    video_exceeds_bitrate: bool,
    direct_available: bool,
    policy: SourcePlanPolicy,
) -> (bool, &'static str, &'static str) {
    if !source_supports_transcoding || !policy.allow_transcoding {
        return (false, "copy", "copy");
    }

    let need_video_encode = !facts.is_audio_only
        && (video_exceeds_bitrate || evaluation == DirectPlayEvaluation::VideoIncompatible);
    let audio_needs_encode = facts.has_audio
        && (evaluation == DirectPlayEvaluation::VideoCompatibleAudioIncompatible
            || (facts.is_audio_only && exceeds_max_bitrate)
            || (exceeds_max_bitrate && !video_exceeds_bitrate)
            || (need_video_encode && !facts.audio_compatible_hint(evaluation)));

    if direct_available {
        let video = if policy.video_transcoding_allowed {
            "h264"
        } else {
            "copy"
        };
        let audio = if policy.audio_transcoding_allowed {
            "aac"
        } else {
            "copy"
        };
        return (true, video, audio);
    }

    if need_video_encode && !policy.video_transcoding_allowed {
        return (false, "copy", "copy");
    }
    if audio_needs_encode && !policy.audio_transcoding_allowed {
        return (false, "copy", "copy");
    }
    if !need_video_encode
        && !audio_needs_encode
        && !policy.remuxing_allowed
        && !policy.video_transcoding_allowed
        && !policy.audio_transcoding_allowed
    {
        return (false, "copy", "copy");
    }

    let video_codec = if need_video_encode
        || (!audio_needs_encode && !policy.remuxing_allowed && policy.video_transcoding_allowed)
    {
        "h264"
    } else {
        "copy"
    };
    let audio_codec = if audio_needs_encode
        || (!need_video_encode
            && !policy.remuxing_allowed
            && !policy.video_transcoding_allowed
            && policy.audio_transcoding_allowed)
    {
        "aac"
    } else {
        "copy"
    };
    (true, video_codec, audio_codec)
}

pub(super) struct SourceTrackFacts {
    is_audio_only: bool,
    has_audio: bool,
    container: String,
    video_codec: Option<String>,
    audio_codec: Option<String>,
    total_bitrate: Option<i64>,
    video_bitrate: Option<i64>,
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
        let has_audio = audio_stream.is_some();
        let stream_sum: i64 = source
            .media_streams
            .iter()
            .filter_map(|s| s.bit_rate.filter(|&b| b > 0).map(i64::from))
            .fold(0, i64::saturating_add);
        let total_bitrate = source
            .bitrate
            .filter(|&b| b > 0)
            .map(i64::from)
            .or_else(|| (stream_sum > 0).then_some(stream_sum));
        let video_bitrate = video_stream.and_then(|s| s.bit_rate.filter(|&b| b > 0).map(i64::from));

        Self {
            is_audio_only: !has_video && has_audio,
            has_audio,
            container: canonical_container(direct_stream_container(source)),
            video_codec: video_stream.and_then(stream_canonical_codec),
            audio_codec: audio_stream.and_then(stream_canonical_codec),
            total_bitrate,
            video_bitrate,
        }
    }

    fn audio_compatible_hint(&self, evaluation: DirectPlayEvaluation) -> bool {
        matches!(
            evaluation,
            DirectPlayEvaluation::Full | DirectPlayEvaluation::ContainerOnlyMismatch
        )
    }
}

fn stream_canonical_codec(stream: &MediaStream) -> Option<String> {
    let raw = stream.codec.as_deref()?.trim();
    (!raw.is_empty()).then(|| canonical_profile_codec(raw))
}

pub(super) fn evaluate_direct_play_profiles(
    facts: &SourceTrackFacts,
    profiles: &[DirectPlayProfile],
) -> DirectPlayEvaluation {
    if profiles.is_empty() {
        return DirectPlayEvaluation::Full;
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
        return if facts.is_audio_only {
            DirectPlayEvaluation::VideoCompatibleAudioIncompatible
        } else {
            DirectPlayEvaluation::VideoIncompatible
        };
    }

    let mut any_video_and_audio = false;
    let mut any_video = false;
    let mut any_audio = false;

    for profile in relevant {
        let container_ok = container_list_matches(&profile.containers, &facts.container);
        let video_ok = facts
            .video_codec
            .as_deref()
            .is_none_or(|codec| codec_list_matches(&profile.video_codecs, codec));
        let audio_ok = facts
            .audio_codec
            .as_deref()
            .is_none_or(|codec| codec_list_matches(&profile.audio_codecs, codec));

        if container_ok && video_ok && audio_ok {
            return DirectPlayEvaluation::Full;
        }
        any_video |= video_ok;
        any_audio |= audio_ok;
        any_video_and_audio |= video_ok && audio_ok;
    }

    if facts.is_audio_only {
        if any_audio {
            DirectPlayEvaluation::ContainerOnlyMismatch
        } else {
            DirectPlayEvaluation::VideoCompatibleAudioIncompatible
        }
    } else if any_video_and_audio {
        DirectPlayEvaluation::ContainerOnlyMismatch
    } else if any_video {
        DirectPlayEvaluation::VideoCompatibleAudioIncompatible
    } else {
        DirectPlayEvaluation::VideoIncompatible
    }
}

fn container_list_matches(allowed: &[String], actual: &str) -> bool {
    if allowed.is_empty() {
        return true;
    }
    let actual = canonical_container(actual);
    let mut has_positive = false;
    let mut matched_positive = false;
    for entry in allowed {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(excluded) = trimmed.strip_prefix('-') {
            if canonical_container(excluded) == actual {
                return false;
            }
        } else {
            has_positive = true;
            if canonical_container(trimmed) == actual {
                matched_positive = true;
            }
        }
    }
    !has_positive || matched_positive
}

fn codec_list_matches(allowed: &[String], actual: &str) -> bool {
    if allowed.is_empty() {
        return true;
    }
    let actual = canonical_profile_codec(actual);
    let mut has_positive = false;
    let mut matched_positive = false;
    for entry in allowed {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(excluded) = trimmed.strip_prefix('-') {
            if canonical_profile_codec(excluded) == actual {
                return false;
            }
        } else {
            has_positive = true;
            if canonical_profile_codec(trimmed) == actual {
                matched_positive = true;
            }
        }
    }
    !has_positive || matched_positive
}

fn canonical_container(raw: &str) -> String {
    match raw
        .trim()
        .trim_start_matches('.')
        .to_ascii_lowercase()
        .as_str()
    {
        "matroska" | "mkv" => "mkv".to_string(),
        "mpegts" | "ts" | "m2ts" | "mts" => "ts".to_string(),
        other => other.to_string(),
    }
}

fn canonical_profile_codec(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "avc" | "x264" | "h264" | "libx264" => "h264".to_string(),
        "h265" | "x265" | "hevc" | "libx265" => "hevc".to_string(),
        "av01" | "av1" | "libaom-av1" => "av1".to_string(),
        "mp4a" | "aac" => "aac".to_string(),
        "ec3" | "eac3" => "eac3".to_string(),
        "a52" | "ac3" => "ac3".to_string(),
        "dca" | "dts" => "dts".to_string(),
        "libopus" | "opus" => "opus".to_string(),
        "libvorbis" | "vorbis" => "vorbis".to_string(),
        "libmp3lame" | "mp3" => "mp3".to_string(),
        other => other.to_string(),
    }
}
