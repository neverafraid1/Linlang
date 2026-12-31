//! One effective track decision for FFmpeg, active tasks and retained HLS output.
use crate::{command::TranscodeParams, hardware::HardwareAcceleration};
use serde_json::Value;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TrackInventory {
    #[default]
    Unknown,
    AudioVideo,
    AudioOnly,
    VideoOnly,
}

impl TrackInventory {
    /// Absence needs a complete probe for this exact input. Partial projections,
    /// stale STRM snapshots and external subtitles alone cannot prove it.
    pub fn from_probe(
        path: &str,
        sources: &Value,
        streams: &Value,
        video_codec: Option<&str>,
        audio_codec: Option<&str>,
    ) -> Self {
        let Some([source]) = sources.as_array().map(Vec::as_slice) else {
            return Self::Unknown;
        };
        if source.get("Path").and_then(Value::as_str) != Some(path)
            || source.get("MediaStreams") != Some(streams)
        {
            return Self::Unknown;
        }
        let Some(tracks) = streams.as_array() else {
            return Self::Unknown;
        };
        let mut video = false;
        let mut audio = false;
        for track in tracks {
            let kind = track.get("Type").and_then(Value::as_str);
            match kind {
                Some("Video" | "Audio") => {
                    if track.get("Index").and_then(Value::as_u64).is_none()
                        || track
                            .get("Codec")
                            .and_then(Value::as_str)
                            .is_none_or(str::is_empty)
                    {
                        return Self::Unknown;
                    }
                    video |= kind == Some("Video");
                    audio |= kind == Some("Audio");
                }
                Some("Subtitle" | "EmbeddedImage" | "Attachment" | "Data") => {}
                _ => return Self::Unknown,
            }
        }
        let remote = crate::strm::is_remote_target(path);
        let size = source.get("Size").and_then(Value::as_i64).unwrap_or(0);
        if !crate::probe::media_info_facts_are_complete(remote, size, video || audio)
            || video != video_codec.is_some()
            || audio != audio_codec.is_some()
        {
            return Self::Unknown;
        }
        match (video, audio) {
            (true, true) => Self::AudioVideo,
            (true, false) => Self::VideoOnly,
            (false, true) => Self::AudioOnly,
            _ => Self::Unknown,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Output {
    Progressive,
    Hls,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TrackPlan {
    Copy,
    Encode(String),
    Absent,
}

impl TrackPlan {
    pub fn is_copy(&self) -> bool {
        matches!(self, Self::Copy)
    }
}

pub const SUPPORTED_VIDEO_CODECS: &[&str] = &[
    "copy",
    "h264",
    "hevc",
    "av1",
    "vp9",
    "vp8",
    "mpeg4",
    "msmpeg4v3",
];

pub const SUPPORTED_AUDIO_CODECS: &[&str] = &[
    "copy",
    "aac",
    "mp3",
    "libopus",
    "ac3",
    "eac3",
    "flac",
    "libvorbis",
];

pub const SUPPORTED_PROGRESSIVE_CONTAINERS: &[&str] = &[
    "mp4", "m4v", "mov", "mkv", "matroska", "webm", "ts", "m2ts", "mts", "mpegts", "flv", "ogg",
    "ogv", "mp3", "aac", "adts", "m4a", "flac", "opus", "oga", "wav",
];

/// Strictly allowlist logical video codec candidates (comma-separated) aligned
/// with Linlang's supported encoders. Never passes unvalidated FFmpeg backend
/// names through.
pub fn resolve_allowed_video_codec(raw: Option<&str>, default: &str) -> Result<String, String> {
    resolve_allowed_codec(raw, default, SUPPORTED_VIDEO_CODECS, "VideoCodec")
}

/// Strictly allowlist logical audio codec candidates (comma-separated).
pub fn resolve_allowed_audio_codec(raw: Option<&str>, default: &str) -> Result<String, String> {
    resolve_allowed_codec(raw, default, SUPPORTED_AUDIO_CODECS, "AudioCodec")
}

/// Strictly allowlist progressive output container names / extensions.
pub fn resolve_allowed_progressive_container(raw: &str) -> Result<String, String> {
    let normalized = raw.trim().trim_start_matches('.').to_ascii_lowercase();
    if SUPPORTED_PROGRESSIVE_CONTAINERS
        .iter()
        .any(|allowed| *allowed == normalized)
    {
        Ok(normalized)
    } else {
        Err(format!("Unsupported progressive container: {raw:?}"))
    }
}

fn canonicalize_codec_alias(candidate: &str) -> &str {
    match candidate {
        "avc" | "x264" => "h264",
        "h265" | "x265" => "hevc",
        "av01" => "av1",
        "msmpeg4" => "msmpeg4v3",
        "libmp3lame" => "mp3",
        "opus" => "libopus",
        "vorbis" => "libvorbis",
        "ec3" => "eac3",
        other => other,
    }
}

fn resolve_allowed_codec(
    raw: Option<&str>,
    default: &str,
    supported: &[&str],
    field: &str,
) -> Result<String, String> {
    let Some(raw) = raw else {
        return Ok(default.to_string());
    };
    let mut saw_candidate = false;
    for candidate in raw.split(',') {
        let trimmed = candidate.trim().to_ascii_lowercase();
        if trimmed.is_empty() {
            continue;
        }
        saw_candidate = true;
        let normalized = canonicalize_codec_alias(&trimmed);
        if supported.contains(&normalized) {
            return Ok(normalized.to_string());
        }
    }
    if !saw_candidate {
        return Ok(default.to_string());
    }
    Err(format!("Unsupported {field}: {raw:?}"))
}

struct MuxerCodecs {
    video: &'static [&'static str],
    audio: &'static [&'static str],
}

impl MuxerCodecs {
    fn for_container(container: &str) -> Result<Self, String> {
        let (video, audio): (&[&str], &[&str]) = match container {
            "webm" => (&["vp9", "vp8", "av1"], &["libopus", "libvorbis"]),
            "mov" => (
                &["h264", "hevc", "mpeg4"],
                &["aac", "mp3", "ac3", "eac3", "pcm_s16le"],
            ),
            "mp4" | "m4v" => (
                &["h264", "hevc", "av1", "vp9", "mpeg4"],
                &["aac", "mp3", "ac3", "eac3", "libopus", "flac"],
            ),
            "ts" | "m2ts" | "mts" | "mpegts" => (
                &["h264", "hevc", "mpeg2video"],
                &["aac", "ac3", "eac3", "mp3", "mp2"],
            ),
            "mkv" | "matroska" => (
                &[
                    "h264",
                    "hevc",
                    "av1",
                    "vp9",
                    "vp8",
                    "mpeg4",
                    "msmpeg4v3",
                    "mpeg2video",
                    "theora",
                ],
                &[
                    "aac",
                    "mp3",
                    "libopus",
                    "ac3",
                    "eac3",
                    "flac",
                    "libvorbis",
                    "mp2",
                    "pcm_s16le",
                ],
            ),
            "flv" => (&["h264"], &["aac", "mp3"]),
            "ogv" => (&["theora", "vp8"], &["libvorbis", "libopus"]),
            "ogg" | "oga" => (&[], &["libvorbis", "libopus"]),
            "mp3" => (&[], &["mp3"]),
            "aac" | "adts" | "m4a" => (&[], &["aac"]),
            "flac" => (&[], &["flac"]),
            "wav" => (&[], &["pcm_s16le"]),
            "opus" => (&[], &["libopus"]),
            _ => return Err(format!("Unsupported progressive container: {container}")),
        };
        Ok(Self { video, audio })
    }
}

fn muxer_codec(
    requested: Option<&str>,
    source: Option<&str>,
    allowed: &[&str],
    field: &str,
) -> Result<String, String> {
    let Some(default) = allowed.first() else {
        return Ok("copy".into()); // Absent track, never passed to FFmpeg.
    };
    let source = source.unwrap_or_default().trim().to_ascii_lowercase();
    let source = match source.as_str() {
        "mp4a" => "aac",
        "avc1" => "h264",
        "hvc1" | "hev1" => "hevc",
        other => canonicalize_codec_alias(other),
    };
    let copyable = allowed.contains(&source);
    let mut fallback = false;
    let mut explicit = false;
    for candidate in requested
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        explicit = true;
        let lower = candidate.to_ascii_lowercase();
        let codec = canonicalize_codec_alias(&lower);
        if codec == "copy" && !copyable {
            fallback = true;
        } else if codec == "copy" || allowed.contains(&codec) {
            return Ok(codec.to_owned());
        }
    }
    if !explicit || fallback {
        return Ok(if copyable { "copy" } else { *default }.to_owned());
    }
    Err(format!("No compatible {field} for the requested container"))
}

/// Choose only codecs executable by the progressive muxer. A copy candidate
/// needs positive evidence for the actual selected input track.
pub fn progressive_codecs(
    container: &str,
    tracks: TrackInventory,
    requested: (Option<&str>, Option<&str>),
    source: (Option<&str>, Option<&str>),
) -> Result<(String, String), String> {
    let codecs = MuxerCodecs::for_container(container)?;
    if codecs.video.is_empty() && tracks == TrackInventory::VideoOnly {
        return Err("Audio output requested for a video-only source".into());
    }
    let video = if tracks == TrackInventory::AudioOnly {
        &[][..]
    } else {
        codecs.video
    };
    let audio = if tracks == TrackInventory::VideoOnly {
        &[][..]
    } else {
        codecs.audio
    };
    Ok((
        muxer_codec(requested.0, source.0, video, "VideoCodec")?,
        muxer_codec(requested.1, source.1, audio, "AudioCodec")?,
    ))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlaybackPlan {
    pub video: TrackPlan,
    pub audio: TrackPlan,
    pub hardware: Option<HardwareAcceleration>,
    pub output: Output,
}

impl PlaybackPlan {
    pub fn new(params: &TranscodeParams, output: Output) -> Self {
        let audio_output = output == Output::Progressive
            && MuxerCodecs::for_container(params.container.trim_start_matches('.'))
                .is_ok_and(|codecs| codecs.video.is_empty());
        let video = match (params.tracks, params.video_codec.as_deref()) {
            (TrackInventory::AudioOnly, _) => TrackPlan::Absent,
            _ if audio_output => TrackPlan::Absent,
            (_, None | Some("copy")) => TrackPlan::Copy,
            (_, Some(codec)) => TrackPlan::Encode(resolve_video_encoder(codec, params.hw_accel)),
        };
        let audio = match (params.tracks, params.audio_codec.as_deref()) {
            (TrackInventory::VideoOnly, _) => TrackPlan::Absent,
            (_, Some("copy")) => TrackPlan::Copy,
            (_, codec) => TrackPlan::Encode(resolve_audio_encoder(codec)),
        };
        let hardware = params.hw_accel.filter(|backend| {
            matches!(video, TrackPlan::Encode(_))
                && params
                    .video_codec
                    .as_deref()
                    .is_some_and(|codec| backend.encoder_for(codec).is_some())
        });
        Self {
            video,
            audio,
            hardware,
            output,
        }
    }

    pub fn requires_video_transcoding(&self) -> bool {
        matches!(self.video, TrackPlan::Encode(_))
    }

    pub fn requires_audio_transcoding(&self) -> bool {
        matches!(self.audio, TrackPlan::Encode(_))
    }

    pub fn copies_primary_track(&self) -> bool {
        self.video.is_copy() || (self.video == TrackPlan::Absent && self.audio.is_copy())
    }

    pub fn is_remux_only(&self) -> bool {
        (self.video.is_copy() || self.audio.is_copy())
            && !self.requires_video_transcoding()
            && !self.requires_audio_transcoding()
    }

    pub fn play_method(&self) -> &'static str {
        if self.is_remux_only() {
            "DirectStream"
        } else {
            "Transcode"
        }
    }
}

pub const DEFAULT_TRANSCODE_AUDIO_BITRATE_BPS: u64 = 128_000;
pub const MIN_TRANSCODE_AUDIO_BITRATE_BPS: u64 = 32_000;
pub const MIN_TRANSCODE_VIDEO_BITRATE_BPS: u64 = 64_000;
/// Conservative reserve for copied lossy audio (MPEG-TS copyable codecs:
/// aac/ac3/eac3/mp3) when per-track audio bitrate metadata is absent under a cap.
pub const UNKNOWN_COPIED_AUDIO_RESERVE_BPS: u64 = 192_000;

/// Known source bitrates (in bps) for the selected media source and tracks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SourceBitrateFacts {
    pub total_bps: Option<u64>,
    pub video_bps: Option<u64>,
    pub audio_bps: Option<u64>,
}

/// Unified bitrate budget shared by `PlaybackInfo`, HLS/progressive route
/// clamping/validation, and FFmpeg command construction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BitrateBudget {
    pub copied_video_bps: u64,
    pub copied_audio_bps: u64,
    pub encoded_video_bps: Option<u64>,
    pub encoded_audio_bps: Option<u64>,
    pub cap_enforced: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BitrateBudgetError {
    ExceedsCap,
}

/// Floor-convert bits per second into FFmpeg kbps (clamped to `>= 1`) so
/// capped video + audio targets never round upward above a remote cap.
pub fn bps_to_kbps_floor(bps: u64) -> u32 {
    u32::try_from(bps / 1_000).unwrap_or(u32::MAX).max(1)
}

/// HLS MPEG-TS supports stream-copying only codecs muxable into MPEG-TS
/// without transcoding.
pub fn hls_mpegts_supports_audio_copy(codec: Option<&str>) -> bool {
    let Some(codec) = codec.map(str::trim).filter(|c| !c.is_empty()) else {
        return false;
    };
    matches!(
        codec.to_ascii_lowercase().as_str(),
        "aac" | "mp4a" | "ac3" | "eac3" | "ec3" | "mp3"
    )
}

impl BitrateBudget {
    /// Plan effective copied/encoded video and audio bitrates against an
    /// optional bitrate cap (in bps).
    pub fn plan(
        video: &TrackPlan,
        audio: &TrackPlan,
        source: SourceBitrateFacts,
        requested_video_bps: Option<u64>,
        requested_audio_bps: Option<u64>,
        cap_bps: Option<u64>,
    ) -> Result<Self, BitrateBudgetError> {
        let Some(cap) = cap_bps.filter(|&limit| limit > 0) else {
            return Ok(Self::uncapped(
                video,
                audio,
                source,
                requested_video_bps,
                requested_audio_bps,
            ));
        };
        Self::plan_capped(
            video,
            audio,
            source,
            requested_video_bps,
            requested_audio_bps,
            cap,
        )
    }

    fn uncapped(
        video: &TrackPlan,
        audio: &TrackPlan,
        source: SourceBitrateFacts,
        requested_video_bps: Option<u64>,
        requested_audio_bps: Option<u64>,
    ) -> Self {
        Self {
            copied_video_bps: match video {
                TrackPlan::Copy => source.video_bps.or(source.total_bps).unwrap_or(0),
                _ => 0,
            },
            copied_audio_bps: match audio {
                TrackPlan::Copy => source.audio_bps.unwrap_or(0),
                _ => 0,
            },
            encoded_video_bps: matches!(video, TrackPlan::Encode(_))
                .then_some(requested_video_bps)
                .flatten(),
            encoded_audio_bps: matches!(audio, TrackPlan::Encode(_))
                .then_some(requested_audio_bps)
                .flatten(),
            cap_enforced: false,
        }
    }

    fn plan_capped(
        video: &TrackPlan,
        audio: &TrackPlan,
        source: SourceBitrateFacts,
        requested_video_bps: Option<u64>,
        requested_audio_bps: Option<u64>,
        cap: u64,
    ) -> Result<Self, BitrateBudgetError> {
        let req_v = requested_video_bps.filter(|&br| br > 0);
        let req_a = requested_audio_bps.filter(|&br| br > 0);
        match (video, audio) {
            (TrackPlan::Copy, TrackPlan::Copy) => Self::plan_copy_both(source, cap),
            (TrackPlan::Copy, TrackPlan::Absent) => {
                let copied_video_bps = source.video_bps.or(source.total_bps).unwrap_or(0);
                if copied_video_bps > cap {
                    return Err(BitrateBudgetError::ExceedsCap);
                }
                Ok(Self {
                    copied_video_bps,
                    ..Default::default()
                })
            }
            (TrackPlan::Absent, TrackPlan::Copy) => {
                let copied_audio_bps = source.audio_bps.or(source.total_bps).unwrap_or(0);
                if copied_audio_bps > cap {
                    return Err(BitrateBudgetError::ExceedsCap);
                }
                Ok(Self {
                    copied_audio_bps,
                    ..Default::default()
                })
            }
            (TrackPlan::Copy, TrackPlan::Encode(_)) => {
                let copied_video_bps = source.video_bps.or(source.total_bps).unwrap_or(0);
                let remaining = cap.saturating_sub(copied_video_bps);
                if remaining < MIN_TRANSCODE_AUDIO_BITRATE_BPS {
                    return Err(BitrateBudgetError::ExceedsCap);
                }
                let desired = req_a.unwrap_or(DEFAULT_TRANSCODE_AUDIO_BITRATE_BPS);
                Ok(Self {
                    copied_video_bps,
                    copied_audio_bps: 0,
                    encoded_video_bps: None,
                    encoded_audio_bps: Some(desired.min(remaining)),
                    cap_enforced: true,
                })
            }
            (TrackPlan::Encode(_), TrackPlan::Copy) => {
                let copied_audio_bps = source.audio_bps.unwrap_or(UNKNOWN_COPIED_AUDIO_RESERVE_BPS);
                let remaining_v = cap.saturating_sub(copied_audio_bps);
                let encoded_v = fit_encoded_video(req_v, remaining_v)?;
                Ok(Self {
                    copied_video_bps: 0,
                    copied_audio_bps,
                    encoded_video_bps: Some(encoded_v),
                    encoded_audio_bps: None,
                    cap_enforced: true,
                })
            }
            (TrackPlan::Encode(_), TrackPlan::Encode(_)) => {
                if cap < MIN_TRANSCODE_VIDEO_BITRATE_BPS + MIN_TRANSCODE_AUDIO_BITRATE_BPS {
                    return Err(BitrateBudgetError::ExceedsCap);
                }
                let max_audio = cap - MIN_TRANSCODE_VIDEO_BITRATE_BPS;
                let desired_a = req_a.unwrap_or(DEFAULT_TRANSCODE_AUDIO_BITRATE_BPS);
                let encoded_a = desired_a
                    .min(max_audio)
                    .max(MIN_TRANSCODE_AUDIO_BITRATE_BPS);
                let encoded_v = fit_encoded_video(req_v, cap.saturating_sub(encoded_a))?;
                Ok(Self {
                    copied_video_bps: 0,
                    copied_audio_bps: 0,
                    encoded_video_bps: Some(encoded_v),
                    encoded_audio_bps: Some(encoded_a),
                    cap_enforced: true,
                })
            }
            (TrackPlan::Encode(_), TrackPlan::Absent) => {
                let encoded_v = fit_encoded_video(req_v, cap)?;
                Ok(Self {
                    copied_video_bps: 0,
                    copied_audio_bps: 0,
                    encoded_video_bps: Some(encoded_v),
                    encoded_audio_bps: None,
                    cap_enforced: true,
                })
            }
            (TrackPlan::Absent, TrackPlan::Encode(_)) => {
                if cap < MIN_TRANSCODE_AUDIO_BITRATE_BPS {
                    return Err(BitrateBudgetError::ExceedsCap);
                }
                let desired_a = req_a.unwrap_or(DEFAULT_TRANSCODE_AUDIO_BITRATE_BPS);
                Ok(Self {
                    copied_video_bps: 0,
                    copied_audio_bps: 0,
                    encoded_video_bps: None,
                    encoded_audio_bps: Some(desired_a.min(cap)),
                    cap_enforced: true,
                })
            }
            (TrackPlan::Absent, TrackPlan::Absent) => Ok(Self::default()),
        }
    }

    fn plan_copy_both(source: SourceBitrateFacts, cap: u64) -> Result<Self, BitrateBudgetError> {
        let (copied_video_bps, copied_audio_bps, total_copied) =
            match (source.video_bps, source.audio_bps) {
                (Some(v), Some(a)) => (v, a, v.saturating_add(a)),
                _ => {
                    let total = source.total_bps.unwrap_or(0);
                    (
                        source.video_bps.unwrap_or(total),
                        source.audio_bps.unwrap_or(0),
                        total,
                    )
                }
            };
        if total_copied > cap {
            return Err(BitrateBudgetError::ExceedsCap);
        }
        Ok(Self {
            copied_video_bps,
            copied_audio_bps,
            ..Default::default()
        })
    }

    pub fn encoded_video_kbps(&self) -> Option<u32> {
        self.encoded_video_bps.map(bps_to_kbps_floor)
    }

    pub fn encoded_audio_kbps(&self) -> Option<u32> {
        self.encoded_audio_bps.map(bps_to_kbps_floor)
    }

    /// Total planned stream bitrate (copied + encoded tracks) in bps when the
    /// primary track's bitrate is known, or `None` when callers should fall
    /// back to source-level bitrate heuristics.
    pub fn total_planned_bps(&self, plan: &PlaybackPlan) -> Option<u64> {
        let audio_bps = match &plan.audio {
            TrackPlan::Absent => 0,
            TrackPlan::Copy => self.copied_audio_bps,
            TrackPlan::Encode(_) => self.encoded_audio_bps.unwrap_or(0),
        };
        match &plan.video {
            TrackPlan::Absent => match &plan.audio {
                TrackPlan::Absent => None,
                TrackPlan::Copy => (self.copied_audio_bps > 0).then_some(self.copied_audio_bps),
                TrackPlan::Encode(_) => self.encoded_audio_bps,
            },
            TrackPlan::Copy => {
                (self.copied_video_bps > 0).then(|| self.copied_video_bps.saturating_add(audio_bps))
            }
            TrackPlan::Encode(_) => self.encoded_video_bps.map(|v| v.saturating_add(audio_bps)),
        }
    }
}

fn fit_encoded_video(
    requested_video_bps: Option<u64>,
    remaining_video_bps: u64,
) -> Result<u64, BitrateBudgetError> {
    if remaining_video_bps < MIN_TRANSCODE_VIDEO_BITRATE_BPS {
        return Err(BitrateBudgetError::ExceedsCap);
    }
    let encoded_v =
        requested_video_bps.map_or(remaining_video_bps, |req| req.min(remaining_video_bps));
    if encoded_v < MIN_TRANSCODE_VIDEO_BITRATE_BPS {
        return Err(BitrateBudgetError::ExceedsCap);
    }
    Ok(encoded_v)
}

/// Resolve the actual FFmpeg video encoder strictly within the supported
/// allowlist. Never passes unvalidated arbitrary strings to FFmpeg.
fn resolve_video_encoder(codec: &str, hw_accel: Option<HardwareAcceleration>) -> String {
    let normalized = canonicalize_codec_alias(&codec.trim().to_ascii_lowercase()).to_string();
    if let Some(encoder) = hw_accel.and_then(|backend| backend.encoder_for(&normalized)) {
        return encoder.into();
    }
    match normalized.as_str() {
        "h264" => "libx264".into(),
        "hevc" => "libx265".into(),
        "vp8" => "libvpx".into(),
        "vp9" => "libvpx-vp9".into(),
        "av1" => "libaom-av1".into(),
        "mpeg4" => "mpeg4".into(),
        "theora" => "libtheora".into(),
        "mpeg2video" => "mpeg2video".into(),
        "msmpeg4v3" => "msmpeg4".into(),
        _ => "libx264".into(),
    }
}

/// Resolve the actual FFmpeg audio encoder strictly within the supported
/// allowlist.
fn resolve_audio_encoder(codec: Option<&str>) -> String {
    let Some(codec) = codec else {
        return "aac".into();
    };
    let normalized = canonicalize_codec_alias(&codec.trim().to_ascii_lowercase()).to_string();
    match normalized.as_str() {
        "aac" => "aac".into(),
        "mp3" => "mp3".into(),
        "mp2" => "mp2".into(),
        "pcm_s16le" => "pcm_s16le".into(),
        "libopus" => "libopus".into(),
        "ac3" => "ac3".into(),
        "eac3" => "eac3".into(),
        "flac" => "flac".into(),
        "libvorbis" => "libvorbis".into(),
        _ => "aac".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::{build_hls_output_args, build_stream_output_args};
    use serde_json::json;
    use std::path::Path;

    #[test]
    fn hw_accel_nvenc() {
        assert_eq!(
            resolve_video_encoder("h264", Some(HardwareAcceleration::Nvenc)),
            "h264_nvenc"
        );
        assert_eq!(
            resolve_video_encoder("hevc", Some(HardwareAcceleration::VideoToolbox)),
            "hevc_videotoolbox"
        );
        assert_eq!(resolve_video_encoder("h264", None), "libx264");
        assert_eq!(resolve_video_encoder("vp8", None), "libvpx");
        assert_eq!(resolve_video_encoder("mpeg4", None), "mpeg4");
        assert_eq!(resolve_video_encoder("msmpeg4v3", None), "msmpeg4");
        assert_eq!(resolve_video_encoder("h264_nvenc", None), "libx264");
        assert_eq!(resolve_audio_encoder(Some("bogus")), "aac");
    }

    #[test]
    fn progressive_selection_matches_muxer_and_selected_source() -> Result<(), String> {
        let choose = |container, video, audio| {
            progressive_codecs(
                container,
                TrackInventory::AudioVideo,
                (Some(video), Some(audio)),
                (Some("h264"), Some("aac")),
            )
        };
        assert_eq!(
            choose("webm", "h264,vp9", "aac,opus")?,
            ("vp9".into(), "libopus".into())
        );
        assert_eq!(
            choose("webm", "copy,vp8", "copy")?,
            ("vp8".into(), "libopus".into())
        );
        assert_eq!(
            choose("ts", "copy", "copy")?,
            ("copy".into(), "copy".into())
        );
        assert!(choose("webm", "h264", "aac").is_err());
        assert!(choose("flv", "vp9", "mp3").is_err());
        assert!(choose("mov", "vp9", "opus").is_err());
        assert!(choose("ogv", "theora", "vorbis").is_ok());
        assert!(choose("mp3", "copy", "aac").is_err());
        for &container in SUPPORTED_PROGRESSIVE_CONTAINERS {
            let (video, audio) = choose(container, "copy", "copy")?;
            let params = TranscodeParams {
                container: container.into(),
                video_codec: Some(video),
                audio_codec: Some(audio),
                ..Default::default()
            };
            let (_, plan) = build_stream_output_args(&params);
            if matches!(
                container,
                "mp3" | "wav" | "flac" | "opus" | "aac" | "adts" | "ogg" | "oga" | "m4a"
            ) {
                assert_eq!(plan.video, TrackPlan::Absent);
            }
        }
        Ok(())
    }

    #[test]
    fn codec_and_container_allowlists_reject_unapproved_backends_and_muxers() {
        assert_eq!(resolve_allowed_video_codec(None, "h264").unwrap(), "h264");
        assert_eq!(
            resolve_allowed_video_codec(Some("avc,hevc"), "copy").unwrap(),
            "h264"
        );
        assert_eq!(
            resolve_allowed_video_codec(Some("h264_nvenc,h264"), "copy").unwrap(),
            "h264"
        );
        for bad in ["h264_nvenc", "libsvtav1", "mpeg2video", "-vf"] {
            assert!(
                resolve_allowed_video_codec(Some(bad), "h264").is_err(),
                "{bad} must be rejected"
            );
        }
        assert_eq!(
            resolve_allowed_audio_codec(Some("opus,aac"), "copy").unwrap(),
            "libopus"
        );
        assert!(resolve_allowed_audio_codec(Some("pcm_s16le"), "aac").is_err());

        for ok in ["mp4", ".mkv", "ts", "webm", "m4a", "mp3"] {
            assert!(resolve_allowed_progressive_container(ok).is_ok(), "{ok}");
        }
        for bad in ["tee", "null", "image2", "rtp", ""] {
            assert!(
                resolve_allowed_progressive_container(bad).is_err(),
                "{bad} must be rejected"
            );
        }
    }

    fn flag<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
        args.windows(2)
            .find(|w| w[0] == name)
            .map(|w| w[1].as_str())
    }

    #[test]
    fn both_outputs_share_the_eight_track_combinations_with_their_tasks() {
        use TrackInventory::*;
        for (inventory, video, audio, method) in [
            (AudioVideo, Some("copy"), Some("copy"), "DirectStream"),
            (AudioVideo, Some("copy"), Some("aac"), "Transcode"),
            (AudioVideo, Some("libx264"), Some("copy"), "Transcode"),
            (AudioVideo, Some("libx264"), Some("aac"), "Transcode"),
            (VideoOnly, Some("copy"), None, "DirectStream"),
            (VideoOnly, Some("libx264"), None, "Transcode"),
            (AudioOnly, None, Some("copy"), "DirectStream"),
            (AudioOnly, None, Some("aac"), "Transcode"),
        ] {
            let params = TranscodeParams {
                tracks: inventory,
                video_codec: Some(
                    if video == Some("copy") {
                        "copy"
                    } else {
                        "h264"
                    }
                    .into(),
                ),
                audio_codec: Some(audio.unwrap_or("aac").into()),
                video_stream_index: Some(0),
                audio_stream_index: Some(1),
                ..Default::default()
            };
            for (output, (args, plan)) in [
                (Output::Progressive, build_stream_output_args(&params)),
                (
                    Output::Hls,
                    build_hls_output_args(&params, Path::new("tmp"), "ps"),
                ),
            ] {
                assert_eq!(plan.output, output);
                assert_eq!(plan.play_method(), method);
                assert_eq!(plan.video.is_copy(), video == Some("copy"));
                assert_eq!(plan.audio.is_copy(), audio == Some("copy"));
                assert_eq!(flag(&args, "-c:v"), video);
                assert_eq!(flag(&args, "-c:a"), audio);
                assert_eq!(args.iter().any(|s| s == "-vn"), video.is_none());
                assert_eq!(args.iter().any(|s| s == "-an"), audio.is_none());
                assert_eq!(args.iter().any(|s| s == "0:0"), video.is_some());
                assert_eq!(args.iter().any(|s| s == "0:1"), audio.is_some());
            }
        }
    }

    #[test]
    fn unknown_tracks_retain_copy_video_and_default_aac() {
        let (args, plan) = build_stream_output_args(&TranscodeParams::default());
        assert_eq!(plan.video, TrackPlan::Copy);
        assert_eq!(plan.audio, TrackPlan::Encode("aac".into()));
        assert_eq!(flag(&args, "-b:a"), Some("128k"));
        assert!(!plan.is_remux_only());
    }

    #[test]
    fn missing_track_requires_matching_complete_source_facts() {
        use TrackInventory::*;
        let path = "/media/only.mkv";
        let video = json!([{"Type":"Video","Index":0,"Codec":"h264"}]);
        let audio = json!([{"Type":"Audio","Index":0,"Codec":"aac"}]);
        let sources = json!([{"Path":path, "Size":4096, "MediaStreams":video}]);
        let classify = |source: &Value, tracks: &Value| {
            TrackInventory::from_probe(path, source, tracks, Some("h264"), None)
        };
        assert_eq!(classify(&sources, &video), VideoOnly);
        assert_eq!(classify(&sources, &audio), Unknown);
        assert_eq!(classify(&json!([]), &video), Unknown);
        assert_eq!(
            classify(
                &json!([{"Path":"other","Size":4096,"MediaStreams":video}]),
                &video
            ),
            Unknown
        );
        assert_eq!(
            classify(&json!([{"Path":path,"MediaStreams":video}]), &video),
            Unknown
        );
        assert_eq!(
            TrackInventory::from_probe(path, &sources, &video, Some("h264"), Some("aac")),
            Unknown
        );
        let partial = json!([{"Type":"Video"}]);
        assert_eq!(
            classify(
                &json!([{"Path":path,"Size":4096,"MediaStreams":partial}]),
                &partial
            ),
            Unknown
        );
        let remote = "https://example.com/file";
        assert_eq!(
            TrackInventory::from_probe(
                remote,
                &json!([{"Path":remote,"MediaStreams":audio}]),
                &audio,
                None,
                Some("aac")
            ),
            AudioOnly
        );
    }

    #[test]
    fn bitrate_budget_handles_copy_and_encode_counterexamples_consistently() {
        let copy = TrackPlan::Copy;
        let encode_v = TrackPlan::Encode("libx264".into());
        let encode_a = TrackPlan::Encode("aac".into());

        // (a) 5 Mbps total / 3.5 Mbps video + 1.5 Mbps audio under 4 Mbps cap:
        // video copy + encoded AAC fits (3.5M + 128k <= 4M).
        let source_a = SourceBitrateFacts {
            total_bps: Some(5_000_000),
            video_bps: Some(3_500_000),
            audio_bps: Some(1_500_000),
        };
        let budget_a =
            BitrateBudget::plan(&copy, &encode_a, source_a, None, None, Some(4_000_000)).unwrap();
        assert_eq!(budget_a.copied_video_bps, 3_500_000);
        assert_eq!(budget_a.encoded_audio_bps, Some(128_000));
        assert!(budget_a.cap_enforced);

        // (b) 4 Mbps cap with 12M video + 320k audio requested -> video capped
        // to 3680k so total 3680k + 320k = 4000k <= 4 Mbps.
        let source_b = SourceBitrateFacts {
            total_bps: Some(12_320_000),
            video_bps: Some(12_000_000),
            audio_bps: Some(320_000),
        };
        let budget_b = BitrateBudget::plan(
            &encode_v,
            &encode_a,
            source_b,
            Some(12_000_000),
            Some(320_000),
            Some(4_000_000),
        )
        .unwrap();
        assert_eq!(budget_b.encoded_video_bps, Some(3_680_000));
        assert_eq!(budget_b.encoded_audio_bps, Some(320_000));
        assert_eq!(budget_b.encoded_video_kbps(), Some(3_680));
        assert_eq!(budget_b.encoded_audio_kbps(), Some(320));
        assert!(budget_b.cap_enforced);

        // (c) Video encode + copied lossless 4.5 Mbps TrueHD under 4 Mbps cap -> rejected.
        let source_c = SourceBitrateFacts {
            total_bps: Some(25_000_000),
            video_bps: Some(20_500_000),
            audio_bps: Some(4_500_000),
        };
        assert_eq!(
            BitrateBudget::plan(&encode_v, &copy, source_c, None, None, Some(4_000_000)),
            Err(BitrateBudgetError::ExceedsCap)
        );

        // Video encode + copied 1.5 Mbps DTS under 4 Mbps cap -> video capped to 2.5 Mbps.
        let budget_dts =
            BitrateBudget::plan(&encode_v, &copy, source_a, None, None, Some(4_000_000)).unwrap();
        assert_eq!(budget_dts.copied_audio_bps, 1_500_000);
        assert_eq!(budget_dts.encoded_video_bps, Some(2_500_000));
        assert!(budget_dts.cap_enforced);

        // Video encode + copied audio with unknown per-track audio bitrate under a cap:
        // reserve 192 kbps for the copied lossy audio track so video + audio stays within cap,
        // and return ExceedsCap when remaining video drops below the minimum threshold.
        let unknown_audio = SourceBitrateFacts {
            total_bps: Some(12_000_000),
            video_bps: Some(11_800_000),
            audio_bps: None,
        };
        let reserved =
            BitrateBudget::plan(&encode_v, &copy, unknown_audio, None, None, Some(4_000_000))
                .unwrap();
        assert_eq!(reserved.copied_audio_bps, UNKNOWN_COPIED_AUDIO_RESERVE_BPS);
        assert_eq!(
            reserved.encoded_video_bps,
            Some(4_000_000 - UNKNOWN_COPIED_AUDIO_RESERVE_BPS)
        );
        assert!(reserved.cap_enforced);
        let encode_copy_plan = PlaybackPlan {
            video: encode_v.clone(),
            audio: copy.clone(),
            hardware: None,
            output: Output::Hls,
        };
        assert_eq!(
            reserved.total_planned_bps(&encode_copy_plan),
            Some(4_000_000)
        );
        assert_eq!(
            BitrateBudget::plan(&encode_v, &copy, unknown_audio, None, None, Some(200_000)),
            Err(BitrateBudgetError::ExceedsCap)
        );

        // Unprobed remote STRM stays allowed even under remote cap.
        let unprobed = SourceBitrateFacts::default();
        assert!(BitrateBudget::plan(&copy, &copy, unprobed, None, None, Some(4_000_000)).is_ok());

        // HLS MPEG-TS audio copy allowlist excludes opus/vorbis/flac.
        for ok in ["aac", "AAC", "ac3", "eac3", "ec3", "mp3"] {
            assert!(hls_mpegts_supports_audio_copy(Some(ok)), "{ok}");
        }
        for no in ["opus", "libopus", "vorbis", "flac", "dts", "truehd", ""] {
            assert!(!hls_mpegts_supports_audio_copy(Some(no)), "{no}");
        }
        assert!(!hls_mpegts_supports_audio_copy(None));
    }
}
