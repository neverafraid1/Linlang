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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlaybackPlan {
    pub video: TrackPlan,
    pub audio: TrackPlan,
    pub hardware: Option<HardwareAcceleration>,
    pub output: Output,
}

impl PlaybackPlan {
    pub fn new(params: &TranscodeParams, output: Output) -> Self {
        let video = match (params.tracks, params.video_codec.as_deref()) {
            (TrackInventory::AudioOnly, _) => TrackPlan::Absent,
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
}
