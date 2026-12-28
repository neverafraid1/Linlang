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
            (_, codec) => TrackPlan::Encode(codec.unwrap_or("aac").to_owned()),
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

    pub fn is_remux_only(&self) -> bool {
        (self.video.is_copy() || self.audio.is_copy())
            && !matches!(self.video, TrackPlan::Encode(_))
            && !matches!(self.audio, TrackPlan::Encode(_))
    }

    pub fn play_method(&self) -> &'static str {
        if self.is_remux_only() {
            "DirectStream"
        } else {
            "Transcode"
        }
    }
}

/// Resolve the actual FFmpeg encoder name for a given codec + hardware acceleration.
fn resolve_video_encoder(codec: &str, hw_accel: Option<HardwareAcceleration>) -> String {
    if let Some(encoder) = hw_accel.and_then(|backend| backend.encoder_for(codec)) {
        return encoder.into();
    }
    match codec {
        "h264" => "libx264".into(),
        "hevc" => "libx265".into(),
        "vp8" => "libvpx".into(),
        "vp9" => "libvpx-vp9".into(),
        "av1" => "libaom-av1".into(),
        other => other.into(),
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
