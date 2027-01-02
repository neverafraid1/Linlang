//! FFmpeg command-line argument builder.
//!
//! Constructs FFmpeg CLI arguments from high-level transcode parameters.
//! All hardware acceleration and codec selection logic lives here.

use std::path::Path;

use crate::hardware::HardwareAcceleration;
use crate::playback::plan::{Output, PlaybackPlan, TrackInventory, TrackPlan};

/// Parameters for a transcode operation.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TranscodeParams {
    /// Execution input path or URL passed directly to FFmpeg `-i` (canonicalized
    /// local file path or validated remote URL).
    pub input: String,
    /// Logical catalog source identity (`row.play_path()`), kept separate from
    /// canonicalized symlink/execution paths for probe & HLS epoch matching.
    pub logical_input: String,
    /// Replacing a file at the same path invalidates retained HLS output.
    pub content_revision: i64,
    /// Complete source inventory when the selected input has been probed.
    pub tracks: TrackInventory,
    /// Target video codec (e.g. "h264", "hevc", "copy")
    pub video_codec: Option<String>,
    /// Target audio codec (e.g. "aac", "ac3", "copy")
    pub audio_codec: Option<String>,
    /// Maximum output width (height scaled proportionally)
    pub max_width: Option<u32>,
    /// Maximum output height
    pub max_height: Option<u32>,
    /// Target video bitrate in kbps
    pub video_bitrate: Option<u32>,
    /// When true (e.g. an enforced remote bitrate cap), treat `video_bitrate`
    /// as a strict VBV ceiling (`-b:v {br}k -maxrate {br}k -bufsize {2*br}k`)
    /// rather than allowing 2x `-maxrate` bursts or uncapped CRF.
    pub enforce_video_bitrate_ceiling: bool,
    /// Target audio bitrate in kbps
    pub audio_bitrate: Option<u32>,
    /// Number of audio channels
    pub audio_channels: Option<u32>,
    /// Audio sample rate in Hz
    pub audio_sample_rate: Option<u32>,
    /// Output container format (e.g. "mp4", "matroska", "hls", "mpegts")
    pub container: String,
    /// Start position in seconds (for seeking)
    pub start_time_secs: Option<f64>,
    /// Video stream index to select
    pub video_stream_index: Option<i32>,
    /// Audio stream index to select
    pub audio_stream_index: Option<i32>,
    /// Hardware backend selected by the startup self-test.
    pub hw_accel: Option<HardwareAcceleration>,
    /// Whether the probed hardware backend supports GPU-resident scaling
    /// (`scale_cuda` for NVENC). `None` defaults to `true` for compatibility.
    pub hw_gpu_scale: Option<bool>,
    /// Source video codec, used to avoid forcing a hardware decoder for an
    /// unsupported source while still allowing a hardware encoder.
    pub source_video_codec: Option<String>,
    /// Source video bit depth (e.g. `8`, `10`), used to skip hardware decoding
    /// when a GPU decoder cannot accept the stream (such as 10-bit H.264 / Hi10P).
    pub source_video_bit_depth: Option<i32>,
    /// Source video codec profile (e.g. `"High"`, `"High 10"`, `"High 4:2:2"`),
    /// checked alongside `source_video_bit_depth` before emitting `-hwaccel`.
    pub source_video_profile: Option<String>,
    /// Configured preset for software H.264/H.265 encoders.
    pub video_preset: Option<String>,
    /// Configured constant rate factor for software H.264/H.265 encoders.
    pub video_constant_rate_factor: Option<u8>,
    /// Whether the configured encoder should use ABR instead of CRF.
    pub video_use_abr_mode: Option<bool>,
    /// Optional encoder thread limit. Zero means automatic selection.
    pub video_thread_count: Option<u16>,
    /// Emby profile-limit value for the configured encoder.
    pub video_profile_limit: Option<String>,
    /// Extra libx264 parameters supplied by the encoder configuration.
    pub video_x264_options: Option<String>,
    /// HLS segment duration in seconds
    pub hls_segment_duration: Option<u32>,
    /// Optional client-selected MPEG-TS PTS at the HLS seek position.
    pub hls_timestamp_map: Option<i64>,
    /// Play session ID (used for HLS segment naming)
    pub play_session_id: Option<String>,
    /// Whether to copy timestamps from input
    pub copy_timestamps: bool,
}

impl TranscodeParams {
    pub fn uses_gpu_scale(&self) -> bool {
        self.hw_gpu_scale.unwrap_or(true)
    }

    pub fn logical_input(&self) -> &str {
        if self.logical_input.is_empty() {
            &self.input
        } else {
            &self.logical_input
        }
    }
}

pub const REMOTE_IO_TIMEOUT_MICROS: &str = "30000000";

use emby_core::timing::HlsClock;

/// Per-source-type FFmpeg `-protocol_whitelist` preventing untrusted playlists
/// or non-allowlisted URI schemes from accessing unintended FFmpeg protocols.
pub fn ffmpeg_protocol_whitelist(input: &str) -> &'static str {
    match crate::strm::remote_media_protocol(input) {
        Some(protocol) => crate::strm::remote_protocol_whitelist(protocol),
        None => "file,pipe",
    }
}

/// Limit network reads only for supported protocols. RTMP has distinct timeout semantics.
pub fn supports_rw_timeout(input: &str) -> bool {
    input
        .trim_start()
        .split_once("://")
        .is_some_and(|(scheme, _)| {
            ["http", "https", "tcp", "tls"]
                .iter()
                .any(|allowed| scheme.eq_ignore_ascii_case(allowed))
        })
}

/// Translate an HTTP container extension only at the FFmpeg output boundary.
pub fn ffmpeg_container_name(container: &str) -> String {
    let normalized = container.trim_start_matches('.').to_ascii_lowercase();
    match normalized.as_str() {
        // Emby clients commonly encode output containers by file extension
        // (`.ts`, `.mkv`, `.m4v`), while FFmpeg expects muxer names.
        "ts" | "m2ts" | "mts" => "mpegts".to_string(),
        "mkv" => "matroska".to_string(),
        "aac" => "adts".to_string(),
        "ogv" | "oga" => "ogg".to_string(),
        "m4a" | "m4v" => "mp4".to_string(),
        _ => normalized,
    }
}

/// Build FFmpeg arguments for direct stream output (stdout pipe).
///
/// Returns a Vec of argument strings ready to pass to `tokio::process::Command`.
pub fn build_stream_args(params: &TranscodeParams) -> Vec<String> {
    build_stream_output_args(params).0
}

pub(crate) fn build_stream_output_args(params: &TranscodeParams) -> (Vec<String>, PlaybackPlan) {
    build_args(params, OutputMode::Pipe)
}

enum OutputMode<'a> {
    Pipe,
    Hls {
        output_dir: &'a Path,
        storage_id: &'a str,
    },
}

pub fn build_hls_args(params: &TranscodeParams, output_dir: &Path) -> Vec<String> {
    build_hls_output_args(
        params,
        output_dir,
        params.play_session_id.as_deref().unwrap_or("default"),
    )
    .0
}

pub(crate) fn build_hls_output_args(
    params: &TranscodeParams,
    output_dir: &Path,
    storage_id: &str,
) -> (Vec<String>, PlaybackPlan) {
    build_args(
        params,
        OutputMode::Hls {
            output_dir,
            storage_id,
        },
    )
}

fn build_args(params: &TranscodeParams, mode: OutputMode<'_>) -> (Vec<String>, PlaybackPlan) {
    let mut args: Vec<String> = Vec::new();
    let clock = HlsClock::new(params.start_time_secs, params.hls_timestamp_map);
    let hls = matches!(mode, OutputMode::Hls { .. });
    let plan = PlaybackPlan::new(
        params,
        if hls {
            Output::Hls
        } else {
            Output::Progressive
        },
    );
    let seek = if hls {
        clock.start_time_secs()
    } else {
        params.start_time_secs
    };

    // Seek before input for efficiency (ignore non-positive / non-finite offsets)
    if let Some(start) = seek.filter(|start| start.is_finite() && *start > 0.0) {
        args.extend(["-ss".into(), format!("{start:.3}")]);
    }

    append_hardware_input_args(&mut args, params, plan.hardware);

    args.extend([
        "-protocol_whitelist".into(),
        ffmpeg_protocol_whitelist(&params.input).into(),
    ]);

    if !crate::strm::is_remote_target(&params.input) {
        args.extend([
            "-format_whitelist".into(),
            crate::strm::LOCAL_MEDIA_FORMATS.into(),
        ]);
    }
    if supports_rw_timeout(&params.input) {
        args.extend(["-rw_timeout".into(), REMOTE_IO_TIMEOUT_MICROS.into()]);
    }
    if hls {
        args.extend([
            "-readrate".into(),
            "2.0".into(),
            "-readrate_initial_burst".into(),
            "30".into(),
        ]);
    }
    args.extend(["-i".into(), params.input.clone()]);

    append_track_args(&mut args, params, &plan);

    // No subtitle encoding for stream output
    args.extend(["-sn".into()]);

    // Timestamp handling
    if !hls && params.copy_timestamps {
        args.extend(["-copyts".into()]);
    }

    // Output format
    let muxer = if hls {
        "hls".into()
    } else {
        ffmpeg_container_name(&params.container)
    };
    let fragmented = matches!(muxer.as_str(), "mp4" | "mov");
    args.extend(["-f".into(), muxer]);
    if fragmented {
        // AC-3/E-AC-3 require the first packet to build the sample entry.
        // A copied track may also be Dolby audio.
        let flags = match params.audio_codec.as_deref() {
            Some("copy" | "ac3" | "eac3") => "frag_keyframe+delay_moov+default_base_moof",
            _ => "frag_keyframe+empty_moov+default_base_moof",
        };
        args.extend(["-movflags".into(), flags.into()]);
    }

    // Misc flags
    args.extend([
        "-y".into(),
        "-nostdin".into(),
        "-loglevel".into(),
        "warning".into(),
    ]);

    let OutputMode::Hls {
        output_dir,
        storage_id,
    } = mode
    else {
        args.push("pipe:1".into());
        return (args, plan);
    };
    let seg_duration = params.hls_segment_duration.unwrap_or(6);
    let segment_path = output_dir
        .join(format!("{storage_id}_%05d.ts"))
        .display()
        .to_string();
    let playlist_path = output_dir
        .join(format!("{storage_id}.m3u8"))
        .display()
        .to_string();

    // The inner MPEG-TS muxer can independently shift negative decode
    // timestamps (e.g. B-frames) even with zero mux delay on the HLS muxer.
    args.extend([
        "-muxdelay".into(),
        "0".into(),
        "-muxpreload".into(),
        "0".into(),
        "-avoid_negative_ts".into(),
        "disabled".into(),
        "-hls_segment_options".into(),
        "mpegts_copyts=1:avoid_negative_ts=disabled".into(),
        "-output_ts_offset".into(),
        clock.output_offset(),
        "-hls_time".into(),
        seg_duration.to_string(),
        "-hls_playlist_type".into(),
        "event".into(),
        "-hls_list_size".into(),
        "0".into(),
        "-hls_flags".into(),
        "independent_segments+temp_file".into(),
        "-hls_segment_filename".into(),
        segment_path,
        playlist_path,
    ]);

    (args, plan)
}

fn append_track_args(args: &mut Vec<String>, params: &TranscodeParams, plan: &PlaybackPlan) {
    // Once any explicit `-map` is present FFmpeg disables automatic stream
    // selection. Keep the default stream of the other media type when a
    // client selects only an audio or video index; otherwise an audio-only
    // selection would silently produce a video-less response (and vice
    // versa). The trailing `?` keeps audio-only/video-only sources valid.
    let video_index = params.video_stream_index.filter(|&i| i >= 0);
    let audio_index = params.audio_stream_index.filter(|&i| i >= 0);
    // Progressive copy negotiation inspected the first track of each type.
    // FFmpeg automatic selection can otherwise choose a different codec.
    let map_defaults = params.enforce_video_bitrate_ceiling
        || (plan.output == Output::Progressive && (plan.video.is_copy() || plan.audio.is_copy()));
    if plan.video != TrackPlan::Absent {
        if let Some(vi) = video_index {
            args.extend(["-map".into(), format!("0:{vi}")]);
        } else if audio_index.is_some() || map_defaults {
            args.extend(["-map".into(), "0:v:0?".into()]);
        }
    }
    if plan.audio != TrackPlan::Absent {
        if let Some(ai) = audio_index {
            args.extend(["-map".into(), format!("0:{ai}")]);
        } else if video_index.is_some() || map_defaults {
            args.extend(["-map".into(), "0:a:0?".into()]);
        }
    }

    // Video codec
    match &plan.video {
        TrackPlan::Absent => args.push("-vn".into()),
        TrackPlan::Copy => {
            args.extend(["-c:v".into(), "copy".into()]);
        }
        TrackPlan::Encode(encoder) => {
            args.extend(["-c:v".into(), encoder.clone()]);
            append_software_encoder_options(args, encoder, params);

            // Resolution scaling
            if let Some(scale) = video_filter(params, plan.hardware) {
                args.extend(["-vf".into(), scale]);
            }

            // Video bitrate: when a remote bitrate ceiling is enforced, apply a
            // strict VBV cap (`-b:v` + 1x `-maxrate` + 2x `-bufsize`) so output
            // obeys the administrator's limit. Otherwise preserve capped-CRF
            // mode for libx264/libx265 with ABR disabled.
            if let Some(br) = params.video_bitrate {
                if params.enforce_video_bitrate_ceiling {
                    args.extend(["-b:v".into(), format!("{br}k")]);
                    args.extend(["-maxrate".into(), format!("{br}k")]);
                    args.extend(["-bufsize".into(), format!("{}k", br.saturating_mul(2))]);
                } else {
                    let software_crf_mode = matches!(encoder.as_str(), "libx264" | "libx265")
                        && !params.video_use_abr_mode.unwrap_or(false)
                        && params.video_constant_rate_factor.is_some();
                    if !software_crf_mode {
                        args.extend(["-b:v".into(), format!("{br}k")]);
                    }
                    args.extend(["-maxrate".into(), format!("{}k", br.saturating_mul(2))]);
                    args.extend(["-bufsize".into(), format!("{}k", br.saturating_mul(4))]);
                }
            }
        }
    }

    // Audio codec
    match &plan.audio {
        TrackPlan::Absent => args.push("-an".into()),
        TrackPlan::Copy => {
            args.extend(["-c:a".into(), "copy".into()]);
        }
        TrackPlan::Encode(codec) => {
            args.extend(["-c:a".into(), codec.clone()]);
            if params.audio_codec.is_none() {
                let br = params.audio_bitrate.unwrap_or(128);
                args.extend(["-b:a".into(), format!("{br}k")]);
                return;
            }
            if let Some(br) = params.audio_bitrate {
                args.extend(["-b:a".into(), format!("{br}k")]);
            } else if params.enforce_video_bitrate_ceiling {
                args.extend(["-b:a".into(), "128k".into()]);
            }
            if let Some(ch) = params.audio_channels {
                args.extend(["-ac".into(), ch.to_string()]);
            }
            if let Some(sr) = params.audio_sample_rate {
                args.extend(["-ar".into(), sr.to_string()]);
            }
        }
    }
}

fn even_dimension(limit: u32) -> u32 {
    (limit & !1).max(2)
}

fn scale_filter(max_width: Option<u32>, max_height: Option<u32>) -> Option<String> {
    match (
        max_width.map(even_dimension),
        max_height.map(even_dimension),
    ) {
        (Some(width), Some(height)) => Some(format!(
            "scale='min({width},iw)':'min({height},ih)':force_original_aspect_ratio=decrease:force_divisible_by=2"
        )),
        (Some(width), None) => Some(format!("scale='min({width},iw)':-2")),
        (None, Some(height)) => Some(format!("scale=-2:'min({height},ih)'")),
        (None, None) => None,
    }
}

fn source_uses_hardware_decoder(params: &TranscodeParams, backend: HardwareAcceleration) -> bool {
    params.source_video_codec.as_deref().is_some_and(|codec| {
        backend.can_decode_video(
            codec,
            params.source_video_bit_depth,
            params.source_video_profile.as_deref(),
        )
    })
}

fn append_hardware_input_args(
    args: &mut Vec<String>,
    params: &TranscodeParams,
    hardware: Option<HardwareAcceleration>,
) {
    let Some(backend) = hardware else {
        return;
    };
    let uses_hardware_decoder = source_uses_hardware_decoder(params, backend);
    if !uses_hardware_decoder {
        // Software decode + hardware encode still requires initializing the
        // VAAPI/QSV device so `hwupload` has a hardware device context.
        match backend {
            HardwareAcceleration::Vaapi => {
                args.extend(["-vaapi_device".into(), "/dev/dri/renderD128".into()])
            }
            HardwareAcceleration::Qsv => {
                args.extend(["-qsv_device".into(), "/dev/dri/renderD128".into()])
            }
            HardwareAcceleration::Nvenc | HardwareAcceleration::VideoToolbox => {}
        }
        return;
    }
    match backend {
        HardwareAcceleration::Nvenc if params.uses_gpu_scale() => args.extend([
            "-hwaccel".into(),
            "cuda".into(),
            "-hwaccel_output_format".into(),
            "cuda".into(),
        ]),
        // Without `scale_cuda`, keep decoded frames in system memory so CPU
        // `scale` / `format=nv12` filters negotiate cleanly before `*_nvenc`.
        HardwareAcceleration::Nvenc => args.extend(["-hwaccel".into(), "cuda".into()]),
        HardwareAcceleration::Vaapi => args.extend([
            "-hwaccel".into(),
            "vaapi".into(),
            "-hwaccel_device".into(),
            "/dev/dri/renderD128".into(),
            "-hwaccel_output_format".into(),
            "vaapi".into(),
        ]),
        HardwareAcceleration::Qsv => args.extend([
            "-qsv_device".into(),
            "/dev/dri/renderD128".into(),
            "-hwaccel".into(),
            "qsv".into(),
            "-hwaccel_output_format".into(),
            "qsv".into(),
        ]),
        // Keep VideoToolbox output in software pixel format so CPU `scale`
        // filters negotiate cleanly before `h264_videotoolbox`/`hevc_videotoolbox`.
        HardwareAcceleration::VideoToolbox => {
            args.extend(["-hwaccel".into(), "videotoolbox".into()])
        }
    }
}

fn video_filter(
    params: &TranscodeParams,
    hardware: Option<HardwareAcceleration>,
) -> Option<String> {
    let scale = scale_filter(params.max_width, params.max_height);
    let Some(backend) = hardware else {
        return scale;
    };
    let source_is_hardware_decodable = source_uses_hardware_decoder(params, backend);
    let target_is_8bit = params.video_codec.as_deref().is_some_and(|codec| {
        codec.eq_ignore_ascii_case("h264") || codec.eq_ignore_ascii_case("avc")
    });

    match backend {
        HardwareAcceleration::Vaapi => {
            let prefix = (!source_is_hardware_decodable).then_some("format=nv12,hwupload,");
            Some(format!(
                "{}{}",
                prefix.unwrap_or_default(),
                vaapi_scale_filter(params.max_width, params.max_height)
            ))
        }
        HardwareAcceleration::Nvenc if params.uses_gpu_scale() => {
            let prefix = (!source_is_hardware_decodable).then_some(if target_is_8bit {
                "format=nv12,hwupload_cuda,"
            } else {
                "hwupload_cuda,"
            });
            let scale = cuda_scale_filter(params.max_width, params.max_height, target_is_8bit);
            Some(format!("{}{}", prefix.unwrap_or_default(), scale))
        }
        HardwareAcceleration::Nvenc => match (scale, target_is_8bit) {
            (Some(scale), true) => Some(format!("{scale},format=nv12")),
            (Some(scale), false) => Some(scale),
            (None, true) => Some("format=nv12".into()),
            (None, false) => None,
        },
        // QSV can retain GPU frames end-to-end when no resize is requested,
        // converting 10-bit P010 surfaces to 8-bit NV12 via vpp_qsv when
        // targeting H.264. For software-decoded inputs, run CPU `scale` BEFORE
        // `format=nv12,hwupload` so we never feed QSV hardware frames to the
        // software scaler.
        HardwareAcceleration::Qsv => {
            if source_is_hardware_decodable && scale.is_none() {
                target_is_8bit.then(|| "vpp_qsv=format=nv12".into())
            } else if source_is_hardware_decodable {
                Some(format!(
                    "vpp_qsv=format=nv12,hwdownload,format=nv12,{},hwupload=extra_hw_frames=64",
                    scale.unwrap_or_else(|| "null".into())
                ))
            } else if let Some(scale) = scale {
                Some(format!("{scale},format=nv12,hwupload=extra_hw_frames=64"))
            } else {
                Some("format=nv12,hwupload=extra_hw_frames=64".into())
            }
        }
        HardwareAcceleration::VideoToolbox => scale,
    }
}

fn vaapi_scale_filter(max_width: Option<u32>, max_height: Option<u32>) -> String {
    match (
        max_width.map(even_dimension),
        max_height.map(even_dimension),
    ) {
        (Some(width), Some(height)) => format!(
            "scale_vaapi=w={width}:h={height}:force_original_aspect_ratio=decrease:force_divisible_by=2:format=nv12"
        ),
        (Some(width), None) => format!("scale_vaapi=w={width}:h=-2:format=nv12"),
        (None, Some(height)) => format!("scale_vaapi=w=-2:h={height}:format=nv12"),
        (None, None) => "scale_vaapi=format=nv12".into(),
    }
}

fn cuda_scale_filter(max_width: Option<u32>, max_height: Option<u32>, force_nv12: bool) -> String {
    let fmt_suffix = if force_nv12 { ":format=nv12" } else { "" };
    match (
        max_width.map(even_dimension),
        max_height.map(even_dimension),
    ) {
        (Some(width), Some(height)) => format!(
            "scale_cuda=w={width}:h={height}:force_original_aspect_ratio=decrease:force_divisible_by=2{fmt_suffix}"
        ),
        (Some(width), None) => format!("scale_cuda=w={width}:h=-2{fmt_suffix}"),
        (None, Some(height)) => format!("scale_cuda=w=-2:h={height}{fmt_suffix}"),
        (None, None) if force_nv12 => "scale_cuda=format=nv12".into(),
        (None, None) => "scale_cuda=passthrough=0".into(),
    }
}

fn append_software_encoder_options(
    args: &mut Vec<String>,
    encoder: &str,
    params: &TranscodeParams,
) {
    if !matches!(encoder, "libx264" | "libx265") {
        return;
    }

    if let Some(preset) = params
        .video_preset
        .as_deref()
        .filter(|value| !value.is_empty())
    {
        args.extend(["-preset".into(), preset.into()]);
    }
    let hard_ceiling = params.enforce_video_bitrate_ceiling && params.video_bitrate.is_some();
    if !hard_ceiling
        && !params.video_use_abr_mode.unwrap_or(false)
        && let Some(crf) = params.video_constant_rate_factor
    {
        args.extend(["-crf".into(), crf.to_string()]);
    }
    if let Some(thread_count) = params.video_thread_count {
        args.extend(["-threads".into(), thread_count.to_string()]);
    }
    let resolved_profile = params
        .video_profile_limit
        .as_deref()
        .and_then(|profile| ffmpeg_profile(encoder, profile));
    if encoder == "libx264" && !matches!(resolved_profile, Some("high10" | "high422" | "high444")) {
        args.extend(["-pix_fmt".into(), "yuv420p".into()]);
    }
    if let Some(profile) = resolved_profile {
        args.extend(["-profile:v".into(), profile.into()]);
    }
    if encoder == "libx264"
        && let Some(options) = params
            .video_x264_options
            .as_deref()
            .filter(|value| !value.is_empty())
    {
        args.extend(["-x264-params".into(), options.into()]);
    }
}

fn ffmpeg_profile<'a>(encoder: &str, profile: &'a str) -> Option<&'a str> {
    match (encoder, profile) {
        ("libx264", "AvcProfileBaseline") => Some("baseline"),
        ("libx264", "AvcProfileMain") => Some("main"),
        ("libx264", "AvcProfileHigh") => Some("high"),
        ("libx264", "AvcProfileHigh10") => Some("high10"),
        ("libx264", "AvcProfileHigh422") => Some("high422"),
        ("libx264", "AvcProfileHigh444") => Some("high444"),
        ("libx265", "HevcProfileMain") => Some("main"),
        ("libx265", "HevcProfileMain10") => Some("main10"),
        ("libx265", "HevcProfileMainSP") => Some("mainstillpicture"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audio_pipe_muxers_match_the_requested_container() {
        for (container, muxer, fragmented) in [(".aac", "adts", false), (".m4a", "mp4", true)] {
            let args = build_stream_args(&TranscodeParams {
                input: "audio.flac".into(),
                audio_codec: Some("aac".into()),
                container: container.into(),
                ..Default::default()
            });
            assert!(args.windows(2).any(|pair| pair == ["-f", muxer]));
            assert_eq!(
                args.windows(2).any(|pair| {
                    pair == ["-movflags", "frag_keyframe+empty_moov+default_base_moof"]
                }),
                fragmented
            );
            assert_eq!(args.last().map(String::as_str), Some("pipe:1"));
        }
    }

    #[test]
    fn network_timeout_is_an_input_option_for_stream_and_hls() {
        for (input, expected) in [
            ("https://host/movie", true),
            ("HTTP://host/movie", true),
            ("tcp://host:9000", true),
            ("rtmp://host/live", false),
            ("/media/movie.mkv", false),
        ] {
            let params = TranscodeParams {
                input: input.into(),
                ..Default::default()
            };
            for args in [
                build_stream_args(&params),
                build_hls_args(&params, Path::new(".")),
            ] {
                let Some(input_index) = args.iter().position(|arg| arg == "-i") else {
                    panic!("missing input");
                };
                assert_eq!(
                    args[..input_index]
                        .iter()
                        .any(|arg| arg == "-format_whitelist"),
                    !crate::strm::is_remote_target(input)
                );
                assert_eq!(
                    args[..input_index]
                        .windows(2)
                        .any(|w| w == ["-rw_timeout", "30000000"]),
                    expected,
                    "{input}"
                );
            }
        }
    }

    #[test]
    fn unsupported_profiles_are_omitted() {
        for profile in [
            "AvcProfileConstrainedBaseline",
            "AvcProfileExtended",
            "AvcProfileConstrainedHigh",
            "AvcProfileProgressiveHigh",
        ] {
            assert_eq!(ffmpeg_profile("libx264", profile), None);
        }
        assert_eq!(ffmpeg_profile("libx265", "HevcProfileMainRext"), None);
        assert_eq!(ffmpeg_profile("libx264", "AvcProfileHigh"), Some("high"));
        assert_eq!(
            ffmpeg_profile("libx265", "HevcProfileMain10"),
            Some("main10")
        );
    }

    #[test]
    fn stream_args_copy_video() {
        let params = TranscodeParams {
            input: "/media/movie.mkv".into(),
            video_codec: Some("copy".into()),
            audio_codec: Some("aac".into()),
            container: "mpegts".into(),
            ..Default::default()
        };
        let args = build_stream_args(&params);
        assert!(args.contains(&"-c:v".into()));
        let vi = args.iter().position(|a| a == "-c:v").unwrap();
        assert_eq!(args[vi + 1], "copy");
        assert!(args.last() == Some(&"pipe:1".into()));
    }

    #[test]
    fn stream_args_transcode_h264() {
        let params = TranscodeParams {
            input: "/media/movie.mkv".into(),
            video_codec: Some("h264".into()),
            video_bitrate: Some(4000),
            max_width: Some(1920),
            container: "mpegts".into(),
            ..Default::default()
        };
        let args = build_stream_args(&params);
        assert!(args.contains(&"libx264".into()));
        assert!(args.contains(&"-b:v".into()));
        assert!(args.contains(&"4000k".into()));
        assert!(args.contains(&"-vf".into()));
    }

    #[test]
    fn stream_args_with_seek() {
        let params = TranscodeParams {
            input: "/media/movie.mkv".into(),
            start_time_secs: Some(120.5),
            video_codec: Some("copy".into()),
            container: "mpegts".into(),
            ..Default::default()
        };
        let args = build_stream_args(&params);
        let ss_pos = args.iter().position(|a| a == "-ss").unwrap();
        assert_eq!(args[ss_pos + 1], "120.500");
        // -ss must come before -i
        let i_pos = args.iter().position(|a| a == "-i").unwrap();
        assert!(ss_pos < i_pos);
    }

    #[test]
    fn selecting_one_stream_type_keeps_the_other_default_stream() {
        let audio_selected = build_stream_args(&TranscodeParams {
            input: "/media/movie.mkv".into(),
            audio_stream_index: Some(2),
            container: "mpegts".into(),
            ..Default::default()
        });
        assert!(
            audio_selected
                .windows(2)
                .any(|pair| pair == ["-map", "0:v:0?"])
        );
        assert!(
            audio_selected
                .windows(2)
                .any(|pair| pair == ["-map", "0:2"])
        );

        let video_selected = build_stream_args(&TranscodeParams {
            input: "/media/movie.mkv".into(),
            video_stream_index: Some(1),
            container: "mpegts".into(),
            ..Default::default()
        });
        assert!(
            video_selected
                .windows(2)
                .any(|pair| pair == ["-map", "0:1"])
        );
        assert!(
            video_selected
                .windows(2)
                .any(|pair| pair == ["-map", "0:a:0?"])
        );
    }

    #[test]
    fn hls_clock_wraps_only_the_ts_timestamp() {
        let clock = HlsClock::new(Some(96_000.125), None);
        assert_eq!(clock.local_ms, 96_000_125);
        assert_eq!(clock.mpegts, 8_640_011_250 - (1_i64 << 33));
        assert_eq!(HlsClock::new(Some(f64::NAN), None), HlsClock::default());
    }

    #[test]
    fn hls_anchors_video_pts_to_the_webvtt_clock_once() {
        for (start, map, offset) in [
            (None, None, "0.000000"),
            (Some(30.0), None, "30.000000"),
            (Some(30.0), Some(112_500), "1.250000"),
            (Some(30.0), Some(0), "0.000000"),
        ] {
            let params = TranscodeParams {
                input: "movie.mp4".into(),
                video_codec: Some("h264".into()),
                start_time_secs: start,
                hls_timestamp_map: map,
                copy_timestamps: true,
                ..Default::default()
            };
            let args = build_hls_args(&params, Path::new("."));
            let option = |flag: &str| {
                args.windows(2)
                    .find(|pair| pair[0] == flag)
                    .map(|pair| pair[1].as_str())
            };
            assert_eq!(option("-ss"), start.map(|_| "30.000"));
            assert_eq!(option("-muxdelay"), Some("0"));
            assert_eq!(option("-muxpreload"), Some("0"));
            assert_eq!(option("-avoid_negative_ts"), Some("disabled"));
            assert_eq!(
                option("-hls_segment_options"),
                Some("mpegts_copyts=1:avoid_negative_ts=disabled")
            );
            assert_eq!(option("-output_ts_offset"), Some(offset));
            assert!(!args.iter().any(|arg| arg == "-copyts"));
            let direct = build_stream_args(&params);
            assert!(direct.iter().any(|arg| arg == "-copyts"));
            assert!(!direct.iter().any(|arg| arg == "-output_ts_offset"));
        }
    }

    #[test]
    fn hls_args_use_vod_event_playlist_and_burst_readrate() {
        let params = TranscodeParams {
            input: "/media/movie.mkv".into(),
            container: "hls".into(),
            hls_segment_duration: Some(3),
            ..Default::default()
        };
        let args = build_hls_args(&params, Path::new("/tmp/linlang-hls"));
        let input_pos = args.iter().position(|arg| arg == "-i").unwrap();
        assert_eq!(args[input_pos - 4], "-readrate");
        assert_eq!(args[input_pos - 3], "2.0");
        assert_eq!(args[input_pos - 2], "-readrate_initial_burst");
        assert_eq!(args[input_pos - 1], "30");
        assert!(
            args.windows(2)
                .any(|pair| pair == ["-hls_playlist_type", "event"])
        );
        assert!(args.windows(2).any(|pair| pair == ["-hls_list_size", "0"]));
        assert!(
            args.windows(2)
                .any(|pair| { pair == ["-hls_flags", "independent_segments+temp_file"] })
        );
    }

    #[test]
    fn vaapi_transcode_keeps_decode_and_scale_on_the_gpu() {
        let args = build_stream_args(&TranscodeParams {
            input: "/media/movie.mkv".into(),
            video_codec: Some("h264".into()),
            source_video_codec: Some("hevc".into()),
            hw_accel: Some(HardwareAcceleration::Vaapi),
            max_width: Some(1280),
            max_height: Some(720),
            container: "mpegts".into(),
            ..Default::default()
        });
        assert!(args.windows(2).any(|pair| pair == ["-hwaccel", "vaapi"]));
        assert!(args.windows(2).any(|pair| pair == ["-c:v", "h264_vaapi"]));
        assert!(args.windows(2).any(|pair| {
            pair == [
                "-vf",
                "scale_vaapi=w=1280:h=720:force_original_aspect_ratio=decrease:force_divisible_by=2:format=nv12",
            ]
        }));
    }

    #[test]
    fn nvenc_uses_cuda_frames_and_preserves_aspect_ratio() {
        let args = build_stream_args(&TranscodeParams {
            input: "/media/movie.mkv".into(),
            video_codec: Some("hevc".into()),
            source_video_codec: Some("h264".into()),
            hw_accel: Some(HardwareAcceleration::Nvenc),
            max_width: Some(1920),
            max_height: Some(1080),
            container: "mpegts".into(),
            ..Default::default()
        });
        assert!(
            args.windows(2)
                .any(|pair| pair == ["-hwaccel_output_format", "cuda"])
        );
        assert!(args.windows(2).any(|pair| pair == ["-c:v", "hevc_nvenc"]));
        assert!(args.windows(2).any(|pair| {
            pair == [
                "-vf",
                "scale_cuda=w=1920:h=1080:force_original_aspect_ratio=decrease:force_divisible_by=2",
            ]
        }));
    }

    #[test]
    fn qsv_resize_downloads_and_reuploads_hardware_frames() {
        let args = build_stream_args(&TranscodeParams {
            input: "/media/movie.mkv".into(),
            video_codec: Some("h264".into()),
            source_video_codec: Some("hevc".into()),
            max_width: Some(1280),
            hw_accel: Some(HardwareAcceleration::Qsv),
            container: "mpegts".into(),
            ..Default::default()
        });
        let filter_index = args.iter().position(|argument| argument == "-vf").unwrap();
        assert_eq!(
            args[filter_index + 1],
            "vpp_qsv=format=nv12,hwdownload,format=nv12,scale='min(1280,iw)':-2,hwupload=extra_hw_frames=64"
        );
    }

    #[test]
    fn nvenc_h264_forces_nv12_format_for_10bit_inputs() {
        let scaled = build_stream_args(&TranscodeParams {
            input: "/media/hdr10.mkv".into(),
            video_codec: Some("h264".into()),
            source_video_codec: Some("hevc".into()),
            max_width: Some(1920),
            max_height: Some(1080),
            hw_accel: Some(HardwareAcceleration::Nvenc),
            container: "mpegts".into(),
            ..Default::default()
        });
        let vf_pos = scaled.iter().position(|arg| arg == "-vf").unwrap();
        assert_eq!(
            scaled[vf_pos + 1],
            "scale_cuda=w=1920:h=1080:force_original_aspect_ratio=decrease:force_divisible_by=2:format=nv12"
        );

        let unscaled = build_stream_args(&TranscodeParams {
            input: "/media/hdr10.mkv".into(),
            video_codec: Some("h264".into()),
            source_video_codec: Some("hevc".into()),
            hw_accel: Some(HardwareAcceleration::Nvenc),
            container: "mpegts".into(),
            ..Default::default()
        });
        let vf_pos = unscaled.iter().position(|arg| arg == "-vf").unwrap();
        assert_eq!(unscaled[vf_pos + 1], "scale_cuda=format=nv12");
    }

    #[test]
    fn nvenc_without_scale_cuda_falls_back_to_cpu_scaling_and_omits_cuda_output_format() {
        let args = build_stream_args(&TranscodeParams {
            input: "/media/hdr10.mkv".into(),
            video_codec: Some("h264".into()),
            source_video_codec: Some("hevc".into()),
            max_width: Some(1281),
            max_height: Some(721),
            hw_accel: Some(HardwareAcceleration::Nvenc),
            hw_gpu_scale: Some(false),
            container: "mpegts".into(),
            ..Default::default()
        });
        assert!(args.windows(2).any(|pair| pair == ["-hwaccel", "cuda"]));
        assert!(
            !args.iter().any(|arg| arg == "-hwaccel_output_format"),
            "CPU scaling fallback must not force CUDA hardware output frames: {args:?}"
        );
        assert!(args.windows(2).any(|pair| pair == ["-c:v", "h264_nvenc"]));
        let vf_pos = args.iter().position(|arg| arg == "-vf").unwrap();
        assert_eq!(
            args[vf_pos + 1],
            "scale='min(1280,iw)':'min(720,ih)':force_original_aspect_ratio=decrease:force_divisible_by=2,format=nv12"
        );
    }

    #[test]
    fn protocol_whitelist_matches_source_type_and_negative_indices_never_map() {
        for (input, expected) in [
            ("/media/movie.mkv", "file,pipe"),
            ("https://cdn.example/live.m3u8", "http,https,tcp,tls,crypto"),
            ("rtsp://cam.local/stream", "rtsp,rtp,tcp,udp,tls,crypto"),
            ("rtmp://ingest.local/live", "rtmp,rtmps,rtmpt,tcp,tls"),
            ("ftp://legacy.invalid/movie.mkv", "file,pipe"),
        ] {
            let args = build_stream_args(&TranscodeParams {
                input: input.into(),
                video_stream_index: Some(-1),
                audio_stream_index: Some(-1),
                ..Default::default()
            });
            let input_pos = args.iter().position(|arg| arg == "-i").unwrap();
            assert!(
                args[..input_pos]
                    .windows(2)
                    .any(|pair| pair == ["-protocol_whitelist", expected]),
                "expected -protocol_whitelist {expected} for {input}: {args:?}"
            );
            assert!(
                !args.iter().any(|arg| arg == "0:-1"),
                "negative stream indices must never reach -map: {args:?}"
            );
        }
    }

    #[test]
    fn qsv_unscaled_h264_uses_vpp_nv12_and_sw_decode_scales_before_hwupload() {
        let unscaled_hw = build_stream_args(&TranscodeParams {
            input: "/media/hdr10.mkv".into(),
            video_codec: Some("h264".into()),
            source_video_codec: Some("hevc".into()),
            hw_accel: Some(HardwareAcceleration::Qsv),
            container: "mpegts".into(),
            ..Default::default()
        });
        let vf_pos = unscaled_hw.iter().position(|arg| arg == "-vf").unwrap();
        assert_eq!(unscaled_hw[vf_pos + 1], "vpp_qsv=format=nv12");

        let sw_scaled = build_stream_args(&TranscodeParams {
            input: "/media/mpeg4.avi".into(),
            video_codec: Some("h264".into()),
            source_video_codec: Some("mpeg4".into()),
            max_width: Some(1280),
            hw_accel: Some(HardwareAcceleration::Qsv),
            container: "mpegts".into(),
            ..Default::default()
        });
        let vf_pos = sw_scaled.iter().position(|arg| arg == "-vf").unwrap();
        assert_eq!(
            sw_scaled[vf_pos + 1],
            "scale='min(1280,iw)':-2,format=nv12,hwupload=extra_hw_frames=64"
        );

        let sw_unscaled = build_stream_args(&TranscodeParams {
            input: "/media/mpeg4.avi".into(),
            video_codec: Some("h264".into()),
            source_video_codec: Some("mpeg4".into()),
            hw_accel: Some(HardwareAcceleration::Qsv),
            container: "mpegts".into(),
            ..Default::default()
        });
        let vf_pos = sw_unscaled.iter().position(|arg| arg == "-vf").unwrap();
        assert_eq!(
            sw_unscaled[vf_pos + 1],
            "format=nv12,hwupload=extra_hw_frames=64"
        );
    }

    #[test]
    fn stream_args_scale_when_only_max_height_is_set() {
        let params = TranscodeParams {
            input: "/media/movie.mkv".into(),
            video_codec: Some("h264".into()),
            max_height: Some(1080),
            container: "mpegts".into(),
            ..Default::default()
        };
        let args = build_stream_args(&params);
        let filter_pos = args.iter().position(|arg| arg == "-vf").unwrap();
        assert_eq!(args[filter_pos + 1], "scale=-2:'min(1080,ih)'");
    }

    #[test]
    fn extreme_bitrate_does_not_overflow_argument_building() {
        let params = TranscodeParams {
            input: "/media/movie.mkv".into(),
            video_codec: Some("h264".into()),
            video_bitrate: Some(u32::MAX),
            container: "mpegts".into(),
            ..Default::default()
        };
        let args = build_stream_args(&params);
        assert!(args.contains(&format!("{}k", u32::MAX)));
    }

    #[test]
    fn stream_args_apply_configured_x264_options() {
        let params = TranscodeParams {
            input: "/media/movie.mkv".into(),
            video_codec: Some("h264".into()),
            video_preset: Some("slow".into()),
            video_constant_rate_factor: Some(20),
            video_thread_count: Some(4),
            video_profile_limit: Some("AvcProfileHigh".into()),
            video_x264_options: Some("aq-mode=3".into()),
            container: "mpegts".into(),
            ..Default::default()
        };
        let args = build_stream_args(&params);
        assert!(args.windows(2).any(|pair| pair == ["-preset", "slow"]));
        assert!(args.windows(2).any(|pair| pair == ["-crf", "20"]));
        assert!(args.windows(2).any(|pair| pair == ["-threads", "4"]));
        assert!(args.windows(2).any(|pair| pair == ["-profile:v", "high"]));
        assert!(
            args.windows(2)
                .any(|pair| pair == ["-x264-params", "aq-mode=3"])
        );
    }

    #[test]
    fn vaapi_and_qsv_initialize_device_even_on_software_decode_fallback() {
        let vaapi_args = build_stream_args(&TranscodeParams {
            input: "/media/unprobed.mkv".into(),
            video_codec: Some("h264".into()),
            source_video_codec: None,
            hw_accel: Some(HardwareAcceleration::Vaapi),
            container: "mpegts".into(),
            ..Default::default()
        });
        assert!(
            vaapi_args
                .windows(2)
                .any(|pair| pair == ["-vaapi_device", "/dev/dri/renderD128"]),
            "VAAPI SW-decode fallback must pass -vaapi_device: {vaapi_args:?}"
        );

        let qsv_args = build_stream_args(&TranscodeParams {
            input: "/media/mpeg4.avi".into(),
            video_codec: Some("h264".into()),
            source_video_codec: Some("mpeg4".into()),
            hw_accel: Some(HardwareAcceleration::Qsv),
            container: "mpegts".into(),
            ..Default::default()
        });
        assert!(
            qsv_args
                .windows(2)
                .any(|pair| pair == ["-qsv_device", "/dev/dri/renderD128"]),
            "QSV SW-decode fallback must pass -qsv_device: {qsv_args:?}"
        );
    }

    #[test]
    fn videotoolbox_omits_hwaccel_output_format_and_qsv_resize_converts_10bit_via_vpp_qsv() {
        let vt_args = build_stream_args(&TranscodeParams {
            input: "/media/4k.mkv".into(),
            video_codec: Some("h264".into()),
            source_video_codec: Some("hevc".into()),
            max_width: Some(1920),
            max_height: Some(1080),
            hw_accel: Some(HardwareAcceleration::VideoToolbox),
            container: "mpegts".into(),
            ..Default::default()
        });
        assert!(
            vt_args
                .windows(2)
                .any(|pair| pair == ["-hwaccel", "videotoolbox"])
        );
        assert!(
            !vt_args.iter().any(|a| a == "-hwaccel_output_format"),
            "VideoToolbox must not emit -hwaccel_output_format when CPU scale filter is used: {vt_args:?}"
        );

        let qsv_resize = build_stream_args(&TranscodeParams {
            input: "/media/hevc10.mkv".into(),
            video_codec: Some("h264".into()),
            source_video_codec: Some("hevc".into()),
            max_width: Some(1920),
            max_height: Some(1080),
            hw_accel: Some(HardwareAcceleration::Qsv),
            container: "mpegts".into(),
            ..Default::default()
        });
        let vf_pos = qsv_resize.iter().position(|a| a == "-vf").unwrap();
        assert!(
            qsv_resize[vf_pos + 1].starts_with("vpp_qsv=format=nv12,hwdownload"),
            "QSV HW-decode + resize must convert 10-bit surface via vpp_qsv=format=nv12 before hwdownload: {}",
            qsv_resize[vf_pos + 1]
        );
    }

    #[test]
    fn libx264_sets_yuv420p_divisible_by_2_scale_capped_crf_and_fragmented_mp4() {
        let args = build_stream_args(&TranscodeParams {
            input: "/media/hdr10.mkv".into(),
            video_codec: Some("h264".into()),
            video_constant_rate_factor: Some(21),
            video_bitrate: Some(4000),
            max_width: Some(1280),
            max_height: Some(720),
            container: "mp4".into(),
            ..Default::default()
        });
        assert!(
            args.windows(2).any(|pair| pair == ["-pix_fmt", "yuv420p"]),
            "libx264 must emit -pix_fmt yuv420p: {args:?}"
        );
        let vf_pos = args.iter().position(|a| a == "-vf").unwrap();
        assert!(
            args[vf_pos + 1].contains("force_divisible_by=2"),
            "2D scale filter must include force_divisible_by=2: {}",
            args[vf_pos + 1]
        );
        assert!(
            !args.iter().any(|a| a == "-b:v"),
            "CRF mode must omit -b:v while keeping -maxrate/-bufsize: {args:?}"
        );
        assert!(args.windows(2).any(|pair| pair == ["-maxrate", "8000k"]));
        assert!(
            args.windows(2)
                .any(|pair| pair == ["-movflags", "frag_keyframe+empty_moov+default_base_moof"]),
            "Direct pipe mp4 must emit fragmented movflags: {args:?}"
        );
    }

    #[test]
    fn build_stream_args_ignores_non_positive_and_non_finite_start_times() {
        for bad_start in [-5.0, 0.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let args = build_stream_args(&TranscodeParams {
                input: "/media/movie.mkv".into(),
                start_time_secs: Some(bad_start),
                container: "mpegts".into(),
                ..Default::default()
            });
            assert!(
                !args.iter().any(|a| a == "-ss"),
                "Invalid start_time_secs {bad_start:?} must not emit -ss: {args:?}"
            );
        }
    }

    #[test]
    fn enforced_remote_bitrate_ceiling_caps_maxrate_without_2x_burst_or_crf() {
        let args = build_stream_args(&TranscodeParams {
            input: "/real/canonical/movie.mkv".into(),
            logical_input: "/media/symlink/movie.mkv".into(),
            video_codec: Some("h264".into()),
            audio_codec: Some("aac".into()),
            video_bitrate: Some(3_680),
            enforce_video_bitrate_ceiling: true,
            audio_bitrate: Some(320),
            video_constant_rate_factor: Some(23),
            video_use_abr_mode: Some(false),
            container: "mp4".into(),
            ..Default::default()
        });
        assert!(
            args.windows(2)
                .any(|p| p == ["-i", "/real/canonical/movie.mkv"])
        );
        assert!(args.windows(2).any(|p| p == ["-b:v", "3680k"]));
        assert!(args.windows(2).any(|p| p == ["-maxrate", "3680k"]));
        assert!(args.windows(2).any(|p| p == ["-bufsize", "7360k"]));
        assert!(args.windows(2).any(|p| p == ["-b:a", "320k"]));
        assert!(
            !args.iter().any(|a| a == "-crf"),
            "enforced bitrate ceiling must omit -crf: {args:?}"
        );
        // Under an enforced remote cap with omitted stream indices, explicitly
        // map the first video & audio tracks to match `source_bitrate_facts`.
        assert!(
            args.windows(2).any(|p| p == ["-map", "0:v:0?"]),
            "expected -map 0:v:0? under enforced cap: {args:?}"
        );
        assert!(
            args.windows(2).any(|p| p == ["-map", "0:a:0?"]),
            "expected -map 0:a:0? under enforced cap: {args:?}"
        );

        // Explicit stream indices remain honored under an enforced cap.
        let explicit_args = build_stream_args(&TranscodeParams {
            input: "/real/canonical/movie.mkv".into(),
            video_codec: Some("h264".into()),
            audio_codec: Some("copy".into()),
            video_bitrate: Some(3_800),
            enforce_video_bitrate_ceiling: true,
            video_stream_index: Some(0),
            audio_stream_index: Some(2),
            container: "mp4".into(),
            ..Default::default()
        });
        assert!(explicit_args.windows(2).any(|p| p == ["-map", "0:0"]));
        assert!(explicit_args.windows(2).any(|p| p == ["-map", "0:2"]));
        assert!(!explicit_args.iter().any(|a| a == "0:v:0?" || a == "0:a:0?"));

        // Uncapped omitted indices retain default FFmpeg mapping (no extra -map).
        let uncapped_args = build_stream_args(&TranscodeParams {
            input: "/real/canonical/movie.mkv".into(),
            video_codec: Some("h264".into()),
            audio_codec: Some("aac".into()),
            container: "mp4".into(),
            ..Default::default()
        });
        assert!(!uncapped_args.iter().any(|a| a == "-map"));
    }

    #[test]
    fn hw_decode_allows_8bit_h264_and_skips_10bit_or_high10_h264() {
        let h264_8bit = build_stream_args(&TranscodeParams {
            input: "/media/8bit.mkv".into(),
            video_codec: Some("h264".into()),
            source_video_codec: Some("h264".into()),
            source_video_bit_depth: Some(8),
            source_video_profile: Some("High".into()),
            hw_accel: Some(HardwareAcceleration::Vaapi),
            container: "mpegts".into(),
            ..Default::default()
        });
        assert!(
            h264_8bit
                .windows(2)
                .any(|pair| pair == ["-hwaccel", "vaapi"])
        );

        let h264_10bit = build_stream_args(&TranscodeParams {
            input: "/media/hi10p.mkv".into(),
            video_codec: Some("h264".into()),
            source_video_codec: Some("h264".into()),
            source_video_bit_depth: Some(10),
            hw_accel: Some(HardwareAcceleration::Vaapi),
            container: "mpegts".into(),
            ..Default::default()
        });
        assert!(
            !h264_10bit.iter().any(|arg| arg == "-hwaccel"),
            "10-bit H.264 must skip -hwaccel: {h264_10bit:?}"
        );
        assert!(
            h264_10bit
                .windows(2)
                .any(|pair| pair == ["-vaapi_device", "/dev/dri/renderD128"])
        );
        let vf_pos = h264_10bit.iter().position(|arg| arg == "-vf").unwrap();
        assert!(h264_10bit[vf_pos + 1].starts_with("format=nv12,hwupload,"));

        let h264_high10_profile = build_stream_args(&TranscodeParams {
            input: "/media/hi10p.mkv".into(),
            video_codec: Some("h264".into()),
            source_video_codec: Some("h264".into()),
            source_video_profile: Some("High 10".into()),
            hw_accel: Some(HardwareAcceleration::Nvenc),
            container: "mpegts".into(),
            ..Default::default()
        });
        assert!(
            !h264_high10_profile.iter().any(|arg| arg == "-hwaccel"),
            "High 10 H.264 must skip -hwaccel: {h264_high10_profile:?}"
        );
        assert!(
            h264_high10_profile
                .windows(2)
                .any(|pair| pair == ["-c:v", "h264_nvenc"])
        );
        let vf_pos = h264_high10_profile
            .iter()
            .position(|arg| arg == "-vf")
            .unwrap();
        assert!(
            h264_high10_profile[vf_pos + 1].starts_with("format=nv12,hwupload_cuda,"),
            "NVENC SW-decode of Hi10P targeting H.264 must convert to nv12 before upload: {}",
            h264_high10_profile[vf_pos + 1]
        );
    }
}

#[test]
fn selected_hardware_backend_must_support_the_requested_video_codec() {
    use crate::hardware::HardwareAcceleration;

    assert_eq!(
        HardwareAcceleration::VideoToolbox.encoder_for("h264"),
        Some("h264_videotoolbox")
    );
    assert_eq!(HardwareAcceleration::VideoToolbox.encoder_for("av1"), None);
}

#[test]
fn filename_extensions_resolve_to_muxer_names() {
    assert_eq!(ffmpeg_container_name("mkv"), "matroska");
    assert_eq!(ffmpeg_container_name(".MKV"), "matroska");
    assert_eq!(ffmpeg_container_name("ts"), "mpegts");
    assert_eq!(ffmpeg_container_name("m2ts"), "mpegts");
    assert_eq!(ffmpeg_container_name("m4v"), "mp4");
    assert_eq!(ffmpeg_container_name("aac"), "adts");
    assert_eq!(ffmpeg_container_name("m4a"), "mp4");
    assert_eq!(ffmpeg_container_name("ogv"), "ogg");
    assert_eq!(ffmpeg_container_name("oga"), "ogg");
}
