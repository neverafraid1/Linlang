//! Codec and container facts shared by native probing and ffprobe import.
mod codec;
use codec::*;
pub use codec::{atmos_profile, dovi_base_layer, profile_rules_out_atmos};
mod ffprobe;
pub use ffprobe::parse_ffprobe;
#[cfg(feature = "native-probe")]
mod native;
#[cfg(feature = "native-probe")]
mod native_codec;
#[cfg(feature = "native-probe")]
mod worker;
use crate::{MediaError, MediaResult};
#[cfg(feature = "native-probe")]
use crate::{
    command::{REMOTE_IO_TIMEOUT_MICROS, supports_rw_timeout},
    strm::{RemoteProtocol, redact_media_url},
};
#[cfg(all(test, feature = "native-probe"))]
use native::*;
#[cfg(feature = "native-probe")]
pub use native::{probe_sync, probe_with_permits};
#[cfg(feature = "native-probe")]
use native_codec::*;
use serde::{Deserialize, Serialize};
#[cfg(feature = "native-probe")]
use std::sync::OnceLock;
#[cfg(feature = "native-probe")]
pub use worker::{probe_local, run_local_probe_worker};
/// Storage root policy for local media probe authorization.
///
/// Transferred un-canonicalized to isolated `--probe-local` workers so
/// canonicalization and opened-FD containment run inside the killable worker
/// process instead of blocking host threads on a wedged FUSE/CD2 mount.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalProbeRootPolicy {
    pub direct_roots: Vec<std::path::PathBuf>,
    pub shared_roots: Vec<std::path::PathBuf>,
    pub excluded_roots: Vec<std::path::PathBuf>,
}

impl LocalProbeRootPolicy {
    pub fn direct_only(roots: Vec<std::path::PathBuf>) -> Self {
        Self {
            direct_roots: roots,
            shared_roots: Vec::new(),
            excluded_roots: Vec::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.direct_roots.is_empty() && self.shared_roots.is_empty()
    }

    /// Check whether a canonicalized file path is authorized by a canonicalized
    /// root policy:
    /// 1. Any path under `direct_roots` (the library's own roots or explicit
    ///    `AllowedLocalStrmRoots`) is allowed.
    /// 2. Any path under `shared_roots` (env / active CD2 mount / scoped
    ///    DirectLink prefix) is allowed ONLY when it does not lie within any
    ///    other library's `excluded_roots`.
    pub fn allows(&self, canon_path: &std::path::Path) -> bool {
        if self
            .direct_roots
            .iter()
            .any(|root| canon_path.starts_with(root))
        {
            return true;
        }
        self.shared_roots
            .iter()
            .any(|root| canon_path.starts_with(root))
            && !self
                .excluded_roots
                .iter()
                .any(|root| canon_path.starts_with(root))
    }
}

pub const NATIVE_PROBE_AVAILABLE: bool = cfg!(feature = "native-probe");
#[cfg(not(feature = "native-probe"))]
pub async fn probe_local(
    _path: &str,
    _auth_policy: Option<&LocalProbeRootPolicy>,
) -> MediaResult<MediaFacts> {
    Err(MediaError::NativeProbeUnavailable)
}
#[cfg(not(feature = "native-probe"))]
pub fn probe_sync(_input: &str, _remote: bool) -> MediaResult<MediaFacts> {
    Err(MediaError::NativeProbeUnavailable)
}
#[cfg(not(feature = "native-probe"))]
pub async fn probe_with_permits(
    _input: String,
    _remote: bool,
    _permits: impl Send + 'static,
) -> MediaResult<MediaFacts> {
    Err(MediaError::NativeProbeUnavailable)
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaFacts {
    pub container: Option<String>,
    pub size: Option<i64>,
    #[cfg(all(test, feature = "native-probe"))]
    #[serde(skip)]
    bytes_read: i64,
    pub run_time_ticks: Option<i64>,
    pub bitrate: Option<i32>,
    pub tracks: Vec<Track>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub enum TrackKind {
    Video,
    Audio,
    Subtitle,
    Data,
    Attachment,
    #[default]
    Unknown,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum DynamicRange {
    DolbyVision,
    DolbyVisionWithHdr10,
    DolbyVisionWithHlg,
    Hdr10,
    Hdr10Plus,
    HyperLogGamma,
}
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Track {
    pub kind: TrackKind,
    pub dynamic_range: Option<DynamicRange>,
    pub dv_profile: Option<u8>,
    /// Raw Dolby Vision base-layer ID, absent when the record was truncated.
    pub dv_bl_signal_compatibility_id: Option<u8>,
    /// Native probes check the codec parameters directly. Imported metadata
    /// may lack enough evidence to distinguish plain Dolby audio from Atmos.
    #[serde(default)]
    pub is_atmos: Option<bool>,
    pub index: i32,
    pub codec: Option<String>,
    pub is_default: bool,
    pub is_forced: bool,
    pub language: Option<String>,
    pub title: Option<String>,
    pub display_title: Option<String>,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub profile: Option<String>,
    pub level: Option<f64>,
    pub bit_depth: Option<i32>,
    pub color_transfer: Option<String>,
    pub color_primaries: Option<String>,
    pub color_space: Option<String>,
    pub color_range: Option<String>,
    pub average_frame_rate: Option<f32>,
    pub real_frame_rate: Option<f32>,
    pub channels: Option<i32>,
    pub sample_rate: Option<i32>,
    pub channel_layout: Option<String>,
    pub bit_rate: Option<i32>,
    pub video_range: Option<String>,
    pub video_range_type: Option<String>,
    pub is_text_subtitle_stream: bool,
    pub supports_external_stream: bool,
}
pub fn contains_av_stream(streams: &[Track]) -> bool {
    streams
        .iter()
        .any(|s| matches!(s.kind, TrackKind::Video | TrackKind::Audio))
}
pub const MEDIA_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Only an expired worker deadline or FFmpeg interrupt is a probe timeout.
pub fn is_probe_timeout_error(error: &MediaError) -> bool {
    matches!(error, MediaError::ProbeTimeout { .. })
}

pub fn media_info_facts_are_complete(is_remote: bool, size: i64, has_audio_or_video: bool) -> bool {
    has_audio_or_video && (is_remote || size > 0)
}

pub fn estimate_bitrate_from_size_and_ticks(size_bytes: i64, run_time_ticks: i64) -> Option<i32> {
    if size_bytes <= 0 || run_time_ticks <= 0 {
        return None;
    }
    // 1 second = 10_000_000 ticks; bits/sec = size_bytes * 8 * 10_000_000 / run_time_ticks
    let bits_per_sec = (size_bytes as i128)
        .checked_mul(80_000_000)?
        .checked_div(run_time_ticks as i128)?;
    (bits_per_sec > 0)
        .then(|| i32::try_from(bits_per_sec).ok())
        .flatten()
}

#[cfg(all(test, feature = "native-probe"))]
#[path = "tests/native_probe.rs"]
mod native_tests;
#[cfg(all(test, feature = "native-probe"))]
#[path = "tests/remote.rs"]
mod remote_tests;
