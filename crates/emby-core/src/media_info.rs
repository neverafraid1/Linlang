//! Database-agnostic technical media fields produced by probing or sidecar loading.

use serde_json::Value;

/// Extracted technical metadata columns persisted on `media_versions`.
#[derive(Debug, Clone)]
pub struct ProbedMediaFields {
    pub media_sources: Value,
    pub media_streams: Value,
    pub video_codec: Option<String>,
    pub audio_codec: Option<String>,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub frame_rate: Option<f32>,
    pub container: Option<String>,
    pub size: Option<i64>,
    pub bitrate: Option<i32>,
    pub run_time_ticks: Option<i64>,
    pub has_av_stream: bool,
}

pub const STRM_EXTENSION: &str = "strm";

pub fn is_strm_file(path: &std::path::Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case(STRM_EXTENSION))
}

/// Canonical extensions for originals that can be served as subtitle files.
pub fn subtitle_file_extension(ext: &str) -> Option<&'static str> {
    match ext.trim().to_ascii_lowercase().as_str() {
        "srt" | "subrip" => Some("srt"),
        "ass" => Some("ass"),
        "ssa" => Some("ssa"),
        "vtt" | "webvtt" => Some("vtt"),
        "sub" => Some("sub"),
        "ttml" => Some("ttml"),
        "smi" | "sami" => Some("smi"),
        _ => None,
    }
}

/// Older stream records omit IsExternal. A container path does not make a
/// track external. Keep binary sidecars too, even though they cannot be
/// delivered as text. An invalid explicit flag is distinct from an omission.
pub fn subtitle_is_external(stream: &Value) -> Option<bool> {
    if let Some(flag) = stream.get("IsExternal") {
        return flag.as_bool();
    }
    let ext = stream
        .get("Path")
        .and_then(Value::as_str)
        .and_then(|path| std::path::Path::new(path).extension()?.to_str());
    Some(ext.is_some_and(|ext| {
        subtitle_file_extension(ext).is_some()
            || ext.eq_ignore_ascii_case("idx")
            || ext.eq_ignore_ascii_case("sup")
    }))
}

/// Keep ordinary JSON integers on the fast path. Older Emby exports may
/// encode a tick offset as decimal text. Missing offsets retain ChapterInfo's
/// default, while a present but invalid value must never become zero.
pub fn normalize_chapter_ticks(entries: &mut [Value]) -> Result<(), &'static str> {
    const INVALID: &str = "Invalid chapter StartPositionTicks";
    for entry in entries {
        let Some(value) = entry.get_mut("StartPositionTicks") else {
            continue;
        };
        if value.as_i64().is_some_and(|ticks| ticks >= 0) {
            continue;
        }
        let text = value.as_str().map(str::trim).ok_or(INVALID)?;
        if !text.bytes().all(|b| b.is_ascii_digit()) {
            return Err(INVALID);
        }
        *value = Value::from(text.parse::<i64>().map_err(|_| INVALID)?);
    }
    Ok(())
}

/// Combine a per-user and server-wide remote client bitrate limit (in bps)
/// where `0` means unlimited. When both are positive, the stricter lower cap wins.
pub fn effective_remote_bitrate_cap(user_limit: u64, global_limit: u64) -> Option<u64> {
    match (user_limit, global_limit) {
        (0, 0) => None,
        (0, global) => Some(global),
        (user, 0) => Some(user),
        (user, global) => Some(user.min(global)),
    }
}

/// Estimate average media bitrate in bits per second from positive file size
/// (bytes) and positive runtime (`10_000_000` ticks per second).
pub fn estimate_bitrate_bps(size: Option<i64>, run_time_ticks: Option<i64>) -> Option<u64> {
    let size = u128::try_from(size.filter(|&bytes| bytes > 0)?).ok()?;
    let ticks = u128::try_from(run_time_ticks.filter(|&t| t > 0)?).ok()?;
    let bps = size.saturating_mul(80_000_000) / ticks;
    u64::try_from(bps).ok().filter(|&rate| rate > 0)
}

/// Sum positive stream bitrates only when every `Video` stream reports a
/// positive bitrate. Containers such as MKV frequently carry audio bitrate tags
/// while omitting video bitrate; summing audio-only tags would underreport a
/// high-bitrate movie and bypass remote bitrate caps.
pub fn safe_stream_bitrate_sum_bps<'a>(
    streams: impl IntoIterator<Item = (&'a str, Option<u64>)>,
) -> Option<u64> {
    let mut total = 0_u64;
    for (stream_type, bitrate) in streams {
        let positive = bitrate.filter(|&br| br > 0);
        if stream_type.eq_ignore_ascii_case("Video") && positive.is_none() {
            return None;
        }
        if let Some(br) = positive {
            total = total.saturating_add(br);
        }
    }
    (total > 0).then_some(total)
}

/// Resolve total source bitrate in bits per second:
/// 1. Explicit positive container/row bitrate;
/// 2. Safe stream-bitrate sum (never synthesized when a Video stream omits bitrate);
/// 3. File size / duration estimate.
pub fn resolve_total_bitrate_bps<'a>(
    explicit_bps: Option<u64>,
    streams: impl IntoIterator<Item = (&'a str, Option<u64>)>,
    size: Option<i64>,
    run_time_ticks: Option<i64>,
) -> Option<u64> {
    explicit_bps
        .filter(|&br| br > 0)
        .or_else(|| safe_stream_bitrate_sum_bps(streams))
        .or_else(|| estimate_bitrate_bps(size, run_time_ticks))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn effective_remote_bitrate_cap_picks_stricter_positive_limit() {
        assert_eq!(effective_remote_bitrate_cap(0, 0), None);
        assert_eq!(effective_remote_bitrate_cap(0, 4_000_000), Some(4_000_000));
        assert_eq!(effective_remote_bitrate_cap(8_000_000, 0), Some(8_000_000));
        assert_eq!(
            effective_remote_bitrate_cap(8_000_000, 4_000_000),
            Some(4_000_000)
        );
        assert_eq!(
            effective_remote_bitrate_cap(2_000_000, 4_000_000),
            Some(2_000_000)
        );
    }

    #[test]
    fn mkv_missing_video_bitrate_falls_through_to_size_duration_estimate() {
        let streams = [("Video", None), ("Audio", Some(384_000))];
        assert_eq!(safe_stream_bitrate_sum_bps(streams), None);
        // 5.5 GB over 1000 seconds (~44 Mbps)
        let size = Some(5_500_000_000_i64);
        let ticks = Some(1_000_i64 * 10_000_000);
        assert_eq!(
            resolve_total_bitrate_bps(None, streams, size, ticks),
            Some(44_000_000)
        );
        // Without size/duration either, stay None rather than returning 384 kbps.
        assert_eq!(resolve_total_bitrate_bps(None, streams, None, None), None);
    }

    #[test]
    fn complete_stream_bitrates_and_audio_only_streams_sum_normally() {
        assert_eq!(
            safe_stream_bitrate_sum_bps([
                ("Video", Some(3_500_000)),
                ("Audio", Some(384_000)),
                ("Subtitle", None),
            ]),
            Some(3_884_000)
        );
        assert_eq!(
            safe_stream_bitrate_sum_bps([("Audio", Some(320_000))]),
            Some(320_000)
        );
    }
}
