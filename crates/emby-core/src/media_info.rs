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
