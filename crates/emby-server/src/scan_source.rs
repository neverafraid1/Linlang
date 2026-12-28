//! STRM target resolution, redaction and probe scheduling for ingestion.
use tracing::warn;

pub(crate) fn strm_display_file_stem(raw_stem: &str, is_strm: bool) -> String {
    if !is_strm {
        return raw_stem.to_string();
    }
    decode_percent_encoded_display_text(raw_stem).unwrap_or_else(|| raw_stem.to_string())
}

pub(crate) fn decode_percent_encoded_display_text(value: &str) -> Option<String> {
    if !value.contains('%') {
        return None;
    }

    let decoded = urlencoding::decode(value).ok()?.into_owned();
    (decoded != value && !decoded.contains('\0')).then_some(decoded)
}

pub(crate) async fn read_resolved_strm_source(
    strm_path: &std::path::Path,
) -> Result<Option<emby_media::strm::MediaSource>, crate::mount_guard::ScanReadError> {
    use crate::mount_guard::ScanReadError;

    let read = emby_media::strm::read_strm_file(strm_path);
    let content = match tokio::time::timeout(std::time::Duration::from_secs(15), read).await {
        Ok(Ok(content)) => content,
        Ok(Err(emby_media::MediaError::IoError(error))) => {
            return Err(ScanReadError::new(strm_path, error));
        }
        Ok(Err(error)) => {
            warn!(path = %strm_path.display(), %error, "Cannot read STRM file");
            return Ok(None);
        }
        Err(_) => {
            return Err(ScanReadError::new(
                strm_path,
                std::io::ErrorKind::TimedOut.into(),
            ));
        }
    };
    let source = emby_media::strm::resolve_strm_target(strm_path, &content);
    if source.is_none() {
        warn!("STRM file is empty: {}", strm_path.display());
    }
    Ok(source)
}

pub(crate) fn media_target_for_log(target: &str) -> String {
    if emby_media::strm::is_remote_target(target) {
        emby_media::strm::redact_media_url(target)
    } else {
        target.to_owned()
    }
}

/// Rotating a URL signature must not invalidate codecs and preview caches.
/// Local filenames may contain literal '?' and '#' characters.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub(crate) enum SourceChange {
    Unchanged,
    Updated,
    Replaced,
}

impl SourceChange {
    pub(crate) fn for_strm(old: Option<&str>, target: &str) -> Self {
        fn asset(path: &str) -> &str {
            if emby_media::strm::is_remote_target(path) {
                path.split(['?', '#']).next().unwrap_or(path)
            } else {
                path
            }
        }
        match old.map(str::trim).filter(|s| !s.is_empty()) {
            Some(previous) if previous == target => Self::Unchanged,
            Some(previous) if asset(previous) != asset(target) => Self::Replaced,
            _ => Self::Updated,
        }
    }
}

pub(crate) fn is_remote_strm_target(strm_target: Option<&str>) -> bool {
    strm_target.is_some_and(emby_media::strm::is_remote_target)
}

pub(crate) fn media_streams_are_missing(media_streams: &serde_json::Value) -> bool {
    !media_streams.as_array().is_some_and(|streams| {
        streams.iter().any(|stream| {
            matches!(
                stream.get("Type").and_then(serde_json::Value::as_str),
                Some("Video" | "Audio")
            )
        })
    })
}

/// Determine whether an item should enter background media-info resolution
/// during a library scan:
/// - Local / local-STRM items without audio or video streams always qualify (sidecar or probe).
/// - Remote STRM items qualify when either remote STRM background probing is
///   explicitly enabled (`allow_remote_strm_probe`) OR a pre-computed
///   `-mediainfo.json` sidecar candidate is available (`has_sidecar_candidate`).
pub(crate) fn media_info_requires_background_probe(
    media_streams: &serde_json::Value,
    strm_target: Option<&str>,
    allow_remote_strm_probe: bool,
    has_sidecar_candidate: bool,
) -> bool {
    if !media_streams_are_missing(media_streams) {
        return false;
    }
    if is_remote_strm_target(strm_target) {
        allow_remote_strm_probe || has_sidecar_candidate
    } else {
        true
    }
}
