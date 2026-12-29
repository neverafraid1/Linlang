use crate::mount::ScanReadError;
use std::path::Path;
pub trait SourceResolverPort {
    fn resolve(
        &self,
        path: &Path,
    ) -> impl Future<Output = Result<Option<String>, ScanReadError>> + Send;
}
pub fn strm_display_file_stem(raw_stem: &str, is_strm: bool) -> String {
    if !is_strm {
        return raw_stem.to_string();
    }
    decode_percent_encoded_display_text(raw_stem).unwrap_or_else(|| raw_stem.to_string())
}

pub fn decode_percent_encoded_display_text(value: &str) -> Option<String> {
    if !value.contains('%') {
        return None;
    }

    let decoded = urlencoding::decode(value).ok()?.into_owned();
    (decoded != value && !decoded.contains('\0')).then_some(decoded)
}

/// Rotating a URL signature must not invalidate codecs and preview caches.
/// Local filenames may contain literal '?' and '#' characters.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum SourceChange {
    Unchanged,
    Updated,
    Replaced,
}

impl SourceChange {
    pub fn for_strm(old: Option<&str>, target: &str) -> Self {
        fn asset(path: &str) -> (&str, Vec<&str>) {
            if !path.contains("://") {
                return (path, Vec::new());
            }
            let url = path.split_once('#').map_or(path, |(url, _)| url);
            let Some((base, query)) = url.split_once('?') else {
                return (url, Vec::new());
            };
            // Query parameters may choose the asset or edition. Only explicit
            // authorization metadata can rotate without invalidating probes.
            let params = query
                .split('&')
                .filter(|part| {
                    let key = part.split_once('=').map_or(*part, |(key, _)| key);
                    !matches!(
                        key.to_ascii_lowercase().as_str(),
                        "sig"
                            | "sign"
                            | "signature"
                            | "token"
                            | "access_token"
                            | "exp"
                            | "expires"
                            | "x-amz-signature"
                            | "x-amz-date"
                            | "x-amz-expires"
                            | "x-amz-credential"
                            | "x-amz-security-token"
                    )
                })
                .collect();
            (base, params)
        }
        match old.map(str::trim).filter(|s| !s.is_empty()) {
            Some(previous) if previous == target => Self::Unchanged,
            Some(previous) if asset(previous) != asset(target) => Self::Replaced,
            _ => Self::Updated,
        }
    }
}

pub fn media_streams_are_missing(media_streams: &serde_json::Value) -> bool {
    !media_streams.as_array().is_some_and(|streams| {
        streams.iter().any(|stream| {
            matches!(
                stream.get("Type").and_then(serde_json::Value::as_str),
                Some("Video" | "Audio")
            )
        })
    })
}
