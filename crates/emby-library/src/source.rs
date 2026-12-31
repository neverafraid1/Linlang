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

    /// Classify a `.strm` observation against an existing indexed version.
    ///
    /// Distinguishes:
    /// 1. Initial STRM target establishment (`old_target` absent, no local payload) -> `Updated`
    /// 2. Signed-URL rotation (same logical target, refreshed auth query/fragment) -> `Updated`
    /// 3. STRM content replacement (different logical target) -> `Replaced`
    /// 4. Local -> STRM source type switch (flagged by cross-type rename or `old_target` absent
    ///    while existing row carries positive local file size or probed AV streams) -> `Replaced`
    pub fn for_strm_existing(
        old_target: Option<&str>,
        target: &str,
        existing_size: Option<i64>,
        existing_media_streams: &serde_json::Value,
        switched: bool,
    ) -> Self {
        let had_strm_target = old_target.map(str::trim).is_some_and(|s| !s.is_empty());
        if switched
            || (!had_strm_target
                && (existing_size.is_some_and(|size| size > 0)
                    || !media_streams_are_missing(existing_media_streams)))
        {
            return Self::Replaced;
        }
        Self::for_strm(old_target, target)
    }
}

pub fn source_type_switched(extra_data: &serde_json::Value) -> bool {
    extra_data
        .get("SourceTypeSwitched")
        .and_then(serde_json::Value::as_bool)
        == Some(true)
}

/// Returns whether reconciling an existing row against a local media file needs
/// a filesystem `metadata()` call to check size changes or source type switch.
pub fn local_needs_metadata_probe(
    existing_strm_target: Option<&str>,
    existing_size: Option<i64>,
    existing_media_streams: &serde_json::Value,
    switched: bool,
) -> bool {
    let had_strm_target = existing_strm_target
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    switched
        || had_strm_target
        || existing_size.is_some_and(|size| size > 0)
        || (existing_size == Some(0) && !media_streams_are_missing(existing_media_streams))
}

/// Classify a local media file observation against an existing indexed version.
///
/// Returns `(SourceChange, replacement_size)`:
/// - STRM -> Local switch (`switched` flag or `existing_strm_target` present): always
///   `Replaced`, saving any positive observed local byte count.
/// - Local replacement (`existing_size > 0` and observed positive size differs):
///   `Replaced`, saving the new observed byte count.
/// - Finalized zero-size local row (`existing_size == Some(0)` with probed AV streams)
///   growing to a positive size: `Replaced`, saving the observed byte count.
/// - Normal unfinalized zero-byte placeholder (`existing_size == Some(0)` without AV
///   streams) or `existing_size == None` without a STRM target: `Unchanged`.
pub fn classify_local_source_change(
    existing_strm_target: Option<&str>,
    existing_size: Option<i64>,
    existing_media_streams: &serde_json::Value,
    observed_size: Option<i64>,
    switched: bool,
) -> (SourceChange, Option<i64>) {
    let had_strm_target = existing_strm_target
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    let positive_observed = observed_size.filter(|size| *size > 0);
    if switched || had_strm_target {
        return (SourceChange::Replaced, positive_observed);
    }
    match existing_size {
        Some(stored) if stored > 0 => match positive_observed {
            Some(actual) if actual != stored => (SourceChange::Replaced, Some(actual)),
            _ => (SourceChange::Unchanged, None),
        },
        Some(0) if !media_streams_are_missing(existing_media_streams) => match positive_observed {
            Some(actual) => (SourceChange::Replaced, Some(actual)),
            None => (SourceChange::Unchanged, None),
        },
        _ => (SourceChange::Unchanged, None),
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn strm_and_local_source_transitions_distinguish_all_five_cases() {
        let empty = json!([]);
        let probed = json!([{"Type": "Video", "Codec": "h264", "Index": 0}]);

        // 1. Initial STRM target establishment (None -> Some(url)) without local payload.
        assert_eq!(
            SourceChange::for_strm_existing(None, "https://cdn.test/v.mkv", Some(0), &empty, false),
            SourceChange::Updated
        );
        assert_eq!(
            SourceChange::for_strm_existing(None, "https://cdn.test/v.mkv", None, &empty, false),
            SourceChange::Updated
        );

        // 2. STRM signed-URL rotation preserves technical streams.
        assert_eq!(
            SourceChange::for_strm_existing(
                Some("https://cdn.test/v.mkv?sign=old&exp=1"),
                "https://cdn.test/v.mkv?sign=new&exp=2",
                Some(0),
                &probed,
                false,
            ),
            SourceChange::Updated
        );

        // 3. STRM content replacement invalidates technical streams.
        assert_eq!(
            SourceChange::for_strm_existing(
                Some("https://cdn.test/v1.mkv?sign=old"),
                "https://cdn.test/v2.mkv?sign=new",
                Some(0),
                &probed,
                false,
            ),
            SourceChange::Replaced
        );

        // 4. Local file replacement vs normal zero-byte placeholder growth.
        assert_eq!(
            classify_local_source_change(None, Some(100), &probed, Some(200), false),
            (SourceChange::Replaced, Some(200))
        );
        assert_eq!(
            classify_local_source_change(None, Some(100), &probed, Some(100), false),
            (SourceChange::Unchanged, None)
        );
        assert!(!local_needs_metadata_probe(None, Some(0), &empty, false));
        assert_eq!(
            classify_local_source_change(None, Some(0), &empty, Some(4096), false),
            (SourceChange::Unchanged, None)
        );
        assert!(local_needs_metadata_probe(None, Some(0), &probed, false));
        assert_eq!(
            classify_local_source_change(None, Some(0), &probed, Some(4096), false),
            (SourceChange::Replaced, Some(4096))
        );

        // 5a. Local -> STRM switch must classify as Replaced (not Updated), both
        // directly from local payload and via post-rename SourceTypeSwitched marker.
        assert_eq!(
            SourceChange::for_strm_existing(
                None,
                "https://cdn.test/v.mkv",
                Some(2048),
                &empty,
                false
            ),
            SourceChange::Replaced
        );
        assert_eq!(
            SourceChange::for_strm_existing(None, "https://cdn.test/v.mkv", None, &probed, false),
            SourceChange::Replaced
        );
        assert!(source_type_switched(&json!({"SourceTypeSwitched": true})));
        assert!(!source_type_switched(&json!({})));
        assert_eq!(
            SourceChange::for_strm_existing(None, "https://cdn.test/v.mkv", None, &empty, true),
            SourceChange::Replaced
        );

        // 5b. STRM -> Local switch must classify as Replaced and preserve positive local size,
        // both directly from stale strm_target and via post-rename SourceTypeSwitched marker.
        assert!(local_needs_metadata_probe(
            Some("https://cdn.test/v.mkv"),
            Some(0),
            &empty,
            false
        ));
        assert!(local_needs_metadata_probe(None, None, &empty, true));
        assert_eq!(
            classify_local_source_change(
                Some("https://cdn.test/v.mkv"),
                Some(0),
                &probed,
                Some(8192),
                false
            ),
            (SourceChange::Replaced, Some(8192))
        );
        assert_eq!(
            classify_local_source_change(None, None, &empty, Some(8192), true),
            (SourceChange::Replaced, Some(8192))
        );
        assert_eq!(
            classify_local_source_change(
                Some("https://cdn.test/v.mkv"),
                Some(0),
                &probed,
                None,
                false
            ),
            (SourceChange::Replaced, None)
        );
    }
}
